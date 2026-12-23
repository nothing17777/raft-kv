#include "wal.h"

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>

#include "codec.h"

namespace raftkv {
namespace {

enum class Record : uint8_t { State = 1, Entries = 2, Snapshot = 3 };

[[noreturn]] void fail(const std::string& what) {
  throw std::runtime_error(what + ": " + std::strerror(errno));
}

// A failed write or sync throws and ends the server: after that we cannot know what is on disk.
void write_all(int fd, const std::string& data) {
  size_t done = 0;
  while (done < data.size()) {
    const ssize_t n = ::write(fd, data.data() + done, data.size() - done);
    if (n < 0 && errno != EINTR) fail("write");
    if (n > 0) done += static_cast<size_t>(n);
  }
}

// Framing: length, checksum, payload.
std::string record(const std::string& payload) {
  Writer w;
  w.u32(static_cast<uint32_t>(payload.size()));
  w.u32(crc32(payload));
  return w.take() + payload;
}

std::string state_record(const Persistent& p) {
  Writer w;
  w.u8(static_cast<uint8_t>(Record::State));
  w.u64(p.term);
  w.u32(static_cast<uint32_t>(p.voted_for + 1));
  return record(w.take());
}

// "The log from index `from` onwards is now these entries", which also expresses truncation.
std::string entries_record(const Persistent& p, Index from) {
  Writer w;
  w.u8(static_cast<uint8_t>(Record::Entries));
  w.u64(from);
  const size_t first = from - p.snap_index - 1;
  w.u64(p.log.size() - first);
  for (size_t i = first; i < p.log.size(); ++i) {
    w.u64(p.log[i].term);
    w.str(p.log[i].command);
  }
  return record(w.take());
}

std::string snapshot_record(const Persistent& p) {
  Writer w;
  w.u8(static_cast<uint8_t>(Record::Snapshot));
  w.u64(p.snap_index);
  w.u64(p.snap_term);
  w.str(p.snapshot);
  return record(w.take());
}

void apply_record(Persistent& p, const std::string& payload) {
  Reader r(payload);
  switch (static_cast<Record>(r.u8())) {
    case Record::State:
      p.term = r.u64();
      p.voted_for = static_cast<int>(r.u32()) - 1;
      return;
    case Record::Snapshot:  // only ever written by rewrite(), before the entries
      p.snap_index = r.u64();
      p.snap_term = r.u64();
      p.snapshot = r.str();
      p.log.clear();
      return;
    case Record::Entries: {
      const Index from = r.u64();
      if (from <= p.snap_index || from - p.snap_index - 1 > p.log.size())
        throw std::runtime_error("wal: gap in the log");
      p.log.resize(from - p.snap_index - 1);
      for (uint64_t n = r.u64(); n > 0; --n) {
        Entry e;
        e.term = r.u64();
        e.command = r.str();
        p.log.push_back(std::move(e));
      }
      return;
    }
  }
  throw std::runtime_error("wal: unknown record type");
}

}  // namespace

void WalStorage::sync(int fd) const {
#ifdef __APPLE__
  // On macOS fsync() leaves data in the drive's cache; only F_FULLFSYNC flushes it.
  if (full_sync_) {
    if (::fcntl(fd, F_FULLFSYNC) != 0) fail("F_FULLFSYNC");
    return;
  }
#endif
  if (::fsync(fd) != 0) fail("fsync");
}

void WalStorage::sync_dir(const std::string& dir) const {
  const int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd < 0) fail("open " + dir);
  sync(fd);
  ::close(fd);
}

WalStorage::WalStorage(std::string dir, bool full_sync) : dir_(std::move(dir)), full_sync_(full_sync) {
  std::filesystem::create_directories(dir_);
  // Two servers appending to one log would destroy it. A separate file holds the lock
  // because compaction replaces the log itself.
  lock_fd_ = ::open((dir_ + "/lock").c_str(), O_CREAT | O_RDWR, 0644);
  if (lock_fd_ < 0 || ::flock(lock_fd_, LOCK_EX | LOCK_NB) != 0) fail("lock " + dir_);
  replay();
  fd_ = ::open(path().c_str(), O_CREAT | O_WRONLY | O_APPEND, 0644);
  if (fd_ < 0) fail("open " + path());
  // Make the new file's and directory's entries durable too.
  sync_dir(dir_);
  sync_dir(std::filesystem::absolute(dir_).parent_path().string());
}

WalStorage::~WalStorage() {
  if (fd_ >= 0) ::close(fd_);
  if (lock_fd_ >= 0) ::close(lock_fd_);
}

void WalStorage::replay() {
  std::ifstream in(path(), std::ios::binary);
  if (!in) return;  // first start
  const std::string data{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};

  size_t good = 0;
  while (data.size() - good >= 8) {
    Reader header(std::string_view(data).substr(good, 8));
    const uint32_t length = header.u32();
    const uint32_t checksum = header.u32();
    if (length > data.size() - good - 8) break;  // the write stopped part way
    const std::string payload = data.substr(good + 8, length);
    if (crc32(payload) != checksum) {
      // A crash can only damage the end. A bad record with more data after it is corruption,
      // and silently dropping the rest could forget a vote or acknowledged entries.
      if (good + 8 + length < data.size()) throw std::runtime_error("wal: corrupt record");
      break;
    }
    apply_record(recovered_, payload);
    good += 8 + length;
  }
  // Cut off the torn tail so new records are not appended after garbage.
  if (good < data.size()) {
    std::fprintf(stderr, "wal: dropping %zu bytes of torn tail\n", data.size() - good);
    if (::truncate(path().c_str(), static_cast<off_t>(good)) != 0) fail("truncate");
  }
}

void WalStorage::save(const Persistent& state, const Output& out) {
  if (out.snapshot_changed) return rewrite(state);
  std::string batch;
  if (out.state_changed) batch += state_record(state);
  if (out.log_from != 0) batch += entries_record(state, out.log_from);
  if (batch.empty()) return;
  write_all(fd_, batch);
  sync(fd_);  // one sync covers every change since the last drain
}

// Compaction: build a fresh log beside the old one, then swap them with an atomic rename,
// so a crash at any point leaves one complete log.
void WalStorage::rewrite(const Persistent& state) {
  const std::string tmp = path() + ".tmp";
  const int fd = ::open(tmp.c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_APPEND, 0644);
  if (fd < 0) fail("open " + tmp);
  write_all(fd, state_record(state) + snapshot_record(state) + entries_record(state, state.snap_index + 1));
  sync(fd);
  if (::rename(tmp.c_str(), path().c_str()) != 0) fail("rename");
  sync_dir(dir_);
  ::close(fd_);
  fd_ = fd;
}

}  // namespace raftkv
