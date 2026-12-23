#include <stdlib.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>

#include "net.h"
#include "test.h"
#include "wal.h"

using namespace raftkv;
namespace fs = std::filesystem;

namespace {

struct TempDir {
  std::string path;
  TempDir() {
    std::string pattern = (fs::temp_directory_path() / "raftkv-XXXXXX").string();
    CHECK(::mkdtemp(pattern.data()) != nullptr);
    path = pattern;
  }
  ~TempDir() { fs::remove_all(path); }
  std::string wal() const { return path + "/wal"; }
};

Persistent sample() {
  Persistent p;
  p.term = 5;
  p.voted_for = 2;
  p.log = {{1, "a"}, {2, "b"}, {5, "c"}};
  return p;
}

// Writes term and vote, then the log, as two separate synced batches.
void write_sample(const std::string& dir) {
  WalStorage wal(dir);
  Output vote, entries;
  vote.state_changed = true;
  entries.log_from = 1;
  wal.save(sample(), vote);
  wal.save(sample(), entries);
}

bool equal(const Persistent& a, const Persistent& b) {
  return a.term == b.term && a.voted_for == b.voted_for && a.snap_index == b.snap_index &&
         a.snap_term == b.snap_term && a.snapshot == b.snapshot && a.log == b.log;
}

void flip_byte(const std::string& file, std::streamoff at) {
  std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
  f.seekg(at);
  const char c = static_cast<char>(f.get());
  f.seekp(at);
  f.put(static_cast<char>(c ^ 1));
}

}  // namespace

TEST(wal_recovers_what_was_saved_including_truncation) {
  TempDir dir;
  write_sample(dir.path);
  Persistent p = sample();
  {
    WalStorage wal(dir.path);
    CHECK(equal(wal.load(), p));
    p.log.resize(1);
    p.log.push_back({6, "d"});  // replaces indexes 2 and 3
    Output out;
    out.log_from = 2;
    wal.save(p, out);
  }
  CHECK(equal(WalStorage(dir.path).load(), p));
}

TEST(wal_compaction_keeps_snapshot_and_suffix) {
  TempDir dir;
  write_sample(dir.path);
  Persistent p = sample();
  p.log.erase(p.log.begin(), p.log.begin() + 2);
  p.snap_index = 2;
  p.snap_term = 2;
  p.snapshot = "state";
  {
    WalStorage wal(dir.path);
    Output out;
    out.snapshot_changed = true;
    wal.save(p, out);
    p.log.push_back({5, "after"});
    Output more;
    more.log_from = 4;
    wal.save(p, more);
  }
  CHECK(equal(WalStorage(dir.path).load(), p));
}

TEST(wal_drops_a_torn_last_record_and_keeps_appending) {
  TempDir dir;
  write_sample(dir.path);
  fs::resize_file(dir.wal(), fs::file_size(dir.wal()) - 3);  // the write never finished
  Persistent p = sample();
  p.log.clear();
  {
    WalStorage wal(dir.path);
    CHECK(equal(wal.load(), p));  // the vote survives, the half-written entries do not
    Output out;
    out.log_from = 1;
    wal.save(sample(), out);
  }
  CHECK(equal(WalStorage(dir.path).load(), sample()));

  std::ofstream(dir.wal(), std::ios::app | std::ios::binary) << "garbage";
  CHECK(equal(WalStorage(dir.path).load(), sample()));

  flip_byte(dir.wal(), static_cast<std::streamoff>(fs::file_size(dir.wal())) - 1);
  CHECK(equal(WalStorage(dir.path).load(), p));
}

TEST(wal_refuses_to_start_on_corruption_before_the_end) {
  TempDir dir;
  write_sample(dir.path);
  flip_byte(dir.wal(), 9);  // inside the first record, with good data after it
  bool threw = false;
  try {
    WalStorage wal(dir.path);
  } catch (const std::runtime_error&) {
    threw = true;
  }
  CHECK(threw);
}

TEST(wal_locks_its_directory) {
  TempDir dir;
  WalStorage first(dir.path);
  bool threw = false;
  try {
    WalStorage second(dir.path);
  } catch (const std::runtime_error&) {
    threw = true;
  }
  CHECK(threw);
}

TEST(net_frames_and_messages_round_trip) {
  Message m;
  m.type = MsgType::Append;
  m.from = 1;
  m.to = 2;
  m.term = 3;
  m.log_index = 4;
  m.commit = 5;
  m.read_seq = 6;
  m.entries = {{3, "x"}, {3, ""}};
  const std::string frame = pack(Frame::Raft, encode(m));
  std::string buffer = frame.substr(0, frame.size() - 1), payload;
  Frame type{};
  CHECK(!unpack(buffer, type, payload));  // incomplete
  buffer += frame.back();
  CHECK(unpack(buffer, type, payload) && type == Frame::Raft && buffer.empty());
  const Message back = decode_message(payload);
  CHECK(back.from == 1 && back.to == 2 && back.term == 3 && back.log_index == 4 && back.commit == 5 &&
        back.read_seq == 6 && back.entries == m.entries);
  bool threw = false;
  try {
    decode_message(payload.substr(0, payload.size() - 2));
  } catch (const std::runtime_error&) {
    threw = true;
  }
  CHECK(threw);
}
