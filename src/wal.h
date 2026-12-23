// Durable storage for one server: an append-only write-ahead log with a checksum per record.
#pragma once
#include <string>

#include "node.h"

namespace raftkv {

class WalStorage : public Storage {
 public:
  // Creates `dir` if needed, locks it, and replays the log. Throws on damage that a crash
  // during the last write cannot explain. `full_sync` false skips the macOS drive-cache flush:
  // data then survives a killed process but not a power cut. Used for benchmarking.
  explicit WalStorage(std::string dir, bool full_sync = true);
  ~WalStorage() override;
  WalStorage(const WalStorage&) = delete;
  WalStorage& operator=(const WalStorage&) = delete;

  Persistent load() override { return recovered_; }
  void save(const Persistent& state, const Output& out) override;

 private:
  void replay();
  void rewrite(const Persistent& state);
  void sync(int fd) const;
  void sync_dir(const std::string& dir) const;
  std::string path() const { return dir_ + "/wal"; }

  std::string dir_;
  [[maybe_unused]] bool full_sync_;  // only macOS has a weaker sync to choose
  Persistent recovered_;
  int fd_ = -1;
  int lock_fd_ = -1;
};

}  // namespace raftkv
