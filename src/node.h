// One replica: Raft, the key-value store and stable storage wired together.
// The simulator and the TCP server both drive this class, so the tests cover the server's logic.
#pragma once
#include <map>

#include "kv.h"
#include "raft.h"

namespace raftkv {

class Storage {
 public:
  virtual ~Storage() = default;
  virtual Persistent load() = 0;
  // Must not return until the changes described by `out` are durable.
  virtual void save(const Persistent& state, const Output& out) = 0;
};

// The simulator's "disk". It copies only what `Output` says changed, so a mistake in that
// change tracking shows up as lost data after a simulated crash.
class MemStorage : public Storage {
 public:
  Persistent load() override { return disk_; }
  void save(const Persistent& state, const Output& out) override;

 private:
  Persistent disk_;
};

struct Reply {
  uint64_t token = 0;
  bool ok = false;  // false: not leader or leadership lost, retry
  int leader = kNoNode;
  Result result;
};

struct NodeOutput {
  std::vector<Message> messages;
  std::vector<Reply> replies;
  std::vector<std::pair<Index, Entry>> applied;
};

class Node {
 public:
  // Takes a snapshot once the log holds `compact_after` entries.
  Node(const Config& config, Storage& storage, size_t compact_after);

  void tick() { raft_.tick(); }
  void step(const Message& m) { raft_.step(m); }
  void request(uint64_t token, const Command& c);
  // Persists, applies, and returns what may now be sent. Call after one or more inputs.
  NodeOutput drain();

  const Raft& raft() const { return raft_; }
  const KvStore& kv() const { return kv_; }

 private:
  struct Waiting {
    Term term;
    uint64_t token;
  };

  Storage& storage_;
  Raft raft_;
  KvStore kv_;
  bool dedup_;
  size_t compact_after_;
  std::map<Index, Waiting> writes_;          // proposed, waiting to commit
  std::map<uint64_t, std::string> reads_;    // token -> key, waiting for leadership proof
  std::vector<Reply> rejected_;
};

}  // namespace raftkv
