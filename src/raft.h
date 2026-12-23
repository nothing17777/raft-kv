// The Raft consensus algorithm as a pure state machine: no threads, clocks, sockets or files.
// The caller feeds it ticks, messages and proposals, then collects what to do from take_output().
#pragma once
#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace raftkv {

using Index = uint64_t;  // log positions start at 1; 0 means "before the log"
using Term = uint64_t;
constexpr int kNoNode = -1;

struct Entry {
  Term term = 0;
  std::string command;  // empty for the no-op a new leader appends
  bool operator==(const Entry&) const = default;
};

enum class MsgType : uint8_t { RequestVote, VoteReply, Append, AppendReply, Snapshot };

struct Message {
  MsgType type{};
  int from = 0;
  int to = 0;
  Term term = 0;
  // RequestVote: candidate's last entry. Append: the entry just before `entries`.
  // Snapshot: last entry covered. Rejected AppendReply: where the logs disagree.
  Index log_index = 0;
  Term log_term = 0;
  Index commit = 0;       // Append: leader's commit index
  bool success = false;   // VoteReply, AppendReply
  Index match = 0;        // AppendReply: highest index known to be replicated
  uint64_t read_seq = 0;  // echoed by followers to confirm leadership for reads
  std::vector<Entry> entries;
  std::string snapshot;
};

// Everything that must survive a crash.
struct Persistent {
  Term term = 0;
  int voted_for = kNoNode;
  Index snap_index = 0;  // the log up to here is replaced by `snapshot`
  Term snap_term = 0;
  std::string snapshot;
  std::vector<Entry> log;  // log[0] has index snap_index + 1
};

// Deliberate mistakes, switched on only by tests to show the simulator can catch them.
enum Bug : unsigned {
  kNoBugs = 0,
  kCommitOldTerm = 1,       // commit earlier-term entries by counting replicas (paper figure 8)
  kForgetVote = 2,          // votedFor is lost on restart
  kSkipUpToDateCheck = 4,   // vote for candidates whose log is behind
  kAlwaysTruncate = 8,      // followers cut their log at prev even if the entries already match
  kReadWithoutQuorum = 16,  // leader answers reads without confirming it is still leader
  kNoDedup = 32,            // retried client writes are applied twice
};

struct Config {
  int id = 0;
  int nodes = 3;
  int election_ticks = 10;  // timeout is random in [election_ticks, 2 * election_ticks)
  int heartbeat_ticks = 3;
  size_t max_batch = 64;  // entries per Append
  uint64_t seed = 1;
  unsigned bugs = kNoBugs;
};

struct ReadState {
  uint64_t token;  // the caller's name for this read
  bool ok;         // false: leadership was lost, retry elsewhere
};

// The caller must write the changed state to disk BEFORE sending messages or acting on commits.
struct Output {
  std::vector<Message> messages;
  std::vector<std::pair<Index, Entry>> committed;  // apply in this order
  std::vector<ReadState> reads;                    // answer after applying `committed`
  bool state_changed = false;                      // term or voted_for
  Index log_from = 0;                              // log rewritten from this index; 0 = unchanged
  bool snapshot_changed = false;
  bool restore = false;  // reload the state machine from the snapshot before `committed`
};

enum class Role : uint8_t { Follower, Candidate, Leader };

class Raft {
 public:
  Raft(const Config& config, Persistent restored);

  void tick();
  void step(const Message& m);
  // Returns the index the command will have if it commits, or nothing if not leader.
  std::optional<Index> propose(std::string command);
  // Linearizable read (ReadIndex). False if this node cannot serve it right now.
  bool read(uint64_t token);
  // Drops the log up to `index`; `snapshot` is the state machine after applying it.
  void compact(Index index, std::string snapshot);
  Output take_output();

  const Persistent& state() const { return p_; }
  Role role() const { return role_; }
  int leader() const { return leader_; }
  Index commit_index() const { return commit_; }
  Index applied_index() const { return applied_; }
  Index last_index() const { return p_.snap_index + p_.log.size(); }
  Term term_at(Index i) const;  // requires snap_index <= i <= last_index

 private:
  struct Peer {
    Index next = 1;
    Index match = 0;
    uint64_t read_ack = 0;
  };
  struct PendingRead {
    uint64_t token;
    uint64_t seq;
  };

  int majority() const { return config_.nodes / 2 + 1; }
  const Entry& entry(Index i) const { return p_.log[i - p_.snap_index - 1]; }
  void reset_timer();
  void become_follower(Term term, int leader);
  void campaign();
  void become_leader();
  void append(Entry e);
  void truncate_from(Index i);
  void mark_log(Index i);
  void send(Message m);
  void send_append(int peer);
  void advance_commit();
  void check_reads();
  void on_request_vote(const Message& m);
  void on_vote_reply(const Message& m);
  void on_append(const Message& m);
  void on_append_reply(const Message& m);
  void on_snapshot(const Message& m);

  Config config_;
  Persistent p_;
  std::mt19937_64 rng_;
  Role role_ = Role::Follower;
  int leader_ = kNoNode;
  Index commit_ = 0;
  Index applied_ = 0;  // highest index handed to the caller
  int elapsed_ = 0;
  int timeout_ = 0;
  std::vector<bool> votes_;
  std::vector<Peer> peers_;
  std::deque<PendingRead> pending_reads_;
  uint64_t read_seq_ = 0;
  bool want_send_ = false;  // batch every proposal since the last take_output into one Append
  Output out_;
};

}  // namespace raftkv
