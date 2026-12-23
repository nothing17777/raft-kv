#include "sim.h"

#include <algorithm>
#include <map>
#include <memory>
#include <random>

#include "linearizability.h"
#include "node.h"

namespace raftkv {
namespace {

struct Violation {
  std::string what;
};

uint64_t fnv1a(const std::string& s, uint64_t h = 1469598103934665603ull) {
  for (char c : s) h = (h ^ static_cast<uint8_t>(c)) * 1099511628211ull;
  return h;
}

const char* op_name(Op op) {
  static const char* const names[] = {"get", "put", "append", "cas", "del"};
  return names[static_cast<int>(op)];
}

std::string describe(const Command& c) {
  std::string s = std::string(op_name(c.op)) + " " + c.key;
  if (c.op == Op::Put || c.op == Op::Append || c.op == Op::Cas) s += " " + c.value;
  return s;
}

// Raft's safety properties (figure 3 of the paper), checked against everything seen so far.
class SafetyChecker {
 public:
  void election(Term term, int node, const Raft& raft, uint64_t& wins) {
    auto [it, is_new] = leaders_.emplace(term, node);
    if (it->second != node)
      throw Violation{"election safety: two leaders in term " + std::to_string(term)};
    if (!is_new) return;
    ++wins;
    for (const auto& [index, c] : committed_)
      if (c.committed_in < term) require_contains(raft, index, c);
  }

  // If each (index, term) always carries the same command and predecessor term, then by
  // induction two logs that agree on an (index, term) are identical up to it.
  void log_matching(const Raft& raft) {
    const Persistent& s = raft.state();
    Term prev = s.snap_term;
    for (size_t i = 0; i < s.log.size(); ++i) {
      const Index index = s.snap_index + 1 + i;
      const Entry& e = s.log[i];
      auto [it, is_new] = entries_.try_emplace({index, e.term}, e.command, prev);
      if (!is_new && (it->second.first != e.command || it->second.second != prev))
        throw Violation{"log matching: logs differ at or before index " + std::to_string(index)};
      prev = e.term;
    }
    if (auto it = committed_.find(s.snap_index);
        it != committed_.end() && it->second.entry.term != s.snap_term)
      throw Violation{"state machine safety: snapshot disagrees with committed entry"};
  }

  // Returns true the first time any node commits `index`.
  bool commit(Index index, const Entry& entry, Term node_term) {
    auto [it, is_new] = committed_.try_emplace(index, Committed{entry, node_term});
    if (!is_new && !(it->second.entry == entry))
      throw Violation{"state machine safety: different entries applied at index " +
                      std::to_string(index)};
    return is_new;
  }

  // Every leader of a later term must hold the committed entry.
  void leader_holds(const Raft& leader, Index index) {
    const Committed& c = committed_.at(index);
    if (leader.state().term > c.committed_in) require_contains(leader, index, c);
  }

  void state_machine(Index applied, const KvStore& kv) {
    const uint64_t h = fnv1a(kv.serialize());
    auto [it, is_new] = states_.emplace(applied, h);
    if (it->second != h)
      throw Violation{"state machine safety: replicas differ after index " + std::to_string(applied)};
  }

 private:
  struct Committed {
    Entry entry;
    Term committed_in;
  };
  static void require_contains(const Raft& raft, Index index, const Committed& c) {
    if (index <= raft.state().snap_index) return;  // inside the snapshot
    if (index > raft.last_index() || raft.term_at(index) != c.entry.term)
      throw Violation{"leader completeness: leader of term " + std::to_string(raft.state().term) +
                      " lacks committed index " + std::to_string(index)};
  }

  std::map<Term, int> leaders_;
  std::map<std::pair<Index, Term>, std::pair<std::string, Term>> entries_;
  std::map<Index, Committed> committed_;
  std::map<Index, uint64_t> states_;
};

struct Packet {
  enum Kind { kRaft, kRequest, kReply } kind = kRaft;
  Message msg;
  int node = 0;  // kRequest: destination
  int client = 0;
  uint64_t token = 0;
  Command command;
  Reply reply;
  long trace_id = -1;
};

struct Client {
  Command command;
  bool busy = false;
  uint64_t token = 0;  // of the latest attempt; replies to older attempts still count
  uint64_t first_token = 0;
  size_t history_slot = 0;
  int target = 0;
  int attempts = 0;
  int deadline = 0;
  bool redirected = false;  // target already chosen from a rejection
  uint64_t seq = 0;
  std::map<std::string, std::string> last_seen;  // gives Cas a chance to succeed
};

struct Replica {
  MemStorage disk;
  std::unique_ptr<Node> node;  // null while crashed
};

// Records what the web page needs. Node states are written only when they change.
struct Trace {
  struct Msg {
    int sent, arrives, from, to, type, entries;
    bool lost;
  };
  std::vector<Msg> messages;
  std::vector<std::string> frames;
  std::vector<std::string> events;  // of the current frame
  std::vector<std::string> last_node;
  std::string last_partition;
};

std::string quoted(const std::string& s) { return "\"" + s + "\""; }  // our strings need no escapes

class World {
 public:
  explicit World(const SimOptions& options) : opt_(options), rng_(options.seed) {
    n_ = chance(500) ? 3 : 5;
    drop_ = below(120);  // all rates are per thousand
    duplicate_ = below(60);
    max_delay_ = 1 + static_cast<int>(below(8));
    crash_ = 2 + below(20);
    partition_ = 2 + below(20);
    compact_after_ = 4 + below(30);
    max_batch_ = 1 + below(4);
    replicas_ = std::vector<Replica>(static_cast<size_t>(n_));
    side_.assign(static_cast<size_t>(n_), 0);
    clients_.resize(3);
    trace_.last_node.resize(static_cast<size_t>(n_));
    for (int i = 0; i < n_; ++i) start(i);
  }

  SimResult run() {
    SimResult result;
    try {
      const int total = opt_.fault_ticks + opt_.quiet_ticks;
      for (now_ = 0; now_ < total; ++now_) {
        if (now_ == opt_.fault_ticks) heal_everything();
        if (now_ < opt_.fault_ticks) inject_faults();
        deliver_due();
        for (int i = 0; i < n_; ++i)
          if (alive(i)) input(i, [](Node& node) { node.tick(); });
        drive_clients();
        if (opt_.trace) record_frame();
      }
      check_recovered();
      check_histories();
    } catch (const Violation& v) {
      result.violation = v.what + " (tick " + std::to_string(now_) + ")";
      if (opt_.trace) {
        event("VIOLATION: " + v.what);
        record_frame();
      }
    }
    result.stats = stats_;
    result.digest = digest_;
    if (opt_.trace) result.trace = trace_json(result.violation);
    return result;
  }

 private:
  // All randomness comes from here. Never call it twice in one expression: the order of
  // evaluation is unspecified, and compilers would then produce different runs from one seed.
  uint64_t below(uint64_t n) { return rng_() % n; }
  bool chance(uint64_t per_thousand) { return below(1000) < per_thousand; }

  bool alive(int i) const { return replicas_[static_cast<size_t>(i)].node != nullptr; }
  Node& node(int i) { return *replicas_[static_cast<size_t>(i)].node; }

  void mix(const std::string& s) { digest_ = fnv1a(s, digest_); }
  void event(const std::string& s) {
    mix(s);
    if (opt_.trace) trace_.events.push_back(s);
  }

  void start(int i) {
    Config c;
    c.id = i;
    c.nodes = n_;
    c.max_batch = max_batch_;
    c.seed = rng_();
    c.bugs = opt_.bugs;
    Replica& r = replicas_[static_cast<size_t>(i)];
    r.node = std::make_unique<Node>(c, r.disk, compact_after_);
  }

  void crash(int i) {
    replicas_[static_cast<size_t>(i)].node.reset();  // only the MemStorage survives
    ++stats_.crashes;
    event("crash n" + std::to_string(i));
  }

  int current_leader() {
    for (int i = 0; i < n_; ++i)
      if (alive(i) && node(i).raft().role() == Role::Leader) return i;
    return kNoNode;
  }

  // Crashing or isolating the leader is what exposes most bugs, so aim at it half the time.
  int pick_victim() {
    const int leader = current_leader();
    if (leader != kNoNode && chance(500)) return leader;
    return static_cast<int>(below(static_cast<uint64_t>(n_)));
  }

  void inject_faults() {
    if (chance(crash_)) {
      const int victim = pick_victim();
      if (alive(victim)) crash(victim);
    }
    for (int i = 0; i < n_; ++i) {
      if (!alive(i) && chance(40)) {
        start(i);
        event("restart n" + std::to_string(i));
      }
    }
    if (chance(partition_)) {
      std::fill(side_.begin(), side_.end(), 0);
      side_[static_cast<size_t>(pick_victim())] = 1;
      if (n_ == 5 && chance(600)) side_[below(5)] = 1;
      ++stats_.partitions;
      event("partition");
    } else if (chance(25)) {
      heal();
    }
  }

  void heal() {
    if (std::count(side_.begin(), side_.end(), 0) == n_) return;
    std::fill(side_.begin(), side_.end(), 0);
    event("heal");
  }

  void heal_everything() {
    heal();
    // Raft only promises progress when messages arrive well within an election timeout,
    // so the recovery phase has a healthy network.
    drop_ = duplicate_ = late_ = 0;
    max_delay_ = 2;
    for (int i = 0; i < n_; ++i)
      if (!alive(i)) start(i);
    event("faults stop");
  }

  // Loss, duplication and random delay (which reorders) apply to client traffic too.
  void send(Packet p) {
    int copies = 1;
    if (chance(drop_)) copies = 0;
    else if (chance(duplicate_)) copies = 2;
    if (p.kind == Packet::kRaft) {
      ++stats_.messages;
      stats_.dropped += copies == 0;
      stats_.duplicated += copies == 2;
    }
    for (int i = 0; i < std::max(copies, 1); ++i) {
      int delay = 1 + static_cast<int>(below(static_cast<uint64_t>(max_delay_)));
      if (chance(late_)) delay += 30;  // now and then a message arrives very late
      p.trace_id = -1;
      if (opt_.trace && p.kind == Packet::kRaft) {
        p.trace_id = static_cast<long>(trace_.messages.size());
        trace_.messages.push_back({now_, now_ + delay, p.msg.from, p.msg.to,
                                   static_cast<int>(p.msg.type),
                                   static_cast<int>(p.msg.entries.size()), copies == 0});
      }
      if (copies > 0) wire_.emplace(now_ + delay, p);
    }
  }

  void deliver_due() {
    while (!wire_.empty() && wire_.begin()->first <= now_) {
      Packet p = std::move(wire_.begin()->second);
      wire_.erase(wire_.begin());
      if (p.kind == Packet::kRaft) {
        const bool cut = side_[static_cast<size_t>(p.msg.from)] != side_[static_cast<size_t>(p.msg.to)];
        if (cut || !alive(p.msg.to)) {
          ++stats_.dropped;
          if (p.trace_id >= 0) trace_.messages[static_cast<size_t>(p.trace_id)].lost = true;
          continue;
        }
        mix(std::to_string(p.msg.from) + std::to_string(p.msg.to) + std::to_string(p.msg.term) +
            std::to_string(static_cast<int>(p.msg.type)));
        if (p.msg.type == MsgType::Snapshot) ++stats_.snapshot_messages;
        input(p.msg.to, [&](Node& nd) { nd.step(p.msg); });
      } else if (p.kind == Packet::kRequest) {
        // Clients sit outside the partition, so they can still reach a deposed leader.
        if (!alive(p.node)) continue;
        request_owner_[p.token] = p.client;
        input(p.node, [&](Node& nd) { nd.request(p.token, p.command); });
      } else {
        receive_reply(p.client, p.reply);
      }
    }
  }

  // One node input followed by persistence, sending and all safety checks.
  template <class F>
  void input(int i, F&& f) {
    ++stats_.steps;
    f(node(i));
    // Crash before anything reaches disk: the step, and every message it produced, is lost.
    if (now_ < opt_.fault_ticks && chance(crash_ / 10)) return crash(i);
    NodeOutput out = node(i).drain();
    for (Message& m : out.messages) {
      Packet p;
      p.msg = std::move(m);
      send(std::move(p));
    }
    for (Reply& reply : out.replies) {
      Packet p;
      p.kind = Packet::kReply;
      p.client = request_owner_.at(reply.token);
      p.reply = std::move(reply);
      send(std::move(p));
    }
    check(i, out);
  }

  void check(int i, const NodeOutput& out) {
    const Raft& raft = node(i).raft();
    if (raft.role() == Role::Leader) {
      const uint64_t before = stats_.elections_won;
      safety_.election(raft.state().term, i, raft, stats_.elections_won);
      if (stats_.elections_won != before)
        event("n" + std::to_string(i) + " leads term " + std::to_string(raft.state().term));
    }
    safety_.log_matching(raft);
    for (const auto& [index, entry] : out.applied) {
      mix(entry.command);
      if (!safety_.commit(index, entry, raft.state().term)) continue;
      ++stats_.committed;
      for (int j = 0; j < n_; ++j)
        if (alive(j) && node(j).raft().role() == Role::Leader) safety_.leader_holds(node(j).raft(), index);
    }
    safety_.state_machine(raft.applied_index(), node(i).kv());
  }

  void drive_clients() {
    for (int c = 0; c < static_cast<int>(clients_.size()); ++c) {
      Client& client = clients_[static_cast<size_t>(c)];
      if (!client.busy) {
        if (now_ < opt_.fault_ticks && chance(120)) new_operation(c);
      } else if (now_ >= client.deadline) {
        // Give up only during faults; once they stop every operation must finish.
        if (client.attempts >= 8 && now_ < opt_.fault_ticks) {
          client.busy = false;  // stays pending in the history
          ++stats_.ops_abandoned;
        } else {
          // After silence try anyone; after a rejection go where it pointed.
          if (!client.redirected) client.target = static_cast<int>(below(static_cast<uint64_t>(n_)));
          attempt(c);
        }
      }
    }
  }

  void new_operation(int c) {
    Client& client = clients_[static_cast<size_t>(c)];
    Command& cmd = client.command;
    cmd = {};
    static const char* const keys[] = {"x", "y", "z"};
    cmd.key = keys[below(3)];
    const uint64_t kind = below(100);
    cmd.op = kind < 35 ? Op::Get
             : kind < 55 ? Op::Put
             : kind < 75 ? Op::Append
             : kind < 90 ? Op::Cas
                         : Op::Delete;
    cmd.client = static_cast<uint64_t>(c + 1);
    if (cmd.op != Op::Get) cmd.seq = ++client.seq;
    // Unique values let the checker tell every write apart.
    cmd.value = std::to_string(c) + "." + std::to_string(cmd.seq) + ";";
    cmd.expected = client.last_seen[cmd.key];
    client.busy = true;
    client.attempts = 0;
    client.history_slot = history_[cmd.key].size();
    history_[cmd.key].push_back({++clock_, kPending, cmd, {}});
    client.first_token = next_token_;
    attempt(c);
  }

  void attempt(int c) {
    Client& client = clients_[static_cast<size_t>(c)];
    ++client.attempts;
    client.redirected = false;
    client.deadline = now_ + 40;
    client.token = next_token_++;
    Packet p;
    p.kind = Packet::kRequest;
    p.node = client.target;
    p.client = c;
    p.token = client.token;
    p.command = client.command;
    send(std::move(p));
  }

  void receive_reply(int c, const Reply& reply) {
    Client& client = clients_[static_cast<size_t>(c)];
    if (!client.busy || reply.token < client.first_token) return;  // about an older operation
    if (!reply.ok) {
      if (reply.token != client.token) return;
      // Retry soon, at the hinted leader if there is one.
      client.target = reply.leader != kNoNode && chance(800)
                          ? reply.leader
                          : static_cast<int>(below(static_cast<uint64_t>(n_)));
      client.redirected = true;
      client.deadline = now_ + 5;
      return;
    }
    HistoryOp& op = history_[client.command.key][client.history_slot];
    op.ret = ++clock_;
    op.result = reply.result;
    if (client.command.op == Op::Get) client.last_seen[client.command.key] = reply.result.value;
    client.busy = false;
    ++stats_.ops_completed;
    event("client " + std::to_string(c) + ": " + describe(client.command) + " -> " +
          (client.command.op == Op::Get ? (reply.result.ok ? reply.result.value : "(none)")
                                        : (reply.result.ok ? "ok" : "no")));
  }

  // With faults over, the cluster must elect a leader, finish every request and converge.
  void check_recovered() {
    const int leader = current_leader();
    if (leader == kNoNode) throw Violation{"liveness: no leader after faults stopped"};
    for (const Client& c : clients_)
      if (c.busy) throw Violation{"liveness: request never completed after faults stopped"};
    for (int i = 0; i < n_; ++i)
      if (node(i).raft().applied_index() != node(leader).raft().applied_index())
        throw Violation{"liveness: node " + std::to_string(i) + " did not catch up"};
  }

  void check_histories() {
    for (const auto& [key, history] : history_) {
      const Verdict verdict = check_key_history(history);
      if (verdict == Verdict::Illegal) throw Violation{"linearizability: history of key " + key};
      if (verdict == Verdict::GaveUp) throw Violation{"checker gave up on key " + key};
    }
  }

  void record_frame() {
    std::string frame = "{\"n\":{";
    bool first = true;
    for (int i = 0; i < n_; ++i) {
      std::string s = "null";  // crashed
      if (alive(i)) {
        const Raft& raft = node(i).raft();
        const Persistent& p = raft.state();
        s = "[" + std::to_string(static_cast<int>(raft.role())) + "," + std::to_string(p.term) + "," +
            std::to_string(raft.commit_index()) + "," + std::to_string(p.snap_index) + "," +
            std::to_string(p.voted_for) + ",[";
        for (size_t k = 0; k < p.log.size(); ++k) {
          const std::string& cmd = p.log[k].command;
          s += (k ? "," : "") + std::string("[") + std::to_string(p.log[k].term) + "," +
               quoted(cmd.empty() ? "no-op" : describe(decode_command(cmd))) + "]";
        }
        s += "]]";
      }
      std::string& last = trace_.last_node[static_cast<size_t>(i)];
      if (s == last) continue;
      last = s;
      frame += (first ? "" : ",") + quoted(std::to_string(i)) + ":" + s;
      first = false;
    }
    frame += "}";
    std::string sides;
    for (int s : side_) sides += (sides.empty() ? "" : ",") + std::to_string(s);
    if (sides != trace_.last_partition) {
      frame += ",\"p\":[" + sides + "]";
      trace_.last_partition = sides;
    }
    if (!trace_.events.empty()) {
      frame += ",\"e\":[";
      for (size_t i = 0; i < trace_.events.size(); ++i)
        frame += (i ? "," : "") + quoted(trace_.events[i]);
      frame += "]";
      trace_.events.clear();
    }
    trace_.frames.push_back(frame + "}");
  }

  std::string trace_json(const std::string& violation) const {
    std::string out = "{\"seed\":" + std::to_string(opt_.seed) + ",\"nodes\":" + std::to_string(n_) +
                      ",\"violation\":" + quoted(violation) + ",\n\"frames\":[\n";
    for (size_t i = 0; i < trace_.frames.size(); ++i) out += (i ? ",\n" : "") + trace_.frames[i];
    // Each message: [sent, arrives, from, to, type, entry count, lost]
    out += "],\n\"messages\":[\n";
    for (size_t i = 0; i < trace_.messages.size(); ++i) {
      const Trace::Msg& m = trace_.messages[i];
      out += (i ? ",\n[" : "[") + std::to_string(m.sent) + "," + std::to_string(m.arrives) + "," +
             std::to_string(m.from) + "," + std::to_string(m.to) + "," + std::to_string(m.type) + "," +
             std::to_string(m.entries) + "," + (m.lost ? "1" : "0") + "]";
    }
    return out + "]}\n";
  }

  SimOptions opt_;
  std::mt19937_64 rng_;
  int n_ = 3;
  uint64_t late_ = 10;
  uint64_t drop_ = 0, duplicate_ = 0, crash_ = 0, partition_ = 0;
  int max_delay_ = 1;
  size_t compact_after_ = 8, max_batch_ = 1;
  int now_ = 0;
  uint64_t clock_ = 0;  // orders client calls and returns
  uint64_t next_token_ = 1;
  uint64_t digest_ = 1469598103934665603ull;
  std::vector<Replica> replicas_;
  std::vector<int> side_;  // partition side of each node
  std::multimap<int, Packet> wire_;  // by arrival tick; ties keep insertion order
  std::vector<Client> clients_;
  std::map<uint64_t, int> request_owner_;
  std::map<std::string, std::vector<HistoryOp>> history_;
  SafetyChecker safety_;
  SimStats stats_;
  Trace trace_;
};

}  // namespace

void SimStats::add(const SimStats& o) {
  steps += o.steps;
  messages += o.messages;
  dropped += o.dropped;
  duplicated += o.duplicated;
  crashes += o.crashes;
  partitions += o.partitions;
  elections_won += o.elections_won;
  committed += o.committed;
  snapshot_messages += o.snapshot_messages;
  ops_completed += o.ops_completed;
  ops_abandoned += o.ops_abandoned;
}

SimResult run_sim(const SimOptions& options) { return World(options).run(); }

}  // namespace raftkv
