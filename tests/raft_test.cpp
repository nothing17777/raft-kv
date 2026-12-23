// Chosen scenarios for the core: each test decides which messages arrive.
#include <deque>
#include <memory>

#include "raft.h"
#include "test.h"

using namespace raftkv;

namespace {

Config config(int id, int nodes = 3, unsigned bugs = kNoBugs) {
  Config c;
  c.id = id;
  c.nodes = nodes;
  c.seed = static_cast<uint64_t>(id) + 1;
  c.bugs = bugs;
  return c;
}

struct Cluster {
  std::vector<std::unique_ptr<Raft>> nodes;
  std::vector<bool> cut = std::vector<bool>(3, false);  // messages to and from are lost
  std::deque<Message> wire;
  int rejections = 0;
  int snapshots = 0;

  Cluster() {
    for (int i = 0; i < 3; ++i) nodes.push_back(std::make_unique<Raft>(config(i), Persistent{}));
  }
  Raft& operator[](int i) { return *nodes[static_cast<size_t>(i)]; }
  void collect(int i) {
    for (Message& m : (*this)[i].take_output().messages) wire.push_back(std::move(m));
  }
  void settle() {
    for (int i = 0; i < 3; ++i) collect(i);
    while (!wire.empty()) {
      const Message m = wire.front();
      wire.pop_front();
      if (cut[static_cast<size_t>(m.from)] || cut[static_cast<size_t>(m.to)]) continue;
      rejections += m.type == MsgType::AppendReply && !m.success;
      snapshots += m.type == MsgType::Snapshot;
      (*this)[m.to].step(m);
      collect(m.to);
    }
  }
  // Only node i's clock advances, so it is the only candidate.
  void elect(int i) {
    const Term before = (*this)[i].state().term;
    while ((*this)[i].state().term == before) (*this)[i].tick();
    settle();
  }
  void heartbeat(int i) {
    for (int t = 0; t < 3; ++t) (*this)[i].tick();
    settle();
  }
};

Persistent with_log(Term term, std::initializer_list<Term> entry_terms) {
  Persistent p;
  p.term = term;
  for (Term t : entry_terms) p.log.push_back({t, "cmd" + std::to_string(t)});
  return p;
}

Message reply(MsgType type, int from, Term term, Index match = 0) {
  Message m;
  m.type = type;
  m.from = from;
  m.term = term;
  m.success = true;
  m.match = match;
  return m;
}

// Makes `node` leader with node 1's vote and discards what it sent.
void win_election(Raft& node) {
  while (node.role() != Role::Candidate) node.tick();
  node.step(reply(MsgType::VoteReply, 1, node.state().term));
  node.take_output();
}

}  // namespace

TEST(raft_elects_a_leader_and_replicates) {
  Cluster c;
  c.elect(0);
  CHECK(c[0].role() == Role::Leader);
  CHECK(c[1].leader() == 0 && c[2].leader() == 0);
  CHECK(c[0].propose("a") == std::optional<Index>(2));  // index 1 is the new leader's no-op
  c.settle();
  c.heartbeat(0);  // followers learn the commit index
  for (int i = 0; i < 3; ++i) CHECK(c[i].commit_index() == 2 && c[i].state().log[1].command == "a");
  CHECK(!c[1].propose("b").has_value());
}

TEST(raft_refuses_vote_to_candidate_with_older_log) {
  for (unsigned bugs : {unsigned{kNoBugs}, unsigned{kSkipUpToDateCheck}}) {
    Raft voter(config(0, 3, bugs), with_log(2, {1, 2}));
    Message ask;
    ask.type = MsgType::RequestVote;
    ask.from = 1;
    ask.term = 3;
    ask.log_index = 5;  // longer, but its last term is older
    ask.log_term = 1;
    voter.step(ask);
    CHECK(voter.take_output().messages.at(0).success == (bugs == kSkipUpToDateCheck));
  }
}

TEST(raft_votes_once_per_term_even_across_a_restart) {
  Raft first(config(0), Persistent{});
  Message ask;
  ask.type = MsgType::RequestVote;
  ask.from = 1;
  ask.term = 1;
  first.step(ask);
  CHECK(first.take_output().messages.at(0).success);
  Raft restarted(config(0), first.state());
  ask.from = 2;
  restarted.step(ask);
  CHECK(!restarted.take_output().messages.at(0).success);
}

TEST(raft_commits_old_term_entries_only_through_a_new_one) {
  for (unsigned bugs : {unsigned{kNoBugs}, unsigned{kCommitOldTerm}}) {
    Raft leader(config(0, 3, bugs), with_log(3, {1, 2}));
    win_election(leader);  // term 4; its no-op is index 3
    leader.step(reply(MsgType::AppendReply, 1, 4, 2));
    // Index 2 is on a majority, but a later leader could still overwrite it (figure 8).
    CHECK(leader.commit_index() == (bugs ? 2u : 0u));
    leader.step(reply(MsgType::AppendReply, 1, 4, 3));
    CHECK(leader.commit_index() == 3);
  }
}

TEST(raft_backs_up_over_a_whole_conflicting_term_in_one_round_trip) {
  Cluster c;
  c.nodes[0] = std::make_unique<Raft>(config(0), with_log(3, {1, 1, 3, 3, 3}));
  c.nodes[1] = std::make_unique<Raft>(config(1), with_log(2, {1, 1, 2, 2, 2}));
  c.cut[2] = true;
  c.elect(0);
  CHECK(c[0].role() == Role::Leader);
  CHECK(c.rejections == 1);  // one per conflicting term, not one per entry
  CHECK(c[1].last_index() == c[0].last_index());
  for (Index i = 1; i <= c[0].last_index(); ++i) CHECK(c[1].term_at(i) == c[0].term_at(i));
}

TEST(raft_delayed_append_does_not_remove_newer_entries) {
  Raft follower(config(1), Persistent{});
  Message m;
  m.type = MsgType::Append;
  m.term = 1;
  m.entries = {{1, "a"}, {1, "b"}, {1, "c"}};
  follower.step(m);
  m.entries = {{1, "a"}};  // sent earlier, arrives later
  follower.step(m);
  CHECK(follower.last_index() == 3);
}

TEST(raft_sends_a_snapshot_to_a_follower_that_is_far_behind) {
  Cluster c;
  c.elect(0);
  c.cut[2] = true;
  for (const char* command : {"a", "b", "c"}) c[0].propose(command);
  c.settle();
  c[0].compact(c[0].applied_index(), "state");
  CHECK(c[0].state().log.empty() && c[0].state().snap_index == 4);
  c.cut[2] = false;
  c.heartbeat(0);
  CHECK(c.snapshots >= 1);
  CHECK(c[2].state().snapshot == "state" && c[2].commit_index() == 4);
  c[0].propose("d");
  c.settle();
  CHECK(c[2].last_index() == 5);
}

TEST(raft_deposed_leader_cannot_serve_reads) {
  Cluster c;
  c.elect(0);
  CHECK(c[0].read(1));
  c[0].tick();
  c.settle();  // followers answer, so the first read is confirmed

  c.cut[0] = true;
  c.elect(1);  // the others move on without node 0
  CHECK(c[0].role() == Role::Leader && c[1].role() == Role::Leader);
  CHECK(c[0].read(2));
  Output out = c[0].take_output();
  CHECK(out.reads.empty());  // no majority, no answer

  c.cut[0] = false;
  c[1].tick();
  c[1].tick();
  c[1].tick();
  c.collect(1);
  for (const Message& m : c.wire)
    if (m.to == 0) c[0].step(m);
  out = c[0].take_output();
  CHECK(out.reads.size() == 1 && out.reads[0].token == 2 && !out.reads[0].ok);
}
