#include "raft.h"

#include <algorithm>
#include <cassert>

namespace raftkv {

Raft::Raft(const Config& config, Persistent restored)
    : config_(config), p_(std::move(restored)), rng_(config.seed) {
  if (config_.bugs & kForgetVote) p_.voted_for = kNoNode;
  // Only the snapshot is known to be committed; the leader will tell us the rest.
  commit_ = applied_ = p_.snap_index;
  peers_.resize(static_cast<size_t>(config_.nodes));
  reset_timer();
}

Term Raft::term_at(Index i) const {
  assert(i >= p_.snap_index && i <= last_index());
  return i == p_.snap_index ? p_.snap_term : entry(i).term;
}

void Raft::reset_timer() {
  elapsed_ = 0;
  // Randomness makes it unlikely that two nodes keep splitting the vote.
  // Plain modulo, not std::uniform_int_distribution, whose output differs between libraries.
  timeout_ = config_.election_ticks +
             static_cast<int>(rng_() % static_cast<uint64_t>(config_.election_ticks));
}

void Raft::tick() {
  ++elapsed_;
  if (role_ == Role::Leader) {
    if (elapsed_ >= config_.heartbeat_ticks) {
      elapsed_ = 0;
      want_send_ = true;
    }
  } else if (elapsed_ >= timeout_) {
    campaign();
  }
}

void Raft::become_follower(Term term, int leader) {
  if (term > p_.term) {
    p_.term = term;
    p_.voted_for = kNoNode;  // one vote per term, so a new term frees the vote
    out_.state_changed = true;
  }
  // A leader's `elapsed_` counts heartbeats, so restart it as an election timer.
  if (role_ == Role::Leader) reset_timer();
  role_ = Role::Follower;
  leader_ = leader;
  for (const PendingRead& r : pending_reads_) out_.reads.push_back({r.token, false});
  pending_reads_.clear();
}

void Raft::campaign() {
  role_ = Role::Candidate;
  leader_ = kNoNode;
  ++p_.term;
  p_.voted_for = config_.id;
  out_.state_changed = true;
  reset_timer();
  votes_.assign(static_cast<size_t>(config_.nodes), false);
  votes_[static_cast<size_t>(config_.id)] = true;
  if (majority() == 1) return become_leader();
  for (int peer = 0; peer < config_.nodes; ++peer) {
    if (peer == config_.id) continue;
    Message m;
    m.type = MsgType::RequestVote;
    m.to = peer;
    m.log_index = last_index();
    m.log_term = term_at(last_index());
    send(std::move(m));
  }
}

void Raft::become_leader() {
  role_ = Role::Leader;
  leader_ = config_.id;
  elapsed_ = 0;
  read_seq_ = 0;
  for (Peer& p : peers_) p = Peer{last_index() + 1, 0, 0};
  // A leader may only commit entries of its own term by counting (Raft section 5.4.2).
  // Appending one immediately lets entries from earlier terms commit along with it.
  append(Entry{p_.term, ""});
  advance_commit();
}

std::optional<Index> Raft::propose(std::string command) {
  if (role_ != Role::Leader) return std::nullopt;
  append(Entry{p_.term, std::move(command)});
  Index index = last_index();
  advance_commit();  // a one-node cluster commits at once
  return index;
}

bool Raft::read(uint64_t token) {
  if (role_ != Role::Leader) return false;
  const bool unsafe = config_.bugs & kReadWithoutQuorum;
  // Until an entry of this term commits, commit_ may lag behind what earlier leaders committed.
  if (!unsafe && term_at(commit_) != p_.term) return false;
  if (unsafe || majority() == 1) {
    out_.reads.push_back({token, true});
  } else {
    // Only replies to Appends sent from now on count, hence a fresh sequence number.
    pending_reads_.push_back({token, ++read_seq_});
    want_send_ = true;
  }
  return true;
}

void Raft::append(Entry e) {
  p_.log.push_back(std::move(e));
  mark_log(last_index());
  want_send_ = true;
}

void Raft::truncate_from(Index i) {
  p_.log.resize(i - p_.snap_index - 1);
  mark_log(i);
}

void Raft::mark_log(Index i) {
  if (out_.log_from == 0 || i < out_.log_from) out_.log_from = i;
}

void Raft::send(Message m) {
  m.from = config_.id;
  m.term = p_.term;
  out_.messages.push_back(std::move(m));
}

void Raft::send_append(int peer) {
  Peer& pr = peers_[static_cast<size_t>(peer)];
  Message m;
  m.to = peer;
  m.read_seq = read_seq_;
  if (pr.next <= p_.snap_index) {
    // The entries this follower needs were compacted away.
    m.type = MsgType::Snapshot;
    m.log_index = p_.snap_index;
    m.log_term = p_.snap_term;
    m.snapshot = p_.snapshot;
    pr.next = p_.snap_index + 1;
  } else {
    m.type = MsgType::Append;
    m.log_index = pr.next - 1;
    m.log_term = term_at(m.log_index);
    m.commit = commit_;
    for (Index i = pr.next; i <= last_index() && m.entries.size() < config_.max_batch; ++i)
      m.entries.push_back(entry(i));
    // Pipelining: assume it will arrive, so the next Append carries only newer entries.
    // If it is lost, the follower rejects a later one and on_append_reply backs up.
    pr.next += m.entries.size();
  }
  send(std::move(m));
}

void Raft::step(const Message& m) {
  if (m.term > p_.term) become_follower(m.term, kNoNode);
  if (m.term < p_.term) {
    // Tell a stale sender about the newer term so it steps down.
    if (m.type == MsgType::RequestVote || m.type == MsgType::Append || m.type == MsgType::Snapshot) {
      Message r;
      r.type = m.type == MsgType::RequestVote ? MsgType::VoteReply : MsgType::AppendReply;
      r.to = m.from;
      send(std::move(r));
    }
    return;
  }
  switch (m.type) {
    case MsgType::RequestVote: return on_request_vote(m);
    case MsgType::VoteReply: return on_vote_reply(m);
    case MsgType::Append: return on_append(m);
    case MsgType::AppendReply: return on_append_reply(m);
    case MsgType::Snapshot: return on_snapshot(m);
  }
}

void Raft::on_request_vote(const Message& m) {
  // "Up to date": later last term wins; with equal terms the longer log wins.
  const Term my_term = term_at(last_index());
  const bool up_to_date = (config_.bugs & kSkipUpToDateCheck) || m.log_term > my_term ||
                          (m.log_term == my_term && m.log_index >= last_index());
  Message r;
  r.type = MsgType::VoteReply;
  r.to = m.from;
  r.success = up_to_date && (p_.voted_for == kNoNode || p_.voted_for == m.from);
  if (r.success) {
    p_.voted_for = m.from;
    out_.state_changed = true;
    reset_timer();
  }
  send(std::move(r));
}

void Raft::on_vote_reply(const Message& m) {
  if (role_ != Role::Candidate || !m.success) return;
  votes_[static_cast<size_t>(m.from)] = true;  // a set, so duplicated replies count once
  if (std::count(votes_.begin(), votes_.end(), true) >= majority()) become_leader();
}

void Raft::on_append(const Message& m) {
  become_follower(m.term, m.from);
  reset_timer();
  Message r;
  r.type = MsgType::AppendReply;
  r.to = m.from;
  r.read_seq = m.read_seq;

  const Index prev = m.log_index;
  if (prev > last_index()) {
    r.log_index = last_index() + 1;  // log too short: resume from our end
    return send(std::move(r));
  }
  if (prev > p_.snap_index && term_at(prev) != m.log_term) {
    // Report the whole conflicting term so the leader skips it in one round trip.
    r.log_term = term_at(prev);
    Index first = prev;
    while (first - 1 > p_.snap_index && term_at(first - 1) == r.log_term) --first;
    r.log_index = first;
    return send(std::move(r));
  }

  if ((config_.bugs & kAlwaysTruncate) && prev >= p_.snap_index) truncate_from(prev + 1);
  Index i = prev;
  for (const Entry& e : m.entries) {
    ++i;
    if (i <= p_.snap_index) continue;  // already in the snapshot, hence committed and equal
    // A delayed Append must not delete entries that a newer one already added,
    // so only truncate at a real conflict.
    if (i <= last_index()) {
      if (term_at(i) == e.term) continue;
      truncate_from(i);
    }
    append(e);
  }
  // Entries past `i` were not checked against the leader, so do not commit beyond it.
  commit_ = std::max(commit_, std::min(m.commit, i));
  r.success = true;
  r.match = i;
  send(std::move(r));
}

void Raft::on_snapshot(const Message& m) {
  become_follower(m.term, m.from);
  reset_timer();
  const Index index = m.log_index;
  if (index > commit_) {
    // Keep any entries that follow the snapshot; otherwise the whole log is obsolete.
    if (index <= last_index() && term_at(index) == m.log_term) {
      p_.log.erase(p_.log.begin(), p_.log.begin() + static_cast<long>(index - p_.snap_index));
    } else {
      p_.log.clear();
    }
    p_.snap_index = index;
    p_.snap_term = m.log_term;
    p_.snapshot = m.snapshot;
    commit_ = index;
    out_.snapshot_changed = true;
    out_.restore = true;
  }
  Message r;
  r.type = MsgType::AppendReply;
  r.to = m.from;
  r.success = true;
  r.match = index;
  r.read_seq = m.read_seq;
  send(std::move(r));
}

void Raft::on_append_reply(const Message& m) {
  if (role_ != Role::Leader) return;
  Peer& pr = peers_[static_cast<size_t>(m.from)];
  // Even a rejection proves the follower still accepts us as leader of this term.
  pr.read_ack = std::max(pr.read_ack, m.read_seq);
  check_reads();
  if (m.success) {
    // max() because replies can arrive out of order.
    pr.match = std::max(pr.match, m.match);
    pr.next = std::max(pr.next, pr.match + 1);
    advance_commit();
    if (pr.next <= last_index()) send_append(m.from);
  } else {
    Index next = m.log_index;
    if (m.log_term != 0) {
      // If we also have the follower's conflicting term, continue after our last entry of it.
      for (Index i = last_index(); i > p_.snap_index; --i) {
        if (term_at(i) == m.log_term) {
          next = i + 1;
          break;
        }
      }
    }
    pr.next = std::clamp(next, pr.match + 1, last_index() + 1);
    send_append(m.from);
  }
}

void Raft::advance_commit() {
  for (Index n = last_index(); n > commit_; --n) {
    if (!(config_.bugs & kCommitOldTerm) && term_at(n) != p_.term) break;
    int replicas = 1;  // ourselves
    for (int peer = 0; peer < config_.nodes; ++peer)
      if (peer != config_.id && peers_[static_cast<size_t>(peer)].match >= n) ++replicas;
    if (replicas >= majority()) {
      commit_ = n;
      break;
    }
  }
}

void Raft::check_reads() {
  while (!pending_reads_.empty()) {
    int acks = 1;
    for (int peer = 0; peer < config_.nodes; ++peer)
      if (peer != config_.id && peers_[static_cast<size_t>(peer)].read_ack >= pending_reads_.front().seq)
        ++acks;
    if (acks < majority()) return;
    out_.reads.push_back({pending_reads_.front().token, true});
    pending_reads_.pop_front();
  }
}

void Raft::compact(Index index, std::string snapshot) {
  if (index <= p_.snap_index || index > applied_) return;
  const Term term = term_at(index);
  p_.log.erase(p_.log.begin(), p_.log.begin() + static_cast<long>(index - p_.snap_index));
  p_.snap_index = index;
  p_.snap_term = term;
  p_.snapshot = std::move(snapshot);
  out_.snapshot_changed = true;
}

Output Raft::take_output() {
  if (want_send_ && role_ == Role::Leader) {
    for (int peer = 0; peer < config_.nodes; ++peer)
      if (peer != config_.id) send_append(peer);
  }
  want_send_ = false;
  if (out_.restore) applied_ = p_.snap_index;
  while (applied_ < commit_) {
    ++applied_;
    out_.committed.emplace_back(applied_, entry(applied_));
  }
  return std::exchange(out_, Output{});
}

}  // namespace raftkv
