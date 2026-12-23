#include "node.h"

#include <cassert>

namespace raftkv {

void MemStorage::save(const Persistent& state, const Output& out) {
  if (out.state_changed) {
    disk_.term = state.term;
    disk_.voted_for = state.voted_for;
  }
  if (out.snapshot_changed) {
    disk_.snap_index = state.snap_index;
    disk_.snap_term = state.snap_term;
    disk_.snapshot = state.snapshot;
    disk_.log = state.log;
  } else if (out.log_from != 0) {
    const size_t keep = out.log_from - state.snap_index - 1;
    assert(keep <= disk_.log.size());
    disk_.log.resize(keep);
    disk_.log.insert(disk_.log.end(), state.log.begin() + static_cast<long>(keep), state.log.end());
  }
}

Node::Node(const Config& config, Storage& storage, size_t compact_after)
    : storage_(storage),
      raft_(config, storage.load()),
      dedup_(!(config.bugs & kNoDedup)),
      compact_after_(compact_after) {
  if (!raft_.state().snapshot.empty()) kv_.restore(raft_.state().snapshot);
}

void Node::request(uint64_t token, const Command& c) {
  if (c.op == Op::Get) {
    if (raft_.read(token)) {
      reads_[token] = c.key;
      return;
    }
  } else if (auto index = raft_.propose(encode(c))) {
    writes_[*index] = {raft_.state().term, token};
    return;
  }
  rejected_.push_back({token, false, raft_.leader(), {}});
}

NodeOutput Node::drain() {
  Output out = raft_.take_output();
  storage_.save(raft_.state(), out);  // first: nothing below may escape before it is durable

  NodeOutput result;
  result.replies = std::exchange(rejected_, {});
  if (out.restore) {
    kv_.restore(raft_.state().snapshot);
    // Writes covered by the snapshot will never be applied one by one; let clients retry.
    while (!writes_.empty() && writes_.begin()->first <= raft_.state().snap_index) {
      result.replies.push_back({writes_.begin()->second.token, false, raft_.leader(), {}});
      writes_.erase(writes_.begin());
    }
  }
  for (const auto& [index, entry] : out.committed) {
    Result applied;
    if (!entry.command.empty()) applied = kv_.apply(decode_command(entry.command), dedup_);
    if (auto it = writes_.find(index); it != writes_.end()) {
      // A different term means another leader put its own entry in our slot.
      const bool ours = it->second.term == entry.term;
      result.replies.push_back({it->second.token, ours, raft_.leader(), ours ? applied : Result{}});
      writes_.erase(it);
    }
  }
  for (const ReadState& read : out.reads) {
    auto it = reads_.find(read.token);
    if (it == reads_.end()) continue;
    result.replies.push_back(
        {read.token, read.ok, raft_.leader(), read.ok ? kv_.get(it->second) : Result{}});
    reads_.erase(it);
  }
  result.messages = std::move(out.messages);
  result.applied = std::move(out.committed);

  if (raft_.state().log.size() >= compact_after_) {
    raft_.compact(raft_.applied_index(), kv_.serialize());
    const Output compaction = raft_.take_output();
    assert(compaction.messages.empty() && compaction.committed.empty());
    if (compaction.snapshot_changed) storage_.save(raft_.state(), compaction);
  }
  return result;
}

}  // namespace raftkv
