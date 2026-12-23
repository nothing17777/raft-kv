#include "linearizability.h"

#include <algorithm>
#include <optional>
#include <string>
#include <unordered_set>

namespace raftkv {
namespace {

using Value = std::optional<std::string>;  // the key's value; empty means absent

// The sequential specification. Written separately from KvStore on purpose: a checker that
// reused the code under test would agree with its mistakes.
Result model(Value& v, const Command& c) {
  switch (c.op) {
    case Op::Get: return v ? Result{true, *v} : Result{false, ""};
    case Op::Put: v = c.value; return {true, ""};
    case Op::Append: v = v.value_or("") + c.value; return {true, ""};
    case Op::Cas:
      if (v != c.expected) return {false, ""};
      v = c.value;
      return {true, ""};
    case Op::Delete: {
      const bool existed = v.has_value();
      v.reset();
      return {existed, ""};
    }
  }
  return {};
}

struct Search {
  std::vector<HistoryOp> ops;  // sorted by call time
  std::string done;            // done[i] == '1' once ops[i] is placed in the order
  std::unordered_set<std::string> seen;
  size_t completed_left = 0;
  size_t max_states;

  Verdict run(const Value& value) {
    if (completed_left == 0) return Verdict::Ok;  // pending operations may simply never happen
    // The same set of placed operations with the same value has the same future.
    if (!seen.insert(done + (value ? "=" + *value : "")).second) return Verdict::Illegal;
    if (seen.size() > max_states) return Verdict::GaveUp;

    // An operation can go next only if no unplaced operation finished before it started.
    uint64_t first_return = kPending;
    for (size_t i = 0; i < ops.size(); ++i)
      if (done[i] == '0') first_return = std::min(first_return, ops[i].ret);

    for (size_t i = 0; i < ops.size() && ops[i].call < first_return; ++i) {
      if (done[i] == '1') continue;
      const bool completed = ops[i].ret != kPending;
      Value next = value;
      const Result result = model(next, ops[i].command);
      if (completed && !(result == ops[i].result)) continue;
      done[i] = '1';
      completed_left -= completed;
      const Verdict verdict = run(next);
      done[i] = '0';
      completed_left += completed;
      if (verdict != Verdict::Illegal) return verdict;
    }
    return Verdict::Illegal;
  }
};

}  // namespace

Verdict check_key_history(std::vector<HistoryOp> history, size_t max_states) {
  // A read that never returned constrains nothing.
  std::erase_if(history, [](const HistoryOp& op) {
    return op.ret == kPending && op.command.op == Op::Get;
  });
  std::stable_sort(history.begin(), history.end(),
                   [](const HistoryOp& a, const HistoryOp& b) { return a.call < b.call; });
  Search search{std::move(history), "", {}, 0, max_states};
  search.done.assign(search.ops.size(), '0');
  for (const HistoryOp& op : search.ops) search.completed_left += op.ret != kPending;
  return search.run(std::nullopt);
}

}  // namespace raftkv
