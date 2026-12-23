// Linearizability checker for the operations on one key (Wing & Gong search with memoisation).
// Linearizability composes, so a history is correct if every key's history is correct on its own.
#pragma once
#include <cstdint>
#include <vector>

#include "kv.h"

namespace raftkv {

constexpr uint64_t kPending = UINT64_MAX;

struct HistoryOp {
  uint64_t call = 0;
  uint64_t ret = kPending;  // kPending: no reply, so it may or may not have happened
  Command command;
  Result result;
};

enum class Verdict { Ok, Illegal, GaveUp };

Verdict check_key_history(std::vector<HistoryOp> history, size_t max_states = 2'000'000);

}  // namespace raftkv
