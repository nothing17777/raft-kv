#include "kv.h"
#include "linearizability.h"
#include "test.h"

using namespace raftkv;

namespace {

Command cmd(Op op, uint64_t seq, const std::string& value = "", const std::string& expected = "") {
  return {op, 7, seq, "k", value, expected};
}

HistoryOp op(uint64_t call, uint64_t ret, Command c, Result result = {true, ""}) {
  return {call, ret, std::move(c), std::move(result)};
}

}  // namespace

TEST(kv_applies_each_sequence_number_once) {
  KvStore kv;
  kv.apply(cmd(Op::Append, 1, "a"));
  kv.apply(cmd(Op::Append, 1, "a"));  // a retry
  CHECK(kv.get("k").value == "a");
  CHECK(kv.apply(cmd(Op::Cas, 2, "b", "a")).ok);
  CHECK(kv.apply(cmd(Op::Cas, 2, "b", "a")).ok);  // the retry gets the original answer
  CHECK(!kv.apply(cmd(Op::Cas, 3, "c", "a")).ok);
  CHECK(kv.apply(cmd(Op::Delete, 4)).ok);
  CHECK(!kv.apply(cmd(Op::Delete, 5)).ok);
  CHECK(!kv.get("k").ok);
}

TEST(kv_snapshot_keeps_data_and_sessions) {
  KvStore kv;
  kv.apply(cmd(Op::Append, 1, "a"));
  KvStore copy;
  copy.restore(kv.serialize());
  copy.apply(cmd(Op::Append, 1, "a"));
  CHECK(copy.get("k").value == "a");
  CHECK(copy.serialize() == kv.serialize());
}

TEST(kv_command_round_trips_through_bytes) {
  const Command in = cmd(Op::Cas, 9, std::string("v\0w", 3), "old");
  const Command out = decode_command(encode(in));
  CHECK(out.op == in.op && out.client == 7 && out.seq == 9 && out.value == in.value &&
        out.expected == "old" && out.key == "k");
}

TEST(checker_accepts_concurrent_read_of_either_value) {
  for (const char* seen : {"a", "b"}) {
    const std::vector<HistoryOp> history = {
        op(1, 2, cmd(Op::Put, 1, "a")), op(3, 6, cmd(Op::Put, 2, "b")),
        op(4, 5, cmd(Op::Get, 0), {true, seen})};
    CHECK(check_key_history(history) == Verdict::Ok);
  }
}

TEST(checker_rejects_a_stale_read) {
  const std::vector<HistoryOp> history = {
      op(1, 2, cmd(Op::Put, 1, "a")), op(3, 4, cmd(Op::Put, 2, "b")),
      op(5, 6, cmd(Op::Get, 0), {true, "a"})};
  CHECK(check_key_history(history) == Verdict::Illegal);
}

TEST(checker_rejects_a_write_applied_twice) {
  const std::vector<HistoryOp> history = {op(1, 2, cmd(Op::Append, 1, "a")),
                                          op(3, 4, cmd(Op::Get, 0), {true, "aa"})};
  CHECK(check_key_history(history) == Verdict::Illegal);
}

TEST(checker_lets_an_unanswered_write_happen_late_or_never) {
  const HistoryOp lost = op(1, kPending, cmd(Op::Put, 1, "a"));
  CHECK(check_key_history({lost, op(2, 3, cmd(Op::Get, 0), {false, ""}),
                           op(4, 5, cmd(Op::Get, 0), {true, "a"})}) == Verdict::Ok);
  CHECK(check_key_history({lost, op(2, 3, cmd(Op::Get, 0), {false, ""})}) == Verdict::Ok);
  // But once observed it cannot be unwritten.
  CHECK(check_key_history({lost, op(2, 3, cmd(Op::Get, 0), {true, "a"}),
                           op(4, 5, cmd(Op::Get, 0), {false, ""})}) == Verdict::Illegal);
}
