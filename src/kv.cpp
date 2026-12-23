#include "kv.h"

#include "codec.h"

namespace raftkv {

std::string encode(const Command& c) {
  Writer w;
  w.u8(static_cast<uint8_t>(c.op));
  w.u64(c.client);
  w.u64(c.seq);
  w.str(c.key);
  w.str(c.value);
  w.str(c.expected);
  return w.take();
}

Command decode_command(const std::string& bytes) {
  Reader r(bytes);
  Command c;
  const uint8_t op = r.u8();
  if (op > static_cast<uint8_t>(Op::Delete)) throw std::runtime_error("unknown operation");
  c.op = static_cast<Op>(op);
  c.client = r.u64();
  c.seq = r.u64();
  c.key = r.str();
  c.value = r.str();
  c.expected = r.str();
  return c;
}

Result KvStore::get(const std::string& key) const {
  auto it = data_.find(key);
  if (it == data_.end()) return {false, ""};
  return {true, it->second};
}

Result KvStore::apply(const Command& c, bool dedup) {
  Session& session = sessions_[c.client];
  // The same command can sit in the log twice if a client retried it, so filter here,
  // where every replica sees the same order and makes the same decision.
  if (dedup && c.seq <= session.seq) return c.seq == session.seq ? session.result : Result{};

  Result result{true, ""};
  switch (c.op) {
    case Op::Get: result = get(c.key); break;
    case Op::Put: data_[c.key] = c.value; break;
    case Op::Append: data_[c.key] += c.value; break;
    case Op::Cas: {
      auto it = data_.find(c.key);
      result.ok = it != data_.end() && it->second == c.expected;
      if (result.ok) it->second = c.value;
      break;
    }
    case Op::Delete: result.ok = data_.erase(c.key) > 0; break;
  }
  session = {c.seq, result};
  return result;
}

std::string KvStore::serialize() const {
  Writer w;
  w.u64(data_.size());
  for (const auto& [key, value] : data_) {
    w.str(key);
    w.str(value);
  }
  // Sessions must travel with the data, or a restored replica would apply a retry again.
  w.u64(sessions_.size());
  for (const auto& [client, s] : sessions_) {
    w.u64(client);
    w.u64(s.seq);
    w.u8(s.result.ok);
    w.str(s.result.value);
  }
  return w.take();
}

void KvStore::restore(const std::string& bytes) {
  data_.clear();
  sessions_.clear();
  Reader r(bytes);
  for (uint64_t n = r.u64(); n > 0; --n) {
    std::string key = r.str();
    data_[std::move(key)] = r.str();
  }
  for (uint64_t n = r.u64(); n > 0; --n) {
    const uint64_t client = r.u64();
    Session& s = sessions_[client];
    s.seq = r.u64();
    s.result.ok = r.u8() != 0;
    s.result.value = r.str();
  }
}

}  // namespace raftkv
