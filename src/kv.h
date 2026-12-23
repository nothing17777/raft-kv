// The replicated state machine: a string map with exactly-once client sessions.
#pragma once
#include <cstdint>
#include <map>
#include <string>

namespace raftkv {

enum class Op : uint8_t { Get, Put, Append, Cas, Delete };

struct Command {
  Op op = Op::Get;
  uint64_t client = 0;  // session id
  uint64_t seq = 0;     // increases by one per write of this client; retries reuse it
  std::string key;
  std::string value;
  std::string expected;  // Cas only
};

struct Result {
  bool ok = false;    // Get/Delete: key existed. Cas: swapped.
  std::string value;  // Get only
  bool operator==(const Result&) const = default;
};

std::string encode(const Command& c);
Command decode_command(const std::string& bytes);

class KvStore {
 public:
  // `dedup` is false only when a test injects the kNoDedup bug.
  Result apply(const Command& c, bool dedup = true);
  Result get(const std::string& key) const;
  std::string serialize() const;  // data and sessions, for snapshots
  void restore(const std::string& bytes);

 private:
  struct Session {
    uint64_t seq = 0;
    Result result;  // returned again if the client retries `seq`
  };
  // Ordered maps so that equal states serialize to equal bytes.
  std::map<std::string, std::string> data_;
  std::map<uint64_t, Session> sessions_;
};

}  // namespace raftkv
