// Framing and message encoding for TCP on 127.0.0.1.
#pragma once
#include <cstdint>
#include <string>
#include <string_view>

#include "node.h"

namespace raftkv {

enum class Frame : uint8_t { Raft = 1, Request, Reply, StatusRequest, Status };

struct Status {
  Role role = Role::Follower;
  Term term = 0;
  int leader = kNoNode;
  Index commit = 0;
  Index applied = 0;
  Index snapshot = 0;
  Index last = 0;
};

// A frame is a 4-byte length, a type byte and the payload.
std::string pack(Frame type, std::string_view payload);
// Moves one complete frame out of `buffer`; false if more bytes are needed.
bool unpack(std::string& buffer, Frame& type, std::string& payload);

std::string encode(const Message& m);
Message decode_message(std::string_view bytes);
std::string encode(const Reply& r);
Reply decode_reply(std::string_view bytes);
std::string encode(const Status& s);
Status decode_status(std::string_view bytes);

int listen_local(uint16_t port);
// Returns -1 on failure. A non-blocking socket may still be connecting when returned.
int connect_local(uint16_t port, bool non_blocking);

}  // namespace raftkv
