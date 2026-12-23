#include "net.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "codec.h"

namespace raftkv {
namespace {

constexpr uint32_t kMaxFrame = 64u << 20;  // bigger means garbage (or an oversized snapshot)

sockaddr_in loopback(uint16_t port) {
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  return addr;
}

}  // namespace

std::string pack(Frame type, std::string_view payload) {
  Writer w;
  w.u32(static_cast<uint32_t>(payload.size() + 1));
  w.u8(static_cast<uint8_t>(type));
  std::string out = w.take();
  out += payload;
  return out;
}

bool unpack(std::string& buffer, Frame& type, std::string& payload) {
  if (buffer.size() < 4) return false;
  const uint32_t length = Reader(buffer).u32();
  if (length == 0 || length > kMaxFrame) throw std::runtime_error("bad frame length");
  if (buffer.size() < 4 + length) return false;
  type = static_cast<Frame>(buffer[4]);
  payload = buffer.substr(5, length - 1);
  buffer.erase(0, 4 + length);
  return true;
}

std::string encode(const Message& m) {
  Writer w;
  w.u8(static_cast<uint8_t>(m.type));
  w.u32(static_cast<uint32_t>(m.from));
  w.u32(static_cast<uint32_t>(m.to));
  w.u64(m.term);
  w.u64(m.log_index);
  w.u64(m.log_term);
  w.u64(m.commit);
  w.u8(m.success);
  w.u64(m.match);
  w.u64(m.read_seq);
  w.u32(static_cast<uint32_t>(m.entries.size()));
  for (const Entry& e : m.entries) {
    w.u64(e.term);
    w.str(e.command);
  }
  w.str(m.snapshot);
  return w.take();
}

Message decode_message(std::string_view bytes) {
  Reader r(bytes);
  Message m;
  const uint8_t type = r.u8();
  if (type > static_cast<uint8_t>(MsgType::Snapshot)) throw std::runtime_error("bad message type");
  m.type = static_cast<MsgType>(type);
  m.from = static_cast<int>(r.u32());
  m.to = static_cast<int>(r.u32());
  m.term = r.u64();
  m.log_index = r.u64();
  m.log_term = r.u64();
  m.commit = r.u64();
  m.success = r.u8() != 0;
  m.match = r.u64();
  m.read_seq = r.u64();
  for (uint32_t n = r.u32(); n > 0; --n) {
    Entry e;
    e.term = r.u64();
    e.command = r.str();
    m.entries.push_back(std::move(e));
  }
  m.snapshot = r.str();
  return m;
}

std::string encode(const Reply& reply) {
  Writer w;
  w.u8(reply.ok);
  w.u32(static_cast<uint32_t>(reply.leader + 1));
  w.u8(reply.result.ok);
  w.str(reply.result.value);
  return w.take();
}

Reply decode_reply(std::string_view bytes) {
  Reader r(bytes);
  Reply reply;
  reply.ok = r.u8() != 0;
  reply.leader = static_cast<int>(r.u32()) - 1;
  reply.result.ok = r.u8() != 0;
  reply.result.value = r.str();
  return reply;
}

std::string encode(const Status& s) {
  Writer w;
  w.u8(static_cast<uint8_t>(s.role));
  w.u64(s.term);
  w.u32(static_cast<uint32_t>(s.leader + 1));
  w.u64(s.commit);
  w.u64(s.applied);
  w.u64(s.snapshot);
  w.u64(s.last);
  return w.take();
}

Status decode_status(std::string_view bytes) {
  Reader r(bytes);
  Status s;
  s.role = static_cast<Role>(r.u8());
  s.term = r.u64();
  s.leader = static_cast<int>(r.u32()) - 1;
  s.commit = r.u64();
  s.applied = r.u64();
  s.snapshot = r.u64();
  s.last = r.u64();
  return s;
}

int listen_local(uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) throw std::runtime_error("socket failed");
  const int yes = 1;
  // Lets a restarted server rebind while old connections linger in TIME_WAIT.
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
  const sockaddr_in addr = loopback(port);
  if (::bind(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) != 0 || ::listen(fd, 64) != 0) {
    const std::string why = std::strerror(errno);
    ::close(fd);
    throw std::runtime_error("cannot listen on port " + std::to_string(port) + ": " + why);
  }
  return fd;
}

int connect_local(uint16_t port, bool non_blocking) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  if (non_blocking) ::fcntl(fd, F_SETFL, O_NONBLOCK);
  const int yes = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);  // small messages, send now
  const sockaddr_in addr = loopback(port);
  if (::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) != 0 && errno != EINPROGRESS) {
    ::close(fd);
    return -1;
  }
  return fd;
}

}  // namespace raftkv
