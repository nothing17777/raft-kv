// raftkv-server: one replica. A single thread runs a poll() loop around Node.
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "net.h"
#include "wal.h"

using namespace raftkv;
using Clock = std::chrono::steady_clock;

namespace {

constexpr auto kTick = std::chrono::milliseconds(20);
constexpr int kElectionTicks = 15;  // 300-600 ms
constexpr int kHeartbeatTicks = 4;  // 80 ms
constexpr size_t kCompactAfter = 4096;
constexpr size_t kMaxBuffered = 32u << 20;
constexpr size_t kMaxRequest = 64u << 10;  // keeps a full batch of entries within one frame

struct Conn {
  int fd = -1;
  std::string in;
  std::string out;
  bool closed = false;
};

class Server {
 public:
  Server(const Config& config, std::vector<uint16_t> ports, const std::string& dir, bool full_sync)
      : config_(config),
        ports_(std::move(ports)),
        storage_(dir, full_sync),
        node_(config, storage_, kCompactAfter),
        listener_(listen_local(ports_[static_cast<size_t>(config.id)])),
        peers_(ports_.size(), 0) {}

  void run() {
    auto next_tick = Clock::now() + kTick;
    for (;;) {
      poll_sockets(next_tick);
      if (Clock::now() >= next_tick) {
        node_.tick();
        // After a stall, resume from now instead of firing a burst of ticks (and elections).
        next_tick = Clock::now() + kTick;
      }
      // Draining once per loop batches all requests that arrived together into one disk sync.
      dispatch(node_.drain());
      flush();
    }
  }

 private:
  uint64_t add(int fd) {
    const uint64_t id = ++last_conn_;
    conns_[id].fd = fd;
    return id;
  }

  void poll_sockets(Clock::time_point deadline) {
    std::vector<pollfd> fds{{listener_, POLLIN, 0}};
    std::vector<uint64_t> ids{0};
    for (const auto& [id, c] : conns_) {
      fds.push_back({c.fd, static_cast<short>(POLLIN | (c.out.empty() ? 0 : POLLOUT)), 0});
      ids.push_back(id);
    }
    const auto wait = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now());
    if (::poll(fds.data(), fds.size(), std::max<int>(0, static_cast<int>(wait.count()) + 1)) <= 0) return;

    if (fds[0].revents & POLLIN) {
      const int fd = ::accept(listener_, nullptr, nullptr);
      if (fd >= 0) {
        ::fcntl(fd, F_SETFL, O_NONBLOCK);
        const int yes = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);
        add(fd);
      }
    }
    for (size_t i = 1; i < fds.size(); ++i)
      if (fds[i].revents & (POLLIN | POLLERR | POLLHUP)) receive(ids[i]);
  }

  void receive(uint64_t id) {
    Conn& c = conns_[id];
    char buffer[65536];
    const ssize_t n = ::read(c.fd, buffer, sizeof buffer);
    if (n == 0 || (n < 0 && errno != EAGAIN && errno != EINTR)) c.closed = true;
    if (n <= 0) return;
    c.in.append(buffer, static_cast<size_t>(n));
    try {
      Frame type{};
      std::string payload;
      while (unpack(c.in, type, payload)) handle(id, type, payload);
    } catch (const std::exception& e) {
      std::fprintf(stderr, "dropping connection: %s\n", e.what());
      c.closed = true;
    }
  }

  void handle(uint64_t id, Frame type, const std::string& payload) {
    if (type == Frame::Raft) {
      const Message m = decode_message(payload);
      if (m.from < 0 || m.from >= config_.nodes || m.from == config_.id || m.to != config_.id)
        throw std::runtime_error("message for another cluster");
      node_.step(m);
    } else if (type == Frame::Request) {
      if (payload.size() > kMaxRequest) throw std::runtime_error("request too large");
      const Command command = decode_command(payload);
      waiting_[++last_token_] = id;
      node_.request(last_token_, command);
    } else if (type == Frame::StatusRequest) {
      const Raft& r = node_.raft();
      const Status s{r.role(),          r.state().term,       r.leader(),    r.commit_index(),
                     r.applied_index(), r.state().snap_index, r.last_index()};
      conns_[id].out += pack(Frame::Status, encode(s));
    } else {
      throw std::runtime_error("unexpected frame");
    }
  }

  void dispatch(const NodeOutput& out) {
    for (const Message& m : out.messages) {
      uint64_t& id = peers_[static_cast<size_t>(m.to)];
      if (conns_.count(id) == 0) {
        const int fd = connect_local(ports_[static_cast<size_t>(m.to)], true);
        if (fd < 0) continue;  // peer is down; Raft will resend
        id = add(fd);
      }
      // Dropping is safe: Raft already tolerates lost messages.
      if (conns_[id].out.size() < kMaxBuffered) conns_[id].out += pack(Frame::Raft, encode(m));
    }
    for (const Reply& reply : out.replies) {
      const auto it = waiting_.find(reply.token);
      if (it == waiting_.end()) continue;
      if (const auto c = conns_.find(it->second); c != conns_.end())
        c->second.out += pack(Frame::Reply, encode(reply));
      waiting_.erase(it);
    }
    report_role();
  }

  void flush() {
    for (auto it = conns_.begin(); it != conns_.end();) {
      Conn& c = it->second;
      if (!c.closed && !c.out.empty()) {
        const ssize_t n = ::write(c.fd, c.out.data(), c.out.size());
        if (n > 0) c.out.erase(0, static_cast<size_t>(n));
        // ENOTCONN: the non-blocking connect has not finished yet.
        else if (errno != EAGAIN && errno != ENOTCONN && errno != EINTR) c.closed = true;
      }
      if (c.closed) {
        ::close(c.fd);
        it = conns_.erase(it);
      } else {
        ++it;
      }
    }
  }

  void report_role() {
    const Raft& r = node_.raft();
    if (r.role() == role_ && r.state().term == term_) return;
    role_ = r.role();
    term_ = r.state().term;
    static const char* const names[] = {"follower", "candidate", "leader"};
    std::printf("node %d: %s in term %llu\n", config_.id, names[static_cast<int>(role_)],
                static_cast<unsigned long long>(term_));
  }

  Config config_;
  std::vector<uint16_t> ports_;
  WalStorage storage_;
  Node node_;
  int listener_;
  std::map<uint64_t, Conn> conns_;
  std::vector<uint64_t> peers_;  // connection id used to send to each peer; 0 = none
  std::map<uint64_t, uint64_t> waiting_;  // request token -> client connection
  uint64_t last_conn_ = 0;
  uint64_t last_token_ = 0;
  Role role_ = Role::Follower;
  Term term_ = 0;
};

std::vector<uint16_t> parse_ports(const std::string& list) {
  std::vector<uint16_t> ports;
  for (const char* p = list.c_str(); *p;) {
    char* end = nullptr;
    const unsigned long port = std::strtoul(p, &end, 10);
    if (end == p || port == 0 || port > 65535) return {};
    ports.push_back(static_cast<uint16_t>(port));
    p = *end == ',' ? end + 1 : end;
  }
  return ports;
}

}  // namespace

int main(int argc, char** argv) {
  Config config;
  config.id = -1;
  std::vector<uint16_t> ports;
  std::string dir;
  bool full_sync = true;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--weak-sync") {
      full_sync = false;
      continue;
    }
    if (i + 1 >= argc) break;
    ++i;
    if (arg == "--id") config.id = std::atoi(argv[i]);
    else if (arg == "--ports") ports = parse_ports(argv[i]);
    else if (arg == "--data") dir = argv[i];
  }
  config.nodes = static_cast<int>(ports.size());
  if (config.id < 0 || config.id >= config.nodes || dir.empty()) {
    std::fputs("usage: raftkv-server --id N --ports p0,p1,p2 --data DIR [--weak-sync]\n", stderr);
    return 2;
  }
  config.election_ticks = kElectionTicks;
  config.heartbeat_ticks = kHeartbeatTicks;
  config.max_batch = 512;
  config.seed = std::random_device{}();  // real servers want different timeouts, not replay
  std::signal(SIGPIPE, SIG_IGN);         // a closed peer is an error code, not a signal
  std::setvbuf(stdout, nullptr, _IOLBF, 0);
  try {
    Server(config, ports, dir, full_sync).run();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "fatal: %s\n", e.what());
    return 1;
  }
}
