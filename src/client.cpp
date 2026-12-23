// raftkv-cli: command line client and a small load generator.
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "net.h"

using namespace raftkv;
using Clock = std::chrono::steady_clock;

namespace {

class Client {
 public:
  explicit Client(std::vector<uint16_t> ports) : ports_(std::move(ports)) {
    std::random_device random;
    session_ = (uint64_t{random()} << 32) | random();
  }
  ~Client() { disconnect(); }
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  // Retries until a leader answers. A write keeps its sequence number across retries, so the
  // cluster applies it once even if an earlier attempt did commit.
  std::optional<Result> call(Command command) {
    command.client = session_;
    if (command.op != Op::Get) command.seq = ++seq_;
    const auto deadline = Clock::now() + std::chrono::seconds(10);
    while (Clock::now() < deadline) {
      std::string payload;
      int hint = kNoNode;
      if (exchange(pack(Frame::Request, encode(command)), Frame::Reply, payload)) {
        const Reply reply = decode_reply(payload);
        if (reply.ok) return reply.result;
        hint = reply.leader;
      }
      // Try the hinted leader, or the next server if there is no useful hint.
      disconnect();
      const bool useful = hint >= 0 && hint < static_cast<int>(ports_.size()) && hint != target_;
      target_ = useful ? hint : (target_ + 1) % static_cast<int>(ports_.size());
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return std::nullopt;
  }

  std::optional<Status> status(int node) {
    disconnect();
    target_ = node;
    std::string payload;
    if (!exchange(pack(Frame::StatusRequest, ""), Frame::Status, payload)) return std::nullopt;
    return decode_status(payload);
  }

 private:
  bool exchange(const std::string& request, Frame expected, std::string& payload) {
    if (fd_ < 0) {
      fd_ = connect_local(ports_[static_cast<size_t>(target_)], false);
      if (fd_ < 0) return false;
      const timeval timeout{1, 0};
      ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
      buffer_.clear();
    }
    if (::write(fd_, request.data(), request.size()) != static_cast<ssize_t>(request.size())) return false;
    Frame type{};
    char chunk[65536];
    while (!unpack(buffer_, type, payload)) {
      const ssize_t n = ::read(fd_, chunk, sizeof chunk);
      if (n <= 0) return false;
      buffer_.append(chunk, static_cast<size_t>(n));
    }
    return type == expected;
  }

  void disconnect() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }

  std::vector<uint16_t> ports_;
  std::string buffer_;
  int fd_ = -1;
  int target_ = 0;
  uint64_t session_ = 0;
  uint64_t seq_ = 0;
};

// `clients` threads issue `total` operations between them, one at a time each.
int bench(const std::vector<uint16_t>& ports, Op op, int total, int clients) {
  std::vector<std::vector<double>> latencies(static_cast<size_t>(clients));
  std::atomic<int> next{0}, failed{0};
  const auto begin = Clock::now();
  std::vector<std::thread> threads;
  for (int c = 0; c < clients; ++c) {
    threads.emplace_back([&, c] {
      Client client(ports);
      while (next++ < total) {
        const Command command{op, 0, 0, "bench" + std::to_string(c), std::string(64, 'v'), ""};
        const auto start = Clock::now();
        if (!client.call(command)) ++failed;
        latencies[static_cast<size_t>(c)].push_back(
            std::chrono::duration<double, std::milli>(Clock::now() - start).count());
      }
    });
  }
  for (std::thread& t : threads) t.join();
  const double secs = std::chrono::duration<double>(Clock::now() - begin).count();
  std::vector<double> all;
  for (const auto& l : latencies) all.insert(all.end(), l.begin(), l.end());
  std::sort(all.begin(), all.end());
  std::printf("%s: %d ops, %d clients, %d failed, %.0f ops/s, p50 %.2f ms, p99 %.2f ms\n",
              op == Op::Get ? "get" : "put", total, clients, failed.load(), total / secs,
              all[all.size() / 2], all[all.size() * 99 / 100]);
  return failed ? 2 : 0;
}

int usage() {
  std::fputs(
      "usage: raftkv-cli --ports p0,p1,p2 COMMAND\n"
      "  get K | put K V | append K V | cas K EXPECTED NEW | del K\n"
      "  status | bench-put OPS CLIENTS | bench-get OPS CLIENTS\n",
      stderr);
  return 2;
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  std::vector<std::string> args(argv + 1, argv + argc);
  if (args.size() < 3 || args[0] != "--ports") return usage();
  std::vector<uint16_t> ports;
  for (const char* p = args[1].c_str(); *p;) {
    char* end = nullptr;
    const unsigned long port = std::strtoul(p, &end, 10);
    if (end == p || port == 0 || port > 65535) return usage();
    ports.push_back(static_cast<uint16_t>(port));
    p = *end == ',' ? end + 1 : end;
  }
  if (ports.empty()) return usage();
  args.erase(args.begin(), args.begin() + 2);
  const std::string verb = args[0];

  if ((verb == "bench-put" || verb == "bench-get") && args.size() == 3) {
    const int total = std::atoi(args[1].c_str()), clients = std::atoi(args[2].c_str());
    if (total < 1 || clients < 1) return usage();
    return bench(ports, verb == "bench-put" ? Op::Put : Op::Get, total, clients);
  }

  Client client(ports);
  if (verb == "status") {
    static const char* const roles[] = {"follower", "candidate", "leader"};
    for (size_t i = 0; i < ports.size(); ++i) {
      if (const auto s = client.status(static_cast<int>(i)))
        std::printf("node %zu: %s term=%llu commit=%llu applied=%llu snapshot=%llu last=%llu\n", i,
                    roles[static_cast<int>(s->role) % 3], static_cast<unsigned long long>(s->term),
                    static_cast<unsigned long long>(s->commit), static_cast<unsigned long long>(s->applied),
                    static_cast<unsigned long long>(s->snapshot), static_cast<unsigned long long>(s->last));
      else
        std::printf("node %zu: unreachable\n", i);
    }
    return 0;
  }

  Command command;
  if (verb == "get" && args.size() == 2) command = {Op::Get, 0, 0, args[1], "", ""};
  else if (verb == "put" && args.size() == 3) command = {Op::Put, 0, 0, args[1], args[2], ""};
  else if (verb == "append" && args.size() == 3) command = {Op::Append, 0, 0, args[1], args[2], ""};
  else if (verb == "cas" && args.size() == 4) command = {Op::Cas, 0, 0, args[1], args[3], args[2]};
  else if (verb == "del" && args.size() == 2) command = {Op::Delete, 0, 0, args[1], "", ""};
  else return usage();

  const auto result = client.call(command);
  if (!result) {
    std::fputs("error: no leader answered within 10 s\n", stderr);
    return 2;
  }
  if (command.op == Op::Get && result->ok) std::printf("%s\n", result->value.c_str());
  else std::printf("%s\n", result->ok ? "OK" : command.op == Op::Cas ? "MISMATCH" : "NOT FOUND");
  return result->ok ? 0 : 1;
}
