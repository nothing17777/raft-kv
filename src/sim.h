// Deterministic fault-injecting simulator. One seed decides everything: cluster size, timing,
// message loss, partitions, crashes and client operations.
#pragma once
#include <cstdint>
#include <string>

namespace raftkv {

struct SimOptions {
  uint64_t seed = 1;
  unsigned bugs = 0;
  int fault_ticks = 1500;  // then faults stop and the cluster must recover
  int quiet_ticks = 300;
  bool trace = false;  // record a JSON trace for the web page
};

struct SimStats {
  uint64_t steps = 0;  // node inputs, each followed by the safety checks
  uint64_t messages = 0;
  uint64_t dropped = 0;
  uint64_t duplicated = 0;
  uint64_t crashes = 0;
  uint64_t partitions = 0;
  uint64_t elections_won = 0;
  uint64_t committed = 0;
  uint64_t snapshot_messages = 0;
  uint64_t ops_completed = 0;
  uint64_t ops_abandoned = 0;
  void add(const SimStats& other);
};

struct SimResult {
  std::string violation;  // empty if every check passed
  SimStats stats;
  uint64_t digest = 0;  // hash of the whole run; equal seeds must give equal digests
  std::string trace;
};

SimResult run_sim(const SimOptions& options);

}  // namespace raftkv
