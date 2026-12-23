// Command line front end of the simulator.
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>

#include "raft.h"
#include "sim.h"

using namespace raftkv;

namespace {

unsigned bug_named(const std::string& name) {
  if (name == "commit-old-term") return kCommitOldTerm;
  if (name == "forget-vote") return kForgetVote;
  if (name == "skip-up-to-date") return kSkipUpToDateCheck;
  if (name == "always-truncate") return kAlwaysTruncate;
  if (name == "read-without-quorum") return kReadWithoutQuorum;
  if (name == "no-dedup") return kNoDedup;
  std::fprintf(stderr, "unknown bug: %s\n", name.c_str());
  std::exit(2);
}

int usage() {
  std::fputs(
      "usage: raftsim [--seed N] [--count N] [--bug NAME] [--stop] [--trace FILE] [--ticks N]\n"
      "bugs: commit-old-term forget-vote skip-up-to-date always-truncate read-without-quorum no-dedup\n",
      stderr);
  return 2;
}

}  // namespace

int main(int argc, char** argv) {
  SimOptions options;
  uint64_t count = 1;
  bool stop_at_first = false;
  std::string trace_file;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--stop") {
      stop_at_first = true;
      continue;
    }
    if (i + 1 >= argc) return usage();
    const std::string value = argv[++i];
    if (arg == "--seed") options.seed = std::strtoull(value.c_str(), nullptr, 10);
    else if (arg == "--count") count = std::strtoull(value.c_str(), nullptr, 10);
    else if (arg == "--bug") options.bugs |= bug_named(value);
    else if (arg == "--ticks") options.fault_ticks = std::atoi(value.c_str());
    else if (arg == "--trace") trace_file = value;
    else return usage();
  }
  options.trace = !trace_file.empty();

  const auto begin = std::chrono::steady_clock::now();
  const uint64_t first_seed = options.seed;
  uint64_t runs = 0, failures = 0, first_failure = 0, digest = 0;
  SimStats total;
  for (uint64_t k = 0; k < count; ++k) {
    options.seed = first_seed + k;
    const SimResult r = run_sim(options);
    ++runs;
    total.add(r.stats);
    digest = r.digest;
    if (!r.violation.empty()) {
      if (failures++ == 0) first_failure = options.seed;
      if (failures <= 5)
        std::printf("seed %llu: %s\n", static_cast<unsigned long long>(options.seed), r.violation.c_str());
      if (stop_at_first) break;
    }
    if (options.trace) std::ofstream(trace_file) << r.trace;
  }
  const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - begin).count();

  auto u = [](uint64_t v) { return static_cast<unsigned long long>(v); };
  std::printf("seeds %llu..%llu: %llu runs, %llu failed", u(first_seed), u(first_seed + runs - 1), u(runs),
              u(failures));
  if (failures) std::printf(" (first: seed %llu)", u(first_failure));
  std::printf(", %.1f s\n", secs);
  std::printf(
      "steps %llu, messages %llu, dropped %llu, duplicated %llu, crashes %llu, partitions %llu\n"
      "elections %llu, committed %llu, snapshot messages %llu, client ops %llu, abandoned %llu\n",
      u(total.steps), u(total.messages), u(total.dropped), u(total.duplicated), u(total.crashes),
      u(total.partitions), u(total.elections_won), u(total.committed), u(total.snapshot_messages),
      u(total.ops_completed), u(total.ops_abandoned));
  if (count == 1) std::printf("digest %016llx\n", u(digest));
  return failures ? 1 : 0;
}
