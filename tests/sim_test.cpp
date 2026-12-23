#include <cstdio>

#include "raft.h"
#include "sim.h"
#include "test.h"

using namespace raftkv;

namespace {

// Each injected bug must be found by some seed. Prints the first one.
void must_be_caught(const char* name, unsigned bug, const std::string& expected) {
  for (uint64_t seed = 1; seed <= 3000; ++seed) {
    SimOptions options;
    options.seed = seed;
    options.bugs = bug;
    const SimResult r = run_sim(options);
    if (r.violation.empty()) continue;
    std::printf("      %s: seed %llu: %s\n", name, static_cast<unsigned long long>(seed), r.violation.c_str());
    CHECK(r.violation.find(expected) != std::string::npos);
    // The same seed without the bug must pass, so the failure is the bug's doing.
    options.bugs = kNoBugs;
    CHECK(run_sim(options).violation.empty());
    return;
  }
  CHECK(!"no seed exposed the bug");
}

}  // namespace

TEST(sim_same_seed_gives_identical_run) {
  SimOptions options;
  options.trace = true;
  uint64_t previous = 0;
  for (uint64_t seed : {1, 2, 3}) {
    options.seed = seed;
    const SimResult a = run_sim(options), b = run_sim(options);
    CHECK(a.violation.empty());
    CHECK(a.digest == b.digest && a.trace == b.trace && a.stats.steps == b.stats.steps);
    CHECK(a.digest != previous);
    previous = a.digest;
  }
}

TEST(sim_catches_commit_of_old_term_entries) {
  must_be_caught("commit-old-term", kCommitOldTerm, "leader completeness");
}
TEST(sim_catches_forgotten_vote) { must_be_caught("forget-vote", kForgetVote, "election safety"); }
TEST(sim_catches_missing_up_to_date_check) {
  must_be_caught("skip-up-to-date", kSkipUpToDateCheck, "leader completeness");
}
TEST(sim_catches_truncating_on_every_append) {
  must_be_caught("always-truncate", kAlwaysTruncate, "leader completeness");
}
TEST(sim_catches_reads_without_quorum) {
  must_be_caught("read-without-quorum", kReadWithoutQuorum, "linearizability");
}
TEST(sim_catches_missing_deduplication) { must_be_caught("no-dedup", kNoDedup, "linearizability"); }
