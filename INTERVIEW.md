# Interview questions about this code

### 1. Why is the Raft core a state machine with no threads or clocks?
Because it makes the hard part testable. `Raft` (`src/raft.h`) only changes when `tick()`,
`step()`, `propose()`, `read()` or `compact()` is called, and reports what to do through
`take_output()`. Its only randomness is `rng_`, seeded from `Config`. So the simulator can put
any interleaving of events in front of it and replay a failure from its seed. The cost is that
the caller must honour a contract: persist before sending (`Node::drain` in `src/node.cpp`).

### 2. What must be persisted, and what goes wrong otherwise?
`Persistent`: term, `voted_for`, the log and the snapshot. Without `voted_for` a restarted node
can vote twice in one term and elect two leaders (`--bug forget-vote`, and the test
`raft_votes_once_per_term_even_across_a_restart`). The commit index is not saved; a restarted
node starts from the snapshot index and learns the rest from the leader (`Raft::Raft`).

### 3. Why can't a leader commit an entry from an earlier term once a majority has it?
A node with a later last term can still be elected without that entry and overwrite it (figure 8
of the paper). `Raft::advance_commit` only counts replicas for entries of the current term;
earlier ones commit along with them. `become_leader` appends a no-op so this happens without
waiting for a client. See `raft_commits_old_term_entries_only_through_a_new_one`.

### 4. How do you avoid split votes forever?
`Raft::reset_timer` picks a timeout in `[election_ticks, 2 * election_ticks)`, so one node
usually times out first. It uses `rng_() % n` rather than `std::uniform_int_distribution`
because the distribution's output differs between standard libraries, which would break
replaying a seed elsewhere. The small modulo bias does not matter here.

### 5. How does a follower with a divergent log get repaired quickly?
`Raft::on_append` rejects with the conflicting term and the first index it has for that term.
`Raft::on_append_reply` jumps past its own last entry of that term, or to the follower's index
if it has none, then clamps to `[match + 1, last + 1]`. That is one round trip per conflicting
term instead of one per entry.

### 6. What happens if an old AppendEntries arrives after a newer one?
`on_append` truncates only when an existing entry has a different term. Truncating at
`prev_index` unconditionally would delete entries the leader already counted as replicated
(`--bug always-truncate`). The commit index is also capped at the last index this message
verified, not at the end of the follower's log.

### 7. How are reads linearizable without writing them to the log?
`Raft::read` records a sequence number and the leader sends a round of Appends carrying it.
Followers echo it, and `check_reads` releases the read once a majority has echoed that number or
a later one, so the proof of leadership is newer than the read. The node answers from `KvStore`
after applying the commits in the same output (`Node::drain`). The leader refuses reads until it
has committed an entry of its own term, since until then its commit index may be behind.

### 8. A client times out and retries. Was the write applied once or twice?
Once. The client reuses its `(client, seq)` pair (`Client::call` in `src/client.cpp`), and
`KvStore::apply` ignores a sequence number it has already applied, returning the saved result.
The check is in the state machine, not the leader, because only the log order is agreed by all
replicas. `serialize` includes the sessions so this survives snapshots. It assumes one
outstanding write per client.

### 9. Walk through a write, from `raftkv-cli put` to the reply.
`Client::call` sends a `Request` frame. `Server::handle` passes it to `Node::request`, which
calls `Raft::propose` and remembers the token under the new log index. `Server::run` calls
`drain`: the leader's log is synced by `WalStorage::save`, then Appends are sent. Followers
append, sync and reply. `on_append_reply` advances `commit_`; the next `drain` applies the entry
and, if the term still matches, returns a `Reply`. A different term at that index means another
leader's entry took the slot, so the client is told to retry.

### 10. How does the write-ahead log survive a crash in the middle of a write?
Each record is length, CRC-32 and payload (`record` in `src/wal.cpp`). `replay` stops at an
incomplete or bad final record and truncates the file there. Nothing lost this way was
acknowledged, because acknowledgements wait for the sync. A bad record with data after it is
treated as corruption and stops the server. Compaction uses `rewrite`: temporary file, sync,
rename, sync the directory. A failed sync throws and ends the process.

### 11. How does the linearizability checker work, and why per key?
`check_key_history` (`src/linearizability.cpp`) searches for a legal order: at each step it may
take any unplaced operation that began before the earliest unplaced one returned, runs it
against a small model, and compares the result. It memoizes `(set of placed operations, value)`.
Operations with no reply may be placed or left out. Linearizability is composable, and every
operation here touches one key, so checking keys separately is equivalent and far cheaper. The
model deliberately does not reuse `KvStore`.

### 12. What does the simulator miss, and what would you do next?
It models whole-message loss, delay, duplication, two-sided partitions and crashes that keep
saved state. It does not model one-way links, disk errors, or a sync that lies. Next steps would
be one-way partitions, PreVote (a rejoining node currently disrupts the cluster), chunked
snapshots, and single-server membership changes. Another honest gap: the server loop
(`src/server.cpp`) and socket code are covered only by `tests/cluster_test.sh`, not by the
deterministic simulator.
