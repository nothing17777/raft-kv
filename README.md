# raft-kv

A replicated key-value store in C++20. The Raft consensus algorithm is implemented from scratch
and tested with a deterministic, fault-injecting simulator. No third-party dependencies.

**[Try to break it in your browser](https://nothing17777.github.io/raft-kv/)**

![A live five-server cluster with one server crashed and a new leader in charge](docs/img/share.png)

- **Raft core as a pure state machine**: leader election, log replication, persistence, log
  compaction with InstallSnapshot, and fast backup over conflicting log terms.
- **Key-value operations** `get`, `put`, `append`, `cas`, `del`, with client sessions so that a
  retried write is applied once, and linearizable reads.
- **Simulator**: one integer seed decides message loss, delay, reordering, duplication,
  partitions, crashes and client traffic. Safety properties are checked after every step and
  client histories are checked for linearizability.
- **Real network mode**: a TCP server with a checksummed, fsynced write-ahead log, and a CLI.
- **[Live cluster](https://nothing17777.github.io/raft-kv/)**: crash servers and cut wires in the page. It runs a
  JavaScript port of the Raft core (`docs/raft.js`) without disk, snapshots or reads. Its own test
  (`node --test tests/web_test.mjs`) runs 600 sabotaged clusters with no confirmed write lost, and checks
  that writes are lost when the voting rule is switched off.
- **[Replay page](https://nothing17777.github.io/raft-kv/replay.html)**: plays back a trace recorded by the C++ simulator.

## Quick start

Needs a C++20 compiler and `make`. Developed with Apple clang on macOS; the CI workflow builds with
clang on Ubuntu.

```sh
make            # builds build/raftkv-server, build/raftkv-cli, build/raftsim
make test       # unit tests, 20,000 simulator seeds, three-process cluster test
make sanitize   # the same under AddressSanitizer and UBSan (2,000 seeds)
```

Run a cluster (three terminals; servers listen on 127.0.0.1 only):

```sh
build/raftkv-server --id 0 --ports 7001,7002,7003 --data data/n0
build/raftkv-server --id 1 --ports 7001,7002,7003 --data data/n1
build/raftkv-server --id 2 --ports 7001,7002,7003 --data data/n2
```

```sh
alias kv='build/raftkv-cli --ports 7001,7002,7003'
kv put name raft
kv append name -kv
kv cas name raft-kv done
kv get name
kv status        # find the leader, kill -9 it, and run the commands again
```

Replay one simulated run, or reintroduce a bug and watch it get caught:

```sh
build/raftsim --seed 58
build/raftsim --seed 1 --count 2000 --bug forget-vote
python3 -m http.server -b 127.0.0.1 -d docs 8000    # then open http://127.0.0.1:8000
```

To publish the pages with GitHub Pages, serve the `docs/` folder of the main branch.

## Architecture

```
            ticks, messages, proposals                 messages, committed entries,
  driver  ----------------------------->  Raft  ------> confirmed reads, "persist this"
 (sim or server)                        raft.cpp
                        Node (node.cpp): persist first, then send, apply and reply
                          |                                   |
                      Storage                              KvStore (kv.cpp)
             MemStorage (sim) / WalStorage (wal.cpp)
```

`Raft` has no threads, clocks, sockets or files. Time is a `tick()` call and randomness comes
from a seed in its `Config`, so the same inputs always give the same outputs. The simulator and
the server drive the same `Node` class; only the storage and the transport differ.

| File | Contents |
|---|---|
| `src/raft.{h,cpp}` | the consensus algorithm |
| `src/node.{h,cpp}` | ordering of persist, send, apply, reply; snapshot trigger |
| `src/kv.{h,cpp}` | state machine, sessions, snapshot encoding |
| `src/sim.{h,cpp}` | simulated network and clients, safety checks, trace export |
| `src/linearizability.{h,cpp}` | history checker |
| `src/wal.{h,cpp}` | write-ahead log |
| `src/net.{h,cpp}`, `server.cpp`, `client.cpp` | TCP framing, server loop, CLI |

### Choices worth explaining

**Reads use ReadIndex, not the log.** A read through the log is simple but costs a disk sync on
a majority for every `get`. With ReadIndex the leader notes its commit index, waits until a
majority answers a message sent after the read arrived (proving no newer leader existed at that
point), and answers from memory. The leader first needs a committed entry of its own term, which
the no-op appended on election provides. The price is more subtle code, so the test
`sim_catches_reads_without_quorum` removes the confirmation and checks that stale reads show up.

**Duplicates are filtered when applying, not when proposing.** A retried command may be in the
log twice. Every replica sees the same log, so each makes the same decision, and the session
table is part of the snapshot.

**The log is rewritten on compaction.** The new file is written beside the old one, synced and
renamed over it, so a crash leaves one complete log.

**A damaged log is handled by position.** A short or bad-checksum record at the end is what a
crash during a write leaves behind, so it is cut off. A bad record followed by more data is
corruption, and the server refuses to start rather than forget votes or entries.

## How it is tested

1. **Scenario tests** (`tests/raft_test.cpp`, `kv_test.cpp`, `wal_test.cpp`) set up
   situations message by message: figure 8 of the Raft paper, delayed appends, torn and corrupt logs.
2. **Simulation** (`src/sim.cpp`). Each seed picks 3 or 5 nodes and its own fault rates, batch
   size and snapshot threshold. After every input to a node the simulator checks:
   - *election safety*: at most one leader per term;
   - *log matching*: equal index and term imply equal command and equal preceding term;
   - *leader completeness*: leaders of later terms hold every committed entry;
   - *state machine safety*: no two nodes apply different entries at an index, and their
     key-value states (including after installing a snapshot) hash the same.

   At the end faults stop, the cluster must elect a leader, finish every request and converge,
   and each key's history must be linearizable.
3. **Cluster test** (`tests/cluster_test.sh`): three real processes; `kill -9` the leader,
   write, restart it, force snapshots, kill all three, damage a log tail, restart, read back.

The simulator crashes nodes both between steps and in the middle of one (after the input was
processed, before anything was saved or sent).

### The tests catch bugs

Six classic mistakes can be switched on with a flag that only tests use. Each row is
`build/raftsim --seed 1 --count 2000 --bug NAME`:

| `NAME` | Mistake | Seeds failing out of 2,000 | First | Caught by |
|---|---|---|---|---|
| `commit-old-term` | commit earlier-term entries by counting replicas | 2 | 90 | leader completeness |
| `forget-vote` | `votedFor` lost on restart | 5 | 65 | election safety |
| `skip-up-to-date` | vote without comparing logs | 1888 | 1 | leader completeness |
| `always-truncate` | follower truncates even when entries match | 1455 | 1 | leader completeness |
| `read-without-quorum` | leader reads without confirming leadership | 197 | 9 | linearizability |
| `no-dedup` | retried writes applied again | 1465 | 1 | linearizability |

The first two rows show why the seed count matters: the rarer the interleaving, the more runs
it takes.

## Measured results

Machine: Apple M5 Pro (18 cores, 48 GB), macOS 26.6, Apple clang 21, `-O2`. Other builds were
running at the same time (load average about 20 to 40), so treat timings as approximate.

### Simulator

`make sweep SEEDS=200000 JOBS=5`:

200,000 seeds, 0 failed, 287 s wall time with 5 processes (about 700 seeds per second in total):

| Node inputs checked | Raft messages | Crashes | Partitions | Elections won | Entries committed | Client ops completed |
|---|---|---|---|---|---|---|
| 2.04 billion | 786 million | 4.24 million | 3.45 million | 3.67 million | 17.3 million | 18.4 million |

### Three-process cluster

`make bench`: three servers and the client on one machine, 64-byte values, all three logs on
the same internal SSD.

| Operation | Clients | Throughput | p50 | p99 |
|---|---|---|---|---|
| `put` | 1 | 119 ops/s | 9.0 ms | 11.9 ms |
| `put` | 16 | 512 ops/s | 33.0 ms | 46.9 ms |
| `put` | 64 | 1,720 ops/s | 34.0 ms | 143 ms |
| `get` | 16 | 82,701 ops/s | 0.16 ms | 0.67 ms |
| `put`, `--weak-sync` | 1 | 4,906 ops/s | 0.19 ms | 0.39 ms |
| `put`, `--weak-sync` | 16 | 35,741 ops/s | 0.43 ms | 0.76 ms |
| `put`, `--weak-sync` | 64 | 68,004 ops/s | 0.87 ms | 2.19 ms |

Failover, from `kill -9` of the leader until a new `put` succeeds, over 10 trials: median 358 ms,
range 331 to 451 ms (the election timeout is 300 to 600 ms). An earlier run had a median of
410 ms and one trial at 869 ms.

Writes are bounded by the disk. By default the log is flushed with `F_FULLFSYNC`, which on
macOS forces the drive's cache to disk and took about 3 ms per call here; three replicas share
one drive. `--weak-sync` uses plain `fsync`, which survives `kill -9` but not necessarily a
power cut, and shows the cost of everything else. On Linux the flag changes nothing.
Group commit (one sync for all requests that arrive together) is why more clients give more
writes per second. Reads do not touch the disk.

## Limitations

- **No membership changes.** The cluster size is fixed at start.
- **No PreVote or CheckQuorum.** A node returning from a partition can force an election, and a
  cut-off leader keeps believing it leads (it can commit nothing and answers no reads).
- **Snapshots are sent in one message**, not in chunks, and the whole state must fit in a 64 MiB
  frame. Taking one copies the entire store and blocks the server.
- **Sessions never expire**, so the session table grows with every client that has written.
  A client must have at most one write outstanding, numbered from 1.
- **Requests are limited to 64 KiB.**
- **The server is single-threaded** and syncs the leader's log before sending entries to
  followers, although Raft allows both in parallel.
- **Localhost only**, with no authentication or encryption.
- A damaged length field can look like a torn tail, because the checksum does not cover it.
- The simulator does not model disk errors, partial writes (those are unit-tested in the log),
  clock skew between nodes beyond message delay, or one-way link failures.
- The linearizability checker is exponential in the worst case; it is sized for the short
  histories the simulator produces.
- Passing tests are evidence, not proof. The simulator only finds what its fault model reaches.

## Reference

Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm
(Extended Version)*, 2014.

## License

MIT, see [LICENSE](LICENSE).
