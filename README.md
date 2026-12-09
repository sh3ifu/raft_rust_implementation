# raft_rust_implementation

[![CI](https://github.com/sh3ifu/raft_rust_implementation/actions/workflows/ci.yml/badge.svg)](https://github.com/sh3ifu/raft_rust_implementation/actions/workflows/ci.yml)

An implementation of the [Raft consensus algorithm](https://raft.github.io/) in Rust,
built from scratch as a learning project and grown step by step towards production quality.

> **Status:** early development. Leader election (§5.1–5.2) and log replication (§5.3–5.4)
> are implemented in `raft-core` for a fixed cluster and tested under a deterministic
> fault-injecting simulator. `raft-storage` keeps the hard state and log on disk and
> recovers a node from it, tested with real process crashes. Networking, snapshots and
> membership changes are not implemented yet.

## Log replication (v0.2)

State added to each `Node`: the log (durable, written with the hard state), the volatile
`commitIndex` and `lastApplied`, and, while leader, `nextIndex`/`matchIndex` per peer (reset on
every election).

- A client command enters as `Event::Propose`; only the leader accepts it (`Error::NotLeader`
  otherwise), appends it in its term and sends `AppendEntries` with every entry from each
  peer's `nextIndex` on.
- A follower accepts a request only if it holds `prev_log_index` with `prev_log_term`. It keeps
  entries it already agrees with, deletes from the first conflicting entry on, appends the
  rest, and advances its commit index to `min(leader_commit, prev_log_index + entries.len())`.
  A request that would delete a committed entry, or whose entries could not form a valid log
  (out-of-sequence index, term 0, decreasing term), is dropped; the same rule validates a
  recovered log in `Node::new`, so anything a node persists it can restart from. Indices from
  the network are converted and added with overflow checks.
- Responses carry the index and the term of the request they answer. The leader ignores
  answers to requests of another term (a higher responder term still deposes it), raises
  `matchIndex` and never lowers it; only the rejection of its current probe moves `nextIndex`
  back.
- A leader that steps down drops the `AppendEntries` requests it still holds, so it never sends
  entries that did not become durable.
- The leader commits the highest index stored on a majority, counting its own log only as far
  as it is durable, and only if that entry is from its current term (§5.4.2). Committed
  entries come out as `Effect::Apply`, in order, once each per `Node` value.

## Fault-injecting simulator (v0.3)

The test host in `crates/raft-core/tests/common/mod.rs` runs the unchanged core under a
bounded schedule of faults drawn from a seeded PRNG (`Chaos`, tests in
`crates/raft-core/tests/faults.rs`). Every collection it draws from is ordered and there is
no wall clock, so a seed and cluster size name one run exactly.

- **Faults:** message loss, duplication, delay and reordering; partitions and healing; crashes
  with a write in flight (lost) or just after it landed; failing writes (the host discards the
  halted node); restarts with `Node::new` from the last durable state; timeouts of superseded
  timers and repeated outcomes of completed writes, which the node must ignore or reject
  without changing; and timeouts and write outcomes of an earlier incarnation, which the host
  fences. Each step is counted, and so is what took effect: `duplicate` only when a node
  processes a message a second time, `reorder` only when it first processes a message after
  one sent to it later, `fenced` only when an old incarnation's event is dropped while a newer
  one runs. The sweep asserts every counter moved.
- **Checks after every step** (Figure 3), including crashes, failed writes and network
  changes: Election Safety; Leader Append-Only; Log Matching (no two durable entries share an
  index and term but differ, and logs of running nodes and disks of crashed ones agree up to
  any shared entry); Leader Completeness against each leader's log as it was at election,
  crashed or deposed leaders included; a newly committed entry must be on a majority of disks
  at the moment the commit index moves, before the node's own write of it lands; a node's
  committed prefix never changes within an incarnation; State Machine Safety; in-order apply;
  once the host has carried out a batch and no write is in flight, it has applied exactly up
  to the node's `lastApplied` (the node counts entries applied when it commits them but may
  hold the `Apply` effects until its write lands); and the durability contract. `commitIndex`, `lastApplied`
  and the state machine are volatile, so a restarted node applies again from index 1; what
  must survive is the log, including every entry the node applied.
- **After the faults stop**, the cluster must elect a leader and bring every server to one
  fully committed and applied log that keeps every entry ever committed.

A failure reports its seed (or, for a hand-written scenario, the test to rerun), size,
step, fault and the end of the trace. Replay a seeded run and print its full trace with

```bash
RAFT_SEED=17 RAFT_SIZE=5 cargo test -p raft-core --test faults replay -- --nocapture
```

## Durability contract

`raft-core` enforces Figure 2's rule that `currentTerm`, `votedFor` and the log reach stable
storage before the server responds to anyone:

1. When an event changes the hard state or the log, `Node::step` returns a lone
   `Effect::Persist { token, state, log }`, where `log` says how many stored entries to keep
   and which to append; the host applies both atomically. Every message, applied entry and
   timer arming that the event produced is held inside the node, and so is anything produced
   by later events while that write is in flight, including a repeated answer to a
   retransmitted `RequestVote` or `AppendEntries`. If the log is truncated meanwhile, held
   `AppendEntries` successes that cover a deleted entry are dropped.
2. The host writes the state atomically (e.g. write and `fsync`) and reports the outcome with
   `Event::Persisted(token)`. The node then releases the held effects, or requests the next
   write first if its state moved on in the meantime.
3. If the write fails, the host reports `Event::PersistFailed(token)`. The node drops what it
   held and halts (every later call returns `Error::Halted`). The host must discard it and
   rebuild it with `Node::new` from the state that is actually on disk.
4. An outcome whose token is not the write in flight (late or duplicated) is rejected with
   `Error::UnexpectedPersistResult` and changes nothing. Tokens are only unique per `Node`
   value, so when replacing a node the host must fence its outstanding writes, write
   outcomes and timers so none of them reach the replacement.

After a crash the host restarts the node from the last durable hard state and log. A write that was
in flight either landed or did not; in both cases nothing that depended on it was sent, so a
server never votes twice in one term. A node already at term `u64::MAX` cannot start an
election: the timeout only re-arms its election timer.

## Durable storage and recovery (v0.4)

`crates/raft-storage` is the host side of the durability contract above: `DiskStorage` carries
out `Effect::Persist` on a real file system (`execute`) and hands back `Event::Persisted` or
`Event::PersistFailed`, and `DiskStorage::recover` rebuilds a `Node` from what is on disk. The
core is unchanged.

### Affected transitions

| Step | Core | Storage |
|------|------|---------|
| Fresh server | `Node::new(config, HardState::default(), [])` | `DiskStorage::init(dir, id)` requires the parent directory to exist, creates `dir` if needed, `fsync`s the parent, then durably writes that empty state; refuses a directory that already holds a state or temporary file |
| Restart | `Node::new(config, state, log)` validates the recovered state | `DiskStorage::recover(dir, config)` reads and checks the file, then `fsync`s it, the data directory and its parent (the recovery barrier) and only then calls `Node::new`; a missing, truncated, corrupt, invalid or foreign file, or a failed barrier, is a typed error, never a fresh start |
| Write requested | `step` returns a lone `Persist { token, state, log }`; every dependent effect is held | `execute` refuses a resulting state `Node::new` could not start from, removes any stale `raft-state.tmp` (a link is removed, never followed), creates it anew, writes the whole new state, `fsync`s it, renames it over `raft-state` and `fsync`s the directory |
| Write durable | `Persisted(token)` moves `durable`, releases held effects (or asks for the next write) | returned only after the directory `fsync` succeeded |
| Write failed | `PersistFailed(token)`: node drops held effects and halts | returned on any error; the storage is poisoned and refuses further writes, the host rebuilds both with `DiskStorage::recover` |

### Crash points

A deterministic trace for follower `n1` of `{n1, n2, n3}` at term 4, no vote, log `[1@1]`, receiving
`RequestVote { term: 5, candidate: n2, last log 1@1 }`. The node answers with
`Persist { state: (5, n2), keep: 1, entries: [] }` and holds the granted vote.

| # | Crash point | On disk after a process crash | Recovered | Was the vote sent? |
|---|-------------|-------------------------------|-----------|--------------------|
| 1 | before anything is written | `raft-state` = old | (4, none) | no |
| 2 | part of the temporary file written | old, torn `.tmp` ignored | (4, none) | no |
| 3 | temporary file written, not `fsync`ed | old, `.tmp` ignored | (4, none) | no |
| 4 | temporary file `fsync`ed, not renamed | old, `.tmp` ignored | (4, none) | no |
| 5 | renamed, directory not `fsync`ed | new; the recovery barrier makes it durable before the node starts | (5, n2) | no |
| 6 | directory `fsync`ed, `Persisted` not yet delivered | new | (5, n2) | no |
| 7 | after `Persisted`: vote released and sent | new | (5, n2) | yes |

Up to point 4 the old state is complete and nothing depending on the new one left the node; at
points 5 and 6 the new state is complete and nothing has been sent yet, so either is safe; from
point 7 on the new state must survive, and does, because `Persisted` is only issued after point 6.
A write that *fails* at point 5 or 6 (say the directory `fsync` errors) leaves the same visible
but possibly not durable file; the node halts, and the rebuilt one is only returned once the
recovery barrier succeeded, so it never acts on (5, n2) before that state is durable. A recovered
node at (5, n2) may repeat its vote for `n2` but refuses `n3` in term 5. The same
points apply to a log write: an `AppendEntries` success leaves the node only after point 6, so a
recovered log always holds every entry the node acknowledged.

The `crash` tests in `crates/raft-storage/tests/crash.rs` run a child process through five writes
(votes, appends, a conflicting truncation) and abort it with `std::process::abort` at each point
of each write and after the acknowledgement. The child prints a marker naming the point just
before it aborts; the parent checks the marker and that the child died of `SIGABRT`, then that
the recovered state is exactly the old or the new complete state expected at that point, that
the child released exactly the effects of the acknowledged writes (every response field,
including the match index of each append success, in order), that every vote and append
success it sent is covered, and that the recovered node refuses a
second vote in the same term. A negative control shows these checks reject a crash at a
neighbouring point and a child that never crashed. Another test kills a child that keeps
appending at an arbitrary moment with `SIGKILL`.

### File system assumptions and limits

- One process owns a data directory at a time; nothing enforces it (no lock file).
- `rename` within a directory atomically replaces the target, and a file `fsync` followed by a
  directory `fsync` makes both its contents and the rename durable (POSIX file systems such as
  ext4, XFS, APFS). Rust's `sync_all` uses `F_FULLFSYNC` on macOS, which also flushes the drive
  cache.
- **Unix only.** Elsewhere (Windows) the standard library cannot `fsync` a directory, so no
  rename could be acknowledged as durable; `init`, `open` and `recover` return
  `StorageError::Unsupported` there, and the file-system tests run only on Unix.
- The data directory's parent must already exist and be durable; `init` never creates
  ancestors. The path given to `init`, `open` or `recover` is resolved once to an absolute,
  canonical path, and every later read, write, rename and sync uses it, so changing the working
  directory does not move the store. The data directory must not be moved or renamed, nor a
  resolved symbolic link re-pointed, while it is open. If the data directory path is itself a
  symbolic link, the link's own entry is not synced, only the real directory and its real
  parent.
- The format is versioned (magic, version, node id, length, CRC-32C). Every write rewrites the
  whole log, which is linear in its size; compaction (v0.7) will bound it.
- **What the tests prove:** process crashes and kills at every step of the write protocol, on
  the local file system, never lose an acknowledged write or leave an unreadable state, and
  injected or real I/O errors fail closed. Failures of `fsync` and of the recovery barrier are
  injected after the real call, since a real `fsync` failure cannot be provoked portably.
  **What they do not prove:** behaviour on power
  loss, a lying drive cache, kernel crashes, or file systems that break the assumptions above
  (some network file systems); those need fault-injecting block devices or real power cuts.
  After a process crash at point 5 the rename is visible; after power loss it might not be,
  which is still safe because nothing was acknowledged.

## Goals

- Follow the Raft paper closely, so the code can be read side by side with it.
- Keep the protocol core **pure**: no I/O, no clocks, no threads inside. Inputs go in,
  effects come out as data.
- Test it with a **deterministic simulator** that injects message loss, reordering, partitions
  and crashes, and checks Raft's safety properties after every step. Any failure must replay
  exactly from its seed.
- On top of the core, run a replicated, linearizable **key-value store** over a real network.

## Planned milestones

| Version | Milestone |
|---------|-----------|
| v0.1 | Leader election |
| v0.2 | Log replication |
| v0.3 | Fault-injecting simulator and safety checkers |
| v0.4 | Persistence and crash recovery |
| v0.5 | Real network runtime (tokio) |
| v0.6 | Replicated key-value store |
| v0.7 | Log compaction and snapshots |
| v0.8 | Cluster membership changes |
| v0.9 | Pre-vote, CheckQuorum, pipelining, metrics |
| v1.0 | Linearizability checking, Jepsen-style tests, benchmarks |

## Project layout

```
crates/
  raft-core       pure protocol logic
  raft-storage    disk-backed hard state and log, crash recovery
```

More crates (network runtime, key-value store) will be added as the project grows.

## Building

Requires a stable Rust toolchain (installed via [rustup](https://rustup.rs/)).

```bash
cargo build
cargo test
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```

## References

- Diego Ongaro, John Ousterhout. *In Search of an Understandable Consensus Algorithm
  (Extended Version)*. 2014.
- Diego Ongaro. *Consensus: Bridging Theory and Practice*. PhD thesis, Stanford University, 2014.

## License

[MIT](LICENSE)
