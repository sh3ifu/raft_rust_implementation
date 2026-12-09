# raft_rust_implementation

[![CI](https://github.com/sh3ifu/raft_rust_implementation/actions/workflows/ci.yml/badge.svg)](https://github.com/sh3ifu/raft_rust_implementation/actions/workflows/ci.yml)

An implementation of the [Raft consensus algorithm](https://raft.github.io/) in Rust,
built from scratch as a learning project and grown step by step towards production quality.

> **Status:** early development. Leader election (§5.1–5.2) and log replication (§5.3–5.4)
> are implemented in `raft-core` for a fixed cluster and tested under a deterministic
> fault-injecting simulator; on-disk persistence, snapshots and
> membership changes are not. The core holds back everything that depends on
> `currentTerm`, `votedFor` or the log until its host acknowledges that they are durable, but
> no storage layer exists yet.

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
  raft-core    pure protocol logic
```

More crates (simulator, storage, network runtime, key-value store) will be added as the
project grows.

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
