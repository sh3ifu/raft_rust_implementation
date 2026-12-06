# raft_rust_implementation

[![CI](https://github.com/sh3ifu/raft_rust_implementation/actions/workflows/ci.yml/badge.svg)](https://github.com/sh3ifu/raft_rust_implementation/actions/workflows/ci.yml)

An implementation of the [Raft consensus algorithm](https://raft.github.io/) in Rust,
built from scratch as a learning project and grown step by step towards production quality.

> **Status:** early development. Leader election (§5.1–5.2) is implemented in `raft-core`
> for a fixed cluster; log replication, on-disk persistence, snapshots and membership changes
> are not. The core holds back everything that depends on `currentTerm`/`votedFor` until its
> host acknowledges that they are durable, but no storage layer exists yet.

## Durability contract

`raft-core` enforces Figure 2's rule that `currentTerm` and `votedFor` reach stable storage
before the server responds to anyone:

1. When an event changes the hard state, `Node::step` returns a lone `Effect::Persist { token, state }`.
   Every message and timer arming that the event produced is held inside the node, and so is
   anything produced by later events while that write is in flight, including a repeated
   answer to a retransmitted `RequestVote`.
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

After a crash the host restarts the node from the last durable hard state. A write that was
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
