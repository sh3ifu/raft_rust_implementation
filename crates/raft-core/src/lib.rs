//! Core of the Raft consensus protocol.
//!
//! This crate contains only the protocol logic. It performs no I/O, owns no
//! clocks or threads, and has no randomness of its own: every input (a timer
//! tick, an incoming message, a client proposal) is handed to it from the
//! outside, and every effect (sending a message, persisting state, applying a
//! committed entry) is returned to the caller as data.
//!
//! Keeping the core pure lets the exact same code run inside a deterministic
//! simulator during testing and inside a real networked runtime in production.
//!
//! The entry point is [`Node`]; its module documentation describes how a host
//! drives it, in particular how hard-state writes are acknowledged before any
//! effect that depends on them is released.
//! This version implements leader election and log replication (§5.1–5.4)
//! for a fixed cluster.

mod config;
mod entry;
mod error;
mod message;
pub mod node;
mod types;

pub use config::Config;
pub use entry::{LogEntry, LogId};
pub use error::Error;
pub use message::{
    AppendEntriesRequest, AppendEntriesResponse, Message, RequestVoteRequest, RequestVoteResponse,
};
pub use node::{
    Effect, Event, HardState, LogWrite, Node, PersistToken, Role, TimerKind, TimerToken,
};
pub use types::{LogIndex, NodeId, Term};
