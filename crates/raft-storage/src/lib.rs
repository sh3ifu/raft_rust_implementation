//! Disk-backed storage and crash recovery for [`raft_core`].
//!
//! [`DiskStorage`] is the host side of the core's durability contract: it
//! carries out [`Effect::Persist`](raft_core::Effect::Persist) and reports
//! [`Event::Persisted`](raft_core::Event::Persisted) only once the new hard
//! state and log are durable, or
//! [`Event::PersistFailed`](raft_core::Event::PersistFailed) if anything
//! went wrong. [`DiskStorage::recover`] restarts a
//! [`Node`](raft_core::Node) from what is on disk.
//!
//! ```no_run
//! # use raft_core::{Config, NodeId};
//! # use raft_storage::DiskStorage;
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let id = NodeId::new(1);
//! let config = Config::new(id, [1, 2, 3].map(NodeId::new))?;
//! // Once, when the server is first set up:
//! DiskStorage::init("data/n1", id)?;
//! // On every start:
//! let (mut storage, mut node, effects) = DiskStorage::recover("data/n1", config)?;
//! # let _ = effects;
//! # let event = raft_core::Event::Propose(Vec::new());
//! for effect in node.step(event)? {
//!     if let Some(outcome) = storage.execute(&effect) {
//!         // Hand `outcome` back to `node.step`; on `PersistFailed`,
//!         // discard both and call `recover` again.
//!         # let _ = outcome;
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Fresh start versus recovery
//!
//! Creating a new server's state and reading an existing one are separate
//! calls. [`DiskStorage::init`] is meant for provisioning and refuses a
//! directory that already holds anything of ours; [`DiskStorage::open`] and
//! [`DiskStorage::recover`] never create state, so a server whose state file
//! went missing, was truncated or corrupted, or belongs to another node stops
//! with a [`StorageError`] instead of rejoining with an empty log and no vote,
//! which could make it vote twice in a term or lose committed entries.
//!
//! # Crash points
//!
//! See [`Stage`] for the steps of a write. A process crash before
//! [`Stage::Renamed`] leaves the old complete state, one after it the new
//! complete state; [`Event::Persisted`](raft_core::Event::Persisted) is only
//! returned after [`Stage::DirSynced`], and the core holds every effect that
//! depends on the write until then. A state that was renamed into place but
//! not yet synced is made durable by the recovery barrier
//! ([`Stage::RECOVER`]) before a node is started on it. The repository
//! README traces each point and lists the file-system assumptions.
//!
//! # Platforms
//!
//! Unix only. Elsewhere the standard library cannot sync a directory, so
//! no rename could be acknowledged as durable; every constructor returns
//! [`StorageError::Unsupported`].

mod disk;
mod error;
pub mod format;

pub use disk::{DiskStorage, FaultHook, STATE_FILE, Stage, TEMP_FILE};
pub use error::StorageError;
