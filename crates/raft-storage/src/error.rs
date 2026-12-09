//! Errors of the disk storage.

use std::fmt;
use std::io;
use std::path::PathBuf;

use raft_core::{LogIndex, NodeId};

/// Why a state could not be created, read, written or recovered.
///
/// Every variant is final for the storage value that returned it: after a
/// failed write the storage refuses further writes, and a state that failed
/// to load is never replaced by a fresh one.
#[derive(Debug)]
pub enum StorageError {
    /// An operating-system call failed.
    Io {
        /// What the storage was doing.
        op: &'static str,
        /// File or directory involved.
        path: PathBuf,
        /// The error reported by the system.
        source: io::Error,
    },
    /// `open` found no state file: the directory was never initialized, or
    /// its state was removed. A server that had state must not restart empty.
    Missing(PathBuf),
    /// `init` was asked to create a data directory whose parent does not
    /// exist. Missing ancestors are not created, since this storage would
    /// not make their entries durable.
    MissingParent(PathBuf),
    /// This platform offers no way to make a rename durable (no directory
    /// sync), so the storage refuses to run on it.
    Unsupported,
    /// `init` found a state or temporary file: the directory already belongs
    /// to a server, or holds the remains of one.
    AlreadyInitialized(PathBuf),
    /// The file is shorter than its header says, or than any valid file.
    Truncated {
        /// Length the file should have.
        expected: u64,
        /// Length it has.
        found: u64,
    },
    /// The file is longer than its header says.
    TrailingBytes {
        /// Length the file should have.
        expected: u64,
        /// Length it has.
        found: u64,
    },
    /// The file does not start with the state file magic.
    BadMagic,
    /// The file was written in a format this version cannot read.
    UnsupportedVersion(u32),
    /// The contents do not match their checksum.
    ChecksumMismatch {
        /// Checksum stored in the file.
        stored: u32,
        /// Checksum of the contents.
        computed: u32,
    },
    /// The checksum matches but a field is invalid.
    Malformed(&'static str),
    /// The directory belongs to another server.
    WrongNode {
        /// Node that tried to use it.
        expected: NodeId,
        /// Node recorded in the state file.
        found: NodeId,
    },
    /// A log write does not fit the stored log: it keeps more entries than
    /// are stored, or its entries do not continue at `keep + 1`.
    InvalidWrite(LogIndex),
    /// An earlier write failed, so what is on disk is unknown; the storage
    /// refuses to write until it is recovered again.
    Poisoned,
    /// The stored state is readable but `raft-core` refuses to start on it.
    Rejected(raft_core::Error),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Io { op, path, source } => {
                write!(f, "{op} {}: {source}", path.display())
            }
            StorageError::Missing(path) => write!(f, "no state at {}", path.display()),
            StorageError::MissingParent(path) => {
                write!(f, "parent directory {} does not exist", path.display())
            }
            StorageError::Unsupported => {
                write!(f, "durable storage is only supported on Unix")
            }
            StorageError::AlreadyInitialized(path) => {
                write!(f, "{} already holds state", path.display())
            }
            StorageError::Truncated { expected, found } => {
                write!(f, "state file truncated: {found} of {expected} bytes")
            }
            StorageError::TrailingBytes { expected, found } => {
                write!(f, "state file has {found} bytes, expected {expected}")
            }
            StorageError::BadMagic => write!(f, "not a Raft state file"),
            StorageError::UnsupportedVersion(v) => write!(f, "unsupported format version {v}"),
            StorageError::ChecksumMismatch { stored, computed } => write!(
                f,
                "checksum mismatch: stored {stored:#010x}, computed {computed:#010x}"
            ),
            StorageError::Malformed(what) => write!(f, "malformed state file: {what}"),
            StorageError::WrongNode { expected, found } => {
                write!(f, "state belongs to {found}, not {expected}")
            }
            StorageError::InvalidWrite(at) => write!(f, "log write does not fit at {at}"),
            StorageError::Poisoned => write!(f, "an earlier write failed; recover first"),
            StorageError::Rejected(e) => write!(f, "recovered state rejected: {e}"),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StorageError::Io { source, .. } => Some(source),
            StorageError::Rejected(e) => Some(e),
            _ => None,
        }
    }
}
