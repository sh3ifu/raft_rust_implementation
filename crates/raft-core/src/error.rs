//! Errors returned when building a node.

use std::fmt;

use crate::types::{LogIndex, NodeId, Term};

/// Why a [`Config`](crate::Config) or [`Node`](crate::Node) could not be
/// created, or why a [`Node`](crate::Node) refused an event.
///
/// The construction errors all mean the inputs (usually the state recovered
/// from disk) are inconsistent; the node refuses to start rather than run on
/// them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// A write of the hard state failed, so the node stopped for good. The
    /// host must discard it and rebuild it from what is on stable storage.
    Halted,
    /// The host reported the result of a write the node is not waiting for:
    /// nothing is in flight, or the token is not the one of the write in
    /// flight (a late or duplicated outcome). The event was ignored; the node
    /// is unchanged and still waits for the current write.
    UnexpectedPersistResult,
    /// A proposal reached a node that is not the leader. The event was
    /// ignored. Carries the leader this node knows of, if any, so the
    /// client can retry there.
    NotLeader(Option<NodeId>),
    /// The node's own id is not among the cluster members.
    NotAMember(NodeId),
    /// The recovered `voted_for` names a server outside the cluster.
    VotedForNonMember(NodeId),
    /// The recovered log is not a valid Raft log at this entry: indices must
    /// run 1, 2, 3, … and terms must be non-zero and never decrease.
    MalformedLog(LogIndex),
    /// The last log entry is from a term later than the current term, which
    /// a correct server can never reach.
    LastLogTermAhead {
        /// Term of the last log entry.
        last_log_term: Term,
        /// Recovered current term.
        current_term: Term,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Halted => write!(f, "node halted after a failed write of its hard state"),
            Error::UnexpectedPersistResult => {
                write!(f, "persist result does not match the write in flight")
            }
            Error::NotLeader(Some(leader)) => write!(f, "not the leader; try {leader}"),
            Error::NotLeader(None) => write!(f, "not the leader, and no leader is known"),
            Error::NotAMember(id) => write!(f, "{id} is not a member of its own cluster"),
            Error::VotedForNonMember(id) => write!(f, "voted for {id}, which is not a member"),
            Error::MalformedLog(index) => write!(f, "recovered log is malformed at entry {index}"),
            Error::LastLogTermAhead {
                last_log_term,
                current_term,
            } => write!(
                f,
                "last log term {last_log_term} is ahead of current term {current_term}"
            ),
        }
    }
}

impl std::error::Error for Error {}
