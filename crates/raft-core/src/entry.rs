//! Entries of the replicated log.

use std::cmp::Ordering;

use crate::types::{LogIndex, Term};

/// Identifies a log entry by its term and index, without its command.
///
/// [`LogId::ZERO`] stands for "no entry": it is the last entry of an empty
/// log. Every real entry has an index of at least 1 and a term of at least 1.
///
/// The order is the one Raft uses to decide which of two logs is more
/// up-to-date (§5.4.1): compare the terms first, and only if they are equal
/// compare the indices. A log ending in a higher term is more up-to-date even
/// if it is shorter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct LogId {
    /// Term of the entry.
    pub term: Term,
    /// Index of the entry.
    pub index: LogIndex,
}

impl LogId {
    /// The "entry" before the first one: the last entry of an empty log.
    pub const ZERO: Self = Self::new(Term::ZERO, LogIndex::ZERO);

    /// Creates a log id from a term and an index.
    pub const fn new(term: Term, index: LogIndex) -> Self {
        Self { term, index }
    }
}

impl Ord for LogId {
    fn cmp(&self, other: &Self) -> Ordering {
        self.term
            .cmp(&other.term)
            .then(self.index.cmp(&other.index))
    }
}

impl PartialOrd for LogId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A single entry in the replicated log (§5.3).
///
/// Raft itself never looks inside `command`: it only agrees on the order of
/// commands. Interpreting them is up to the state machine built on top
/// (for example, a key-value store).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    /// Term in which the leader received this entry from a client.
    pub term: Term,
    /// Position of this entry in the log.
    pub index: LogIndex,
    /// Opaque command for the state machine.
    pub command: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(term: u64, index: u64) -> LogId {
        LogId::new(Term::new(term), LogIndex::new(index))
    }

    #[test]
    fn zero_is_the_empty_log_and_sorts_first() {
        assert_eq!(LogId::default(), LogId::ZERO);
        assert!(LogId::ZERO < id(1, 1));
    }

    #[test]
    fn log_ids_compare_by_term_first_then_index() {
        // A higher last term wins regardless of length.
        assert!(id(3, 1) > id(2, 100));
        // Equal terms: the longer log wins.
        assert!(id(2, 6) > id(2, 5));
        assert_eq!(id(2, 5).cmp(&id(2, 5)), Ordering::Equal);
    }
}
