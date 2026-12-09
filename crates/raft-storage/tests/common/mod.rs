//! Shared helpers: scratch directories, a host loop that drives a node
//! through its storage, and a fixed five-write scenario for node `n1` of
//! `{n1, n2, n3}`.

#![allow(dead_code)]

use std::fs;
use std::path::PathBuf;

use raft_core::{
    AppendEntriesRequest, Config, Effect, Event, HardState, LogEntry, LogIndex, Message, Node,
    NodeId, RequestVoteRequest, Term,
};
use raft_storage::DiskStorage;

pub fn n(id: u64) -> NodeId {
    NodeId::new(id)
}

pub fn config() -> Config {
    Config::new(n(1), [n(1), n(2), n(3)]).unwrap()
}

/// An empty directory unique to `name`, under Cargo's scratch directory.
pub fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("raft-storage")
        .join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.parent().unwrap()).unwrap();
    dir
}

/// Steps `node` with `event` and every persist outcome that follows,
/// executing each write with `storage`. Returns the released effects; the
/// error is that of the step that failed (after a failed write,
/// `Error::Halted`), together with whatever was released before it.
pub fn drive(
    storage: &mut DiskStorage,
    node: &mut Node,
    event: Event,
) -> (Vec<Effect>, Result<(), raft_core::Error>) {
    let mut released = Vec::new();
    let mut next = Some(event);
    while let Some(event) = next.take() {
        let effects = match node.step(event) {
            Ok(effects) => effects,
            Err(e) => return (released, Err(e)),
        };
        for effect in effects {
            match storage.execute(&effect) {
                Some(outcome) => next = Some(outcome),
                None => released.push(effect),
            }
        }
    }
    (released, Ok(()))
}

pub fn entry(term: u64, index: u64, command: &str) -> LogEntry {
    LogEntry {
        term: Term::new(term),
        index: LogIndex::new(index),
        command: command.as_bytes().to_vec(),
    }
}

pub fn request_vote(term: u64, candidate: u64, last_index: u64, last_term: u64) -> Event {
    Event::Message {
        from: n(candidate),
        message: Message::RequestVoteRequest(RequestVoteRequest {
            term: Term::new(term),
            candidate_id: n(candidate),
            last_log_index: LogIndex::new(last_index),
            last_log_term: Term::new(last_term),
        }),
    }
}

pub fn append(
    term: u64,
    leader: u64,
    prev: (u64, u64),
    entries: Vec<LogEntry>,
    commit: u64,
) -> Event {
    Event::Message {
        from: n(leader),
        message: Message::AppendEntriesRequest(AppendEntriesRequest {
            term: Term::new(term),
            leader_id: n(leader),
            prev_log_index: LogIndex::new(prev.0),
            prev_log_term: Term::new(prev.1),
            entries,
            leader_commit: LogIndex::new(commit),
        }),
    }
}

/// Number of writes in the scenario.
pub const STEPS: usize = 5;

/// The event of scenario step `step` (1-based). Each one makes `n1` request
/// exactly one write.
pub fn step_event(step: usize) -> Event {
    match step {
        // Vote for n2 in term 1.
        1 => request_vote(1, 2, 0, 0),
        // Accept two entries from n2.
        2 => append(1, 2, (0, 0), vec![entry(1, 1, "a"), entry(1, 2, "b")], 0),
        // Vote for n3 in term 2.
        3 => request_vote(2, 3, 2, 1),
        // Accept a third entry from n3, committing the first two.
        4 => append(2, 3, (2, 1), vec![entry(2, 3, "c")], 2),
        // n2 leads term 3 and replaces the uncommitted third entry.
        5 => append(3, 2, (2, 1), vec![entry(3, 3, "d")], 2),
        _ => panic!("no step {step}"),
    }
}

/// Hard state and log after the first `step` writes of the scenario landed.
pub fn expected(step: usize) -> (HardState, Vec<LogEntry>) {
    let state = |term, vote: Option<u64>| HardState {
        current_term: Term::new(term),
        voted_for: vote.map(n),
    };
    match step {
        0 => (HardState::default(), vec![]),
        1 => (state(1, Some(2)), vec![]),
        2 => (state(1, Some(2)), vec![entry(1, 1, "a"), entry(1, 2, "b")]),
        3 => (state(2, Some(3)), vec![entry(1, 1, "a"), entry(1, 2, "b")]),
        4 => (
            state(2, Some(3)),
            vec![entry(1, 1, "a"), entry(1, 2, "b"), entry(2, 3, "c")],
        ),
        5 => (
            state(3, None),
            vec![entry(1, 1, "a"), entry(1, 2, "b"), entry(3, 3, "d")],
        ),
        _ => panic!("no step {step}"),
    }
}

/// Votes granted among `effects`, as (term, candidate).
pub fn granted_votes(effects: &[Effect]) -> Vec<(u64, u64)> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Send {
                to,
                message: Message::RequestVoteResponse(r),
            } if r.vote_granted => Some((r.term.get(), to.get())),
            _ => None,
        })
        .collect()
}

/// Successful `AppendEntries` responses among `effects`, as (request term,
/// acknowledged index).
pub fn append_acks(effects: &[Effect]) -> Vec<(u64, u64)> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Send {
                message: Message::AppendEntriesResponse(r),
                ..
            } if r.success => Some((r.request_term.get(), r.index.get())),
            _ => None,
        })
        .collect()
}

/// Asks the recovered node to vote for every other candidate in its current
/// term and asserts it refuses whenever it already voted in that term.
pub fn assert_no_second_vote(storage: &mut DiskStorage, node: &mut Node) {
    let term = node.current_term().get();
    let Some(voted) = node.voted_for() else {
        return;
    };
    for other in [2, 3].into_iter().filter(|&c| n(c) != voted) {
        // A log that is at least as up to date as any log of the scenario.
        let (released, result) = drive(storage, node, request_vote(term, other, 100, term));
        result.unwrap();
        assert!(
            granted_votes(&released).is_empty(),
            "voted for n{other} in term {term} after voting for {voted}"
        );
    }
}
