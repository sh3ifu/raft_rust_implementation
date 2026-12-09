//! The deterministic in-process host shared by the scenario tests.
//!
//! It delivers messages in an order the test chooses, fires timers on demand
//! (or, in timed simulations, from a seeded virtual clock), and checks after
//! every step that
//!
//! * there is at most one leader per term (Election Safety),
//! * a leader never deletes or overwrites an entry of its own log while it
//!   leads (Leader Append-Only),
//! * no server votes for two candidates in the same term,
//! * every effect batch has the documented shape: `Persist` alone, or sends
//!   and applied entries followed by at most one `ArmTimer`, and
//! * nothing is sent, applied or armed while a write is in flight or before
//!   the hard state and log it depends on are durable; in particular every
//!   granted vote that goes out is either itself on "disk" or superseded
//!   there by a later term, and every `AppendEntries` success covers entries
//!   that are on "disk",
//! * every timer the host arms is the node's newest arming, so coalesced
//!   armings release only the latest token, and tokens only move forward,
//! * no two entries ever written to stable storage share an index and term
//!   but differ, and two logs (in memory for running nodes, on "disk" for
//!   crashed ones) that hold an entry with the same index and term agree on
//!   every entry up to it (Log Matching),
//! * each node applies entries in index order without gaps or repeats, and
//!   no two nodes apply different entries at the same index (State Machine
//!   Safety),
//! * every entry any node has seen committed is held by every running
//!   leader of the term it was committed in or a later one, and was held at
//!   election by every leader of a later term, including leaders that have
//!   since stepped down or crashed (Leader Completeness, checked against an
//!   unchanging election-time copy of each leader's log),
//! * within one incarnation, a running node's entries up to its commit index
//!   never change, even while the commit index stays put,
//! * with `check_commit_quorum`, an entry a node newly holds as committed is
//!   on the disks of a majority at that moment, before the node's own write
//!   of it lands,
//! * every entry a node applied is on its disk, also while it is down, so it
//!   survives a restart,
//! * once the host has carried out a batch and the node has no write in
//!   flight, the host has applied exactly up to the node's `lastApplied`,
//!   and
//! * a leader's `matchIndex` for a peer never decreases within its term.
//!
//! These checks run after every batch of effects, every write that lands or
//! fails, every crash and every injected [`Fault`].
//!
//! `commitIndex` and `lastApplied` are volatile (Figure 2) and so is the
//! state machine in this model: a restarted node starts both at 0 and
//! applies its committed entries again from index 1. The in-order apply
//! check therefore restarts with each incarnation instead of expecting
//! `lastApplied` to survive a crash; what must survive is the log.
//!
//! The simulator's "persisted" state is a map in memory. It stands in for
//! stable storage only so that the durability contract can be checked and
//! nodes can be rebuilt after a simulated crash; nothing here is durable. By
//! default writes complete as soon as they are requested; nodes listed in
//! `manual_persist` keep their write in flight until the test completes or
//! fails it.
//!
//! [`Chaos`] drives a `Sim` with a seeded, bounded schedule of [`Fault`]s
//! (message loss, duplication, delay and reordering, partitions, crashes
//! before and after a write, failing writes, stale timers and write outcomes)
//! and reports any failure with its seed, step, fault and trace.

#![allow(dead_code)]

use std::any::Any;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::panic::{AssertUnwindSafe, catch_unwind};

use raft_core::{
    AppendEntriesRequest, AppendEntriesResponse, Config, Effect, Error, Event, HardState, LogEntry,
    LogId, LogIndex, LogWrite, Message, Node, NodeId, PersistToken, RequestVoteRequest,
    RequestVoteResponse, Role, Term, TimerKind, TimerToken,
};

pub fn id(n: u64) -> NodeId {
    NodeId::new(n)
}

pub fn term(t: u64) -> Term {
    Term::new(t)
}

pub fn idx(i: u64) -> LogIndex {
    LogIndex::new(i)
}

pub fn log(t: u64, i: u64) -> LogId {
    LogId::new(Term::new(t), LogIndex::new(i))
}

pub fn hard(t: u64, voted_for: Option<u64>) -> HardState {
    HardState {
        current_term: term(t),
        voted_for: voted_for.map(id),
    }
}

/// An entry whose command names its term and index, so entries written by
/// different leaders at the same index never compare equal.
pub fn entry(t: u64, i: u64) -> LogEntry {
    LogEntry {
        term: term(t),
        index: idx(i),
        command: format!("t{t}i{i}").into_bytes(),
    }
}

/// A log with one entry per term listed, at indices 1, 2, 3, …
pub fn entries(terms: &[u64]) -> Vec<LogEntry> {
    terms
        .iter()
        .enumerate()
        .map(|(i, &t)| entry(t, i as u64 + 1))
        .collect()
}

/// A log whose last entry is `last`. Election tests only care about that
/// entry, so every entry before it has the same term.
pub fn log_ending_at(last: LogId) -> Vec<LogEntry> {
    entries(&vec![last.term.get(); last.index.get() as usize])
}

pub fn request_vote(t: u64, candidate: u64, last: LogId) -> Message {
    Message::RequestVoteRequest(RequestVoteRequest {
        term: term(t),
        candidate_id: id(candidate),
        last_log_index: last.index,
        last_log_term: last.term,
    })
}

pub fn vote(t: u64, granted: bool) -> Message {
    Message::RequestVoteResponse(RequestVoteResponse {
        term: term(t),
        vote_granted: granted,
    })
}

pub fn heartbeat(t: u64, leader: u64, prev: LogId) -> Message {
    append(t, leader, prev, Vec::new(), 0)
}

pub fn append(t: u64, leader: u64, prev: LogId, entries: Vec<LogEntry>, commit: u64) -> Message {
    Message::AppendEntriesRequest(AppendEntriesRequest {
        term: term(t),
        leader_id: id(leader),
        prev_log_index: prev.index,
        prev_log_term: prev.term,
        entries,
        leader_commit: idx(commit),
    })
}

/// The answer to a heartbeat with `prev` = [`LogId::ZERO`] from an empty
/// log.
pub fn append_response(t: u64, success: bool) -> Message {
    append_reply(t, success, 0, 0)
}

/// The answer, in term `t`, to a request of the same term.
pub fn append_reply(t: u64, success: bool, index: u64, last: u64) -> Message {
    reply_to(t, t, success, index, last)
}

/// The answer, in term `t`, to a request of term `request_term`.
pub fn reply_to(request_term: u64, t: u64, success: bool, index: u64, last: u64) -> Message {
    Message::AppendEntriesResponse(AppendEntriesResponse {
        term: term(t),
        request_term: term(request_term),
        success,
        index: idx(index),
        last_log_index: idx(last),
    })
}

pub fn from(n: u64, message: Message) -> Event {
    Event::Message {
        from: id(n),
        message,
    }
}

/// The state an effect asks to persist, if it is a `Persist`.
pub fn persist(effect: &Effect) -> Option<HardState> {
    match effect {
        Effect::Persist { state, .. } => Some(*state),
        _ => None,
    }
}

/// The state requested by a batch made of a lone `Persist`, if it is one.
pub fn only_persist(effects: &[Effect]) -> Option<HardState> {
    match effects {
        [effect] => persist(effect),
        _ => None,
    }
}

pub fn send(to: u64, message: Message) -> Effect {
    Effect::Send {
        to: id(to),
        message,
    }
}

/// The entries applied by a batch, in order.
pub fn applied(effects: &[Effect]) -> Vec<LogEntry> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Apply { entry } => Some(entry.clone()),
            _ => None,
        })
        .collect()
}

/// Brings a stored log up to date as a host would.
pub fn write_log(disk: &mut Vec<LogEntry>, write: &LogWrite) {
    let keep = write.keep.get() as usize;
    assert!(
        keep <= disk.len(),
        "write keeps more entries than are stored"
    );
    disk.truncate(keep);
    disk.extend(write.entries.iter().cloned());
}

/// SplitMix64: a tiny seeded PRNG, so the tests need no dependencies and
/// every run with the same seed is identical.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `lo..=hi`.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }

    /// A value in `0..len`.
    pub fn index(&mut self, len: usize) -> usize {
        (self.next() % len as u64) as usize
    }
}

/// Host-side timing, in virtual milliseconds. The election timeout is drawn
/// afresh on every arming, as §5.2 recommends; the core never sees it.
pub const ELECTION_TIMEOUT_MS: (u64, u64) = (150, 300);
pub const HEARTBEAT_INTERVAL_MS: u64 = 50;
pub const NETWORK_DELAY_MS: (u64, u64) = (1, 20);

/// Virtual clock for the timed tests.
pub struct Clock {
    pub now: u64,
    pub rng: Rng,
    /// When each node's armed timer goes off, and with which token.
    pub deadlines: BTreeMap<NodeId, (u64, TimerToken)>,
}

#[derive(Debug, Clone)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub message: Message,
    /// Delivery time; only meaningful with a clock.
    pub at: u64,
    /// Order in which the message was sent; a duplicate keeps it.
    pub seq: u64,
}

pub struct Sim {
    pub members: Vec<NodeId>,
    pub nodes: BTreeMap<NodeId, Node>,
    /// In-memory stand-in for each host's stable storage.
    pub persisted: BTreeMap<NodeId, HardState>,
    pub disk_logs: BTreeMap<NodeId, Vec<LogEntry>>,
    /// Writes requested by a `Persist` and not completed yet.
    pub in_flight: BTreeMap<NodeId, (PersistToken, HardState, LogWrite)>,
    /// Nodes whose writes wait for the test to complete or fail them.
    pub manual_persist: BTreeSet<NodeId>,
    /// Token of the timer each host last actually armed.
    pub timers: BTreeMap<NodeId, TimerToken>,
    pub queue: VecDeque<Envelope>,
    pub down: BTreeSet<NodeId>,
    /// Every leader ever seen, by term.
    pub leaders: BTreeMap<Term, NodeId>,
    /// Every vote ever persisted: (voter, term) -> candidate.
    pub votes: BTreeMap<(NodeId, Term), NodeId>,
    /// Entries applied by each node since it was last (re)started.
    pub applied: BTreeMap<NodeId, Vec<LogEntry>>,
    /// Every entry any node applied, with the lowest term any node applying
    /// it was in: the entry was committed in that term or earlier.
    pub committed: BTreeMap<LogIndex, (LogEntry, Term)>,
    /// matchIndex last seen for (leader, term, peer).
    pub match_seen: BTreeMap<(NodeId, Term, NodeId), LogIndex>,
    pub clock: Option<Clock>,
    /// Each leader's log as last seen while it led, by term, to check that
    /// it only grows (Leader Append-Only).
    pub leader_logs: BTreeMap<Term, (NodeId, Vec<LogEntry>)>,
    /// Each leader's log as it was when it was first seen leading, by term;
    /// never updated, and kept after the leader steps down or crashes.
    pub elected_logs: BTreeMap<Term, (NodeId, Vec<LogEntry>)>,
    /// Every entry ever written to stable storage, by (term, index).
    pub entry_ids: BTreeMap<(Term, LogIndex), LogEntry>,
    /// The entries up to its commit index each running node has held since
    /// it was booted; they must never change.
    pub commit_prefix: BTreeMap<NodeId, Vec<LogEntry>>,
    /// Whether an entry may count as committed only once it is on the disks
    /// of a majority. Off by default, since some scenarios forge the
    /// messages that make a node commit.
    pub check_commit_quorum: bool,
    /// Indices whose entry in `committed` is new or has a lower term since
    /// the history of leaders was last checked against it.
    fresh_commits: BTreeSet<LogIndex>,
    /// Directed links the network drops (a partition).
    pub cut: BTreeSet<(NodeId, NodeId)>,
    /// Incarnation of each node, bumped every time it is (re)built.
    pub incarnation: BTreeMap<NodeId, u64>,
    /// Timer tokens the current incarnation has superseded.
    pub old_timers: BTreeMap<NodeId, Vec<TimerToken>>,
    /// Tokens of writes the current incarnation has already landed.
    pub old_writes: BTreeMap<NodeId, Vec<PersistToken>>,
    /// Timeouts and write outcomes meant for an earlier incarnation, with
    /// that incarnation; the host must fence them.
    pub stale: Vec<(NodeId, u64, Event)>,
    /// How often each kind of fault actually took effect.
    pub faults: BTreeMap<&'static str, u64>,
    /// One line per injected fault, with the cluster state after it.
    pub trace: Vec<String>,
    /// Sequence number of the next message sent.
    next_seq: u64,
    /// Sequence numbers of the messages a node has processed.
    delivered: BTreeSet<u64>,
    /// Highest sequence number each node has processed.
    latest_delivered: BTreeMap<NodeId, u64>,
}

impl Sim {
    /// A cluster of `size` brand new servers, timers fired by hand.
    pub fn new(size: u64) -> Self {
        Self::build(size, |_| (HardState::default(), Vec::new()), None)
    }

    /// A cluster whose servers recover the given state and a log ending in
    /// the given entry, timers fired by hand.
    pub fn with_state(size: u64, state: impl Fn(NodeId) -> (HardState, LogId)) -> Self {
        Self::build(
            size,
            |n| {
                let (hard_state, last) = state(n);
                (hard_state, log_ending_at(last))
            },
            None,
        )
    }

    /// A cluster whose servers recover the given state and log, timers fired
    /// by hand.
    pub fn with_logs(size: u64, state: impl Fn(NodeId) -> (HardState, Vec<LogEntry>)) -> Self {
        Self::build(size, state, None)
    }

    /// A cluster of brand new servers driven by a seeded virtual clock.
    pub fn timed(size: u64, seed: u64) -> Self {
        let clock = Clock {
            now: 0,
            rng: Rng(seed),
            deadlines: BTreeMap::new(),
        };
        Self::build(size, |_| (HardState::default(), Vec::new()), Some(clock))
    }

    fn build(
        size: u64,
        state: impl Fn(NodeId) -> (HardState, Vec<LogEntry>),
        clock: Option<Clock>,
    ) -> Self {
        let members: Vec<NodeId> = (1..=size).map(id).collect();
        let mut sim = Sim {
            members: members.clone(),
            nodes: BTreeMap::new(),
            persisted: BTreeMap::new(),
            disk_logs: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            manual_persist: BTreeSet::new(),
            timers: BTreeMap::new(),
            queue: VecDeque::new(),
            down: BTreeSet::new(),
            leaders: BTreeMap::new(),
            votes: BTreeMap::new(),
            applied: BTreeMap::new(),
            committed: BTreeMap::new(),
            match_seen: BTreeMap::new(),
            clock,
            leader_logs: BTreeMap::new(),
            elected_logs: BTreeMap::new(),
            entry_ids: BTreeMap::new(),
            commit_prefix: BTreeMap::new(),
            check_commit_quorum: false,
            fresh_commits: BTreeSet::new(),
            cut: BTreeSet::new(),
            incarnation: BTreeMap::new(),
            old_timers: BTreeMap::new(),
            old_writes: BTreeMap::new(),
            stale: Vec::new(),
            faults: BTreeMap::new(),
            trace: Vec::new(),
            next_seq: 0,
            delivered: BTreeSet::new(),
            latest_delivered: BTreeMap::new(),
        };
        for &m in &members {
            let (hard_state, log) = state(m);
            sim.persisted.insert(m, hard_state);
            sim.disk_logs.insert(m, log);
            sim.boot(m);
        }
        sim
    }

    /// (Re)creates a node from its persisted state, as a host does at startup.
    pub fn boot(&mut self, n: NodeId) {
        // Applied entries were committed and durable, so they survive.
        let disk = &self.disk_logs[&n];
        for entry in self.applied.get(&n).into_iter().flatten() {
            assert_eq!(
                disk.get(entry.index.get() as usize - 1),
                Some(entry),
                "{n}: restarted without entry {} it had applied",
                entry.index
            );
        }
        let config = Config::new(n, self.members.clone()).unwrap();
        let (node, effects) =
            Node::new(config, self.persisted[&n], self.disk_logs[&n].clone()).unwrap();
        self.nodes.insert(n, node);
        self.applied.insert(n, Vec::new());
        self.commit_prefix.insert(n, Vec::new());
        *self.incarnation.entry(n).or_insert(0) += 1;
        self.apply(n, effects);
    }

    pub fn node(&self, n: u64) -> &Node {
        &self.nodes[&id(n)]
    }

    /// The token of the timer node `n`'s host has armed.
    pub fn token(&self, n: u64) -> TimerToken {
        self.timers[&id(n)]
    }

    /// Hands one event to node `n` and executes the resulting effects.
    ///
    /// Returns every effect executed, including those released by writes
    /// that completed automatically along the way.
    pub fn step(&mut self, n: NodeId, event: Event) -> Vec<Effect> {
        assert!(!self.down.contains(&n), "{n} is down");
        let effects = self.nodes.get_mut(&n).unwrap().step(event).unwrap();
        let mut executed = effects.clone();
        executed.extend(self.apply(n, effects));
        executed
    }

    /// A client hands `command` to node `n`, which must be leader.
    pub fn propose(&mut self, n: u64, command: &str) -> Vec<Effect> {
        self.step(id(n), Event::Propose(command.as_bytes().to_vec()))
    }

    /// Checks that whatever node `n` releases now depends only on durable
    /// state.
    fn assert_durable(&self, n: NodeId, what: &dyn std::fmt::Debug) {
        assert!(
            !self.in_flight.contains_key(&n),
            "{n}: released {what:?} while a write was in flight"
        );
        let node = &self.nodes[&n];
        assert_eq!(
            self.persisted[&n],
            node.hard_state(),
            "{n}: released {what:?} before persisting the hard state it depends on"
        );
        assert_eq!(
            self.disk_logs[&n],
            node.log(),
            "{n}: released {what:?} before persisting the log it depends on"
        );
    }

    /// Executes one batch; returns the effects released by completing the
    /// write it requested, if that happened automatically.
    pub fn apply(&mut self, n: NodeId, effects: Vec<Effect>) -> Vec<Effect> {
        let batch_len = effects.len();
        let mut released = Vec::new();
        let mut timer_armed = false;
        for effect in effects {
            assert!(!timer_armed, "{n}: ArmTimer must be the last effect");
            match effect {
                Effect::Persist {
                    token,
                    state: hard_state,
                    log,
                } => {
                    assert_eq!(batch_len, 1, "{n}: Persist must be alone in its batch");
                    assert_eq!(
                        hard_state,
                        self.nodes[&n].hard_state(),
                        "{n}: Persist must carry the node's state"
                    );
                    // Once this write lands, the disk holds exactly the
                    // node's log.
                    let mut disk = self.disk_logs[&n].clone();
                    write_log(&mut disk, &log);
                    assert_eq!(
                        disk,
                        self.nodes[&n].log(),
                        "{n}: Persist must bring the stored log up to date"
                    );
                    let previous = self.in_flight.insert(n, (token, hard_state, log));
                    assert_eq!(previous, None, "{n}: two writes in flight");
                    // Check what the step changed, a commit index above all,
                    // against the disks as they are before this write lands.
                    self.check_safety();
                    if !self.manual_persist.contains(&n) {
                        released = self.complete_persist(n.get());
                    }
                }
                Effect::Send { to, message } => {
                    self.assert_durable(n, &message);
                    match &message {
                        Message::RequestVoteResponse(r) if r.vote_granted => {
                            // Either this very vote is on disk, or a later
                            // term is, after which a restarted node rejects
                            // every request of term `r.term`.
                            let disk = self.persisted[&n];
                            assert!(
                                disk.current_term > r.term
                                    || (disk.current_term == r.term && disk.voted_for == Some(to)),
                                "{n}: granted a vote in {} that is not on disk",
                                r.term
                            );
                            self.record_vote(n, r.term, to);
                        }
                        Message::AppendEntriesResponse(r) if r.success => {
                            assert!(
                                r.index.get() as usize <= self.disk_logs[&n].len(),
                                "{n}: acknowledged {} past its stored log",
                                r.index
                            );
                        }
                        Message::AppendEntriesRequest(r) => {
                            // Compare contents, not lengths: a request may
                            // only carry entries the sender has on disk.
                            let disk = &self.disk_logs[&n];
                            let stored = |i: LogIndex| disk.get((i.get() as usize).wrapping_sub(1));
                            if r.prev_log_index != LogIndex::ZERO {
                                assert_eq!(
                                    stored(r.prev_log_index).map(|e| e.term),
                                    Some(r.prev_log_term),
                                    "{n}: sent prev_log {} that is not on disk",
                                    r.prev_log_index
                                );
                            }
                            for entry in &r.entries {
                                assert_eq!(
                                    stored(entry.index),
                                    Some(entry),
                                    "{n}: sent entry {} that is not on disk",
                                    entry.index
                                );
                            }
                        }
                        _ => {}
                    }
                    let at = match &mut self.clock {
                        Some(c) => c.now + c.rng.range(NETWORK_DELAY_MS.0, NETWORK_DELAY_MS.1),
                        None => 0,
                    };
                    self.queue.push_back(Envelope {
                        from: n,
                        to,
                        message,
                        at,
                        seq: self.next_seq,
                    });
                    self.next_seq += 1;
                }
                Effect::Apply { entry } => {
                    self.assert_durable(n, &entry);
                    self.record_apply(n, entry);
                }
                Effect::ArmTimer { kind, token } => {
                    timer_armed = true;
                    self.assert_durable(n, &kind);
                    // Armings held during a write are coalesced: only the
                    // newest may come out, and never one older than the
                    // timer the host already has.
                    assert_eq!(
                        (kind, token),
                        self.nodes[&n].armed_timer(),
                        "{n}: released a timer that is not the newest arming"
                    );
                    if let Some(&previous) = self.timers.get(&n) {
                        assert!(token > previous, "{n}: timer token went backwards");
                        self.old_timers.entry(n).or_default().push(previous);
                    }
                    self.timers.insert(n, token);
                    if let Some(c) = &mut self.clock {
                        let delay = match kind {
                            TimerKind::Election => {
                                c.rng.range(ELECTION_TIMEOUT_MS.0, ELECTION_TIMEOUT_MS.1)
                            }
                            TimerKind::Heartbeat => HEARTBEAT_INTERVAL_MS,
                        };
                        c.deadlines.insert(n, (c.now + delay, token));
                    }
                }
            }
        }
        self.check_safety();
        // The node counts an entry as applied as soon as it commits it, but
        // may hold the `Apply` back until a write lands. With no write in
        // flight it holds nothing, so once the host has executed the whole
        // batch it must have applied exactly that far.
        let node = &self.nodes[&n];
        if !self.in_flight.contains_key(&n) && !node.is_halted() {
            assert_eq!(
                self.applied[&n].len() as u64,
                node.last_applied().get(),
                "{n}: the host applied fewer or more entries than lastApplied {}",
                node.last_applied()
            );
        }
        released
    }

    /// Node `n` applies `entry`: it must be the next one in its own
    /// sequence, and the same entry every other node applied at that index.
    fn record_apply(&mut self, n: NodeId, entry: LogEntry) {
        let node = &self.nodes[&n];
        assert!(
            entry.index <= node.commit_index(),
            "{n}: applied {} past its commit index",
            entry.index
        );
        assert_eq!(
            node.log().get(entry.index.get() as usize - 1),
            Some(&entry),
            "{n}: applied an entry that differs from its own log"
        );
        let sequence = self.applied.get_mut(&n).unwrap();
        assert_eq!(
            entry.index.get(),
            sequence.len() as u64 + 1,
            "{n}: applied out of order or twice"
        );
        sequence.push(entry.clone());
        let term_now = self.nodes[&n].current_term();
        self.record_committed(n, &entry, term_now);
    }

    /// Node `n`, in term `term_now`, holds `entry` as committed: it was
    /// committed in that term or earlier, and it is the only entry any node
    /// ever holds as committed at its index.
    fn record_committed(&mut self, n: NodeId, entry: &LogEntry, term_now: Term) {
        let fresh = !self.committed.contains_key(&entry.index);
        let (first, committed_by) = self
            .committed
            .entry(entry.index)
            .or_insert((entry.clone(), term_now));
        assert_eq!(
            first, entry,
            "{n}: holds a different entry committed at {}",
            entry.index
        );
        if fresh || term_now < *committed_by {
            *committed_by = term_now;
            self.fresh_commits.insert(entry.index);
        }
    }

    /// Writes node `n`'s in-flight state to "disk", without telling the node.
    /// Returns the write's token, to acknowledge it with.
    pub fn land_write(&mut self, n: NodeId) -> PersistToken {
        let (token, hard_state, log) = self.in_flight.remove(&n).expect("no write in flight");
        if let Some(candidate) = hard_state.voted_for {
            self.record_vote(n, hard_state.current_term, candidate);
        }
        self.old_writes.entry(n).or_default().push(token);
        for entry in &log.entries {
            let first = self
                .entry_ids
                .entry((entry.term, entry.index))
                .or_insert_with(|| entry.clone());
            assert_eq!(
                first, entry,
                "{n}: stored a second entry with the term and index of another"
            );
        }
        self.persisted.insert(n, hard_state);
        write_log(self.disk_logs.get_mut(&n).unwrap(), &log);
        // Whatever a node persists, it must be able to restart from.
        let config = Config::new(n, self.members.clone()).unwrap();
        if let Err(e) = Node::new(config, hard_state, self.disk_logs[&n].clone()) {
            panic!("{n}: persisted a state it cannot recover from: {e}");
        }
        self.check_safety();
        token
    }

    /// Records that `n` voted for `candidate` in `term`, on disk or on the
    /// wire, and checks it never voted for anyone else in that term.
    pub fn record_vote(&mut self, n: NodeId, term: Term, candidate: NodeId) {
        let first = *self.votes.entry((n, term)).or_insert(candidate);
        assert_eq!(first, candidate, "{n} voted twice in {term}");
    }

    /// Node `n`'s write succeeds; returns the effects this releases.
    pub fn complete_persist(&mut self, n: u64) -> Vec<Effect> {
        let token = self.land_write(id(n));
        self.step(id(n), Event::Persisted(token))
    }

    /// Node `n`'s write fails: nothing reaches the disk and the node halts.
    /// The node is left in place, so the test can inspect it. Returns the
    /// failed write's token.
    pub fn fail_persist(&mut self, n: u64) -> PersistToken {
        let (token, ..) = self.in_flight.remove(&id(n)).expect("no write in flight");
        let result = self
            .nodes
            .get_mut(&id(n))
            .unwrap()
            .step(Event::PersistFailed(token));
        assert_eq!(result, Err(Error::Halted));
        self.check_safety();
        token
    }

    /// Checks every invariant of the module docs on the current state. Runs
    /// after every batch of effects, every write that lands or fails, every
    /// crash and every injected fault.
    pub fn check_safety(&mut self) {
        // What a node applied was committed and durable, so its disk keeps
        // it, also while it is down.
        for (n, applied) in &self.applied {
            let disk = &self.disk_logs[n];
            if let Some(lost) = applied
                .iter()
                .find(|e| disk.get(e.index.get() as usize - 1) != Some(e))
            {
                panic!("{n}: applied entry {} is not on its disk", lost.index);
            }
        }

        // Within an incarnation, a running node's entries up to its commit
        // index never change, even while the commit index stays put.
        let mut newly_committed = Vec::new();
        for (&n, node) in &self.nodes {
            if self.down.contains(&n) {
                continue;
            }
            let prefix = self.commit_prefix.get_mut(&n).unwrap();
            let commit = node.commit_index().get() as usize;
            assert!(
                commit >= prefix.len(),
                "{n}: commit index went back from {} to {commit}",
                prefix.len()
            );
            assert!(
                node.log().starts_with(prefix),
                "{n}: committed prefix changed at commit index {commit}"
            );
            for entry in &node.log()[prefix.len()..commit] {
                newly_committed.push((n, entry.clone(), node.current_term()));
            }
            prefix.extend_from_slice(&node.log()[prefix.len()..commit]);
        }
        // A newly committed entry must be on the disks of a majority right
        // now: nobody counts an entry before it is durable, and once
        // committed no correct server deletes it, so late acknowledgements
        // and followers learning the commit later can never fail this.
        if self.check_commit_quorum {
            let quorum = self.members.len() / 2 + 1;
            for (n, entry, t) in &newly_committed {
                let on_disk = self
                    .members
                    .iter()
                    .filter(|m| {
                        self.disk_logs[m].get(entry.index.get() as usize - 1) == Some(entry)
                    })
                    .count();
                assert!(
                    on_disk >= quorum,
                    "{n}: committed {} in {t} while it is on {on_disk} of {} disks",
                    entry.index,
                    self.members.len()
                );
            }
        }
        // Whatever a running node holds as committed was committed in its
        // current term or earlier.
        for (n, entry, t) in newly_committed {
            self.record_committed(n, &entry, t);
        }

        let mut newly_elected = Vec::new();
        for (&n, node) in &self.nodes {
            // A crashed leader was checked while it ran; its history stays
            // in `elected_logs`.
            if node.role() != Role::Leader || self.down.contains(&n) {
                continue;
            }
            let t = node.current_term();
            let leader = *self.leaders.entry(t).or_insert(n);
            assert_eq!(leader, n, "two leaders in {t}: {leader} and {n}");

            if let Entry::Vacant(first_seen) = self.elected_logs.entry(t) {
                first_seen.insert((n, node.log().to_vec()));
                newly_elected.push(t);
            }
            let (_, led) = self.leader_logs.entry(t).or_insert((n, Vec::new()));
            assert!(
                node.log().starts_with(led),
                "{n}, leader of {t}: Leader Append-Only violated, log went from {led:?} to {:?}",
                node.log()
            );
            if led.len() != node.log().len() {
                *led = node.log().to_vec();
            }

            for (index, (entry, committed_by)) in &self.committed {
                if *committed_by <= t {
                    assert_eq!(
                        node.log().get(index.get() as usize - 1),
                        Some(entry),
                        "{n}, leader of {t}, lacks committed entry {index}"
                    );
                }
            }
            for peer in node.config().peers() {
                let matched = node.match_index(peer).unwrap();
                let seen = self.match_seen.entry((n, t, peer)).or_insert(matched);
                assert!(
                    matched >= *seen,
                    "{n}: matchIndex of {peer} went back from {seen} to {matched} in {t}"
                );
                *seen = matched;
            }
        }

        // Leader Completeness over the whole history: every leader of a term
        // after the one an entry was committed in held it when it was
        // elected, whether it still leads, stepped down or crashed. An entry
        // seen committed only later is checked against leaders elected
        // before that.
        for index in std::mem::take(&mut self.fresh_commits) {
            let (entry, by) = &self.committed[&index];
            for (&t, elected) in self.elected_logs.range((Excluded(*by), Unbounded)) {
                assert_elected_with(t, elected, entry, *by);
            }
        }
        for t in newly_elected {
            for (entry, by) in self.committed.values() {
                if *by < t {
                    assert_elected_with(t, &self.elected_logs[&t], entry, *by);
                }
            }
        }

        // Running nodes are compared by their logs in memory, crashed ones
        // by what they left on disk.
        let logs: Vec<&[LogEntry]> = self
            .nodes
            .iter()
            .map(|(n, node)| {
                if self.down.contains(n) {
                    &self.disk_logs[n][..]
                } else {
                    node.log()
                }
            })
            .collect();
        for (i, a) in logs.iter().enumerate() {
            for b in &logs[i + 1..] {
                let (a, b) = (*a, *b);
                // The last index at which both hold the same entry id.
                let shared = (0..a.len().min(b.len()))
                    .rev()
                    .find(|&k| a[k].term == b[k].term);
                if let Some(k) = shared {
                    assert_eq!(a[..=k], b[..=k], "Log Matching violated");
                }
            }
        }
    }

    /// Fires whatever timer node `n` currently has armed.
    pub fn fire(&mut self, n: u64) -> Vec<Effect> {
        let token = self.token(n);
        self.step(id(n), Event::Timeout(token))
    }

    pub fn deliver(&mut self, envelope: Envelope) {
        if self.down.contains(&envelope.to) {
            return;
        }
        if self.cut.contains(&(envelope.from, envelope.to)) {
            self.count("partition_drop");
            return;
        }
        // Counted only for messages the node actually processes: a second
        // delivery of the same message, or the first delivery of a message
        // after the node already processed one sent to it later.
        if !self.delivered.insert(envelope.seq) {
            self.count("duplicate");
        } else {
            let latest = self.latest_delivered.entry(envelope.to).or_insert(0);
            let overtaken = envelope.seq < *latest;
            *latest = (*latest).max(envelope.seq);
            if overtaken {
                self.count("reorder");
            }
        }
        self.step(
            envelope.to,
            Event::Message {
                from: envelope.from,
                message: envelope.message,
            },
        );
    }

    /// Delivers queued messages in FIFO order until none are left.
    pub fn deliver_all(&mut self) {
        let mut budget = 100_000;
        while let Some(envelope) = self.queue.pop_front() {
            budget -= 1;
            assert!(budget > 0, "messages never stopped flowing");
            self.deliver(envelope);
        }
    }

    /// Delivers the oldest queued message from `from` to `to`.
    pub fn deliver_one(&mut self, from: u64, to: u64) {
        let envelope = self.take_one(from, to);
        self.deliver(envelope);
    }

    /// Removes the oldest queued message from `from` to `to` without
    /// delivering it.
    pub fn take_one(&mut self, from: u64, to: u64) -> Envelope {
        let pos = self
            .queue
            .iter()
            .position(|e| e.from == id(from) && e.to == id(to))
            .unwrap_or_else(|| panic!("no message queued from n{from} to n{to}"));
        self.queue.remove(pos).unwrap()
    }

    /// Drops every queued message to or from node `n`.
    pub fn drop_traffic(&mut self, n: u64) {
        self.queue.retain(|e| e.from != id(n) && e.to != id(n));
    }

    /// Stops node `n`. A write still in flight is lost; use `land_write`
    /// first to model one that reached the disk just before the crash.
    ///
    /// Every timeout and write outcome addressed to this incarnation becomes
    /// stale: it is kept in `stale` so a test can check the host fences it.
    pub fn crash(&mut self, n: u64) {
        let n = id(n);
        let incarnation = self.incarnation[&n];
        let mut stale: Vec<Event> = Vec::new();
        stale.extend(
            self.old_timers
                .remove(&n)
                .into_iter()
                .flatten()
                .map(Event::Timeout),
        );
        stale.extend(self.timers.remove(&n).map(Event::Timeout));
        stale.extend(
            self.old_writes
                .remove(&n)
                .into_iter()
                .flatten()
                .map(Event::Persisted),
        );
        stale.extend(
            self.in_flight
                .remove(&n)
                .map(|(token, ..)| Event::Persisted(token)),
        );
        self.stale
            .extend(stale.into_iter().map(|e| (n, incarnation, e)));
        self.down.insert(n);
        if let Some(c) = &mut self.clock {
            c.deadlines.remove(&n);
        }
        self.check_safety();
    }

    /// The host receives `event` (a timeout or a write outcome) for node
    /// `n`'s incarnation `incarnation`. It reaches the node only if that
    /// incarnation is the one running; returns whether it did. Only an
    /// event kept from a newer, running incarnation counts as fenced; one
    /// for a server that is down has nothing to reach.
    pub fn host_event(&mut self, n: NodeId, incarnation: u64, event: Event) -> bool {
        if self.down.contains(&n) {
            return false;
        }
        if self.incarnation[&n] != incarnation {
            self.count("fenced");
            return false;
        }
        self.step(n, event);
        true
    }

    /// Queues `message` as if `from` had sent it to `to`, bypassing the
    /// checks on what a node sends. Only for tests that need a message no
    /// correct server would send.
    pub fn forge(&mut self, from: u64, to: u64, message: Message) {
        self.queue.push_back(Envelope {
            from: id(from),
            to: id(to),
            message,
            at: 0,
            seq: self.next_seq,
        });
        self.next_seq += 1;
    }

    /// Cuts every link between `group` and the other members, both ways.
    pub fn partition(&mut self, group: &[NodeId]) {
        for &a in group {
            for &b in &self.members {
                if !group.contains(&b) {
                    self.cut.insert((a, b));
                    self.cut.insert((b, a));
                }
            }
        }
    }

    pub fn heal(&mut self) {
        self.cut.clear();
    }

    pub fn count(&mut self, kind: &'static str) {
        *self.faults.entry(kind).or_insert(0) += 1;
    }

    /// One line per member: role, term, commit index / log length.
    pub fn digest(&self) -> String {
        let mut line = Vec::new();
        for n in &self.members {
            if self.down.contains(n) {
                line.push(format!("{n}:down"));
                continue;
            }
            let node = &self.nodes[n];
            let role = match node.role() {
                Role::Follower => 'F',
                Role::Candidate => 'C',
                Role::Leader => 'L',
            };
            line.push(format!(
                "{n}:{role}{} {}/{}",
                node.current_term().get(),
                node.commit_index().get(),
                node.log().len()
            ));
        }
        line.join(" ")
    }

    /// Everything about node `n` a stale event must leave unchanged.
    pub fn observable(&self, n: NodeId) -> impl PartialEq + std::fmt::Debug + use<> {
        let node = &self.nodes[&n];
        (
            node.role(),
            node.hard_state(),
            node.durable_hard_state(),
            node.log().to_vec(),
            node.durable_log_index(),
            node.commit_index(),
            node.last_applied(),
            node.armed_timer(),
            node.leader_id(),
        )
    }

    /// Carries out one fault or scheduling decision, checks every invariant,
    /// counts the step and appends it to the trace. Panics if the fault does
    /// not apply to the current state; [`Chaos`] only chooses applicable
    /// ones.
    pub fn inject(&mut self, fault: &Fault) {
        match *fault {
            Fault::Deliver => {
                let envelope = self.queue.pop_front().expect("nothing queued");
                self.deliver(envelope);
            }
            Fault::Reorder(i) => {
                assert!(i > 0, "reordering the oldest message is plain delivery");
                let envelope = self.queue.remove(i).expect("no such message");
                self.deliver(envelope);
            }
            Fault::Drop(i) => {
                self.queue.remove(i).expect("no such message");
            }
            Fault::Duplicate(i) => {
                let copy = self.queue[i].clone();
                self.queue.push_back(copy);
            }
            Fault::Delay => {
                assert!(self.queue.len() > 1, "nothing to delay it behind");
                let envelope = self.queue.pop_front().unwrap();
                self.queue.push_back(envelope);
            }
            Fault::Timeout(n) => {
                self.fire(n);
            }
            Fault::Propose(n) => {
                let command = format!("p{}", self.trace.len());
                self.propose(n, &command);
            }
            Fault::Partition(ref group) => {
                let group: Vec<NodeId> = group.iter().copied().map(id).collect();
                self.partition(&group);
            }
            Fault::Heal => self.heal(),
            Fault::Crash(n) => {
                if self.in_flight.contains_key(&id(n)) {
                    self.count("crash_before_persist");
                }
                self.crash(n);
            }
            Fault::CrashAfterPersist(n) => {
                self.land_write(id(n));
                self.crash(n);
            }
            Fault::Restart(n) => {
                assert!(self.down.contains(&id(n)), "n{n} is running");
                self.restart(n);
            }
            Fault::PersistOk(n) => {
                self.complete_persist(n);
            }
            Fault::PersistFail(n) => {
                // The host discards the halted node; it restarts later from
                // what is on disk.
                let token = self.fail_persist(n);
                self.crash(n);
                let incarnation = self.incarnation[&id(n)];
                self.stale
                    .push((id(n), incarnation, Event::PersistFailed(token)));
            }
            Fault::StaleTimer(n) => {
                let token = *self.old_timers[&id(n)].last().expect("no superseded timer");
                let before = self.observable(id(n));
                let effects = self.step(id(n), Event::Timeout(token));
                assert_eq!(effects, [], "n{n}: acted on superseded timer {token:?}");
                assert_eq!(self.observable(id(n)), before, "n{n}: superseded timer");
            }
            Fault::StaleAck(n) => {
                let token = *self.old_writes[&id(n)].last().expect("no landed write");
                let before = self.observable(id(n));
                let node = self.nodes.get_mut(&id(n)).unwrap();
                for event in [Event::Persisted(token), Event::PersistFailed(token)] {
                    assert_eq!(
                        node.step(event.clone()),
                        Err(Error::UnexpectedPersistResult),
                        "n{n}: accepted {event:?} for a write already landed"
                    );
                }
                assert_eq!(self.observable(id(n)), before, "n{n}: stale write outcome");
            }
            Fault::Fenced(i) => {
                let (n, incarnation, event) = self.stale.remove(i);
                let delivered = self.host_event(n, incarnation, event);
                assert!(
                    !delivered,
                    "{n}: delivered an event of an earlier incarnation"
                );
            }
        }
        self.check_safety();
        self.count(fault.kind());
        let line = format!("{:>4} {fault:?} | {}", self.trace.len(), self.digest());
        self.trace.push(line);
    }

    pub fn restart(&mut self, n: u64) {
        self.down.remove(&id(n));
        self.boot(id(n));
    }

    /// Nodes that are up and believe they are leader.
    pub fn leaders_up(&self) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter(|(n, node)| !self.down.contains(n) && node.role() == Role::Leader)
            .map(|(&n, _)| n)
            .collect()
    }

    /// The leader every up node agrees on, if there is one: it leads the
    /// highest term and every other up node follows it in that term.
    pub fn agreed_leader(&self) -> Option<NodeId> {
        let up: Vec<&Node> = self
            .nodes
            .iter()
            .filter(|(n, _)| !self.down.contains(n))
            .map(|(_, node)| node)
            .collect();
        let leader = up.iter().find(|node| node.role() == Role::Leader)?;
        let agreed = up.iter().all(|node| {
            node.current_term() == leader.current_term() && node.leader_id() == Some(leader.id())
        });
        agreed.then(|| leader.id())
    }

    /// Advances the virtual clock to `end`, firing timers and delivering
    /// messages in time order.
    pub fn run_until(&mut self, end: u64) {
        loop {
            let clock = self.clock.as_ref().expect("not a timed simulation");
            let next_timer = clock
                .deadlines
                .iter()
                .filter(|(n, _)| !self.down.contains(n))
                .map(|(&n, &(at, token))| (at, n, token))
                .min();
            let next_message = self
                .queue
                .iter()
                .enumerate()
                .min_by_key(|(_, e)| e.at)
                .map(|(i, e)| (e.at, i));

            let deliver_message = match (next_timer, next_message) {
                (None, None) => break,
                (Some(_), None) => false,
                (None, Some(_)) => true,
                (Some((timer_at, ..)), Some((message_at, _))) => message_at <= timer_at,
            };
            let at = if deliver_message {
                next_message.unwrap().0
            } else {
                next_timer.unwrap().0
            };
            if at > end {
                break;
            }
            self.clock.as_mut().unwrap().now = at;

            if deliver_message {
                let envelope = self.queue.remove(next_message.unwrap().1).unwrap();
                self.deliver(envelope);
            } else {
                let (_, n, token) = next_timer.unwrap();
                self.clock.as_mut().unwrap().deadlines.remove(&n);
                self.step(n, Event::Timeout(token));
            }
        }
        self.clock.as_mut().unwrap().now = end;
    }

    pub fn now(&self) -> u64 {
        self.clock.as_ref().unwrap().now
    }
}

/// One step of a fault-injecting schedule. Servers are named by number and
/// messages by their position in the queue, so a trace reads on its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// Deliver the oldest queued message.
    Deliver,
    /// Deliver the message at this position ahead of older ones.
    Reorder(usize),
    /// Lose the message at this position.
    Drop(usize),
    /// Queue a second copy of the message at this position.
    Duplicate(usize),
    /// Move the oldest message behind every other one.
    Delay,
    /// Fire the server's armed timer.
    Timeout(u64),
    /// A client hands a command to the server, which leads.
    Propose(u64),
    /// Cut every link between these servers and the rest.
    Partition(Vec<u64>),
    Heal,
    /// The server stops; a write in flight is lost.
    Crash(u64),
    /// The write in flight lands, then the server stops.
    CrashAfterPersist(u64),
    /// The server is rebuilt from what is on disk.
    Restart(u64),
    PersistOk(u64),
    /// The write in flight fails; the host discards the halted server.
    PersistFail(u64),
    /// The server gets the timeout of a timer it has since re-armed.
    StaleTimer(u64),
    /// The server gets the outcome of a write it already completed.
    StaleAck(u64),
    /// A timeout or write outcome of an earlier incarnation (index into
    /// `Sim::stale`) reaches the host, which must fence it.
    Fenced(usize),
}

impl Fault {
    pub fn kind(&self) -> &'static str {
        match self {
            Fault::Deliver => "deliver",
            Fault::Reorder(_) => "reorder_step",
            Fault::Drop(_) => "drop",
            Fault::Duplicate(_) => "duplicate_queued",
            Fault::Delay => "delay",
            Fault::Timeout(_) => "timeout",
            Fault::Propose(_) => "propose",
            Fault::Partition(_) => "partition",
            Fault::Heal => "heal",
            Fault::Crash(_) => "crash",
            Fault::CrashAfterPersist(_) => "crash_after_persist",
            Fault::Restart(_) => "restart",
            Fault::PersistOk(_) => "persist_ok",
            Fault::PersistFail(_) => "persist_fail",
            Fault::StaleTimer(_) => "stale_timer",
            Fault::StaleAck(_) => "stale_ack",
            Fault::Fenced(_) => "fenced_event",
        }
    }
}

/// Every counter a long enough chaos run must have seen move: one per kind
/// of step, plus what took effect at delivery (`duplicate`: a message
/// processed a second time; `reorder`: a message first processed after one
/// sent later to the same node; `partition_drop`) and at the host (`fenced`: an
/// event of an earlier incarnation dropped while a newer one runs).
pub const FAULT_KINDS: [&str; 22] = [
    "deliver",
    "reorder_step",
    "reorder",
    "drop",
    "duplicate_queued",
    "duplicate",
    "delay",
    "timeout",
    "propose",
    "partition",
    "partition_drop",
    "heal",
    "crash",
    "crash_before_persist",
    "crash_after_persist",
    "restart",
    "persist_ok",
    "persist_fail",
    "stale_timer",
    "stale_ack",
    "fenced_event",
    "fenced",
];

/// Steps of the random phase of every chaos run, so that a seed names one
/// run exactly.
pub const CHAOS_STEPS: usize = 400;

/// A bounded, seeded schedule of faults over a [`Sim`] whose writes all wait
/// for the schedule. The same seed and size always give the same trace: the
/// only source of choice is the seeded [`Rng`] and every collection it
/// draws from is ordered.
///
/// Every newly committed entry must be on the disks of a majority.
pub struct Chaos {
    pub sim: Sim,
    pub seed: u64,
    pub size: u64,
    rng: Rng,
    /// The test that scripts the faults, if they are not drawn from `seed`.
    scenario: Option<&'static str>,
}

impl Chaos {
    pub fn new(size: u64, seed: u64) -> Self {
        let mut sim = Sim::new(size);
        sim.manual_persist = sim.members.iter().copied().collect();
        sim.check_commit_quorum = true;
        Chaos {
            sim,
            seed,
            size,
            rng: Rng(seed),
            scenario: None,
        }
    }

    /// A cluster for the hand-written scenario `test`: faults come only
    /// from [`Chaos::apply`] and writes complete at once unless the test
    /// lists the node in `manual_persist`.
    pub fn scripted(size: u64, test: &'static str) -> Self {
        let mut chaos = Chaos::new(size, 0);
        chaos.sim.manual_persist.clear();
        chaos.scenario = Some(test);
        chaos
    }

    /// Applies `fault`; if any check fails, panics with the seed, step,
    /// fault, a replay command and the end of the trace.
    pub fn apply(&mut self, fault: Fault) {
        let sim = &mut self.sim;
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| sim.inject(&fault))) {
            self.fail(&fault, &panic_message(&*payload));
        }
    }

    /// Panics with `message` and everything needed to replay the run.
    pub fn fail(&self, fault: &Fault, message: &str) -> ! {
        let trace = &self.sim.trace;
        let tail = trace[trace.len().saturating_sub(40)..].join("\n");
        let (run, replay) = match self.scenario {
            Some(test) => (
                format!("manual scenario {test}"),
                format!("cargo test -p raft-core --test faults {test} -- --exact"),
            ),
            None => (
                format!("seed {}", self.seed),
                format!(
                    "RAFT_SEED={} RAFT_SIZE={} cargo test -p raft-core --test faults replay -- --nocapture",
                    self.seed, self.size
                ),
            ),
        };
        panic!(
            "{run}, size {size}, step {step}, fault {fault:?}: {message}\n\
             replay: {replay}\n\
             last {shown} of {total} steps:\n{tail}",
            size = self.size,
            step = trace.len(),
            shown = trace.len().min(40),
            total = trace.len(),
        )
    }

    /// Runs `steps` scheduling decisions; a step whose drawn fault does not
    /// apply to the current state does nothing.
    pub fn run(&mut self, steps: usize) {
        for _ in 0..steps {
            if let Some(fault) = self.choose() {
                self.apply(fault);
            }
        }
    }

    fn up(&self) -> Vec<u64> {
        let sim = &self.sim;
        sim.members
            .iter()
            .filter(|n| !sim.down.contains(n))
            .map(|n| n.get())
            .collect()
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.rng.index(from.len())])
    }

    /// Draws the next fault.
    fn choose(&mut self) -> Option<Fault> {
        let queued = self.sim.queue.len();
        let up = self.up();
        match self.rng.next() % 32 {
            0..=9 if queued > 0 => Some(Fault::Deliver),
            10 if queued > 1 => Some(Fault::Reorder(1 + self.rng.index(queued - 1))),
            11 if queued > 0 => Some(Fault::Drop(self.rng.index(queued))),
            12 if queued > 0 => Some(Fault::Duplicate(self.rng.index(queued))),
            13 if queued > 1 => Some(Fault::Delay),
            14..=16 => {
                let armed: Vec<u64> = up
                    .into_iter()
                    .filter(|&n| self.sim.timers.contains_key(&id(n)))
                    .collect();
                self.pick(&armed).map(Fault::Timeout)
            }
            17..=19 => {
                let leaders: Vec<u64> = self.sim.leaders_up().iter().map(|n| n.get()).collect();
                self.pick(&leaders).map(Fault::Propose)
            }
            20 if self.sim.cut.is_empty() => {
                let k = self.rng.range(1, self.size - 1);
                let offset = self.rng.next();
                let group = (0..k).map(|j| (offset + j) % self.size + 1).collect();
                Some(Fault::Partition(group))
            }
            20 => Some(Fault::Heal),
            21 => {
                let n = self.rng.range(1, self.size);
                Some(if self.sim.down.contains(&id(n)) {
                    Fault::Restart(n)
                } else if self.sim.in_flight.contains_key(&id(n)) && self.rng.next() % 2 == 0 {
                    Fault::CrashAfterPersist(n)
                } else {
                    Fault::Crash(n)
                })
            }
            22..=26 => {
                let writing: Vec<u64> = self.sim.in_flight.keys().map(|n| n.get()).collect();
                let n = self.pick(&writing)?;
                Some(if self.rng.next() % 16 == 0 {
                    Fault::PersistFail(n)
                } else {
                    Fault::PersistOk(n)
                })
            }
            27 => {
                let with_old: Vec<u64> = up
                    .into_iter()
                    .filter(|&n| {
                        self.sim
                            .old_timers
                            .get(&id(n))
                            .is_some_and(|t| !t.is_empty())
                    })
                    .collect();
                self.pick(&with_old).map(Fault::StaleTimer)
            }
            28 => {
                let with_old: Vec<u64> = up
                    .into_iter()
                    .filter(|&n| {
                        self.sim
                            .old_writes
                            .get(&id(n))
                            .is_some_and(|w| !w.is_empty())
                    })
                    .collect();
                self.pick(&with_old).map(Fault::StaleAck)
            }
            29 if !self.sim.stale.is_empty() => {
                Some(Fault::Fenced(self.rng.index(self.sim.stale.len())))
            }
            _ => None,
        }
    }

    /// Delivers every queued message, oldest first.
    pub fn drain(&mut self) {
        for _ in 0..100_000 {
            if self.sim.queue.is_empty() {
                return;
            }
            self.apply(Fault::Deliver);
        }
        self.fail(&Fault::Deliver, "messages never stopped flowing");
    }

    /// Stops injecting faults: heals the network, restarts every crashed
    /// server and lets every write land. Then a leader must emerge and one
    /// more proposal must bring every server to the same log, fully
    /// committed and applied, that keeps every entry ever committed.
    /// Returns that leader.
    pub fn settle(&mut self) -> NodeId {
        if !self.sim.cut.is_empty() {
            self.apply(Fault::Heal);
        }
        self.sim.manual_persist.clear();
        for n in self.sim.down.clone() {
            self.apply(Fault::Restart(n.get()));
        }
        for n in self.sim.in_flight.keys().copied().collect::<Vec<_>>() {
            self.apply(Fault::PersistOk(n.get()));
        }
        self.drain();
        for attempt in 0..20 {
            if self.sim.agreed_leader().is_some() {
                break;
            }
            // A current leader just sends heartbeats. Otherwise servers
            // take turns, since one with a stale log cannot win.
            let n = self
                .sim
                .leaders_up()
                .first()
                .map_or(attempt % self.size + 1, |l| l.get());
            self.apply(Fault::Timeout(n));
            self.drain();
        }
        let Some(leader) = self.sim.agreed_leader() else {
            self.fail(&Fault::Heal, "no leader after the faults stopped");
        };

        self.apply(Fault::Propose(leader.get()));
        for _ in 0..3 {
            self.apply(Fault::Timeout(leader.get()));
            self.drain();
        }
        let expected = self.sim.nodes[&leader].log().to_vec();
        for (index, (entry, _)) in &self.sim.committed {
            if expected.get(index.get() as usize - 1) != Some(entry) {
                self.fail(&Fault::Heal, &format!("lost committed entry {index}"));
            }
        }
        for &n in &self.sim.members {
            let node = &self.sim.nodes[&n];
            let converged = node.log() == expected
                && node.commit_index().get() == expected.len() as u64
                && self.sim.applied[&n] == expected;
            if !converged {
                self.fail(
                    &Fault::Heal,
                    &format!("{n} did not converge on {leader}'s log"),
                );
            }
        }
        leader
    }
}

/// The leader elected in term `t` with log `elected.1` held `entry`,
/// committed in term `by` or earlier.
fn assert_elected_with(t: Term, elected: &(NodeId, Vec<LogEntry>), entry: &LogEntry, by: Term) {
    let (leader, log) = elected;
    assert_eq!(
        log.get(entry.index.get() as usize - 1),
        Some(entry),
        "{leader} was elected leader of {t} without entry {} committed in {by}",
        entry.index
    );
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else {
        "non-string panic".to_string()
    }
}
