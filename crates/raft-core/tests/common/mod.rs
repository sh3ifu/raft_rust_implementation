//! The deterministic in-process host shared by the scenario tests.
//!
//! It delivers messages in an order the test chooses, fires timers on demand
//! (or, in timed simulations, from a seeded virtual clock), and checks after
//! every step that
//!
//! * there is at most one leader per term (Election Safety),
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
//! * two logs that hold an entry with the same index and term agree on every
//!   entry up to it (Log Matching),
//! * each node applies entries in index order without gaps or repeats, and
//!   no two nodes apply different entries at the same index (State Machine
//!   Safety),
//! * a leader holds every entry committed in its term or before (Leader
//!   Completeness), and
//! * a leader's `matchIndex` for a peer never decreases within its term.
//!
//! The simulator's "persisted" state is a map in memory. It stands in for
//! stable storage only so that the durability contract can be checked and
//! nodes can be rebuilt after a simulated crash; nothing here is durable. By
//! default writes complete as soon as they are requested; nodes listed in
//! `manual_persist` keep their write in flight until the test completes or
//! fails it.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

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
        let config = Config::new(n, self.members.clone()).unwrap();
        let (node, effects) =
            Node::new(config, self.persisted[&n], self.disk_logs[&n].clone()).unwrap();
        self.nodes.insert(n, node);
        self.applied.insert(n, Vec::new());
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
                    });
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
        let (first, committed_by) = self
            .committed
            .entry(entry.index)
            .or_insert((entry.clone(), term_now));
        assert_eq!(
            *first, entry,
            "{n}: applied a different entry at {}",
            entry.index
        );
        *committed_by = (*committed_by).min(term_now);
    }

    /// Writes node `n`'s in-flight state to "disk", without telling the node.
    /// Returns the write's token, to acknowledge it with.
    pub fn land_write(&mut self, n: NodeId) -> PersistToken {
        let (token, hard_state, log) = self.in_flight.remove(&n).expect("no write in flight");
        if let Some(candidate) = hard_state.voted_for {
            self.record_vote(n, hard_state.current_term, candidate);
        }
        self.persisted.insert(n, hard_state);
        write_log(self.disk_logs.get_mut(&n).unwrap(), &log);
        // Whatever a node persists, it must be able to restart from.
        let config = Config::new(n, self.members.clone()).unwrap();
        if let Err(e) = Node::new(config, hard_state, self.disk_logs[&n].clone()) {
            panic!("{n}: persisted a state it cannot recover from: {e}");
        }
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
        token
    }

    fn check_safety(&mut self) {
        for (&n, node) in &self.nodes {
            if node.role() != Role::Leader {
                continue;
            }
            let t = node.current_term();
            let leader = *self.leaders.entry(t).or_insert(n);
            assert_eq!(leader, n, "two leaders in {t}: {leader} and {n}");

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

        let up: Vec<&Node> = self
            .nodes
            .iter()
            .filter(|(n, _)| !self.down.contains(n))
            .map(|(_, node)| node)
            .collect();
        for (i, a) in up.iter().enumerate() {
            for b in &up[i + 1..] {
                let (a, b) = (a.log(), b.log());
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
    pub fn crash(&mut self, n: u64) {
        self.down.insert(id(n));
        self.in_flight.remove(&id(n));
        self.timers.remove(&id(n));
        if let Some(c) = &mut self.clock {
            c.deadlines.remove(&id(n));
        }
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
