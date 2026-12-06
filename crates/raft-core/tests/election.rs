//! Deterministic scenario tests for leader election (§5.1–5.2, with the
//! §5.4.1 voting restriction).
//!
//! The tests play the host's role with a small in-process simulator. It
//! delivers messages in an order the test chooses, fires timers on demand (or,
//! in the `randomized_timeouts_*` tests, from a seeded virtual clock), and
//! checks after every step that
//!
//! * there is at most one leader per term (Election Safety),
//! * no server votes for two candidates in the same term,
//! * every effect batch has the documented shape: `Persist` alone, or sends
//!   followed by at most one `ArmTimer`, and
//! * nothing is sent, and no timer armed, while a write is in flight or
//!   before the state it depends on is durable; in particular every granted
//!   vote that goes out is either itself on "disk" or superseded there by a
//!   later term, and
//! * every timer the host arms is the node's newest arming, so coalesced
//!   armings release only the latest token, and tokens only move forward.
//!
//! The simulator's "persisted" state is a map in memory. It stands in for
//! stable storage only so that the durability contract can be checked and
//! nodes can be rebuilt after a simulated crash; nothing here is durable. By
//! default writes complete as soon as they are requested; nodes listed in
//! `manual_persist` keep their write in flight until the test completes or
//! fails it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use raft_core::{
    AppendEntriesRequest, AppendEntriesResponse, Config, Effect, Error, Event, HardState, LogId,
    LogIndex, Message, Node, NodeId, PersistToken, RequestVoteRequest, RequestVoteResponse, Role,
    Term, TimerKind, TimerToken,
};

fn id(n: u64) -> NodeId {
    NodeId::new(n)
}

fn term(t: u64) -> Term {
    Term::new(t)
}

fn log(t: u64, i: u64) -> LogId {
    LogId::new(Term::new(t), LogIndex::new(i))
}

fn hard(t: u64, voted_for: Option<u64>) -> HardState {
    HardState {
        current_term: term(t),
        voted_for: voted_for.map(id),
    }
}

fn request_vote(t: u64, candidate: u64, last: LogId) -> Message {
    Message::RequestVoteRequest(RequestVoteRequest {
        term: term(t),
        candidate_id: id(candidate),
        last_log_index: last.index,
        last_log_term: last.term,
    })
}

fn vote(t: u64, granted: bool) -> Message {
    Message::RequestVoteResponse(RequestVoteResponse {
        term: term(t),
        vote_granted: granted,
    })
}

fn heartbeat(t: u64, leader: u64, prev: LogId) -> Message {
    Message::AppendEntriesRequest(AppendEntriesRequest {
        term: term(t),
        leader_id: id(leader),
        prev_log_index: prev.index,
        prev_log_term: prev.term,
        entries: Vec::new(),
        leader_commit: LogIndex::ZERO,
    })
}

fn append_response(t: u64, success: bool) -> Message {
    Message::AppendEntriesResponse(AppendEntriesResponse {
        term: term(t),
        success,
    })
}

fn from(n: u64, message: Message) -> Event {
    Event::Message {
        from: id(n),
        message,
    }
}

/// The state an effect asks to persist, if it is a `Persist`.
fn persist(effect: &Effect) -> Option<HardState> {
    match effect {
        Effect::Persist { state, .. } => Some(*state),
        _ => None,
    }
}

/// The state requested by a batch made of a lone `Persist`, if it is one.
fn only_persist(effects: &[Effect]) -> Option<HardState> {
    match effects {
        [effect] => persist(effect),
        _ => None,
    }
}

fn send(to: u64, message: Message) -> Effect {
    Effect::Send {
        to: id(to),
        message,
    }
}

/// SplitMix64: a tiny seeded PRNG, so the tests need no dependencies and
/// every run with the same seed is identical.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `lo..=hi`.
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo + 1)
    }

    /// A value in `0..len`.
    fn index(&mut self, len: usize) -> usize {
        (self.next() % len as u64) as usize
    }
}

/// Host-side timing, in virtual milliseconds. The election timeout is drawn
/// afresh on every arming, as §5.2 recommends; the core never sees it.
const ELECTION_TIMEOUT_MS: (u64, u64) = (150, 300);
const HEARTBEAT_INTERVAL_MS: u64 = 50;
const NETWORK_DELAY_MS: (u64, u64) = (1, 20);

/// Virtual clock for the timed tests.
struct Clock {
    now: u64,
    rng: Rng,
    /// When each node's armed timer goes off, and with which token.
    deadlines: BTreeMap<NodeId, (u64, TimerToken)>,
}

#[derive(Debug, Clone)]
struct Envelope {
    from: NodeId,
    to: NodeId,
    message: Message,
    /// Delivery time; only meaningful with a clock.
    at: u64,
}

struct Sim {
    members: Vec<NodeId>,
    nodes: BTreeMap<NodeId, Node>,
    /// In-memory stand-in for each host's stable storage.
    persisted: BTreeMap<NodeId, HardState>,
    /// Writes requested by a `Persist` and not completed yet.
    in_flight: BTreeMap<NodeId, (PersistToken, HardState)>,
    /// Nodes whose writes wait for the test to complete or fail them.
    manual_persist: BTreeSet<NodeId>,
    /// Token of the timer each host last actually armed.
    timers: BTreeMap<NodeId, TimerToken>,
    last_logs: BTreeMap<NodeId, LogId>,
    queue: VecDeque<Envelope>,
    down: BTreeSet<NodeId>,
    /// Every leader ever seen, by term.
    leaders: BTreeMap<Term, NodeId>,
    /// Every vote ever persisted: (voter, term) -> candidate.
    votes: BTreeMap<(NodeId, Term), NodeId>,
    clock: Option<Clock>,
}

impl Sim {
    /// A cluster of `size` brand new servers, timers fired by hand.
    fn new(size: u64) -> Self {
        Self::build(size, |_| (HardState::default(), LogId::ZERO), None)
    }

    /// A cluster whose servers recover the given state, timers fired by hand.
    fn with_state(size: u64, state: impl Fn(NodeId) -> (HardState, LogId)) -> Self {
        Self::build(size, state, None)
    }

    /// A cluster of brand new servers driven by a seeded virtual clock.
    fn timed(size: u64, seed: u64) -> Self {
        let clock = Clock {
            now: 0,
            rng: Rng(seed),
            deadlines: BTreeMap::new(),
        };
        Self::build(size, |_| (HardState::default(), LogId::ZERO), Some(clock))
    }

    fn build(
        size: u64,
        state: impl Fn(NodeId) -> (HardState, LogId),
        clock: Option<Clock>,
    ) -> Self {
        let members: Vec<NodeId> = (1..=size).map(id).collect();
        let mut sim = Sim {
            members: members.clone(),
            nodes: BTreeMap::new(),
            persisted: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            manual_persist: BTreeSet::new(),
            timers: BTreeMap::new(),
            last_logs: BTreeMap::new(),
            queue: VecDeque::new(),
            down: BTreeSet::new(),
            leaders: BTreeMap::new(),
            votes: BTreeMap::new(),
            clock,
        };
        for &m in &members {
            let (hard_state, last_log) = state(m);
            sim.persisted.insert(m, hard_state);
            sim.last_logs.insert(m, last_log);
            sim.boot(m);
        }
        sim
    }

    /// (Re)creates a node from its persisted state, as a host does at startup.
    fn boot(&mut self, n: NodeId) {
        let config = Config::new(n, self.members.clone()).unwrap();
        let (node, effects) = Node::new(config, self.persisted[&n], self.last_logs[&n]).unwrap();
        self.nodes.insert(n, node);
        self.apply(n, effects);
    }

    fn node(&self, n: u64) -> &Node {
        &self.nodes[&id(n)]
    }

    /// The token of the timer node `n`'s host has armed.
    fn token(&self, n: u64) -> TimerToken {
        self.timers[&id(n)]
    }

    /// Hands one event to node `n` and executes the resulting effects.
    ///
    /// Returns every effect executed, including those released by writes
    /// that completed automatically along the way.
    fn step(&mut self, n: NodeId, event: Event) -> Vec<Effect> {
        assert!(!self.down.contains(&n), "{n} is down");
        let effects = self.nodes.get_mut(&n).unwrap().step(event).unwrap();
        let mut executed = effects.clone();
        executed.extend(self.apply(n, effects));
        executed
    }

    /// Executes one batch; returns the effects released by completing the
    /// write it requested, if that happened automatically.
    fn apply(&mut self, n: NodeId, effects: Vec<Effect>) -> Vec<Effect> {
        let batch_len = effects.len();
        let mut released = Vec::new();
        let mut timer_armed = false;
        for effect in effects {
            assert!(!timer_armed, "{n}: ArmTimer must be the last effect");
            match effect {
                Effect::Persist {
                    token,
                    state: hard_state,
                } => {
                    assert_eq!(batch_len, 1, "{n}: Persist must be alone in its batch");
                    assert_eq!(
                        hard_state,
                        self.nodes[&n].hard_state(),
                        "{n}: Persist must carry the node's state"
                    );
                    let previous = self.in_flight.insert(n, (token, hard_state));
                    assert_eq!(previous, None, "{n}: two writes in flight");
                    if !self.manual_persist.contains(&n) {
                        released = self.complete_persist(n.get());
                    }
                }
                Effect::Send { to, message } => {
                    assert!(
                        !self.in_flight.contains_key(&n),
                        "{n}: sent {message:?} while a write was in flight"
                    );
                    let state = self.nodes[&n].hard_state();
                    assert_eq!(
                        self.persisted[&n], state,
                        "{n}: sent {message:?} before persisting the state it depends on"
                    );
                    if let Message::RequestVoteResponse(r) = &message {
                        if r.vote_granted {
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
                Effect::ArmTimer { kind, token } => {
                    timer_armed = true;
                    assert!(
                        !self.in_flight.contains_key(&n),
                        "{n}: armed a timer while a write was in flight"
                    );
                    assert_eq!(
                        self.persisted[&n],
                        self.nodes[&n].hard_state(),
                        "{n}: armed a timer before persisting the state it depends on"
                    );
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
        self.check_election_safety();
        released
    }

    /// Writes node `n`'s in-flight state to "disk", without telling the node.
    /// Returns the write's token, to acknowledge it with.
    fn land_write(&mut self, n: NodeId) -> PersistToken {
        let (token, hard_state) = self.in_flight.remove(&n).expect("no write in flight");
        if let Some(candidate) = hard_state.voted_for {
            self.record_vote(n, hard_state.current_term, candidate);
        }
        self.persisted.insert(n, hard_state);
        token
    }

    /// Records that `n` voted for `candidate` in `term`, on disk or on the
    /// wire, and checks it never voted for anyone else in that term.
    fn record_vote(&mut self, n: NodeId, term: Term, candidate: NodeId) {
        let first = *self.votes.entry((n, term)).or_insert(candidate);
        assert_eq!(first, candidate, "{n} voted twice in {term}");
    }

    /// Node `n`'s write succeeds; returns the effects this releases.
    fn complete_persist(&mut self, n: u64) -> Vec<Effect> {
        let token = self.land_write(id(n));
        self.step(id(n), Event::Persisted(token))
    }

    /// Node `n`'s write fails: nothing reaches the disk and the node halts.
    /// The node is left in place, so the test can inspect it. Returns the
    /// failed write's token.
    fn fail_persist(&mut self, n: u64) -> PersistToken {
        let (token, _) = self.in_flight.remove(&id(n)).expect("no write in flight");
        let result = self
            .nodes
            .get_mut(&id(n))
            .unwrap()
            .step(Event::PersistFailed(token));
        assert_eq!(result, Err(Error::Halted));
        token
    }

    fn check_election_safety(&mut self) {
        for (&n, node) in &self.nodes {
            if node.role() == Role::Leader {
                let leader = *self.leaders.entry(node.current_term()).or_insert(n);
                assert_eq!(
                    leader,
                    n,
                    "two leaders in {}: {leader} and {n}",
                    node.current_term()
                );
            }
        }
    }

    /// Fires whatever timer node `n` currently has armed.
    fn fire(&mut self, n: u64) -> Vec<Effect> {
        let token = self.token(n);
        self.step(id(n), Event::Timeout(token))
    }

    fn deliver(&mut self, envelope: Envelope) {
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
    fn deliver_all(&mut self) {
        let mut budget = 100_000;
        while let Some(envelope) = self.queue.pop_front() {
            budget -= 1;
            assert!(budget > 0, "messages never stopped flowing");
            self.deliver(envelope);
        }
    }

    /// Delivers the oldest queued message from `from` to `to`.
    fn deliver_one(&mut self, from: u64, to: u64) {
        let pos = self
            .queue
            .iter()
            .position(|e| e.from == id(from) && e.to == id(to))
            .unwrap_or_else(|| panic!("no message queued from n{from} to n{to}"));
        let envelope = self.queue.remove(pos).unwrap();
        self.deliver(envelope);
    }

    /// Stops node `n`. A write still in flight is lost; use `land_write`
    /// first to model one that reached the disk just before the crash.
    fn crash(&mut self, n: u64) {
        self.down.insert(id(n));
        self.in_flight.remove(&id(n));
        self.timers.remove(&id(n));
        if let Some(c) = &mut self.clock {
            c.deadlines.remove(&id(n));
        }
    }

    fn restart(&mut self, n: u64) {
        self.down.remove(&id(n));
        self.boot(id(n));
    }

    /// Nodes that are up and believe they are leader.
    fn leaders_up(&self) -> Vec<NodeId> {
        self.nodes
            .iter()
            .filter(|(n, node)| !self.down.contains(n) && node.role() == Role::Leader)
            .map(|(&n, _)| n)
            .collect()
    }

    /// The leader every up node agrees on, if there is one: it leads the
    /// highest term and every other up node follows it in that term.
    fn agreed_leader(&self) -> Option<NodeId> {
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
    fn run_until(&mut self, end: u64) {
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

    fn now(&self) -> u64 {
        self.clock.as_ref().unwrap().now
    }
}

#[test]
fn three_nodes_elect_exactly_one_leader() {
    let mut sim = Sim::new(3);
    sim.fire(1);
    sim.deliver_all();

    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(sim.node(1).current_term(), term(1));
    for n in [2, 3] {
        let node = sim.node(n);
        assert_eq!(node.role(), Role::Follower);
        assert_eq!(node.current_term(), term(1));
        assert_eq!(node.voted_for(), Some(id(1)));
        assert_eq!(node.leader_id(), Some(id(1)));
    }
    assert_eq!(sim.leaders, BTreeMap::from([(term(1), id(1))]));
}

#[test]
fn candidate_votes_for_itself_and_persists_before_asking() {
    let mut sim = Sim::new(3);
    let effects = sim.fire(1);

    assert_eq!(persist(&effects[0]), Some(hard(1, Some(1))));
    assert_eq!(effects[1], send(2, request_vote(1, 1, LogId::ZERO)));
    assert_eq!(effects[2], send(3, request_vote(1, 1, LogId::ZERO)));
    assert!(matches!(
        effects[3],
        Effect::ArmTimer {
            kind: TimerKind::Election,
            ..
        }
    ));
    assert_eq!(effects.len(), 4);
    assert_eq!(sim.node(1).role(), Role::Candidate);
}

#[test]
fn heartbeats_are_empty_append_entries_and_suppress_elections() {
    let mut sim = Sim::new(3);
    sim.fire(1);
    sim.deliver_all();

    for _ in 0..10 {
        let stale: Vec<(u64, TimerToken)> = [2, 3].map(|n| (n, sim.token(n))).to_vec();

        let effects = sim.fire(1);
        assert_eq!(
            effects[..2],
            [
                send(2, heartbeat(1, 1, LogId::ZERO)),
                send(3, heartbeat(1, 1, LogId::ZERO))
            ]
        );
        assert!(matches!(
            effects[2],
            Effect::ArmTimer {
                kind: TimerKind::Heartbeat,
                ..
            }
        ));
        assert_eq!(effects.len(), 3, "a heartbeat round changes no hard state");
        sim.deliver_all();

        for (n, old) in stale {
            // The heartbeat re-armed the follower's election timer, so the
            // timeout that was pending before it is now ignored.
            assert_ne!(sim.token(n), old);
            assert_eq!(sim.step(id(n), Event::Timeout(old)), Vec::new());
            assert_eq!(sim.node(n).role(), Role::Follower);
        }
    }
    for n in 1..=3 {
        assert_eq!(sim.node(n).current_term(), term(1));
    }
    assert_eq!(sim.node(1).role(), Role::Leader);
}

#[test]
fn majority_elects_a_new_leader_after_the_leader_is_lost() {
    let mut sim = Sim::new(3);
    sim.fire(1);
    sim.deliver_all();

    sim.crash(1);
    sim.fire(2);
    sim.deliver_all();
    assert_eq!(sim.node(2).role(), Role::Leader);
    assert_eq!(sim.node(2).current_term(), term(2));
    assert_eq!(sim.node(3).voted_for(), Some(id(2)));

    // The old leader comes back from its persisted state (term 1, voted for
    // itself) as a follower and learns about term 2 from the next heartbeat.
    sim.restart(1);
    assert_eq!(sim.node(1).role(), Role::Follower);
    assert_eq!(sim.node(1).hard_state(), hard(1, Some(1)));
    sim.fire(2);
    sim.deliver_all();
    assert_eq!(sim.node(1).current_term(), term(2));
    assert_eq!(sim.node(1).voted_for(), None);
    assert_eq!(sim.agreed_leader(), Some(id(2)));
    assert_eq!(
        sim.leaders,
        BTreeMap::from([(term(1), id(1)), (term(2), id(2))])
    );
}

#[test]
fn candidate_needs_a_majority_of_all_members_not_of_reachable_ones() {
    let mut sim = Sim::new(5);
    sim.crash(4);
    sim.crash(5);
    sim.crash(3);

    // Two of five servers up: votes from both are still not a majority, so
    // the candidate keeps retrying in new terms.
    for t in 1..=3 {
        sim.fire(1);
        sim.deliver_all();
        assert_eq!(sim.node(1).role(), Role::Candidate);
        assert_eq!(sim.node(1).current_term(), term(t));
    }
    assert!(sim.leaders.is_empty());

    // A third server makes three of five.
    sim.restart(3);
    sim.fire(1);
    sim.deliver_all();
    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(sim.node(1).current_term(), term(4));
}

#[test]
fn split_vote_is_resolved_in_a_later_term() {
    // Four servers need three votes. n1 and n2 time out together and each
    // wins one other server, so nobody reaches three in term 1.
    let mut sim = Sim::new(4);
    sim.fire(1);
    sim.fire(2);
    sim.deliver_one(1, 3);
    sim.deliver_one(2, 4);
    sim.deliver_all();

    assert_eq!(sim.node(1).role(), Role::Candidate);
    assert_eq!(sim.node(2).role(), Role::Candidate);
    assert_eq!(sim.node(3).voted_for(), Some(id(1)));
    assert_eq!(sim.node(4).voted_for(), Some(id(2)));
    for n in 1..=4 {
        assert_eq!(sim.node(n).current_term(), term(1));
    }
    assert!(sim.leaders.is_empty());

    // n2's election timer goes off first: a new term, which everyone joins.
    sim.fire(2);
    sim.deliver_all();
    assert_eq!(sim.node(2).role(), Role::Leader);
    assert_eq!(sim.node(2).current_term(), term(2));
    assert_eq!(sim.node(1).role(), Role::Follower);
    assert_eq!(sim.node(1).voted_for(), Some(id(2)));
    assert_eq!(sim.agreed_leader(), Some(id(2)));
}

#[test]
fn simultaneous_candidates_resolve_to_one_leader() {
    let mut sim = Sim::new(3);
    sim.fire(1);
    sim.fire(2);
    sim.deliver_all();

    // n3 heard n1 first; n2 had voted for itself, then gave up as candidate
    // when n1's first heartbeat of term 1 arrived.
    assert_eq!(sim.node(1).role(), Role::Leader);
    let n2 = sim.node(2);
    assert_eq!(n2.role(), Role::Follower);
    assert_eq!(n2.current_term(), term(1));
    assert_eq!(n2.voted_for(), Some(id(2)));
    assert_eq!(n2.leader_id(), Some(id(1)));
    assert_eq!(sim.leaders, BTreeMap::from([(term(1), id(1))]));
}

#[test]
fn stale_term_messages_are_rejected_or_ignored() {
    let mut sim = Sim::with_state(3, |_| (hard(3, None), LogId::ZERO));

    // Old candidate: denied, told the current term, nothing persisted.
    let effects = sim.step(id(2), from(1, request_vote(2, 1, LogId::ZERO)));
    assert_eq!(effects, vec![send(1, vote(3, false))]);

    // Old leader: rejected, and it is not contact from a current leader, so
    // the election timer is not reset.
    let token = sim.token(2);
    let effects = sim.step(id(2), from(1, heartbeat(2, 1, LogId::ZERO)));
    assert_eq!(effects, vec![send(1, append_response(3, false))]);
    assert_eq!(sim.token(2), token);
    assert_eq!(sim.node(2).leader_id(), None);

    // A candidate ignores grants from an earlier election.
    sim.fire(3);
    assert_eq!(sim.node(3).current_term(), term(4));
    assert_eq!(sim.step(id(3), from(1, vote(3, true))), Vec::new());
    assert_eq!(sim.step(id(3), from(2, vote(3, true))), Vec::new());
    assert_eq!(sim.node(3).role(), Role::Candidate);
    sim.step(id(3), from(1, vote(4, true)));
    assert_eq!(sim.node(3).role(), Role::Leader);
}

#[test]
fn duplicate_self_and_foreign_votes_are_not_counted() {
    let mut sim = Sim::new(5);
    sim.fire(1);

    // Quorum is 3: our own vote plus two distinct peers.
    for _ in 0..3 {
        assert_eq!(sim.step(id(1), from(2, vote(1, true))), Vec::new());
    }
    assert_eq!(sim.step(id(1), from(1, vote(1, true))), Vec::new());
    assert_eq!(sim.step(id(1), from(9, vote(1, true))), Vec::new());
    assert_eq!(sim.step(id(1), from(4, vote(1, false))), Vec::new());
    assert_eq!(sim.node(1).role(), Role::Candidate);

    let effects = sim.step(id(1), from(3, vote(1, true)));
    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(persist(&effects[0]), None);
    assert_eq!(
        effects[..4],
        [2, 3, 4, 5].map(|n| send(n, heartbeat(1, 1, LogId::ZERO)))
    );
}

#[test]
fn one_vote_per_term_survives_a_restart() {
    let mut sim = Sim::new(3);

    let effects = sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    assert_eq!(persist(&effects[0]), Some(hard(1, Some(1))));
    assert_eq!(effects[1], send(1, vote(1, true)));
    assert!(matches!(
        effects[2],
        Effect::ArmTimer {
            kind: TimerKind::Election,
            ..
        }
    ));

    // A retransmitted request from the same candidate gets the same answer.
    let effects = sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    assert_eq!(effects[0], send(1, vote(1, true)));

    // Another candidate in the same term is denied, and denying a vote does
    // not reset the election timer.
    let token = sim.token(3);
    let effects = sim.step(id(3), from(2, request_vote(1, 2, LogId::ZERO)));
    assert_eq!(effects, vec![send(2, vote(1, false))]);
    assert_eq!(sim.token(3), token);

    // Rebuilt from what it persisted, n3 still remembers its vote.
    sim.crash(3);
    sim.restart(3);
    let effects = sim.step(id(3), from(2, request_vote(1, 2, LogId::ZERO)));
    assert_eq!(effects, vec![send(2, vote(1, false))]);

    // A new term frees the vote.
    let effects = sim.step(id(3), from(2, request_vote(2, 2, LogId::ZERO)));
    assert_eq!(persist(&effects[0]), Some(hard(2, Some(2))));
    assert_eq!(effects[1], send(2, vote(2, true)));
}

#[test]
fn votes_go_only_to_candidates_with_an_up_to_date_log() {
    // The voter's last entry is index 5 from term 2 (§5.4.1).
    let cases = [
        (log(1, 10), false, "older last term, even if longer"),
        (log(2, 4), false, "same last term, shorter"),
        (log(2, 5), true, "identical"),
        (log(2, 6), true, "same last term, longer"),
        (log(3, 1), true, "newer last term, even if shorter"),
    ];
    for (candidate_log, granted, why) in cases {
        let mut sim = Sim::with_state(3, |n| {
            let last = if n == id(1) { candidate_log } else { log(2, 5) };
            (hard(3, None), last)
        });
        let effects = sim.step(id(2), from(1, request_vote(4, 1, candidate_log)));

        // The higher term is adopted either way; the vote only if granted.
        let expected = hard(4, granted.then_some(1));
        assert_eq!(persist(&effects[0]), Some(expected), "{why}");
        assert_eq!(effects[1], send(1, vote(4, granted)), "{why}");
    }
}

#[test]
fn candidate_with_a_stale_log_cannot_win() {
    let mut sim = Sim::with_state(3, |n| {
        let last = if n == id(1) { log(1, 1) } else { log(2, 2) };
        (hard(2, None), last)
    });

    sim.fire(1);
    sim.deliver_all();
    assert_eq!(sim.node(1).role(), Role::Candidate);
    assert_eq!(sim.node(1).current_term(), term(3));
    assert!(sim.leaders.is_empty());

    sim.fire(2);
    sim.deliver_all();
    assert_eq!(sim.node(2).role(), Role::Leader);
    assert_eq!(sim.node(2).current_term(), term(4));
    assert_eq!(sim.node(1).voted_for(), Some(id(2)));
    assert_eq!(sim.agreed_leader(), Some(id(2)));
}

#[test]
fn leader_steps_down_on_seeing_a_higher_term() {
    let mut sim = Sim::new(3);
    sim.fire(1);
    sim.deliver_all();

    let effects = sim.step(id(1), from(2, append_response(5, false)));
    assert_eq!(persist(&effects[0]), Some(hard(5, None)));
    assert!(matches!(
        effects[1],
        Effect::ArmTimer {
            kind: TimerKind::Election,
            ..
        }
    ));
    assert_eq!(effects.len(), 2);
    assert_eq!(sim.node(1).role(), Role::Follower);
    assert_eq!(sim.node(1).leader_id(), None);
    assert_eq!(sim.node(1).armed_timer().0, TimerKind::Election);
}

#[test]
fn single_node_cluster_elects_itself() {
    let mut sim = Sim::new(1);
    let effects = sim.fire(1);

    assert_eq!(persist(&effects[0]), Some(hard(1, Some(1))));
    assert!(matches!(
        effects[1],
        Effect::ArmTimer {
            kind: TimerKind::Heartbeat,
            ..
        }
    ));
    assert_eq!(effects.len(), 2, "no peers to send anything to");
    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(sim.node(1).leader_id(), Some(id(1)));

    // Heartbeat rounds just re-arm the timer.
    let effects = sim.fire(1);
    assert_eq!(effects.len(), 1);
    assert_eq!(sim.node(1).current_term(), term(1));
}

/// Random interleavings of timeouts, delivery, reordering, loss, duplication,
/// crash/restart and, for odd seeds, slow and failing writes. Safety is
/// checked after every step by the simulator; once the faults stop, the
/// cluster must settle on one leader.
#[test]
fn random_faults_never_break_election_safety() {
    for size in [3, 5] {
        for seed in 0..200 {
            let mut rng = Rng(seed);
            let mut sim = Sim::new(size);
            if seed % 2 == 1 {
                sim.manual_persist = sim.members.iter().copied().collect();
            }

            for _ in 0..300 {
                match rng.next() % 12 {
                    10 | 11 if !sim.in_flight.is_empty() => {
                        let writing: Vec<NodeId> = sim.in_flight.keys().copied().collect();
                        let n = writing[rng.index(writing.len())];
                        match rng.next() % 8 {
                            // The write fails: the host discards the node.
                            0 => {
                                sim.fail_persist(n.get());
                                sim.crash(n.get());
                            }
                            // It reaches the disk, then the process dies.
                            1 => {
                                sim.land_write(n);
                                sim.crash(n.get());
                            }
                            _ => {
                                sim.complete_persist(n.get());
                            }
                        }
                    }
                    0..=2 => {
                        let n = rng.range(1, size);
                        if !sim.down.contains(&id(n)) {
                            sim.fire(n);
                        }
                    }
                    3..=6 if !sim.queue.is_empty() => {
                        let i = rng.index(sim.queue.len());
                        let envelope = sim.queue.remove(i).unwrap();
                        sim.deliver(envelope);
                    }
                    7 if !sim.queue.is_empty() => {
                        let i = rng.index(sim.queue.len());
                        sim.queue.remove(i);
                    }
                    8 if !sim.queue.is_empty() => {
                        let i = rng.index(sim.queue.len());
                        let copy = sim.queue[i].clone();
                        sim.queue.push_back(copy);
                    }
                    9 => {
                        let n = rng.range(1, size);
                        if sim.down.contains(&id(n)) {
                            sim.restart(n);
                        } else {
                            sim.crash(n);
                        }
                    }
                    _ => {}
                }
            }

            for n in sim.down.clone() {
                sim.restart(n.get());
            }
            sim.manual_persist.clear();
            for n in sim.in_flight.keys().copied().collect::<Vec<_>>() {
                sim.complete_persist(n.get());
            }
            sim.deliver_all();
            for _ in 0..10 {
                if sim.agreed_leader().is_some() {
                    break;
                }
                // A current leader just sends heartbeats; anyone else starts
                // an election. Either way all messages arrive.
                let n = sim.leaders_up().first().map_or(1, |l| l.get());
                sim.fire(n);
                sim.deliver_all();
            }
            assert!(
                sim.agreed_leader().is_some(),
                "size {size}, seed {seed}: no leader after faults stopped"
            );
        }
    }
}

/// Elections driven by a virtual clock with randomized election timeouts
/// drawn by the host, as §5.2 prescribes.
#[test]
fn randomized_timeouts_elect_a_stable_leader_and_recover_from_its_loss() {
    for size in [3, 5] {
        for seed in 0..100 {
            let ctx = format!("size {size}, seed {seed}");
            let mut sim = Sim::timed(size, seed);

            sim.run_until(3_000);
            let leader = sim
                .agreed_leader()
                .unwrap_or_else(|| panic!("{ctx}: no leader by t=3000"));
            let leader_term = sim.nodes[&leader].current_term();

            // No failures: heartbeats keep every follower from timing out.
            sim.run_until(10_000);
            assert_eq!(sim.agreed_leader(), Some(leader), "{ctx}");
            assert_eq!(sim.nodes[&leader].current_term(), leader_term, "{ctx}");

            // Losing the leader: the remaining majority elects a new one.
            sim.crash(leader.get());
            let crashed_at = sim.now();
            sim.run_until(crashed_at + 3_000);
            let successor = sim
                .agreed_leader()
                .unwrap_or_else(|| panic!("{ctx}: no new leader after crash"));
            assert_ne!(successor, leader, "{ctx}");
            let successor_term = sim.nodes[&successor].current_term();
            assert!(successor_term > leader_term, "{ctx}");

            // The old leader rejoins as a follower of the new term.
            sim.restart(leader.get());
            let restarted_at = sim.now();
            sim.run_until(restarted_at + 1_000);
            assert_eq!(sim.agreed_leader(), Some(successor), "{ctx}");
            assert_eq!(
                sim.nodes[&successor].current_term(),
                successor_term,
                "{ctx}"
            );
        }
    }
}

fn election_timer(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::ArmTimer {
            kind: TimerKind::Election,
            ..
        }
    )
}

#[test]
fn delayed_write_holds_every_effect_until_acknowledged() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));

    // The vote is decided in memory, but only the write goes out.
    let effects = sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    assert_eq!(only_persist(&effects), Some(hard(1, Some(1))));

    // A retransmission while the write is in flight must not repeat a vote
    // that is not durable; a competing candidate's denial is held as well,
    // and the timer the host armed before the vote is now stale.
    assert_eq!(
        sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO))),
        Vec::new()
    );
    assert_eq!(
        sim.step(id(3), from(2, request_vote(1, 2, LogId::ZERO))),
        Vec::new()
    );
    assert_eq!(sim.fire(3), Vec::new());
    assert!(sim.queue.is_empty());
    assert_eq!(sim.node(3).durable_hard_state(), hard(0, None));

    // Once durable, every held effect is released in order, consistently.
    let effects = sim.complete_persist(3);
    assert_eq!(
        effects[..3],
        [
            send(1, vote(1, true)),
            send(1, vote(1, true)),
            send(2, vote(1, false)),
        ]
    );
    assert!(election_timer(&effects[3]));
    assert_eq!(effects.len(), 4);
    assert_eq!(sim.node(3).durable_hard_state(), hard(1, Some(1)));
    assert_eq!(sim.queue.len(), 3);
}

#[test]
fn state_that_moves_on_during_a_write_is_written_next() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));

    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    // A higher term arrives before the first write completes: the new state
    // is only requested once the first one is acknowledged.
    assert_eq!(
        sim.step(id(3), from(2, request_vote(2, 2, LogId::ZERO))),
        Vec::new()
    );
    assert_eq!(
        only_persist(&sim.complete_persist(3)),
        Some(hard(2, Some(2)))
    );
    assert!(sim.queue.is_empty());

    let effects = sim.complete_persist(3);
    assert_eq!(
        effects[..2],
        [send(1, vote(1, true)), send(2, vote(2, true))]
    );
    assert!(election_timer(&effects[2]));
    assert_eq!(effects.len(), 3);
}

#[test]
fn failed_write_halts_the_node_without_sending_anything() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));

    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    let failed = sim.fail_persist(3);

    let node = sim.nodes.get_mut(&id(3)).unwrap();
    assert!(node.is_halted());
    let token = node.armed_timer().1;
    for event in [
        from(1, request_vote(1, 1, LogId::ZERO)),
        from(2, heartbeat(1, 2, LogId::ZERO)),
        Event::Timeout(token),
        Event::Persisted(failed),
        Event::PersistFailed(failed),
    ] {
        assert_eq!(node.step(event), Err(Error::Halted));
    }
    assert!(sim.queue.is_empty(), "nothing may leave a failed node");
    assert_eq!(sim.persisted[&id(3)], hard(0, None));

    // The host rebuilds the node from what is on disk. n1 never heard of the
    // lost vote, so voting for n2 in term 1 is still safe.
    sim.crash(3);
    sim.restart(3);
    sim.manual_persist.clear();
    assert_eq!(sim.node(3).hard_state(), hard(0, None));
    let effects = sim.step(id(3), from(2, request_vote(1, 2, LogId::ZERO)));
    assert_eq!(persist(&effects[0]), Some(hard(1, Some(2))));
    assert_eq!(effects[1], send(2, vote(1, true)));
    assert_eq!(sim.queue.len(), 1);
}

#[test]
fn acknowledged_writes_release_elections_and_step_downs_normally() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(1));
    sim.manual_persist.insert(id(2));

    // A candidate's self-vote is durable before it asks for votes.
    assert_eq!(only_persist(&sim.fire(1)), Some(hard(1, Some(1))));
    assert!(sim.queue.is_empty());
    let effects = sim.complete_persist(1);
    assert_eq!(
        effects[..2],
        [
            send(2, request_vote(1, 1, LogId::ZERO)),
            send(3, request_vote(1, 1, LogId::ZERO))
        ]
    );
    assert!(election_timer(&effects[2]));
    sim.manual_persist.remove(&id(1));
    sim.deliver_one(1, 3);
    sim.deliver_one(3, 1);
    assert_eq!(sim.node(1).role(), Role::Leader);

    // A higher term seen in a heartbeat is durable before it is answered.
    let effects = sim.step(id(2), from(1, heartbeat(1, 1, LogId::ZERO)));
    assert_eq!(only_persist(&effects), Some(hard(1, None)));
    let effects = sim.complete_persist(2);
    assert_eq!(effects[0], send(1, append_response(1, true)));
    assert!(election_timer(&effects[1]));
    assert_eq!(sim.node(2).leader_id(), Some(id(1)));
    sim.deliver_all();
    assert_eq!(sim.agreed_leader(), Some(id(1)));
}

#[test]
fn crash_during_a_write_never_leads_to_a_double_vote() {
    // The write is lost: the vote was never revealed, so after the restart
    // the node is free to vote for someone else in that term.
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));
    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    sim.crash(3);
    sim.restart(3);
    sim.manual_persist.clear();
    assert_eq!(sim.node(3).hard_state(), hard(0, None));
    let effects = sim.step(id(3), from(2, request_vote(1, 2, LogId::ZERO)));
    assert_eq!(effects[1], send(2, vote(1, true)));
    assert!(sim.queue.iter().all(|e| e.to == id(2)));

    // The write lands just before the crash: the restarted node keeps the
    // vote it has not announced yet and refuses everyone else.
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));
    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    sim.land_write(id(3));
    sim.crash(3);
    sim.restart(3);
    sim.manual_persist.clear();
    assert_eq!(sim.node(3).hard_state(), hard(1, Some(1)));
    let effects = sim.step(id(3), from(2, request_vote(1, 2, LogId::ZERO)));
    assert_eq!(effects, vec![send(2, vote(1, false))]);
    let effects = sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    assert_eq!(effects[0], send(1, vote(1, true)));
}

#[test]
fn election_at_the_last_term_is_a_no_op() {
    let mut sim = Sim::with_state(3, |_| (hard(u64::MAX, None), LogId::ZERO));

    let effects = sim.fire(1);
    assert_eq!(effects.len(), 1);
    assert!(election_timer(&effects[0]));
    let node = sim.node(1);
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.hard_state(), hard(u64::MAX, None));
    assert!(sim.queue.is_empty());

    // The node still takes part in the last term.
    let effects = sim.step(id(2), from(1, request_vote(u64::MAX, 1, LogId::ZERO)));
    assert_eq!(persist(&effects[0]), Some(hard(u64::MAX, Some(1))));
    assert_eq!(effects[1], send(1, vote(u64::MAX, true)));
}

#[test]
fn candidate_timing_out_at_the_last_term_keeps_its_candidacy() {
    let max = u64::MAX;
    let mut sim = Sim::with_state(3, |_| (hard(max - 1, None), LogId::ZERO));

    // From the second-to-last term an election is still possible.
    let effects = sim.fire(1);
    assert_eq!(persist(&effects[0]), Some(hard(max, Some(1))));
    assert_eq!(
        effects[1..3],
        [
            send(2, request_vote(max, 1, LogId::ZERO)),
            send(3, request_vote(max, 1, LogId::ZERO))
        ]
    );
    assert!(election_timer(&effects[3]));
    assert_eq!(effects.len(), 4);
    assert_eq!(sim.node(1).role(), Role::Candidate);

    // It times out again before any vote arrives: there is no next term, so
    // it only re-arms its election timer and stays a candidate of the last
    // term, without writing or sending anything.
    let effects = sim.fire(1);
    assert_eq!(effects.len(), 1);
    assert!(election_timer(&effects[0]));
    let node = sim.node(1);
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.hard_state(), hard(max, Some(1)));
    assert_eq!(sim.queue.len(), 2);

    // The requests it already sent can still win the last term.
    sim.deliver_all();
    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(sim.node(1).current_term(), term(max));
    assert_eq!(sim.agreed_leader(), Some(id(1)));
}

#[test]
fn stale_persist_outcomes_are_rejected_without_losing_effects() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));

    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    let first = sim.in_flight[&id(3)].0;
    sim.step(id(3), from(2, request_vote(2, 2, LogId::ZERO)));
    assert_eq!(
        only_persist(&sim.complete_persist(3)),
        Some(hard(2, Some(2)))
    );
    let second = sim.in_flight[&id(3)].0;
    assert_ne!(first, second);

    // Late and duplicated outcomes of the first write arrive while the second
    // is in flight. None of them is about the write in flight, so each is
    // rejected and the node neither halts nor loses what it holds.
    let node = sim.nodes.get_mut(&id(3)).unwrap();
    for event in [
        Event::PersistFailed(first),
        Event::Persisted(first),
        Event::PersistFailed(first),
    ] {
        assert_eq!(node.step(event), Err(Error::UnexpectedPersistResult));
    }
    assert!(!node.is_halted());
    assert_eq!(node.durable_hard_state(), hard(1, Some(1)));
    assert_eq!(node.hard_state(), hard(2, Some(2)));
    assert!(sim.queue.is_empty());

    // The real outcome of the second write still releases everything.
    let effects = sim.complete_persist(3);
    assert_eq!(
        effects[..2],
        [send(1, vote(1, true)), send(2, vote(2, true))]
    );
    assert!(election_timer(&effects[2]));
    assert_eq!(effects.len(), 3);

    // With nothing in flight, any outcome is unexpected.
    let node = sim.nodes.get_mut(&id(3)).unwrap();
    for event in [Event::Persisted(second), Event::PersistFailed(second)] {
        assert_eq!(node.step(event), Err(Error::UnexpectedPersistResult));
    }
    assert!(!node.is_halted());
}

#[test]
fn failure_of_the_write_in_flight_still_halts_after_a_stale_failure() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));

    sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    let first = sim.in_flight[&id(3)].0;
    sim.step(id(3), from(2, request_vote(2, 2, LogId::ZERO)));
    sim.complete_persist(3);

    let node = sim.nodes.get_mut(&id(3)).unwrap();
    assert_eq!(
        node.step(Event::PersistFailed(first)),
        Err(Error::UnexpectedPersistResult)
    );
    assert!(!node.is_halted());

    // The current write fails: the node halts as designed and drops what it
    // held, including the durable term-1 vote it never announced.
    let failed = sim.fail_persist(3);
    assert_ne!(failed, first);
    assert!(sim.node(3).is_halted());
    assert!(sim.queue.is_empty());
    assert_eq!(sim.persisted[&id(3)], hard(1, Some(1)));

    sim.crash(3);
    sim.restart(3);
    assert_eq!(sim.node(3).hard_state(), hard(1, Some(1)));
}

#[test]
fn skipped_intermediate_term_is_never_revealed_before_a_later_term_is_durable() {
    let mut sim = Sim::new(3);
    sim.manual_persist.insert(id(3));
    let host_timer = sim.token(3);

    // Term 1: a vote for n1, whose write is held by the host.
    let effects = sim.step(id(3), from(1, request_vote(1, 1, LogId::ZERO)));
    assert_eq!(only_persist(&effects), Some(hard(1, Some(1))));
    // Term 2: a vote for n2, decided in memory only.
    assert_eq!(
        sim.step(id(3), from(2, request_vote(2, 2, LogId::ZERO))),
        Vec::new()
    );
    // Term 3: a vote for n1 again.
    assert_eq!(
        sim.step(id(3), from(1, request_vote(3, 1, LogId::ZERO))),
        Vec::new()
    );
    let (kind, newest) = sim.node(3).armed_timer();
    assert_eq!(kind, TimerKind::Election);
    assert_ne!(newest, host_timer);

    // Acknowledging term 1 asks for term 3 straight away; term 2 is never
    // written, and nothing is sent and no timer armed.
    let effects = sim.complete_persist(3);
    assert_eq!(only_persist(&effects), Some(hard(3, Some(1))));
    assert!(sim.queue.is_empty());
    assert_eq!(sim.token(3), host_timer);
    assert_eq!(sim.persisted[&id(3)], hard(1, Some(1)));
    assert_eq!(sim.step(id(3), Event::Timeout(host_timer)), Vec::new());

    // Once term 3 is durable everything held comes out, with a single timer:
    // the newest of the three coalesced armings.
    let effects = sim.complete_persist(3);
    assert_eq!(
        effects,
        vec![
            send(1, vote(1, true)),
            send(2, vote(2, true)),
            send(1, vote(3, true)),
            Effect::ArmTimer {
                kind: TimerKind::Election,
                token: newest,
            },
        ]
    );
    assert_eq!(sim.token(3), newest);
    assert_eq!(sim.persisted[&id(3)], hard(3, Some(1)));

    // Restarted from disk, the node is in term 3 and turns down a competing
    // candidate of term 2.
    sim.crash(3);
    sim.restart(3);
    assert_eq!(sim.node(3).hard_state(), hard(3, Some(1)));
    let effects = sim.step(id(3), from(1, request_vote(2, 1, LogId::ZERO)));
    assert_eq!(effects, vec![send(1, vote(3, false))]);
}
