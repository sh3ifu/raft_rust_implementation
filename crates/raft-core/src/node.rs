//! A single Raft server: leader election (§5.1–5.2, Figure 2).
//!
//! # Driving a node
//!
//! A [`Node`] is a plain state machine. The host (a simulator, or a real
//! runtime) feeds it [`Event`]s through [`Node::step`] and carries out the
//! [`Effect`]s it returns. The node never reads a clock, draws a random
//! number or touches the disk or network itself.
//!
//! # Durability: persist, then acknowledge
//!
//! Figure 2 requires `currentTerm` and `votedFor` to be "updated on stable
//! storage before responding to RPCs". The node enforces this itself instead
//! of trusting the host to order a batch correctly: **no effect is released
//! while the in-memory hard state is ahead of the last state the host has
//! acknowledged as durable.**
//!
//! Every call to [`Node::step`] returns one of three kinds of batch:
//!
//! * `[Persist { token, state }]` alone. The hard state changed and must be
//!   written (e.g. write and `fsync`). Everything the call produced (vote responses,
//!   `RequestVote`s, heartbeats, `AppendEntries` responses, timer arming) is
//!   held inside the node.
//! * Nothing. A write is still in flight, so whatever this call produced is
//!   held too, including the answer to a retransmitted `RequestVote` that
//!   would repeat a vote that is not durable yet.
//! * Zero or more [`Effect::Send`]s followed by at most one
//!   [`Effect::ArmTimer`]. The hard state is durable; these are the held
//!   effects (oldest first) plus this call's, and may be executed right away.
//!
//! At most one write is in flight at a time. Each write carries a fresh
//! [`PersistToken`], and when it completes the host reports the outcome as an
//! event carrying that same token:
//!
//! * [`Event::Persisted`]. If the node's state moved on in the meantime, the
//!   result is the next `[Persist { token, state }]`;
//!   otherwise it is every held effect. Only the latest state is written, so
//!   a state the node passed through during the write may never reach the
//!   disk. Releasing effects produced in such an older state is still safe
//!   because the hard state only moves forward: once a later term (or the
//!   same term with the same vote) is durable, a restarted node rejects every
//!   request of the earlier term and so can never contradict what was said
//!   in it.
//! * [`Event::PersistFailed`] for the write in flight. The node drops every
//!   held effect, halts and
//!   answers every later call with [`Error::Halted`]: its in-memory state is
//!   ahead of the disk, and continuing on it could make it vote twice in one
//!   term after a restart. The host must discard the node (and its timers)
//!   and rebuild it with [`Node::new`] from what is actually on stable
//!   storage. Nothing depending on the failed state was ever released, so
//!   the rebuilt node is free to act on the older state.
//!
//! An outcome whose token is not the one in flight (a late or duplicated
//! report of an earlier write, or one sent while nothing is in flight) is
//! rejected with [`Error::UnexpectedPersistResult`] and changes nothing: the
//! node keeps its held effects and keeps waiting for the current write. In
//! particular a stale failure never halts the node.
//!
//! Persist tokens, like timer tokens, are only unique within one `Node`
//! value. When the host replaces a node (after a failure or a restart) it must
//! fence everything the old one started: outstanding writes must have
//! completed or been abandoned before the replacement reads stable storage,
//! and their outcomes, like the old node's timers, must never be delivered to
//! the replacement.
//!
//! On restart, the host passes the last durable [`HardState`] to
//! [`Node::new`]. If the process crashed with a write in flight, either the
//! write landed (and the node resumes from it) or it did not (and nothing that
//! depended on it was ever sent); both are safe, provided the write itself is
//! atomic.
//!
//! Since timers are armed only when effects are released, a node with a write
//! in flight has no newly armed timer; a host whose write never completes
//! leaves the node stuck, but never unsafe.
//!
//! # Timers
//!
//! A node has exactly one timer armed at any time: an election timer while it
//! is a follower or candidate, a heartbeat timer while it is leader. Each
//! [`Effect::ArmTimer`] *replaces* the previous timer. The host chooses when it
//! fires: for [`TimerKind::Election`], a fresh random delay from a range such
//! as 150–300 ms on every arming (§5.2); for [`TimerKind::Heartbeat`], a fixed
//! interval well below the smallest election timeout. When it fires, the host
//! delivers [`Event::Timeout`] with the token it was armed with. Armings made
//! while a write is in flight are coalesced: only the newest one is released.
//!
//! The host should cancel the replaced timer, but does not have to: a timeout
//! whose token is not the current one is ignored, so late deliveries of
//! superseded timers (and duplicate deliveries) are harmless. Tokens are only
//! unique within one `Node` value; timers armed by a discarded node must not
//! be delivered to its replacement.
//!
//! # Scope and known limits
//!
//! This version implements leader election only. The node knows nothing about
//! its log except the id of its last entry ([`LogId`]), which it uses to judge
//! candidates (§5.4.1 election restriction) and as the `prev_log_*` of its own
//! heartbeats. In particular:
//!
//! * Entries are never stored, replicated or committed; there is no commit
//!   index. Heartbeats carry `leader_commit = 0`.
//! * A follower answers `success = true` only when it can prove the
//!   consistency check holds: `prev_log_*` is [`LogId::ZERO`] or exactly its
//!   last entry. If `prev_log_index` points before its last entry it cannot
//!   check the term there and conservatively answers `false`. Any request
//!   that carries entries is answered `false`, because the entries are not
//!   stored. A `false` answer still counts as contact from a legitimate
//!   leader: it resets the election timer and records the leader.
//! * The leader ignores the `success` flag of responses; it keeps no
//!   `nextIndex` / `matchIndex` and never retries with an earlier index.
//! * Terms are `u64`. A node whose term is already `u64::MAX` cannot start an
//!   election: its election timeout re-arms the election timer and does
//!   nothing else (no new term, no vote, no messages); a candidate of term
//!   `u64::MAX` stays a candidate and can still collect its votes. It can still vote for,
//!   and follow, a leader of term `u64::MAX`.

use std::collections::BTreeSet;

use crate::config::Config;
use crate::entry::LogId;
use crate::error::Error;
use crate::message::{
    AppendEntriesRequest, AppendEntriesResponse, Message, RequestVoteRequest, RequestVoteResponse,
};
use crate::types::{LogIndex, NodeId, Term};

/// The state every server must keep on stable storage (Figure 2).
///
/// The log is persistent too, but is out of scope for leader election.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct HardState {
    /// Latest term the server has seen.
    pub current_term: Term,
    /// Candidate that received this server's vote in `current_term`, if any.
    pub voted_for: Option<NodeId>,
}

/// What a server currently is (§5.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// Passive: answers requests from leaders and candidates.
    Follower,
    /// Trying to become leader of the current term.
    Candidate,
    /// Leader of the current term.
    Leader,
}

/// Which timer a node asked the host to arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimerKind {
    /// Fires after a randomized election timeout chosen by the host.
    Election,
    /// Fires after the fixed heartbeat interval chosen by the host.
    Heartbeat,
}

/// Identifies one arming of a timer, so that late deliveries of a timer that
/// has since been replaced can be recognised and ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerToken(u64);

/// Identifies one write requested by [`Effect::Persist`], so that its outcome
/// can be matched to it and late or duplicated outcomes can be rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PersistToken(u64);

/// An input to a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// The timer armed with this token went off.
    Timeout(TimerToken),
    /// A message arrived from another server.
    Message {
        /// Who sent it, as established by the transport.
        from: NodeId,
        /// The message itself.
        message: Message,
    },
    /// The write requested by the [`Effect::Persist`] with this token is now
    /// on stable storage.
    Persisted(PersistToken),
    /// The write requested by the [`Effect::Persist`] with this token failed.
    /// If it is the write in flight the node halts; see the
    /// [module documentation](self).
    PersistFailed(PersistToken),
}

/// An action the host must carry out on behalf of a node.
///
/// See the [module documentation](self) for how batches are formed and what
/// to do when persisting fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Durably store this state, then report the outcome with
    /// [`Event::Persisted`] or [`Event::PersistFailed`] carrying `token`.
    /// Always the only effect of its batch.
    Persist {
        /// Identifies this write; hand it back with the outcome.
        token: PersistToken,
        /// The state to store.
        state: HardState,
    },
    /// Send a message to another server. Delivery may fail; Raft copes.
    Send {
        /// Destination.
        to: NodeId,
        /// The message to send.
        message: Message,
    },
    /// Replace the currently armed timer with a new one.
    ArmTimer {
        /// Election or heartbeat timer.
        kind: TimerKind,
        /// Token to hand back in [`Event::Timeout`] when it fires.
        token: TimerToken,
    },
}

/// One Raft server.
#[derive(Debug, Clone)]
pub struct Node {
    config: Config,
    current_term: Term,
    voted_for: Option<NodeId>,
    last_log: LogId,
    role: Role,
    leader_id: Option<NodeId>,
    /// Votes received in the current term; only used while candidate.
    votes: BTreeSet<NodeId>,
    timer_kind: TimerKind,
    timer_token: TimerToken,
    /// Last hard state the host acknowledged as written.
    durable: HardState,
    /// Token and state of the `Persist` the host is currently writing.
    persisting: Option<(PersistToken, HardState)>,
    /// Token of the most recently requested write.
    persist_token: PersistToken,
    /// Effects held back until the current hard state is durable.
    outbox: Outbox,
    /// Set once a write failed; the node then refuses every event.
    halted: bool,
}

/// Effects collected while handling one event, before ordering.
#[derive(Default)]
struct Pending {
    sends: Vec<Effect>,
    timer: Option<TimerKind>,
}

/// Effects waiting for the hard state they depend on to become durable.
#[derive(Debug, Clone, Default)]
struct Outbox {
    sends: Vec<Effect>,
    /// Only the latest arming matters: each one replaces the previous.
    timer: Option<(TimerKind, TimerToken)>,
}

impl Pending {
    fn send(&mut self, to: NodeId, message: Message) {
        self.sends.push(Effect::Send { to, message });
    }
}

impl Node {
    /// Starts a node as a follower from the state recovered from stable
    /// storage (use [`HardState::default()`] and [`LogId::ZERO`] for a brand
    /// new server).
    ///
    /// Also returns the initial effects, which arm the first election timer;
    /// the host must execute them like any others.
    pub fn new(
        config: Config,
        hard_state: HardState,
        last_log: LogId,
    ) -> Result<(Self, Vec<Effect>), Error> {
        if let Some(voted_for) = hard_state.voted_for {
            if !config.is_member(voted_for) {
                return Err(Error::VotedForNonMember(voted_for));
            }
        }
        if (last_log.index == LogIndex::ZERO) != (last_log.term == Term::ZERO) {
            return Err(Error::MalformedLastLog(last_log));
        }
        if last_log.term > hard_state.current_term {
            return Err(Error::LastLogTermAhead {
                last_log_term: last_log.term,
                current_term: hard_state.current_term,
            });
        }

        let mut node = Self {
            config,
            current_term: hard_state.current_term,
            voted_for: hard_state.voted_for,
            last_log,
            role: Role::Follower,
            leader_id: None,
            votes: BTreeSet::new(),
            timer_kind: TimerKind::Election,
            timer_token: TimerToken(0),
            durable: hard_state,
            persisting: None,
            persist_token: PersistToken(0),
            outbox: Outbox::default(),
            halted: false,
        };
        let token = node.arm(TimerKind::Election);
        let effects = vec![Effect::ArmTimer {
            kind: TimerKind::Election,
            token,
        }];
        Ok((node, effects))
    }

    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.config.id()
    }

    /// The cluster configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Current role.
    pub fn role(&self) -> Role {
        self.role
    }

    /// Latest term this node has seen.
    pub fn current_term(&self) -> Term {
        self.current_term
    }

    /// Who this node voted for in the current term.
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    /// The leader of the current term, if this node knows it.
    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    /// Id of the last entry in this node's log.
    pub fn last_log(&self) -> LogId {
        self.last_log
    }

    /// The state that must be on stable storage, as held in memory. While a
    /// write is in flight it is ahead of [`Node::durable_hard_state`].
    pub fn hard_state(&self) -> HardState {
        HardState {
            current_term: self.current_term,
            voted_for: self.voted_for,
        }
    }

    /// The last hard state the host acknowledged as durable.
    pub fn durable_hard_state(&self) -> HardState {
        self.durable
    }

    /// Whether the node stopped after a failed write.
    pub fn is_halted(&self) -> bool {
        self.halted
    }

    /// Kind and token of the most recent timer arming. The corresponding
    /// [`Effect::ArmTimer`] may still be held, waiting for a write.
    pub fn armed_timer(&self) -> (TimerKind, TimerToken) {
        (self.timer_kind, self.timer_token)
    }

    /// Handles one event and returns the effects to execute, in order.
    ///
    /// See the [module documentation](self) for the shape of the returned
    /// batch. Fails with [`Error::Halted`] once a write has failed (including
    /// for the [`Event::PersistFailed`] that causes it), and with
    /// [`Error::UnexpectedPersistResult`], without changing anything, if a
    /// persist outcome's token does not match the write in flight.
    pub fn step(&mut self, event: Event) -> Result<Vec<Effect>, Error> {
        if self.halted {
            return Err(Error::Halted);
        }
        let mut pending = Pending::default();

        match event {
            Event::Timeout(token) => self.handle_timeout(token, &mut pending),
            Event::Message { from, message } => self.handle_message(from, message, &mut pending),
            Event::Persisted(token) => match self.persisting {
                Some((current, state)) if current == token => {
                    self.persisting = None;
                    self.durable = state;
                }
                _ => return Err(Error::UnexpectedPersistResult),
            },
            Event::PersistFailed(token) => {
                if self.persisting.map(|(current, _)| current) != Some(token) {
                    return Err(Error::UnexpectedPersistResult);
                }
                self.halt();
                return Err(Error::Halted);
            }
        }

        self.outbox.sends.append(&mut pending.sends);
        if let Some(kind) = pending.timer {
            let token = self.arm(kind);
            self.outbox.timer = Some((kind, token));
        }
        Ok(self.release())
    }

    /// Returns the held effects if the current hard state is durable;
    /// otherwise asks for it to be written, unless a write is in flight.
    fn release(&mut self) -> Vec<Effect> {
        let current = self.hard_state();
        if current == self.durable {
            let outbox = std::mem::take(&mut self.outbox);
            let mut effects = outbox.sends;
            if let Some((kind, token)) = outbox.timer {
                effects.push(Effect::ArmTimer { kind, token });
            }
            effects
        } else if self.persisting.is_none() {
            self.persist_token = PersistToken(self.persist_token.0 + 1);
            self.persisting = Some((self.persist_token, current));
            vec![Effect::Persist {
                token: self.persist_token,
                state: current,
            }]
        } else {
            Vec::new()
        }
    }

    fn halt(&mut self) {
        self.halted = true;
        self.persisting = None;
        self.outbox = Outbox::default();
    }

    fn arm(&mut self, kind: TimerKind) -> TimerToken {
        self.timer_kind = kind;
        self.timer_token = TimerToken(self.timer_token.0 + 1);
        self.timer_token
    }

    fn handle_timeout(&mut self, token: TimerToken, pending: &mut Pending) {
        if token != self.timer_token {
            // Superseded by a later arming, or already handled.
            return;
        }
        match self.timer_kind {
            TimerKind::Election => {
                debug_assert_ne!(self.role, Role::Leader);
                self.start_election(pending);
            }
            TimerKind::Heartbeat => {
                debug_assert_eq!(self.role, Role::Leader);
                self.broadcast_heartbeats(pending);
                pending.timer = Some(TimerKind::Heartbeat);
            }
        }
    }

    /// §5.2: increment the term, vote for self, reset the election timer and
    /// ask every other server for its vote.
    fn start_election(&mut self, pending: &mut Pending) {
        let Some(term) = self.current_term.next() else {
            // The term space is exhausted. A wrapped term would break the
            // rule that terms never decrease, so stay as we are and only keep
            // an election timer armed.
            pending.timer = Some(TimerKind::Election);
            return;
        };
        let id = self.id();
        self.current_term = term;
        self.role = Role::Candidate;
        self.voted_for = Some(id);
        self.leader_id = None;
        self.votes.clear();
        self.votes.insert(id);
        pending.timer = Some(TimerKind::Election);

        if self.votes.len() >= self.config.quorum() {
            // Single-server cluster: our own vote is a majority.
            self.become_leader(pending);
            return;
        }

        let request = RequestVoteRequest {
            term: self.current_term,
            candidate_id: id,
            last_log_index: self.last_log.index,
            last_log_term: self.last_log.term,
        };
        for peer in self.config.peers() {
            pending.send(peer, Message::RequestVoteRequest(request.clone()));
        }
    }

    fn become_leader(&mut self, pending: &mut Pending) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id());
        self.votes.clear();
        // §5.2: announce leadership right away with empty AppendEntries.
        self.broadcast_heartbeats(pending);
        pending.timer = Some(TimerKind::Heartbeat);
    }

    fn broadcast_heartbeats(&self, pending: &mut Pending) {
        // nextIndex starts at last log index + 1 (Figure 2) and, without log
        // replication, never moves, so prev_log_* is always our last entry.
        let heartbeat = AppendEntriesRequest {
            term: self.current_term,
            leader_id: self.id(),
            prev_log_index: self.last_log.index,
            prev_log_term: self.last_log.term,
            entries: Vec::new(),
            leader_commit: LogIndex::ZERO,
        };
        for peer in self.config.peers() {
            pending.send(peer, Message::AppendEntriesRequest(heartbeat.clone()));
        }
    }

    /// Figure 2, "All servers": a higher term makes us a follower of that
    /// term with no vote cast yet.
    fn step_down(&mut self, term: Term, pending: &mut Pending) {
        if self.role == Role::Leader {
            // A leader only has a heartbeat timer, and a follower must always
            // have an election timer. Followers and candidates keep theirs
            // as is: seeing a higher term is not contact from a leader.
            pending.timer = Some(TimerKind::Election);
        }
        self.current_term = term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.leader_id = None;
        self.votes.clear();
    }

    fn handle_message(&mut self, from: NodeId, message: Message, pending: &mut Pending) {
        // Reject anything not from another known member before it can
        // influence our state, including our term.
        if from == self.id() || !self.config.is_member(from) {
            return;
        }
        // The ids inside requests must agree with the transport's sender.
        match &message {
            Message::RequestVoteRequest(r) if r.candidate_id != from => return,
            Message::AppendEntriesRequest(r) if r.leader_id != from => return,
            _ => {}
        }

        if message.term() > self.current_term {
            self.step_down(message.term(), pending);
        }

        match message {
            Message::RequestVoteRequest(r) => self.handle_request_vote(from, r, pending),
            Message::RequestVoteResponse(r) => self.handle_request_vote_response(from, r, pending),
            Message::AppendEntriesRequest(r) => self.handle_append_entries(from, r, pending),
            // Higher terms were handled above. Without log replication there
            // is nothing to do with `success`: no matchIndex, no commit.
            Message::AppendEntriesResponse(_) => {}
        }
    }

    fn handle_request_vote(
        &mut self,
        from: NodeId,
        request: RequestVoteRequest,
        pending: &mut Pending,
    ) {
        let candidate_log = LogId::new(request.last_log_term, request.last_log_index);
        let grant = request.term == self.current_term
            && self.voted_for.is_none_or(|v| v == from)
            && candidate_log >= self.last_log;

        if grant {
            // Only a follower can get here: candidates and leaders have
            // voted for themselves in their term.
            self.voted_for = Some(from);
            // §5.2: granting a vote resets the election timer; denying one
            // does not.
            pending.timer = Some(TimerKind::Election);
        }
        let response = RequestVoteResponse {
            term: self.current_term,
            vote_granted: grant,
        };
        pending.send(from, Message::RequestVoteResponse(response));
    }

    fn handle_request_vote_response(
        &mut self,
        from: NodeId,
        response: RequestVoteResponse,
        pending: &mut Pending,
    ) {
        // A granted vote always carries the term it was granted in, so this
        // filters out votes from earlier elections as well as late votes
        // that arrive after we already won or stepped down.
        if self.role != Role::Candidate
            || response.term != self.current_term
            || !response.vote_granted
        {
            return;
        }
        // A set, so a duplicated response is only counted once.
        self.votes.insert(from);
        if self.votes.len() >= self.config.quorum() {
            self.become_leader(pending);
        }
    }

    fn handle_append_entries(
        &mut self,
        from: NodeId,
        request: AppendEntriesRequest,
        pending: &mut Pending,
    ) {
        if request.term < self.current_term {
            // Stale leader: tell it the newer term. Not leader contact, so
            // the election timer is left alone.
            let response = AppendEntriesResponse {
                term: self.current_term,
                success: false,
            };
            pending.send(from, Message::AppendEntriesResponse(response));
            return;
        }

        if self.role == Role::Leader {
            // Another leader in our own term would violate Election Safety;
            // it cannot happen in a correct cluster, so drop the message
            // rather than act on it.
            return;
        }

        // A legitimate leader of the current term: a candidate gives up
        // (§5.2), and either way the election timer restarts.
        self.role = Role::Follower;
        self.votes.clear();
        self.leader_id = Some(from);
        pending.timer = Some(TimerKind::Election);

        // Contact and consistency are separate: only report success when the
        // consistency check provably holds and nothing needed storing.
        let prev = LogId::new(request.prev_log_term, request.prev_log_index);
        let success = request.entries.is_empty() && (prev == LogId::ZERO || prev == self.last_log);
        let response = AppendEntriesResponse {
            term: self.current_term,
            success,
        };
        pending.send(from, Message::AppendEntriesResponse(response));
    }
}
