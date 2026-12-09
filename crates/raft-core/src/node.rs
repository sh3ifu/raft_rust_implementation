//! A single Raft server: leader election and log replication (§5.1–5.4,
//! Figure 2).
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
//! Figure 2 requires `currentTerm`, `votedFor` and the log to be "updated on
//! stable storage before responding to RPCs". The node enforces this itself
//! instead of trusting the host to order a batch correctly: **no effect is
//! released while the in-memory hard state or log is ahead of what the host
//! has acknowledged as durable.**
//!
//! Every call to [`Node::step`] returns one of three kinds of batch:
//!
//! * `[Persist { token, state, log }]` alone. The hard state or the log
//!   changed and must be written (e.g. write and `fsync`). Everything the call
//!   produced (vote responses, `RequestVote`s, `AppendEntries` requests and
//!   responses, applied entries, timer arming) is held inside the node.
//! * Nothing. A write is still in flight, so whatever this call produced is
//!   held too, including the answer to a retransmitted `RequestVote` that
//!   would repeat a vote that is not durable yet.
//! * Zero or more [`Effect::Send`]s and [`Effect::Apply`]s followed by at
//!   most one [`Effect::ArmTimer`]. Hard state and log are durable; these are
//!   the held effects (oldest first) plus this call's, and may be executed
//!   right away.
//!
//! A write is described by the full [`HardState`] and a [`LogWrite`]: keep
//! the first `keep` entries of the stored log, drop the rest, then append
//! `entries`. The host must apply both atomically. A write that only changes
//! the hard state keeps the whole stored log and appends nothing.
//!
//! At most one write is in flight at a time. Each write carries a fresh
//! [`PersistToken`], and when it completes the host reports the outcome as an
//! event carrying that same token:
//!
//! * [`Event::Persisted`]. If the node's state moved on in the meantime, the
//!   result is the next `[Persist { token, state, log }]`;
//!   otherwise it is every held effect. Only the latest state is written, so
//!   a state the node passed through during the write may never reach the
//!   disk. Releasing effects produced in such an older state is still safe
//!   because the hard state only moves forward: once a later term (or the
//!   same term with the same vote) is durable, a restarted node rejects every
//!   request of the earlier term and so can never contradict what was said
//!   in it. The log is the exception, since it can also shrink: when the
//!   node truncates its log it drops every held `AppendEntries` success that
//!   covers a removed entry, so an acknowledgement that leaves the node only
//!   ever covers entries that are on stable storage.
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
//! On restart, the host passes the last durable [`HardState`] and log to
//! [`Node::new`]. If the process crashed with a write in flight, either the
//! write landed (and the node resumes from it) or it did not (and nothing that
//! depended on it was ever sent); both are safe, provided the write itself is
//! atomic.
//!
//! Since timers are armed only when effects are released, a node with a write
//! in flight has no newly armed timer; a host whose write never completes
//! leaves the node stuck, but never unsafe.
//!
//! # Log replication
//!
//! Besides the hard state, every server keeps its log (durable) and the
//! volatile `commitIndex` and `lastApplied`, which restart at 0. A leader
//! also keeps, for each peer, `nextIndex` (the next entry to send, initially
//! its last index + 1) and `matchIndex` (the highest entry known to be
//! replicated there, initially 0). They are reset on every election.
//!
//! * A client command enters through [`Event::Propose`]. Only a leader
//!   accepts it: it appends the entry in its current term and sends
//!   `AppendEntries` to every peer. A heartbeat is the same request, so it
//!   also carries every entry from the peer's `nextIndex` on.
//! * A follower accepts a request only if its log has an entry at
//!   `prev_log_index` with term `prev_log_term` (§5.3). It then skips the
//!   entries it already has, and at the first entry whose term differs it
//!   deletes that entry and all that follow before appending the rest. A
//!   duplicated, stale or reordered request therefore never removes an entry
//!   it agrees with. It advances `commitIndex` to
//!   `min(leader_commit, prev_log_index + entries.len())`, never backwards.
//! * The success response carries that last verified index, and a rejection
//!   carries the rejected `prev_log_index` and the follower's last index.
//!   Both carry the term of the request they answer, and a leader ignores
//!   any answer to a request of another term (a higher responder term still
//!   makes it step down). It raises `matchIndex` to a success index and never lowers it;
//!   only the rejection of its current probe (`nextIndex - 1`) moves
//!   `nextIndex` back, to at most the follower's last index + 1 and never to
//!   or below `matchIndex`. Each time a peer's `nextIndex` moves back or its
//!   `matchIndex` rises while it still lacks entries, the leader sends it the
//!   next request right away.
//! * The leader's `commitIndex` is the largest index stored on a majority,
//!   counting its own log only as far as it is durable, provided that entry
//!   is from its current term (§5.4.2). Entries of earlier terms are
//!   therefore committed only together with a later entry of the current
//!   term.
//! * Whenever `commitIndex` rises, each newly committed entry is handed to
//!   the host as an [`Effect::Apply`], in index order and exactly once per
//!   `Node` value.
//!
//! A follower never deletes an entry at or below its `commitIndex`: a request
//! that would do so cannot come from a correct leader and is dropped. So is a
//! request whose entries could not form a valid log (an index out of
//! sequence, a term of 0, a term going backwards or past the request's), by
//! the same rule [`Node::new`] applies to a recovered log. Indices from the
//! network are never cast or added unchecked: one that does not fit in
//! `usize` is simply past the end of the log.
//!
//! When a leader steps down it drops every `AppendEntries` request it still
//! holds. They may carry entries that never became durable, which the next
//! leader is free to replace.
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
//! * The leader does not pipeline: it never advances `nextIndex` before an
//!   acknowledgement, so every request repeats all entries the peer has not
//!   acknowledged yet. There is no limit on the size of a request.
//! * A leader sends new entries only once they are durable in its own log,
//!   and a follower answers only once what it appended is durable.
//! * No no-op entry is appended on election, so a new leader commits entries
//!   of earlier terms only once a client proposes a command.
//! * There is no log compaction and membership is fixed.
//! * Terms are `u64`. A node whose term is already `u64::MAX` cannot start an
//!   election: its election timeout re-arms the election timer and does
//!   nothing else (no new term, no vote, no messages); a candidate of term
//!   `u64::MAX` stays a candidate and can still collect its votes. It can still vote for,
//!   and follow, a leader of term `u64::MAX`.

use std::collections::{BTreeMap, BTreeSet};

use crate::config::Config;
use crate::entry::{LogEntry, LogId};
use crate::error::Error;
use crate::message::{
    AppendEntriesRequest, AppendEntriesResponse, Message, RequestVoteRequest, RequestVoteResponse,
};
use crate::types::{LogIndex, NodeId, Term};

/// The part of the state every server must keep on stable storage besides
/// its log (Figure 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct HardState {
    /// Latest term the server has seen.
    pub current_term: Term,
    /// Candidate that received this server's vote in `current_term`, if any.
    pub voted_for: Option<NodeId>,
}

/// How to bring the log on stable storage up to date, as part of an
/// [`Effect::Persist`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LogWrite {
    /// Number of leading entries of the stored log to keep; every stored
    /// entry after them is deleted.
    pub keep: LogIndex,
    /// Entries to append after the kept ones, in order. The first one, if
    /// any, has index `keep + 1`.
    pub entries: Vec<LogEntry>,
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
    /// A client asks to append this command to the replicated log. Only a
    /// leader accepts it; anyone else answers [`Error::NotLeader`].
    Propose(Vec<u8>),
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
    /// Durably store this state and update the stored log as described,
    /// atomically, then report the outcome with [`Event::Persisted`] or
    /// [`Event::PersistFailed`] carrying `token`. Always the only effect of
    /// its batch.
    Persist {
        /// Identifies this write; hand it back with the outcome.
        token: PersistToken,
        /// The hard state to store.
        state: HardState,
        /// The change to the stored log.
        log: LogWrite,
    },
    /// Send a message to another server. Delivery may fail; Raft copes.
    Send {
        /// Destination.
        to: NodeId,
        /// The message to send.
        message: Message,
    },
    /// Apply this committed entry to the state machine. Entries come in
    /// index order, each exactly once per `Node` value.
    Apply {
        /// The committed entry.
        entry: LogEntry,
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
    /// The entry with index `i` is at position `i - 1`.
    log: Vec<LogEntry>,
    commit_index: LogIndex,
    last_applied: LogIndex,
    role: Role,
    leader_id: Option<NodeId>,
    /// Votes received in the current term; only used while candidate.
    votes: BTreeSet<NodeId>,
    /// Replication state of every peer; only used while leader.
    progress: BTreeMap<NodeId, Progress>,
    timer_kind: TimerKind,
    timer_token: TimerToken,
    /// Last hard state the host acknowledged as written.
    durable: HardState,
    /// Length of the prefix of `log` the host acknowledged as written.
    durable_len: LogIndex,
    /// Length of the prefix of `log` that stable storage holds once the
    /// write in flight, if any, lands.
    synced_len: LogIndex,
    /// The write the host is currently performing.
    persisting: Option<InFlight>,
    /// Token of the most recently requested write.
    persist_token: PersistToken,
    /// Effects held back until the current hard state and log are durable.
    outbox: Outbox,
    /// Set once a write failed; the node then refuses every event.
    halted: bool,
}

/// What a leader knows about one peer's log.
#[derive(Debug, Clone, Copy)]
struct Progress {
    /// Index of the next entry to send.
    next: LogIndex,
    /// Highest index known to be replicated on the peer.
    matched: LogIndex,
}

/// The write requested by the last `Persist`, until its outcome arrives.
#[derive(Debug, Clone, Copy)]
struct InFlight {
    token: PersistToken,
    state: HardState,
    /// Length of the prefix of `log` the write covers.
    log_len: LogIndex,
}

/// Effects collected while handling one event, before ordering.
#[derive(Default)]
struct Pending {
    effects: Vec<Effect>,
    timer: Option<TimerKind>,
}

/// Effects waiting for the state they depend on to become durable.
#[derive(Debug, Clone, Default)]
struct Outbox {
    /// Sends and applied entries, oldest first.
    effects: Vec<Effect>,
    /// Only the latest arming matters: each one replaces the previous.
    timer: Option<(TimerKind, TimerToken)>,
}

impl Pending {
    fn send(&mut self, to: NodeId, message: Message) {
        self.effects.push(Effect::Send { to, message });
    }
}

/// Whether an effect is an `AppendEntries` success covering entries past
/// `keep`.
fn acknowledges_beyond(effect: &Effect, keep: LogIndex) -> bool {
    matches!(
        effect,
        Effect::Send {
            message: Message::AppendEntriesResponse(r),
            ..
        } if r.success && r.index > keep
    )
}

/// Whether a held effect is an `AppendEntries` request, which only a leader
/// sends.
fn is_append_request(effect: &Effect) -> bool {
    matches!(
        effect,
        Effect::Send {
            message: Message::AppendEntriesRequest(_),
            ..
        }
    )
}

/// Whether `entry` can come right after `prev` in a log: the next index, a
/// non-zero term, and no earlier term than `prev`. Every log a node accepts,
/// stores or recovers is a chain of such entries starting at
/// [`LogId::ZERO`], so whatever it persists, [`Node::new`] accepts.
fn follows(prev: LogId, entry: &LogEntry) -> bool {
    prev.index.get().checked_add(1) == Some(entry.index.get())
        && entry.term != Term::ZERO
        && entry.term >= prev.term
}

/// Whether the entries of a request form a valid continuation of
/// `prev_log_*` with terms no later than the request's own term, as every
/// request from a correct leader does.
fn is_well_formed(request: &AppendEntriesRequest) -> bool {
    let mut prev = LogId::new(request.prev_log_term, request.prev_log_index);
    if (prev.index == LogIndex::ZERO) != (prev.term == Term::ZERO) || prev.term > request.term {
        return false;
    }
    for entry in &request.entries {
        if !follows(prev, entry) || entry.term > request.term {
            return false;
        }
        prev = LogId::new(entry.term, entry.index);
    }
    true
}

/// Position in memory of an index no greater than the log's length.
fn position(index: LogIndex) -> usize {
    usize::try_from(index.get()).expect("an index within the log fits in usize")
}

impl Node {
    /// Starts a node as a follower from the state and log recovered from
    /// stable storage (use [`HardState::default()`] and an empty log for a
    /// brand new server).
    ///
    /// Also returns the initial effects, which arm the first election timer;
    /// the host must execute them like any others.
    pub fn new(
        config: Config,
        hard_state: HardState,
        log: Vec<LogEntry>,
    ) -> Result<(Self, Vec<Effect>), Error> {
        if let Some(voted_for) = hard_state.voted_for {
            if !config.is_member(voted_for) {
                return Err(Error::VotedForNonMember(voted_for));
            }
        }
        let mut prev = LogId::ZERO;
        for entry in &log {
            if !follows(prev, entry) {
                return Err(Error::MalformedLog(entry.index));
            }
            prev = LogId::new(entry.term, entry.index);
        }
        if prev.term > hard_state.current_term {
            return Err(Error::LastLogTermAhead {
                last_log_term: prev.term,
                current_term: hard_state.current_term,
            });
        }

        let len = prev.index;
        let mut node = Self {
            config,
            current_term: hard_state.current_term,
            voted_for: hard_state.voted_for,
            log,
            commit_index: LogIndex::ZERO,
            last_applied: LogIndex::ZERO,
            role: Role::Follower,
            leader_id: None,
            votes: BTreeSet::new(),
            progress: BTreeMap::new(),
            timer_kind: TimerKind::Election,
            timer_token: TimerToken(0),
            durable: hard_state,
            durable_len: len,
            synced_len: len,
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
        self.log
            .last()
            .map_or(LogId::ZERO, |e| LogId::new(e.term, e.index))
    }

    /// The log as held in memory. While a write is in flight it may be
    /// ahead of stable storage.
    pub fn log(&self) -> &[LogEntry] {
        &self.log
    }

    /// Highest log entry known to be committed.
    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    /// Highest log entry handed out in an [`Effect::Apply`]. The effect may
    /// still be held, waiting for a write.
    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
    }

    /// Length of the prefix of the log the host acknowledged as durable.
    pub fn durable_log_index(&self) -> LogIndex {
        self.durable_len
    }

    /// While leader, the index of the next entry to send to `peer`.
    pub fn next_index(&self, peer: NodeId) -> Option<LogIndex> {
        self.progress.get(&peer).map(|p| p.next)
    }

    /// While leader, the highest entry known to be replicated on `peer`.
    pub fn match_index(&self, peer: NodeId) -> Option<LogIndex> {
        self.progress.get(&peer).map(|p| p.matched)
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
    /// for the [`Event::PersistFailed`] that causes it), with
    /// [`Error::UnexpectedPersistResult`], without changing anything, if a
    /// persist outcome's token does not match the write in flight, and with
    /// [`Error::NotLeader`], without changing anything, for a proposal to a
    /// node that is not leader.
    pub fn step(&mut self, event: Event) -> Result<Vec<Effect>, Error> {
        if self.halted {
            return Err(Error::Halted);
        }
        let mut pending = Pending::default();

        match event {
            Event::Timeout(token) => self.handle_timeout(token, &mut pending),
            Event::Message { from, message } => self.handle_message(from, message, &mut pending),
            Event::Propose(command) => {
                if self.role != Role::Leader {
                    return Err(Error::NotLeader(self.leader_id));
                }
                self.propose(command, &mut pending);
            }
            Event::Persisted(token) => match self.persisting {
                Some(write) if write.token == token => {
                    self.persisting = None;
                    self.durable = write.state;
                    self.durable_len = write.log_len;
                    if self.role == Role::Leader {
                        self.advance_commit(&mut pending);
                    }
                }
                _ => return Err(Error::UnexpectedPersistResult),
            },
            Event::PersistFailed(token) => {
                if self.persisting.map(|write| write.token) != Some(token) {
                    return Err(Error::UnexpectedPersistResult);
                }
                self.halt();
                return Err(Error::Halted);
            }
        }

        self.outbox.effects.append(&mut pending.effects);
        if let Some(kind) = pending.timer {
            let token = self.arm(kind);
            self.outbox.timer = Some((kind, token));
        }
        Ok(self.release())
    }

    /// Returns the held effects if the current hard state and log are
    /// durable; otherwise asks for them to be written, unless a write is in
    /// flight.
    fn release(&mut self) -> Vec<Effect> {
        if self.persisting.is_some() {
            return Vec::new();
        }
        let current = self.hard_state();
        let len = self.last_index();
        if current == self.durable && self.synced_len == len {
            let outbox = std::mem::take(&mut self.outbox);
            let mut effects = outbox.effects;
            if let Some((kind, token)) = outbox.timer {
                effects.push(Effect::ArmTimer { kind, token });
            }
            effects
        } else {
            self.persist_token = PersistToken(self.persist_token.0 + 1);
            let keep = self.synced_len;
            let log = LogWrite {
                keep,
                entries: self.log[position(keep)..].to_vec(),
            };
            self.synced_len = len;
            self.persisting = Some(InFlight {
                token: self.persist_token,
                state: current,
                log_len: len,
            });
            vec![Effect::Persist {
                token: self.persist_token,
                state: current,
                log,
            }]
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

    fn last_index(&self) -> LogIndex {
        LogIndex::new(self.log.len() as u64)
    }

    /// Term of the entry at `index`; [`Term::ZERO`] for index 0 and `None`
    /// past the end of the log.
    fn term_at(&self, index: LogIndex) -> Option<Term> {
        // An index that does not fit in `usize` is past the end of any log.
        match usize::try_from(index.get()).ok()? {
            0 => Some(Term::ZERO),
            i => self.log.get(i - 1).map(|e| e.term),
        }
    }

    /// Deletes every entry after the first `keep`.
    fn truncate(&mut self, keep: LogIndex, pending: &mut Pending) {
        debug_assert!(keep >= self.commit_index, "committed entries are final");
        self.log.truncate(position(keep));
        self.synced_len = self.synced_len.min(keep);
        self.durable_len = self.durable_len.min(keep);
        if let Some(write) = &mut self.persisting {
            write.log_len = write.log_len.min(keep);
        }
        // A held acknowledgement of a deleted entry would tell a leader we
        // store something that may never reach our disk.
        self.outbox
            .effects
            .retain(|e| !acknowledges_beyond(e, keep));
        pending.effects.retain(|e| !acknowledges_beyond(e, keep));
    }

    /// Raises the commit index and hands every newly committed entry to the
    /// state machine, in order.
    fn commit_to(&mut self, index: LogIndex, pending: &mut Pending) {
        debug_assert!(index > self.commit_index && index <= self.last_index());
        self.commit_index = index;
        for entry in &self.log[position(self.last_applied)..position(index)] {
            pending.effects.push(Effect::Apply {
                entry: entry.clone(),
            });
        }
        self.last_applied = index;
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
                self.broadcast_append_entries(pending);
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

        let last_log = self.last_log();
        let request = RequestVoteRequest {
            term: self.current_term,
            candidate_id: id,
            last_log_index: last_log.index,
            last_log_term: last_log.term,
        };
        for peer in self.config.peers() {
            pending.send(peer, Message::RequestVoteRequest(request.clone()));
        }
    }

    fn become_leader(&mut self, pending: &mut Pending) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id());
        self.votes.clear();
        // Figure 2: nextIndex starts just past our last entry, matchIndex
        // at 0.
        let progress = Progress {
            next: self.last_index().next(),
            matched: LogIndex::ZERO,
        };
        self.progress = self.config.peers().map(|p| (p, progress)).collect();
        // §5.2: announce leadership right away with AppendEntries.
        self.broadcast_append_entries(pending);
        pending.timer = Some(TimerKind::Heartbeat);
    }

    fn propose(&mut self, command: Vec<u8>, pending: &mut Pending) {
        let entry = LogEntry {
            term: self.current_term,
            index: self.last_index().next(),
            command,
        };
        debug_assert!(follows(self.last_log(), &entry));
        self.log.push(entry);
        self.broadcast_append_entries(pending);
    }

    fn broadcast_append_entries(&self, pending: &mut Pending) {
        for peer in self.config.peers() {
            self.send_append_entries(peer, pending);
        }
    }

    /// Sends `peer` every entry from its `nextIndex` on; with none, the
    /// request is a heartbeat.
    fn send_append_entries(&self, peer: NodeId, pending: &mut Pending) {
        let next = self.progress[&peer].next;
        let prev_log_index = LogIndex::new(next.get() - 1);
        let prev_log_term = self
            .term_at(prev_log_index)
            .expect("nextIndex never passes last index + 1");
        let request = AppendEntriesRequest {
            term: self.current_term,
            leader_id: self.id(),
            prev_log_index,
            prev_log_term,
            entries: self.log[position(prev_log_index)..].to_vec(),
            leader_commit: self.commit_index,
        };
        pending.send(peer, Message::AppendEntriesRequest(request));
    }

    /// §5.3, §5.4.2: commit the highest entry of the current term that a
    /// majority stores. Our own log counts only as far as it is durable.
    fn advance_commit(&mut self, pending: &mut Pending) {
        let mut matched: Vec<LogIndex> = self.progress.values().map(|p| p.matched).collect();
        matched.push(self.durable_len);
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let majority = matched[self.config.quorum() - 1];
        // Terms never decrease along the log, so if this entry is from an
        // earlier term, so is every entry before it.
        if majority > self.commit_index && self.term_at(majority) == Some(self.current_term) {
            self.commit_to(majority, pending);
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
            // Held requests of the old leadership may carry entries that
            // never became durable and that a new leader may now replace.
            // Responses and applied entries that are still held stay.
            self.outbox.effects.retain(|e| !is_append_request(e));
            pending.effects.retain(|e| !is_append_request(e));
        }
        self.current_term = term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.leader_id = None;
        self.votes.clear();
        self.progress.clear();
    }

    fn handle_message(&mut self, from: NodeId, message: Message, pending: &mut Pending) {
        // Reject anything not from another known member before it can
        // influence our state, including our term.
        if from == self.id() || !self.config.is_member(from) {
            return;
        }
        // The ids inside requests must agree with the transport's sender,
        // and a request's entries must be shaped like a correct leader's.
        match &message {
            Message::RequestVoteRequest(r) if r.candidate_id != from => return,
            Message::AppendEntriesRequest(r) if r.leader_id != from || !is_well_formed(r) => {
                return;
            }
            _ => {}
        }

        if message.term() > self.current_term {
            self.step_down(message.term(), pending);
        }

        match message {
            Message::RequestVoteRequest(r) => self.handle_request_vote(from, r, pending),
            Message::RequestVoteResponse(r) => self.handle_request_vote_response(from, r, pending),
            Message::AppendEntriesRequest(r) => self.handle_append_entries(from, r, pending),
            Message::AppendEntriesResponse(r) => {
                self.handle_append_entries_response(from, r, pending)
            }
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
            && candidate_log >= self.last_log();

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
        let reject = |node: &Self, pending: &mut Pending| {
            let response = AppendEntriesResponse {
                term: node.current_term,
                request_term: request.term,
                success: false,
                index: request.prev_log_index,
                last_log_index: node.last_index(),
            };
            pending.send(from, Message::AppendEntriesResponse(response));
        };

        if request.term < self.current_term {
            // Stale leader: tell it the newer term. Not leader contact, so
            // the election timer is left alone.
            reject(self, pending);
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

        // §5.3 consistency check: contact and consistency are separate.
        if self.term_at(request.prev_log_index) != Some(request.prev_log_term) {
            reject(self, pending);
            return;
        }

        // Skip what we already have; a duplicated or reordered request must
        // not delete entries that agree with the leader.
        let have = request
            .entries
            .iter()
            .take_while(|e| self.term_at(e.index) == Some(e.term))
            .count();
        let new = &request.entries[have..];
        if let Some(first) = new.first() {
            if first.index <= self.last_index() {
                // A conflicting entry: it and everything after it go.
                let keep = LogIndex::new(first.index.get() - 1);
                if keep < self.commit_index {
                    // Only a faulty leader contradicts a committed entry.
                    return;
                }
                self.truncate(keep, pending);
            }
            self.log.extend_from_slice(new);
        }

        // Only the entries this request vouched for are known to match the
        // leader's log; anything after them may still be stale.
        let last_new = request
            .entries
            .last()
            .map_or(request.prev_log_index, |e| e.index);
        let commit = request.leader_commit.min(last_new);
        if commit > self.commit_index {
            self.commit_to(commit, pending);
        }

        let response = AppendEntriesResponse {
            term: self.current_term,
            request_term: request.term,
            success: true,
            index: last_new,
            last_log_index: self.last_index(),
        };
        pending.send(from, Message::AppendEntriesResponse(response));
    }

    fn handle_append_entries_response(
        &mut self,
        from: NodeId,
        response: AppendEntriesResponse,
        pending: &mut Pending,
    ) {
        // Higher terms were handled by the caller. Anything else is stale
        // unless it answers a request of our current leadership: a follower
        // rejects a delayed request of an earlier term in its own term,
        // which may be ours by now.
        if self.role != Role::Leader
            || response.term != self.current_term
            || response.request_term != self.current_term
        {
            return;
        }
        let last = self.last_index();
        let Some(progress) = self.progress.get_mut(&from) else {
            return;
        };

        if response.success {
            // A duplicated or reordered acknowledgement never moves
            // matchIndex back, and one past our log cannot be ours.
            if response.index <= progress.matched || response.index > last {
                return;
            }
            progress.matched = response.index;
            progress.next = progress.next.max(response.index.next());
            let lagging = progress.next <= last;
            self.advance_commit(pending);
            if lagging {
                self.send_append_entries(from, pending);
            }
        } else {
            // Only the rejection of the current probe moves nextIndex back;
            // older or duplicated ones are about requests already superseded.
            // Indices come from the network, so no arithmetic on them may
            // overflow.
            if response.index.get().checked_add(1) != Some(progress.next.get()) {
                return;
            }
            let after_last = LogIndex::new(response.last_log_index.get().saturating_add(1));
            let next = response.index.min(after_last).max(progress.matched.next());
            if next == progress.next {
                return;
            }
            progress.next = next;
            self.send_append_entries(from, pending);
        }
    }
}
