//! Deterministic scenario tests for log replication (§5.3–5.4).
//!
//! The tests drive the simulator in `common`, which after every step checks
//! the durability contract (nothing is sent, applied or armed before the
//! hard state and log it depends on are on "disk"), Election Safety, Log
//! Matching, in-order application without gaps or repeats, State Machine
//! Safety, Leader Completeness and that a leader's `matchIndex` never moves
//! back within its term.

mod common;

use common::*;
use raft_core::{
    Config, Effect, Error, Event, HardState, LogEntry, LogId, LogIndex, LogWrite, Node, Role, Term,
    TimerKind,
};

/// The entry a client proposal of `command` becomes.
fn proposed(t: u64, i: u64, command: &str) -> LogEntry {
    LogEntry {
        term: term(t),
        index: idx(i),
        command: command.as_bytes().to_vec(),
    }
}

fn log_write(effect: &Effect) -> Option<&LogWrite> {
    match effect {
        Effect::Persist { log, .. } => Some(log),
        _ => None,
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

/// Node `n` times out and, with every message delivered, wins.
fn elect(sim: &mut Sim, n: u64) {
    sim.fire(n);
    sim.deliver_all();
    assert_eq!(sim.agreed_leader(), Some(id(n)));
}

/// Delivers everything except traffic to or from node `cut`, which is lost.
fn deliver_all_without(sim: &mut Sim, cut: u64) {
    loop {
        sim.drop_traffic(cut);
        let Some(envelope) = sim.queue.pop_front() else {
            break;
        };
        sim.deliver(envelope);
    }
}

/// The message in `envelope`, delivered once more.
fn again(envelope: &Envelope) -> Event {
    Event::Message {
        from: envelope.from,
        message: envelope.message.clone(),
    }
}

#[test]
fn follower_checks_prev_index_and_term_before_accepting() {
    let mut sim = Sim::with_logs(3, |_| (hard(2, None), entries(&[1, 1, 2])));

    // prev_log_index past the end of the log.
    let effects = sim.step(
        id(2),
        from(1, append(2, 1, log(2, 4), vec![entry(2, 5)], 0)),
    );
    assert_eq!(effects[0], send(1, append_reply(2, false, 4, 3)));
    assert!(election_timer(&effects[1]));
    assert_eq!(effects.len(), 2, "a rejection writes nothing");

    // An entry at prev_log_index, but from another term.
    let effects = sim.step(
        id(2),
        from(1, append(2, 1, log(1, 3), vec![entry(2, 4)], 0)),
    );
    assert_eq!(effects[0], send(1, append_reply(2, false, 3, 3)));
    assert_eq!(effects.len(), 2);
    assert_eq!(sim.node(2).log(), entries(&[1, 1, 2]));

    // A match: the entry is stored before it is acknowledged.
    let effects = sim.step(
        id(2),
        from(1, append(2, 1, log(2, 3), vec![entry(2, 4)], 0)),
    );
    assert_eq!(
        log_write(&effects[0]),
        Some(&LogWrite {
            keep: idx(3),
            entries: vec![entry(2, 4)],
        })
    );
    assert_eq!(effects[1], send(1, append_reply(2, true, 4, 4)));
    assert!(election_timer(&effects[2]));
    assert_eq!(sim.disk_logs[&id(2)], entries(&[1, 1, 2, 2]));
}

#[test]
fn conflicting_suffix_is_replaced_and_agreeing_entries_are_kept() {
    // n2 holds four uncommitted entries of term 1; the leader of term 3
    // agrees with it on the first three only.
    let mut sim = Sim::with_logs(3, |n| {
        let log = if n == id(2) {
            entries(&[1, 1, 1, 1])
        } else {
            entries(&[1, 1, 1])
        };
        (hard(3, None), log)
    });
    let expected = entries(&[1, 1, 1, 3, 3]);

    let request = append(
        3,
        1,
        log(1, 2),
        vec![entry(1, 3), entry(3, 4), entry(3, 5)],
        0,
    );
    let effects = sim.step(id(2), from(1, request.clone()));
    // Entry 3 agrees and stays; 4 conflicts, so it goes and the rest follow.
    assert_eq!(
        log_write(&effects[0]),
        Some(&LogWrite {
            keep: idx(3),
            entries: vec![entry(3, 4), entry(3, 5)],
        })
    );
    assert_eq!(effects[1], send(1, append_reply(3, true, 5, 5)));
    assert_eq!(sim.node(2).log(), expected);
    assert_eq!(sim.disk_logs[&id(2)], expected);

    // A duplicate has nothing to write and is acknowledged again.
    let effects = sim.step(id(2), from(1, request));
    assert_eq!(effects[0], send(1, append_reply(3, true, 5, 5)));
    assert!(election_timer(&effects[1]));
    assert_eq!(effects.len(), 2);

    // Older requests delivered late cover a prefix of what is stored. They
    // are acknowledged for exactly what they carried and delete nothing.
    let effects = sim.step(
        id(2),
        from(1, append(3, 1, log(1, 2), vec![entry(1, 3)], 0)),
    );
    assert_eq!(effects[0], send(1, append_reply(3, true, 3, 5)));
    assert_eq!(effects.len(), 2);
    let effects = sim.step(
        id(2),
        from(1, append(3, 1, log(1, 3), vec![entry(3, 4)], 0)),
    );
    assert_eq!(effects[0], send(1, append_reply(3, true, 4, 5)));
    assert_eq!(effects.len(), 2);
    let effects = sim.step(id(2), from(1, heartbeat(3, 1, log(1, 2))));
    assert_eq!(effects[0], send(1, append_reply(3, true, 2, 5)));
    assert_eq!(effects.len(), 2);
    assert_eq!(sim.node(2).log(), expected);

    // A stale leader's conflicting entries are refused outright.
    let effects = sim.step(
        id(2),
        from(3, append(2, 3, log(1, 3), vec![entry(2, 4)], 0)),
    );
    assert_eq!(effects, vec![send(3, reply_to(2, 3, false, 3, 5))]);
    assert_eq!(sim.node(2).log(), expected);
    assert_eq!(sim.disk_logs[&id(2)], expected);
}

#[test]
fn newly_elected_leader_repairs_a_conflicting_follower_log() {
    // n2 agrees with n1 and n3 on indices 1..=2 only. Past that it holds a
    // longer suffix of term 2, which conflicts with n1's entry (3, 3).
    let prefix = entries(&[1, 1]);
    let mut sim = Sim::with_logs(3, |n| {
        let log = if n == id(2) {
            entries(&[1, 1, 2, 2, 2])
        } else {
            entries(&[1, 1, 3])
        };
        (hard(3, None), log)
    });

    // n1 wins term 4 through the simulator's election path. Every message
    // goes through one at a time, so every log write n2 makes is seen.
    sim.fire(1);
    let mut truncations = Vec::new();
    let mut budget = 1_000;
    while let Some(envelope) = sim.queue.pop_front() {
        budget -= 1;
        assert!(budget > 0, "messages never stopped flowing");
        let to = envelope.to;
        let before = (sim.node(2).log().len() as u64, sim.node(2).commit_index());
        let effects = sim.step(to, again(&envelope));
        if to != id(2) {
            continue;
        }
        for write in effects.iter().filter_map(log_write) {
            assert!(write.keep >= idx(2), "n2 cut into the shared prefix");
            assert!(write.keep >= before.1, "n2 deleted a committed entry");
            if write.keep.get() < before.0 {
                truncations.push(write.clone());
            }
        }
        assert_eq!(sim.node(2).log()[..2], prefix[..], "prefix replaced");
        assert!(sim.node(2).commit_index() <= idx(2), "committed a conflict");
    }
    assert_eq!(sim.agreed_leader(), Some(id(1)));
    assert_eq!(sim.node(1).current_term(), term(4));

    // One write cut n2 back to the shared prefix and appended n1's entry.
    assert_eq!(
        truncations,
        vec![LogWrite {
            keep: idx(2),
            entries: vec![entry(3, 3)],
        }]
    );
    assert_eq!(sim.node(2).log(), entries(&[1, 1, 3]));
    assert_eq!(sim.disk_logs[&id(2)], entries(&[1, 1, 3]));
    assert!(sim.node(2).log().iter().all(|e| e.term != term(2)));
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(3)));
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(4)));
    // (3, 3) is on every server but is not from term 4, so nothing commits.
    assert_eq!(sim.node(2).commit_index(), LogIndex::ZERO);

    // An entry of term 4 commits the repaired log everywhere, applied once
    // and in order.
    sim.propose(1, "x");
    sim.deliver_all();
    sim.fire(1);
    sim.deliver_all();
    let expected = vec![entry(1, 1), entry(1, 2), entry(3, 3), proposed(4, 4, "x")];
    for n in 1..=3 {
        assert_eq!(sim.node(n).log(), expected, "n{n}");
        assert_eq!(sim.node(n).commit_index(), idx(4), "n{n}");
        assert_eq!(sim.applied[&id(n)], expected, "n{n}");
    }
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(4)));
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(5)));
}

#[test]
fn duplicated_and_reordered_traffic_never_moves_progress_back() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    let (a, b) = (proposed(1, 1, "a"), proposed(1, 2, "b"));

    sim.propose(1, "a");
    let request_a = sim.take_one(1, 2);
    sim.deliver(request_a.clone());
    let ack_a = sim.take_one(2, 1);
    assert_eq!(ack_a.message, append_reply(1, true, 1, 1));

    sim.propose(1, "b");
    sim.deliver_one(1, 2);
    let ack_ab = sim.take_one(2, 1);
    assert_eq!(ack_ab.message, append_reply(1, true, 2, 2));

    // The newest acknowledgement arrives first and commits both entries.
    sim.deliver(ack_ab.clone());
    let leader = sim.node(1);
    assert_eq!(leader.match_index(id(2)), Some(idx(2)));
    assert_eq!(leader.next_index(id(2)), Some(idx(3)));
    assert_eq!(leader.commit_index(), idx(2));
    assert_eq!(sim.applied[&id(1)], vec![a.clone(), b.clone()]);

    // The older one arrives late, and the newer one again.
    assert_eq!(sim.step(id(1), again(&ack_a)), Vec::new());
    assert_eq!(sim.step(id(1), again(&ack_ab)), Vec::new());
    // A rejection of a probe the leader has long moved past.
    assert_eq!(
        sim.step(id(1), from(2, append_reply(1, false, 0, 0))),
        Vec::new()
    );
    let leader = sim.node(1);
    assert_eq!(leader.match_index(id(2)), Some(idx(2)));
    assert_eq!(leader.next_index(id(2)), Some(idx(3)));
    assert_eq!(leader.commit_index(), idx(2));

    // The follower gets the first request again and keeps both entries.
    sim.deliver(request_a);
    assert_eq!(sim.node(2).log(), [a.clone(), b.clone()]);

    sim.deliver_all();
    sim.fire(1);
    sim.deliver_all();
    for n in 1..=3 {
        assert_eq!(sim.node(n).log(), [a.clone(), b.clone()]);
        assert_eq!(sim.applied[&id(n)], vec![a.clone(), b.clone()], "n{n}");
    }
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(2)));
}

#[test]
fn only_the_rejection_of_the_current_probe_moves_next_index_back() {
    // n2 lost its log; n1 and n3 hold three entries of term 1.
    let mut sim = Sim::with_logs(3, |n| {
        let log = if n == id(2) {
            Vec::new()
        } else {
            entries(&[1, 1, 1])
        };
        (hard(1, None), log)
    });
    sim.fire(1);
    sim.deliver_one(1, 3);
    sim.deliver_one(3, 1);
    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(4)));

    sim.deliver_one(1, 2); // the vote request
    sim.deliver_one(2, 1); // a late vote
    sim.deliver_one(1, 2); // the first heartbeat, with prev_log = (1, 3)
    let rejection = sim.take_one(2, 1);
    assert_eq!(rejection.message, append_reply(2, false, 3, 0));

    // The follower's last index lets the leader skip straight past the gap
    // and send everything at once.
    sim.deliver(rejection.clone());
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(1)));
    let retry = sim.queue.back().unwrap();
    assert_eq!(retry.to, id(2));
    assert_eq!(
        retry.message,
        append(2, 1, LogId::ZERO, entries(&[1, 1, 1]), 0)
    );

    // The same rejection again is about a probe already replaced.
    assert_eq!(sim.step(id(1), again(&rejection)), Vec::new());
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(1)));

    sim.deliver_all();
    assert_eq!(sim.node(2).log(), entries(&[1, 1, 1]));
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(3)));
    assert_eq!(sim.node(1).match_index(id(3)), Some(idx(3)));
    // Every server stores all of term 1, but none of it is from term 2.
    assert_eq!(sim.node(1).commit_index(), LogIndex::ZERO);
}

#[test]
fn duplicated_older_rejection_does_not_move_next_index_forward_again() {
    // n2 holds five entries of term 1; the leader agrees on the first two.
    let mut sim = Sim::with_logs(3, |n| {
        let log = if n == id(2) {
            entries(&[1, 1, 1, 1, 1])
        } else {
            entries(&[1, 1, 2, 2])
        };
        (hard(2, None), log)
    });
    sim.fire(1);
    sim.deliver_one(1, 3);
    sim.deliver_one(3, 1);
    sim.deliver_one(1, 2); // the vote request
    sim.deliver_one(2, 1); // a late vote
    sim.deliver_one(1, 2); // the first heartbeat, with prev_log = (2, 4)
    let first = sim.take_one(2, 1);
    assert_eq!(first.message, append_reply(3, false, 4, 5));
    sim.deliver(first.clone());
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(4)));
    sim.deliver_one(1, 2); // the probe with prev_log = (2, 3)
    let second = sim.take_one(2, 1);
    assert_eq!(second.message, append_reply(3, false, 3, 5));
    sim.deliver(second);
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(3)));

    // The first rejection is duplicated by the network.
    assert_eq!(sim.step(id(1), again(&first)), Vec::new());
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(3)));

    sim.deliver_all();
    assert_eq!(sim.node(2).log(), entries(&[1, 1, 2, 2]));
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(4)));
}

#[test]
fn follower_commits_only_entries_the_request_vouched_for() {
    // n2 still holds a stale (1, 3). A leader may send fewer entries than it
    // has, so a request can carry a leader_commit past what it covers.
    let mut sim = Sim::with_logs(3, |n| {
        let log = if n == id(2) {
            entries(&[1, 1, 1])
        } else {
            entries(&[1, 1, 2])
        };
        (hard(2, None), log)
    });

    let effects = sim.step(id(2), from(1, append(2, 1, log(1, 2), Vec::new(), 3)));
    assert_eq!(sim.node(2).commit_index(), idx(2));
    assert_eq!(applied(&effects), entries(&[1, 1]));
    assert_eq!(effects[2], send(1, append_reply(2, true, 2, 3)));

    // The rest arrives: the stale entry is replaced, then committed.
    let effects = sim.step(
        id(2),
        from(1, append(2, 1, log(1, 2), vec![entry(2, 3)], 3)),
    );
    assert_eq!(applied(&effects), vec![entry(2, 3)]);
    assert_eq!(sim.applied[&id(2)], entries(&[1, 1, 2]));
}

#[test]
fn leader_counts_its_own_entry_only_once_durable() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.manual_persist.insert(id(1));
    sim.propose(1, "a");

    // This node never sends an entry before its own copy is durable, so a
    // peer cannot really acknowledge it first; the commit rule must still
    // not rely on that.
    assert_eq!(
        sim.step(id(1), from(2, append_reply(1, true, 1, 1))),
        Vec::new()
    );
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(1)));
    assert_eq!(sim.node(1).commit_index(), LogIndex::ZERO);

    let effects = sim.complete_persist(1);
    assert_eq!(sim.node(1).commit_index(), idx(1));
    assert_eq!(applied(&effects), vec![proposed(1, 1, "a")]);
}

/// The situation of Figure 8: an entry of an earlier term stored on a
/// majority could still be overwritten by a later leader, so counting
/// replicas is not enough to commit it (§5.4.2).
#[test]
fn entry_from_an_earlier_term_commits_only_with_one_from_the_current_term() {
    // n1 led term 2 and appended (2, 2), which nobody else received.
    let mut sim = Sim::with_logs(3, |n| {
        let log = if n == id(1) {
            entries(&[1, 2])
        } else {
            entries(&[1])
        };
        (hard(2, None), log)
    });
    elect(&mut sim, 1);
    assert_eq!(sim.node(1).current_term(), term(3));

    // The new leader brought both followers up to date: (2, 2) is now on
    // every server, yet nobody commits it.
    for n in 1..=3 {
        assert_eq!(sim.node(n).log(), entries(&[1, 2]), "n{n}");
        assert_eq!(sim.node(n).commit_index(), LogIndex::ZERO, "n{n}");
        assert!(sim.applied[&id(n)].is_empty(), "n{n}");
    }
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(2)));
    assert_eq!(sim.node(1).match_index(id(3)), Some(idx(2)));
    sim.fire(1);
    sim.deliver_all();
    assert_eq!(sim.node(1).commit_index(), LogIndex::ZERO);

    // An entry of term 3 on a majority (n1 and n2) commits it and everything
    // before it, in order.
    sim.crash(3);
    sim.propose(1, "x");
    sim.deliver_all();
    let committed = vec![entry(1, 1), entry(2, 2), proposed(3, 3, "x")];
    assert_eq!(sim.node(1).commit_index(), idx(3));
    assert_eq!(sim.applied[&id(1)], committed);
    sim.fire(1);
    sim.deliver_all();
    assert_eq!(sim.applied[&id(2)], committed);
}

#[test]
fn leader_without_a_majority_never_commits() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);

    // n1 is cut off from both followers.
    sim.propose(1, "lost");
    for _ in 0..5 {
        sim.drop_traffic(1);
        sim.fire(1);
    }
    sim.drop_traffic(1);
    assert_eq!(sim.node(1).log(), [proposed(1, 1, "lost")]);
    assert_eq!(sim.node(1).commit_index(), LogIndex::ZERO);
    assert!(sim.applied[&id(1)].is_empty());

    // The majority side elects n2, which commits an entry of its own.
    sim.fire(2);
    deliver_all_without(&mut sim, 1);
    assert_eq!(sim.node(2).role(), Role::Leader);
    sim.propose(2, "kept");
    deliver_all_without(&mut sim, 1);
    assert_eq!(sim.node(2).commit_index(), idx(1));

    // Once the partition heals, n1 steps down and its uncommitted entry is
    // replaced by the committed one.
    sim.fire(2);
    sim.deliver_all();
    let kept = proposed(2, 1, "kept");
    let n1 = sim.node(1);
    assert_eq!(n1.role(), Role::Follower);
    assert_eq!(n1.current_term(), term(2));
    assert_eq!(n1.log(), std::slice::from_ref(&kept));
    assert_eq!(sim.disk_logs[&id(1)], std::slice::from_ref(&kept));
    for n in 1..=3 {
        assert_eq!(sim.applied[&id(n)], vec![kept.clone()], "n{n}");
    }
}

#[test]
fn commit_needs_a_majority_of_all_members() {
    let mut sim = Sim::new(5);
    elect(&mut sim, 1);
    sim.propose(1, "x");

    // The leader and one follower are two of five.
    sim.deliver_one(1, 2);
    sim.deliver_one(2, 1);
    assert_eq!(sim.node(1).match_index(id(2)), Some(idx(1)));
    assert_eq!(sim.node(1).commit_index(), LogIndex::ZERO);
    assert!(sim.applied[&id(1)].is_empty());

    // A third makes a majority.
    sim.deliver_one(1, 3);
    sim.deliver_one(3, 1);
    assert_eq!(sim.node(1).commit_index(), idx(1));
    assert_eq!(sim.applied[&id(1)], vec![proposed(1, 1, "x")]);
}

#[test]
fn committed_entries_are_applied_once_and_in_order() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    let commands = ["a", "b", "c", "d"];
    let expected: Vec<LogEntry> = commands
        .iter()
        .zip(1..)
        .map(|(c, i)| proposed(1, i, c))
        .collect();

    // Proposals interleaved with partial delivery, then repeated heartbeats
    // carrying the same leader_commit.
    for command in commands {
        sim.propose(1, command);
        sim.deliver_one(1, 2);
        sim.deliver_one(2, 1);
    }
    assert_eq!(sim.node(1).commit_index(), idx(4));
    for _ in 0..3 {
        sim.fire(1);
        sim.deliver_all();
    }
    for n in 1..=3 {
        assert_eq!(sim.node(n).commit_index(), idx(4), "n{n}");
        assert_eq!(sim.node(n).last_applied(), idx(4), "n{n}");
        assert_eq!(sim.applied[&id(n)], expected, "n{n}");
    }
}

#[test]
fn follower_acknowledges_entries_only_once_they_are_durable() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.manual_persist.insert(id(2));
    let a = proposed(1, 1, "a");

    sim.propose(1, "a");
    let request = sim.take_one(1, 2).message;
    let effects = sim.step(id(2), from(1, request.clone()));
    assert_eq!(effects.len(), 1);
    assert_eq!(
        log_write(&effects[0]),
        Some(&LogWrite {
            keep: LogIndex::ZERO,
            entries: vec![a.clone()],
        })
    );
    // A retransmission while the write is in flight is held as well.
    assert_eq!(sim.step(id(2), from(1, request)), Vec::new());
    assert!(sim.queue.iter().all(|e| e.from != id(2)));
    assert!(sim.disk_logs[&id(2)].is_empty());

    let effects = sim.complete_persist(2);
    assert_eq!(
        effects[..2],
        [
            send(1, append_reply(1, true, 1, 1)),
            send(1, append_reply(1, true, 1, 1)),
        ]
    );
    assert!(election_timer(&effects[2]));
    assert_eq!(effects.len(), 3);
    assert_eq!(sim.disk_logs[&id(2)], [a]);
}

#[test]
fn leader_sends_and_applies_only_what_is_durable() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.manual_persist.insert(id(1));
    let (a, b) = (proposed(1, 1, "a"), proposed(1, 2, "b"));

    // A new entry is written before anyone is asked to store it.
    let effects = sim.propose(1, "a");
    assert_eq!(effects.len(), 1);
    assert_eq!(
        log_write(&effects[0]),
        Some(&LogWrite {
            keep: LogIndex::ZERO,
            entries: vec![a.clone()],
        })
    );
    assert!(sim.queue.is_empty());
    let request_a = append(1, 1, LogId::ZERO, vec![a.clone()], 0);
    assert_eq!(
        sim.complete_persist(1),
        vec![send(2, request_a.clone()), send(3, request_a)]
    );

    // "a" commits while "b" is being written; applying it waits for that
    // write like every other effect.
    sim.deliver_one(1, 2);
    sim.propose(1, "b");
    sim.deliver_one(2, 1);
    assert_eq!(sim.node(1).commit_index(), idx(1));
    assert!(sim.applied[&id(1)].is_empty());
    let effects = sim.complete_persist(1);
    assert_eq!(applied(&effects), vec![a.clone()]);

    sim.manual_persist.clear();
    sim.deliver_all();
    assert_eq!(sim.node(1).commit_index(), idx(2));
    assert_eq!(sim.applied[&id(1)], vec![a, b]);
}

#[test]
fn single_server_commits_an_entry_once_it_is_durable() {
    let mut sim = Sim::new(1);
    sim.fire(1);
    assert_eq!(sim.node(1).role(), Role::Leader);
    sim.manual_persist.insert(id(1));

    let effects = sim.propose(1, "a");
    assert_eq!(effects.len(), 1);
    assert!(log_write(&effects[0]).is_some());
    // Our own copy is the majority, but only once it is on disk.
    assert_eq!(sim.node(1).commit_index(), LogIndex::ZERO);

    let effects = sim.complete_persist(1);
    assert_eq!(
        effects,
        vec![Effect::Apply {
            entry: proposed(1, 1, "a"),
        }]
    );
    assert_eq!(sim.node(1).commit_index(), idx(1));
}

#[test]
fn acknowledgement_of_an_entry_deleted_before_it_was_durable_is_never_sent() {
    // Five servers: n1 led term 1 and reached only n3; then n2 was elected
    // in term 2 by n2, n4 and n5, and its first entry reaches n3 too.
    let mut sim = Sim::new(5);
    sim.manual_persist.insert(id(3));

    let effects = sim.step(
        id(3),
        from(1, append(1, 1, LogId::ZERO, vec![entry(1, 1)], 0)),
    );
    assert_eq!(only_persist(&effects), Some(hard(1, None)));
    // Before that write lands, n2's entry replaces (1, 1) in memory.
    assert_eq!(
        sim.step(
            id(3),
            from(2, append(2, 2, LogId::ZERO, vec![entry(2, 1)], 0))
        ),
        Vec::new()
    );
    assert_eq!(sim.node(3).log(), [entry(2, 1)]);

    let effects = sim.complete_persist(3);
    assert_eq!(only_persist(&effects), Some(hard(2, None)));
    assert_eq!(
        log_write(&effects[0]),
        Some(&LogWrite {
            keep: LogIndex::ZERO,
            entries: vec![entry(2, 1)],
        })
    );

    // n1 was owed an acknowledgement of (1, 1), which will never be on disk
    // again; letting it out would let n1 count it toward a commit.
    let effects = sim.complete_persist(3);
    assert_eq!(effects[0], send(2, append_reply(2, true, 1, 1)));
    assert!(election_timer(&effects[1]));
    assert_eq!(effects.len(), 2);
    assert!(sim.queue.iter().all(|e| e.to != id(1)));
}

#[test]
fn failed_log_write_halts_the_follower_without_acknowledging() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.manual_persist.insert(id(2));

    sim.propose(1, "a");
    sim.deliver_one(1, 2);
    sim.fail_persist(2);
    assert!(sim.node(2).is_halted());
    assert!(sim.queue.iter().all(|e| e.from != id(2)));
    assert!(sim.disk_logs[&id(2)].is_empty());

    // Rebuilt from its empty disk, n2 catches up from the leader.
    sim.crash(2);
    sim.restart(2);
    sim.manual_persist.clear();
    sim.deliver_all();
    sim.fire(1);
    sim.deliver_all();
    assert_eq!(sim.node(2).log(), [proposed(1, 1, "a")]);
    assert_eq!(sim.applied[&id(2)], vec![proposed(1, 1, "a")]);
}

#[test]
fn restarted_follower_keeps_its_log_and_reapplies_from_the_start() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.propose(1, "a");
    sim.propose(1, "b");
    sim.deliver_all();
    sim.fire(1);
    sim.deliver_all();
    let committed = vec![proposed(1, 1, "a"), proposed(1, 2, "b")];
    assert_eq!(sim.applied[&id(3)], committed);

    // commitIndex and lastApplied are volatile; the log is not.
    sim.crash(3);
    sim.restart(3);
    let n3 = sim.node(3);
    assert_eq!(n3.log(), committed);
    assert_eq!(n3.commit_index(), LogIndex::ZERO);
    assert_eq!(n3.last_applied(), LogIndex::ZERO);

    sim.fire(1);
    sim.deliver_all();
    assert_eq!(sim.node(3).commit_index(), idx(2));
    assert_eq!(sim.applied[&id(3)], committed);
}

#[test]
fn only_the_leader_accepts_proposals() {
    let mut sim = Sim::new(3);
    let propose = |sim: &mut Sim, n: u64| {
        let node = sim.nodes.get_mut(&id(n)).unwrap();
        node.step(Event::Propose(b"x".to_vec()))
    };

    assert_eq!(propose(&mut sim, 2), Err(Error::NotLeader(None)));
    elect(&mut sim, 1);
    assert_eq!(propose(&mut sim, 2), Err(Error::NotLeader(Some(id(1)))));
    sim.fire(3);
    assert_eq!(sim.node(3).role(), Role::Candidate);
    assert_eq!(propose(&mut sim, 3), Err(Error::NotLeader(None)));
    for n in [2, 3] {
        assert!(sim.node(n).log().is_empty());
    }
}

#[test]
fn malformed_requests_and_contradictions_of_committed_entries_are_dropped() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.propose(1, "a");
    sim.deliver_all();
    sim.fire(1);
    sim.deliver_all();
    let a = proposed(1, 1, "a");
    assert_eq!(sim.node(2).commit_index(), idx(1));
    let token = sim.token(2);

    for request in [
        // A gap between prev_log_index and the first entry.
        append(1, 1, log(1, 1), vec![entry(1, 3)], 0),
        // An entry from a later term than the request.
        append(1, 1, log(1, 1), vec![entry(2, 2)], 0),
        // prev_log_index 0 with a non-zero term.
        heartbeat(1, 1, log(1, 0)),
        // Terms going backwards; dropped before its term is even adopted.
        append(3, 1, log(1, 1), vec![entry(3, 2), entry(2, 3)], 0),
    ] {
        assert_eq!(sim.step(id(2), from(1, request)), Vec::new());
    }
    assert_eq!(sim.token(2), token);
    assert_eq!(sim.node(2).current_term(), term(1));
    assert_eq!(sim.node(2).log(), std::slice::from_ref(&a));

    // A leader of a later term contradicting committed entry 1 cannot be a
    // correct one. Its term is adopted, but nothing is deleted or answered.
    let effects = sim.step(
        id(2),
        from(3, append(2, 3, LogId::ZERO, vec![entry(2, 1)], 0)),
    );
    assert!(effects.iter().all(|e| !matches!(e, Effect::Send { .. })));
    assert_eq!(sim.node(2).current_term(), term(2));
    assert_eq!(sim.node(2).log(), std::slice::from_ref(&a));
    assert_eq!(sim.disk_logs[&id(2)], [a]);
}

#[test]
fn recovered_logs_are_validated() {
    let new = |hard_state: HardState, log: Vec<LogEntry>| {
        let config = Config::new(id(1), [id(1), id(2), id(3)]).unwrap();
        Node::new(config, hard_state, log).map(|_| ())
    };

    let gap = vec![entry(1, 1), entry(1, 3)];
    assert_eq!(new(hard(2, None), gap), Err(Error::MalformedLog(idx(3))));
    let late_start = vec![entry(1, 2)];
    assert_eq!(
        new(hard(2, None), late_start),
        Err(Error::MalformedLog(idx(2)))
    );
    let zero_term = vec![entry(0, 1)];
    assert_eq!(
        new(hard(2, None), zero_term),
        Err(Error::MalformedLog(idx(1)))
    );
    assert_eq!(
        new(hard(2, None), entries(&[2, 1])),
        Err(Error::MalformedLog(idx(2)))
    );
    assert_eq!(
        new(hard(1, None), entries(&[1, 2])),
        Err(Error::LastLogTermAhead {
            last_log_term: term(2),
            current_term: term(1),
        })
    );
    assert_eq!(new(hard(2, None), entries(&[1, 2])), Ok(()));
}

/// Random interleavings of proposals, timeouts, delivery, reordering, loss,
/// duplication, crash/restart and, for odd seeds, slow and failing writes.
/// The simulator checks the safety properties after every step. Once the
/// faults stop, one more proposal must bring every server to the same log
/// and the same applied sequence.
#[test]
fn random_faults_never_break_log_safety_and_logs_converge() {
    for size in [3, 5] {
        for seed in 0..300 {
            let ctx = format!("size {size}, seed {seed}");
            let mut rng = Rng(seed);
            let mut sim = Sim::new(size);
            // Only real messages here, so commits must have a durable quorum.
            sim.check_commit_quorum = true;
            if seed % 2 == 1 {
                sim.manual_persist = sim.members.iter().copied().collect();
            }
            let mut proposals = 0;

            for _ in 0..600 {
                match rng.next() % 16 {
                    13..=15 if !sim.in_flight.is_empty() => {
                        let writing: Vec<_> = sim.in_flight.keys().copied().collect();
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
                    0 | 1 => {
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
                    2 | 10..=12 => {
                        let leaders = sim.leaders_up();
                        if !leaders.is_empty() {
                            let leader = leaders[rng.index(leaders.len())];
                            proposals += 1;
                            sim.propose(leader.get(), &format!("c{proposals}"));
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
            for attempt in 0..20 {
                if sim.agreed_leader().is_some() {
                    break;
                }
                // A current leader just sends heartbeats. Otherwise servers
                // take turns, since one with a stale log cannot win.
                let n = sim
                    .leaders_up()
                    .first()
                    .map_or(attempt % size + 1, |l| l.get());
                sim.fire(n);
                sim.deliver_all();
            }
            let leader = sim
                .agreed_leader()
                .unwrap_or_else(|| panic!("{ctx}: no leader after faults stopped"));

            sim.propose(leader.get(), "final");
            for _ in 0..3 {
                sim.fire(leader.get());
                sim.deliver_all();
            }
            let expected = sim.nodes[&leader].log().to_vec();
            assert_eq!(expected.last().unwrap().command, b"final", "{ctx}");
            // Nothing seen committed during the faults was lost.
            for (index, (entry, _)) in &sim.committed {
                assert_eq!(
                    expected.get(index.get() as usize - 1),
                    Some(entry),
                    "{ctx}: committed entry {index}"
                );
            }
            for &n in &sim.members {
                let node = &sim.nodes[&n];
                assert_eq!(node.log(), expected, "{ctx}: log of {n}");
                assert_eq!(
                    node.commit_index().get(),
                    expected.len() as u64,
                    "{ctx}: commit index of {n}"
                );
                assert_eq!(sim.applied[&n], expected, "{ctx}: applied by {n}");
            }
        }
    }
}

/// A leader replaced while its entries are still being written must not
/// release, once its new state is durable, requests of its old term that
/// carry entries that never reached its disk (review finding P1).
#[test]
fn deposed_leader_never_sends_entries_that_were_not_durable() {
    let mut sim = Sim::new(3);
    elect(&mut sim, 1);
    sim.manual_persist.insert(id(1));
    let (x, z) = (proposed(1, 1, "x"), entry(2, 1));

    // A (n1) proposes x, whose write is in flight, then y, not yet written.
    let effects = sim.propose(1, "x");
    assert_eq!(log_write(&effects[0]).unwrap().entries, vec![x]);
    assert_eq!(sim.propose(1, "y"), Vec::new());
    assert_eq!(sim.node(1).log().len(), 2);

    // B (n2) won term 2 and replaces [x, y] with z.
    let request = append(2, 2, LogId::ZERO, vec![z.clone()], 0);
    assert_eq!(sim.step(id(1), from(2, request)), Vec::new());
    assert_eq!(sim.node(1).role(), Role::Follower);
    assert_eq!(sim.node(1).log(), std::slice::from_ref(&z));

    // The write of [x] is acknowledged; z is written next.
    let effects = sim.complete_persist(1);
    assert_eq!(only_persist(&effects), Some(hard(2, None)));
    assert_eq!(
        log_write(&effects[0]),
        Some(&LogWrite {
            keep: LogIndex::ZERO,
            entries: vec![z.clone()],
        })
    );

    // Once [z] is acknowledged, only the answer to B comes out: none of A's
    // term-1 requests, which carried x and the never durable y.
    let effects = sim.complete_persist(1);
    assert_eq!(effects[0], send(2, append_reply(2, true, 1, 1)));
    assert!(election_timer(&effects[1]));
    assert_eq!(effects.len(), 2);
    assert_eq!(sim.disk_logs[&id(1)], [z]);
    assert!(sim.queue.iter().all(|e| e.from != id(1) || e.to == id(2)));
}

/// A follower rejects a delayed request of an earlier term in its own term,
/// which may be the term the same server leads again by then. That answer
/// is not about the current probe (review finding P2).
#[test]
fn rejection_of_an_older_terms_request_does_not_move_next_index_back() {
    let mut sim = Sim::with_logs(3, |_| (hard(1, None), entries(&[1])));
    elect(&mut sim, 1);
    assert_eq!(sim.node(1).current_term(), term(2));
    sim.fire(1);
    let old = sim.take_one(1, 2); // a heartbeat of term 2, prev_log = (1, 1)
    sim.deliver_all();

    // n1 restarts and leads again, in term 3.
    sim.crash(1);
    sim.restart(1);
    sim.fire(1);
    sim.deliver_one(1, 2);
    sim.deliver_one(2, 1);
    assert_eq!(sim.node(1).role(), Role::Leader);
    assert_eq!(sim.node(1).current_term(), term(3));
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(2)));
    assert_eq!(sim.node(1).match_index(id(2)), Some(LogIndex::ZERO));

    // The term-2 heartbeat reaches n2 late and is rejected in term 3.
    sim.deliver(old);
    let rejection = sim.take_one(2, 1);
    assert_eq!(rejection.message, reply_to(2, 3, false, 1, 1));
    assert_eq!(sim.step(id(1), again(&rejection)), Vec::new());
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(2)));

    // A responder in a higher term still deposes the leader, whatever
    // request it answers.
    sim.step(id(1), from(2, reply_to(2, 4, false, 1, 1)));
    assert_eq!(sim.node(1).role(), Role::Follower);
    assert_eq!(sim.node(1).current_term(), term(4));
}

/// The rules for accepting entries and for recovering a log are the same,
/// so nothing a node persists can stop it from restarting (review finding
/// P2, term 0).
#[test]
fn entry_with_term_zero_is_refused_and_persisted_logs_are_recoverable() {
    let mut sim = Sim::new(3);
    let token = sim.token(2);
    let zero = LogEntry {
        term: Term::ZERO,
        index: idx(1),
        command: b"z".to_vec(),
    };

    let request = append(1, 1, LogId::ZERO, vec![zero], 0);
    assert_eq!(sim.step(id(2), from(1, request)), Vec::new());
    assert!(sim.node(2).log().is_empty());
    assert!(sim.disk_logs[&id(2)].is_empty());
    assert_eq!(sim.node(2).current_term(), Term::ZERO);
    assert_eq!(sim.token(2), token);

    // A valid request is stored, and the stored log survives a restart
    // (every write in these tests is also rebuilt with `Node::new`).
    sim.step(
        id(2),
        from(1, append(1, 1, LogId::ZERO, entries(&[1, 1]), 0)),
    );
    sim.crash(2);
    sim.restart(2);
    assert_eq!(sim.node(2).log(), entries(&[1, 1]));
}

/// Indices from the network that cannot be positions in the log, such as
/// 2^32 + 1 on a 32-bit host or `u64::MAX` anywhere, are past its end; they
/// never wrap and never overflow (review finding P3).
#[test]
fn indices_too_large_for_the_log_are_past_its_end_and_never_overflow() {
    let mut sim = Sim::with_logs(3, |_| (hard(1, None), entries(&[1])));

    for huge in [(1 << 32) + 1, u64::MAX] {
        let effects = sim.step(id(2), from(1, append(1, 1, log(1, huge), Vec::new(), huge)));
        assert_eq!(effects[0], send(1, append_reply(1, false, huge, 1)));
        assert_eq!(effects.len(), 2);
        assert_eq!(sim.node(2).log(), entries(&[1]));
        assert_eq!(sim.node(2).commit_index(), LogIndex::ZERO);
    }
    // No entry can follow index u64::MAX.
    let beyond = LogEntry {
        term: term(1),
        index: LogIndex::ZERO,
        command: Vec::new(),
    };
    let request = append(1, 1, log(1, u64::MAX), vec![beyond], 0);
    assert_eq!(sim.step(id(2), from(1, request)), Vec::new());
    assert_eq!(sim.node(2).log(), entries(&[1]));

    // A leader ignores answers whose indices are out of range.
    elect(&mut sim, 1);
    let term = sim.node(1).current_term().get();
    assert_eq!(sim.node(1).next_index(id(2)), Some(idx(2)));
    for reply in [
        reply_to(term, term, false, u64::MAX, 1),
        reply_to(term, term, false, 1, u64::MAX),
        reply_to(term, term, true, u64::MAX, u64::MAX),
    ] {
        assert_eq!(sim.step(id(1), from(2, reply)), Vec::new());
        assert_eq!(sim.node(1).next_index(id(2)), Some(idx(2)));
        assert_eq!(sim.node(1).match_index(id(2)), Some(idx(1)));
    }
}
