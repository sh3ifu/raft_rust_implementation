//! Deterministic scenario tests for leader election (§5.1–5.2, with the
//! §5.4.1 voting restriction).
//!
//! The tests play the host's role with the small in-process simulator in
//! `common`, which checks Election Safety, one vote per term, the shape of
//! every effect batch and the durability contract after every step. In the
//! `randomized_timeouts_*` tests timers fire from a seeded virtual clock;
//! elsewhere the test fires them by hand. Servers that recover a log ending
//! in a given entry get one whose earlier entries share that entry's term.

mod common;

use std::collections::BTreeMap;

use common::*;
use raft_core::{Effect, Error, Event, LogId, NodeId, Role, TimerKind, TimerToken};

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
    assert_eq!(effects, vec![send(1, reply_to(2, 3, false, 0, 0))]);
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
