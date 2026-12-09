//! Fault-injection runs (v0.3): seeded, bounded schedules of message loss,
//! duplication, delay and reordering, partitions, crashes before and after a
//! write, failing writes and stale timers and write outcomes, with every
//! Figure 3 property checked after each step by the simulator in `common`.
//!
//! A failing run reports its seed (or, for a scripted scenario, its test),
//! step, fault and the end of its trace. Replay a seeded run with
//!
//! ```text
//! RAFT_SEED=<seed> RAFT_SIZE=<size> cargo test -p raft-core --test faults replay -- --nocapture
//! ```

mod common;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use common::*;
use raft_core::{Effect, Event, LogId, Role, Term};

use Fault::*;

/// Every seed of the sweep, for both cluster sizes, keeps every safety
/// property and converges once the faults stop; together the runs exercise
/// every kind of fault.
#[test]
fn random_faults_and_partitions_never_break_safety_and_the_cluster_recovers() {
    let mut totals: BTreeMap<&str, u64> = BTreeMap::new();
    for size in [3, 5] {
        for seed in 0..100 {
            let mut chaos = Chaos::new(size, seed);
            chaos.run(CHAOS_STEPS);
            // Only faults of the random phase count as evidence.
            for (kind, count) in &chaos.sim.faults {
                *totals.entry(kind).or_insert(0) += count;
            }
            chaos.settle();
        }
    }
    println!("faults applied: {totals:?}");
    for kind in FAULT_KINDS {
        assert!(
            totals.get(kind).copied().unwrap_or(0) > 0,
            "fault {kind} never took effect: {totals:?}"
        );
    }
}

#[test]
fn the_same_seed_replays_the_same_trace() {
    let run = |seed| {
        let mut chaos = Chaos::new(5, seed);
        chaos.run(CHAOS_STEPS);
        chaos.settle();
        (chaos.sim.trace, chaos.sim.faults)
    };
    let (trace, faults) = run(42);
    assert!(trace.len() > CHAOS_STEPS / 2, "{} steps", trace.len());
    assert_eq!(run(42), (trace.clone(), faults));
    assert_ne!(run(43).0, trace);
}

/// Runs one seed (`RAFT_SEED`, default 0) on `RAFT_SIZE` servers (default
/// 5) and prints its trace; run with `--nocapture` to see it.
#[test]
fn replay() {
    let var = |name, default| {
        std::env::var(name).map_or(default, |v: String| {
            v.parse()
                .unwrap_or_else(|_| panic!("{name} must be a number"))
        })
    };
    let mut chaos = Chaos::new(var("RAFT_SIZE", 5), var("RAFT_SEED", 0));
    chaos.run(CHAOS_STEPS);
    chaos.settle();
    for line in &chaos.sim.trace {
        println!("{line}");
    }
    println!("faults applied: {:?}", chaos.sim.faults);
}

#[test]
fn a_failure_reports_its_seed_step_fault_and_trace() {
    let mut chaos = Chaos::new(3, 7);
    chaos.run(20);
    let steps = chaos.sim.trace.len();
    // Restarting a server that is running is not a valid step.
    let up = chaos
        .sim
        .members
        .iter()
        .find(|n| !chaos.sim.down.contains(n));
    let n = up.unwrap().get();
    let payload = catch_unwind(AssertUnwindSafe(|| chaos.apply(Restart(n)))).unwrap_err();
    let message = payload.downcast_ref::<String>().unwrap();
    for expected in [
        format!("seed 7, size 3, step {steps}, fault Restart({n})"),
        "replay: RAFT_SEED=7 RAFT_SIZE=3".to_string(),
        chaos.sim.trace.last().unwrap().clone(),
    ] {
        assert!(
            message.contains(&expected),
            "{expected:?} missing in:\n{message}"
        );
    }
}

/// The leader of term 1 is cut off with one follower; the majority side
/// elects a new leader and commits without them, one of its servers crashes
/// with a write in flight and restarts from disk, and after the network
/// heals the old leader's uncommitted entry gives way and every server
/// converges.
#[test]
fn partition_reelection_restart_and_progress_after_heal() {
    let mut c = Chaos::scripted(5, "partition_reelection_restart_and_progress_after_heal");
    let commit = |c: &Chaos, n: u64| c.sim.node(n).commit_index().get();

    c.apply(Timeout(1));
    c.drain();
    assert_eq!(c.sim.agreed_leader(), Some(id(1)));
    c.apply(Propose(1));
    c.drain();
    c.apply(Timeout(1));
    c.drain();
    assert!((1..=5).all(|n| commit(&c, n) == 1));

    // The leader and n2 are the minority: n2 stores the next entry, but it
    // cannot commit.
    c.apply(Partition(vec![1, 2]));
    c.apply(Propose(1));
    c.drain();
    c.apply(Timeout(1));
    c.drain();
    assert_eq!(c.sim.node(2).log().len(), 2);
    assert_eq!(commit(&c, 1), 1);

    // The majority elects n3 in term 2 and commits without the minority.
    c.apply(Timeout(3));
    c.drain();
    assert_eq!(c.sim.node(3).role(), Role::Leader);
    assert_eq!(c.sim.node(3).current_term(), term(2));
    assert_eq!(
        c.sim.node(1).role(),
        Role::Leader,
        "n1 has not heard of term 2"
    );
    c.apply(Propose(3));
    c.drain();
    c.apply(Timeout(3));
    c.drain();
    assert!([3, 4, 5].iter().all(|&n| commit(&c, n) == 2));
    c.apply(StaleTimer(3));

    // n4 crashes before its next write lands. n3 and n5 are not a majority.
    c.sim.manual_persist.insert(id(4));
    c.apply(Propose(3));
    c.drain();
    assert!(c.sim.in_flight.contains_key(&id(4)));
    c.apply(Crash(4));
    c.apply(Timeout(3));
    c.drain();
    assert_eq!(commit(&c, 3), 2);

    // It restarts from what reached its disk; the outcome of the lost
    // write is fenced and the entry it carried is sent again.
    c.sim.manual_persist.clear();
    c.apply(Restart(4));
    assert_eq!(c.sim.node(4).log().len(), 2);
    let lost = c
        .sim
        .stale
        .iter()
        .position(|(n, _, e)| *n == id(4) && matches!(e, Event::Persisted(_)))
        .unwrap();
    c.apply(Fenced(lost));
    c.apply(Timeout(3));
    c.drain();
    assert_eq!(commit(&c, 3), 3);

    // The network heals: n1 steps down and its entry of term 1 is replaced.
    c.apply(Heal);
    c.apply(Timeout(3));
    c.drain();
    assert_eq!(c.sim.agreed_leader(), Some(id(3)));
    c.apply(Propose(3));
    for _ in 0..2 {
        c.apply(Timeout(3));
        c.drain();
    }
    let expected = c.sim.node(3).log().to_vec();
    assert_eq!(expected.len(), 4);
    assert_eq!(expected[1].term, term(2));
    for n in 1..=5 {
        assert_eq!(c.sim.node(n).log(), expected, "log of n{n}");
        assert_eq!(commit(&c, n), 4, "commit index of n{n}");
        assert_eq!(c.sim.applied[&id(n)], expected, "applied by n{n}");
    }
    // Leaders of terms 1 and 2 are both in the history checked for
    // Leader Completeness, as elected.
    assert_eq!(
        c.sim.elected_logs.keys().copied().collect::<Vec<Term>>(),
        [term(1), term(2)]
    );

    let f = &c.sim.faults;
    assert!(f["partition_drop"] > 0, "{f:?}");
    for kind in ["partition", "heal", "crash_before_persist", "restart"] {
        assert_eq!(f[kind], 1, "{kind}: {f:?}");
    }
    // n4 was running again when its old write outcome was fenced.
    for kind in ["stale_timer", "fenced_event", "fenced"] {
        assert_eq!(f[kind], 1, "{kind}: {f:?}");
    }
    // Every message went out oldest first, once.
    for kind in ["duplicate", "reorder"] {
        assert_eq!(f.get(kind), None, "{kind}: {f:?}");
    }
}

/// Figure 8, one term later: an entry of an earlier term that the leader of
/// term 3 has replicated to a majority must not count as committed, since a
/// server holding a later-term entry can still win term 4 and replace it.
/// Leader Completeness is checked against the history of leaders, so had
/// the leader of term 3 committed it, the leader of term 4 would fail it.
#[test]
fn figure_8_entry_of_an_earlier_term_is_not_committed_by_counting_replicas() {
    let mut c = Chaos::scripted(
        5,
        "figure_8_entry_of_an_earlier_term_is_not_committed_by_counting_replicas",
    );
    let last_term = |c: &Chaos, n: u64| c.sim.node(n).last_log().term;

    // n1 leads term 1 and stores an entry on n2 only, then crashes.
    c.apply(Timeout(1));
    c.drain();
    c.apply(Partition(vec![1, 2]));
    c.apply(Propose(1));
    c.drain();
    c.apply(Crash(1));
    c.apply(Heal);

    // n5 wins term 2 with n3 and n4, stores an entry only itself, crashes.
    c.apply(Timeout(5));
    c.drain();
    assert_eq!(c.sim.node(5).role(), Role::Leader);
    c.apply(Partition(vec![5]));
    c.apply(Propose(5));
    c.drain();
    c.apply(Crash(5));
    c.apply(Heal);

    // n1 restarts and wins term 3 (n3 and n4 voted in term 2 already), and
    // copies its term 1 entry to a majority.
    c.apply(Restart(1));
    c.apply(Timeout(1));
    c.drain();
    c.apply(Timeout(1));
    c.drain();
    assert_eq!(c.sim.agreed_leader(), Some(id(1)));
    assert_eq!(c.sim.node(1).current_term(), term(3));
    c.apply(Timeout(1));
    c.drain();
    assert!((1..=4).all(|n| last_term(&c, n) == term(1)));
    assert_eq!(c.sim.node(1).commit_index().get(), 0);
    c.apply(Crash(1));

    // n5 wins term 4 with its term 2 entry and replaces the term 1 entry.
    c.apply(Restart(5));
    c.apply(Timeout(5));
    c.drain();
    c.apply(Timeout(5));
    c.drain();
    assert_eq!(c.sim.agreed_leader(), Some(id(5)));
    assert_eq!(c.sim.node(5).current_term(), term(4));
    c.apply(Restart(1));
    c.apply(Propose(5));
    for _ in 0..2 {
        c.apply(Timeout(5));
        c.drain();
    }
    for n in 1..=5 {
        let log = c.sim.node(n).log();
        assert_eq!(
            log.iter().map(|e| e.term).collect::<Vec<_>>(),
            [term(2), term(4)]
        );
        assert_eq!(c.sim.node(n).commit_index().get(), 2, "n{n}");
    }
}

/// A follower crashes while the write holding a new entry is in flight.
/// Restarted, it holds that entry exactly when the write landed first, and
/// in both cases rejoins and converges.
#[test]
fn crash_before_and_after_a_write_restarts_from_the_last_durable_state() {
    for landed in [false, true] {
        let mut c = Chaos::scripted(
            3,
            "crash_before_and_after_a_write_restarts_from_the_last_durable_state",
        );
        c.apply(Timeout(1));
        c.drain();
        c.apply(Propose(1));
        c.drain();

        c.sim.manual_persist.insert(id(2));
        c.apply(Propose(1));
        c.drain();
        assert!(c.sim.in_flight.contains_key(&id(2)));
        assert_eq!(c.sim.disk_logs[&id(2)].len(), 1);
        c.apply(if landed {
            CrashAfterPersist(2)
        } else {
            Crash(2)
        });
        assert_eq!(c.sim.disk_logs[&id(2)].len(), 1 + landed as usize);

        c.sim.manual_persist.clear();
        c.apply(Restart(2));
        assert_eq!(c.sim.node(2).log(), c.sim.disk_logs[&id(2)]);
        assert_eq!(c.sim.node(2).hard_state(), c.sim.persisted[&id(2)]);
        assert_eq!(
            c.sim.node(2).commit_index().get(),
            0,
            "commitIndex is volatile"
        );
        let outcome = c
            .sim
            .stale
            .iter()
            .position(|(n, _, e)| *n == id(2) && matches!(e, Event::Persisted(_)))
            .unwrap();
        c.apply(Fenced(outcome));

        c.settle();
        let f = &c.sim.faults;
        let expected = |kind| f.get(kind).copied().unwrap_or(0);
        assert_eq!(
            expected("crash_before_persist"),
            u64::from(!landed),
            "{f:?}"
        );
        assert_eq!(expected("crash_after_persist"), u64::from(landed), "{f:?}");
        assert_eq!(expected("fenced"), 1, "{f:?}");
    }
}

/// Runs `fault`, which must fail a check, and returns the report.
fn failure(c: &mut Chaos, fault: Fault) -> String {
    let payload =
        catch_unwind(AssertUnwindSafe(|| c.apply(fault.clone()))).expect_err("no check failed");
    payload.downcast_ref::<String>().unwrap().clone()
}

fn assert_reports(report: &str, expected: &[&str]) {
    for part in expected {
        assert!(report.contains(part), "{part:?} missing in:\n{report}");
    }
}

/// Three servers that have all applied one entry, proposed by n1 in term
/// 1. `pad` idle steps first change the proposal's command.
fn applied_everywhere(test: &'static str, pad: usize) -> Chaos {
    let mut c = Chaos::scripted(3, test);
    for _ in 0..pad {
        c.apply(Heal);
    }
    c.apply(Timeout(1));
    c.drain();
    c.apply(Propose(1));
    c.drain();
    c.apply(Timeout(1));
    c.drain();
    for n in 1..=3 {
        assert_eq!(c.sim.applied[&id(n)].len(), 1, "n{n}");
    }
    c
}

// The negative regressions below corrupt the simulated state through the
// test's access to it, then check which step reports it.

/// A crash step runs the checks: a disk that lost an applied entry fails
/// there.
#[test]
fn applied_entry_missing_from_disk_is_caught_at_the_crash() {
    let mut c = applied_everywhere("applied_entry_missing_from_disk_is_caught_at_the_crash", 0);
    c.sim.disk_logs.get_mut(&id(2)).unwrap().clear();
    let report = failure(&mut c, Crash(2));
    assert_reports(
        &report,
        &[
            "manual scenario applied_entry_missing_from_disk_is_caught_at_the_crash",
            "fault Crash(2)",
            "n2: applied entry i1 is not on its disk",
            "--test faults applied_entry_missing_from_disk_is_caught_at_the_crash -- --exact",
        ],
    );
    assert!(!report.contains("RAFT_SEED"), "{report}");
}

/// So does a failed write.
#[test]
fn applied_entry_missing_from_disk_is_caught_at_a_failed_write() {
    let mut c = applied_everywhere(
        "applied_entry_missing_from_disk_is_caught_at_a_failed_write",
        0,
    );
    c.sim.manual_persist.insert(id(2));
    c.apply(Propose(1));
    c.drain();
    assert!(c.sim.in_flight.contains_key(&id(2)));
    c.sim.disk_logs.get_mut(&id(2)).unwrap().clear();
    let report = failure(&mut c, PersistFail(2));
    assert_reports(
        &report,
        &[
            "fault PersistFail(2)",
            "n2: applied entry i1 is not on its disk",
        ],
    );
}

/// n2's committed entry is replaced by a different one at the same index
/// and term while its commit index stays at 1.
#[test]
fn committed_prefix_change_is_caught_while_the_commit_index_stays() {
    const TEST: &str = "committed_prefix_change_is_caught_while_the_commit_index_stays";
    let mut c = applied_everywhere(TEST, 0);
    let forked = applied_everywhere(TEST, 1).sim.nodes[&id(2)].clone();
    let node = c.sim.node(2);
    assert_eq!(forked.commit_index(), node.commit_index());
    assert_eq!(forked.log()[0].term, node.log()[0].term);
    assert_ne!(forked.log(), node.log());
    c.sim.nodes.insert(id(2), forked);
    let report = failure(&mut c, Heal);
    assert_reports(
        &report,
        &[
            "fault Heal",
            "n2: committed prefix changed at commit index 1",
        ],
    );
}

/// A leader whose peers are down takes a forged acknowledgement as a
/// majority and commits; the entry is on its disk alone.
#[test]
fn isolated_leader_committing_without_a_durable_quorum_is_caught() {
    let mut c = Chaos::scripted(
        3,
        "isolated_leader_committing_without_a_durable_quorum_is_caught",
    );
    c.apply(Timeout(1));
    c.drain();
    c.apply(Crash(2));
    c.apply(Crash(3));
    c.apply(Propose(1));
    c.drain();
    assert_eq!(c.sim.node(1).commit_index().get(), 0);
    c.sim.forge(2, 1, reply_to(1, 1, true, 1, 1));
    let report = failure(&mut c, Deliver);
    assert_reports(
        &report,
        &[
            "fault Deliver",
            "n1: committed i1 in t1 while it is on 1 of 3 disks",
        ],
    );
}

/// n3 wins term 2 with a forged vote and a log without n1's entry, then
/// crashes. Only afterwards does n1, still leading term 1, receive a late
/// acknowledgement and commit that entry on a real majority. Its absence
/// from n3's log at election is caught though n3 no longer runs.
#[test]
fn entry_seen_committed_after_a_later_leader_was_elected_without_it_is_caught() {
    let mut c = Chaos::scripted(
        3,
        "entry_seen_committed_after_a_later_leader_was_elected_without_it_is_caught",
    );
    let position = |c: &Chaos, from: u64, to: u64| {
        c.sim
            .queue
            .iter()
            .position(|e| e.from == id(from) && e.to == id(to))
            .unwrap()
    };
    c.apply(Timeout(1));
    c.drain();
    c.apply(Propose(1));
    c.apply(Drop(position(&c, 1, 3)));
    c.apply(Deliver);
    // n2's acknowledgement waits; n3's requests for votes are lost.
    c.apply(Timeout(3));
    c.apply(Drop(position(&c, 3, 1)));
    c.apply(Drop(position(&c, 3, 2)));
    c.sim.forge(2, 3, vote(2, true));
    c.apply(Reorder(position(&c, 2, 3)));
    assert_eq!(c.sim.node(3).role(), Role::Leader);
    assert!(c.sim.node(3).log().is_empty());
    // After its election n3's log grows, so its latest log is no longer the
    // one it was elected with.
    c.apply(Propose(3));
    assert_eq!(c.sim.node(3).log().len(), 1);
    c.apply(Crash(3));
    assert_eq!(c.sim.elected_logs[&term(2)].1, []);
    assert_eq!(c.sim.leader_logs[&term(2)].1, c.sim.node(3).log());
    // Even a latest log that held n1's entry would not hide that n3 lacked
    // it when elected: the check reads only the election-time copy.
    let x = c.sim.node(1).log()[0].clone();
    c.sim.leader_logs.get_mut(&term(2)).unwrap().1 = vec![x];

    assert_eq!(position(&c, 2, 1), 0);
    let report = failure(&mut c, Deliver);
    assert_reports(
        &report,
        &[
            "fault Deliver",
            "n3 was elected leader of t2 without entry i1 committed in t1",
        ],
    );
    assert_eq!(c.sim.node(1).commit_index().get(), 1);
}

/// After a restart the new incarnation reuses the old one's timer and
/// write tokens. The host fences the old incarnation's timeout and write
/// outcome, which change nothing; the same tokens from the running
/// incarnation take effect.
#[test]
fn same_tokens_of_an_earlier_incarnation_are_fenced_and_current_ones_act() {
    let mut c = Chaos::scripted(
        3,
        "same_tokens_of_an_earlier_incarnation_are_fenced_and_current_ones_act",
    );
    c.sim.manual_persist.insert(id(2));
    let old_timer = c.sim.token(2);
    c.apply(Timeout(2));
    let old_write = c.sim.in_flight[&id(2)].0;
    c.apply(Crash(2));
    c.apply(Restart(2));
    let stale = |c: &Chaos, event: Event| {
        c.sim
            .stale
            .iter()
            .position(|(n, _, e)| *n == id(2) && *e == event)
            .unwrap()
    };

    assert_eq!(c.sim.token(2), old_timer);
    let before = c.sim.observable(id(2));
    c.apply(Fenced(stale(&c, Event::Timeout(old_timer))));
    assert_eq!(c.sim.observable(id(2)), before);
    assert_eq!(c.sim.node(2).current_term(), term(0));
    assert_eq!(c.sim.faults["fenced"], 1);

    c.apply(Timeout(2));
    assert_eq!(c.sim.node(2).current_term(), term(1));
    assert_eq!(c.sim.in_flight[&id(2)].0, old_write);
    let before = c.sim.observable(id(2));
    c.apply(Fenced(stale(&c, Event::Persisted(old_write))));
    assert_eq!(c.sim.observable(id(2)), before);
    assert!(c.sim.in_flight.contains_key(&id(2)));
    assert_eq!(c.sim.faults["fenced"], 2);

    let queued = c.sim.queue.len();
    c.apply(PersistOk(2));
    assert_eq!(c.sim.node(2).durable_hard_state(), hard(1, Some(2)));
    assert_eq!(c.sim.queue.len(), queued + 2, "the vote requests went out");
}

/// n1 has two requests queued for each follower, oldest first.
fn two_requests_each(test: &'static str) -> Chaos {
    let mut c = Chaos::scripted(3, test);
    c.apply(Timeout(1));
    c.drain();
    c.apply(Propose(1));
    c.apply(Propose(1));
    let to: Vec<u64> = c.sim.queue.iter().map(|e| e.to.get()).collect();
    assert_eq!(to, [2, 3, 2, 3]);
    c
}

fn count(c: &Chaos, kind: &str) -> u64 {
    c.sim.faults.get(kind).copied().unwrap_or(0)
}

/// n1's second request to n2 (B) goes ahead of its first (A). Only if A is
/// then delivered too did n2 process them out of order; if A is lost there
/// was no inversion. Neither case is a duplicate.
#[test]
fn reorder_counts_only_an_earlier_message_delivered_after_a_later_one() {
    for deliver_a in [false, true] {
        let mut c =
            two_requests_each("reorder_counts_only_an_earlier_message_delivered_after_a_later_one");
        c.apply(Reorder(2));
        assert_eq!((count(&c, "reorder_step"), count(&c, "reorder")), (1, 0));
        let a = &c.sim.queue[0];
        assert_eq!((a.from, a.to), (id(1), id(2)));
        c.apply(if deliver_a { Deliver } else { Drop(0) });
        let expected = u64::from(deliver_a);
        assert_eq!(count(&c, "reorder"), expected, "deliver A: {deliver_a}");
        c.drain();
        assert_eq!(count(&c, "reorder"), expected, "deliver A: {deliver_a}");
        assert_eq!(count(&c, "duplicate"), 0, "deliver A: {deliver_a}");
    }
}

/// `duplicate` counts a message processed a second time and `fenced` an
/// event dropped while a newer incarnation runs; the steps alone count
/// nothing.
#[test]
fn duplicate_and_fencing_counters_count_only_what_took_effect() {
    let mut c = Chaos::scripted(
        3,
        "duplicate_and_fencing_counters_count_only_what_took_effect",
    );
    c.apply(Timeout(1));
    c.drain();
    c.apply(Propose(1));

    // A copy whose original is lost is delivered once.
    c.apply(Duplicate(0));
    c.apply(Drop(0));
    c.drain();
    assert_eq!(
        (count(&c, "duplicate_queued"), count(&c, "duplicate")),
        (1, 0)
    );
    c.apply(Timeout(1));
    c.apply(Duplicate(0));
    c.drain();
    assert_eq!(
        (count(&c, "duplicate_queued"), count(&c, "duplicate")),
        (2, 1)
    );

    // An old event for a server that is down is not fenced: nothing runs.
    c.apply(Crash(3));
    let of_n3 = |c: &Chaos| c.sim.stale.iter().position(|(n, ..)| *n == id(3)).unwrap();
    c.apply(Fenced(of_n3(&c)));
    assert_eq!((count(&c, "fenced_event"), count(&c, "fenced")), (1, 0));
    c.apply(Restart(3));
    c.apply(Fenced(of_n3(&c)));
    assert_eq!((count(&c, "fenced_event"), count(&c, "fenced")), (2, 1));
}

/// n1 leads term 1 and stores entry 1; its requests to n2 are lost and, if
/// `on_n3`, n3 stores the entry too. Then n2 gets the entry in a forged
/// request with a leader commit of 1, which commits it on n2 at once, before
/// n2's own write of it lands. Returns the cluster and that delivery.
fn commit_on_arrival(test: &'static str, on_n3: bool) -> (Chaos, Fault) {
    let mut c = Chaos::scripted(3, test);
    c.apply(Timeout(1));
    c.drain();
    c.apply(Propose(1));
    c.apply(Drop(0));
    c.apply(if on_n3 { Deliver } else { Drop(0) });
    let x = c.sim.node(1).log()[0].clone();
    c.sim.forge(1, 2, append(1, 1, LogId::ZERO, vec![x], 1));
    let forged = c.sim.queue.len() - 1;
    (
        c,
        if forged == 0 {
            Deliver
        } else {
            Reorder(forged)
        },
    )
}

/// The entry is durable on n1 alone when n2 commits it. Checked after n2's
/// write lands, it would be on two disks and pass.
#[test]
fn follower_commit_without_a_durable_quorum_is_caught_before_its_write_lands() {
    let (mut c, deliver) = commit_on_arrival(
        "follower_commit_without_a_durable_quorum_is_caught_before_its_write_lands",
        false,
    );
    let report = failure(&mut c, deliver);
    assert_reports(
        &report,
        &[
            "fault Deliver",
            "n2: committed i1 in t1 while it is on 1 of 3 disks",
        ],
    );
    assert_eq!(c.sim.node(2).commit_index().get(), 1);
    assert!(
        c.sim.disk_logs[&id(2)].is_empty(),
        "n2's write had not landed"
    );
}

/// The same request once the entry is durable on n1 and n3 passes.
#[test]
fn follower_commit_of_an_entry_on_a_durable_majority_passes() {
    let (mut c, deliver) = commit_on_arrival(
        "follower_commit_of_an_entry_on_a_durable_majority_passes",
        true,
    );
    assert_eq!(c.sim.disk_logs[&id(3)].len(), 1);
    c.apply(deliver);
    // The checker saw n2's commit and recorded the entry as committed.
    assert_eq!(c.sim.commit_prefix[&id(2)].len(), 1);
    assert_eq!(c.sim.committed.len(), 1);
    assert_eq!(c.sim.applied[&id(2)].len(), 1);
}

/// n2 learns from a heartbeat that both of n1's entries are committed; its
/// host carries out the resulting batch, with or without its last `Apply`.
/// The lost `Apply` is reported at the end of that batch, while n2 still
/// runs.
#[test]
fn apply_lost_from_a_batch_is_caught_at_the_end_of_the_batch() {
    for lose_last in [false, true] {
        let mut c = two_requests_each("apply_lost_from_a_batch_is_caught_at_the_end_of_the_batch");
        c.drain();
        let applied_before = c.sim.applied[&id(2)].len();
        assert!(applied_before < 2);
        c.apply(Timeout(1));
        let heartbeat = c.sim.take_one(1, 2);
        let event = Event::Message {
            from: heartbeat.from,
            message: heartbeat.message,
        };
        let mut effects = c.sim.nodes.get_mut(&id(2)).unwrap().step(event).unwrap();
        let applies: Vec<usize> = (0..effects.len())
            .filter(|&i| matches!(effects[i], Effect::Apply { .. }))
            .collect();
        assert_eq!(applies.len(), 2 - applied_before);
        assert_eq!(c.sim.node(2).last_applied().get(), 2);
        if lose_last {
            effects.remove(*applies.last().unwrap());
        }
        let result = catch_unwind(AssertUnwindSafe(|| c.sim.apply(id(2), effects)));
        assert!(!c.sim.down.contains(&id(2)));
        if lose_last {
            let payload = result.expect_err("the lost Apply was not noticed");
            let report = payload.downcast_ref::<String>().unwrap();
            assert_reports(
                report,
                &[
                    "n2: the host applied fewer or more entries than lastApplied i2",
                    "left: 1",
                    "right: 2",
                ],
            );
        } else {
            result.unwrap();
            assert_eq!(c.sim.applied[&id(2)].len(), 2);
        }
    }
}
