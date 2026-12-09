//! Fault-injection runs (v0.3): seeded, bounded schedules of message loss,
//! duplication, delay and reordering, partitions, crashes before and after a
//! write, failing writes and stale timers and write outcomes, with every
//! Figure 3 property checked after each step by the simulator in `common`.
//!
//! A failing run reports its seed, step, fault and the end of its trace.
//! Replay it with
//!
//! ```text
//! RAFT_SEED=<seed> RAFT_SIZE=<size> cargo test -p raft-core --test faults replay -- --nocapture
//! ```

mod common;

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use common::*;
use raft_core::{Event, Role, Term};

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
    let mut c = Chaos::new(5, 0);
    c.sim.manual_persist.clear();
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
    // Leader Completeness.
    assert_eq!(
        c.sim.leader_logs.keys().copied().collect::<Vec<Term>>(),
        [term(1), term(2)]
    );

    let f = &c.sim.faults;
    assert!(f["partition_drop"] > 0, "{f:?}");
    for kind in ["partition", "heal", "crash_before_persist", "restart"] {
        assert_eq!(f[kind], 1, "{kind}: {f:?}");
    }
    for kind in ["stale_timer", "fenced_event", "fenced"] {
        assert_eq!(f[kind], 1, "{kind}: {f:?}");
    }
}

/// Figure 8, one term later: an entry of an earlier term that the leader of
/// term 3 has replicated to a majority must not count as committed, since a
/// server holding a later-term entry can still win term 4 and replace it.
/// Leader Completeness is checked against the history of leaders, so had
/// the leader of term 3 committed it, the leader of term 4 would fail it.
#[test]
fn figure_8_entry_of_an_earlier_term_is_not_committed_by_counting_replicas() {
    let mut c = Chaos::new(5, 0);
    c.sim.manual_persist.clear();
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
        let mut c = Chaos::new(3, 0);
        c.sim.manual_persist.clear();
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
