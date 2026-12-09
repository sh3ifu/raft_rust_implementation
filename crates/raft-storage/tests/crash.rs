//! Real process crashes. The tests re-run this test binary as a child that
//! drives node `n1` through its storage and dies abruptly: `abort` at a
//! chosen point of a chosen write, or `SIGKILL` at an arbitrary moment.
//! The child records every effect it releases (each response with all its
//! fields, applied entries, timer armings) to a `sent` file before going
//! on, as a real server would send them, and the parent compares that
//! sequence line by line with what the scenario must release. Right before an
//! abort it prints a `CRASH-AT` marker naming the point, so the parent can
//! check the child died where it was asked to, and of the expected signal.
//! The parent then recovers the directory and checks it. Unix only, like
//! the storage itself.

#![cfg(unix)]

mod common;

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use common::*;
use raft_core::{Effect, Message, Node};
use raft_storage::{DiskStorage, Stage};

const DIR: &str = "RAFT_CRASH_DIR";
const MODE: &str = "RAFT_CRASH_MODE";
/// Writes that keep appending in `forever` mode before the child gives up.
const FOREVER_LIMIT: u64 = 100_000;
/// Signal numbers, the same on Linux and macOS.
const SIGABRT: i32 = 6;
const SIGKILL: i32 = 9;
/// Printed by the child right before it aborts.
const MARKER: &str = "CRASH-AT ";

/// Where the child dies.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Point {
    /// At this stage of the write.
    During(Stage),
    /// Once the write's outcome was handed to the node and the released
    /// effects were sent.
    AfterAck,
}

fn points() -> Vec<Point> {
    let mut points: Vec<Point> = Stage::WRITE.into_iter().map(Point::During).collect();
    points.push(Point::AfterAck);
    points
}

fn encode(step: usize, point: Point) -> String {
    match point {
        Point::During(stage) => format!(
            "{step}:{}",
            Stage::WRITE.iter().position(|&s| s == stage).unwrap()
        ),
        Point::AfterAck => format!("{step}:ack"),
    }
}

/// What the scenario leaves on disk after a crash at `point` of write
/// `step`: the old complete state before the rename, the new one from the
/// rename on.
fn landed(step: usize, point: Point) -> usize {
    match point {
        Point::During(stage) if stage < Stage::Renamed => step - 1,
        _ => step,
    }
}

/// Prints the marker for `mode` and dies.
fn crash(mode: &str) -> ! {
    eprintln!("{MARKER}{mode}");
    std::process::abort();
}

/// The points named by the child's markers.
fn crashed_at(output: &Output) -> Vec<String> {
    String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| line.strip_prefix(MARKER))
        .map(str::to_owned)
        .collect()
}

fn decode(mode: &str) -> (usize, Point) {
    let (step, point) = mode.split_once(':').unwrap();
    let point = match point {
        "ack" => Point::AfterAck,
        stage => Point::During(Stage::WRITE[stage.parse::<usize>().unwrap()]),
    };
    (step.parse().unwrap(), point)
}

/// Appends every effect the node released to the `sent` file, one line
/// each, in order, labelled with `step`. A process crash keeps written data,
/// so no sync.
fn send(sent: &mut File, step: u64, effects: &[Effect]) {
    let mut lines = String::new();
    for effect in effects {
        lines.push_str(&format!("{step} {}\n", effect_line(effect)));
    }
    // One write per batch, so a reader never sees part of a batch.
    sent.write_all(lines.as_bytes()).unwrap();
}

/// Every field of a released effect that another server or the state
/// machine would see; timer tokens are left out.
fn effect_line(effect: &Effect) -> String {
    match effect {
        Effect::Send {
            to,
            message: Message::RequestVoteResponse(r),
        } => format!(
            "send to={} vote term={} granted={}",
            to.get(),
            r.term.get(),
            r.vote_granted
        ),
        Effect::Send {
            to,
            message: Message::AppendEntriesResponse(r),
        } => format!(
            "send to={} append term={} request_term={} success={} index={} last={}",
            to.get(),
            r.term.get(),
            r.request_term.get(),
            r.success,
            r.index.get(),
            r.last_log_index.get()
        ),
        Effect::Apply { entry } => {
            format!(
                "apply index={} term={}",
                entry.index.get(),
                entry.term.get()
            )
        }
        Effect::ArmTimer { kind, .. } => format!("timer {kind:?}"),
        other => format!("unexpected {other:?}"),
    }
}

/// Exactly what scenario step `step` releases once its write is durable.
fn released_by(step: usize) -> Vec<String> {
    let lines: &[&str] = match step {
        1 => &["send to=2 vote term=1 granted=true"],
        // The match index is the last entry of the request.
        2 => &["send to=2 append term=1 request_term=1 success=true index=2 last=2"],
        3 => &["send to=3 vote term=2 granted=true"],
        4 => &[
            "apply index=1 term=1",
            "apply index=2 term=1",
            "send to=3 append term=2 request_term=2 success=true index=3 last=3",
        ],
        5 => &["send to=2 append term=3 request_term=3 success=true index=3 last=3"],
        _ => panic!("no step {step}"),
    };
    lines
        .iter()
        .copied()
        .chain(["timer Election"])
        .map(|line| format!("{step} {line}"))
        .collect()
}

/// What a step's response promised: a vote (term, candidate) or an
/// acknowledgement (request term, match index).
enum Promise {
    Vote(u64, u64),
    Ack(u64, usize),
}

fn promised_by(step: usize) -> Promise {
    match step {
        1 => Promise::Vote(1, 2),
        2 => Promise::Ack(1, 2),
        3 => Promise::Vote(2, 3),
        4 => Promise::Ack(2, 3),
        5 => Promise::Ack(3, 3),
        _ => panic!("no step {step}"),
    }
}

fn sent_path(dir: &Path) -> PathBuf {
    dir.with_extension("sent")
}

/// The child side; does nothing when run as an ordinary test.
#[test]
fn crash_child() {
    let (Ok(dir), Ok(mode)) = (std::env::var(DIR), std::env::var(MODE)) else {
        return;
    };
    let dir = PathBuf::from(dir);
    let mut sent = OpenOptions::new()
        .create(true)
        .append(true)
        .open(sent_path(&dir))
        .unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();

    if mode == "forever" {
        run_forever(&mut storage, &mut node, &mut sent);
    }

    let (crash_step, point) = decode(&mode);
    let mut writes = 0;
    let hook_mode = mode.clone();
    storage.set_fault_hook(Box::new(move |stage, _| {
        if stage == Stage::Start {
            writes += 1;
        }
        if writes == crash_step && point == Point::During(stage) {
            crash(&hook_mode);
        }
        Ok(())
    }));
    for step in 1..=STEPS {
        let (released, result) = drive(&mut storage, &mut node, step_event(step));
        result.unwrap();
        send(&mut sent, step as u64, &released);
        if step == crash_step && point == Point::AfterAck {
            crash(&mode);
        }
    }
    panic!("the child reached the end without crashing");
}

/// Follows n2 in term 1 and accepts one more entry per write, sending each
/// success, until it is killed.
fn run_forever(storage: &mut DiskStorage, node: &mut Node, sent: &mut File) -> ! {
    let (released, result) = drive(storage, node, request_vote(1, 2, 0, 0));
    result.unwrap();
    send(sent, 0, &released);
    for index in 1..=FOREVER_LIMIT {
        let event = append(
            1,
            2,
            (index - 1, u64::from(index > 1)),
            vec![entry(1, index, &format!("cmd {index}"))],
            0,
        );
        let (released, result) = drive(storage, node, event);
        result.unwrap();
        send(sent, index, &released);
    }
    panic!("the child was never killed");
}

fn child(dir: &Path, mode: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "crash_child", "--nocapture", "--test-threads=1"])
        .env(DIR, dir)
        .env(MODE, mode)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn describe(output: &Output) -> String {
    format!(
        "status {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The complete lines of the `sent` file.
fn sent_lines(dir: &Path) -> Vec<String> {
    let text = fs::read_to_string(sent_path(dir)).unwrap_or_default();
    // A line the child is still writing has no newline yet.
    let complete = &text[..text.rfind('\n').map_or(0, |end| end + 1)];
    complete.lines().map(str::to_owned).collect()
}

#[test]
fn a_crash_at_any_point_of_any_write_recovers_a_complete_state() {
    for step in 1..=STEPS {
        for point in points() {
            let case = format!("step {step}, {point:?}");
            let dir = scratch(&format!(
                "crash-{step}-{}",
                encode(step, point).replace(':', "-")
            ));
            let _ = fs::remove_file(sent_path(&dir));
            DiskStorage::init(&dir, n(1)).unwrap();

            let mode = encode(step, point);
            let output = child(&dir, &mode).output().unwrap();
            // The child died of its own abort, at the requested point.
            assert_eq!(
                output.status.signal(),
                Some(SIGABRT),
                "{case}: {}",
                describe(&output)
            );
            assert_eq!(
                crashed_at(&output),
                vec![mode],
                "{case}: {}",
                describe(&output)
            );

            let (mut storage, mut node, _) = DiskStorage::recover(&dir, config())
                .unwrap_or_else(|e| panic!("{case}: recovery failed: {e}"));
            let state = node.hard_state();

            let landed = landed(step, point);
            assert_eq!((state, node.log().to_vec()), expected(landed), "{case}");

            // The child released exactly the effects of the acknowledged
            // steps, in order: nothing of the crashed write before its
            // acknowledgement.
            let sent_steps = if point == Point::AfterAck {
                step
            } else {
                step - 1
            };
            let released: Vec<String> = (1..=sent_steps).flat_map(released_by).collect();
            assert_eq!(sent_lines(&dir), released, "{case}");

            // What those responses promised survived.
            for sent in 1..=sent_steps {
                match promised_by(sent) {
                    Promise::Vote(term, candidate) => assert!(
                        state.current_term.get() > term
                            || (state.current_term.get() == term
                                && state.voted_for == Some(n(candidate))),
                        "{case}: vote for n{candidate} in term {term} lost, recovered {state:?}"
                    ),
                    // Entries of an older term may since have been replaced
                    // by a later leader, durably.
                    Promise::Ack(term, index) if state.current_term.get() == term => {
                        assert_eq!(
                            node.log()[..index],
                            expected(sent).1[..index],
                            "{case}: acknowledged entries lost"
                        );
                    }
                    Promise::Ack(..) => {}
                }
            }

            assert_no_second_vote(&mut storage, &mut node);

            // The recovered node carries on to the end of the scenario.
            let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
            for next in landed + 1..=STEPS {
                let (_, result) = drive(&mut storage, &mut node, step_event(next));
                result.unwrap();
            }
            assert_eq!(
                (node.hard_state(), node.log().to_vec()),
                expected(STEPS),
                "{case}"
            );
        }
    }
}

/// Kills the child when dropped, so a failing test leaves no writer behind.
struct Reaper(Option<Child>);

impl Drop for Reaper {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn a_kill_at_an_arbitrary_moment_loses_no_acknowledged_entry() {
    // Thresholds count lines: two per batch.
    for (round, threshold) in [10usize, 80, 240].into_iter().enumerate() {
        let dir = scratch(&format!("kill-{round}"));
        let _ = fs::remove_file(sent_path(&dir));
        DiskStorage::init(&dir, n(1)).unwrap();
        let mut reaper = Reaper(Some(child(&dir, "forever").spawn().unwrap()));
        let process = reaper.0.as_mut().unwrap();

        let deadline = Instant::now() + Duration::from_secs(120);
        while sent_lines(&dir).len() < threshold {
            if let Some(status) = process.try_wait().unwrap() {
                panic!("child exited early with {status:?}");
            }
            assert!(Instant::now() < deadline, "child made no progress");
            std::thread::sleep(Duration::from_millis(2));
        }
        process.kill().unwrap();
        let output = reaper.0.take().unwrap().wait_with_output().unwrap();
        assert_eq!(
            output.status.signal(),
            Some(SIGKILL),
            "{}",
            describe(&output)
        );

        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        // The vote, then one success per appended entry whose match index
        // is that entry, each followed by its timer, and nothing else.
        let lines = sent_lines(&dir);
        assert_eq!(lines.len() % 2, 0, "a batch was split: {lines:?}");
        let acked = lines.len() as u64 / 2 - 1;
        let mut released = vec![
            "0 send to=2 vote term=1 granted=true".to_owned(),
            "0 timer Election".to_owned(),
        ];
        for index in 1..=acked {
            released.push(format!(
                "{index} send to=2 append term=1 request_term=1 success=true index={index} last={index}"
            ));
            released.push(format!("{index} timer Election"));
        }
        assert_eq!(lines, released);
        assert!(
            node.log().len() as u64 >= acked,
            "acked {acked}, recovered {}",
            node.log().len()
        );
        for (i, entry) in node.log().iter().enumerate() {
            let index = i as u64 + 1;
            assert_eq!(*entry, common::entry(1, index, &format!("cmd {index}")));
        }
        assert_eq!(node.voted_for(), Some(n(2)));
        assert_no_second_vote(&mut storage, &mut node);
    }
}

/// Negative control: the checks tell a crash at the requested point from
/// one at a neighbouring point, and from a child that never crashed.
#[test]
fn the_crash_checks_reject_a_crash_at_another_point() {
    let dir = scratch("crash-control");
    let _ = fs::remove_file(sent_path(&dir));
    DiskStorage::init(&dir, n(1)).unwrap();
    let actual = Point::During(Stage::TempSynced);
    let requested = Point::During(Stage::Renamed);
    let output = child(&dir, &encode(3, actual)).output().unwrap();
    assert_eq!(
        output.status.signal(),
        Some(SIGABRT),
        "{}",
        describe(&output)
    );
    assert_ne!(crashed_at(&output), vec![encode(3, requested)]);
    let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
    let recovered = (node.hard_state(), node.log().to_vec());
    assert_eq!(recovered, expected(landed(3, actual)));
    assert_ne!(recovered, expected(landed(3, requested)));

    // A child asked to crash at a write the scenario never makes finishes
    // without a marker and fails by panicking, not by the expected abort.
    let dir = scratch("crash-control-none");
    let _ = fs::remove_file(sent_path(&dir));
    DiskStorage::init(&dir, n(1)).unwrap();
    let output = child(&dir, &encode(STEPS + 1, actual)).output().unwrap();
    assert!(crashed_at(&output).is_empty(), "{}", describe(&output));
    assert_ne!(
        output.status.signal(),
        Some(SIGABRT),
        "{}",
        describe(&output)
    );
    assert!(!output.status.success());
}
