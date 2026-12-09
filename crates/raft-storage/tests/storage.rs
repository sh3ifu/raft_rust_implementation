//! Real file system tests of `DiskStorage`: initialization, recovery,
//! rejection of damaged state and failing writes.

mod common;

use std::fs;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use common::*;
use raft_core::{Error, HardState, LogIndex, LogWrite, Role, Term};
use raft_storage::format::{self, FORMAT_VERSION};
use raft_storage::{DiskStorage, STATE_FILE, Stage, StorageError, TEMP_FILE};

fn state_file(dir: &Path) -> std::path::PathBuf {
    dir.join(STATE_FILE)
}

/// Runs scenario steps `1..=steps` against a fresh directory.
fn run_steps(dir: &Path, steps: usize) {
    DiskStorage::init(dir, n(1)).unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(dir, config()).unwrap();
    for step in 1..=steps {
        let (_, result) = drive(&mut storage, &mut node, step_event(step));
        result.unwrap();
        assert_eq!(
            (storage.hard_state(), storage.log().to_vec()),
            expected(step)
        );
    }
}

#[test]
fn a_fresh_directory_recovers_as_an_empty_follower() {
    let dir = scratch("fresh");
    let storage = DiskStorage::init(&dir, n(1)).unwrap();
    assert_eq!(storage.hard_state(), HardState::default());
    assert!(storage.log().is_empty());
    assert!(!dir.join(TEMP_FILE).exists());

    let (_, node, effects) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.hard_state(), HardState::default());
    assert!(node.log().is_empty());
    assert_eq!(effects.len(), 1, "arms the election timer");
}

#[test]
fn every_acknowledged_write_survives_a_reopen() {
    for steps in 1..=STEPS {
        let dir = scratch(&format!("reopen-{steps}"));
        run_steps(&dir, steps);
        let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
        assert_eq!(
            (node.hard_state(), node.log().to_vec()),
            expected(steps),
            "after {steps} writes"
        );
    }
}

#[test]
fn votes_and_acks_are_released_only_after_the_write() {
    let dir = scratch("release");
    DiskStorage::init(&dir, n(1)).unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();

    let effects = node.step(step_event(1)).unwrap();
    assert_eq!(effects.len(), 1, "a lone Persist, the vote is held");
    // Nothing has been written yet.
    let (_, before, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!(before.hard_state(), HardState::default());

    let outcome = storage.execute(&effects[0]).unwrap();
    // The write is on disk before the outcome is handed back.
    let (_, after, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!(after.hard_state(), expected(1).0);
    let released = node.step(outcome).unwrap();
    assert_eq!(granted_votes(&released), vec![(1, 2)]);

    let (released, result) = drive(&mut storage, &mut node, step_event(2));
    result.unwrap();
    assert_eq!(append_acks(&released), vec![(1, 2)]);
}

#[test]
fn a_recovered_node_does_not_vote_twice_in_a_term() {
    let dir = scratch("no-second-vote");
    run_steps(&dir, 3);
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!(node.voted_for(), Some(n(3)));
    assert_no_second_vote(&mut storage, &mut node);
    // Asking again for the same candidate is answered with the same vote.
    let (released, result) = drive(&mut storage, &mut node, request_vote(2, 3, 2, 1));
    result.unwrap();
    assert_eq!(granted_votes(&released), vec![(2, 3)]);
}

#[test]
fn init_refuses_a_directory_with_state() {
    let dir = scratch("init-twice");
    run_steps(&dir, 2);
    assert!(matches!(
        DiskStorage::init(&dir, n(1)),
        Err(StorageError::AlreadyInitialized(path)) if path == state_file(&dir)
    ));
    // The state is untouched.
    assert_eq!(DiskStorage::open(&dir).unwrap().log(), &expected(2).1[..]);
}

#[test]
fn a_missing_state_is_an_error_not_a_fresh_start() {
    let dir = scratch("missing");
    assert!(matches!(
        DiskStorage::recover(&dir, config()),
        Err(StorageError::Missing(_))
    ));
    fs::create_dir_all(&dir).unwrap();
    assert!(matches!(
        DiskStorage::open(&dir),
        Err(StorageError::Missing(_))
    ));

    // A store whose state file is gone, with only a temporary file left,
    // is neither opened nor silently re-initialized.
    run_steps(&dir, 2);
    fs::copy(state_file(&dir), dir.join(TEMP_FILE)).unwrap();
    fs::remove_file(state_file(&dir)).unwrap();
    assert!(matches!(
        DiskStorage::open(&dir),
        Err(StorageError::Missing(_))
    ));
    assert!(matches!(
        DiskStorage::init(&dir, n(1)),
        Err(StorageError::AlreadyInitialized(path)) if path == dir.join(TEMP_FILE)
    ));
}

#[test]
fn a_leftover_temporary_file_is_ignored_and_replaced() {
    let dir = scratch("leftover-temp");
    run_steps(&dir, 2);
    fs::write(dir.join(TEMP_FILE), b"torn garbage").unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!(node.log(), &expected(2).1[..]);
    let (_, result) = drive(&mut storage, &mut node, step_event(3));
    result.unwrap();
    assert!(!dir.join(TEMP_FILE).exists());
    let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!((node.hard_state(), node.log().to_vec()), expected(3));
}

/// Rewrites the state file with `damage` applied and returns the error of
/// recovering it.
fn recover_damaged(name: &str, damage: impl FnOnce(&mut Vec<u8>)) -> StorageError {
    let dir = scratch(name);
    run_steps(&dir, 4);
    let mut bytes = fs::read(state_file(&dir)).unwrap();
    damage(&mut bytes);
    fs::write(state_file(&dir), &bytes).unwrap();
    DiskStorage::recover(&dir, config()).unwrap_err()
}

#[test]
fn damaged_state_files_are_rejected_with_their_cause() {
    assert!(matches!(
        recover_damaged("empty", |b| b.clear()),
        StorageError::Truncated { found: 0, .. }
    ));
    assert!(matches!(
        recover_damaged("truncated", |b| {
            b.pop();
        }),
        StorageError::Truncated { .. }
    ));
    assert!(matches!(
        recover_damaged("half", |b| b.truncate(b.len() / 2)),
        StorageError::Truncated { .. }
    ));
    assert!(matches!(
        recover_damaged("trailing", |b| b.push(0)),
        StorageError::TrailingBytes { .. }
    ));
    assert!(matches!(
        recover_damaged("bit-flip", |b| {
            let last_command_byte = b.len() - 5;
            b[last_command_byte] ^= 0x20;
        }),
        StorageError::ChecksumMismatch { .. }
    ));
    assert!(matches!(
        recover_damaged("magic", |b| b[0] = b'X'),
        StorageError::BadMagic
    ));
    assert!(matches!(
        recover_damaged("version", |b| b[8..12]
            .copy_from_slice(&(FORMAT_VERSION + 1).to_le_bytes())),
        StorageError::UnsupportedVersion(v) if v == FORMAT_VERSION + 1
    ));
}

#[test]
fn state_of_another_node_is_rejected() {
    let dir = scratch("wrong-node");
    DiskStorage::init(&dir, n(2)).unwrap();
    assert!(matches!(
        DiskStorage::recover(&dir, config()),
        Err(StorageError::WrongNode { expected, found }) if expected == n(1) && found == n(2)
    ));
}

#[test]
fn readable_state_the_core_refuses_is_rejected() {
    // A checksummed file whose log is ahead of its term.
    let dir = scratch("log-ahead");
    let mut storage = DiskStorage::init(&dir, n(1)).unwrap();
    let write = LogWrite {
        keep: LogIndex::ZERO,
        entries: vec![entry(5, 1, "x")],
    };
    let state = HardState {
        current_term: Term::new(1),
        voted_for: None,
    };
    storage.persist(state, &write).unwrap();
    assert!(matches!(
        DiskStorage::recover(&dir, config()),
        Err(StorageError::Rejected(Error::LastLogTermAhead { .. }))
    ));

    // A vote for a server outside the cluster, written with a valid checksum.
    let dir = scratch("foreign-vote");
    fs::create_dir_all(&dir).unwrap();
    let stored = format::Stored {
        id: n(1),
        state: HardState {
            current_term: Term::new(1),
            voted_for: Some(n(9)),
        },
        log: Vec::new(),
    };
    fs::write(state_file(&dir), format::encode(&stored)).unwrap();
    assert!(matches!(
        DiskStorage::recover(&dir, config()),
        Err(StorageError::Rejected(Error::VotedForNonMember(id))) if id == n(9)
    ));
}

#[test]
fn a_write_that_does_not_fit_the_log_fails_closed() {
    let dir = scratch("invalid-write");
    let mut storage = DiskStorage::init(&dir, n(1)).unwrap();
    let state = HardState::default();
    let past_end = LogWrite {
        keep: LogIndex::new(1),
        entries: Vec::new(),
    };
    assert!(matches!(
        storage.persist(state, &past_end),
        Err(StorageError::InvalidWrite(i)) if i == LogIndex::new(1)
    ));
    assert!(storage.is_poisoned());
    let gap = LogWrite {
        keep: LogIndex::ZERO,
        entries: vec![entry(1, 2, "x")],
    };
    assert!(matches!(
        storage.persist(state, &gap),
        Err(StorageError::Poisoned)
    ));
    let fresh = DiskStorage::open(&dir).unwrap();
    assert!(fresh.log().is_empty());
}

#[test]
fn a_failure_at_any_stage_halts_the_node_and_releases_nothing() {
    for (k, failing) in Stage::ALL.into_iter().enumerate() {
        let dir = scratch(&format!("fail-{k}"));
        run_steps(&dir, 1);
        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        let reached = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&reached);
        storage.set_fault_hook(Box::new(move |stage| {
            seen.lock().unwrap().push(stage);
            if stage == failing {
                Err(io::Error::other("injected"))
            } else {
                Ok(())
            }
        }));

        // Step 2 asks to append two entries; the write fails.
        let (released, result) = drive(&mut storage, &mut node, step_event(2));
        assert!(released.is_empty(), "{failing:?}: released {released:?}");
        assert_eq!(result, Err(Error::Halted), "{failing:?}");
        assert!(node.is_halted());
        assert_eq!(reached.lock().unwrap().last(), Some(&failing));
        assert!(storage.is_poisoned());
        assert!(matches!(
            storage.take_error(),
            Some(StorageError::Io {
                op: "injected fault",
                ..
            })
        ));
        // The storage refuses to write again until it is recovered.
        assert!(matches!(
            storage.persist(expected(2).0, &LogWrite::default()),
            Err(StorageError::Poisoned)
        ));

        // On disk is the old or, once renamed, the new complete state.
        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        let landed = if failing >= Stage::Renamed { 2 } else { 1 };
        assert_eq!(
            (node.hard_state(), node.log().to_vec()),
            expected(landed),
            "{failing:?}"
        );
        // The rebuilt node carries on from there.
        for step in 2..=STEPS {
            let (_, result) = drive(&mut storage, &mut node, step_event(step));
            result.unwrap();
        }
        assert_eq!((node.hard_state(), node.log().to_vec()), expected(STEPS));
    }
}

#[cfg(unix)]
#[test]
fn a_real_io_error_fails_closed() {
    use std::os::unix::fs::PermissionsExt;

    let dir = scratch("read-only");
    run_steps(&dir, 1);
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
    if fs::write(dir.join("probe"), b"").is_ok() {
        // Permissions are not enforced (e.g. running as root).
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        return;
    }

    let (released, result) = drive(&mut storage, &mut node, step_event(2));
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(released.is_empty());
    assert_eq!(result, Err(Error::Halted));
    match storage.take_error() {
        Some(StorageError::Io { op, source, .. }) => {
            assert_eq!(op, "create");
            assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
        }
        other => panic!("unexpected error {other:?}"),
    }
    let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!((node.hard_state(), node.log().to_vec()), expected(1));
}
