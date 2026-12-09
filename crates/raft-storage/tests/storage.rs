//! Real file system tests of `DiskStorage`: initialization, recovery,
//! rejection of damaged state and failing writes. Unix only, like the
//! storage itself; `unsupported.rs` covers other platforms.

#![cfg(unix)]

mod common;

use std::fs;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use common::*;
use raft_core::{Effect, Error, HardState, LogIndex, LogWrite, Role, Term};
use raft_storage::format::{self, FORMAT_VERSION};
use raft_storage::{DiskStorage, FaultHook, STATE_FILE, Stage, StorageError, TEMP_FILE};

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
    fs::create_dir_all(&dir).unwrap();
    let stored = format::Stored {
        id: n(1),
        state: HardState {
            current_term: Term::new(1),
            voted_for: None,
        },
        log: vec![entry(5, 1, "x")],
    };
    fs::write(state_file(&dir), format::encode(&stored)).unwrap();
    assert!(matches!(
        DiskStorage::open(&dir),
        Err(StorageError::Rejected(Error::LastLogTermAhead { .. }))
    ));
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
    for (k, failing) in Stage::WRITE.into_iter().enumerate() {
        let dir = scratch(&format!("fail-{k}"));
        run_steps(&dir, 1);
        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        let reached = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&reached);
        storage.set_fault_hook(Box::new(move |stage, _| {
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

/// A hook that records every stage it sees and fails at `failing`.
fn recording(failing: Option<Stage>) -> (FaultHook, Arc<Mutex<Vec<Stage>>>) {
    let reached = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&reached);
    let hook: FaultHook = Box::new(move |stage, _| {
        seen.lock().unwrap().push(stage);
        if Some(stage) == failing {
            Err(io::Error::other("injected"))
        } else {
            Ok(())
        }
    });
    (hook, reached)
}

fn is_injected(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::Io {
            op: "injected fault",
            ..
        }
    )
}

#[test]
fn a_state_renamed_but_not_synced_is_made_durable_before_a_node_acts_on_it() {
    // Step 1 grants a vote, step 2 acknowledges entries. The write fails
    // right after the rename, or after the directory sync.
    for (step, failing_write) in [1, 2]
        .into_iter()
        .flat_map(|step| [(step, Stage::Renamed), (step, Stage::DirSynced)])
    {
        let dir = scratch(&format!("unsynced-rename-{step}-{failing_write:?}"));
        run_steps(&dir, step - 1);
        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        let (hook, reached) = recording(Some(failing_write));
        storage.set_fault_hook(hook);
        let (released, result) = drive(&mut storage, &mut node, step_event(step));
        assert!(released.is_empty(), "step {step}: released {released:?}");
        assert_eq!(result, Err(Error::Halted));
        assert_eq!(reached.lock().unwrap().last(), Some(&failing_write));
        // The new state is visible, but its directory entry may not be durable.
        let visible = format::decode(&fs::read(state_file(&dir)).unwrap()).unwrap();
        assert_eq!((visible.state, visible.log), expected(step));

        // While any part of the barrier fails, recovery returns no node, so
        // nothing that depends on the state can be released.
        for failing in Stage::RECOVER {
            let (hook, reached) = recording(Some(failing));
            let error = DiskStorage::recover_with(&dir, config(), Some(hook)).unwrap_err();
            assert!(is_injected(&error), "{failing:?}: {error}");
            assert_eq!(reached.lock().unwrap().last(), Some(&failing));
        }

        // A retry passes the whole barrier before it returns the node.
        let (hook, reached) = recording(None);
        let (mut storage, mut node, _) =
            DiskStorage::recover_with(&dir, config(), Some(hook)).unwrap();
        assert_eq!(*reached.lock().unwrap(), Stage::RECOVER.to_vec());
        reached.lock().unwrap().clear();
        // The retransmitted request is answered from the durable state,
        // without another write.
        let (released, result) = drive(&mut storage, &mut node, step_event(step));
        result.unwrap();
        assert!(reached.lock().unwrap().is_empty(), "wrote again");
        match step {
            1 => assert_eq!(granted_votes(&released), vec![(1, 2)]),
            _ => assert_eq!(append_acks(&released), vec![(1, 2)]),
        }
    }
}

#[test]
fn init_syncs_the_existing_parent_and_never_creates_ancestors() {
    let base = scratch("init-parent");
    fs::create_dir_all(&base).unwrap();

    // A missing parent is an error, and nothing is created.
    let missing = base.join("missing");
    assert!(matches!(
        DiskStorage::init(missing.join("node"), n(1)),
        Err(StorageError::MissingParent(path)) if path == missing
    ));
    assert!(!missing.exists());

    // The parent that is synced is the real directory holding the new one.
    let dir = base.join("node");
    let synced = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&synced);
    let hook: FaultHook = Box::new(move |stage, path| {
        seen.lock().unwrap().push((stage, path.to_path_buf()));
        Ok(())
    });
    DiskStorage::init_with(&dir, n(1), Some(hook)).unwrap();
    let synced = synced.lock().unwrap();
    assert_eq!(
        synced[0],
        (Stage::ParentSynced, fs::canonicalize(&base).unwrap())
    );
    assert_eq!(
        synced[1..]
            .iter()
            .map(|(stage, _)| *stage)
            .collect::<Vec<_>>(),
        Stage::WRITE.to_vec(),
        "the parent is synced before any state is written"
    );
}

#[test]
fn a_parent_that_cannot_be_synced_fails_init_and_recovery() {
    let dir = scratch("unsyncable-parent");
    let (hook, reached) = recording(Some(Stage::ParentSynced));
    let error = DiskStorage::init_with(&dir, n(1), Some(hook)).unwrap_err();
    assert!(is_injected(&error), "{error}");
    assert_eq!(*reached.lock().unwrap(), vec![Stage::ParentSynced]);
    // No state was written, so there is nothing to recover and init can be
    // retried.
    assert!(matches!(
        DiskStorage::recover(&dir, config()),
        Err(StorageError::Missing(_))
    ));
    DiskStorage::init(&dir, n(1)).unwrap();

    // Recovery syncs the parent again and refuses to start if it cannot.
    let (hook, _) = recording(Some(Stage::ParentSynced));
    let error = DiskStorage::recover_with(&dir, config(), Some(hook)).unwrap_err();
    assert!(is_injected(&error), "{error}");
}

/// Runs `init` and `recover` on the one-component relative path `node` in a
/// child process whose working directory is the scratch directory.
#[test]
fn relative_path_child() {
    if std::env::var("RAFT_RELATIVE_CHILD").is_err() {
        return;
    }
    let synced = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&synced);
    let hook: FaultHook = Box::new(move |stage, path| {
        if stage == Stage::ParentSynced {
            seen.lock().unwrap().push(path.to_path_buf());
        }
        Ok(())
    });
    DiskStorage::init_with("node", n(1), Some(hook)).unwrap();
    let cwd = fs::canonicalize(".").unwrap();
    assert_eq!(*synced.lock().unwrap(), vec![cwd]);
    DiskStorage::recover("node", config()).unwrap();
    println!("RELATIVE-OK");
}

#[test]
fn a_relative_data_directory_syncs_the_working_directory() {
    let base = scratch("relative");
    fs::create_dir_all(&base).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "relative_path_child", "--nocapture"])
        .env("RAFT_RELATIVE_CHILD", "1")
        .current_dir(&base)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("RELATIVE-OK"),
        "{output:?}"
    );
    assert!(base.join("node").join(STATE_FILE).exists());
}

#[test]
fn a_stale_temporary_link_is_removed_not_written_through() {
    // A hard link to the state file: writing through it would tear the
    // state file itself.
    let dir = scratch("temp-hard-link");
    run_steps(&dir, 2);
    fs::hard_link(state_file(&dir), dir.join(TEMP_FILE)).unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
    let (hook, _) = recording(Some(Stage::TempPartial));
    storage.set_fault_hook(hook);
    let (_, result) = drive(&mut storage, &mut node, step_event(3));
    assert_eq!(result, Err(Error::Halted));
    let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!((node.hard_state(), node.log().to_vec()), expected(2));

    // A symbolic link to a file outside the store is left alone.
    let dir = scratch("temp-symlink");
    let outside = dir.with_extension("outside");
    fs::write(&outside, b"keep me").unwrap();
    run_steps(&dir, 2);
    std::os::unix::fs::symlink(&outside, dir.join(TEMP_FILE)).unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
    let (_, result) = drive(&mut storage, &mut node, step_event(3));
    result.unwrap();
    assert_eq!(fs::read(&outside).unwrap(), b"keep me");
    let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
    assert_eq!((node.hard_state(), node.log().to_vec()), expected(3));

    // A symbolic link to the state file, and a dangling one.
    for (k, target) in [state_file(&dir), dir.join("nowhere")]
        .into_iter()
        .enumerate()
    {
        std::os::unix::fs::symlink(&target, dir.join(TEMP_FILE)).unwrap();
        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        let (_, result) = drive(&mut storage, &mut node, step_event(4 + k));
        result.unwrap();
        assert!(!dir.join("nowhere").exists());
        let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
        assert_eq!((node.hard_state(), node.log().to_vec()), expected(4 + k));
    }

    // A temporary name that cannot be removed fails the write closed.
    let dir = scratch("temp-directory");
    run_steps(&dir, 2);
    fs::create_dir(dir.join(TEMP_FILE)).unwrap();
    let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
    let (released, result) = drive(&mut storage, &mut node, step_event(3));
    assert!(released.is_empty());
    assert_eq!(result, Err(Error::Halted));
    assert!(matches!(
        storage.take_error(),
        Some(StorageError::Io {
            op: "remove stale",
            ..
        })
    ));
}

#[test]
fn an_invalid_resulting_state_is_refused_before_it_is_written() {
    let dir = scratch("invalid-state");
    run_steps(&dir, 2);
    let term = |t| HardState {
        current_term: Term::new(t),
        voted_for: None,
    };
    let cases = [
        // The last entry's term is ahead of the current term.
        (
            term(0),
            LogWrite {
                keep: LogIndex::new(2),
                entries: Vec::new(),
            },
            "LastLogTermAhead",
        ),
        // A term of zero.
        (
            term(1),
            LogWrite {
                keep: LogIndex::new(2),
                entries: vec![entry(0, 3, "x")],
            },
            "MalformedLog",
        ),
        // A decreasing term.
        (
            term(2),
            LogWrite {
                keep: LogIndex::new(1),
                entries: vec![entry(2, 2, "x"), entry(1, 3, "y")],
            },
            "MalformedLog",
        ),
    ];
    for (state, log, cause) in cases {
        let (mut storage, mut node, _) = DiskStorage::recover(&dir, config()).unwrap();
        let (hook, reached) = recording(None);
        storage.set_fault_hook(hook);
        // Take a real write request of the node and make its result invalid.
        let mut effects = node.step(step_event(3)).unwrap();
        let Some(Effect::Persist {
            state: requested,
            log: write,
            ..
        }) = effects.first_mut()
        else {
            panic!("expected a write, got {effects:?}");
        };
        *requested = state;
        *write = log;

        let outcome = storage.execute(&effects[0]).unwrap();
        assert!(
            matches!(outcome, raft_core::Event::PersistFailed(_)),
            "{cause}"
        );
        let error = storage.take_error().unwrap();
        assert!(format!("{error:?}").contains(cause), "{cause}: {error:?}");
        assert!(storage.is_poisoned());
        assert!(
            reached.lock().unwrap().is_empty(),
            "{cause}: started writing"
        );
        assert!(!dir.join(TEMP_FILE).exists());
        assert_eq!(node.step(outcome), Err(Error::Halted));

        // The prior state is still on disk.
        let (_, node, _) = DiskStorage::recover(&dir, config()).unwrap();
        assert_eq!(
            (node.hard_state(), node.log().to_vec()),
            expected(2),
            "{cause}"
        );
    }
}

/// Opens or creates the store `node` relative to the working directory `A`,
/// then changes the working directory to `B`, where another store of the
/// same name exists, and keeps writing. Runs in its own process, since the
/// working directory is per process.
#[test]
fn chdir_child() {
    let (Ok(a), Ok(b), Ok(mode)) = (
        std::env::var("RAFT_CHDIR_A"),
        std::env::var("RAFT_CHDIR_B"),
        std::env::var("RAFT_CHDIR_MODE"),
    ) else {
        return;
    };
    std::env::set_current_dir(&a).unwrap();
    let (mut storage, mut node, first) = match mode.as_str() {
        "init" => {
            let storage = DiskStorage::init("node", n(1)).unwrap();
            let (node, _) =
                raft_core::Node::new(config(), HardState::default(), Vec::new()).unwrap();
            (storage, node, 1)
        }
        _ => {
            let (storage, node, _) = DiskStorage::recover("node", config()).unwrap();
            (storage, node, 2)
        }
    };
    let home = fs::canonicalize(Path::new(&a).join("node")).unwrap();
    std::env::set_current_dir(&b).unwrap();
    for step in first..=first + 1 {
        let (released, result) = drive(&mut storage, &mut node, step_event(step));
        result.unwrap();
        let sent = (granted_votes(&released), append_acks(&released));
        assert_ne!(sent, (vec![], vec![]), "step {step} released nothing");
        println!("ACKED {step}");
    }
    assert_eq!(storage.dir(), home);
    // A later open of the same relative name, from B, finds B's store.
    if mode == "open" {
        assert_eq!(
            DiskStorage::open("node").unwrap().hard_state(),
            HardState::default()
        );
    }
    println!("CHDIR-OK");
}

#[test]
fn a_store_stays_where_it_was_opened_when_the_working_directory_changes() {
    for mode in ["init", "open"] {
        let base = scratch(&format!("chdir-{mode}"));
        let (a, b) = (base.join("a"), base.join("b"));
        fs::create_dir_all(&a).unwrap();
        fs::create_dir_all(&b).unwrap();
        // B holds a store of the same name, which must not change.
        DiskStorage::init(b.join("node"), n(1)).unwrap();
        let b_before = fs::read(b.join("node").join(STATE_FILE)).unwrap();
        if mode == "open" {
            run_steps(&a.join("node"), 1);
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "chdir_child", "--nocapture"])
            .env("RAFT_CHDIR_A", &a)
            .env("RAFT_CHDIR_B", &b)
            .env("RAFT_CHDIR_MODE", mode)
            .output()
            .unwrap();
        // Everything the child acknowledged is in A; B is byte for byte
        // unchanged and has no temporary file.
        let report = format!("{mode}: child {output:?}");
        let last = if mode == "init" { 2 } else { 3 };
        let (_, node, _) = DiskStorage::recover(a.join("node"), config()).unwrap();
        assert_eq!(
            (node.hard_state(), node.log().to_vec()),
            expected(last),
            "{report}"
        );
        assert_eq!(
            fs::read(b.join("node").join(STATE_FILE)).unwrap(),
            b_before,
            "{report}"
        );
        assert!(!b.join("node").join(TEMP_FILE).exists(), "{report}");
        assert!(!b.join(STATE_FILE).exists() && !a.join(STATE_FILE).exists());
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("CHDIR-OK"),
            "{mode}: {output:?}"
        );
        let acked: Vec<&str> = stdout.lines().filter(|l| l.starts_with("ACKED ")).collect();
        assert_eq!(acked.len(), 2, "{mode}: {stdout}");
        assert_eq!(acked.last(), Some(&format!("ACKED {last}").as_str()));
    }
}
