//! On platforms without a directory sync the storage refuses to start
//! rather than acknowledge writes it cannot make durable.

#![cfg(not(unix))]

use std::path::PathBuf;

use raft_core::{Config, NodeId};
use raft_storage::{DiskStorage, StorageError};

#[test]
fn disk_storage_is_refused_without_a_directory_sync() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("raft-storage-unsupported");
    let _ = std::fs::remove_dir_all(&dir);
    let id = NodeId::new(1);
    assert!(matches!(
        DiskStorage::init(&dir, id),
        Err(StorageError::Unsupported)
    ));
    assert!(!dir.exists(), "nothing is created");
    assert!(matches!(
        DiskStorage::open(&dir),
        Err(StorageError::Unsupported)
    ));
    let config = Config::new(id, [id]).unwrap();
    assert!(matches!(
        DiskStorage::recover(&dir, config),
        Err(StorageError::Unsupported)
    ));
}
