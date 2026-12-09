//! The state file and the write protocol.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use raft_core::{Config, Effect, Event, HardState, LogEntry, LogWrite, Node, NodeId};

use crate::error::StorageError;
use crate::format::{self, Stored};

/// Name of the state file inside the data directory.
pub const STATE_FILE: &str = "raft-state";

/// Name of the file a new state is written to before it replaces the old one.
pub const TEMP_FILE: &str = "raft-state.tmp";

/// A point in the write protocol, in order. A [`FaultHook`] is called right
/// after each one is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Stage {
    /// Nothing has been written yet.
    Start,
    /// The first half of the temporary file is written.
    TempPartial,
    /// The whole temporary file is written but not synced.
    TempWritten,
    /// The temporary file is synced.
    TempSynced,
    /// The temporary file has replaced the state file; the directory is not
    /// synced.
    Renamed,
    /// The directory is synced: the write is durable and about to be
    /// reported as successful.
    DirSynced,
}

impl Stage {
    /// Every stage, in the order a write reaches them.
    pub const ALL: [Stage; 6] = [
        Stage::Start,
        Stage::TempPartial,
        Stage::TempWritten,
        Stage::TempSynced,
        Stage::Renamed,
        Stage::DirSynced,
    ];
}

/// Test instrumentation: called at every [`Stage`] of every write. Returning
/// an error fails the write at that point, as if the step had failed; the
/// hook may also end the process to simulate a crash there.
pub type FaultHook = Box<dyn FnMut(Stage) -> io::Result<()> + Send>;

/// The durable state of one node in a directory of its own.
///
/// The directory holds a single [state file](STATE_FILE) with the hard state
/// and the whole log. A write builds the new file under
/// [`TEMP_FILE`], syncs it, renames it over the state file and syncs the
/// directory, so the state file is always either the old or the new
/// complete state. A temporary file is never read.
///
/// After a failed write the storage is poisoned: the rename may or may not
/// have happened, so it no longer knows what is on disk and refuses further
/// writes. The host must discard it together with its node and call
/// [`recover`](DiskStorage::recover) again.
///
/// Only one process may use a directory at a time.
pub struct DiskStorage {
    dir: PathBuf,
    id: NodeId,
    state: HardState,
    log: Vec<LogEntry>,
    poisoned: bool,
    last_error: Option<StorageError>,
    hook: Option<FaultHook>,
}

impl std::fmt::Debug for DiskStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskStorage")
            .field("dir", &self.dir)
            .field("id", &self.id)
            .field("state", &self.state)
            .field("log_len", &self.log.len())
            .field("poisoned", &self.poisoned)
            .finish_non_exhaustive()
    }
}

impl DiskStorage {
    /// Sets up the directory of a brand new server `id`, creating it if
    /// needed, and durably stores the initial state: term 0, no vote, an
    /// empty log.
    ///
    /// Fails with [`StorageError::AlreadyInitialized`] if the directory
    /// holds a state file or a temporary file. A temporary file without a
    /// state file is either an interrupted `init` or a store whose state file
    /// was lost; the two cannot be told apart, so an operator has to decide.
    pub fn init(dir: impl AsRef<Path>, id: NodeId) -> Result<Self, StorageError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(io_error("create directory", &dir))?;
        for name in [STATE_FILE, TEMP_FILE] {
            let path = dir.join(name);
            match fs::symlink_metadata(&path) {
                Ok(_) => return Err(StorageError::AlreadyInitialized(path)),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_error("inspect", &path)(e)),
            }
        }
        let mut storage = Self {
            dir,
            id,
            state: HardState::default(),
            log: Vec::new(),
            poisoned: false,
            last_error: None,
            hook: None,
        };
        storage.install(Stored {
            id,
            state: HardState::default(),
            log: Vec::new(),
        })?;
        // Make the directory's own entry durable in case it was just created.
        if let Some(parent) = storage.dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
        Ok(storage)
    }

    /// Opens the state of an initialized directory.
    ///
    /// Never creates a state: a missing state file is
    /// [`StorageError::Missing`], and a file that is truncated, corrupt or of
    /// an unknown format is rejected with the corresponding error.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        let dir = dir.as_ref().to_path_buf();
        let path = dir.join(STATE_FILE);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(StorageError::Missing(path));
            }
            Err(e) => return Err(io_error("read", &path)(e)),
        };
        let stored = format::decode(&bytes)?;
        Ok(Self {
            dir,
            id: stored.id,
            state: stored.state,
            log: stored.log,
            poisoned: false,
            last_error: None,
            hook: None,
        })
    }

    /// Opens the state in `dir` and starts a [`Node`] on it.
    ///
    /// Besides the errors of [`open`](Self::open), fails with
    /// [`StorageError::WrongNode`] if the directory belongs to another server
    /// and with [`StorageError::Rejected`] if [`Node::new`] refuses the
    /// state. The effects arm the node's first timer.
    pub fn recover(
        dir: impl AsRef<Path>,
        config: Config,
    ) -> Result<(Self, Node, Vec<Effect>), StorageError> {
        let storage = Self::open(dir)?;
        if storage.id != config.id() {
            return Err(StorageError::WrongNode {
                expected: config.id(),
                found: storage.id,
            });
        }
        let (node, effects) = Node::new(config, storage.state, storage.log.clone())
            .map_err(StorageError::Rejected)?;
        Ok((storage, node, effects))
    }

    /// Installs a hook called at every stage of every later write.
    pub fn set_fault_hook(&mut self, hook: FaultHook) {
        self.hook = Some(hook);
    }

    /// The data directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The server the directory belongs to.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// The hard state of the last successful write (or of the opened file).
    pub fn hard_state(&self) -> HardState {
        self.state
    }

    /// The log of the last successful write (or of the opened file).
    pub fn log(&self) -> &[LogEntry] {
        &self.log
    }

    /// Whether a write failed, so that the storage refuses further writes.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Takes the error of the last write [`execute`](Self::execute) reported
    /// as failed.
    pub fn take_error(&mut self) -> Option<StorageError> {
        self.last_error.take()
    }

    /// Carries out an [`Effect::Persist`] and returns the event to hand back
    /// to the node: [`Event::Persisted`] once the write is durable, or
    /// [`Event::PersistFailed`] if it failed (the error is kept for
    /// [`take_error`](Self::take_error)). Returns `None` for every other
    /// effect, which the host carries out itself.
    pub fn execute(&mut self, effect: &Effect) -> Option<Event> {
        let Effect::Persist { token, state, log } = effect else {
            return None;
        };
        Some(match self.persist(*state, log) {
            Ok(()) => Event::Persisted(*token),
            Err(error) => {
                self.last_error = Some(error);
                Event::PersistFailed(*token)
            }
        })
    }

    /// Durably replaces the hard state with `state` and applies `write` to
    /// the log, all at once. Returns only once the new state is durable; on
    /// any error the storage is poisoned.
    pub fn persist(&mut self, state: HardState, write: &LogWrite) -> Result<(), StorageError> {
        if self.poisoned {
            return Err(StorageError::Poisoned);
        }
        let result = self.try_persist(state, write);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn try_persist(&mut self, state: HardState, write: &LogWrite) -> Result<(), StorageError> {
        let keep = usize::try_from(write.keep.get())
            .ok()
            .filter(|&keep| keep <= self.log.len())
            .ok_or(StorageError::InvalidWrite(write.keep))?;
        for (offset, entry) in (1u64..).zip(&write.entries) {
            if Some(entry.index.get()) != write.keep.get().checked_add(offset) {
                return Err(StorageError::InvalidWrite(entry.index));
            }
        }
        let mut log = self.log[..keep].to_vec();
        log.extend_from_slice(&write.entries);
        self.install(Stored {
            id: self.id,
            state,
            log,
        })
    }

    /// Writes `stored` to the temporary file and renames it over the state
    /// file, syncing both; updates the in-memory copy only on success.
    fn install(&mut self, stored: Stored) -> Result<(), StorageError> {
        let bytes = format::encode(&stored);
        let path = self.dir.join(STATE_FILE);
        let temp = self.dir.join(TEMP_FILE);

        self.reach(Stage::Start, &temp)?;
        let mut file = File::create(&temp).map_err(io_error("create", &temp))?;
        let (first, rest) = bytes.split_at(bytes.len() / 2);
        file.write_all(first).map_err(io_error("write", &temp))?;
        self.reach(Stage::TempPartial, &temp)?;
        file.write_all(rest).map_err(io_error("write", &temp))?;
        self.reach(Stage::TempWritten, &temp)?;
        file.sync_all().map_err(io_error("sync", &temp))?;
        self.reach(Stage::TempSynced, &temp)?;
        drop(file);
        fs::rename(&temp, &path).map_err(io_error("rename", &temp))?;
        self.reach(Stage::Renamed, &path)?;
        sync_dir(&self.dir)?;
        self.reach(Stage::DirSynced, &path)?;

        self.state = stored.state;
        self.log = stored.log;
        Ok(())
    }

    fn reach(&mut self, stage: Stage, path: &Path) -> Result<(), StorageError> {
        match self.hook.as_mut() {
            Some(hook) => hook(stage).map_err(io_error("injected fault", path)),
            None => Ok(()),
        }
    }
}

fn io_error(op: &'static str, path: &Path) -> impl FnOnce(io::Error) -> StorageError {
    let path = path.to_path_buf();
    move |source| StorageError::Io { op, path, source }
}

/// Makes renames and new entries in `dir` durable.
#[cfg(unix)]
fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(io_error("sync directory", dir))
}

/// The standard library cannot open a directory on Windows; NTFS journals
/// the rename itself.
#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> Result<(), StorageError> {
    Ok(())
}
