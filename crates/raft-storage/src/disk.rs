//! The state file, the write protocol and the recovery barrier.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use raft_core::{Config, Effect, Event, HardState, LogEntry, LogId, LogWrite, Node, NodeId, Term};

use crate::error::StorageError;
use crate::format::{self, Stored};

/// Name of the state file inside the data directory.
pub const STATE_FILE: &str = "raft-state";

/// Name of the file a new state is written to before it replaces the old one.
pub const TEMP_FILE: &str = "raft-state.tmp";

/// A step of a write, of initialization or of recovery. A [`FaultHook`] is
/// called right after each one is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Stage {
    /// A write has started; nothing has been written yet.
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
    /// The directory holding the data directory is synced, so the data
    /// directory's own entry is durable (by `init` and by recovery).
    ParentSynced,
    /// Recovery read the state file and synced it.
    OpenFileSynced,
    /// Recovery synced the data directory, so the state file's name is
    /// durable.
    OpenDirSynced,
}

impl Stage {
    /// The stages of a write, in order.
    pub const WRITE: [Stage; 6] = [
        Stage::Start,
        Stage::TempPartial,
        Stage::TempWritten,
        Stage::TempSynced,
        Stage::Renamed,
        Stage::DirSynced,
    ];

    /// The barrier recovery passes before it returns a state, in order.
    pub const RECOVER: [Stage; 3] = [
        Stage::OpenFileSynced,
        Stage::OpenDirSynced,
        Stage::ParentSynced,
    ];
}

/// Test instrumentation: called with each [`Stage`] reached and the file or
/// directory it concerns. Returning an error fails the operation at that
/// point, as if the step had failed; the hook may also end the process to
/// simulate a crash there.
pub type FaultHook = Box<dyn FnMut(Stage, &Path) -> io::Result<()> + Send>;

/// The durable state of one node in a directory of its own.
///
/// The directory holds a single [state file](STATE_FILE) with the hard state
/// and the whole log. A write builds the new file under
/// [`TEMP_FILE`], syncs it, renames it over the state file and syncs the
/// directory, so the state file is always either the old or the new
/// complete state. A temporary file is never read; a stale one is removed
/// (not followed, if it is a link) before the next write creates it anew.
///
/// After a failed write the storage is poisoned: the rename may or may not
/// have happened, so it no longer knows what is on disk and refuses further
/// writes. The host must discard it together with its node and call
/// [`recover`](DiskStorage::recover) again.
///
/// A crash or failure after the rename leaves a state file that a reader
/// can see but that might not survive a power loss. So before
/// [`open`](DiskStorage::open) or [`recover`](DiskStorage::recover) returns
/// a state, it syncs the state file, the data directory and the directory
/// that holds it, and fails if any of them cannot be synced. A node never
/// acts on a state that is not durable.
///
/// Only Unix is supported: elsewhere the standard library cannot sync a
/// directory, so every constructor fails with
/// [`StorageError::Unsupported`]. Only one process may use a directory at a
/// time.
///
/// # Where the store is
///
/// The path given to a constructor is resolved once, to an absolute path
/// with every symbolic link and `.`/`..` component removed
/// ([`fs::canonicalize`]), and every later operation (reads, writes,
/// renames, syncs of the directory and of its parent) uses that path. A
/// relative path therefore names the store relative to the working
/// directory at construction; changing the working directory afterwards
/// does not move the store. This assumes that while a storage value is in
/// use the data directory is not moved or renamed, and no component of the
/// resolved path is replaced (for example by re-pointing a symbolic link
/// that was resolved): such a change would make writes land somewhere the
/// next start may not look. If the given path itself goes through a
/// symbolic link, the link's own directory entry is not synced, only the
/// real data directory and its real parent.
pub struct DiskStorage {
    /// The data directory, absolute and canonical.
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
    /// Sets up the directory of a brand new server `id` and durably stores
    /// the initial state: term 0, no vote, an empty log.
    ///
    /// The directory is created if needed, but the directory that holds it
    /// must already exist ([`StorageError::MissingParent`] otherwise); it is
    /// synced so the data directory's entry is durable before any state is
    /// written into it. Fails with [`StorageError::AlreadyInitialized`] if
    /// the directory holds a state file or a temporary file. A temporary file
    /// without a state file is either an interrupted `init` or a store whose
    /// state file was lost; the two cannot be told apart, so an operator has
    /// to decide.
    pub fn init(dir: impl AsRef<Path>, id: NodeId) -> Result<Self, StorageError> {
        Self::init_with(dir, id, None)
    }

    /// [`init`](Self::init), calling `hook` at every stage of it and of later
    /// writes.
    pub fn init_with(
        dir: impl AsRef<Path>,
        id: NodeId,
        hook: Option<FaultHook>,
    ) -> Result<Self, StorageError> {
        check_platform()?;
        let given = dir.as_ref();
        match fs::metadata(given) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => {
                let source = io::Error::from(io::ErrorKind::NotADirectory);
                return Err(io_error("use as data directory", given)(source));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // A relative name of one component lives in the current
                // directory.
                let parent = match given.parent() {
                    Some(p) if !p.as_os_str().is_empty() => p,
                    _ => Path::new("."),
                };
                if !fs::metadata(parent).is_ok_and(|meta| meta.is_dir()) {
                    return Err(StorageError::MissingParent(parent.to_path_buf()));
                }
                fs::create_dir(given).map_err(io_error("create directory", given))?;
            }
            Err(e) => return Err(io_error("inspect", given)(e)),
        }
        // From here on only the resolved path is used.
        let dir = fs::canonicalize(given).map_err(io_error("resolve", given))?;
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
            hook,
        };
        storage.sync_parent()?;
        storage.install(Stored {
            id,
            state: HardState::default(),
            log: Vec::new(),
        })?;
        Ok(storage)
    }

    /// Opens the state of an initialized directory and makes it durable.
    ///
    /// Never creates a state: a missing state file is
    /// [`StorageError::Missing`], and a file that is truncated, corrupt, of
    /// an unknown format or not a valid Raft state is rejected with the
    /// corresponding error. The state is returned only after the state file,
    /// the data directory and its parent are synced; a failed sync is an
    /// error.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::open_with(dir, None)
    }

    /// [`open`](Self::open), calling `hook` at every stage of the recovery
    /// barrier and of later writes.
    pub fn open_with(dir: impl AsRef<Path>, hook: Option<FaultHook>) -> Result<Self, StorageError> {
        check_platform()?;
        let given = dir.as_ref();
        // From here on only the resolved path is used.
        let dir = match fs::canonicalize(given) {
            Ok(dir) => dir,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(StorageError::Missing(given.join(STATE_FILE)));
            }
            Err(e) => return Err(io_error("resolve", given)(e)),
        };
        let path = dir.join(STATE_FILE);
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(StorageError::Missing(path));
            }
            Err(e) => return Err(io_error("open", &path)(e)),
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(io_error("read", &path))?;
        let stored = format::decode(&bytes)?;
        validate(stored.state, &stored.log)?;

        let mut storage = Self {
            dir,
            id: stored.id,
            state: stored.state,
            log: stored.log,
            poisoned: false,
            last_error: None,
            hook,
        };
        // The file may have been renamed into place by a write that crashed
        // or failed before syncing the directory.
        file.sync_all().map_err(io_error("sync", &path))?;
        storage.reach(Stage::OpenFileSynced, &path)?;
        sync_dir(&storage.dir)?;
        storage.reach(Stage::OpenDirSynced, &storage.dir.clone())?;
        storage.sync_parent()?;
        Ok(storage)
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
        Self::recover_with(dir, config, None)
    }

    /// [`recover`](Self::recover), calling `hook` at every stage of the
    /// recovery barrier and of later writes.
    pub fn recover_with(
        dir: impl AsRef<Path>,
        config: Config,
        hook: Option<FaultHook>,
    ) -> Result<(Self, Node, Vec<Effect>), StorageError> {
        let storage = Self::open_with(dir, hook)?;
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

    /// The data directory, as resolved when the storage was created.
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
    /// any error the storage is poisoned. A resulting state that is not a
    /// valid Raft state is refused before anything is written.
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
        validate(state, &log)?;
        self.install(Stored {
            id: self.id,
            state,
            log,
        })
    }

    /// Writes `stored` to a new temporary file and renames it over the state
    /// file, syncing both; updates the in-memory copy only on success.
    fn install(&mut self, stored: Stored) -> Result<(), StorageError> {
        let bytes = format::encode(&stored);
        let path = self.dir.join(STATE_FILE);
        let temp = self.dir.join(TEMP_FILE);

        self.reach(Stage::Start, &temp)?;
        // A stale temporary file may be a link to another file, even to the
        // state file itself; writing through it would damage that file.
        // Remove the name, then create a fresh file that cannot be a link.
        match fs::remove_file(&temp) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_error("remove stale", &temp)(e)),
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
            .map_err(io_error("create", &temp))?;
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
        self.reach(Stage::DirSynced, &self.dir.clone())?;

        self.state = stored.state;
        self.log = stored.log;
        Ok(())
    }

    /// Syncs the directory that holds the data directory's entry. The data
    /// directory's path is canonical, so its parent is the real one.
    fn sync_parent(&mut self) -> Result<(), StorageError> {
        let parent = self.dir.parent().unwrap_or(&self.dir).to_path_buf();
        sync_dir(&parent)?;
        self.reach(Stage::ParentSynced, &parent)
    }

    fn reach(&mut self, stage: Stage, path: &Path) -> Result<(), StorageError> {
        match self.hook.as_mut() {
            Some(hook) => hook(stage, path).map_err(io_error("injected fault", path)),
            None => Ok(()),
        }
    }
}

/// Refuses a hard state and log that [`Node::new`] would refuse for any
/// cluster: indices must run 1, 2, 3, …, terms must be non-zero and never
/// decrease, and the last term must not be ahead of the current term.
fn validate(state: HardState, log: &[LogEntry]) -> Result<(), StorageError> {
    let mut prev = LogId::ZERO;
    for entry in log {
        let follows = prev.index.get().checked_add(1) == Some(entry.index.get())
            && entry.term != Term::ZERO
            && entry.term >= prev.term;
        if !follows {
            return Err(StorageError::Rejected(raft_core::Error::MalformedLog(
                entry.index,
            )));
        }
        prev = LogId::new(entry.term, entry.index);
    }
    if prev.term > state.current_term {
        return Err(StorageError::Rejected(raft_core::Error::LastLogTermAhead {
            last_log_term: prev.term,
            current_term: state.current_term,
        }));
    }
    Ok(())
}

fn io_error(op: &'static str, path: &Path) -> impl FnOnce(io::Error) -> StorageError {
    let path = path.to_path_buf();
    move |source| StorageError::Io { op, path, source }
}

/// Unix only: elsewhere [`sync_dir`] has no implementation that makes a
/// rename durable.
fn check_platform() -> Result<(), StorageError> {
    if cfg!(unix) {
        Ok(())
    } else {
        Err(StorageError::Unsupported)
    }
}

/// Makes renames and new entries in `dir` durable.
#[cfg(unix)]
fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(io_error("sync directory", dir))
}

/// The standard library cannot open a directory to sync it here, so no write
/// could be acknowledged; [`check_platform`] stops every constructor first.
#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> Result<(), StorageError> {
    Err(StorageError::Unsupported)
}
