//! SQLite-backed repository metadata: the file/directory tree, the
//! deduplication index, and repository settings - DESIGN-METADATA-001
//! through DESIGN-METADATA-011 in `docs/design/metadata-storage.md` and
//! `docs/design/metadata-schema-with-contents-table.md`.
//!
//! A deliberately narrow public interface - no `pub` `rusqlite::Connection`
//! constructor outside this crate's own control, no raw SQL exposed to
//! callers (DESIGN-METADATA-006) - since REQ-TREE-006's atomic-write
//! guarantee holds only because every write to this database goes through
//! curated operations, never ad hoc SQL from elsewhere in the workspace.

mod allocation;
mod backup_verification;
mod check_scope;
mod connection;
mod content;
mod damage;
mod dir_sync;
mod group;
mod lock;
mod lost;
mod migration;
mod migrations;
mod name_cache;
mod overwrite;
mod session;
mod settings;
mod space;
mod stats;
mod tree;
mod validity;
mod verification;

use std::collections::BTreeSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::Instant;

use rusqlite::{Connection, ErrorCode, OpenFlags, params};

pub use backup_verification::Verifier;
pub use check_scope::{AffectedFile, CheckCursor, CheckScope, CheckTotals, LengthProblems};
pub use content::{ChunkLocation, StoredChunk};
pub use damage::{DamageAction, DamageCheck, DamageEvent};
pub use group::GroupBounds;
pub use lock::{UnlockOutcome, WriteLock};
pub use lost::LostEntry;
pub use settings::RepositorySettings;
pub use space::SpaceReport;
pub use stats::{RepositoryStats, Stats};
pub use tree::{DeletedEntry, Entry, EntryKind, PurgeResult, SettleOutcome};
pub use validity::{BackupCheck, UnknownReason, Validity, Verification, check_backup};

// Repository on-disk layout - DESIGN-REPOSITORY-001 in
// docs/design/repository-layout.md.
const META_DIR: &str = "meta";
const META_TMP_DIR: &str = "meta.tmp";
const META_DB_FILE: &str = "repository.sqlite3";
const DATA_DIR: &str = "data";

// How many directories' name_cache entries to keep at once - DESIGN-MOUNT-017 in
// docs/design/tree-namespace-case-sensitivity.md; see that design entry and
// crates/db/src/name_cache.rs. Chosen by feel ("a small LRU cache"), not by measurement or a
// memory budget - it bounds only the number of cached directories, not the size of any one of them
// (each holds every live child of that directory, however many there are).
const NAME_CACHE_CAPACITY: usize = 16;

/// `repo_root`'s byte-store directory (DESIGN-REPOSITORY-001) - where a caller opening
/// `crates/store`'s `ByteStore` against this same repository points it.
pub fn data_dir(repo_root: &Path) -> PathBuf {
    repo_root.join(DATA_DIR)
}

/// `repo_root`'s metadata directory (DESIGN-REPOSITORY-001), alongside the database itself -
/// where a caller placing its own repository-scoped file next to it (e.g. DESIGN-MOUNT-009's
/// background write-failure log) points it.
pub fn meta_dir(repo_root: &Path) -> PathBuf {
    repo_root.join(META_DIR)
}

#[derive(Debug)]
pub enum Error {
    /// [`init_repository`] was called against a `repo_root` that already holds a repository.
    RepositoryAlreadyExists(PathBuf),
    /// [`init_repository`] was called against a `repo_root` that already exists and is not empty.
    TargetNotEmpty(PathBuf),
    /// [`open_repository`] was called against a `repo_root` with no `meta/` subdirectory - nothing
    /// ever created a repository there.
    NoRepositoryHere(PathBuf),
    /// [`adopt_repository`] was called against a `repo_root` with no `data/` directory already
    /// there - the wrong path was given, or this is not actually an existing repository's own
    /// byte store to adopt.
    NoDataDirectory(PathBuf),
    /// [`open_repository_read_only`] found the repository's schema behind the version this code
    /// expects - a read-only connection cannot run the pending migration itself (no write
    /// permission), unlike [`open_repository`], which always migrates automatically
    /// (DESIGN-METADATA-005).
    SchemaNeedsMigration(PathBuf),
    /// The stored data as a whole is not available, for the reason given, so a backup cannot be
    /// verified.
    StoreNotAvailable(String),
    /// The metadata database holds no settings. Every repository has them from the start, so the
    /// database lost them.
    NoSettings,
    /// The metadata of the repository or metadata backup at this path has a schema that only a
    /// later version of this code knows.
    SchemaTooNew(PathBuf),
    /// [`open_repository_read_only_with_medium_assertion`] was asked to assert
    /// `--assume-read-only-medium`, but the plain, unasserted read-only open succeeded anyway -
    /// the assertion was unnecessary here, and is refused rather than silently indulged
    /// (DESIGN-METADATA-013 in `docs/design/metadata-storage.md`).
    AssumedReadOnlyMediumWasUnnecessary(PathBuf),
    /// [`open_repository_read_only_with_medium_assertion`] could not open the repository, because
    /// this process cannot write to it, and `--assume-read-only-medium` was not given
    /// (DESIGN-METADATA-013 in `docs/design/metadata-storage.md`). Carries the error of the open.
    ReadOnlyMediumNotAsserted(Box<Error>),
    /// A [`Repository`] opened via [`open_repository_read_only`] was asked to perform a
    /// repository-mutating operation - refused before ever touching the read-only connection,
    /// rather than surfacing SQLite's own `SQLITE_READONLY` as a bare [`Error::Sqlite`].
    ReadOnlyRepository,
    /// No live entry with this id exists (a stale id, or one that was since soft-deleted).
    NoSuchEntry(i64),
    /// No content with this id exists.
    NoSuchContent(i64),
    /// [`Repository::record_damage`] was given a placeholder content that is not the empty content
    /// (length 0, intact hash).
    NotTheEmptyContent(i64),
    /// The entry is a file where a directory was required, or vice versa.
    WrongKind(i64),
    /// [`Repository::rmdir`] was called against a directory that still has live children
    /// (REQ-TREE-008).
    DirectoryNotEmpty(i64),
    /// [`Repository::purge_deleted_entry`] was called against an entry that exists but is still
    /// live - only a soft-deleted entry can be permanently purged.
    NotSoftDeleted(i64),
    /// The target name is already taken by another live entry in the same directory.
    EntryAlreadyExists {
        parent_id: i64,
        name: String,
    },
    /// [`Repository::rename`] would move a directory into its own subtree, which a tree cannot
    /// represent (REQ-MOUNT-009).
    WouldCreateCycle,
    /// The root entry cannot be removed.
    CannotRemoveRoot,
    /// [`restore_metadata`] was given a `backup_path` that could not be opened, or opened but does
    /// not look like a genuine dedupfs metadata backup (its `repository_settings` row could not be
    /// read) - checked before anything about the live repository is touched.
    InvalidBackup(PathBuf),
    /// [`restore_metadata`] refused a backup whose validity is unknown
    /// (DESIGN-MAINTENANCE-006), because no verifier was given. A verification would read `chunks`
    /// chunks with `bytes` bytes (DESIGN-MAINTENANCE-008).
    BackupValidityUnknown {
        reason: UnknownReason,
        chunks: u64,
        bytes: u64,
    },
    /// [`restore_metadata`] refused a backup in which more live files reference overwritten data
    /// than [`RestoreOptions::max_affected_files`] allows (DESIGN-MAINTENANCE-006).
    BackupInvalid {
        /// The affected live files, by their paths in the backup, sorted.
        live_paths: Vec<String>,
        /// [`Verification::Done`] if the answer came from a verification, which a second restore
        /// repeats. Otherwise [`Verification::NotNeeded`].
        verification: Verification,
    },
    /// A path this crate needs to pass through as SQL text (e.g. [`Repository::backup_metadata`]'s
    /// own `VACUUM INTO` target) is not valid UTF-8 - rusqlite's parameter binding has no other way
    /// to carry an arbitrary OS path through a SQL statement.
    PathNotUtf8(PathBuf),
    /// Another thread using this [`Repository`] panicked while holding its internal lock (guarding
    /// the connection and DESIGN-MOUNT-017's name cache alongside it).
    Poisoned,
    /// [`acquire_write_lock`] found the repository's write lock file already present - either
    /// genuinely held by another process, or left behind by one that exited without releasing it
    /// (DESIGN-MAINTENANCE-002 in `docs/design/repository-locking.md` deliberately does not tell
    /// the two apart here) - REQ-MAINTENANCE-004's "only one repository-mutating session runs at a
    /// time". [`unlock_stale_write_lock`] is the explicit way to check which case it actually is.
    AlreadyLocked(PathBuf),
    /// [`acquire_write_lock`] failed for a reason other than the lock already being held - most
    /// plausibly the underlying storage not actually enforcing locking at all (DESIGN-MAINTENANCE-001
    /// in `docs/design/repository-locking.md`'s "Known limitation": expected on a network-mounted
    /// repository, not on local/removable storage).
    LockUnavailable {
        path: PathBuf,
        source: std::io::Error,
    },
    /// [`acquire_write_lock`] could not even create the write lock file, and no lock file is
    /// present - most plausibly a genuine filesystem-permissions problem rather than lock
    /// contention (that case is `AlreadyLocked` instead, see `lock.rs`'s
    /// `try_acquire_write_lock`).
    LockFileInaccessible {
        path: PathBuf,
        source: std::io::Error,
    },
    /// SQLite reported a `journal_mode` other than `wal` after `configure_write_connection`
    /// requested it - e.g. an unsupported filesystem (SQLite silently falls back instead of
    /// failing outright). Carries whatever mode SQLite actually settled on.
    WalUnavailable(String),
    /// A connection-configuring `PRAGMA` (`connection::configure_write_connection`) hard-failed
    /// with a locking- or I/O-category SQLite error, rather than either succeeding or falling back
    /// silently (that case is [`Error::WalUnavailable`] instead) - observed over a WSL<->Windows 9p
    /// bridge, where the filesystem cannot support WAL's locking requirements at all. Distinct from
    /// [`Error::LockUnavailable`]/[`Error::AlreadyLocked`], which are about DESIGN-MAINTENANCE-001's
    /// separate `flock`-based write lock, not the database connection itself.
    ConnectionUnreliable(rusqlite::Error),
    /// The WAL checkpoint before the free space is built (DESIGN-DURABILITY-004) could not copy
    /// every committed change into the main database file, because another connection still reads
    /// an older snapshot.
    CheckpointIncomplete,
    /// The free space was first needed inside an open transaction, where the checkpoint that must
    /// precede it cannot run. A write session loads it before its first change.
    FreeSpaceNotLoaded,
    /// The sync before a group commit failed (DESIGN-DURABILITY-006), so the group was rolled
    /// back.
    GroupSyncFailed(std::io::Error),
    /// A failure rolled back a group of this write session, which therefore writes
    /// nothing more. Carries the message of that failure, also for every later change.
    WriteSessionFailed(String),
    /// SQLite rolled back the open group on its own, after an error such as `SQLITE_FULL`.
    GroupLost,
    /// The operation commits on its own or needs the connection outside a transaction, so it is
    /// refused while the write session commits in groups (`Repository::begin_groups`).
    InGroupMode,
    /// [`open_repository`] found a repository whose migration from Scala has not finished: the
    /// migration's progress tables still exist (DESIGN-MIGRATION-009 in
    /// `docs/design/scala-migration-tool.md`).
    MigrationUnfinished(PathBuf),
    /// [`Repository::reclaim`] failed after it had already purged entries. Those purges are
    /// committed and stay done.
    ReclaimStopped {
        purged: u64,
        reclaimed_bytes: u64,
        source: Box<Error>,
    },
    Io(std::io::Error),
    Sqlite(rusqlite::Error),
    Migration(rusqlite_migration::Error),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::RepositoryAlreadyExists(path) => {
                write!(f, "a repository already exists at {}", path.display())
            }
            Error::TargetNotEmpty(path) => {
                write!(f, "{} already exists and is not empty", path.display())
            }
            Error::NoRepositoryHere(path) => {
                write!(
                    f,
                    "no repository at {} (no meta/ directory)",
                    path.display()
                )
            }
            Error::NoDataDirectory(path) => {
                write!(
                    f,
                    "no data/ directory at {} - expected an existing repository's own byte store \
                     to already be there",
                    path.display()
                )
            }
            Error::SchemaNeedsMigration(path) => {
                write!(
                    f,
                    "the repository at {} needs a schema migration, which a read-only open cannot \
                     perform - open it once with a write-capable operation (e.g. `dfs mount \
                     --read-write`) first",
                    path.display()
                )
            }
            Error::SchemaTooNew(path) => {
                write!(
                    f,
                    "{} was written by a newer version of dfs - use that version or a later one",
                    path.display()
                )
            }
            Error::AssumedReadOnlyMediumWasUnnecessary(path) => {
                write!(
                    f,
                    "the repository at {} opened successfully without --assume-read-only-medium - \
                     drop the flag and retry",
                    path.display()
                )
            }
            Error::StoreNotAvailable(reason) => write!(
                f,
                "the stored data is not available: {reason}. The backup cannot be verified, and \
                 nothing was changed"
            ),
            Error::NoSettings => write!(f, "the metadata database holds no repository settings"),
            Error::ReadOnlyMediumNotAsserted(err) => {
                write!(
                    f,
                    "{err}. If the repository is on a read-only medium, use \
                     --assume-read-only-medium."
                )
            }
            Error::ReadOnlyRepository => {
                write!(
                    f,
                    "this repository was opened read-only; this operation needs write access"
                )
            }
            Error::NoSuchEntry(id) => write!(f, "no live entry with id {id}"),
            Error::NoSuchContent(id) => write!(f, "no content with id {id}"),
            Error::NotTheEmptyContent(id) => write!(f, "content {id} is not the empty content"),
            Error::WrongKind(id) => write!(f, "entry {id} is not the expected kind"),
            Error::DirectoryNotEmpty(id) => write!(f, "directory {id} is not empty"),
            Error::NotSoftDeleted(id) => {
                write!(
                    f,
                    "entry {id} is not soft-deleted - only a soft-deleted entry can be purged"
                )
            }
            Error::EntryAlreadyExists { parent_id, name } => {
                write!(f, "{name:?} already exists in directory {parent_id}")
            }
            Error::WouldCreateCycle => {
                write!(f, "cannot move a directory into its own subtree")
            }
            Error::CannotRemoveRoot => write!(f, "cannot remove the root entry"),
            Error::InvalidBackup(path) => {
                write!(
                    f,
                    "{} does not look like a dedupfs metadata backup",
                    path.display()
                )
            }
            Error::BackupValidityUnknown { reason, .. } => {
                write!(f, "the validity of the backup is unknown: {reason}")
            }
            Error::BackupInvalid {
                live_paths,
                verification: Verification::NotNeeded | Verification::Needed { .. },
            } => write!(
                f,
                "the backup is invalid: {} file(s) reference data that was overwritten since the \
                 backup was taken",
                live_paths.len()
            ),
            // A verification cannot tell overwritten data from damaged data, and it also counts
            // chunks it could not read (DESIGN-MAINTENANCE-008).
            Error::BackupInvalid {
                live_paths,
                verification: Verification::Done { .. },
            } => write!(
                f,
                "the backup is invalid: {} file(s) reference data that does not match its hash or \
                 could not be read",
                live_paths.len()
            ),
            Error::PathNotUtf8(path) => {
                write!(f, "{} is not valid UTF-8", path.display())
            }
            Error::Poisoned => write!(f, "an internal repository lock was poisoned"),
            Error::AlreadyLocked(path) => {
                write!(
                    f,
                    "the repository at {} is already locked for writing by another process (or, \
                     if that process crashed without releasing it, a leftover lock file) - if you \
                     are sure no other process is using this repository, run `dfs unlock` to check \
                     and clear it",
                    path.display()
                )
            }
            Error::LockUnavailable { path, source } => {
                write!(
                    f,
                    "could not acquire the write lock for the repository at {} ({source}) - this \
                     can happen on a network-mounted repository, where the underlying storage may \
                     not actually enforce locking; see README.md's \"Known Limitations\"",
                    path.display()
                )
            }
            Error::LockFileInaccessible { path, source } => {
                write!(
                    f,
                    "could not create the write lock file for the repository at {} ({source}) - \
                     most likely a filesystem-permissions problem (check that this process can \
                     create files under {}); briefly retried in case another process's release \
                     was still completing, but the failure persisted",
                    path.display(),
                    path.display()
                )
            }
            Error::WalUnavailable(mode) => {
                write!(
                    f,
                    "WAL journal mode unavailable - SQLite reports {mode:?} instead"
                )
            }
            Error::ConnectionUnreliable(source) => {
                write!(
                    f,
                    "could not open the repository's database ({source}) - this can happen on a \
                     network-mounted or WSL<->Windows-bridged filesystem, where SQLite's WAL \
                     locking is not reliably supported; run dfs from the machine where the \
                     repository physically resides. See README.md's \"Known Limitations\""
                )
            }
            Error::CheckpointIncomplete => write!(
                f,
                "could not write the database's recent changes into its main file, because \
                 another process is still reading an older state of the repository. Close other \
                 processes that use this repository and try again."
            ),
            Error::FreeSpaceNotLoaded => write!(
                f,
                "internal error: the free space must be loaded before the first change of a \
                 write session"
            ),
            Error::GroupSyncFailed(err) => write!(
                f,
                "could not flush stored data to the storage device: {err}"
            ),
            Error::WriteSessionFailed(cause) => write!(
                f,
                "this write session stopped writing and discarded its changes since the last \
                 commit, because of this failure: {cause}"
            ),
            Error::GroupLost => write!(
                f,
                "the database discarded the open group of changes on its own; nothing more is \
                 written"
            ),
            Error::InGroupMode => write!(
                f,
                "this operation is not possible while a write session commits its changes in groups"
            ),
            Error::MigrationUnfinished(path) => write!(
                f,
                "the migration from Scala into the repository at {} has not finished; run `dfs \
                 migrate-scala-repo` again to complete it. Read-only commands work meanwhile",
                path.display()
            ),
            Error::ReclaimStopped {
                purged,
                reclaimed_bytes,
                source,
            } => write!(
                f,
                "{source} (the reclaim stopped after it purged {purged} soft-deleted entries, \
                 {reclaimed_bytes} bytes)"
            ),
            Error::Io(err) => write!(f, "{err}"),
            Error::Sqlite(err) => write!(f, "{err}"),
            Error::Migration(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::Io(err)
    }
}

impl Error {
    /// The SQLite error code behind this error, if there is one.
    fn sqlite_code(&self) -> Option<ErrorCode> {
        match self {
            Error::Sqlite(err)
            | Error::ConnectionUnreliable(err)
            | Error::Migration(rusqlite_migration::Error::RusqliteError { err, .. }) => {
                err.sqlite_error_code()
            }
            _ => None,
        }
    }

    /// Whether the metadata database is damaged, is not a database, or lost its settings.
    pub fn is_database_damage(&self) -> bool {
        matches!(self, Error::NoSettings)
            || matches!(
                self.sqlite_code(),
                Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)
            )
    }

    /// Whether the operation failed because this process cannot write to the repository.
    pub fn is_missing_write_access(&self) -> bool {
        match self {
            Error::LockFileInaccessible { .. } => true,
            Error::Io(err) => matches!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem
            ),
            _ => matches!(
                self.sqlite_code(),
                Some(ErrorCode::ReadOnly | ErrorCode::CannotOpen)
            ),
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(err: rusqlite::Error) -> Self {
        Error::Sqlite(err)
    }
}

impl From<rusqlite_migration::Error> for Error {
    fn from(err: rusqlite_migration::Error) -> Self {
        Error::Migration(err)
    }
}

/// [`Repository`]'s connection and DESIGN-MOUNT-017's name cache, held together
/// behind one [`Mutex`] rather than two separately-locked fields - see [`Repository`]'s own doc
/// comment and `crates/db/src/name_cache.rs` for why: the cache's own correctness depends on never
/// being reached except while the connection is already locked, and putting both behind the same
/// `Mutex` makes that impossible to violate, rather than relying on every caller to remember it.
#[derive(Debug)]
struct Locked {
    conn: Connection,
    name_cache: name_cache::NameCache,
    /// How many write operations have run inside the currently open migration batch (see
    /// [`Repository::migration_begin_batch`]) - temporary, migration tool only.
    batch_ops: u64,
    /// `Some` once [`Repository::begin_groups`] switched this repository to commit in groups.
    group: Option<group::GroupState>,
}

/// Runs `f` inside an explicit transaction, committed only if `f` returns `Ok`. Inside a migration
/// batch ([`Repository::migration_begin_batch`]) an inner savepoint is used instead, which keeps
/// this one operation all-or-nothing without ending the enclosing batch.
///
/// In group mode (`group` is `Some`), `f` always runs in a savepoint inside the open group, which
/// is begun here if no change was made since the last commit (DESIGN-DURABILITY-001). Nothing is
/// committed here: [`Repository::end_group`] does that.
fn run_in_transaction<T>(
    conn: &mut Connection,
    batch_ops: &mut u64,
    group: Option<&mut group::GroupState>,
    f: impl FnOnce(&Connection) -> Result<T, Error>,
) -> Result<T, Error> {
    if let Some(group) = group {
        return run_in_group(conn, group, f);
    }
    if conn.is_autocommit() {
        let tx = conn.transaction()?;
        let result = f(&tx)?;
        tx.commit()?;
        return Ok(result);
    }
    let savepoint = conn.savepoint()?;
    let result = f(&savepoint)?;
    savepoint.commit()?;
    *batch_ops += 1;
    Ok(result)
}

/// The group-mode branch of [`run_in_transaction`].
fn run_in_group<T>(
    conn: &mut Connection,
    group: &mut group::GroupState,
    f: impl FnOnce(&Connection) -> Result<T, Error>,
) -> Result<T, Error> {
    if let Some(err) = group.stopped_error() {
        return Err(err);
    }
    match group.open {
        // SQLite ends the whole transaction on its own after some errors (SQLITE_FULL,
        // SQLITE_IOERR and others), not only the failing statement. Opening a new group here would
        // silently drop every earlier change of the lost one.
        Some(_) if conn.is_autocommit() => {
            lose_group(conn, group, Error::GroupLost.to_string());
            return Err(Error::GroupLost);
        }
        Some(_) => {}
        None => {
            // The first group of a session commits the flag on its own before it begins, so the
            // flag is durable before the session commits any change (DESIGN-DURABILITY-005).
            if !group.session_marked {
                let tx = conn.transaction()?;
                session::mark_open(&tx)?;
                tx.commit()?;
                group.session_marked = true;
            }
            conn.execute_batch("BEGIN")?;
            group.open = Some(group::OpenGroup::new(Instant::now()));
        }
    }
    let result = (|| {
        let savepoint = conn.savepoint()?;
        let result = f(&savepoint)?;
        savepoint.commit()?;
        Ok(result)
    })();
    if conn.is_autocommit() {
        // The caller learns that the session stopped, with the failure that caused it, so it
        // does not mistake the failure for one of this change alone.
        let cause = result.err().unwrap_or(Error::GroupLost).to_string();
        lose_group(conn, group, cause.clone());
        return Err(Error::WriteSessionFailed(cause));
    }
    if result.is_ok()
        && let Some(open) = group.open.as_mut()
    {
        open.last_change = Instant::now();
    }
    result
}

/// Marks the session failed for `cause` after its open group was rolled back, and resolves the
/// entries whose changes the group lost (DESIGN-DURABILITY-006). The first cause is kept. The
/// caller empties the name cache, which may hold entries that the rollback removed.
fn lose_group(conn: &Connection, group: &mut group::GroupState, cause: String) {
    group.open = None;
    let touched = std::mem::take(&mut group.touched);
    group.lost.extend(lost::resolve(conn, &touched));
    group.failure.get_or_insert(cause);
}

/// Builds the byte store's free space and loads the overwrite record (DESIGN-STORE-006,
/// DESIGN-MAINTENANCE-004) if that did not happen yet. Returns the report of the build, or `None`
/// if the space existed already. The build is preceded by a full WAL checkpoint, so that every
/// commit which freed space is durable before any of that space can be handed out
/// (DESIGN-DURABILITY-004 in `docs/design/durable-group-commit.md`). The checkpoint cannot run
/// inside an open transaction, so a first build there is refused. The caller holds the connection
/// lock, which comes before the space lock. Once `built` is set, this returns at once without the
/// space lock, so a caller holding the connection lock never waits for a running announcement
/// (DESIGN-DURABILITY-003).
fn ensure_space(
    conn: &Connection,
    space: &Mutex<Option<space::Space>>,
    built: &AtomicBool,
    repo_root: &Path,
) -> Result<Option<SpaceReport>, Error> {
    if built.load(Ordering::Acquire) {
        return Ok(None);
    }
    // Only the first build gets here. It runs under the connection lock, and so do the syncs of the
    // record that it may need: creating, raising, compacting. A write session builds the space
    // through `Repository::load_free_space` when it starts, before it serves any client or
    // reserves anything, so nothing waits for those syncs and no announcement can be running yet.
    let mut space = space.lock().map_err(|_| Error::Poisoned)?;
    if space.is_some() {
        return Ok(None);
    }
    if !conn.is_autocommit() {
        return Err(Error::FreeSpaceNotLoaded);
    }
    connection::checkpoint_full(conn)?;
    let (space_built, report) = space::Space::build(conn, repo_root, space::now_millis())?;
    *space = Some(space_built);
    built.store(true, Ordering::Release);
    Ok(Some(report))
}

/// Writes `counter`, the overwrite record's highest sequence number and identity, into the
/// settings, inside the group that is about to commit (DESIGN-MAINTENANCE-005). Nothing without a
/// record.
fn write_overwrite_counter(conn: &Connection, counter: Option<(i64, i64)>) -> Result<(), Error> {
    let Some((sequence, identity)) = counter else {
        return Ok(());
    };
    conn.execute(
        "UPDATE repository_settings SET overwrite_counter = ?1, overwrite_record_id = ?2 \
         WHERE id = 1",
        (sequence, identity),
    )?;
    Ok(())
}

/// A handle to an existing, open repository.
///
/// Holds one connection for its whole lifetime, behind a mutex, rather than opening a fresh one
/// per call - DESIGN-METADATA-003's "one coordinated writer" model requires exactly that for
/// writes. A [`Repository`] from [`open_repository`] shares that same connection/lock between
/// reads and writes; one from [`open_repository_read_only`] holds a genuinely read-only
/// connection instead and refuses any mutating call outright (see `with_transaction` below) -
/// DESIGN-METADATA-003's eventual split of reads onto their own, unlocked connection(s) is still
/// only this one-connection-per-`Repository` step, not that fuller design.
#[derive(Debug)]
pub struct Repository {
    settings: RepositorySettings,
    /// The repository root, where the overwrite record lives (DESIGN-MAINTENANCE-004).
    repo_root: PathBuf,
    locked: Mutex<Locked>,
    /// The byte store's free ranges and the overwrite record, `None` until first needed. Built by
    /// [`Repository::load_free_space`] or by the first reservation. The free ranges only ever
    /// shrink after that: they never learn about space freed later (DESIGN-STORE-006). Locked
    /// after `locked`, never before.
    space: Mutex<Option<space::Space>>,
    /// Set once `space` is built, and never cleared. Lets a caller that holds `locked` skip the
    /// space lock when the space exists already.
    space_built: AtomicBool,
    read_only: bool,
    /// Notified whenever a group stops closing (DESIGN-DURABILITY-003), so that chunk inserts
    /// waiting in [`Self::insert_chunk`] continue.
    group_changed: Condvar,
}

impl Repository {
    pub fn settings(&self) -> RepositorySettings {
        self.settings
    }

    /// This connection's current `PRAGMA cache_size`, in bytes - DESIGN-MEMORY-001's reserve for
    /// the database connection's own memory, in `docs/design/ram-budget.md`.
    pub fn cache_size_bytes(&self) -> Result<u64, Error> {
        self.with_connection(|conn, _| connection::cache_size_bytes(conn))
    }

    /// Overrides this connection's `PRAGMA cache_size`, in SQLite's own units (positive: a page
    /// count; negative: an approximate byte budget in KiB) - REQ-OPERABILITY-006's operator
    /// override for DESIGN-MEMORY-001's RAM-budget reserve, in `docs/design/ram-budget.md`. Without
    /// a call to this, the connection keeps SQLite's own built-in default.
    pub fn set_cache_size(&self, cache_size: i64) -> Result<(), Error> {
        self.with_connection(|conn, _| connection::set_cache_size(conn, cache_size))
    }

    fn with_connection<T>(
        &self,
        f: impl FnOnce(&Connection, &mut name_cache::NameCache) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        let Locked {
            conn, name_cache, ..
        } = &mut *locked;
        f(conn, name_cache)
    }

    /// Like [`Self::with_connection`], but runs `f` inside an explicit transaction, committed only
    /// if `f` returns `Ok` - a multi-statement operation either lands as a whole or not at all,
    /// rather than leaving a partial result behind if interrupted partway through (a crash, a
    /// panic unwinding through `f`, `rusqlite::Transaction`'s own drop-without-commit rollback).
    ///
    /// Every mutating [`Repository`] method goes through this one choke point, so a
    /// [`open_repository_read_only`] connection is refused here, before ever touching the
    /// connection itself, rather than letting each call site rediscover SQLite's own
    /// `SQLITE_READONLY` independently.
    fn with_transaction<T>(
        &self,
        f: impl FnOnce(&Connection, &mut name_cache::NameCache) -> Result<T, Error>,
    ) -> Result<T, Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        Self::run_locked(&mut locked, f)
    }

    /// The part of [`Self::with_transaction`] after the lock is taken.
    fn run_locked<T>(
        locked: &mut MutexGuard<'_, Locked>,
        f: impl FnOnce(&Connection, &mut name_cache::NameCache) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let Locked {
            conn,
            name_cache,
            batch_ops,
            group,
            ..
        } = &mut **locked;
        let failed_before = group.as_ref().is_some_and(group::GroupState::is_failed);
        let result = run_in_transaction(conn, batch_ops, group.as_mut(), |tx| f(tx, name_cache));
        if !failed_before && group.as_ref().is_some_and(group::GroupState::is_failed) {
            // The open group was rolled back; the cache may name entries that no longer exist.
            name_cache.clear();
        }
        result
    }

    /// Like [`Self::with_transaction`] for a change of the tree. `f` also returns where the change
    /// happened. In group mode, that place is recorded for the open group under the same lock
    /// hold as the change, so no commit can fall between the two (DESIGN-DURABILITY-006).
    fn with_tree_change<T, R: IntoIterator<Item = lost::Touched>>(
        &self,
        f: impl FnOnce(&Connection, &mut name_cache::NameCache) -> Result<(T, R), Error>,
    ) -> Result<T, Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        let (value, touched) = Self::run_locked(&mut locked, f)?;
        if let Some(group) = locked.group.as_mut()
            && group.open.is_some()
        {
            group.touched.extend(touched);
        }
        Ok(value)
    }

    /// The entries whose changes were in the group that this session rolled back
    /// (DESIGN-DURABILITY-006), sorted by path. Empty while the session has not failed, and
    /// outside group mode.
    pub fn lost_entries(&self) -> Result<Vec<LostEntry>, Error> {
        let locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        Ok(locked
            .group
            .as_ref()
            .map(|group| group.lost.clone())
            .unwrap_or_default())
    }

    /// Switches this repository to commit in groups (DESIGN-DURABILITY-001): from now on, every
    /// change enters the open group, and only [`Self::end_group`] commits. Dropping the repository
    /// with an open group rolls that group back.
    pub fn begin_groups(&self) -> Result<(), Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        locked.group.get_or_insert_with(group::GroupState::default);
        Ok(())
    }

    /// Fails with [`Error::InGroupMode`] once [`Self::begin_groups`] was called. For operations
    /// that commit on their own or need the connection outside a transaction.
    fn refuse_in_group_mode(&self) -> Result<(), Error> {
        let locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        if locked.group.is_some() {
            return Err(Error::InGroupMode);
        }
        Ok(())
    }

    /// Whether the open group reached one of `bounds` at `now` (DESIGN-DURABILITY-002). `false`
    /// without an open group, while the group is closing, and outside group mode. Fails with
    /// [`Error::WriteSessionFailed`] once the session stopped writing, whichever call found the
    /// failure.
    pub fn group_due(&self, now: Instant, bounds: &GroupBounds) -> Result<bool, Error> {
        let locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        let Some(group) = locked.group.as_ref() else {
            return Ok(false);
        };
        if let Some(err) = group.stopped_error() {
            return Err(err);
        }
        Ok(!group.closing && group.open.is_some_and(|open| open.is_due(now, bounds)))
    }

    /// Ends the open group: calls `sync`, which must make every chunk byte written so far durable,
    /// and then commits (DESIGN-DURABILITY-001). The connection lock is not held while `sync` runs,
    /// so other changes continue meanwhile, except chunk inserts, which wait for the commit
    /// (DESIGN-DURABILITY-003). Without an open group, returns at once without calling `sync`.
    ///
    /// If `sync` or the commit fails, the group is rolled back, and every later change of this
    /// session fails with [`Error::WriteSessionFailed`].
    pub fn end_group(&self, sync: impl FnOnce() -> std::io::Result<()>) -> Result<(), Error> {
        self.end_group_or_session(sync, false)
    }

    /// Ends the write session regularly: like [`Self::end_group`], and the commit also clears the
    /// "write session open" flag that the first group of this session set (DESIGN-DURABILITY-005).
    /// Without an open group, the flag is cleared in a commit of its own, without calling `sync`:
    /// every earlier group was synced before it was committed. A later change of this repository
    /// begins a new session, whose first group sets the flag again.
    pub fn end_session(&self, sync: impl FnOnce() -> std::io::Result<()>) -> Result<(), Error> {
        self.end_group_or_session(sync, true)
    }

    /// [`Self::end_group`], and with `end_session` also [`Self::end_session`].
    fn end_group_or_session(
        &self,
        sync: impl FnOnce() -> std::io::Result<()>,
        end_session: bool,
    ) -> Result<(), Error> {
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        while locked.group.as_ref().is_some_and(|group| group.closing) {
            locked = self
                .group_changed
                .wait(locked)
                .map_err(|_| Error::Poisoned)?;
        }
        {
            let Locked { conn, group, .. } = &mut *locked;
            let Some(group) = group.as_mut() else {
                return Ok(());
            };
            if let Some(err) = group.stopped_error() {
                return Err(err);
            }
            if group.open.is_none() {
                if end_session && group.session_marked {
                    session::clear(conn)?;
                    group.session_marked = false;
                }
                return Ok(());
            }
            if conn.is_autocommit() {
                lose_group(conn, group, Error::GroupLost.to_string());
                locked.name_cache.clear();
                return Err(Error::GroupLost);
            }
            group.closing = true;
        }
        drop(locked);

        let sync_result = sync()
            .map_err(Error::GroupSyncFailed)
            .and_then(|()| self.raise_high_water());

        let Ok(mut locked) = self.locked.lock() else {
            // Waiting inserts must not sleep forever; they find the lock poisoned as well.
            self.group_changed.notify_all();
            return Err(Error::Poisoned);
        };
        let Locked {
            conn,
            group,
            name_cache,
            ..
        } = &mut *locked;
        let group = group
            .as_mut()
            .expect("group mode is never switched off once begun");
        let result = match (sync_result, group.stopped_error()) {
            // Another change found the closing group discarded by SQLite while the sync ran.
            (_, Some(err)) => Err(err),
            // The flag is cleared only after the final sync succeeded, in the same commit
            // (DESIGN-DURABILITY-005).
            (Ok(counter), None) => write_overwrite_counter(conn, counter)
                .and_then(|()| {
                    if end_session {
                        session::clear(conn)
                    } else {
                        Ok(())
                    }
                })
                .and_then(|()| conn.execute_batch("COMMIT").map_err(Error::from)),
            (Err(err), None) => Err(err),
        };
        group.closing = false;
        match &result {
            Ok(()) => {
                group.open = None;
                group.touched.clear();
                if end_session {
                    group.session_marked = false;
                }
            }
            Err(err) => {
                if !conn.is_autocommit() {
                    // A failed rollback leaves nothing better to do: the session stops anyway,
                    // and dropping the connection rolls back what is still open.
                    let _ = conn.execute_batch("ROLLBACK");
                }
                lose_group(conn, group, err.to_string());
                name_cache.clear();
            }
        }
        drop(locked);
        self.group_changed.notify_all();
        result
    }

    /// Raises the high-water mark of the overwrite record to the end of every range handed out so
    /// far, holding only the space lock (DESIGN-MAINTENANCE-004). Every chunk of the closing group
    /// lies in space reserved before now, so the mark covers it. Returns the record's highest
    /// sequence number and identity for the commit, `None` without a record. That number covers
    /// every announcement of the group's chunks, which all happened before now.
    fn raise_high_water(&self) -> Result<Option<(i64, i64)>, Error> {
        let mut space = self.space.lock().map_err(|_| Error::Poisoned)?;
        let Some(space) = space.as_mut() else {
            return Ok(None);
        };
        space.record.raise_high_water(space.max_stop_handed_out)?;
        Ok(Some((space.record.highest_seq(), space.record.id())))
    }

    /// Whether the "write session open" flag is set (DESIGN-DURABILITY-005). The flag is committed
    /// when the first group of a write session begins and cleared by its regular end, so outside a
    /// running session `true` means that the last session did not end regularly.
    pub fn write_session_open(&self) -> Result<bool, Error> {
        self.with_connection(|conn, _cache| session::is_open(conn))
    }

    /// Clears the "write session open" flag once the recovery check has dealt with what it found
    /// (DESIGN-DURABILITY-005). Fails with [`Error::InGroupMode`] once [`Self::begin_groups`] was
    /// called.
    pub fn clear_write_session(&self) -> Result<(), Error> {
        self.refuse_in_group_mode()?;
        self.with_transaction(|conn, _cache| session::clear(conn))
    }

    /// Builds the byte store's free-space list (DESIGN-STORE-006) now if it does not exist yet,
    /// after a full WAL checkpoint (DESIGN-DURABILITY-004). Write sessions - `ingest`, a read-write
    /// mount - call this when they start, after acquiring the write lock: the first reservation
    /// would build the list itself, but not inside an open transaction, where the checkpoint cannot
    /// run. Fails with [`Error::CheckpointIncomplete`] if another connection still reads an older
    /// snapshot. A read-only repository never reserves, so this does nothing there.
    ///
    /// It also loads the overwrite record (DESIGN-MAINTENANCE-004), or creates it in a repository
    /// that has none yet. The report tells whether the record had to be replaced, or dropped
    /// entries because of its size. A second call reports nothing.
    pub fn load_free_space(&self) -> Result<SpaceReport, Error> {
        if self.read_only {
            return Ok(SpaceReport::default());
        }
        let locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        Ok(ensure_space(
            &locked.conn,
            &self.space,
            &self.space_built,
            &self.repo_root,
        )?
        .unwrap_or_default())
    }

    /// Looks up the live entry at `path` (`/`-separated, e.g. `/a/b`; `/` itself resolves to the
    /// root). `Ok(None)` if any path component does not exist (or is soft-deleted) - not itself
    /// an error, since "does this path exist" is a legitimate question to ask.
    pub fn resolve_path(&self, path: &str) -> Result<Option<Entry>, Error> {
        self.with_connection(|conn, cache| tree::resolve_path(conn, cache, path))
    }

    /// Lists the live, direct children of the directory entry `parent_id`, each paired with its
    /// own [`Entry`] (so a caller gets kind/size/mtime without a separate lookup per child).
    pub fn list_children(&self, parent_id: i64) -> Result<Vec<(String, Entry)>, Error> {
        self.with_connection(|conn, _cache| tree::list_children(conn, parent_id))
    }

    /// REQ-QUERY-002: live entries anywhere in the repository whose own name matches
    /// `name_pattern` (`*`/`?` wildcards, case-insensitive), each paired with its own full path
    /// from the root.
    pub fn find(&self, name_pattern: &str) -> Result<Vec<(String, Entry)>, Error> {
        self.with_connection(|conn, _cache| tree::find(conn, name_pattern))
    }

    /// REQ-QUERY-003: repository-wide item counts and size statistics. Repository age is not part
    /// of this - read it directly from [`Self::settings`] instead.
    pub fn stats(&self) -> Result<Stats, Error> {
        self.with_connection(|conn, _cache| stats::stats(conn))
    }

    /// REQ-QUERY-003: item counts and size statistics scoped to the live directory `dir_id`'s own
    /// recursive descendants - `dir_id` itself is not counted.
    pub fn stats_for(&self, dir_id: i64) -> Result<Stats, Error> {
        self.with_connection(|conn, _cache| stats::stats_for(conn, dir_id))
    }

    /// REQ-QUERY-003: the repository-wide storage and metadata figures that no path scope has.
    pub fn repository_stats(&self) -> Result<RepositoryStats, Error> {
        self.with_connection(|conn, _cache| stats::repository_stats(conn))
    }

    /// REQ-MAINTENANCE-001: backs up this repository's metadata to a fresh, self-contained SQLite
    /// file at `target_path`, which must not already exist. Read-only - SQLite's `VACUUM INTO`
    /// needs no write access to the source database - so this neither blocks nor is blocked by a
    /// concurrent mutating operation (REQ-MAINTENANCE-004), and works whether this `Repository`
    /// was itself opened read-only or read-write.
    ///
    /// When this returns, the backup is durable, as far as the file system of `target_path` allows
    /// it (DESIGN-DURABILITY-008 in `docs/design/durable-group-commit.md`). The file is written under a temporary name next to `target_path` and appears under its
    /// own name only once it is complete.
    // SQLite removes its rollback journal at the end without a flush of the directory. After a
    // power loss, the journal can be back. SQLite then takes the finished backup for an interrupted
    // one and rolls it back to an empty file. A journal of the temporary name does not match the
    // renamed backup. That holds even where the directory cannot be flushed.
    pub fn backup_metadata(&self, target_path: &Path) -> Result<(), Error> {
        self.refuse_in_group_mode()?;
        if target_path.exists() {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("{} already exists", target_path.display()),
            )));
        }
        let temp_path = with_name_suffix(target_path, ".dfs-backup-tmp");
        let temp = temp_path
            .to_str()
            .ok_or_else(|| Error::PathNotUtf8(target_path.to_path_buf()))?;
        // An interrupted earlier backup to the same path can have left them behind.
        remove_database_files(&temp_path);
        let written = self
            .with_connection(|conn, _cache| {
                conn.execute("VACUUM INTO ?1", params![temp])?;
                Ok(())
            })
            .and_then(|()| Ok(fs::rename(&temp_path, target_path)?));
        if let Err(err) = written {
            remove_database_files(&temp_path);
            return Err(err);
        }
        dir_sync::sync_dir_where_possible(dir_sync::parent_of(target_path))?;
        Ok(())
    }

    /// REQ-MAINTENANCE-003: compacts this repository's metadata store, reclaiming space freed by
    /// past deletions - `PRAGMA incremental_vacuum`, since this repository's database is always
    /// created with `auto_vacuum = INCREMENTAL` (`connection::configure_write_connection`). Unlike
    /// a full `VACUUM` (which rewrites the entire database file under a long exclusive lock),
    /// incremental vacuum only moves already-free pages to the end of the file and truncates them
    /// off, in ordinary write transactions - no long exclusive lock, matching REQ-MAINTENANCE-003's
    /// own requirement. Refuses a `Repository` opened read-only, the same as every other mutating
    /// method.
    pub fn compact(&self) -> Result<CompactionResult, Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        self.refuse_in_group_mode()?;
        self.with_connection(|conn, _cache| {
            let before_bytes = database_size_bytes(conn)?;
            conn.execute_batch("PRAGMA incremental_vacuum;")?;
            let after_bytes = database_size_bytes(conn)?;
            Ok(CompactionResult {
                before_bytes,
                after_bytes,
            })
        })
    }

    /// REQ-TREE-009's `[deleted]` addressing: `parent_id`'s own soft-deleted children.
    /// `parent_id` may itself be a live directory or an already soft-deleted one - REQ-TREE-008
    /// guarantees a soft-deleted directory's own children are always soft-deleted too, so nested
    /// `[deleted]` navigation keeps working the same way one level down.
    pub fn list_deleted_children(
        &self,
        parent_id: i64,
    ) -> Result<Vec<(String, DeletedEntry)>, Error> {
        self.with_connection(|conn, _cache| tree::list_deleted_children(conn, parent_id))
    }

    /// Creates a new, empty directory named `name` inside the directory `parent_id`, bumping its
    /// parent's modification time (REQ-TREE-005). Returns the new entry's id.
    pub fn mkdir(&self, parent_id: i64, name: &str, time_millis: i64) -> Result<i64, Error> {
        self.with_tree_change(|conn, cache| {
            let id = tree::mkdir(conn, cache, parent_id, name, time_millis)?;
            Ok((id, lost::touched(conn, id)?))
        })
    }

    /// Inserts one `tree_entries` row exactly as given, without any of [`Self::mkdir`]/
    /// [`Self::settle_file`]'s own liveness/collision bookkeeping or parent-touching -
    /// DESIGN-MIGRATION-007 in `docs/design/scala-migration-tool.md`. Returns the new entry's id.
    ///
    /// Temporary - exists only for the Scala-repository migration tool; remove this method along
    /// with it, see DESIGN-MIGRATION-007's own removal note.
    pub fn insert_migrated_entry(
        &self,
        parent_id: i64,
        name: &str,
        time_millis: i64,
        deleted_at: Option<i64>,
        content_id: Option<i64>,
    ) -> Result<i64, Error> {
        self.with_transaction(|conn, _cache| {
            tree::insert_migrated_entry(conn, parent_id, name, time_millis, deleted_at, content_id)
        })
    }

    /// Soft-deletes the directory entry `id` (REQ-TREE-002), refusing if it still has live
    /// children (REQ-TREE-008). Bumps its parent's modification time.
    pub fn rmdir(&self, id: i64, time_millis: i64) -> Result<(), Error> {
        self.with_tree_change(|conn, cache| {
            let touched = lost::touched(conn, id)?;
            tree::rmdir(conn, cache, id, time_millis)?;
            Ok(((), touched))
        })
    }

    /// Soft-deletes the live file entry `id` (REQ-TREE-002). Bumps its parent's modification
    /// time - unlike DESIGN-MOUNT-011's pure content overwrite, removing a name is a structural
    /// change (REQ-TREE-005). A directory at `id` is refused.
    pub fn unlink_file(&self, id: i64, time_millis: i64) -> Result<(), Error> {
        self.with_tree_change(|conn, cache| {
            let touched = lost::touched(conn, id)?;
            tree::unlink_file(conn, cache, id, time_millis)?;
            Ok(((), touched))
        })
    }

    /// Permanently removes the soft-deleted entry `id` - REQ-CLI-003's `--purge` case, addressed
    /// through REQ-TREE-009's `[deleted]` resolution rather than a live path. Refuses an `id` that
    /// does not exist or is still live. If it is a directory with soft-deleted children and
    /// `recursive` is `false`, refuses with [`Error::DirectoryNotEmpty`]; with `recursive` `true`,
    /// they are purged along with it (REQ-TREE-008 guarantees none of them are live). Also performs
    /// REQ-STORAGE-004's reclaim cascade immediately, scoped to what this purge just orphaned - see
    /// [`PurgeResult`] and `tree::purge_deleted_entry`'s own doc comment.
    pub fn purge_deleted_entry(&self, id: i64, recursive: bool) -> Result<PurgeResult, Error> {
        self.with_tree_change(|conn, _cache| {
            let touched = lost::touched(conn, id)?;
            Ok((tree::purge_deleted_entry(conn, id, recursive)?, touched))
        })
    }

    /// REQ-STORAGE-004's bulk sweep: purges every soft-deleted entry that has stayed soft-deleted
    /// for at least `min_age_millis`, as measured against `now_millis` (`deleted_at <=
    /// now_millis - min_age_millis`), reclaiming the storage each purge frees along the way (see
    /// [`Self::purge_deleted_entry`], which this calls once per qualifying entry, each its own
    /// transaction - a repository-wide sweep is not one giant transaction, the same reasoning
    /// [`Self::compact`] already follows). A directory that qualifies purges its own descendants
    /// with it regardless of their individual ages, the same as a single `--purge` on that
    /// directory would - REQ-TREE-008 already guarantees they are all soft-deleted too. A qualifying
    /// entry found to already be gone by the time its own turn comes (purged earlier in this same
    /// sweep, as another qualifying entry's descendant) is skipped rather than treated as an error.
    ///
    /// Unless `include_damaged` is `true`, a qualifying entry is kept if it or one of its
    /// descendants has content that is in [`Self::known_damaged_contents`] (DESIGN-INTEGRITY-004 in
    /// `docs/design/damaged-data.md`), and counted in [`ReclaimResult::kept_damaged`].
    ///
    /// Afterwards, it deletes every chunk that no content links (DESIGN-STORE-009 in
    /// `docs/design/byte-store.md`), counted in [`ReclaimResult::unlinked_bytes`]. A write session
    /// holds the chunks of its files in progress unlinked, so no write session may run meanwhile:
    /// the caller holds the repository's write lock, and this repository must not commit in groups
    /// ([`Error::InGroupMode`]).
    ///
    /// Every purge commits on its own. An error after the first purge therefore comes as
    /// [`Error::ReclaimStopped`], which reports the purges already done.
    pub fn reclaim(
        &self,
        now_millis: i64,
        min_age_millis: i64,
        include_damaged: bool,
    ) -> Result<ReclaimResult, Error> {
        self.refuse_in_group_mode()?;
        let cutoff = now_millis - min_age_millis;
        let ids: Vec<i64> = self.with_connection(|conn, _cache| {
            conn.prepare(
                "SELECT id FROM tree_entries WHERE deleted_at IS NOT NULL AND deleted_at <= ?1",
            )?
            .query_map(params![cutoff], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(Error::from)
        })?;

        let damaged = if include_damaged {
            BTreeSet::new()
        } else {
            self.known_damaged_contents()?
        };

        let mut result = ReclaimResult::default();
        for id in ids {
            let keep = !damaged.is_empty()
                && self
                    .with_connection(|conn, _cache| damage::subtree_uses_one_of(conn, id, &damaged))
                    .map_err(|err| result.stopped(err))?;
            if keep {
                result.kept_damaged += 1;
                continue;
            }
            match self.purge_deleted_entry(id, true) {
                Ok(purge) => {
                    result.purged += 1 + purge.descendants;
                    result.reclaimed_bytes += purge.reclaimed_bytes;
                }
                Err(Error::NoSuchEntry(_)) => {}
                Err(err) => return Err(result.stopped(err)),
            }
        }
        result.unlinked_bytes = self
            .delete_unlinked_chunks()
            .map_err(|err| result.stopped(err))?;
        Ok(result)
    }

    /// The last step of [`Self::reclaim`]. Checks for group mode under the same lock hold as the
    /// deletion, so no write session can begin in between.
    fn delete_unlinked_chunks(&self) -> Result<u64, Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        if locked.group.is_some() {
            return Err(Error::InGroupMode);
        }
        Self::run_locked(&mut locked, |conn, _cache| {
            content::delete_unlinked_chunks(conn)
        })
    }

    /// Looks up the live entry by its own id, rather than by path - `Ok(None)` if it does not
    /// exist or is soft-deleted, the same as [`Self::resolve_path`].
    pub fn entry_by_id(&self, id: i64) -> Result<Option<Entry>, Error> {
        self.with_connection(|conn, _cache| tree::get_by_id(conn, id))
    }

    /// Looks up the soft-deleted entry by its own id - `Ok(None)` if it does not exist or is
    /// live, the mirror image of [`Self::entry_by_id`].
    pub fn deleted_entry_by_id(&self, id: i64) -> Result<Option<DeletedEntry>, Error> {
        self.with_connection(|conn, _cache| tree::deleted_entry_by_id(conn, id))
    }

    /// A soft-deleted entry's own stored name - REQ-MOUNT-012's `--restore-original-names`.
    /// `Ok(None)` if `id` does not exist or is live.
    pub fn deleted_name_by_id(&self, id: i64) -> Result<Option<String>, Error> {
        self.with_connection(|conn, _cache| tree::deleted_name_by_id(conn, id))
    }

    /// The live entry `id`'s current `(parent_id, name)` - `None` if it does not exist or is
    /// soft-deleted, reflecting any `rename` since `id` was first obtained.
    pub fn parent_and_name(&self, id: i64) -> Result<Option<(i64, String)>, Error> {
        self.with_connection(|conn, _cache| tree::parent_and_name(conn, id))
    }

    /// Settles a background write job's already-resolved content (see [`Self::find_or_create_content`])
    /// into the tree as a file named `name` inside `parent_id` - DESIGN-METADATA-008/
    /// DESIGN-MOUNT-011 in `docs/design/mount-write-path.md`. If a live entry already occupies
    /// that name, it is soft-deleted first and the new entry becomes a separate REQ-TREE-004
    /// history entry for that path, rather than updating the existing row's `content_id` in
    /// place; a directory at that name is refused. Returns the new entry's id.
    pub fn settle_file(
        &self,
        parent_id: i64,
        name: &str,
        time_millis: i64,
        content_id: i64,
    ) -> Result<i64, Error> {
        self.with_tree_change(|conn, cache| {
            let id = tree::settle_file(conn, cache, parent_id, name, time_millis, content_id)?;
            Ok((id, lost::touched(conn, id)?))
        })
    }

    /// Commits a background settle job's finished content against `base_row_id`, re-verified live
    /// right now rather than trusted from whenever the job was submitted - DESIGN-MOUNT-015's fix.
    /// See `tree::settle_pending_write`'s own doc comment for the exact re-verification rules.
    pub fn settle_pending_write(
        &self,
        base_row_id: i64,
        time_millis: i64,
        content_id: i64,
        collapsible_placeholder_id: Option<i64>,
    ) -> Result<SettleOutcome, Error> {
        self.with_tree_change(|conn, cache| {
            let touched = lost::touched(conn, base_row_id)?;
            let outcome = tree::settle_pending_write(
                conn,
                cache,
                base_row_id,
                time_millis,
                content_id,
                collapsible_placeholder_id,
            )?;
            Ok((outcome, touched))
        })
    }

    /// Looks up an already-known chunk by its own `(length, hash)` - REQ-STORAGE-002.
    pub fn find_chunk(&self, length: i64, hash: &[u8]) -> Result<Option<i64>, Error> {
        self.with_connection(|conn, _cache| content::find_chunk(conn, length, hash))
    }

    /// Reserves storage for `length` bytes of a chunk not already known (caller already checked
    /// [`Self::find_chunk`] returned `None`) - DESIGN-STORE-003 in `docs/design/byte-store.md`.
    /// Returns the exact `(start, stop)` ranges to write the bytes into through `crates/store`, in
    /// order. Changes nothing in the database: the caller writes the bytes first and then records
    /// the chunk with [`Self::insert_chunk`] (DESIGN-DURABILITY-001 in
    /// `docs/design/durable-group-commit.md`). Ranges that are never recorded stay unused until the
    /// session ends (DESIGN-STORE-006).
    ///
    /// Space below the high-water mark is announced in the overwrite record before it is returned
    /// (DESIGN-MAINTENANCE-004). The announcement syncs the record without holding the connection
    /// lock, so other operations continue meanwhile.
    pub fn reserve_chunk_space(&self, length: i64) -> Result<Vec<(u64, u64)>, Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        {
            let locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
            // A stopped session writes nothing more (DESIGN-DURABILITY-006), not even chunk bytes.
            if let Some(err) = locked
                .group
                .as_ref()
                .and_then(group::GroupState::stopped_error)
            {
                return Err(err);
            }
            ensure_space(
                &locked.conn,
                &self.space,
                &self.space_built,
                &self.repo_root,
            )?;
        }
        let mut space = self.space.lock().map_err(|_| Error::Poisoned)?;
        space
            .as_mut()
            .expect("ensure_space built it above, and nothing removes it")
            .reserve(length as u64, space::now_millis())
    }

    /// Records a chunk whose bytes were already written to `ranges` from
    /// [`Self::reserve_chunk_space`]. Returns its id. If a chunk with the same `(length, hash)`
    /// exists by now, for example because another writer stored the same bytes concurrently,
    /// returns that chunk's id and leaves `ranges` unused.
    pub fn insert_chunk(
        &self,
        length: i64,
        hash: &[u8],
        ranges: &[(u64, u64)],
    ) -> Result<i64, Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        // While a group is closing, its sync covers only the bytes written before it began. A
        // chunk row inserted now could describe bytes written after that, so it waits for the
        // next group (DESIGN-DURABILITY-003).
        while locked
            .group
            .as_ref()
            .is_some_and(|group| group.closing && !group.is_failed())
        {
            #[cfg(test)]
            if let Some(group) = locked.group.as_mut() {
                group.insert_waits += 1;
            }
            locked = self
                .group_changed
                .wait(locked)
                .map_err(|_| Error::Poisoned)?;
        }
        let id = Self::run_locked(&mut locked, |conn, _cache| {
            content::insert_chunk(conn, length, hash, ranges)
        })?;
        if let Some(open) = locked.group.as_mut().and_then(|group| group.open.as_mut()) {
            open.new_chunk_bytes += length as u64;
        }
        Ok(id)
    }

    /// Records a chunk not already known whose bytes already exist at `extents`, rather than
    /// deciding where to put them - DESIGN-MIGRATION-006 in `docs/design/scala-migration-tool.md`.
    /// Returns the new chunk id.
    ///
    /// Temporary - exists only for the Scala-repository migration tool; remove this method along
    /// with it, see DESIGN-MIGRATION-006's own removal note (the same one covering
    /// [`adopt_repository`]/[`open_repository_at`]).
    ///
    /// Must not be used in a session that has already reserved space or called
    /// [`Self::load_free_space`]: the in-memory free space (DESIGN-STORE-006) would not know about
    /// the extents recorded here.
    pub fn register_existing_chunk(
        &self,
        length: i64,
        hash: &[u8],
        extents: &[(u64, u64)],
    ) -> Result<i64, Error> {
        self.with_transaction(|conn, _cache| content::insert_chunk_at(conn, length, hash, extents))
    }

    /// Temporary, migration tool only (DESIGN-MIGRATION-005 in `docs/design/scala-migration-tool.md`;
    /// removed together with it, like every other `migration_*` method here). Makes the migration's
    /// progress tables exist in this database. Returns `false`, creating nothing, when this
    /// database has already been fully migrated - see `migration::prepare`.
    pub fn migration_prepare(&self) -> Result<bool, Error> {
        self.with_transaction(|conn, _cache| migration::prepare(conn))
    }

    /// Temporary, see [`Self::migration_prepare`]. Opens one transaction that stays open across
    /// many following calls: every mutating method runs in a savepoint inside it (so a failing call
    /// still leaves nothing half-done), and nothing becomes durable until
    /// [`Self::migration_commit_batch`]. A migrated entry and its own progress record written in
    /// the same batch therefore land together or not at all, whatever happens to the process.
    pub fn migration_begin_batch(&self) -> Result<(), Error> {
        if self.read_only {
            return Err(Error::ReadOnlyRepository);
        }
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        if locked.group.is_some() {
            return Err(Error::InGroupMode);
        }
        locked.conn.execute_batch("BEGIN")?;
        locked.batch_ops = 0;
        Ok(())
    }

    /// Temporary, see [`Self::migration_prepare`]. Commits the batch [`Self::migration_begin_batch`]
    /// opened.
    pub fn migration_commit_batch(&self) -> Result<(), Error> {
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        locked.conn.execute_batch("COMMIT")?;
        locked.batch_ops = 0;
        Ok(())
    }

    /// Temporary, see [`Self::migration_prepare`]. Abandons the batch [`Self::migration_begin_batch`]
    /// opened, undoing everything since the last commit - what the caller does when a migration
    /// fails partway, since the batch may end between an entry and its own progress record.
    pub fn migration_rollback_batch(&self) -> Result<(), Error> {
        let mut locked = self.locked.lock().map_err(|_| Error::Poisoned)?;
        locked.conn.execute_batch("ROLLBACK")?;
        locked.batch_ops = 0;
        Ok(())
    }

    /// Temporary, see [`Self::migration_prepare`]. How many mutating calls the currently open batch
    /// has run so far - lets the caller bound a batch's size.
    pub fn migration_batch_ops(&self) -> Result<u64, Error> {
        Ok(self.locked.lock().map_err(|_| Error::Poisoned)?.batch_ops)
    }

    /// Temporary, see [`Self::migration_prepare`]. The `content_id` already recorded for
    /// `old_data_id`, if any.
    pub fn migration_cached_content(&self, old_data_id: i64) -> Result<Option<i64>, Error> {
        self.with_connection(|conn, _cache| migration::cached_content(conn, old_data_id))
    }

    /// Temporary, see [`Self::migration_prepare`]. Records `old_data_id`'s resolved `content_id`.
    pub fn migration_record_content(&self, old_data_id: i64, content_id: i64) -> Result<(), Error> {
        self.with_transaction(|conn, _cache| {
            migration::record_content(conn, old_data_id, content_id)
        })
    }

    /// Temporary, see [`Self::migration_prepare`]. The `new_id` already recorded for
    /// `old_tree_id`, if any.
    pub fn migration_migrated_id(&self, old_tree_id: i64) -> Result<Option<i64>, Error> {
        self.with_connection(|conn, _cache| migration::migrated_id(conn, old_tree_id))
    }

    /// Temporary, see [`Self::migration_prepare`]. Records `old_tree_id`'s recreated `new_id`.
    pub fn migration_record_migrated(&self, old_tree_id: i64, new_id: i64) -> Result<(), Error> {
        self.with_transaction(|conn, _cache| migration::record_migrated(conn, old_tree_id, new_id))
    }

    /// Temporary, see [`Self::migration_prepare`]. Notes that `old_data_id`'s content was migrated
    /// although some of its old bytes were missing; `detail` says which data files (DESIGN-MIGRATION-008).
    pub fn migration_record_damaged(&self, old_data_id: i64, detail: &str) -> Result<(), Error> {
        self.with_transaction(|conn, _cache| migration::record_damaged(conn, old_data_id, detail))
    }

    /// Temporary, see [`Self::migration_prepare`]. Every content noted by
    /// [`Self::migration_record_damaged`], by ascending old `dataId`, with its `detail`.
    pub fn migration_damaged(&self) -> Result<Vec<(i64, String)>, Error> {
        self.with_connection(|conn, _cache| migration::damaged(conn))
    }

    /// Temporary, see [`Self::migration_prepare`]. Drops the progress tables once the migration has
    /// finished, and gives their space back. No batch may be open.
    pub fn migration_finish(&self) -> Result<(), Error> {
        self.with_transaction(|conn, _cache| migration::finish(conn))?;
        self.compact().map(|_| ())
    }

    /// Finds or creates the whole-content `(length, hash)` row (DESIGN-METADATA-007's
    /// hash-of-chunk-hashes), linking `chunk_ids` (in order, from [`Self::find_chunk`]/
    /// [`Self::insert_chunk`]) if it did not already exist. Returns the content id.
    pub fn find_or_create_content(
        &self,
        length: i64,
        hash: &[u8],
        chunk_ids: &[i64],
    ) -> Result<i64, Error> {
        self.with_transaction(|conn, _cache| {
            content::find_or_create_content(conn, length, hash, chunk_ids)
        })
    }

    /// Returns `content_id`'s complete physical layout in `crates/store` - every backing
    /// `(start, stop)` range, in logical order. Concatenating the bytes at these ranges, in this
    /// order, reproduces the content's own bytes exactly. An unknown `content_id` returns an
    /// empty `Vec`, the same as a genuinely zero-length content.
    pub fn resolve_extents(&self, content_id: i64) -> Result<Vec<(u64, u64)>, Error> {
        self.with_connection(|conn, _cache| content::resolve_extents(conn, content_id))
    }

    /// Like [`Self::resolve_extents`], but grouped back into `content_id`'s individual chunk
    /// occurrences, each carrying its own recorded `(length, hash)` alongside its extents - what a
    /// caller verifying restored bytes against their recorded hash needs.
    pub fn resolve_chunks(&self, content_id: i64) -> Result<Vec<content::ChunkLocation>, Error> {
        self.with_connection(|conn, _cache| content::resolve_chunks(conn, content_id))
    }

    /// The intact chunks the recovery check reads next (DESIGN-DURABILITY-005): those with
    /// `id < below_id` (every chunk without `below_id`), newest first, until their summed length
    /// reaches `max_bytes`. The chunk that reaches it is included. Chunks marked damaged are
    /// skipped.
    pub fn recent_chunks(
        &self,
        below_id: Option<i64>,
        max_bytes: u64,
    ) -> Result<Vec<StoredChunk>, Error> {
        self.with_connection(|conn, _cache| content::recent_chunks(conn, below_id, max_bytes))
    }

    /// Whether `content_id` is marked damaged (DESIGN-INTEGRITY-001 in
    /// `docs/design/damaged-data.md`). Such content is never reused for new content
    /// (REQ-INTEGRITY-004). An unknown id is [`Error::NoSuchContent`].
    pub fn is_content_damaged(&self, content_id: i64) -> Result<bool, Error> {
        self.with_connection(|conn, _cache| damage::is_content_damaged(conn, content_id))
    }

    /// Marks the chunks `chunk_ids` damaged, together with every content that uses one of them,
    /// and deals with the files that use such a content, in one transaction (DESIGN-INTEGRITY-001
    /// and -002 in `docs/design/damaged-data.md`). If `found_by` is the recovery check, a live file
    /// is replaced by a zero-byte placeholder with the content `empty_content_id`, and the original
    /// is soft-deleted at `time_millis`. Otherwise it stays in the tree unchanged. Every finding is
    /// recorded as a [`DamageEvent`]. Returns this call's events, ordered by path. Chunks that are
    /// already marked record nothing.
    pub fn record_damage(
        &self,
        chunk_ids: &[i64],
        found_by: DamageCheck,
        time_millis: i64,
        empty_content_id: i64,
    ) -> Result<Vec<DamageEvent>, Error> {
        self.with_transaction(|conn, cache| {
            damage::record_damage(
                conn,
                cache,
                chunk_ids,
                found_by,
                time_millis,
                empty_content_id,
            )
        })
    }

    /// Checks the metadata database itself (DESIGN-INTEGRITY-005 in
    /// `docs/design/integrity-check.md`): its structure, and without `quick` also every index
    /// against its table and every reference between tables. Returns what SQLite found, empty for
    /// an intact database.
    pub fn check_metadata(&self, quick: bool) -> Result<Vec<String>, Error> {
        self.with_connection(|conn, _cache| verification::check_metadata(conn, quick))
    }

    /// Prepares an integrity check of `scope` and returns the amount of data in it. Call it before
    /// the other methods that take a [`CheckScope`]. Only one scope is prepared at a time.
    pub fn begin_check(&self, scope: CheckScope) -> Result<CheckTotals, Error> {
        self.with_connection(|conn, _cache| check_scope::begin(conn, scope))
    }

    /// The next chunks of `scope`, in the order of their position in the store, each of them once.
    /// Moves `cursor` past them. Empty at the end.
    pub fn next_chunks(
        &self,
        scope: CheckScope,
        cursor: &mut CheckCursor,
    ) -> Result<Vec<StoredChunk>, Error> {
        self.with_connection(|conn, _cache| check_scope::next_chunks(conn, scope, cursor))
    }

    /// The recorded lengths in `scope` that contradict each other. [`Self::next_chunks`] does not
    /// return the chunks listed here.
    pub fn length_problems(&self, scope: CheckScope) -> Result<LengthProblems, Error> {
        self.with_connection(|conn, _cache| check_scope::length_problems(conn, scope))
    }

    /// Those of `content_ids` that a file in `scope` uses, or all of them for the whole repository.
    pub fn contents_in_scope(
        &self,
        scope: CheckScope,
        content_ids: &BTreeSet<i64>,
    ) -> Result<BTreeSet<i64>, Error> {
        self.with_connection(|conn, _cache| {
            check_scope::contents_in_scope(conn, scope, content_ids)
        })
    }

    /// Every pair `(chunk, content)` of a chunk in `chunk_ids` and a content that uses it.
    pub fn contents_using(&self, chunk_ids: &[i64]) -> Result<Vec<(i64, i64)>, Error> {
        self.with_connection(|conn, _cache| verification::contents_using(conn, chunk_ids))
    }

    /// The files that use one of `content_ids`, inside and outside `scope`: live ones first, then
    /// deleted ones, each ordered by path. A content that no file uses follows without a path.
    pub fn affected_files(
        &self,
        scope: CheckScope,
        content_ids: &BTreeSet<i64>,
    ) -> Result<Vec<AffectedFile>, Error> {
        self.with_connection(|conn, _cache| check_scope::affected_files(conn, scope, content_ids))
    }

    /// The contents that count as damaged (DESIGN-INTEGRITY-007 in
    /// `docs/design/integrity-check.md`): they are marked, and their latest event does not say that
    /// the damage no longer exists.
    pub fn known_damaged_contents(&self) -> Result<BTreeSet<i64>, Error> {
        self.with_connection(|conn, _cache| verification::known_damaged_contents(conn))
    }

    /// The chunks that are marked damaged and that no content uses.
    pub fn damaged_chunks_without_content(&self) -> Result<BTreeSet<i64>, Error> {
        self.with_connection(|conn, _cache| verification::damaged_chunks_without_content(conn))
    }

    /// Whether an intact copy of the marked chunk `chunk_id` was stored after it was marked. In
    /// this case, [`Self::clear_damage`] keeps its mark.
    pub fn has_unmarked_copy(&self, chunk_id: i64) -> Result<bool, Error> {
        self.with_connection(|conn, _cache| verification::has_unmarked_copy(conn, chunk_id))
    }

    /// Records what the integrity check found, in one transaction (DESIGN-INTEGRITY-006): marks
    /// the chunks `chunk_ids`, every content that uses one of them, and the contents
    /// `content_ids`. All files stay in the tree. Returns one event per file of each content that
    /// was not in [`Self::known_damaged_contents`] before, ordered by path.
    pub fn record_verified_damage(
        &self,
        chunk_ids: &[i64],
        content_ids: &[i64],
        time_millis: i64,
    ) -> Result<Vec<DamageEvent>, Error> {
        self.with_transaction(|conn, _cache| {
            verification::record_verified_damage(conn, chunk_ids, content_ids, time_millis)
        })
    }

    /// The contents in [`Self::known_damaged_contents`] that have no damage left if the data of the
    /// chunks `intact_chunk_ids` is intact. [`Self::clear_damage`] reports the files of the same
    /// contents.
    pub fn intact_again(&self, intact_chunk_ids: &[i64]) -> Result<BTreeSet<i64>, Error> {
        self.with_connection(|conn, _cache| verification::intact_again(conn, intact_chunk_ids))
    }

    /// Removes the damage marks of the chunks `intact_chunk_ids`, whose data the integrity check
    /// found intact, and of every content without other damage, in one transaction
    /// (DESIGN-INTEGRITY-007). A mark stays if an intact copy was stored in the meantime. Returns
    /// one event per file whose data is intact again, either way, ordered by path, or one without a
    /// path for a content that no file uses.
    pub fn clear_damage(
        &self,
        intact_chunk_ids: &[i64],
        time_millis: i64,
    ) -> Result<Vec<DamageEvent>, Error> {
        self.with_transaction(|conn, _cache| {
            verification::clear_damage(conn, intact_chunk_ids, time_millis)
        })
    }

    /// Every recorded [`DamageEvent`], in the order it was recorded (REQ-RELIABILITY-005).
    pub fn damage_events(&self) -> Result<Vec<DamageEvent>, Error> {
        self.with_connection(|conn, _cache| damage::damage_events(conn))
    }

    /// Sets `id`'s own modification time (REQ-MOUNT-003's `utimens`).
    pub fn set_mtime(&self, id: i64, time_millis: i64) -> Result<(), Error> {
        self.with_tree_change(|conn, _cache| {
            let touched = lost::touched(conn, id)?;
            tree::set_mtime(conn, id, time_millis)?;
            Ok(((), touched))
        })
    }

    /// Moves/renames the entry named `old_name` inside `old_parent_id` to `new_name` inside
    /// `new_parent_id` - REQ-MOUNT-009. Bumps both parents' modification times (one, if they are
    /// the same directory).
    #[allow(clippy::too_many_arguments)]
    pub fn rename(
        &self,
        old_parent_id: i64,
        old_name: &str,
        new_parent_id: i64,
        new_name: &str,
        no_replace: bool,
        time_millis: i64,
    ) -> Result<(), Error> {
        self.with_tree_change(|conn, cache| {
            // The entry a rename replaces loses its content as well.
            let touched = [
                lost::touched_by_name(conn, old_parent_id, old_name)?,
                lost::touched_by_name(conn, new_parent_id, new_name)?,
            ];
            tree::rename(
                conn,
                cache,
                old_parent_id,
                old_name,
                new_parent_id,
                new_name,
                no_replace,
                time_millis,
            )?;
            Ok(((), touched.into_iter().flatten()))
        })
    }

    /// Recovers the soft-deleted entry `id` back to a live entry at `(new_parent_id, new_name)` -
    /// REQ-MOUNT-004's own move-out-of-`[deleted]` recovery. See `tree::recover_deleted_entry`'s
    /// own doc comment for the exact refusal/collision rules.
    #[allow(clippy::too_many_arguments)]
    pub fn recover_deleted_entry(
        &self,
        id: i64,
        new_parent_id: i64,
        new_name: &str,
        no_replace: bool,
        time_millis: i64,
    ) -> Result<(), Error> {
        self.with_tree_change(|conn, cache| {
            let touched = lost::touched(conn, id)?;
            tree::recover_deleted_entry(
                conn,
                cache,
                id,
                new_parent_id,
                new_name,
                no_replace,
                time_millis,
            )?;
            Ok(((), touched))
        })
    }
}

/// Creates a new repository at `repo_root`: the `meta/`/`data/` directory
/// layout and the metadata database within it (the schema, seeding the root
/// tree entry, and `settings`) - DESIGN-REPOSITORY-001.
///
/// `repo_root` may already exist, as long as it is empty (REQ-CLI-005) - the
/// most likely real target, an already-mounted external drive, can never be
/// "not yet existing" itself. Refused if `repo_root` already holds a
/// repository, or already holds anything else at all.
pub fn init_repository(repo_root: &Path, settings: RepositorySettings) -> Result<(), Error> {
    if repo_root.join(META_DIR).exists() {
        return Err(Error::RepositoryAlreadyExists(repo_root.to_path_buf()));
    }
    match fs::create_dir(repo_root) {
        Ok(()) => dir_sync::sync_dir_where_possible(dir_sync::parent_of(repo_root))?,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            if fs::read_dir(repo_root)?.next().is_some() {
                return Err(Error::TargetNotEmpty(repo_root.to_path_buf()));
            }
        }
        Err(err) => return Err(err.into()),
    }

    if let Err(err) = init_repository_contents(repo_root, settings) {
        // Best-effort: remove only what this call itself just created (data/, meta.tmp/), so a
        // retry after a transient failure (e.g. Error::ConnectionUnreliable over an unsupported
        // filesystem) does not also have to fight a confusing "already exists and is not empty"
        // pointing at debris from this same failed attempt. Never touch repo_root itself, which
        // may have pre-existed (REQ-CLI-005's "already-mounted external drive" case) and must be
        // left exactly as it was found; the cleanup errors themselves are not reported - nothing
        // useful to do about them, and the original error is what actually matters here.
        let _ = fs::remove_dir_all(repo_root.join(DATA_DIR));
        let _ = fs::remove_dir_all(repo_root.join(META_TMP_DIR));
        return Err(err);
    }

    Ok(())
}

/// The actual creation work, factored out of [`init_repository`] so its caller can clean up
/// whatever partial state this leaves behind on failure.
fn init_repository_contents(repo_root: &Path, settings: RepositorySettings) -> Result<(), Error> {
    fs::create_dir_all(repo_root.join(DATA_DIR))?;

    // Built in a staging directory and only renamed into place once fully
    // committed, so a process killed mid-creation leaves either no meta/ at
    // all or a complete one - never a half-initialized meta/ that a later
    // open could mistake for a real repository. repo_root is already known
    // empty at this point (checked above), so staging_meta cannot already
    // exist here.
    let staging_meta = repo_root.join(META_TMP_DIR);
    fs::create_dir(&staging_meta)?;

    let mut conn = Connection::open(staging_meta.join(META_DB_FILE))?;
    connection::configure_write_connection(&conn)?;
    migrations::migrations().to_latest(&mut conn)?;
    conn.execute(
        "INSERT INTO repository_settings (id, cdc_target_size_bits, creation_time) VALUES (1, ?1, ?2)",
        (settings.cdc_target_size_bits(), settings.creation_time_millis()),
    )?;
    drop(conn);

    rename_staging_dir(&staging_meta, &repo_root.join(META_DIR))
}

/// Temporary - exists only to support the Scala-repository migration tool
/// (DESIGN-MIGRATION-004 in `docs/design/scala-migration-tool.md`); remove this function,
/// [`open_repository_at`], and the tool itself together once that tool is no longer needed.
///
/// Adds a fresh metadata database at `meta_dir`, next to an *already-existing* `data/` directory
/// at `repo_root` (a Scala repository's own byte store, reused unchanged per REQ-MIGRATION-002 in
/// `requirements/functional/repository-migration.md`). Unlike [`init_repository`], `repo_root` is
/// expected to already hold real content and is never required to be empty, and `data/` itself is
/// never created - a repository this adopts always already has one; a missing one means the wrong
/// path was given, not something to paper over by creating an empty placeholder.
///
/// `meta_dir` need not be `repo_root`'s own conventional [`meta_dir`] location - migrating into
/// more than one `--cdc-target-size-bits` value from the same `data/` needs more than one metadata
/// database alongside it, at most one of which can occupy the conventional name at a time.
pub fn adopt_repository(
    repo_root: &Path,
    meta_dir: &Path,
    settings: RepositorySettings,
) -> Result<(), Error> {
    let existing_data_dir = data_dir(repo_root);
    if !existing_data_dir.is_dir() {
        return Err(Error::NoDataDirectory(existing_data_dir));
    }
    if meta_dir.exists() {
        return Err(Error::RepositoryAlreadyExists(meta_dir.to_path_buf()));
    }

    // Staged next to meta_dir itself and only renamed into place once fully committed - same
    // reasoning as init_repository_contents's own staging directory.
    let staging_meta = meta_dir.with_extension("tmp");
    if let Err(err) = adopt_repository_contents(&staging_meta, meta_dir, settings) {
        let _ = fs::remove_dir_all(&staging_meta);
        return Err(err);
    }
    Ok(())
}

fn adopt_repository_contents(
    staging_meta: &Path,
    meta_dir: &Path,
    settings: RepositorySettings,
) -> Result<(), Error> {
    fs::create_dir(staging_meta)?;
    let mut conn = Connection::open(staging_meta.join(META_DB_FILE))?;
    connection::configure_write_connection(&conn)?;
    migrations::migrations().to_latest(&mut conn)?;
    conn.execute(
        "INSERT INTO repository_settings (id, cdc_target_size_bits, creation_time) VALUES (1, ?1, ?2)",
        (settings.cdc_target_size_bits(), settings.creation_time_millis()),
    )?;
    // Until the migration has finished, `data/` holds old data that `chunk_extents` does not
    // cover yet. The progress tables mark that from the first moment the database exists, so no
    // write session can open it in between (DESIGN-MIGRATION-009).
    migration::prepare(&conn)?;
    drop(conn);

    rename_staging_dir(staging_meta, meta_dir)
}

/// Renames the finished `staging_meta` to `meta_dir` and makes that durable, so that a power loss
/// cannot undo it after the repository was reported as created. Leaves no `meta_dir` behind if the
/// flush fails.
fn rename_staging_dir(staging_meta: &Path, meta_dir: &Path) -> Result<(), Error> {
    fs::rename(staging_meta, meta_dir)?;
    if let Err(err) = dir_sync::sync_dir_where_possible(dir_sync::parent_of(meta_dir)) {
        let _ = fs::remove_dir_all(meta_dir);
        return Err(err.into());
    }
    Ok(())
}

/// Temporary, see [`adopt_repository`]. Opens a repository whose metadata database lives at an
/// explicitly given `meta_dir`, rather than [`open_repository`]'s own repo_root-relative
/// convention - the same reason [`adopt_repository`] needs `meta_dir` given explicitly. Otherwise
/// identical: applies any pending schema migration automatically (DESIGN-METADATA-005), and the
/// result is an ordinary read-write [`Repository`], indistinguishable from one [`open_repository`]
/// itself returned.
pub fn open_repository_at(meta_dir: &Path) -> Result<Repository, Error> {
    if !meta_dir.is_dir() {
        return Err(Error::NoRepositoryHere(meta_dir.to_path_buf()));
    }

    let db_path = meta_dir.join(META_DB_FILE);
    let mut conn = Connection::open(&db_path)?;
    connection::configure_write_connection(&conn)?;
    migrations::migrations().to_latest(&mut conn)?;

    let settings = read_settings(&conn)?;
    Ok(Repository {
        settings,
        // The record lives next to the metadata directory, as in every repository.
        repo_root: meta_dir.parent().map(Path::to_path_buf).unwrap_or_default(),
        space: Mutex::new(None),
        space_built: AtomicBool::new(false),
        locked: Mutex::new(Locked {
            conn,
            name_cache: name_cache::NameCache::new(NAME_CACHE_CAPACITY),
            batch_ops: 0,
            group: None,
        }),
        read_only: false,
        group_changed: Condvar::new(),
    })
}

/// Cheaply checks that `repo_root` looks like a repository - i.e. that [`open_repository`] against
/// it would not immediately fail with `Error::NoRepositoryHere` - without opening a database
/// connection or running migrations. For a caller that only needs this existence guard, not the
/// database itself: notably `dfs unlock`'s own guard, which must keep working even when the
/// database file itself is unreadable (DESIGN-MAINTENANCE-003 in
/// `docs/design/repository-locking.md` - exactly the situation it exists to recover from).
pub fn ensure_repository_exists(repo_root: &Path) -> Result<(), Error> {
    if repo_root.join(META_DIR).is_dir() {
        Ok(())
    } else {
        Err(Error::NoRepositoryHere(repo_root.to_path_buf()))
    }
}

/// Opens an existing repository at `repo_root`, reading back the settings it
/// was created with. Applies any pending schema migration automatically
/// (DESIGN-METADATA-005).
pub fn open_repository(repo_root: &Path) -> Result<Repository, Error> {
    ensure_repository_exists(repo_root)?;

    let db_path = repo_root.join(META_DIR).join(META_DB_FILE);
    let mut conn = Connection::open(&db_path)?;
    ensure_schema_not_newer(&conn, repo_root)?;
    connection::configure_write_connection(&conn)?;
    migrations::migrations().to_latest(&mut conn)?;
    // Its free space would include the old data that the migration has not registered yet
    // (DESIGN-MIGRATION-009 in `docs/design/scala-migration-tool.md`).
    if migration::unfinished(&conn)? {
        return Err(Error::MigrationUnfinished(repo_root.to_path_buf()));
    }

    let settings = read_settings(&conn)?;
    Ok(Repository {
        settings,
        repo_root: repo_root.to_path_buf(),
        space: Mutex::new(None),
        space_built: AtomicBool::new(false),
        locked: Mutex::new(Locked {
            conn,
            name_cache: name_cache::NameCache::new(NAME_CACHE_CAPACITY),
            batch_ops: 0,
            group: None,
        }),
        read_only: false,
        group_changed: Condvar::new(),
    })
}

/// Opens an existing repository at `repo_root` for reading only - a genuinely `SQLITE_OPEN_READ_ONLY`
/// connection (`connection::configure_read_only_connection`), never [`open_repository`]'s WAL/
/// `auto_vacuum`/`foreign_keys`/`synchronous` setup, since none of that is either meaningful or
/// permitted on a connection that never writes. Every mutating [`Repository`] method refuses
/// outright against the result (`Error::ReadOnlyRepository`) rather than reaching SQLite at all.
///
/// Unlike [`open_repository`], this never migrates: a read-only connection cannot run one (no
/// write permission), so a schema behind the version this code expects is
/// [`Error::SchemaNeedsMigration`] instead - open the repository once with a write-capable
/// operation first (that migrates it, per DESIGN-METADATA-005), then read-only opens work again.
///
/// Meant for a caller that only ever reads - a read-only mount (REQ-MOUNT-002), in particular -
/// and specifically for one that still needs to work even when the filesystem cannot reliably
/// support a full write-mode connection open at all (observed over a WSL<->Windows 9p bridge; see
/// `Error::ConnectionUnreliable` and README.md's "Known Limitations"). One case that still needs a
/// writable directory despite never writing: a repository with no `-shm`/`-wal` alongside
/// `meta/repository.sqlite3` right now, on a directory this process genuinely cannot write to.
/// This is not a rare edge case - it is every repository's normal state whenever nothing currently
/// has it open: SQLite's own graceful close already checkpoints and removes an ordinary
/// `-wal`/`-shm` pair, and even `init_repository` itself only ever leaves a repository in this
/// state (it opens its own write connection to set up the schema, then closes it before renaming
/// the result into place - `init_repository_contents`). Opening a WAL-mode database at all requires
/// creating a `-shm` file if one does not already exist, even for a read-only connection. See
/// [`open_repository_read_only_immutable`] (DESIGN-METADATA-013 in
/// `docs/design/metadata-storage.md`) for that case.
pub fn open_repository_read_only(repo_root: &Path) -> Result<Repository, Error> {
    ensure_repository_exists(repo_root)?;

    let db_path = repo_root.join(META_DIR).join(META_DB_FILE);
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )?;
    finish_read_only_open(repo_root, conn)
}

/// Like [`open_repository_read_only`], but asserts to SQLite that `repo_root`'s storage cannot be
/// modified by anything else for as long as the returned [`Repository`] stays open (SQLite's own
/// `immutable=1` URI parameter - DESIGN-METADATA-013 in `docs/design/metadata-storage.md`). Unlike
/// the plain read-only open, this succeeds even when no `-shm`/`-wal` currently exists (see
/// [`open_repository_read_only`]'s own doc comment above for why that is the normal case, not a
/// rare one) on a directory this process cannot write to, since it skips the WAL
/// shared-memory-index machinery entirely rather than needing to create it.
///
/// Callers must only use this when the assertion is actually true - violating it is undefined
/// behavior at the SQLite level (possibly incorrect query results or `SQLITE_CORRUPT`, not merely
/// stale reads; see DESIGN-METADATA-013 for the empirical detail behind this).
pub fn open_repository_read_only_immutable(repo_root: &Path) -> Result<Repository, Error> {
    ensure_repository_exists(repo_root)?;

    let db_path = repo_root.join(META_DIR).join(META_DB_FILE);
    let uri = format!("{}?mode=ro&immutable=1", to_file_uri(&db_path)?);
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )?;
    finish_read_only_open(repo_root, conn)
}

/// Whether the metadata database of the repository at `repo_root` is missing or empty, as a text for
/// the user. Opening the repository for writing would create it anew in both cases. `None` if there
/// is a file with content, or if that cannot be told.
pub fn missing_metadata_database(repo_root: &Path) -> Option<&'static str> {
    match fs::metadata(meta_dir(repo_root).join(META_DB_FILE)) {
        Ok(metadata) if metadata.len() == 0 => Some("the database file is empty"),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            Some("the database file does not exist")
        }
        _ => None,
    }
}

/// Reads the metadata database at `repo_root` once from beginning to end, so that the operating
/// system has it in memory, and returns its size. A following [`Repository::check_metadata`] is
/// then much faster on a slow disk.
///
/// Call it only while this process does not have the repository open. On Unix, closing the file
/// here would release the locks that SQLite holds on it for this process.
pub fn read_ahead_metadata(repo_root: &Path) -> std::io::Result<u64> {
    // Without this, the check reads the database in single pages and in an order that jumps around.
    // Measured with 2 million files (635 MB): 142,000 requests to the device instead of 158.
    let mut file = fs::File::open(meta_dir(repo_root).join(META_DB_FILE))?;
    let mut buffer = vec![0; 1024 * 1024];
    let mut size = 0;
    loop {
        match file.read(&mut buffer)? {
            0 => return Ok(size),
            n => size += n as u64,
        }
    }
}

/// Opens `repo_root` for reading, honoring an operator's `--assume-read-only-medium` assertion by
/// validating it against what actually happens, rather than trusting it blindly (DESIGN-METADATA-013):
///
/// - Not asserted: identical to a plain [`open_repository_read_only`] - whatever it returns.
/// - Asserted, and the plain read-only open succeeds anyway: the assertion was unnecessary - the
///   one case [`open_repository_read_only_immutable`] exists for (a directory this process
///   genuinely cannot write to) did not occur, so continuing under an unconfirmed assertion would
///   only add risk for no benefit. Refused as [`Error::AssumedReadOnlyMediumWasUnnecessary`].
/// - Asserted, and the plain read-only open fails: retried via
///   [`open_repository_read_only_immutable`] - the one case this assertion actually exists for.
/// - Not asserted, and the plain read-only open fails: that failure is returned. If it is one that
///   the assertion can solve, it is wrapped as [`Error::ReadOnlyMediumNotAsserted`], which names
///   the option.
pub fn open_repository_read_only_with_medium_assertion(
    repo_root: &Path,
    assume_read_only_medium: bool,
) -> Result<Repository, Error> {
    match open_repository_read_only(repo_root) {
        Ok(_repo) if assume_read_only_medium => Err(Error::AssumedReadOnlyMediumWasUnnecessary(
            repo_root.to_path_buf(),
        )),
        Ok(repo) => Ok(repo),
        Err(_) if assume_read_only_medium => open_repository_read_only_immutable(repo_root),
        Err(err) if err.is_missing_write_access() => {
            Err(Error::ReadOnlyMediumNotAsserted(Box::new(err)))
        }
        Err(err) => Err(err),
    }
}

/// Shared tail of [`open_repository_read_only`]/[`open_repository_read_only_immutable`]: the two
/// differ only in how `conn` itself was opened.
fn finish_read_only_open(repo_root: &Path, conn: Connection) -> Result<Repository, Error> {
    connection::configure_read_only_connection(&conn)?;

    ensure_schema_not_newer(&conn, repo_root)?;
    if migrations::migrations().pending_migrations(&conn)? != 0 {
        return Err(Error::SchemaNeedsMigration(repo_root.to_path_buf()));
    }

    let settings = read_settings(&conn)?;
    Ok(Repository {
        settings,
        repo_root: repo_root.to_path_buf(),
        space: Mutex::new(None),
        space_built: AtomicBool::new(false),
        locked: Mutex::new(Locked {
            conn,
            name_cache: name_cache::NameCache::new(NAME_CACHE_CAPACITY),
            batch_ops: 0,
            group: None,
        }),
        read_only: true,
        group_changed: Condvar::new(),
    })
}

/// Converts `path` into a `file:` URI per SQLite's own canonical encoding rules
/// (<https://www.sqlite.org/uri.html>, "Converting A Filename Into A URI"): `?`/`#` percent-encoded
/// (the only two characters that URI syntax requires escaping here), backslashes turned into
/// forward slashes and a leading `/` prepended before a Windows drive letter (both Windows-only,
/// harmless no-ops on Unix paths, which never contain either), runs of `/` collapsed to one.
/// Absolutized first (`std::path::absolute`, lexical only - does not touch the filesystem or
/// resolve symlinks) since a relative Windows path with a drive letter cannot be expressed as a
/// URI at all per the same page, and a relative path in general has no well-defined meaning as a
/// URI path component independent of a process's current directory.
fn to_file_uri(path: &Path) -> Result<String, Error> {
    let absolute = std::path::absolute(path).map_err(Error::Io)?;
    let path_str = absolute
        .to_str()
        .ok_or_else(|| Error::PathNotUtf8(absolute.clone()))?;

    let mut encoded = path_str.replace('?', "%3f").replace('#', "%23");
    if cfg!(windows) {
        encoded = encoded.replace('\\', "/");
    }
    while encoded.contains("//") {
        encoded = encoded.replace("//", "/");
    }
    let starts_with_drive_letter = encoded.len() >= 2
        && encoded.as_bytes()[0].is_ascii_alphabetic()
        && encoded.as_bytes()[1] == b':';
    if cfg!(windows) && starts_with_drive_letter {
        encoded.insert(0, '/');
    }
    Ok(format!("file:{encoded}"))
}

/// [`Repository::compact`]'s own result - the metadata store's size in bytes, before and after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionResult {
    pub before_bytes: u64,
    pub after_bytes: u64,
}

/// [`Repository::reclaim`]'s own result - total entries purged (including cascaded descendants)
/// and total bytes freed across the whole sweep.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReclaimResult {
    pub purged: u64,
    pub reclaimed_bytes: u64,
    /// Qualifying entries kept because they or a descendant have damaged content.
    pub kept_damaged: u64,
    /// The bytes of the chunks that no content linked, freed as well (DESIGN-STORE-009 in
    /// `docs/design/byte-store.md`). Not part of `reclaimed_bytes`.
    pub unlinked_bytes: u64,
}

impl ReclaimResult {
    /// `err` as the error of a reclaim that got this far: wrapped in [`Error::ReclaimStopped`] once
    /// entries were purged, because those purges are committed and the caller has to learn of them.
    fn stopped(&self, err: Error) -> Error {
        if self.purged == 0 {
            return err;
        }
        Error::ReclaimStopped {
            purged: self.purged,
            reclaimed_bytes: self.reclaimed_bytes,
            source: Box::new(err),
        }
    }
}

/// The database's current on-disk size, in bytes (`page_count * page_size`) - matches
/// `fs::metadata`'s own `len()` for this database file, without needing this crate's narrow public
/// interface (DESIGN-METADATA-006) to expose that file's raw path to a caller just to measure it.
fn database_size_bytes(conn: &Connection) -> Result<u64, Error> {
    let page_count: i64 = conn.query_row("PRAGMA page_count", (), |row| row.get(0))?;
    let page_size: i64 = conn.query_row("PRAGMA page_size", (), |row| row.get(0))?;
    Ok((page_count * page_size) as u64)
}

/// Refuses metadata whose schema is newer than the one this code knows. `path` names the
/// repository or the backup in the error.
fn ensure_schema_not_newer(conn: &Connection, path: &Path) -> Result<(), Error> {
    if migrations::migrations().pending_migrations(conn)? < 0 {
        return Err(Error::SchemaTooNew(path.to_path_buf()));
    }
    Ok(())
}

/// Reads back the single `repository_settings` row - shared by [`open_repository`] and
/// [`open_repository_read_only`], which differ only in how `conn` itself was opened.
fn read_settings(conn: &Connection) -> Result<RepositorySettings, Error> {
    let (cdc_target_size_bits, creation_time_millis): (u32, i64) = conn
        .query_row(
            "SELECT cdc_target_size_bits, creation_time FROM repository_settings WHERE id = 1",
            (),
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|err| match err {
            rusqlite::Error::QueryReturnedNoRows => Error::NoSettings,
            err => Error::Sqlite(err),
        })?;
    Ok(RepositorySettings::new(
        cdc_target_size_bits,
        creation_time_millis,
    ))
}

/// REQ-MAINTENANCE-002, DESIGN-DURABILITY-008: restores `repo_root`'s metadata from a prior [`Repository::backup_metadata`]
/// file at `backup_path`, wholesale-replacing the live metadata store. The caller must already
/// hold `repo_root`'s write lock ([`acquire_write_lock`]) - this does not acquire one itself, the
/// same convention every other mutating entry point in this crate follows, since a CLI command
/// typically holds the lock across its own surrounding checks (e.g. confirming the repository
/// exists at all) as well as the mutating call itself.
///
/// `backup_path` is validated as a genuine dedupfs metadata backup (opens, and its own
/// `repository_settings` row reads back) before anything about the live repository is touched - a
/// restore attempt against an unrelated or corrupt file fails with [`Error::InvalidBackup`], rather
/// than destroying the live metadata store first and discovering the problem only afterward.
///
/// Before the copy replaces anything, the chunks that no content of the backup links are deleted
/// from it, and [`RestoreReport::unlinked_bytes`] reports the bytes they held.
///
/// Then the copy is checked against the overwrite record (DESIGN-MAINTENANCE-006). If the record
/// cannot answer, `verifier` reads the chunks of the backup that the live metadata does not hold
/// (DESIGN-MAINTENANCE-008). Without a verifier, such a backup is refused with
/// [`Error::BackupValidityUnknown`], unless nothing needs reading. If the verifier reports that the
/// store is not available, the restore fails with [`Error::StoreNotAvailable`]. Chunks that mismatch or cannot
/// be read make the backup invalid. An invalid backup is refused with [`Error::BackupInvalid`] if
/// more live files are affected than [`RestoreOptions::max_affected_files`]. Otherwise its affected
/// chunks are marked damaged in the copy, and every affected live file becomes an empty placeholder
/// ([`DamageCheck::RestoreValidity`]). A refusal leaves the live metadata untouched.
///
/// Replaces `repo_root`'s database file with a copy of `backup_path` via a temp-file-then-rename
/// (REQ-TREE-006-style atomicity - a failure partway through never leaves a half-written database
/// in place), then removes any leftover sidecar files next to it: those belong to the
/// database file that was just replaced, and replaying their content against the newly-restored file
/// instead would corrupt it. Before the rename, the live database is checkpointed, so that sidecar
/// files left behind by an end of the process between the rename and their removal hold no frames.
/// That state and the new content are flushed before the rename, and the rename itself before this
/// returns, so that a power loss leaves either the old or the restored metadata.
/// REQ-MAINTENANCE-004's read-only-unblocked guarantee does not hold
/// through this replace step - a concurrent read may fail or see an inconsistent result while it is
/// in progress, an accepted, documented limitation (REQ-MAINTENANCE-002's own text).
pub fn restore_metadata(
    repo_root: &Path,
    backup_path: &Path,
    options: &RestoreOptions,
    verifier: Option<&mut dyn Verifier>,
) -> Result<RestoreReport, Error> {
    ensure_repository_exists(repo_root)?;

    let backup_conn = Connection::open_with_flags(backup_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| Error::InvalidBackup(backup_path.to_path_buf()))?;
    read_settings(&backup_conn).map_err(|_| Error::InvalidBackup(backup_path.to_path_buf()))?;
    ensure_schema_not_newer(&backup_conn, backup_path)?;
    let restored_session_open = session::is_open(&backup_conn)
        .map_err(|_| Error::InvalidBackup(backup_path.to_path_buf()))?;
    drop(backup_conn);

    let meta_dir = repo_root.join(META_DIR);
    let db_path = meta_dir.join(META_DB_FILE);
    // Best-effort: a restore must still work over a live database that cannot be read.
    let live = validity::LiveState::open(repo_root);
    let replaced_session_open = live.as_ref().map(|live| live.session_open);
    let temp_path = with_name_suffix(&db_path, ".dfs-restore-tmp");
    // SQLite would roll the journal of an interrupted earlier restore back into the new copy.
    remove_database_files(&temp_path);

    let prepared = fs::copy(backup_path, &temp_path)
        .map_err(Error::from)
        .and_then(|_| {
            prepare_restore_copy(&temp_path, repo_root, live.as_ref(), options, verifier)
        });
    // An open connection to the file that is about to be replaced can make the rename fail on
    // Windows.
    drop(live);
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(err) => {
            remove_database_files(&temp_path);
            return Err(err);
        }
    };
    checkpoint_before_replacing(&db_path);
    // The rename must not become durable before the emptied `-wal` file of the replaced database
    // and the content of the new one do.
    let replaced = flush_before_replacing(&meta_dir, &temp_path, &db_path)
        .and_then(|()| fs::rename(&temp_path, &db_path));
    if let Err(err) = replaced {
        remove_database_files(&temp_path);
        return Err(err.into());
    }
    remove_sidecar_files(&db_path);
    // Without it, a power loss can bring the replaced metadata back after the restore was reported.
    dir_sync::sync_dir_where_possible(&meta_dir)?;

    Ok(RestoreReport {
        replaced_session_open,
        restored_session_open,
        unlinked_bytes: prepared.unlinked_bytes,
        validity: prepared.validity,
        verification: prepared.verification,
        placeholders: prepared.placeholders,
        record_replaced_next: prepared.record_replaced_next,
    })
}

/// Prepares the copy of a backup at `path` before it replaces the live metadata: frees the chunks
/// that no content links (DESIGN-STORE-009 in `docs/design/byte-store.md`), then checks the copy
/// against the overwrite record and the replaced metadata `live`, verifies it with `verifier` if
/// the record cannot answer (DESIGN-MAINTENANCE-008), marks what was overwritten
/// (DESIGN-MAINTENANCE-006), and lets the copy refer to the record. Everything runs on the copy, so
/// a failure or a refusal leaves the live metadata untouched.
// A restored chunk row that no content links can describe bytes that a later write session
// overwrote after it was freed. The deduplication lookup ignores `ref_count`, so a later import
// would link that chunk and store a file with wrong bytes, unnoticed. Such a chunk belongs to no
// file of the backup, so deleting it loses nothing. The validity check leaves such chunks out for
// the same reason, so they are deleted first.
fn prepare_restore_copy(
    path: &Path,
    repo_root: &Path,
    live: Option<&validity::LiveState>,
    options: &RestoreOptions,
    verifier: Option<&mut dyn Verifier>,
) -> Result<PreparedCopy, Error> {
    let mut conn = Connection::open(path)?;
    connection::configure_write_connection(&conn)?;
    migrations::migrations().to_latest(&mut conn)?;
    let tx = conn.transaction()?;
    let unlinked_bytes = content::delete_unlinked_chunks(&tx)?;
    tx.commit()?;

    let (check, record) = validity::check_against_record_of(&conn, repo_root, live)?;
    // Why the record cannot answer, kept after a verification has settled the answer.
    let record_reason = match &check.validity {
        Validity::Unknown(reason) => Some(reason.clone()),
        Validity::Valid | Validity::Invalid { .. } => None,
    };
    let mut validity = check.validity;
    let mut verification = Verification::NotNeeded;
    if let Some(reason) = &record_reason {
        let candidates = backup_verification::candidates(&conn, record.as_ref(), live)?;
        let (chunks, bytes) = backup_verification::amount(&candidates);
        let outcome = match verifier {
            _ if chunks == 0 => None,
            Some(verifier) => Some(backup_verification::verify(&candidates, verifier)?),
            None => {
                return Err(Error::BackupValidityUnknown {
                    reason: reason.clone(),
                    chunks,
                    bytes,
                });
            }
        };
        let (mismatches, unreadable) = outcome
            .as_ref()
            .map_or((0, 0), |outcome| (outcome.mismatches, outcome.unreadable));
        validity = validity::affected(
            &conn,
            outcome
                .map(|outcome| outcome.mismatched)
                .unwrap_or_default(),
        )?;
        verification = Verification::Done {
            reason: reason.clone(),
            chunks,
            bytes,
            mismatches,
            unreadable,
        };
    }
    let mut placeholders = Vec::new();
    if let Validity::Invalid {
        chunk_ids,
        content_ids,
        live_paths,
    } = &validity
    {
        if live_paths.len() > options.max_affected_files {
            return Err(Error::BackupInvalid {
                live_paths: live_paths.clone(),
                verification,
            });
        }
        let tx = conn.transaction()?;
        let empty_content_id =
            content::find_or_create_content(&tx, 0, &options.empty_content_hash, &[])?;
        // The copy has no other user, so a small cache of its own is enough.
        let mut cache = name_cache::NameCache::new(16);
        let mut events = damage::record_damage(
            &tx,
            &mut cache,
            chunk_ids,
            DamageCheck::RestoreValidity,
            options.time_millis,
            empty_content_id,
        )?;
        // A content that an earlier check marked but kept in the tree is not marked again, so
        // its live files are replaced here (DESIGN-MAINTENANCE-006).
        events.extend(damage::replace_live_files_of(
            &tx,
            &mut cache,
            content_ids,
            DamageCheck::RestoreValidity,
            options.time_millis,
            empty_content_id,
        )?);
        tx.commit()?;
        placeholders = events
            .into_iter()
            .filter(|event| event.action == DamageAction::ReplacedByPlaceholder)
            .filter_map(|event| event.path)
            .collect();
        placeholders.sort();
    }
    // The copy now accounts for every overwrite before this restore: a valid backup references
    // none, and the overlaps or mismatches of an invalid one are marked. Naming the current record
    // keeps it in place (DESIGN-MAINTENANCE-006), unless it does not belong to the replaced
    // metadata (DESIGN-MAINTENANCE-008).
    let record_replaced_next =
        validity::settle_record_reference(&conn, repo_root, record_reason.as_ref())?;
    Ok(PreparedCopy {
        unlinked_bytes,
        validity,
        verification,
        placeholders,
        record_replaced_next,
    })
}

/// What [`prepare_restore_copy`] did to the copy, for the [`RestoreReport`].
struct PreparedCopy {
    unlinked_bytes: u64,
    validity: Validity,
    verification: Verification,
    placeholders: Vec<String>,
    record_replaced_next: bool,
}

/// How [`restore_metadata`] deals with a backup that is not known to be valid
/// (DESIGN-MAINTENANCE-006).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreOptions {
    /// The most live files that may become placeholders when the backup is invalid.
    pub max_affected_files: usize,
    /// The hash of the empty content, which a placeholder gets.
    pub empty_content_hash: Vec<u8>,
    /// The time of the placeholders and of their damage events.
    pub time_millis: i64,
}

/// Moves every frame of the `-wal` file of the database at `db_path` into the database file and
/// truncates the `-wal` file, best effort.
// SQLite does not check that a `-wal` file belongs to the database file next to it. A process that
// ends between the rename and the removal of the old sidecar files would otherwise leave frames of
// the replaced database, which the next open applies to the restored one. With the frames moved
// into the old database file first, such a leftover `-wal` file is empty and inert. A database that
// cannot be opened is skipped: the restore must also work over an unreadable live database.
fn checkpoint_before_replacing(db_path: &Path) {
    if let Ok(conn) = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_WRITE) {
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    }
}

/// Flushes everything that has to be durable before the database at `temp_path` replaces the one
/// at `db_path`: its content, and the emptied or removed `-wal` file of the replaced database.
fn flush_before_replacing(
    meta_dir: &Path,
    temp_path: &Path,
    db_path: &Path,
) -> std::io::Result<()> {
    let open = |path: &Path| fs::OpenOptions::new().write(true).open(path);
    open(temp_path)?.sync_all()?;
    // Closing the last connection usually removes the file, which the flush of the directory covers.
    if let Ok(wal) = open(&with_name_suffix(db_path, "-wal")) {
        wal.sync_all()?;
    }
    dir_sync::sync_dir_where_possible(meta_dir)
}

/// `path` with `suffix` appended to its file name.
fn with_name_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

/// Removes the database file at `path` and its sidecar files, ignoring failures.
fn remove_database_files(path: &Path) {
    let _ = fs::remove_file(path);
    remove_sidecar_files(path);
}

/// Removes the `-wal`, `-shm` and `-journal` files next to the database at `path`, ignoring
/// failures.
fn remove_sidecar_files(path: &Path) {
    for suffix in ["-wal", "-shm", "-journal"] {
        let _ = fs::remove_file(with_name_suffix(path, suffix));
    }
}

/// What [`restore_metadata`] replaced and restored: the "write session open" flag in both
/// directions (DESIGN-DURABILITY-005 in `docs/design/durable-group-commit.md`), the freed unlinked
/// data, and the validity of the backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    /// Whether the replaced metadata had the flag set. `None` if it could not be read.
    pub replaced_session_open: Option<bool>,
    /// Whether the restored metadata has the flag set.
    pub restored_session_open: bool,
    /// The bytes of stored data that no content of the restored metadata links, freed by the
    /// restore (DESIGN-STORE-009 in `docs/design/byte-store.md`).
    pub unlinked_bytes: u64,
    /// The validity of the backup (DESIGN-MAINTENANCE-006).
    pub validity: Validity,
    /// Whether the data of the backup was read to settle its validity (DESIGN-MAINTENANCE-008).
    pub verification: Verification,
    /// The paths of the live files that became placeholders because their data was overwritten.
    pub placeholders: Vec<String>,
    /// Whether the overwrite record does not belong to the replaced metadata, so that the next
    /// write session replaces it and every other backup then has the answer "unknown"
    /// (DESIGN-MAINTENANCE-008).
    pub record_replaced_next: bool,
}

/// Acquires `repo_root`'s repository-wide write lock, failing immediately (never blocking) if
/// another process already holds it (`Error::AlreadyLocked`) - REQ-MAINTENANCE-004's "only one
/// repository-mutating operation runs against a repository at a time", DESIGN-MAINTENANCE-001 in
/// `docs/design/repository-locking.md`. Every caller that will mutate the repository - a
/// read-write mount for its whole session (DESIGN-MOUNT-008), a future directed import, reclaim,
/// or compaction run - acquires this once and holds the returned [`WriteLock`] for as long as
/// that session runs; a purely read-only caller never needs to call this at all.
///
/// `repo_root` must already hold a repository (i.e. [`open_repository`] against it would
/// succeed) - the `meta/` directory the lock file lives in is not created here.
pub fn acquire_write_lock(repo_root: &Path) -> Result<WriteLock, Error> {
    lock::try_acquire_write_lock(&repo_root.join(META_DIR))
}

/// Explicitly checks whether `repo_root`'s write lock is genuinely stale (an OS-level `flock`
/// test, not a heuristic over the diagnostic marker's content) and clears it if so -
/// DESIGN-MAINTENANCE-003's manual counterpart to [`acquire_write_lock`]'s unconditional refusal
/// (DESIGN-MAINTENANCE-002) on a merely-present lock file. Never removes an actively held lock: a
/// still-held lock is reported back as [`UnlockOutcome::StillLocked`], not modified.
///
/// `repo_root` must already hold a repository, same as [`acquire_write_lock`].
pub fn unlock_stale_write_lock(repo_root: &Path) -> Result<UnlockOutcome, Error> {
    lock::try_unlock_stale_write_lock(&repo_root.join(META_DIR))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> RepositorySettings {
        RepositorySettings::new(20, 1_700_000_000_000)
    }

    /// Options for the restore tests that are not about the validity check: their repositories
    /// have no overwrite record, so their backups are of unknown validity and are verified with
    /// [`all_intact`].
    fn restore_options() -> RestoreOptions {
        RestoreOptions {
            max_affected_files: 0,
            empty_content_hash: vec![0xEE; 20],
            time_millis: 0,
        }
    }

    /// The entries of `dir` that its last flush covered.
    fn flushed_after(dir: &Path) -> Vec<String> {
        dir_sync::recorder::take(dir)
            .pop()
            .unwrap_or_else(|| panic!("{} was not flushed", dir.display()))
    }

    /// A verifier that finds every chunk intact.
    fn all_intact(_: &ChunkLocation) -> Result<bool, String> {
        Ok(true)
    }

    #[test]
    fn init_repository_creates_meta_and_data_directories() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init on a fresh path must succeed");

        assert!(repo_root.join("meta").is_dir());
        assert!(repo_root.join("meta").join("repository.sqlite3").is_file());
        assert!(repo_root.join("data").is_dir());
        assert!(!repo_root.join("meta.tmp").exists());
    }

    #[test]
    fn init_repository_flushes_the_renamed_metadata_and_the_new_root() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        dir_sync::recorder::take(dir.path());
        init_repository(&repo_root, settings()).unwrap();
        assert_eq!(flushed_after(&repo_root), ["data", "meta"]);

        // The root itself is a new entry of its parent directory.
        let other_root = dir.path().join("other");
        init_repository(&other_root, settings()).unwrap();
        assert_eq!(flushed_after(dir.path()), ["other", "repo"]);
    }

    #[test]
    fn init_repository_accepts_an_existing_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        init_repository(dir.path(), settings())
            .expect("init on an existing, empty directory must succeed");
        assert!(dir.path().join("meta").is_dir());
    }

    #[test]
    fn init_repository_refuses_a_non_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("unrelated.txt"), b"hi").unwrap();

        let err = init_repository(dir.path(), settings()).unwrap_err();
        assert!(matches!(err, Error::TargetNotEmpty(_)));
    }

    #[test]
    fn init_repository_refuses_a_leftover_staging_directory_from_a_killed_prior_attempt() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("meta.tmp")).unwrap();

        let err = init_repository(dir.path(), settings()).unwrap_err();
        assert!(matches!(err, Error::TargetNotEmpty(_)));
    }

    #[test]
    fn init_repository_cleans_up_data_and_meta_tmp_after_a_failed_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        // Out of range on purpose - not validated by RepositorySettings::new itself (see its own
        // doc comment), so this reaches the repository_settings table's CHECK constraint and fails
        // there, deterministically, only after init_repository_contents has already created data/
        // and meta.tmp/ - exercising the cleanup path without needing a real unsupported
        // filesystem.
        let err = init_repository(&repo_root, RepositorySettings::new(3, 1_700_000_000_000))
            .expect_err("an out-of-range cdc_target_size_bits must fail via the CHECK constraint");
        assert!(
            matches!(err, Error::Sqlite(_)),
            "expected a CHECK constraint failure, got: {err:?}"
        );

        assert!(
            !repo_root.join(DATA_DIR).exists(),
            "a failed init_repository must clean up the data/ directory it created"
        );
        assert!(
            !repo_root.join(META_TMP_DIR).exists(),
            "a failed init_repository must clean up the meta.tmp/ directory it created"
        );
        assert!(
            repo_root.is_dir() && fs::read_dir(&repo_root).unwrap().next().is_none(),
            "repo_root itself must be left alone - still present and empty, ready for a retry"
        );
    }

    #[test]
    fn open_repository_fails_on_a_directory_that_was_never_created_as_one() {
        let dir = tempfile::tempdir().unwrap();
        let err = open_repository(dir.path()).unwrap_err();
        assert!(matches!(err, Error::NoRepositoryHere(_)));
    }

    #[test]
    fn init_repository_refuses_an_already_initialized_repository() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("first init must succeed");

        let err = init_repository(&repo_root, settings()).unwrap_err();
        assert!(matches!(err, Error::RepositoryAlreadyExists(_)));
    }

    #[test]
    fn adopt_repository_refuses_a_repo_root_with_no_data_directory() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(&repo_root).unwrap();

        let err = adopt_repository(&repo_root, &repo_root.join(META_DIR), settings()).unwrap_err();
        assert!(matches!(err, Error::NoDataDirectory(_)));
    }

    #[test]
    fn adopt_repository_never_touches_an_existing_non_empty_data_directory() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(repo_root.join(DATA_DIR)).unwrap();
        fs::write(repo_root.join(DATA_DIR).join("0000000000"), b"old bytes").unwrap();
        // A repo_root full of pre-existing content otherwise, unlike init_repository's own
        // required-empty repo_root - adopt_repository must not refuse this.
        fs::create_dir_all(repo_root.join("fsdb")).unwrap();

        adopt_repository(&repo_root, &repo_root.join(META_DIR), settings())
            .expect("a non-empty repo_root with a real data/ directory must be accepted");

        assert_eq!(
            fs::read(repo_root.join(DATA_DIR).join("0000000000")).unwrap(),
            b"old bytes",
            "the pre-existing data/ content must survive completely unchanged"
        );
        assert!(repo_root.join(META_DIR).join(META_DB_FILE).is_file());
    }

    #[test]
    fn a_repository_works_where_directories_cannot_be_flushed() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        let backup = dir.path().join("backup.sqlite3");
        dir_sync::recorder::refuse(std::io::ErrorKind::Unsupported);
        init_repository(&repo_root, settings()).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        // Creates the overwrite record.
        repo.load_free_space().unwrap();
        repo.backup_metadata(&backup).unwrap();
        drop(repo);
        restore_metadata(&repo_root, &backup, &restore_options(), None).unwrap();
    }

    #[test]
    fn a_failed_directory_flush_fails_the_overwrite_record_and_the_new_repository() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        dir_sync::recorder::refuse(std::io::ErrorKind::Other);
        repo.load_free_space().unwrap_err();

        let existing_root = dir.path().join("empty");
        fs::create_dir(&existing_root).unwrap();
        init_repository(&existing_root, settings()).unwrap_err();
        assert!(!existing_root.join(META_DIR).exists());
    }

    #[test]
    fn adopt_repository_flushes_the_renamed_metadata() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join(DATA_DIR)).unwrap();
        adopt_repository(dir.path(), &dir.path().join(META_DIR), settings()).unwrap();
        assert_eq!(flushed_after(dir.path()), ["data", "meta"]);
    }

    #[test]
    fn adopt_repository_accepts_a_meta_dir_other_than_the_conventional_location() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(repo_root.join(DATA_DIR)).unwrap();
        let custom_meta_dir = repo_root.join("meta-18bit");

        adopt_repository(&repo_root, &custom_meta_dir, settings())
            .expect("a non-conventional meta_dir must be accepted");

        assert!(custom_meta_dir.join(META_DB_FILE).is_file());
        assert!(
            !repo_root.join(META_DIR).exists(),
            "the conventional meta/ location must not be touched at all"
        );
    }

    #[test]
    fn adopt_repository_refuses_an_already_existing_meta_dir() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(repo_root.join(DATA_DIR)).unwrap();
        adopt_repository(&repo_root, &repo_root.join(META_DIR), settings())
            .expect("first adopt must succeed");

        let err = adopt_repository(&repo_root, &repo_root.join(META_DIR), settings()).unwrap_err();
        assert!(matches!(err, Error::RepositoryAlreadyExists(_)));
    }

    #[test]
    fn adopt_repository_cleans_up_its_staging_directory_after_a_failed_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(repo_root.join(DATA_DIR)).unwrap();
        let meta_dir = repo_root.join(META_DIR);

        // Same out-of-range-settings trick as init_repository's own equivalent test.
        let err = adopt_repository(
            &repo_root,
            &meta_dir,
            RepositorySettings::new(3, 1_700_000_000_000),
        )
        .expect_err("an out-of-range cdc_target_size_bits must fail via the CHECK constraint");
        assert!(matches!(err, Error::Sqlite(_)), "got: {err:?}");
        assert!(
            !meta_dir.with_extension("tmp").exists(),
            "a failed adopt_repository must clean up its own staging directory"
        );
        assert!(!meta_dir.exists());
    }

    #[test]
    fn open_repository_at_fails_on_a_directory_that_was_never_created_as_one() {
        let dir = tempfile::tempdir().unwrap();
        let err = open_repository_at(&dir.path().join("meta")).unwrap_err();
        assert!(matches!(err, Error::NoRepositoryHere(_)));
    }

    #[test]
    fn open_repository_at_reads_back_an_adopted_repositorys_own_settings() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(repo_root.join(DATA_DIR)).unwrap();
        let meta_dir = repo_root.join("meta-18bit");
        let custom_settings = RepositorySettings::new(18, 1_700_000_000_000);
        adopt_repository(&repo_root, &meta_dir, custom_settings).unwrap();

        let repo =
            open_repository_at(&meta_dir).expect("open of an adopted repository must succeed");
        assert_eq!(repo.settings(), custom_settings);
    }

    #[test]
    fn open_repository_read_only_fails_on_a_directory_that_was_never_created_as_one() {
        let dir = tempfile::tempdir().unwrap();
        let err = open_repository_read_only(dir.path()).unwrap_err();
        assert!(matches!(err, Error::NoRepositoryHere(_)));
    }

    #[test]
    fn open_repository_read_only_reads_back_the_settings_it_was_created_with() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository_read_only(&repo_root).expect("read-only open must succeed");
        assert_eq!(repo.settings(), settings());
    }

    #[test]
    fn open_repository_read_only_can_read_the_tree() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository_read_only(&repo_root).expect("read-only open must succeed");
        let root = repo
            .resolve_path("/")
            .expect("resolving the root must succeed on a read-only connection")
            .expect("the root entry must exist");
        assert_eq!(root.kind, EntryKind::Dir);
    }

    #[test]
    fn open_repository_read_only_refuses_a_mutating_call() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository_read_only(&repo_root).expect("read-only open must succeed");
        let err = repo.mkdir(0, "d", 1_700_000_000_000).unwrap_err();
        assert!(
            matches!(err, Error::ReadOnlyRepository),
            "expected ReadOnlyRepository, got: {err:?}"
        );
    }

    #[test]
    fn open_repository_read_only_refuses_a_repository_behind_the_expected_schema_version() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        // A meta/ directory holding a fresh, unmigrated database (user_version = 0, SQLite's own
        // default) - simulates a repository older than this code's schema, without needing a real
        // prior schema version to exist (this crate is pre-release, single-migration - see
        // DESIGN-METADATA-005's "Pre-release: a single, freely rewritten v1 migration").
        fs::create_dir_all(repo_root.join(META_DIR)).unwrap();
        Connection::open(repo_root.join(META_DIR).join(META_DB_FILE)).unwrap();

        let err = open_repository_read_only(&repo_root).unwrap_err();
        assert!(
            matches!(err, Error::SchemaNeedsMigration(_)),
            "expected SchemaNeedsMigration, got: {err:?}"
        );
    }

    /// Makes the database at `path` look as if a later version of this code had written it.
    fn raise_schema_version(path: &Path) {
        let conn = Connection::open(path).unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        conn.pragma_update(None, "user_version", version + 1)
            .unwrap();
    }

    #[test]
    fn opening_a_repository_of_a_newer_version_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        raise_schema_version(&repo_root.join(META_DIR).join(META_DB_FILE));

        for result in [
            open_repository(&repo_root),
            open_repository_read_only(&repo_root),
            open_repository_read_only_immutable(&repo_root),
        ] {
            let message = result.unwrap_err().to_string();
            assert!(
                message.contains("written by a newer version of dfs"),
                "got: {message}"
            );
        }
    }

    #[test]
    fn a_backup_of_a_newer_version_is_neither_checked_nor_restored() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let backup = dir.path().join("backup.sqlite3");
        open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup)
            .unwrap();
        raise_schema_version(&backup);

        let checked = check_backup(&repo_root, &backup).unwrap_err();
        let restored = restore_metadata(&repo_root, &backup, &restore_options(), None).unwrap_err();
        for message in [checked.to_string(), restored.to_string()] {
            assert!(
                message.contains("written by a newer version of dfs")
                    && message.contains("backup.sqlite3"),
                "got: {message}"
            );
        }
        open_repository(&repo_root).expect("the live metadata must be untouched");
    }

    #[test]
    fn open_repository_read_only_immutable_fails_on_a_directory_that_was_never_created_as_one() {
        let dir = tempfile::tempdir().unwrap();
        let err = open_repository_read_only_immutable(dir.path()).unwrap_err();
        assert!(matches!(err, Error::NoRepositoryHere(_)));
    }

    #[test]
    fn open_repository_read_only_immutable_reads_back_the_settings_it_was_created_with() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository_read_only_immutable(&repo_root)
            .expect("read-only immutable open must succeed");
        assert_eq!(repo.settings(), settings());
    }

    #[test]
    fn open_repository_read_only_immutable_refuses_a_mutating_call() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository_read_only_immutable(&repo_root)
            .expect("read-only immutable open must succeed");
        let err = repo.mkdir(0, "d", 1_700_000_000_000).unwrap_err();
        assert!(
            matches!(err, Error::ReadOnlyRepository),
            "expected ReadOnlyRepository, got: {err:?}"
        );
    }

    #[test]
    fn open_repository_read_only_immutable_refuses_a_repository_behind_the_expected_schema_version()
    {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(repo_root.join(META_DIR)).unwrap();
        Connection::open(repo_root.join(META_DIR).join(META_DB_FILE)).unwrap();

        let err = open_repository_read_only_immutable(&repo_root).unwrap_err();
        assert!(
            matches!(err, Error::SchemaNeedsMigration(_)),
            "expected SchemaNeedsMigration, got: {err:?}"
        );
    }

    // DESIGN-METADATA-013's actual reason to exist: a pristine repository (no -shm/-wal yet) on a
    // directory this process cannot write to. Unix-only - chmod-based write denial has no direct
    // Windows equivalent, and this is exercising a SQLite/OS-level property common to both
    // platforms (see DESIGN-METADATA-013's own "not Linux-specific" note), not something that
    // needs re-proving per platform.
    #[cfg(unix)]
    #[test]
    fn open_repository_read_only_immutable_succeeds_on_a_pristine_repository_over_an_unwritable_directory()
     {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let meta_dir = repo_root.join(META_DIR);
        assert!(
            !meta_dir.join("repository.sqlite3-shm").exists(),
            "test setup must be pristine (no -shm yet) for this to actually exercise the fix"
        );

        let original_permissions = fs::metadata(&meta_dir).unwrap().permissions();
        fs::set_permissions(&meta_dir, fs::Permissions::from_mode(0o555)).unwrap();
        let restore = || fs::set_permissions(&meta_dir, original_permissions.clone()).unwrap();

        let plain_result = open_repository_read_only(&repo_root);
        let immutable_result = open_repository_read_only_immutable(&repo_root);
        restore(); // before any assertion, so a failing assertion still leaves the dir writable

        assert!(
            plain_result.is_err(),
            "expected the plain read-only open to fail against a pristine repository on an \
             unwritable directory (the bug DESIGN-METADATA-013 documents) - it did not, so this \
             test may no longer be exercising what it claims to"
        );
        let repo = immutable_result.expect("read-only immutable open must succeed");
        assert_eq!(repo.settings(), settings());
    }

    #[test]
    fn open_repository_read_only_with_medium_assertion_behaves_like_the_plain_open_when_not_asserted()
     {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository_read_only_with_medium_assertion(&repo_root, false)
            .expect("must succeed exactly like a plain read-only open would");
        assert_eq!(repo.settings(), settings());
    }

    #[test]
    fn open_repository_read_only_with_medium_assertion_refuses_an_unnecessary_assertion() {
        // The plain read-only open succeeds here (nothing makes the directory unwritable), so
        // asserting --assume-read-only-medium anyway must be refused, not silently indulged.
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let err = open_repository_read_only_with_medium_assertion(&repo_root, true).unwrap_err();
        assert!(
            matches!(err, Error::AssumedReadOnlyMediumWasUnnecessary(_)),
            "expected AssumedReadOnlyMediumWasUnnecessary, got: {err:?}"
        );
    }

    // Mirrors open_repository_read_only_immutable_succeeds_on_a_pristine_repository_over_an_
    // unwritable_directory above, through open_repository_read_only_with_medium_assertion instead -
    // the actual entry point every CLI command now uses. Unix-only for the same reason as that test.
    #[cfg(unix)]
    #[test]
    fn open_repository_read_only_with_medium_assertion_falls_back_to_immutable_when_the_plain_open_fails()
     {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let meta_dir = repo_root.join(META_DIR);
        assert!(
            !meta_dir.join("repository.sqlite3-shm").exists(),
            "test setup must be pristine (no -shm yet) for this to actually exercise the fix"
        );

        let original_permissions = fs::metadata(&meta_dir).unwrap().permissions();
        fs::set_permissions(&meta_dir, fs::Permissions::from_mode(0o555)).unwrap();
        let result = open_repository_read_only_with_medium_assertion(&repo_root, true);
        fs::set_permissions(&meta_dir, original_permissions).unwrap(); // before any assertion

        let repo = result.expect("must fall back to the immutable open and succeed");
        assert_eq!(repo.settings(), settings());
    }

    #[test]
    fn open_repository_reads_back_the_settings_it_was_created_with() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository(&repo_root).expect("open must succeed");
        assert_eq!(repo.settings(), settings());
    }

    #[test]
    fn cache_size_bytes_reflects_sqlites_own_default_when_left_unset() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let bytes = repo
            .cache_size_bytes()
            .expect("cache_size_bytes must succeed");
        assert!(
            bytes > 0,
            "SQLite's own default cache_size must be a positive byte count, got {bytes}"
        );
    }

    #[test]
    fn set_cache_size_with_a_negative_value_is_read_back_as_kibibytes() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        repo.set_cache_size(-4096)
            .expect("set_cache_size must succeed");
        let bytes = repo
            .cache_size_bytes()
            .expect("cache_size_bytes must succeed");
        assert_eq!(bytes, 4096 * 1024);
    }

    #[test]
    fn set_cache_size_with_a_positive_value_is_read_back_via_page_size() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        repo.set_cache_size(500)
            .expect("set_cache_size must succeed");
        let bytes = repo
            .cache_size_bytes()
            .expect("cache_size_bytes must succeed");
        assert!(bytes > 0);
        assert_eq!(
            bytes % 500,
            0,
            "byte count must be an exact multiple of the page count"
        );
    }

    #[test]
    fn open_repository_actually_runs_in_wal_mode() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let mode: String = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row("PRAGMA journal_mode", (), |row| row.get(0))?)
            })
            .unwrap();
        assert_eq!(mode, "wal");
    }

    #[test]
    fn a_commit_syncs_the_write_ahead_log() {
        // DESIGN-DURABILITY-001: a committed group survives a power loss. With `synchronous =
        // NORMAL`, a WAL commit would be durable only at the next checkpoint. 2 = FULL.
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let synchronous: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row("PRAGMA synchronous", (), |row| row.get(0))?)
            })
            .unwrap();
        assert_eq!(synchronous, 2);
    }

    #[test]
    fn init_repository_actually_enables_incremental_auto_vacuum() {
        // auto_vacuum only takes effect for free on a database with no tables yet - a real,
        // previously-hit regression here specifically is it silently staying at NONE (0) because
        // something ran after tables already existed. 2 = INCREMENTAL.
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let mode: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row("PRAGMA auto_vacuum", (), |row| row.get(0))?)
            })
            .unwrap();
        assert_eq!(mode, 2, "expected INCREMENTAL (2), got {mode}");
    }

    #[test]
    fn open_repository_enforces_foreign_keys() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let err = repo
            .with_connection(|conn, _cache| {
                Ok(conn.execute(
                    "INSERT INTO content_chunks (content_id, seq, chunk_id) VALUES (999, 0, 999)",
                    (),
                )?)
            })
            .unwrap_err();
        assert!(matches!(err, Error::Sqlite(_)));
    }

    #[test]
    fn a_damaged_hash_width_is_accepted_and_any_other_is_refused() {
        // DESIGN-INTEGRITY-001: 20 bytes for an intact row, 28 for a damaged one.
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        for table in ["chunks", "contents"] {
            repo.with_connection(|conn, _cache| {
                conn.execute(
                    &format!("INSERT INTO {table} (id, length, hash) VALUES (1, 3, ?1)"),
                    [vec![7u8; 28]],
                )?;
                Ok(())
            })
            .unwrap_or_else(|err| panic!("a 28-byte hash must be accepted in {table}: {err}"));

            let err = repo
                .with_connection(|conn, _cache| {
                    conn.execute(
                        &format!("INSERT INTO {table} (id, length, hash) VALUES (2, 3, ?1)"),
                        [vec![7u8; 21]],
                    )?;
                    Ok(())
                })
                .unwrap_err();
            assert!(
                matches!(&err, Error::Sqlite(e)
                    if e.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation)),
                "a 21-byte hash must be refused in {table}, got: {err:?}"
            );
        }
    }

    #[test]
    fn deleting_a_content_row_cascades_to_content_chunks_and_chunk_ref_counts() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        repo.with_connection(|conn, _cache| {
            conn.execute(
                "INSERT INTO chunks (id, length, hash) \
                 VALUES (1, 3, X'0102030405060708090A0B0C0D0E0F1011121314')",
                (),
            )?;
            conn.execute(
                "INSERT INTO contents (id, length, hash) \
                 VALUES (1, 3, X'2122232425262728292A2B2C2D2E2F3031323334')",
                (),
            )?;
            conn.execute(
                "INSERT INTO content_chunks (content_id, seq, chunk_id) VALUES (1, 0, 1)",
                (),
            )?;
            Ok(())
        })
        .expect("inserts must succeed");

        let chunk_ref_count: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(
                    conn.query_row("SELECT ref_count FROM chunks WHERE id = 1", (), |row| {
                        row.get(0)
                    })?,
                )
            })
            .unwrap();
        assert_eq!(chunk_ref_count, 1);

        repo.with_connection(|conn, _cache| {
            Ok(conn.execute("DELETE FROM contents WHERE id = 1", ())?)
        })
        .expect("delete must succeed");

        let content_chunks_left: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM content_chunks WHERE content_id = 1",
                    (),
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(
            content_chunks_left, 0,
            "ON DELETE CASCADE must have removed it"
        );

        let chunk_ref_count: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(
                    conn.query_row("SELECT ref_count FROM chunks WHERE id = 1", (), |row| {
                        row.get(0)
                    })?,
                )
            })
            .unwrap();
        assert_eq!(
            chunk_ref_count, 0,
            "the cascade delete must have fired content_chunks_ref_count_del too"
        );
    }

    #[test]
    fn open_repository_seeds_the_root_tree_entry() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let repo = open_repository(&repo_root).expect("open must succeed");
        let root = repo
            .resolve_path("/")
            .expect("resolve must succeed")
            .expect("root must exist");
        assert_eq!(root.id, 0);
        assert_eq!(root.kind, EntryKind::Dir);
    }

    #[test]
    fn dedup_ref_counts_follow_tree_entry_insert_and_delete() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        repo.with_connection(|conn, _cache| {
            conn.execute(
                "INSERT INTO contents (id, length, hash) \
                 VALUES (2, 3, X'0102030405060708090A0B0C0D0E0F1011121314')",
                (),
            )?;
            conn.execute(
                "INSERT INTO tree_entries (id, parent_id, name, time, content_id, kind) \
                 VALUES (1, 0, 'a.txt', 0, 2, 1)",
                (),
            )?;
            Ok(())
        })
        .expect("inserts must succeed");

        let ref_count = |repo: &Repository| {
            repo.with_connection(|conn, _cache| {
                Ok(
                    conn.query_row("SELECT ref_count FROM contents WHERE id = 2", (), |row| {
                        row.get::<_, i64>(0)
                    })?,
                )
            })
            .expect("row must exist")
        };
        assert_eq!(ref_count(&repo), 1);

        repo.with_connection(|conn, _cache| {
            Ok(conn.execute("DELETE FROM tree_entries WHERE id = 1", ())?)
        })
        .expect("delete must succeed");
        assert_eq!(ref_count(&repo), 0);
    }

    #[test]
    fn backup_metadata_creates_a_self_contained_copy_readable_independently() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        repo.mkdir(0, "a", 100).expect("mkdir must succeed");

        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path)
            .expect("backup must succeed");

        assert!(backup_path.is_file());
        // The backup file is a plain, standalone SQLite file - read it directly rather than
        // through open_repository_read_only, which expects a repo_root/meta/... layout.
        let conn = Connection::open_with_flags(&backup_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("the backup file must be a valid, independently openable SQLite database");
        let name: String = conn
            .query_row(
                "SELECT name FROM tree_entries WHERE parent_id = 0 AND name != ''",
                (),
                |row| row.get(0),
            )
            .expect("the backed-up tree must contain the directory created before the backup");
        assert_eq!(name, "a");
    }

    #[test]
    fn backup_metadata_refuses_to_overwrite_an_existing_target() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let backup_path = dir.path().join("backup.sqlite3");
        fs::write(&backup_path, b"not a database").unwrap();

        let err = repo.backup_metadata(&backup_path).unwrap_err();
        assert!(
            matches!(&err, Error::Io(err) if err.kind() == std::io::ErrorKind::AlreadyExists),
            "got: {err:?}"
        );
        assert_eq!(fs::read(&backup_path).unwrap(), b"not a database");
    }

    #[test]
    fn backup_metadata_is_written_under_a_temporary_name_and_flushed_under_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        // SQLite cannot write a database whose journal name is taken by a directory. So the
        // backup only succeeds if SQLite writes it under another name.
        let target = dir.path().join("target");
        fs::create_dir_all(target.join("backup.sqlite3-journal")).unwrap();

        repo.backup_metadata(&target.join("backup.sqlite3"))
            .unwrap();
        assert_eq!(
            flushed_after(&target),
            ["backup.sqlite3", "backup.sqlite3-journal"]
        );
    }

    #[test]
    fn backup_metadata_replaces_the_remains_of_an_interrupted_backup() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        let target = dir.path().join("target");
        fs::create_dir(&target).unwrap();
        fs::write(target.join("backup.sqlite3.dfs-backup-tmp"), b"partial").unwrap();
        fs::write(
            target.join("backup.sqlite3.dfs-backup-tmp-journal"),
            b"partial",
        )
        .unwrap();

        repo.backup_metadata(&target.join("backup.sqlite3"))
            .unwrap();
        assert_eq!(flushed_after(&target), ["backup.sqlite3"]);
    }

    #[test]
    fn restore_metadata_replaces_the_live_metadata_with_the_backups_content() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        repo.mkdir(0, "before-backup", 100).unwrap();
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
        repo.mkdir(0, "after-backup", 200).unwrap();
        drop(repo);

        restore_metadata(
            &repo_root,
            &backup_path,
            &restore_options(),
            Some(&mut all_intact),
        )
        .expect("restore must succeed");

        let repo = open_repository(&repo_root).expect("open after restore must succeed");
        assert!(
            repo.resolve_path("/before-backup").unwrap().is_some(),
            "an entry that existed at backup time must survive the restore"
        );
        assert!(
            repo.resolve_path("/after-backup").unwrap().is_none(),
            "an entry created after the backup was taken must not survive the restore"
        );
    }

    fn sidecar(path: &Path, suffix: &str) -> PathBuf {
        let mut name = path.as_os_str().to_os_string();
        name.push(suffix);
        PathBuf::from(name)
    }

    #[test]
    fn checkpointing_before_a_restore_leaves_no_frames_in_the_wal() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("live.sqlite3");
        let conn = Connection::open(&db_path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
        conn.execute_batch("CREATE TABLE t(x TEXT); INSERT INTO t VALUES('in the wal');")
            .unwrap();
        // An abrupt end: the sidecar files stay with their frames.
        let saved_wal = fs::read(sidecar(&db_path, "-wal")).unwrap();
        let saved_shm = fs::read(sidecar(&db_path, "-shm")).unwrap();
        drop(conn);
        fs::write(sidecar(&db_path, "-wal"), &saved_wal).unwrap();
        fs::write(sidecar(&db_path, "-shm"), &saved_shm).unwrap();

        checkpoint_before_replacing(&db_path);

        let wal_bytes = fs::metadata(sidecar(&db_path, "-wal")).map_or(0, |meta| meta.len());
        assert_eq!(
            wal_bytes, 0,
            "a -wal file left next to the restored database stays inert"
        );
        // The database file alone now holds what the WAL held.
        let alone = dir.path().join("alone.sqlite3");
        fs::copy(&db_path, &alone).unwrap();
        let row: String = Connection::open(&alone)
            .unwrap()
            .query_row("SELECT x FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(row, "in the wal");
    }

    #[test]
    fn checkpointing_before_a_restore_ignores_an_unreadable_database() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("live.sqlite3");
        fs::write(&db_path, b"not a database").unwrap();

        checkpoint_before_replacing(&db_path);

        assert_eq!(fs::read(&db_path).unwrap(), b"not a database");
    }

    /// A repository root whose `data/` exists, as the Scala migration tool finds it.
    fn scala_repository_root(dir: &tempfile::TempDir) -> PathBuf {
        let repo_root = dir.path().join("repo");
        fs::create_dir_all(data_dir(&repo_root)).unwrap();
        repo_root
    }

    #[test]
    fn open_repository_refuses_a_destination_whose_migration_has_not_finished() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = scala_repository_root(&dir);
        adopt_repository(&repo_root, &meta_dir(&repo_root), settings()).unwrap();
        let destination = open_repository_at(&meta_dir(&repo_root)).unwrap();
        assert!(destination.migration_prepare().unwrap());
        destination.mkdir(0, "migrated", 100).unwrap();
        drop(destination);

        let result = open_repository(&repo_root);

        assert!(
            matches!(result, Err(Error::MigrationUnfinished(_))),
            "got: {:?}",
            result.err()
        );
        open_repository_read_only(&repo_root).expect("reading stays possible");
        open_repository_at(&meta_dir(&repo_root))
            .unwrap()
            .migration_finish()
            .unwrap();
        open_repository(&repo_root).expect("a finished migration opens");
    }

    #[test]
    fn an_adopted_destination_counts_as_an_unfinished_migration() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = scala_repository_root(&dir);

        adopt_repository(&repo_root, &meta_dir(&repo_root), settings()).unwrap();

        let result = open_repository(&repo_root);
        assert!(
            matches!(result, Err(Error::MigrationUnfinished(_))),
            "got: {:?}",
            result.err()
        );
    }

    #[test]
    fn restore_metadata_frees_the_chunks_that_no_content_of_the_backup_links() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let (linked, _) = test_chunk(&repo, 10, &[0xAA; 20]).unwrap();
        // The chunk of a file whose import did not finish: no content links it.
        test_chunk(&repo, 25, &[0xBB; 20]).unwrap();
        repo.find_or_create_content(10, &[0xCC; 20], &[linked])
            .unwrap();
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
        drop(repo);

        let report = restore_metadata(
            &repo_root,
            &backup_path,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap();

        assert_eq!(report.unlinked_bytes, 25);
        let leftovers: Vec<_> = fs::read_dir(repo_root.join(META_DIR))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains("dfs-restore-tmp"))
            .collect();
        assert!(leftovers.is_empty(), "got: {leftovers:?}");
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.find_chunk(25, &[0xBB; 20]).unwrap(), None);
        assert_eq!(repo.find_chunk(10, &[0xAA; 20]).unwrap(), Some(linked));
    }

    /// Leaves the "write session open" flag of the repository at `repo_root` set, as an abrupt end does.
    fn leave_the_session_flag_set(repo_root: &Path) {
        let repo = open_repository(repo_root).unwrap();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "in-session", 300).unwrap();
        repo.end_group(|| Ok(())).unwrap();
    }

    #[test]
    fn restore_metadata_reports_the_flag_of_both_states() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let clean_backup = dir.path().join("clean.sqlite3");
        open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&clean_backup)
            .unwrap();
        leave_the_session_flag_set(&repo_root);
        let open_backup = dir.path().join("open.sqlite3");
        open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&open_backup)
            .unwrap();

        let report = restore_metadata(
            &repo_root,
            &clean_backup,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap();
        assert_eq!(
            (
                report.replaced_session_open,
                report.restored_session_open,
                report.unlinked_bytes
            ),
            (Some(true), false, 0)
        );
        let report = restore_metadata(
            &repo_root,
            &open_backup,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap();
        assert_eq!(
            (
                report.replaced_session_open,
                report.restored_session_open,
                report.unlinked_bytes
            ),
            (Some(false), true, 0)
        );
    }

    #[test]
    fn restore_metadata_restores_over_an_unreadable_live_database() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let backup = dir.path().join("backup.sqlite3");
        open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup)
            .unwrap();
        fs::write(
            repo_root.join(META_DIR).join(META_DB_FILE),
            b"not a database",
        )
        .unwrap();

        let report = restore_metadata(
            &repo_root,
            &backup,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap();
        assert_eq!(report.replaced_session_open, None);
        assert!(open_repository(&repo_root).is_ok());
    }

    #[test]
    fn restore_metadata_leaves_no_stale_wal_or_shm_sidecar_files() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
        drop(repo);
        // SQLite's own graceful close already checkpoints and removes an ordinary -wal/-shm pair
        // (verified: neither exists here at this point) - so a leftover pair is only ever seen
        // after an unclean shutdown (a crash, a kill). Planted directly here to exercise that case
        // deterministically, rather than depending on how a real crash happens to leave WAL state.
        let db_path = repo_root.join("meta").join("repository.sqlite3");
        let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
        let shm_path = PathBuf::from(format!("{}-shm", db_path.display()));
        fs::write(&wal_path, b"stale wal frames from a crashed prior session").unwrap();
        fs::write(&shm_path, b"stale shm").unwrap();

        restore_metadata(
            &repo_root,
            &backup_path,
            &restore_options(),
            Some(&mut all_intact),
        )
        .expect("restore must succeed");

        assert!(!wal_path.exists());
        assert!(!shm_path.exists());
    }

    #[test]
    fn restore_metadata_flushes_the_directory_before_and_after_the_rename() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let backup_path = dir.path().join("backup.sqlite3");
        open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup_path)
            .unwrap();
        let meta = repo_root.join(META_DIR);
        dir_sync::recorder::take(&meta);

        restore_metadata(
            &repo_root,
            &backup_path,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap();
        assert_eq!(
            dir_sync::recorder::take(&meta),
            [
                vec!["repository.sqlite3", "repository.sqlite3.dfs-restore-tmp"],
                vec!["repository.sqlite3"],
            ]
        );
    }

    /// A journal that SQLite would roll back into the database next to it. It undoes the creation
    /// of the directory `journaled` in a copy of `backup`.
    fn hot_journal(dir: &Path, backup: &Path) -> Vec<u8> {
        let path = dir.join("journal-source.sqlite3");
        fs::copy(backup, &path).unwrap();
        let mut conn = Connection::open(&path).unwrap();
        // Without syncs, SQLite writes a journal header that is valid from the start.
        conn.execute_batch("PRAGMA journal_mode = DELETE; PRAGMA synchronous = OFF;")
            .unwrap();
        let tx = conn.transaction().unwrap();
        tx.execute_batch("UPDATE tree_entries SET name = name || 'x' WHERE parent_id = 0")
            .unwrap();
        let journal = fs::read(dir.join("journal-source.sqlite3-journal")).unwrap();
        assert!(!journal.is_empty());
        journal
    }

    #[test]
    fn restore_metadata_ignores_the_journals_of_interrupted_earlier_runs() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        repo.mkdir(0, "old", 100).unwrap();
        let old_backup = dir.path().join("old.sqlite3");
        repo.backup_metadata(&old_backup).unwrap();
        let journal = hot_journal(dir.path(), &old_backup);
        repo.mkdir(0, "new", 200).unwrap();
        let new_backup = dir.path().join("new.sqlite3");
        repo.backup_metadata(&new_backup).unwrap();
        drop(repo);

        let meta = repo_root.join(META_DIR);
        for name in [
            "repository.sqlite3.dfs-restore-tmp-journal",
            "repository.sqlite3-journal",
        ] {
            // Without a live database, SQLite does not settle the journal of that database.
            fs::remove_file(meta.join("repository.sqlite3")).unwrap();
            fs::write(meta.join(name), &journal).unwrap();
            restore_metadata(
                &repo_root,
                &new_backup,
                &restore_options(),
                Some(&mut all_intact),
            )
            .unwrap();
            let repo = open_repository(&repo_root).unwrap();
            assert!(repo.resolve_path("/old").unwrap().is_some(), "{name}");
            assert!(repo.resolve_path("/new").unwrap().is_some(), "{name}");
        }
    }

    #[test]
    fn restore_metadata_refuses_a_file_that_is_not_a_dedupfs_backup() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let bogus_path = dir.path().join("bogus.sqlite3");
        fs::write(&bogus_path, b"not a database").unwrap();

        let err = restore_metadata(
            &repo_root,
            &bogus_path,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap_err();
        assert!(matches!(err, Error::InvalidBackup(_)));

        // The live repository must be left untouched by a refused restore.
        let repo = open_repository(&repo_root).expect("the live repository must still open fine");
        assert!(repo.resolve_path("/").unwrap().is_some());
    }

    #[test]
    fn restore_metadata_refuses_a_valid_but_unrelated_sqlite_database() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");

        let unrelated_path = dir.path().join("unrelated.sqlite3");
        let unrelated = Connection::open(&unrelated_path).unwrap();
        unrelated
            .execute_batch("CREATE TABLE not_a_repository (id INTEGER)")
            .unwrap();
        drop(unrelated);

        let err = restore_metadata(
            &repo_root,
            &unrelated_path,
            &restore_options(),
            Some(&mut all_intact),
        )
        .unwrap_err();
        assert!(matches!(err, Error::InvalidBackup(_)));
    }

    #[test]
    fn compact_refuses_a_read_only_repository() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository_read_only(&repo_root).expect("open must succeed");

        let err = repo.compact().unwrap_err();
        assert!(matches!(err, Error::ReadOnlyRepository));
    }

    #[test]
    fn compact_succeeds_on_a_repository_with_nothing_to_reclaim() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        let result = repo
            .compact()
            .expect("compact must succeed even with nothing to reclaim");
        assert_eq!(result.before_bytes, result.after_bytes);
    }

    #[test]
    fn compact_shrinks_the_database_after_a_large_purge() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, settings()).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");

        // Insert first, purge second - as two separate passes, not interleaved one row at a
        // time. Interleaving lets SQLite immediately reuse each just-freed row's own slot for the
        // very next insert, so no page ever actually empties out; separating the passes instead
        // leaves entire tree_entries pages empty once every row on them has been purged, which is
        // what incremental_vacuum can actually reclaim (verified empirically - see the commit this
        // test was added in).
        let mut ids = Vec::with_capacity(2000);
        for n in 0u32..2000 {
            let mut hash = [0u8; 20];
            hash[..4].copy_from_slice(&n.to_le_bytes());
            let (chunk_id, _ranges) = crate::test_chunk(&repo, 10, &hash).unwrap();
            let content_id = repo.find_or_create_content(10, &hash, &[chunk_id]).unwrap();
            ids.push(
                repo.settle_file(0, &format!("file-{n}.txt"), 100, content_id)
                    .unwrap(),
            );
        }
        for id in ids {
            repo.unlink_file(id, 200).unwrap();
            repo.purge_deleted_entry(id, true).unwrap();
        }

        let result = repo.compact().expect("compact must succeed");
        assert!(
            result.after_bytes < result.before_bytes,
            "expected compaction to actually shrink the file: before={}, after={}",
            result.before_bytes,
            result.after_bytes
        );
    }
}

#[cfg(test)]
mod checkpoint_tests {
    use super::*;

    /// A repository plus a plain connection that stays open, so that closing a [`Repository`]
    /// does not checkpoint the WAL on its own (SQLite does that only for the last connection).
    fn repo_with_wal_keeper() -> (tempfile::TempDir, PathBuf, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
        let keeper = Connection::open(repo_root.join(META_DIR).join(META_DB_FILE)).unwrap();
        // A connection attaches to the WAL only once it reads.
        keeper
            .query_row("SELECT count(*) FROM tree_entries", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        (dir, repo_root, keeper)
    }

    /// Whether the main database file, read without its WAL, already holds a top-level entry
    /// named `name`.
    fn main_file_has_entry(repo_root: &Path, name: &str) -> bool {
        let db_path = repo_root.join(META_DIR).join(META_DB_FILE);
        let uri = format!("{}?mode=ro&immutable=1", to_file_uri(&db_path).unwrap());
        let conn = Connection::open_with_flags(
            uri,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
        )
        .unwrap();
        conn.query_row(
            "SELECT count(*) FROM tree_entries WHERE parent_id = 0 AND name = ?1",
            [name],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
            > 0
    }

    #[test]
    fn building_the_free_space_checkpoints_the_wal_first() {
        let (_dir, repo_root, _keeper) = repo_with_wal_keeper();
        let first = open_repository(&repo_root).unwrap();
        first.mkdir(0, "a", 1).unwrap();
        drop(first);
        assert!(!main_file_has_entry(&repo_root, "a"));

        let second = open_repository(&repo_root).unwrap();
        second.load_free_space().unwrap();
        assert!(main_file_has_entry(&repo_root, "a"));
    }

    #[test]
    fn building_the_free_space_fails_when_the_checkpoint_cannot_complete() {
        let (_dir, repo_root, _keeper) = repo_with_wal_keeper();
        let first = open_repository(&repo_root).unwrap();
        first.mkdir(0, "a", 1).unwrap();
        let reader = Connection::open(repo_root.join(META_DIR).join(META_DB_FILE)).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM tree_entries;")
            .unwrap();
        // The reader's snapshot is now older than the newest commit.
        first.mkdir(0, "b", 1).unwrap();
        drop(first);

        let second = open_repository(&repo_root).unwrap();
        let err = second.load_free_space().unwrap_err();
        assert!(matches!(err, Error::CheckpointIncomplete), "got: {err:?}");
    }
}

/// Reserves space for a chunk and records it at once, without writing its bytes - tests set up
/// chunk rows this way. Production code writes the bytes between the two steps
/// (DESIGN-DURABILITY-001 in `docs/design/durable-group-commit.md`).
#[cfg(test)]
pub(crate) fn test_chunk(
    repo: &Repository,
    length: i64,
    hash: &[u8],
) -> Result<(i64, Vec<(u64, u64)>), Error> {
    let ranges = repo.reserve_chunk_space(length)?;
    let id = repo.insert_chunk(length, hash, &ranges)?;
    Ok((id, ranges))
}

#[cfg(test)]
mod group_tests {
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use super::*;

    const HASH: &[u8] = &[0x11; 20];

    /// A repository in group mode, and a second, plain connection that sees only what is committed.
    fn grouped_repo() -> (tempfile::TempDir, Arc<Repository>, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        let other = Connection::open(repo_root.join(META_DIR).join(META_DB_FILE)).unwrap();
        (dir, Arc::new(repo), other)
    }

    fn sees_entry(other: &Connection, name: &str) -> bool {
        other
            .query_row(
                "SELECT count(*) FROM tree_entries WHERE parent_id = 0 AND name = ?1",
                [name],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            > 0
    }

    fn chunk_count(other: &Connection) -> i64 {
        other
            .query_row("SELECT count(*) FROM chunks", [], |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn changes_in_a_group_are_invisible_to_other_connections_until_end_group() {
        let (_dir, repo, other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        assert!(repo.resolve_path("/a").unwrap().is_some());
        assert!(!sees_entry(&other, "a"));
        repo.end_group(|| Ok(())).unwrap();
        assert!(sees_entry(&other, "a"));
    }

    #[test]
    fn end_group_calls_sync_before_commit() {
        let (_dir, repo, other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let mut seen_during_sync = None;
        repo.end_group(|| {
            seen_during_sync = Some(sees_entry(&other, "a"));
            Ok(())
        })
        .unwrap();
        assert_eq!(seen_during_sync, Some(false));
        assert!(sees_entry(&other, "a"));
    }

    #[test]
    fn end_group_without_changes_does_not_call_sync() {
        let (_dir, repo, _other) = grouped_repo();
        assert!(
            !repo
                .group_due(
                    Instant::now() + Duration::from_secs(3600),
                    &GroupBounds::DEFAULT
                )
                .unwrap()
        );
        let mut called = false;
        repo.end_group(|| {
            called = true;
            Ok(())
        })
        .unwrap();
        assert!(!called);
    }

    #[test]
    fn an_open_group_is_due_by_its_bounds() {
        let (_dir, repo, _other) = grouped_repo();
        let bounds = GroupBounds {
            max_new_chunk_bytes: 100,
            ..GroupBounds::DEFAULT
        };
        let ranges = repo.reserve_chunk_space(99).unwrap();
        repo.insert_chunk(99, HASH, &ranges).unwrap();
        assert!(!repo.group_due(Instant::now(), &bounds).unwrap());
        let ranges = repo.reserve_chunk_space(1).unwrap();
        repo.insert_chunk(1, &[0x22; 20], &ranges).unwrap();
        assert!(repo.group_due(Instant::now(), &bounds).unwrap());
        assert!(
            repo.group_due(
                Instant::now() + Duration::from_secs(5),
                &GroupBounds::DEFAULT
            )
            .unwrap()
        );
    }

    #[test]
    fn a_failed_sync_rolls_the_group_back_and_refuses_later_writes() {
        let (_dir, repo, other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let err = repo
            .end_group(|| Err(std::io::Error::other("device gone")))
            .unwrap_err();
        assert!(matches!(err, Error::GroupSyncFailed(_)), "got: {err:?}");
        assert!(!sees_entry(&other, "a"));
        assert!(repo.resolve_path("/a").unwrap().is_none());
        let err = repo.mkdir(0, "b", 1).unwrap_err();
        assert!(matches!(err, Error::WriteSessionFailed(_)), "got: {err:?}");
    }

    #[test]
    fn a_chunk_insert_waits_while_the_group_is_closing() {
        let (_dir, repo, other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let ranges = repo.reserve_chunk_space(10).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let mut inserter = None;
        repo.end_group(|| {
            let repo = Arc::clone(&repo);
            inserter = Some(std::thread::spawn(move || {
                let result = repo.insert_chunk(10, HASH, &ranges);
                done_tx.send(()).unwrap();
                result
            }));
            assert!(
                done_rx.recv_timeout(Duration::from_millis(200)).is_err(),
                "the insert must wait for the commit"
            );
            Ok(())
        })
        .unwrap();
        inserter.unwrap().join().unwrap().unwrap();
        assert_eq!(
            chunk_count(&other),
            0,
            "the chunk belongs to the next group"
        );
        repo.end_group(|| Ok(())).unwrap();
        assert_eq!(chunk_count(&other), 1);
    }

    #[test]
    fn a_metadata_change_proceeds_while_the_group_is_closing() {
        let (_dir, repo, other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| {
            let repo = Arc::clone(&repo);
            let (result_tx, result_rx) = mpsc::channel();
            std::thread::spawn(move || {
                let _ = result_tx.send(repo.mkdir(0, "b", 1));
            });
            result_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("the change waited for the closing group")
                .unwrap();
            Ok(())
        })
        .unwrap();
        assert!(sees_entry(&other, "b"), "it entered the closing group");
    }

    #[test]
    fn a_waiting_chunk_insert_wakes_with_an_error_when_the_sync_fails() {
        let (_dir, repo, _other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let ranges = repo.reserve_chunk_space(10).unwrap();
        let (result_tx, result_rx) = mpsc::channel();
        let _ = repo.end_group(|| {
            let inserting = Arc::clone(&repo);
            std::thread::spawn(move || {
                let _ = result_tx.send(inserting.insert_chunk(10, HASH, &ranges));
            });
            wait_until_an_insert_waits(&repo);
            Err(std::io::Error::other("device gone"))
        });
        let err = result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the waiting insert was not woken")
            .unwrap_err();
        assert!(matches!(err, Error::WriteSessionFailed(_)), "got: {err:?}");
    }

    /// Returns once a chunk insert waits for the closing group. Panics after 2 s.
    fn wait_until_an_insert_waits(repo: &Repository) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let waits = repo
                .locked
                .lock()
                .unwrap()
                .group
                .as_ref()
                .unwrap()
                .insert_waits;
            if waits > 0 {
                return;
            }
            assert!(Instant::now() < deadline, "no insert started waiting");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn a_group_lost_by_sqlite_is_detected_instead_of_silently_restarted() {
        let (_dir, repo, _other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        // What SQLite does on its own after some errors, such as SQLITE_FULL.
        repo.locked
            .lock()
            .unwrap()
            .conn
            .execute_batch("ROLLBACK")
            .unwrap();
        let err = repo.mkdir(0, "b", 1).unwrap_err();
        assert!(matches!(err, Error::GroupLost), "got: {err:?}");
        let err = repo.mkdir(0, "c", 1).unwrap_err();
        assert!(matches!(err, Error::WriteSessionFailed(_)), "got: {err:?}");
    }

    #[test]
    fn a_change_whose_failure_loses_the_group_stops_the_session_with_that_cause() {
        let (_dir, repo, _other) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let err = repo
            .with_transaction(|conn, _cache| {
                // What SQLite does on its own after some errors, such as SQLITE_FULL.
                conn.execute_batch("ROLLBACK")?;
                Err::<(), _>(Error::Io(std::io::Error::other("disk full")))
            })
            .unwrap_err();
        assert!(
            matches!(&err, Error::WriteSessionFailed(cause) if cause.contains("disk full")),
            "got: {err:?}"
        );
    }
}

#[cfg(test)]
mod group_failure_tests {
    use super::*;

    fn grouped_repo() -> (tempfile::TempDir, Repository) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        (dir, repo)
    }

    #[test]
    fn a_stopped_session_names_the_first_cause() {
        let (_dir, repo) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let _ = repo.end_group(|| Err(std::io::Error::other("device gone")));
        let err = repo.mkdir(0, "b", 1).unwrap_err();
        assert!(matches!(err, Error::WriteSessionFailed(_)), "got: {err:?}");
        let message = err.to_string();
        assert!(message.contains("device gone"), "got: {message}");
        assert!(matches!(
            repo.group_due(std::time::Instant::now(), &GroupBounds::DEFAULT),
            Err(Error::WriteSessionFailed(_))
        ));
    }

    #[test]
    fn a_stopped_session_reserves_no_chunk_space() {
        let (_dir, repo) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let _ = repo.end_group(|| Err(std::io::Error::other("device gone")));
        let err = repo.reserve_chunk_space(100).unwrap_err();
        assert!(matches!(err, Error::WriteSessionFailed(_)), "got: {err:?}");
    }

    #[test]
    fn operations_that_bypass_groups_are_refused_in_group_mode() {
        let (dir, repo) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let backup = dir.path().join("backup.sqlite3");
        assert!(matches!(
            repo.backup_metadata(&backup),
            Err(Error::InGroupMode)
        ));
        assert!(!backup.exists());
        assert!(matches!(repo.compact(), Err(Error::InGroupMode)));
        assert!(matches!(
            repo.migration_begin_batch(),
            Err(Error::InGroupMode)
        ));
        // The open group is unaffected and still commits.
        repo.end_group(|| Ok(())).unwrap();
    }

    #[test]
    fn no_open_group_is_never_due() {
        let (_dir, repo) = grouped_repo();
        let much_later = std::time::Instant::now() + std::time::Duration::from_secs(3600);
        assert!(!repo.group_due(much_later, &GroupBounds::DEFAULT).unwrap());
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        assert!(!repo.group_due(much_later, &GroupBounds::DEFAULT).unwrap());
    }

    #[test]
    fn a_group_lost_while_closing_reports_the_cause_instead_of_a_commit_error() {
        let (_dir, repo) = grouped_repo();
        repo.mkdir(0, "a", 1).unwrap();
        let err = repo
            .end_group(|| {
                // Another change finds that SQLite discarded the closing group.
                repo.locked
                    .lock()
                    .unwrap()
                    .conn
                    .execute_batch("ROLLBACK")
                    .unwrap();
                assert!(matches!(repo.mkdir(0, "b", 1), Err(Error::GroupLost)));
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(err, Error::WriteSessionFailed(_)), "got: {err:?}");
    }
}

#[cfg(test)]
mod session_flag_tests {
    use super::*;

    /// A fresh repository, its root, and a second, plain connection that sees only what is
    /// committed.
    fn repo() -> (tempfile::TempDir, PathBuf, Repository, Connection) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let other = Connection::open(repo_root.join(META_DIR).join(META_DB_FILE)).unwrap();
        (dir, repo_root, repo, other)
    }

    /// The flag as a fresh read-only open sees it.
    fn committed_flag(repo_root: &Path) -> bool {
        open_repository_read_only(repo_root)
            .unwrap()
            .write_session_open()
            .unwrap()
    }

    #[test]
    fn the_flag_is_committed_when_the_first_group_begins() {
        // The flag is durable before the session commits any change, so that any abrupt end of a
        // session that changed something runs the check (DESIGN-DURABILITY-005).
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        test_chunk(&repo, 10, &[0x02; 20]).unwrap();
        assert!(committed_flag(&repo_root));
    }

    #[test]
    fn a_regular_end_clears_the_flag_after_the_sync() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        repo.mkdir(0, "b", 1).unwrap();
        let mut seen_during_sync = None;
        repo.end_session(|| {
            seen_during_sync = Some(committed_flag(&repo_root));
            Ok(())
        })
        .unwrap();
        assert_eq!(seen_during_sync, Some(true));
        assert!(!committed_flag(&repo_root));
    }

    #[test]
    fn a_session_without_changes_never_sets_the_flag() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.end_session(|| panic!("nothing to sync")).unwrap();
        assert!(!committed_flag(&repo_root));
    }

    #[test]
    fn a_session_ended_before_its_first_group_commit_leaves_the_flag_set() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        drop(repo);
        assert!(committed_flag(&repo_root));
        let reopened = open_repository(&repo_root).unwrap();
        assert!(reopened.resolve_path("/a").unwrap().is_none());
    }

    #[test]
    fn a_failed_group_keeps_the_flag_set() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        repo.mkdir(0, "b", 1).unwrap();
        repo.end_group(|| Err(std::io::Error::other("device gone")))
            .unwrap_err();
        drop(repo);
        assert!(committed_flag(&repo_root));
    }

    #[test]
    fn end_session_without_an_open_group_clears_the_flag_without_a_sync() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        repo.end_session(|| panic!("every group was synced already"))
            .unwrap();
        assert!(!committed_flag(&repo_root));
    }

    #[test]
    fn a_later_group_sets_the_flag_again_after_a_regular_end() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_session(|| Ok(())).unwrap();
        repo.mkdir(0, "b", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        assert!(committed_flag(&repo_root));
    }

    #[test]
    fn clear_write_session_clears_the_flag_outside_group_mode() {
        let (_dir, repo_root, repo, _other) = repo();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        drop(repo);
        let repo = open_repository(&repo_root).unwrap();
        assert!(repo.write_session_open().unwrap());
        repo.clear_write_session().unwrap();
        assert!(!committed_flag(&repo_root));
        repo.begin_groups().unwrap();
        assert!(matches!(
            repo.clear_write_session(),
            Err(Error::InGroupMode)
        ));
    }

    #[test]
    fn a_chunk_id_is_never_reused_after_its_chunk_was_deleted() {
        let (_dir, _repo_root, repo, other) = repo();
        let (first, _) = test_chunk(&repo, 10, &[0x01; 20]).unwrap();
        other
            .execute("DELETE FROM chunks WHERE id = ?1", [first])
            .unwrap();
        let (second, _) = test_chunk(&repo, 10, &[0x02; 20]).unwrap();
        assert!(second > first, "{second} must be larger than {first}");
    }
}

#[cfg(test)]
mod lost_entries_tests {
    use super::*;

    struct Fixture {
        _dir: tempfile::TempDir,
        repo: Repository,
        keep: i64,
        content: i64,
    }

    /// A repository with `/keep` and the given files in it, committed before group mode begins.
    fn fixture(files: &[&str]) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let keep = repo.mkdir(0, "keep", 1).unwrap();
        let content = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        for name in files {
            repo.settle_file(keep, name, 1, content).unwrap();
        }
        Fixture {
            _dir: dir,
            repo,
            keep,
            content,
        }
    }

    fn id(repo: &Repository, path: &str) -> i64 {
        repo.resolve_path(path).unwrap().unwrap().id
    }

    fn fail_the_group(repo: &Repository) {
        repo.end_group(|| Err(std::io::Error::other("device gone")))
            .unwrap_err();
    }

    fn lost(repo: &Repository) -> Vec<(String, EntryKind)> {
        repo.lost_entries()
            .unwrap()
            .into_iter()
            .map(|entry| (entry.path, entry.kind))
            .collect()
    }

    fn file(path: &str) -> (String, EntryKind) {
        (path.to_string(), EntryKind::File)
    }

    fn dir(path: &str) -> (String, EntryKind) {
        (path.to_string(), EntryKind::Dir)
    }

    #[test]
    fn lost_entries_names_the_file_a_rename_replaced() {
        // The atomic save of many editors: write a temporary file, rename it over the target.
        let f = fixture(&["file"]);
        let repo = &f.repo;
        repo.begin_groups().unwrap();
        repo.settle_file(f.keep, "file.tmp", 2, f.content).unwrap();
        repo.rename(f.keep, "file.tmp", f.keep, "file", false, 3)
            .unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![file("/keep/file"), file("/keep/file.tmp")]);
    }

    #[test]
    fn lost_entries_names_a_renamed_entry_by_its_path_after_the_rollback() {
        let f = fixture(&["a"]);
        let repo = &f.repo;
        repo.begin_groups().unwrap();
        repo.rename(f.keep, "a", f.keep, "b", false, 2).unwrap();
        repo.rename(f.keep, "b", f.keep, "c", false, 3).unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![file("/keep/a")]);
    }

    #[test]
    fn lost_entries_names_every_change_of_a_failed_group() {
        let f = fixture(&["old.txt", "gone.txt", "moved.txt"]);
        let repo = &f.repo;
        repo.begin_groups().unwrap();
        let new = repo.mkdir(0, "new", 2).unwrap();
        repo.settle_file(new, "a.txt", 2, f.content).unwrap();
        repo.unlink_file(id(repo, "/keep/gone.txt"), 2).unwrap();
        repo.rename(f.keep, "moved.txt", f.keep, "renamed.txt", false, 2)
            .unwrap();
        repo.set_mtime(id(repo, "/keep/old.txt"), 2).unwrap();
        fail_the_group(repo);

        assert_eq!(
            lost(repo),
            vec![
                file("/keep/gone.txt"),
                file("/keep/moved.txt"),
                file("/keep/old.txt"),
                dir("/new"),
                file("/new/a.txt"),
            ]
        );
    }

    #[test]
    fn a_committed_group_is_not_reported_by_a_later_failure() {
        let f = fixture(&["old.txt"]);
        let repo = &f.repo;
        repo.begin_groups().unwrap();
        repo.set_mtime(id(repo, "/keep/old.txt"), 2).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        assert!(repo.lost_entries().unwrap().is_empty());
        repo.mkdir(0, "second", 3).unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![dir("/second")]);
    }

    #[test]
    fn a_lost_rmdir_is_named() {
        let f = fixture(&[]);
        let repo = &f.repo;
        let sub = repo.mkdir(f.keep, "sub", 1).unwrap();
        repo.begin_groups().unwrap();
        repo.rmdir(sub, 2).unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![dir("/keep/sub")]);
    }

    #[test]
    fn a_lost_purge_is_named() {
        let f = fixture(&["purged.txt"]);
        let repo = &f.repo;
        let purged = id(repo, "/keep/purged.txt");
        repo.unlink_file(purged, 1).unwrap();
        repo.begin_groups().unwrap();
        repo.purge_deleted_entry(purged, false).unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![file("/keep/purged.txt")]);
    }

    #[test]
    fn a_lost_recovery_is_named() {
        let f = fixture(&["rec.txt"]);
        let repo = &f.repo;
        let recovered = id(repo, "/keep/rec.txt");
        repo.unlink_file(recovered, 1).unwrap();
        repo.begin_groups().unwrap();
        repo.recover_deleted_entry(recovered, f.keep, "back.txt", false, 2)
            .unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![file("/keep/rec.txt")]);
    }

    #[test]
    fn a_lost_settle_of_a_pending_write_is_named() {
        let f = fixture(&["old.txt"]);
        let repo = &f.repo;
        let base = id(repo, "/keep/old.txt");
        let other = repo.find_or_create_content(0, &[0xDD; 20], &[]).unwrap();
        repo.begin_groups().unwrap();
        repo.settle_pending_write(base, 2, other, None).unwrap();
        fail_the_group(repo);

        assert_eq!(lost(repo), vec![file("/keep/old.txt")]);
    }
}
