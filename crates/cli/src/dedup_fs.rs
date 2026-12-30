//! `MountFilesystem` backed by a real, open `db::Repository` - REQ-MOUNT-001/002/003/009.
//! Read-only operations, directory structure, and content writes
//! (`create`/`write`/`truncate`/`unlink`, DESIGN-MOUNT-006/009/010/012/013/015 in
//! `docs/design/mount-write-path.md`) are all wired in: a write-intent open/create registers with
//! [`crate::pending_files::PendingFiles`], `write`/`truncate` land in its write-cache chain, and
//! `release` hands a fully-released generation off to [`crate::settle_pool::JobPool`]'s background
//! settle job - never blocking the releasing call itself (DESIGN-MOUNT-006). A job that fails is
//! recorded in [`crate::failure_log::FailureLog`] (DESIGN-MOUNT-009), degrading the session's
//! future write-intent opens to read-only on a `crates/store` I/O failure or a stopped write
//! session; any other database error not specific to one call, from either a background job or a
//! synchronous call (`to_errno_reporting`), is reported once instead of degrading a flag, since it
//! can affect reads too.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use mountfs::{Attr, DirEntry, Errno, FileKind, Handle, MountFilesystem, StatfsInfo};

use crate::content_reader::MissingDataPolicy;
use crate::deleted;
use crate::failure_log::{Failure, FailureLog};
use crate::pending_files::{NewGeneration, PendingFiles};
use crate::ram_budget::{self, DispatchPool};
use crate::settle_pool::{JobPool, SettleJob};
use crate::time_format::TimeDisplay;
use crate::write_cache::MemoryBudget;
use crate::zero_fill_report::{ReadOrigin, ZeroFillReport};

/// Runtime tuning knobs [`DedupFs::new`] needs beyond its structural parameters - grouped to keep
/// that constructor's own parameter count reasonable, and to give `crate::mount` a single value
/// to build once from its own CLI flags and pass through unchanged.
pub struct Tuning {
    /// DESIGN-MEMORY-001's operator-configurable RAM budget total (`--ram-budget-mb`), in bytes.
    pub ram_budget_gross_bytes: u64,
    /// DESIGN-MOUNT-006's write() backpressure delay formula's two constants
    /// (`--backpressure-free-zone-bytes`/`--backpressure-slope-divisor`).
    pub backpressure_free_zone_bytes: u64,
    pub backpressure_slope_divisor: u128,
    /// REQ-MOUNT-007's opt-in (`--purge`): shows `[purge-deleted]` (alongside the always-present
    /// `[show-deleted]`) and allows permanently purging an entry from inside either view.
    /// Meaningless without `read_write` - nothing mutating is ever allowed on a read-only mount
    /// regardless of this flag, so `[purge-deleted]` stays hidden there too (REQ-OPERABILITY-007).
    pub allow_purge: bool,
    /// REQ-MOUNT-012's opt-in (`--restore-original-names`): a `rename()`-based recovery out of
    /// `[all]`/`[all]/[by-time]` uses the entry's own true name at the destination, regardless of
    /// what name the caller's move actually specified. Off by default: `rename()` stays literal
    /// (DESIGN-MOUNT-022).
    pub restore_original_names: bool,
    /// REQ-MOUNT-005's opt-in (`--best-effort`): a read of missing or short stored data returns
    /// zero-value bytes and reports to this (DESIGN-MOUNT-027). `None` keeps the fail-visibly
    /// default.
    pub zero_fill_report: Option<Arc<ZeroFillReport>>,
    /// REQ-OPERABILITY-008's `--utc` opt-in, resolved: which timezone `[all]/[by-time]`'s view
    /// renders its timestamps in. `[deleted]`/`[all]`'s own addressing is unaffected regardless
    /// (stays UTC unconditionally - REQ-TREE-009's stable identity, `crate::deleted`).
    pub time_display: TimeDisplay,
}

pub struct DedupFs {
    repo: Arc<db::Repository>,
    store: Arc<store::ByteStore>,
    read_write: bool,
    cdc_target_size_bits: u32,
    pending: PendingFiles,
    pool: JobPool,
    budget: Arc<MemoryBudget>,
    temp_dir: PathBuf,
    /// The repository's own `data/` directory (`db::data_dir`) - [`Self::statfs`]'s target for
    /// [`mountfs::disk_space`], a single-path query rather than an "enumerate every mounted
    /// filesystem" one specifically to avoid recursing into this process's own mount point (see
    /// that function's own doc comment).
    data_dir: PathBuf,
    /// `None` for a read-only mount, which never submits a settle job that could produce a
    /// failure to log (DESIGN-MOUNT-009) in the first place.
    failure_log: Option<Arc<FailureLog>>,
    backpressure_free_zone_bytes: u64,
    backpressure_slope_divisor: u128,
    allow_purge: bool,
    restore_original_names: bool,
    time_display: TimeDisplay,
    /// What a read for display does about missing or short stored data. The save path has its own
    /// copy in [`JobPool`], distinguished by [`ReadOrigin`].
    read_policy: MissingDataPolicy,
}

impl DedupFs {
    /// `repo_root` is only needed to open DESIGN-MOUNT-009's failure log alongside the metadata
    /// database (`db::meta_dir`) - `repo`/`store` are otherwise already fully open. `spill_dir`
    /// is the write cache's spillover directory (DESIGN-MOUNT-010/018) - `None` defaults to the
    /// OS temp directory, the same as before this parameter existed. The caller is responsible
    /// for validating a given `spill_dir` actually exists (`crate::mount`'s eager check) - this
    /// constructor does not fail just because a `Some` value happens not to.
    /// `tuning.ram_budget_gross_bytes` is DESIGN-MEMORY-001's operator-configurable total
    /// (`--ram-budget-mb`) - any `--db-cache-size` override must already have been applied to
    /// `repo`'s connection before this call, so it is reflected in the `cache_size` reserve read
    /// back below.
    pub fn new(
        repo: db::Repository,
        store: Arc<store::ByteStore>,
        read_write: bool,
        repo_root: &Path,
        spill_dir: Option<PathBuf>,
        tuning: Tuning,
    ) -> io::Result<Self> {
        let cdc_target_size_bits = repo.settings().cdc_target_size_bits();
        let worker_count = std::thread::available_parallelism()
            .map(std::num::NonZero::get)
            .unwrap_or(1);
        // DESIGN-MEMORY-001 (`docs/design/ram-budget.md`): the shared write-cache budget is the
        // gross configurable limit minus this connection's own `cache_size` and a stack reserve
        // for the CDC/hash/persist pool plus a real mount session's own FUSE/WinFSP dispatch pool.
        let cache_size_bytes = repo.cache_size_bytes().map_err(io::Error::other)?;
        let caching_budget_bytes = ram_budget::caching_budget_bytes(
            tuning.ram_budget_gross_bytes,
            cache_size_bytes,
            worker_count as u64,
            DispatchPool::Fuse,
        );
        // Meaningless (and never checked) for a read-only mount: nothing is ever written, so the
        // write-cache budget this checks against is never actually needed - a read-only mount
        // must not be refused over a RAM budget it will never use.
        if read_write {
            let max_chunk_size = cdc::ChunkerConfig::new(Some(cdc_target_size_bits))
                .expect(
                    "cdc_target_size_bits was already validated when the repository was created",
                )
                .max_chunk_size()
                .expect("Some(bits) always yields a bounded max_chunk_size");
            ram_budget::check_fits_max_chunk_size(caching_budget_bytes, max_chunk_size)
                .map_err(io::Error::other)?;
        }
        let repo = Arc::new(repo);
        let failure_log = if read_write {
            Some(Arc::new(FailureLog::open(&db::meta_dir(repo_root))?))
        } else {
            None
        };
        let failure_log_for_pool = failure_log.clone();
        let pool = JobPool::new(
            worker_count,
            Arc::clone(&repo),
            Arc::clone(&store),
            cdc_target_size_bits,
            MissingDataPolicy::for_report(tuning.zero_fill_report.as_ref(), ReadOrigin::Saving),
            move |job: &SettleJob, err| {
                if let Some(log) = &failure_log_for_pool {
                    if let Some(db_err) = err.systemic_db_error() {
                        log.report_database_error_once(now_millis(), &db_err.to_string());
                    }
                    log.record(Failure {
                        parent_id: job.parent_id,
                        name: &job.name,
                        time_millis: now_millis(),
                        systemic: err.is_systemic(),
                        degrades_writes: err.write_degrades_session(),
                        message: err.to_string(),
                    });
                }
            },
        );
        Ok(Self {
            repo,
            store,
            read_write,
            cdc_target_size_bits,
            pending: PendingFiles::new(),
            pool,
            budget: Arc::new(MemoryBudget::new(caching_budget_bytes)),
            temp_dir: spill_dir.unwrap_or_else(std::env::temp_dir),
            data_dir: db::data_dir(repo_root),
            failure_log,
            backpressure_free_zone_bytes: tuning.backpressure_free_zone_bytes,
            backpressure_slope_divisor: tuning.backpressure_slope_divisor,
            allow_purge: tuning.allow_purge,
            restore_original_names: tuning.restore_original_names,
            time_display: tuning.time_display,
            read_policy: MissingDataPolicy::for_report(
                tuning.zero_fill_report.as_ref(),
                ReadOrigin::Visible,
            ),
        })
    }
}

pub(crate) fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the Unix epoch")
        .as_millis() as i64
}

fn to_errno(err: db::Error) -> Errno {
    match err {
        db::Error::NoSuchEntry(_) => Errno::ENOENT,
        db::Error::WrongKind(_) => Errno::ENOTDIR,
        db::Error::DirectoryNotEmpty(_) => Errno::ENOTEMPTY,
        db::Error::EntryAlreadyExists { .. } => Errno::EEXIST,
        db::Error::WouldCreateCycle => Errno::EINVAL,
        db::Error::CannotRemoveRoot => Errno::EINVAL,
        // Never actually reaches here: mountfs's own `!read_write` guard already refuses every
        // structural/write call before `DedupFs` ever calls into `Repository` - but a precise
        // mapping (rather than lumping it into the generic EIO catch-all below) documents intent
        // for a `db::Error` matched exhaustively.
        db::Error::ReadOnlyRepository => Errno::EROFS,
        db::Error::RepositoryAlreadyExists(_)
        | db::Error::TargetNotEmpty(_)
        | db::Error::NoRepositoryHere(_)
        // Never actually reaches here: `adopt_repository`/`open_repository_at` exist only for the
        // temporary migration tool (DESIGN-MIGRATION-004), never called from the mount.
        | db::Error::NoDataDirectory(_)
        | db::Error::SchemaNeedsMigration(_)
        | db::Error::SchemaTooNew(_)
        | db::Error::AssumedReadOnlyMediumWasUnnecessary(_)
        | db::Error::ReadOnlyMediumNotAsserted(_)
        | db::Error::StoreNotAvailable(_)
        | db::Error::NoSettings
        | db::Error::Poisoned
        // A content id comes from the entry that names it, never from the caller.
        | db::Error::NoSuchContent(_)
        // Never actually reaches here: no mount callback calls `record_damage`.
        | db::Error::NotTheEmptyContent(_)
        // Never actually reaches here: no mount callback calls `reclaim`.
        | db::Error::ReclaimStopped { .. }
        // Never actually reaches here: `mount::try_run` opens the repository before a `DedupFs`
        // exists at all.
        | db::Error::MigrationUnfinished(_)
        | db::Error::WalUnavailable(_)
        // Never actually reaches here: `mount::try_run` opens the repository (read-only or
        // read-write) and acquires the write lock once, before a `DedupFs` exists at all - these
        // arms exist only because `db::Error` is matched exhaustively.
        | db::Error::AlreadyLocked(_)
        | db::Error::LockUnavailable { .. }
        | db::Error::LockFileInaccessible { .. }
        | db::Error::ConnectionUnreliable(_)
        // Never actually reaches here: `mount::try_run` builds the free space before a `DedupFs`
        // exists, outside any transaction.
        | db::Error::CheckpointIncomplete
        | db::Error::FreeSpaceNotLoaded
        // `unlink`/`rmdir`/`rename` against a `[deleted]`-addressed entry (REQ-MOUNT-007) resolve
        // the path and call `purge_deleted_entry`/`recover_deleted_entry` as two separate calls,
        // each its own transaction - a concurrent recovery of the same entry racing in between
        // (single-threaded per call, but nothing stops a different handle) is the one way this
        // reaches here for real, not a normal user-facing path.
        | db::Error::NotSoftDeleted(_)
        // Never actually reaches here either: `DedupFs` never calls `backup_metadata`/
        // `restore_metadata` (REQ-MAINTENANCE-001/002 are CLI-only, not exposed through the mount).
        | db::Error::InvalidBackup(_)
        | db::Error::BackupValidityUnknown { .. }
        | db::Error::BackupInvalid { .. }
        | db::Error::PathNotUtf8(_)
        // A group of this session could not be made durable (DESIGN-DURABILITY-006): every later
        // change fails.
        | db::Error::GroupSyncFailed(_)
        | db::Error::WriteSessionFailed(_)
        | db::Error::GroupLost
        // Never reaches here: `DedupFs` calls none of the operations refused in group mode.
        | db::Error::InGroupMode
        | db::Error::Io(_)
        | db::Error::Sqlite(_)
        | db::Error::Migration(_) => Errno::EIO,
    }
}

fn kind_to_mountfs(kind: db::EntryKind) -> FileKind {
    match kind {
        db::EntryKind::Dir => FileKind::Directory,
        db::EntryKind::File => FileKind::File,
    }
}

/// Splits an absolute path (`/a/b/c`) into its parent (`/a/b`) and final component (`c`).
/// `/a` splits into (`/`, `a`).
fn split_path(path: &str) -> Result<(&str, &str), Errno> {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(0) => Ok(("/", &trimmed[1..])),
        Some(idx) => Ok((&trimmed[..idx], &trimmed[idx + 1..])),
        None => Err(Errno::EINVAL),
    }
}

/// What a mount path resolves to once DESIGN-MOUNT-020's `[show-deleted]`/`[purge-deleted]` root
/// prefixes and REQ-TREE-009's `[deleted]`/`[all]`/`[all]/[by-time]` addressing beneath them are
/// taken into account.
#[derive(Clone, Copy)]
enum MountPath {
    /// An ordinary live entry, reached directly - never through `[show-deleted]`/`[purge-deleted]`.
    Live(db::Entry),
    /// A live entry reached through `[show-deleted]`/`[purge-deleted]`'s mirror of the live tree -
    /// same content as the corresponding [`Live`](Self::Live), but its own `readdir` needs
    /// REQ-TREE-009's `[deleted]` marker injected (never the two root-level entries themselves,
    /// which only ever appear in the real root's own listing).
    MirroredLive(db::Entry),
    /// The `[deleted]` segment itself - `parent_id`'s "most recent per name" soft-deleted
    /// children. No `purge_capable` here (unlike [`Deleted`](Self::Deleted)): the view itself is
    /// always refused as a mutation target regardless of which root reached it (REQ-MOUNT-007).
    DeletedChildren { parent_id: i64 },
    /// The `[deleted]/[all]` segment - `parent_id`'s full, disambiguated soft-deleted-child
    /// history.
    AllDeletedChildren { parent_id: i64 },
    /// The `[deleted]/[all]/[by-time]` segment - the same entries as `AllDeletedChildren`, shown
    /// chronologically.
    AllByTimeDeletedChildren { parent_id: i64 },
    /// One specific soft-deleted entry, addressed through any of the three views above.
    /// `purge_capable` is `true` when reached through `[purge-deleted]`.
    Deleted {
        entry: db::DeletedEntry,
        purge_capable: bool,
    },
}

impl MountPath {
    fn from_resolved(resolved: deleted::Resolved, purge_capable: bool) -> Self {
        match resolved {
            deleted::Resolved::Live(entry) => MountPath::MirroredLive(entry),
            deleted::Resolved::DeletedChildren { parent_id } => {
                MountPath::DeletedChildren { parent_id }
            }
            deleted::Resolved::AllDeletedChildren { parent_id } => {
                MountPath::AllDeletedChildren { parent_id }
            }
            deleted::Resolved::AllByTimeDeletedChildren { parent_id } => {
                MountPath::AllByTimeDeletedChildren { parent_id }
            }
            deleted::Resolved::Deleted(entry) => MountPath::Deleted {
                entry,
                purge_capable,
            },
        }
    }
}

/// If `trimmed` (an already-`trim_end_matches('/')`-ed absolute path) is exactly `/segment` or
/// starts with `/segment/`, returns whatever comes after - `""` for the bare case, otherwise the
/// remainder (itself `/`-prefixed, which `deleted::resolve`'s own segment split treats the same as
/// unprefixed). `None` if `trimmed` does not name this exact reserved segment at the root at all.
fn strip_root_segment<'a>(trimmed: &'a str, segment: &str) -> Option<&'a str> {
    let rest = trimmed.strip_prefix('/')?.strip_prefix(segment)?;
    match rest.chars().next() {
        None => Some(""),
        Some('/') => Some(rest),
        _ => None,
    }
}

impl DedupFs {
    /// The repository this filesystem reads and writes, shared with the session's group committer.
    pub fn repository(&self) -> Arc<db::Repository> {
        Arc::clone(&self.repo)
    }

    /// Resolves `path` against DESIGN-MOUNT-020's synthetic root folders and, beneath them,
    /// REQ-TREE-009's own addressing (`crate::deleted::resolve_within`) - or, outside either
    /// folder, plain live resolution, exactly as if neither existed. A real, live root-level entry
    /// literally named `[show-deleted]`/`[purge-deleted]` always wins over the reserved meaning,
    /// the same precedent REQ-TREE-009 already sets for `[deleted]` one level down.
    fn resolve_mount_path(&self, path: &str) -> Result<Option<MountPath>, db::Error> {
        let trimmed = path.trim_end_matches('/');
        for (segment, purge_capable) in [
            (deleted::SHOW_DELETED_SEGMENT, false),
            (deleted::PURGE_DELETED_SEGMENT, true),
        ] {
            let Some(rest) = strip_root_segment(trimmed, segment) else {
                continue;
            };
            if self.repo.resolve_path(&format!("/{segment}"))?.is_some() {
                break;
            }
            if purge_capable && !(self.read_write && self.allow_purge) {
                return Ok(None);
            }
            return Ok(deleted::resolve_within(
                &self.repo,
                rest,
                mountfs::MAX_NAME_BYTES,
                self.time_display,
            )?
            .map(|r| MountPath::from_resolved(r, purge_capable)));
        }
        Ok(self.repo.resolve_path(path)?.map(MountPath::Live))
    }

    fn resolve_mount_path_required(&self, path: &str) -> Result<MountPath, Errno> {
        self.resolve_mount_path(path)
            .map_err(|e| self.to_errno_reporting(e))?
            .ok_or(Errno::ENOENT)
    }

    /// The live entry at `parent_path`, required to be a real, live directory reached *without*
    /// going through `[show-deleted]`/`[purge-deleted]` - `mkdir`/`create`/`rename`/`utimens`'s own
    /// shared parent-resolution step. Refuses with `EACCES` rather than `ENOENT`/`ENOTDIR` for
    /// anything reached through either synthetic root, mirrored live content included - never a
    /// false success creating, writing, or moving something through the read/recovery-only mirror
    /// (REQ-MOUNT-007).
    fn resolve_live_parent(&self, parent_path: &str) -> Result<db::Entry, Errno> {
        match self.resolve_mount_path_required(parent_path)? {
            MountPath::Live(entry) => Ok(entry),
            MountPath::MirroredLive(_)
            | MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. }
            | MountPath::Deleted { .. } => Err(Errno::EACCES),
        }
    }

    /// The most recently soft-deleted child's own deletion timestamp among `parent_id`'s
    /// soft-deleted children, as [`Attr::mtime_millis`] for the `[deleted]`/`[time]` view
    /// containers themselves - `0` if there are none (a view is always addressable directly, per
    /// REQ-TREE-009, even where nothing has ever been deleted at that location). Not covered by
    /// any requirement's own guarantee, unlike a *contained* entry's real mtime (REQ-MOUNT-008);
    /// matches `crate::list.rs`'s own established convention for the same synthetic marker.
    fn synthetic_dir_attr(&self, parent_id: i64) -> Result<Attr, Errno> {
        let children = self
            .repo
            .list_deleted_children(parent_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        let mtime_millis = children
            .iter()
            .map(|(_, e)| e.deleted_at)
            .max()
            .unwrap_or(0);
        Ok(Attr {
            kind: FileKind::Directory,
            size: 0,
            mtime_millis,
        })
    }

    fn require_read_write(&self) -> Result<(), Errno> {
        if self.read_write {
            Ok(())
        } else {
            Err(Errno::EROFS)
        }
    }

    /// DESIGN-MOUNT-009: refuses a new content write once a `crates/store` I/O failure (e.g.
    /// storage full) has degraded this session to read-only - checked by a write-intent
    /// `open`/`create`, a bare `truncate`, and `write` itself (for a handle that was already open
    /// before the session degraded). Directory structure operations (`mkdir`/`rmdir`/`rename`/
    /// `utimens`) and `unlink` are unaffected: none of them need `crates/store` space, so none of
    /// them are doomed to repeat this same cause. A failure of the shared metadata connection
    /// itself (a poisoned lock and the like) does not degrade this flag either - see
    /// [`Self::to_errno_reporting`].
    fn require_not_degraded(&self) -> Result<(), Errno> {
        if self
            .failure_log
            .as_ref()
            .is_some_and(|log| log.is_degraded())
        {
            Err(Errno::EROFS)
        } else {
            Ok(())
        }
    }

    /// [`to_errno`], plus DESIGN-MOUNT-009's one-time report if `err` is a database error not
    /// specific to one call (`crate::settle_pool::is_systemic_db_error`) - every call reaches this
    /// the same way a background job's [`db::Error`] does, so both sides of DESIGN-MOUNT-009 go
    /// through the same classification. Deliberately still returns [`to_errno`]'s ordinary mapping (`EIO` for every
    /// variant this classifies as systemic) rather than `EROFS`: unlike a `crates/store` failure,
    /// this can affect every future call through the connection, reads included, so there is
    /// nothing to gate - only to report once.
    ///
    /// If `err` means the session stopped writing after a failed group
    /// (`crate::settle_pool::stops_writes`), this degrades writes and reports that once instead
    /// ([`FailureLog::report_writes_stopped_once`]): reads keep working there.
    fn to_errno_reporting(&self, err: db::Error) -> Errno {
        if let Some(log) = &self.failure_log {
            if crate::settle_pool::is_systemic_db_error(&err) {
                log.report_database_error_once(now_millis(), &err.to_string());
            } else if crate::settle_pool::stops_writes(&err) {
                log.report_writes_stopped_once(now_millis(), &err.to_string(), || {
                    crate::failure_log::lost_paths(&self.repo)
                });
            }
        }
        to_errno(err)
    }

    /// The failure log of a read-write session, `None` for a read-only one.
    pub fn failure_log(&self) -> Option<Arc<FailureLog>> {
        self.failure_log.clone()
    }

    /// `file_id`'s committed content, as [`NewGeneration`]'s `base_content_id`/
    /// `base_size` need it - skipped (and left as the harmless `(None, 0)`, since unused) when a
    /// writable generation already exists, so a tight sequence of `write` calls on the same
    /// handle only ever pays for this lookup once.
    fn base_for_write(&self, file_id: i64) -> Result<(Option<i64>, u64), Errno> {
        if self.pending.has_writable(file_id) {
            return Ok((None, 0));
        }
        let entry = self
            .repo
            .entry_by_id(file_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        Ok(entry.map_or((None, 0), |entry| (entry.content_id, entry.size)))
    }

    fn new_generation<'a>(
        &'a self,
        base_content_id: Option<i64>,
        base_size: u64,
    ) -> NewGeneration<'a> {
        NewGeneration {
            budget: &self.budget,
            temp_dir: &self.temp_dir,
            base_content_id,
            base_size,
        }
    }

    /// Releases one write-intent handle on `file_id` and, if that leaves behind a generation
    /// ready to settle, hands it to the background job pool - the common tail of `release` and a
    /// standalone `truncate` (see its own doc comment for why it also needs this).
    fn release_and_maybe_submit(&self, file_id: i64) {
        let Some(generation) = self.pending.release(file_id) else {
            return;
        };
        // parent_id/name are a best-effort snapshot, only ever used for a failure-log message -
        // the commit itself (crate::settle_pool::commit, via GenerationSlot::resolve_or_defer)
        // always resolves its actual target fresh, by id, regardless of whether this snapshot is
        // still accurate by the time it runs (DESIGN-MOUNT-015's fix, covering a chain of any
        // depth) - so every generation is submitted unconditionally, with nothing to gate on here.
        let (parent_id, name) = self
            .repo
            .parent_and_name(file_id)
            .ok()
            .flatten()
            .unwrap_or_default();
        self.pool.submit(SettleJob {
            parent_id,
            name,
            time_millis: now_millis(),
            generation,
        });
    }

    /// Appends REQ-TREE-009's `[deleted]` marker entry to `result` if `parent_id` has any
    /// soft-deleted children - [`MountPath::MirroredLive`]'s own `readdir` convention, for both a
    /// live directory and a soft-deleted directory's synthetic view (REQ-TREE-008: the latter's
    /// children are always themselves soft-deleted, so the same marker-if-nonempty rule applies
    /// one level down). Mirrors `crate::list.rs`'s established convention for the same marker.
    fn push_deleted_marker(&self, result: &mut Vec<DirEntry>, parent_id: i64) -> Result<(), Errno> {
        let children = self
            .repo
            .list_deleted_children(parent_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        if !children.is_empty() {
            result.push(DirEntry {
                name: deleted::DELETED_SEGMENT.to_string(),
                kind: FileKind::Directory,
            });
        }
        Ok(())
    }

    /// Appends the mount root's own two synthetic entries to `result`: `[show-deleted]` always,
    /// `[purge-deleted]` only on a `--read-write --purge` mount (DESIGN-MOUNT-020) - skipping
    /// either name a real, live root entry already occupies (REQ-TREE-009's own precedent).
    fn push_synthetic_roots(&self, result: &mut Vec<DirEntry>) -> Result<(), Errno> {
        let mut segments = vec![deleted::SHOW_DELETED_SEGMENT];
        if self.read_write && self.allow_purge {
            segments.push(deleted::PURGE_DELETED_SEGMENT);
        }
        for segment in segments {
            let already_real = self
                .repo
                .resolve_path(&format!("/{segment}"))
                .map_err(|e| self.to_errno_reporting(e))?
                .is_some();
            if !already_real {
                result.push(DirEntry {
                    name: segment.to_string(),
                    kind: FileKind::Directory,
                });
            }
        }
        Ok(())
    }

    /// `readdir` for [`MountPath::DeletedChildren`]: `parent_id`'s "most recent per name" children
    /// (REQ-TREE-009) under their own unmodified names, plus an `[all]` marker once there is any
    /// history at all - the same marker-if-nonempty rule [`Self::push_deleted_marker`] already
    /// uses, so `[all]` stays discoverable by browsing without ever looking non-empty when it
    /// would show nothing beyond what `[deleted]` itself already does.
    fn readdir_deleted_children(&self, parent_id: i64) -> Result<Vec<DirEntry>, Errno> {
        let children = self
            .repo
            .list_deleted_children(parent_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        let mut result: Vec<DirEntry> = deleted::latest_by_name(&children)
            .into_iter()
            .map(|(name, entry)| DirEntry {
                name,
                kind: kind_to_mountfs(entry.entry.kind),
            })
            .collect();
        if !children.is_empty() {
            result.push(DirEntry {
                name: deleted::ALL_SEGMENT.to_string(),
                kind: FileKind::Directory,
            });
        }
        Ok(result)
    }

    /// `readdir` for [`MountPath::AllDeletedChildren`]: `parent_id`'s full, disambiguated
    /// soft-deleted-child history, plus a `[by-time]` marker once there is any history at all
    /// (same marker-if-nonempty rule as [`Self::readdir_deleted_children`]'s own `[all]` marker).
    fn readdir_all_children(&self, parent_id: i64) -> Result<Vec<DirEntry>, Errno> {
        let children = self
            .repo
            .list_deleted_children(parent_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        let mut result: Vec<DirEntry> =
            deleted::display_names_within(&children, mountfs::MAX_NAME_BYTES)
                .into_iter()
                .zip(&children)
                .map(|(name, (_, entry))| DirEntry {
                    name,
                    kind: kind_to_mountfs(entry.entry.kind),
                })
                .collect();
        if !children.is_empty() {
            result.push(DirEntry {
                name: deleted::BY_TIME_SEGMENT.to_string(),
                kind: FileKind::Directory,
            });
        }
        Ok(result)
    }

    /// `readdir` for [`MountPath::AllByTimeDeletedChildren`]: the same children as
    /// [`Self::readdir_all_children`], under always-timestamp-prefixed names instead - no further
    /// synthetic entries, since `[by-time]` is not itself nested any deeper.
    fn readdir_all_by_time_children(&self, parent_id: i64) -> Result<Vec<DirEntry>, Errno> {
        let children = self
            .repo
            .list_deleted_children(parent_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        Ok(deleted::timestamped_display_names(
            &children,
            Some(mountfs::MAX_NAME_BYTES),
            self.time_display,
        )
        .into_iter()
        .zip(&children)
        .map(|(name, (_, entry))| DirEntry {
            name,
            kind: kind_to_mountfs(entry.entry.kind),
        })
        .collect())
    }
}

impl MountFilesystem for DedupFs {
    fn getattr(&self, path: &str) -> Result<Attr, Errno> {
        match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) | MountPath::MirroredLive(entry) => {
                let size = if entry.kind == db::EntryKind::File {
                    self.pending.current_size(entry.id).unwrap_or(entry.size)
                } else {
                    entry.size
                };
                Ok(Attr {
                    kind: kind_to_mountfs(entry.kind),
                    size,
                    mtime_millis: entry.time_millis,
                })
            }
            MountPath::DeletedChildren { parent_id, .. }
            | MountPath::AllDeletedChildren { parent_id, .. }
            | MountPath::AllByTimeDeletedChildren { parent_id, .. } => {
                self.synthetic_dir_attr(parent_id)
            }
            // `st_mtime` is always the entry's own real, stored modification time, never the
            // deletion time, in any of the three views - `entry.time_millis` already is.
            MountPath::Deleted { entry, .. } => Ok(Attr {
                kind: kind_to_mountfs(entry.entry.kind),
                size: entry.entry.size,
                mtime_millis: entry.entry.time_millis,
            }),
        }
    }

    fn readdir(&self, path: &str) -> Result<Vec<DirEntry>, Errno> {
        match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) => {
                if entry.kind != db::EntryKind::Dir {
                    return Err(Errno::ENOTDIR);
                }
                let children = self
                    .repo
                    .list_children(entry.id)
                    .map_err(|e| self.to_errno_reporting(e))?;
                let mut result: Vec<DirEntry> = children
                    .into_iter()
                    .map(|(name, child)| DirEntry {
                        name,
                        kind: kind_to_mountfs(child.kind),
                    })
                    .collect();
                // DESIGN-MOUNT-020: the two synthetic roots only ever appear in the real root's
                // own listing (`entry.id == 0`), never inline elsewhere in the live tree.
                if entry.id == 0 {
                    self.push_synthetic_roots(&mut result)?;
                }
                Ok(result)
            }
            MountPath::MirroredLive(entry) => {
                if entry.kind != db::EntryKind::Dir {
                    return Err(Errno::ENOTDIR);
                }
                let children = self
                    .repo
                    .list_children(entry.id)
                    .map_err(|e| self.to_errno_reporting(e))?;
                // REQ-TREE-009: a real live entry already named `[deleted]` wins outright - it is
                // already in `children` above, so the marker below is only added when nothing
                // real occupies that name yet (matches `crate::list.rs`'s own convention).
                let already_real = children
                    .iter()
                    .any(|(name, _)| name == deleted::DELETED_SEGMENT);
                let mut result: Vec<DirEntry> = children
                    .into_iter()
                    .map(|(name, child)| DirEntry {
                        name,
                        kind: kind_to_mountfs(child.kind),
                    })
                    .collect();
                if !already_real {
                    self.push_deleted_marker(&mut result, entry.id)?;
                }
                Ok(result)
            }
            MountPath::DeletedChildren { parent_id, .. } => {
                self.readdir_deleted_children(parent_id)
            }
            MountPath::AllDeletedChildren { parent_id, .. } => self.readdir_all_children(parent_id),
            MountPath::AllByTimeDeletedChildren { parent_id, .. } => {
                self.readdir_all_by_time_children(parent_id)
            }
            MountPath::Deleted { entry, .. } => {
                if entry.entry.kind != db::EntryKind::Dir {
                    return Err(Errno::ENOTDIR);
                }
                // REQ-TREE-008: a soft-deleted directory's own children are always themselves
                // soft-deleted. No live/dead boundary left to signal here, so its own children
                // appear directly under DESIGN-MOUNT-021's same "most recent per name" default -
                // never a repeated `[deleted]` marker one level down.
                self.readdir_deleted_children(entry.entry.id)
            }
        }
    }

    fn open(&self, path: &str, write_intent: bool) -> Result<Handle, Errno> {
        match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) => {
                if entry.kind == db::EntryKind::Dir {
                    return Err(Errno::EISDIR);
                }
                if write_intent {
                    self.require_read_write()?;
                    self.require_not_degraded()?;
                }
                // Every open counts toward the same handle count, read or write intent alike - a
                // lingering reader delays a written generation's hand-off to the settle pool,
                // which only costs latency, not correctness (DESIGN-MOUNT-007 keeps its content
                // visible regardless).
                self.pending.open(entry.id);
                Ok(Handle(entry.id as u64))
            }
            MountPath::MirroredLive(entry) => {
                if entry.kind == db::EntryKind::Dir {
                    return Err(Errno::EISDIR);
                }
                // Read-only: `[show-deleted]`/`[purge-deleted]` mirror live content for browsing
                // and for reaching the deleted view, never as a second, writable route to it.
                if write_intent {
                    return Err(Errno::EACCES);
                }
                self.pending.open(entry.id);
                Ok(Handle(entry.id as u64))
            }
            MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. } => Err(Errno::EISDIR),
            MountPath::Deleted { entry, .. } => {
                if entry.entry.kind == db::EntryKind::Dir {
                    return Err(Errno::EISDIR);
                }
                if write_intent {
                    return Err(Errno::EACCES);
                }
                // Registered with `self.pending` the same as any other read-only open, even
                // though a soft-deleted entry's content never changes and nothing here ever
                // writes to it: `self.pending`'s handle_count is keyed purely by `entry.id`, with
                // no notion of which `MountPath` variant produced a given open - a live/
                // mirrored-live open on this same id (soft-deleted out from under it, or
                // soft-deleted again after a purge-recreate) could already be registered, or
                // start being registered while this handle is still open. Leaving this open
                // unregistered let its own, unrelated `release()` decrement a live handle's own
                // in-flight count, eventually underflowing it - found the hard way, via a real
                // crash (`release without a matching open`) triggered by editing a file through
                // `[show-deleted]`/`[purge-deleted]` from a real SMB client.
                self.pending.open(entry.entry.id);
                Ok(Handle(entry.entry.id as u64))
            }
        }
    }

    fn read(&self, handle: Handle, offset: u64, size: u32) -> Result<Vec<u8>, Errno> {
        let file_id = handle.0 as i64;
        let repo = self.repo.as_ref();
        let store = self.store.as_ref();
        let read_policy = &self.read_policy;
        let resolve_content = |content_id: i64, position: u64, len: u32| {
            crate::content_reader::read_content(repo, store, content_id, position, len, read_policy)
                .map_err(|errno| io::Error::from_raw_os_error(errno.0))
        };
        if let Some(result) = self.pending.read(file_id, offset, size, &resolve_content) {
            return result.map_err(|_| Errno::EIO);
        }
        let live_entry = self
            .repo
            .entry_by_id(file_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        // A `Handle` opened against a `MountPath::Deleted` entry (REQ-MOUNT-004) is registered
        // with `self.pending` the same as any other read-only handle (see `open`), but never
        // gains a `latest` generation there (nothing ever writes to it), so `self.pending.read`
        // above always falls through to here regardless - falls back to the soft-deleted lookup
        // when the live one comes up empty.
        let content_id = match live_entry {
            Some(entry) => entry.content_id,
            None => {
                let deleted_entry = self
                    .repo
                    .deleted_entry_by_id(file_id)
                    .map_err(|e| self.to_errno_reporting(e))?
                    .ok_or(Errno::EIO)?;
                deleted_entry.entry.content_id
            }
        }
        .expect("kind=File entries always have a content_id (chk_tree_entries_kind_content_id)");
        crate::content_reader::read_content(
            &self.repo,
            &self.store,
            content_id,
            offset,
            size,
            &self.read_policy,
        )
    }

    fn release(&self, handle: Handle) {
        self.release_and_maybe_submit(handle.0 as i64);
    }

    fn statfs(&self) -> Result<StatfsInfo, Errno> {
        let block_size: u32 = 512;
        let (total_bytes, available_bytes) =
            mountfs::disk_space(&self.data_dir).map_err(|_| Errno::EIO)?;
        Ok(StatfsInfo {
            blocks: total_bytes / block_size as u64,
            blocks_free: available_bytes / block_size as u64,
            blocks_available: available_bytes / block_size as u64,
            block_size,
            max_name_length: mountfs::MAX_NAME_BYTES as u32,
            ..Default::default()
        })
    }

    fn mkdir(&self, path: &str) -> Result<(), Errno> {
        self.require_read_write()?;
        let (parent_path, name) = split_path(path)?;
        let parent = self.resolve_live_parent(parent_path)?;
        self.repo
            .mkdir(parent.id, name, now_millis())
            .map_err(|e| self.to_errno_reporting(e))?;
        Ok(())
    }

    fn create(&self, path: &str) -> Result<Handle, Errno> {
        self.require_read_write()?;
        self.require_not_degraded()?;
        let (parent_path, name) = split_path(path)?;
        let parent = self.resolve_live_parent(parent_path)?;
        // DESIGN-MOUNT-015: settles the canonical empty content immediately, so the new file has
        // a real tree_entries.id (and is visible to getattr/readdir/a second open) from the
        // start - no separate in-memory bookkeeping needed for "not yet in the database" at all.
        let empty_content_id = crate::settle::settle(
            &self.repo,
            &self.store,
            self.cdc_target_size_bits,
            0,
            |_, _| Ok(Vec::new()),
            |_| {},
        )
        .map_err(|_| Errno::EIO)?;
        let id = self
            .repo
            .settle_file(parent.id, name, now_millis(), empty_content_id)
            .map_err(|e| self.to_errno_reporting(e))?;
        // DESIGN-MOUNT-016: marks this row eligible for collapsing (hard delete instead of
        // history) once its first real write settles, still untouched.
        self.pending.open_freshly_created(id);
        Ok(Handle(id as u64))
    }

    fn unlink(&self, path: &str) -> Result<(), Errno> {
        self.require_read_write()?;
        match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) => {
                if entry.kind != db::EntryKind::File {
                    return Err(Errno::EISDIR);
                }
                self.repo
                    .unlink_file(entry.id, now_millis())
                    .map_err(|e| self.to_errno_reporting(e))
            }
            // Read-only mirror: never a delete target, regardless of what it mirrors.
            MountPath::MirroredLive(_) => Err(Errno::EACCES),
            // REQ-MOUNT-007: the view itself is never a delete target.
            MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. } => Err(Errno::EACCES),
            MountPath::Deleted {
                entry,
                purge_capable,
            } => {
                if entry.entry.kind != db::EntryKind::File {
                    return Err(Errno::EISDIR);
                }
                // Permission comes from which root the caller went through
                // (`[show-deleted]` vs. `[purge-deleted]`), not from `self.allow_purge` alone -
                // browsing via `[show-deleted]` never allows purging, even on a `--purge` mount.
                if !purge_capable {
                    return Err(Errno::EACCES);
                }
                self.repo
                    .purge_deleted_entry(entry.entry.id, false)
                    .map(|_| ())
                    .map_err(|e| self.to_errno_reporting(e))
            }
        }
    }

    fn rmdir(&self, path: &str) -> Result<(), Errno> {
        self.require_read_write()?;
        match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) => self
                .repo
                .rmdir(entry.id, now_millis())
                .map_err(|e| self.to_errno_reporting(e)),
            MountPath::MirroredLive(_) => Err(Errno::EACCES),
            // REQ-MOUNT-007: the view itself is never a delete target.
            MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. } => Err(Errno::EACCES),
            MountPath::Deleted {
                entry,
                purge_capable,
            } => {
                if entry.entry.kind != db::EntryKind::Dir {
                    return Err(Errno::ENOTDIR);
                }
                if !purge_capable {
                    return Err(Errno::EACCES);
                }
                // REQ-MOUNT-007's non-recursive refusal: `purge_deleted_entry(_, false)` refuses
                // `ENOTEMPTY` while soft-deleted children remain, matching ordinary `rmdir`'s own
                // "target must be empty" contract rather than `dfs del --purge`'s recursive one.
                self.repo
                    .purge_deleted_entry(entry.entry.id, false)
                    .map(|_| ())
                    .map_err(|e| self.to_errno_reporting(e))
            }
        }
    }

    fn rename(&self, old_path: &str, new_path: &str, no_replace: bool) -> Result<(), Errno> {
        self.require_read_write()?;
        let (new_parent_path, new_name) = split_path(new_path)?;
        match self.resolve_mount_path_required(old_path)? {
            MountPath::MirroredLive(_) => Err(Errno::EACCES),
            // REQ-MOUNT-007: renaming the view itself is always refused, under either root.
            MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. } => Err(Errno::EACCES),
            // REQ-MOUNT-004's recovery move-out: `resolve_live_parent` below already refuses
            // (`EACCES`) a `new_path` that resolves into or within either synthetic root, so this
            // is never reached for anything but a genuine move into the live tree.
            MountPath::Deleted { entry, .. } => {
                let new_parent = self.resolve_live_parent(new_parent_path)?;
                // REQ-MOUNT-007: `rename()` stays literal (the caller-given name) by default.
                // REQ-MOUNT-012's `--restore-original-names` substitutes the entry's own true,
                // stored name instead - a no-op for an entry reached through `[deleted]` itself
                // (its display name already *is* the true name), the intended effect for one
                // reached through `[all]`/`[all]/[by-time]` (an older, still-suffixed version).
                let recover_name = if self.restore_original_names {
                    match self
                        .repo
                        .deleted_name_by_id(entry.entry.id)
                        .map_err(|e| self.to_errno_reporting(e))?
                    {
                        Some(true_name) => true_name,
                        None => new_name.to_string(),
                    }
                } else {
                    new_name.to_string()
                };
                self.repo
                    .recover_deleted_entry(
                        entry.entry.id,
                        new_parent.id,
                        &recover_name,
                        no_replace,
                        now_millis(),
                    )
                    .map_err(|e| self.to_errno_reporting(e))
            }
            MountPath::Live(_) => {
                let (old_parent_path, old_name) = split_path(old_path)?;
                let old_parent = self.resolve_live_parent(old_parent_path)?;
                let new_parent = self.resolve_live_parent(new_parent_path)?;
                self.repo
                    .rename(
                        old_parent.id,
                        old_name,
                        new_parent.id,
                        new_name,
                        no_replace,
                        now_millis(),
                    )
                    .map_err(|e| self.to_errno_reporting(e))
            }
        }
    }

    fn utimens(&self, path: &str, mtime_millis: i64) -> Result<(), Errno> {
        self.require_read_write()?;
        match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) => self
                .repo
                .set_mtime(entry.id, mtime_millis)
                .map_err(|e| self.to_errno_reporting(e)),
            // REQ-MOUNT-007: nothing mutating is allowed against either synthetic root beyond the
            // recovery move-out (`rename`) and, under `[purge-deleted]`, purging (`unlink`/
            // `rmdir`).
            MountPath::MirroredLive(_)
            | MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. }
            | MountPath::Deleted { .. } => Err(Errno::EACCES),
        }
    }

    fn write(&self, handle: Handle, offset: u64, data: &[u8]) -> Result<u32, Errno> {
        self.require_not_degraded()?;
        let file_id = handle.0 as i64;
        let (base_content_id, base_size) = self.base_for_write(file_id)?;
        self.pending
            .write(
                file_id,
                offset,
                data,
                self.new_generation(base_content_id, base_size),
            )
            .map_err(|_| Errno::EIO)?;
        // DESIGN-MOUNT-006's backpressure delay - see crate::backpressure's own doc comment.
        std::thread::sleep(crate::backpressure::write_backpressure_delay(
            self.pool.bytes_in_persist_queue(),
            data.len(),
            self.backpressure_free_zone_bytes,
            self.backpressure_slope_divisor,
        ));
        Ok(data.len() as u32)
    }

    fn truncate(&self, path: &str, size: u64) -> Result<(), Errno> {
        self.require_read_write()?;
        self.require_not_degraded()?;
        let entry = match self.resolve_mount_path_required(path)? {
            MountPath::Live(entry) => entry,
            // REQ-MOUNT-007: nothing mutating is allowed against either synthetic root beyond the
            // recovery move-out (`rename`) and, under `[purge-deleted]`, purging (`unlink`/
            // `rmdir`).
            MountPath::MirroredLive(_)
            | MountPath::DeletedChildren { .. }
            | MountPath::AllDeletedChildren { .. }
            | MountPath::AllByTimeDeletedChildren { .. }
            | MountPath::Deleted { .. } => return Err(Errno::EACCES),
        };
        if entry.kind != db::EntryKind::File {
            return Err(Errno::EISDIR);
        }
        let (base_content_id, base_size) = self.base_for_write(entry.id)?;
        // A bare `truncate(path, ...)` (real POSIX allows one with no open handle at all) still
        // needs to flow through the same open -> write-cache -> release -> settle pipeline as an
        // ordinary write - bracketing it in its own open/release pair does exactly that. If a
        // handle is already open on this file, this only bumps and un-bumps the same count
        // around it, never reaching zero and so never prematurely handing off a generation still
        // being actively written through that other handle.
        self.pending.open(entry.id);
        self.pending.truncate(
            entry.id,
            size,
            self.new_generation(base_content_id, base_size),
        );
        self.release_and_maybe_submit(entry.id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::{Duration, Instant};

    fn default_tuning() -> Tuning {
        Tuning {
            ram_budget_gross_bytes: ram_budget::DEFAULT_GROSS_BUDGET_BYTES,
            backpressure_free_zone_bytes: crate::backpressure::DEFAULT_FREE_ZONE_BYTES,
            backpressure_slope_divisor: crate::backpressure::DEFAULT_SLOPE_DIVISOR,
            allow_purge: false,
            restore_original_names: false,
            zero_fill_report: None,
            time_display: TimeDisplay::Utc,
        }
    }

    /// `fs` and `verify_repo`/`verify_store` point at the same repository, opened separately -
    /// `fs` owns the connection actually driving the mount, `verify_repo`/`verify_store` let a
    /// test inspect what a background settle job eventually commits, which `release`/`truncate`
    /// deliberately never wait for (DESIGN-MOUNT-006).
    fn setup(read_write: bool) -> (DedupFs, db::Repository, store::ByteStore, tempfile::TempDir) {
        setup_with_tuning(read_write, default_tuning())
    }

    /// Like [`setup`], but with REQ-MOUNT-007's `allow_purge` opt-in (otherwise off in
    /// [`default_tuning`]) explicitly chosen - `[show-deleted]` itself needs no opt-in any more
    /// (DESIGN-MOUNT-020), always present regardless.
    fn setup_deleted_view(
        read_write: bool,
        allow_purge: bool,
    ) -> (DedupFs, db::Repository, store::ByteStore, tempfile::TempDir) {
        setup_with_tuning(
            read_write,
            Tuning {
                allow_purge,
                ..default_tuning()
            },
        )
    }

    fn setup_with_tuning(
        read_write: bool,
        tuning: Tuning,
    ) -> (DedupFs, db::Repository, store::ByteStore, tempfile::TempDir) {
        let repo_dir = tempfile::tempdir().unwrap();
        let repo_root = repo_dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(12, 1_700_000_000_000),
        )
        .unwrap();
        let fs_repo = db::open_repository(&repo_root).unwrap();
        let verify_repo = db::open_repository(&repo_root).unwrap();
        let verify_store = store::ByteStore::new(db::data_dir(&repo_root), true);
        let fs_store = Arc::new(store::ByteStore::new(db::data_dir(&repo_root), !read_write));
        let fs = DedupFs::new(fs_repo, fs_store, read_write, &repo_root, None, tuning).unwrap();
        (fs, verify_repo, verify_store, repo_dir)
    }

    #[test]
    fn new_refuses_a_read_write_open_with_a_ram_budget_too_small_for_the_configured_chunk_size() {
        let repo_dir = tempfile::tempdir().unwrap();
        let repo_root = repo_dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(12, 1_700_000_000_000),
        )
        .unwrap();
        let repo = db::open_repository(&repo_root).unwrap();
        let store = Arc::new(store::ByteStore::new(db::data_dir(&repo_root), false));
        let tuning = Tuning {
            ram_budget_gross_bytes: 1,
            ..default_tuning()
        };

        let result = DedupFs::new(repo, store, true, &repo_root, None, tuning);
        let Err(err) = result else {
            panic!("expected a RAM-budget-too-small error, got Ok");
        };
        assert!(
            err.to_string().contains("RAM budget too small"),
            "expected the RAM-budget-too-small message, got: {err}"
        );
    }

    #[test]
    fn new_does_not_check_the_ram_budget_at_all_for_a_read_only_open() {
        // Nothing is ever written through a read-only mount, so the write-cache budget this check
        // guards has no bearing on it - an absurdly small ram_budget_gross_bytes must not refuse
        // the open.
        let repo_dir = tempfile::tempdir().unwrap();
        let repo_root = repo_dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(12, 1_700_000_000_000),
        )
        .unwrap();
        let repo = db::open_repository_read_only(&repo_root).unwrap();
        let store = Arc::new(store::ByteStore::new(db::data_dir(&repo_root), true));
        let tuning = Tuning {
            ram_budget_gross_bytes: 1,
            ..default_tuning()
        };

        DedupFs::new(repo, store, false, &repo_root, None, tuning)
            .expect("a read-only open must succeed regardless of how small the RAM budget is");
    }

    /// Polls (bounded) until `verify_repo` sees a live entry at `path` sized `expected_size` -
    /// there is no synchronous "flush" to wait on directly, since a non-blocking `release()` is
    /// DESIGN-MOUNT-006's whole point.
    fn wait_for_settled(verify_repo: &db::Repository, path: &str, expected_size: u64) -> db::Entry {
        for _ in 0..500 {
            if let Some(entry) = verify_repo.resolve_path(path).unwrap()
                && entry.size == expected_size
            {
                return entry;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("{path} did not settle to size {expected_size} within the deadline");
    }

    #[test]
    fn create_then_release_settles_an_empty_file() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.release(handle);
        let entry = wait_for_settled(&verify_repo, "/a.txt", 0);
        assert_eq!(entry.kind, db::EntryKind::File);
    }

    #[test]
    fn write_then_release_settles_the_written_content() {
        let (fs, verify_repo, verify_store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        assert_eq!(fs.write(handle, 0, b"hello world").unwrap(), 11);
        fs.release(handle);

        let entry = wait_for_settled(&verify_repo, "/a.txt", 11);
        let content_id = entry.content_id.unwrap();
        let data = crate::content_reader::read_content(
            &verify_repo,
            &verify_store,
            content_id,
            0,
            11,
            &crate::content_reader::MissingDataPolicy::Fail,
        )
        .unwrap();
        assert_eq!(data, b"hello world");
    }

    fn best_effort_setup() -> (
        DedupFs,
        db::Repository,
        store::ByteStore,
        tempfile::TempDir,
        Arc<ZeroFillReport>,
    ) {
        let report = Arc::new(ZeroFillReport::with_output(Box::new(std::io::sink())));
        let (fs, verify_repo, verify_store, dir) = setup_with_tuning(
            true,
            Tuning {
                zero_fill_report: Some(Arc::clone(&report)),
                ..default_tuning()
            },
        );
        (fs, verify_repo, verify_store, dir, report)
    }

    /// Ends the writes of the store first. Otherwise its next write could go into a removed file
    /// that is still open.
    fn lose_all_stored_data(fs: &DedupFs, dir: &tempfile::TempDir) {
        fs.store.sync().unwrap();
        std::fs::remove_dir_all(db::data_dir(&dir.path().join("repo"))).unwrap();
    }

    #[test]
    fn a_read_of_missing_stored_data_fails_by_default() {
        let (fs, verify_repo, _store, dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello world").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 11);
        lose_all_stored_data(&fs, &dir);

        let handle = fs.open("/a.txt", false).unwrap();
        assert_eq!(fs.read(handle, 0, 11), Err(Errno::EIO));
    }

    #[test]
    fn best_effort_reads_missing_stored_data_as_zero_value_bytes() {
        let (fs, verify_repo, _store, dir, report) = best_effort_setup();
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello world").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 11);
        lose_all_stored_data(&fs, &dir);

        let handle = fs.open("/a.txt", false).unwrap();
        assert_eq!(fs.read(handle, 0, 11).unwrap(), vec![0u8; 11]);
        let summary = report.summary().expect("the read was zero-filled");
        assert!(!summary.contains("while saving"), "{summary}");
    }

    #[test]
    fn best_effort_saves_a_modified_file_with_zero_value_bytes_for_missing_original_data() {
        let (fs, verify_repo, verify_store, dir, report) = best_effort_setup();
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello world").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 11);
        lose_all_stored_data(&fs, &dir);

        let handle = fs.open("/a.txt", true).unwrap();
        fs.write(handle, 11, b"!").unwrap();
        fs.release(handle);

        let entry = wait_for_settled(&verify_repo, "/a.txt", 12);
        let data = crate::content_reader::read_content(
            &verify_repo,
            &verify_store,
            entry.content_id.unwrap(),
            0,
            12,
            &crate::content_reader::MissingDataPolicy::Fail,
        )
        .unwrap();
        assert_eq!(data, b"\0\0\0\0\0\0\0\0\0\0\0!");
        let summary = report.summary().expect("the save read zero-filled data");
        assert!(summary.contains("while saving"), "{summary}");
    }

    #[test]
    fn statfs_reports_the_repository_data_dir_s_real_free_space() {
        let (fs, _verify_repo, _store, _dir) = setup(true);
        let info = fs.statfs().unwrap();
        assert!(info.blocks > 0, "blocks={}", info.blocks);
        assert!(
            info.blocks_available > 0,
            "blocks_available={}",
            info.blocks_available
        );
        assert_eq!(info.blocks_free, info.blocks_available);
    }

    #[test]
    fn write_consults_the_pool_and_sleeps_once_backlog_is_present() {
        let (mut fs, _verify_repo, _store, _dir) = setup(true);
        // A tiny budget makes the write below spill immediately.
        fs.budget = Arc::new(MemoryBudget::new(1));
        // A zero free zone so this test's realistic ~4 MiB backlog (well under
        // DEFAULT_FREE_ZONE_BYTES's 1 GB) still produces a measurable delay - the default's own
        // free zone exists to keep small, ordinary backlogs delay-free, exactly what this test
        // needs to see past to exercise the formula at all.
        fs.backpressure_free_zone_bytes = 0;

        // Release a real, spilled generation - DESIGN-MOUNT-013's hand-off submits a SettleJob
        // carrying its ~4 MiB of spilled_bytes to fs.pool. A single job's backlog contribution
        // only clears once `run_job` finishes entirely (settle_pool.rs's worker_loop), so it stays
        // fully present, not partially drained, for as long as this one job is still in flight.
        let spilling = fs.create("/spills.txt").unwrap();
        fs.write(spilling, 0, &vec![0xABu8; 4 * 1024 * 1024])
            .unwrap();
        fs.release(spilling);

        // Timed immediately after - the settle job above is almost certainly still running, so
        // fs.pool.bytes_in_persist_queue() (the same signal write() itself consults) should still
        // be near its full ~4 MiB, giving this write its own 4 MiB call a real, measurable delay
        // well above ordinary scheduling noise.
        let other = fs.create("/other.txt").unwrap();
        let start = Instant::now();
        fs.write(other, 0, &vec![0u8; 4 * 1024 * 1024]).unwrap();
        let elapsed = start.elapsed();
        fs.release(other);

        assert!(
            elapsed >= Duration::from_millis(5),
            "write() did not add a backlog-driven delay - elapsed only {elapsed:?}"
        );
    }

    #[test]
    fn the_shared_budget_is_fully_available_again_once_every_generation_settles() {
        let (mut fs, verify_repo, _store, _dir) = setup(true);
        // A small, known-size budget: a 10-byte write claims a handle's whole fair share
        // (DESIGN-MOUNT-019, half of what is available). If a settled generation's reservation
        // were never returned to the shared budget, it would shrink by 10 bytes every round below
        // and a later file would eventually be forced to spill even though nothing is still open.
        fs.budget = Arc::new(MemoryBudget::new(20));

        for (name, byte) in [("/a.txt", 0xAAu8), ("/b.txt", 0xBBu8), ("/c.txt", 0xCCu8)] {
            let handle = fs.create(name).unwrap();
            fs.write(handle, 0, &[byte; 10]).unwrap();
            assert_eq!(
                fs.pending.spilled_bytes(handle.0 as i64),
                0,
                "{name}'s write should have fit entirely in memory if the shared budget was \
                 actually returned once the previous file settled"
            );
            fs.release(handle);
            wait_for_settled(&verify_repo, name, 10);
        }
    }

    /// Spawns a real libfuse3 mount of `fs` on its own thread and blocks until it is actually
    /// ready to serve requests.
    ///
    /// Readiness is detected by polling `mount_path`'s own device number (`stat(2)`'s `st_dev`)
    /// until it differs from what it was before the mount thread was spawned, rather than by a
    /// write attempt succeeding - `mount_path` is a real, already-existing directory (from
    /// `tempfile::tempdir()`), and a write against it can succeed trivially against that
    /// underlying directory itself, before libfuse's `mount(2)` call has actually attached over
    /// it - found the hard way: an earlier version of this helper used exactly such a write-based
    /// probe, which reliably reported "ready" while `st_dev` still matched the pre-mount value,
    /// confirmed via a still-failing `fusermount3 -u` immediately after ("entry ... not found in
    /// /etc/mtab"). Once `st_dev` actually changes, every operation against `mount_path` is
    /// necessarily routed through FUSE, so no separate write-based check is needed on top of it.
    ///
    /// Linux-only, like its two callers below: unmounting relies on `fusermount3`
    /// (`unmount_and_join`), which has no Windows equivalent this project uses, and
    /// `crates/mountfs/src/windows/mod.rs` has no working in-process clean-shutdown call at all -
    /// see the callers' own `#[cfg(target_os = "linux")]` for the full reasoning.
    #[cfg(target_os = "linux")]
    fn mount_for_test(
        fs: DedupFs,
        mount_path: &std::path::Path,
    ) -> thread::JoinHandle<io::Result<()>> {
        use std::os::unix::fs::MetadataExt;
        let dev_before_mount = std::fs::metadata(mount_path)
            .expect("mount_path must exist before mounting")
            .dev();
        let handle = {
            let mount_path = mount_path.to_path_buf();
            thread::spawn(move || mountfs::mount(fs, &mount_path, false))
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let dev_now = std::fs::metadata(mount_path)
                .expect("mount_path must remain statable while waiting for the mount")
                .dev();
            if dev_now != dev_before_mount {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "mount did not become ready within 5s (requires /dev/fuse access)"
            );
            thread::sleep(Duration::from_millis(5));
        }
        handle
    }

    #[cfg(target_os = "linux")]
    fn unmount_and_join(mount_path: &std::path::Path, handle: thread::JoinHandle<io::Result<()>>) {
        let status = std::process::Command::new("fusermount3")
            .arg("-u")
            .arg(mount_path)
            .status()
            .expect("failed to run fusermount3 -u");
        assert!(status.success(), "fusermount3 -u failed: {status}");
        handle
            .join()
            .expect("mount thread panicked")
            .expect("mount() returned an error");
    }

    /// Writes `payload` to a brand new file at `path` and forces a real flush through the FUSE
    /// dispatch path before returning - a plain buffered `write(2)` can be satisfied entirely from
    /// the kernel's page cache and never actually reach this filesystem's own `write()` dispatch
    /// at all (found the hard way while writing `DispatchProbeFs`'s own real-mount test), so
    /// `sync_all` is not optional here.
    #[cfg(target_os = "linux")]
    fn timed_synced_write(path: &std::path::Path, payload: &[u8]) -> Duration {
        let start = Instant::now();
        let mut file = std::fs::File::create(path).expect("create against the mount must succeed");
        std::io::Write::write_all(&mut file, payload)
            .expect("write against the mount must succeed");
        file.sync_all()
            .expect("sync_all against the mount must succeed");
        start.elapsed()
    }

    // `unmount_and_join` above unconditionally calls `fusermount3`, a Linux-only tool with no
    // Windows equivalent this project uses - and, unlike a `real_mount_` test that fails cleanly
    // at runtime on a platform it was not written for (the accepted, `--skip real_mount`-handled
    // case), this test mounts on an in-process background thread with no way to unmount it again
    // on Windows at all: `crates/mountfs/src/windows/mod.rs` has no working in-process
    // clean-shutdown call (see `windows_mount_spike_helper.rs`'s own doc comment - Windows-specific
    // real-mount tests use a separate child process, killed via `Child::kill`, specifically
    // because of this). Confirmed on real Windows/WinFSP: running this test there leaves its mount
    // thread permanently blocked inside `mountfs::mount()` (never reaching `unmount_and_join`
    // either way, since the test panics at `wait_for_settled` first) - which then leaves WinFSP
    // itself in a state bad enough that even a *subsequent, unrelated* mount attempt starts
    // failing with "mount point in use". Gated the same way its sibling test above already is, and
    // for the same underlying reason (see that test's own comment) - this is a structural
    // Linux-only dependency, not a timing or backpressure-formula bug worth chasing further on
    // Windows as currently written.
    #[cfg(target_os = "linux")]
    #[test]
    fn real_mount_write_backpressure_delay_grows_then_drains_with_the_persist_queue() {
        let (mut fs, verify_repo, _store, _dir) = setup(true);
        // Free zone at zero and a small slope so a modest, quickly-achievable backlog (a few MB,
        // not DEFAULT_FREE_ZONE_BYTES's 1 GB) produces a clearly measurable delay: gives ~50ms at
        // a ~2 MB backlog and a 128 KiB write (this test's own payload size below), derived the
        // same way DEFAULT_SLOPE_DIVISOR's own doc comment derives its anchor.
        fs.backpressure_free_zone_bytes = 0;
        fs.backpressure_slope_divisor = 5_242_880_000;

        let mount_dir = tempfile::tempdir().unwrap();
        let mount_path = mount_dir.path().to_path_buf();
        let handle = mount_for_test(fs, &mount_path);

        let payload = vec![7u8; 128 * 1024];

        // Baseline: nothing has been released yet, so the persist queue is empty - this write
        // should see no meaningful delay.
        let baseline = timed_synced_write(&mount_path.join("baseline.txt"), &payload);

        // Release a real, sizeable generation - DESIGN-MOUNT-013's hand-off submits it to the
        // background pool, adding its full size to bytes_in_persist_queue until each of its
        // chunks settles (DESIGN-MOUNT-006's incremental per-chunk drain).
        let big_payload = vec![9u8; 8 * 1024 * 1024];
        {
            let mut big =
                std::fs::File::create(mount_path.join("big.txt")).expect("create big.txt");
            std::io::Write::write_all(&mut big, &big_payload).expect("write big.txt");
            big.sync_all().expect("sync_all big.txt");
        } // dropped here - closes the handle, triggering release()

        // Timed immediately after - the settle jobs for big.txt's chunks are almost certainly
        // still in flight, so this write should see a real, measurable delay well above baseline.
        let during_backlog = timed_synced_write(&mount_path.join("during-backlog.txt"), &payload);

        // Wait for big.txt to fully settle - once its entry shows its final size, none of its
        // bytes remain in the persist queue.
        wait_for_settled(&verify_repo, "/big.txt", big_payload.len() as u64);

        // Timed once the persist queue has drained - should be fast again, similar to baseline.
        let after_drain = timed_synced_write(&mount_path.join("after-drain.txt"), &payload);

        unmount_and_join(&mount_path, handle);

        println!(
            "backpressure delay through a real mount: baseline={baseline:?} \
             during_backlog={during_backlog:?} after_drain={after_drain:?}"
        );
        assert!(
            during_backlog > baseline * 3 && during_backlog > Duration::from_millis(10),
            "expected a clearly measurable delay while the persist queue was backlogged: \
             baseline={baseline:?} during_backlog={during_backlog:?}"
        );
        assert!(
            after_drain < during_backlog / 2,
            "expected the delay to drop again once the persist queue drained: \
             during_backlog={during_backlog:?} after_drain={after_drain:?}"
        );
    }

    // `open_o_sync` below uses `std::os::unix::fs::OpenOptionsExt`/`libc::O_SYNC` directly, with
    // no cross-platform equivalent reached for yet - unlike `real_mount_` tests elsewhere that
    // only *fail at runtime* on a platform they were not written for (already an accepted,
    // `--skip real_mount`-handled case), this one does not even compile on Windows without this
    // gate, breaking `cargo test` for the whole crate there. Found and fixed while verifying an
    // unrelated Windows-specific fix in `crates/cli/src/ingest.rs` on real Windows.
    #[cfg(target_os = "linux")]
    #[test]
    fn real_mount_concurrent_handles_converge_toward_the_per_handle_halving_formula() {
        // `write_cache.rs` only spills a write that does not fit a handle's current share, never
        // content already resident in memory from an earlier write (DESIGN-MOUNT-019). B's single
        // write below is also its *first* write, so nothing was memory-resident yet for it to
        // keep - its whole payload spills, same as it would for any handle whose very first write
        // already exceeds its share. The externally-observable signal this test actually checks is
        // binary, not a size split: does a handle spill *at all* for a write comfortably within a
        // "first, alone" equilibrium, but not within a "second, after the first already claimed
        // its share" one.
        let (mut fs, _verify_repo, _store, _dir) = setup(true);
        // 1,000,000-byte budget: DESIGN-MOUNT-019's first-handle-alone equilibrium is half of
        // that (500,000), second-handle-after-the-first's is half of what is left (~250,000).
        fs.budget = Arc::new(MemoryBudget::new(1_000_000));
        let spill_dir = tempfile::tempdir().unwrap();
        fs.temp_dir = spill_dir.path().to_path_buf();

        let mount_dir = tempfile::tempdir().unwrap();
        let mount_path = mount_dir.path().to_path_buf();
        let handle = mount_for_test(fs, &mount_path);

        // 400,000 bytes: comfortably under the 500,000 a first, alone handle can hold (so A must
        // not spill), comfortably over the ~250,000 a second handle competing for what A left
        // behind can hold (so B must spill). A single `write_all` call this size reaches this
        // filesystem's own `write()` dispatch as one real FUSE call, not several smaller ones
        // (confirmed directly, with temporary tracing, while writing this test) - the formula's
        // own per-call fairness math still holds regardless of whether it runs once or several
        // times per handle, so this test does not depend on which happens.
        let write_size = 400_000;
        // Distinct fill bytes so the spill file found below can be matched back to whichever
        // handle actually produced it, by content, rather than assumed.
        let payload_a = vec![0xAAu8; write_size];
        let payload_b = vec![0xBBu8; write_size];

        // `O_SYNC`, not a `sync_all()` call after the fact: `fsync` is `Unimplemented` in
        // `crates/mountfs/src/linux/sys.rs`'s `fuse_operations`, so an explicit fsync request
        // does not reliably force this filesystem's own `write()` dispatch to have run yet - found
        // the hard way, an earlier version of this test relying on `sync_all()` saw zero
        // `try_acquire_share` calls at all for a second file written this way. `O_SYNC` instead
        // makes the kernel treat every `write(2)` itself as synchronous, which does not depend on
        // this filesystem implementing fsync.
        fn open_o_sync(path: &std::path::Path) -> std::fs::File {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .custom_flags(libc::O_SYNC)
                .open(path)
                .expect("O_SYNC create against the mount must succeed")
        }

        // Handle A: opened and written first, alone - must stay entirely memory-resident. Kept
        // open (not dropped) until after the spill-directory check below.
        let mut file_a = open_o_sync(&mount_path.join("a.txt"));
        std::io::Write::write_all(&mut file_a, &payload_a).expect("write a.txt");

        // Handle B: opened only once A already holds its own 500,000-byte share - must spill.
        let mut file_b = open_o_sync(&mount_path.join("b.txt"));
        std::io::Write::write_all(&mut file_b, &payload_b).expect("write b.txt");

        // Inspect the spill directory directly while both handles are still open (not yet
        // released) - DedupFs's own internals have already been moved into the mount thread
        // above, so this is the only way left to observe which cache actually spilled. Content is
        // read *before* either handle is closed below - once closed, release() hands the
        // generation to the background settle pool, and `unmount_and_join` (via `JobPool`'s own
        // `Drop`) waits for that to fully finish, including `SpillFile`'s own `Drop` deleting the
        // spill file - by then there would be nothing left to read.
        // Spill files do not sit directly in the spill directory: they live in one dedicated
        // subdirectory (see `write_cache::SPILL_SUBDIR`), so look inside that.
        let top_level: Vec<_> = std::fs::read_dir(spill_dir.path())
            .expect("read spill_dir")
            .map(|entry| entry.expect("read spill_dir entry"))
            .collect();
        assert_eq!(
            top_level.len(),
            1,
            "expected exactly the write cache's spill subdirectory, found {} entries",
            top_level.len()
        );
        let spill_entries: Vec<_> = std::fs::read_dir(top_level[0].path())
            .expect("read the spill subdirectory")
            .map(|entry| entry.expect("read spill subdirectory entry"))
            .collect();
        assert_eq!(
            spill_entries.len(),
            1,
            "expected exactly one handle (B) to have spilled, found {} spill file(s)",
            spill_entries.len()
        );
        let spilled_content = std::fs::read(spill_entries[0].path()).expect("read spill file");

        drop(file_a);
        drop(file_b);
        unmount_and_join(&mount_path, handle);

        println!(
            "handle-cap halving through a real mount: one spill file found, {} bytes, first byte \
             0x{:02x}",
            spilled_content.len(),
            spilled_content.first().copied().unwrap_or(0)
        );
        assert_eq!(
            spilled_content.len(),
            write_size,
            "the spilled handle's cache should hold its full write once spilled, not just the \
             overflow past its share"
        );
        assert!(
            spilled_content.iter().all(|&b| b == 0xBB),
            "expected the spilled cache to be B's content (0xBB), not A's (0xAA) - A, opened \
             first and alone, should have stayed entirely memory-resident instead"
        );
    }

    #[test]
    fn read_before_release_sees_the_in_progress_write() {
        let (fs, _verify_repo, _store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello world").unwrap();
        let data = fs.read(handle, 0, 11).unwrap();
        assert_eq!(data, b"hello world");
        fs.release(handle);
    }

    #[test]
    fn getattr_reflects_an_in_progress_write_before_release() {
        let (fs, _verify_repo, _store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello world").unwrap();
        assert_eq!(fs.getattr("/a.txt").unwrap().size, 11);
        fs.release(handle);
    }

    #[test]
    fn bare_truncate_without_an_open_handle_still_settles() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 0);

        fs.truncate("/a.txt", 5).unwrap();
        wait_for_settled(&verify_repo, "/a.txt", 5);
    }

    #[test]
    fn unlink_removes_a_settled_file() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 0);

        fs.unlink("/a.txt").unwrap();
        assert!(fs.resolve_mount_path_required("/a.txt").is_err());
    }

    /// Creates, releases, and soft-deletes (unlinks) a file named `a.txt` at the repository root -
    /// the common starting point for the REQ-MOUNT-004/007/008 tests below.
    fn create_and_delete_a_file(fs: &DedupFs, verify_repo: &db::Repository) {
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello").unwrap();
        fs.release(handle);
        wait_for_settled(verify_repo, "/a.txt", 5);
        fs.unlink("/a.txt").unwrap();
    }

    #[test]
    fn show_deleted_is_always_present_at_the_root_needing_no_opt_in() {
        let (fs, _verify_repo, _store, _dir) = setup(false);

        let root = fs.readdir("/").unwrap();
        let marker = root
            .iter()
            .find(|e| e.name == deleted::SHOW_DELETED_SEGMENT)
            .expect("[show-deleted] must always be present, even read-only, with no opt-in");
        assert_eq!(marker.kind, FileKind::Directory);
        assert!(
            !root
                .iter()
                .any(|e| e.name == deleted::PURGE_DELETED_SEGMENT),
            "[purge-deleted] must not appear without --read-write --purge"
        );
        // The real root itself never carries a [deleted] marker inline - only its mirror does.
        assert!(!root.iter().any(|e| e.name == deleted::DELETED_SEGMENT));
    }

    #[test]
    fn purge_deleted_needs_both_read_write_and_purge() {
        let (read_only, _verify_repo, _store, _dir) = setup_deleted_view(false, true);
        assert!(
            !read_only
                .readdir("/")
                .unwrap()
                .iter()
                .any(|e| e.name == deleted::PURGE_DELETED_SEGMENT),
            "[purge-deleted] must not appear on a read-only mount even with --purge"
        );
        assert_eq!(
            read_only.getattr("/[purge-deleted]").unwrap_err(),
            Errno::ENOENT
        );

        let (read_write_only, _verify_repo, _store, _dir) = setup_deleted_view(true, false);
        assert!(
            !read_write_only
                .readdir("/")
                .unwrap()
                .iter()
                .any(|e| e.name == deleted::PURGE_DELETED_SEGMENT),
            "[purge-deleted] must not appear on --read-write alone, without --purge"
        );

        let (both, _verify_repo, _store, _dir) = setup_deleted_view(true, true);
        assert!(
            both.readdir("/")
                .unwrap()
                .iter()
                .any(|e| e.name == deleted::PURGE_DELETED_SEGMENT),
            "[purge-deleted] must appear once both --read-write and --purge are given"
        );
    }

    #[test]
    fn show_deleted_mirrors_the_live_tree_and_reveals_the_deleted_marker_once_history_exists() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);

        let mirrored_root = fs.readdir("/[show-deleted]").unwrap();
        let marker = mirrored_root
            .iter()
            .find(|e| e.name == deleted::DELETED_SEGMENT)
            .expect("the [deleted] marker must appear once there is deletion history");
        assert_eq!(marker.kind, FileKind::Directory);

        let view = fs.readdir("/[show-deleted]/[deleted]").unwrap();
        assert!(view.iter().any(|e| e.name == deleted::ALL_SEGMENT));
        let entry = view
            .iter()
            .find(|e| e.name == "a.txt")
            .expect("the soft-deleted file must be listed under its own unmodified name");
        assert_eq!(entry.kind, FileKind::File);

        let attr = fs.getattr("/[show-deleted]/[deleted]/a.txt").unwrap();
        assert_eq!(attr.kind, FileKind::File);
        assert_eq!(attr.size, 5);
    }

    #[test]
    fn deleted_entries_are_readable_through_the_view() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);

        let handle = fs.open("/[show-deleted]/[deleted]/a.txt", false).unwrap();
        let data = fs.read(handle, 0, 5).unwrap();
        assert_eq!(data, b"hello");
        fs.release(handle);
    }

    #[test]
    fn write_intent_against_a_deleted_entry_is_refused() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);

        assert_eq!(
            fs.open("/[show-deleted]/[deleted]/a.txt", true)
                .unwrap_err(),
            Errno::EACCES
        );
    }

    // A real crash reproduced here at the `DedupFs` level: releasing a `MountPath::Deleted`
    // handle must not corrupt `self.pending`'s bookkeeping for the same underlying entry -
    // `self.pending`'s handle_count is keyed purely by `entry.id`, shared by every `MountPath`
    // variant that can resolve to the same underlying row, with no notion of which one produced a
    // given open. Found via a real SMB client editing a file through `[show-deleted]`/
    // `[purge-deleted]`, which crashed the whole mount process (a panic inside a FUSE `release()`
    // callback cannot unwind - `crates/mountfs/src/linux/mod.rs`'s `dispatch_release`).
    //
    // Deliberately does not wait for the write below to settle before deleting/reopening it - a
    // `PendingFiles` entry survives at handle_count 0 as long as its `latest` generation has not
    // yet been marked terminal by the background settle job (`PendingFiles::release`'s own
    // `entry.latest.as_ref().is_some_and(is_terminal)` check), which is exactly the real-world
    // window this bug needs: `writable` gets handed off (and cleared) on the *first* handle to
    // drop the count to zero, but `latest` keeps the entry alive a little longer, long enough for
    // an extra, wrongly-unregistered release to observe a present-but-already-zero handle_count
    // and underflow it. Reliable without any real race: everything below is a handful of
    // synchronous, in-process calls with no yield in between, settling comfortably faster than
    // that in practice, but nowhere near fast enough to land inside this call chain.
    #[test]
    fn releasing_a_deleted_view_handle_does_not_corrupt_a_still_settling_entrys_handle_count() {
        let (fs, _verify_repo, _store, _dir) = setup(true);
        let write_handle = fs.create("/a.txt").unwrap();
        fs.write(write_handle, 0, b"hello").unwrap();

        // A second, plain read-only handle on the same live entry - keeps handle_count above zero
        // across `write_handle`'s own release below, so `writable` is handed off (and cleared)
        // without yet removing the entry (still kept alive by `latest`, per the comment above).
        let read_handle = fs.open("/a.txt", false).unwrap();
        fs.release(write_handle);

        // Soft-deleted while `read_handle` is still open (REQ-MOUNT-004 allows this independently
        // of any open handle) - now also reachable through `[show-deleted]`.
        fs.unlink("/a.txt").unwrap();

        // A third, Deleted-view handle on the exact same underlying entry, opened and released in
        // full - before the fix, opening this never registered with `self.pending`, but releasing
        // it still unconditionally decremented whatever count already sat under this same
        // `entry.id`, i.e. `read_handle`'s own.
        let deleted_handle = fs.open("/[show-deleted]/[deleted]/a.txt", false).unwrap();
        fs.release(deleted_handle);

        // Must not panic (`release without a matching open`) - the actual crash this reproduces.
        fs.release(read_handle);
    }

    #[test]
    fn write_intent_against_mirrored_live_content_is_refused() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 5);

        // Read-only: browsing and reaching the deleted view, never a second writable route to
        // ordinary live content alongside its own plain path.
        let handle = fs.open("/[show-deleted]/a.txt", false).unwrap();
        fs.release(handle);
        assert_eq!(
            fs.open("/[show-deleted]/a.txt", true).unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn all_lists_the_full_history_disambiguated_and_all_by_time_lists_it_chronologically() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"second").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 6);
        fs.unlink("/a.txt").unwrap();

        let all_view = fs.readdir("/[show-deleted]/[deleted]/[all]").unwrap();
        assert!(all_view.iter().any(|e| e.name == deleted::BY_TIME_SEGMENT));
        // Two history entries for the same name - disambiguated with a timestamp suffix.
        assert_eq!(
            all_view
                .iter()
                .filter(|e| e.name.starts_with("a ["))
                .count(),
            2,
            "got {all_view:?}"
        );

        let by_time_view = fs
            .readdir("/[show-deleted]/[deleted]/[all]/[by-time]")
            .unwrap();
        assert_eq!(by_time_view.len(), 2);
        assert_ne!(by_time_view[0].name, by_time_view[1].name);
        for entry in &by_time_view {
            // Always-prefixed with a timestamp (REQ-TREE-009) - falls back to a trailing id
            // suffix rather than "...a.txt" verbatim when both deletions land in the same second,
            // which a fast test run can easily do.
            assert_ne!(entry.name, "a.txt");
        }
    }

    #[test]
    fn recovery_via_rename_moves_a_deleted_entry_back_to_the_live_tree() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);

        fs.rename("/[show-deleted]/[deleted]/a.txt", "/restored.txt", false)
            .unwrap();

        let attr = fs.getattr("/restored.txt").unwrap();
        assert_eq!(attr.kind, FileKind::File);
        assert_eq!(attr.size, 5);
        assert!(
            fs.readdir("/[show-deleted]/[deleted]").unwrap().is_empty(),
            "nothing (including the now-empty [all] marker) should remain once a.txt is gone"
        );
    }

    #[test]
    fn recovering_a_deleted_directory_cascades_its_own_recently_deleted_children_back_too() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        fs.mkdir("/photos").unwrap();
        for name in ["one.jpg", "two.jpg"] {
            let handle = fs.create(&format!("/photos/{name}")).unwrap();
            fs.write(handle, 0, b"x").unwrap();
            fs.release(handle);
            wait_for_settled(&verify_repo, &format!("/photos/{name}"), 1);
            fs.unlink(&format!("/photos/{name}")).unwrap();
        }
        fs.rmdir("/photos").unwrap();
        assert!(fs.getattr("/photos").is_err());

        fs.rename("/[show-deleted]/[deleted]/photos", "/photos", false)
            .unwrap();

        // The whole directory comes back exactly as browsing it would have shown - both images,
        // under their own original names, no manual per-file recovery needed.
        assert_eq!(fs.getattr("/photos").unwrap().kind, FileKind::Directory);
        for name in ["one.jpg", "two.jpg"] {
            let attr = fs
                .getattr(&format!("/photos/{name}"))
                .unwrap_or_else(|_| panic!("{name} should have come back live with photos"));
            assert_eq!(attr.kind, FileKind::File);
        }
    }

    #[test]
    fn renaming_the_view_itself_is_always_refused() {
        let (fs, verify_repo, _store, _dir) = setup_deleted_view(true, true);
        create_and_delete_a_file(&fs, &verify_repo);

        assert_eq!(
            fs.rename("/[show-deleted]/[deleted]", "/somewhere", false)
                .unwrap_err(),
            Errno::EACCES
        );
        assert_eq!(
            fs.rename("/[purge-deleted]/[deleted]", "/somewhere-else", false)
                .unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn moving_a_live_entry_into_the_view_is_refused() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);
        let handle = fs.create("/b.txt").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/b.txt", 0);

        assert_eq!(
            fs.rename("/b.txt", "/[show-deleted]/[deleted]/b.txt", false)
                .unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn purge_is_refused_through_show_deleted_even_when_purge_is_globally_on() {
        // Permission comes from which root the caller went through, not from --purge alone - a
        // mount can have both [show-deleted] and [purge-deleted] available at once, and browsing
        // via the former must never allow purging just because the latter also exists.
        let (fs, verify_repo, _store, _dir) = setup_deleted_view(true, true);
        create_and_delete_a_file(&fs, &verify_repo);

        assert_eq!(
            fs.unlink("/[show-deleted]/[deleted]/a.txt").unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn purge_permanently_removes_the_entry_through_purge_deleted() {
        let (fs, verify_repo, _store, _dir) = setup_deleted_view(true, true);
        create_and_delete_a_file(&fs, &verify_repo);

        fs.unlink("/[purge-deleted]/[deleted]/a.txt").unwrap();
        assert!(fs.getattr("/[purge-deleted]/[deleted]/a.txt").is_err());
        assert!(
            fs.readdir("/[purge-deleted]/[deleted]").unwrap().is_empty(),
            "nothing should remain once a.txt is genuinely gone"
        );
    }

    #[test]
    fn rmdir_on_the_view_itself_is_always_refused() {
        let (fs, verify_repo, _store, _dir) = setup_deleted_view(true, true);
        create_and_delete_a_file(&fs, &verify_repo);

        assert_eq!(
            fs.rmdir("/[purge-deleted]/[deleted]").unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn rmdir_of_a_deleted_directory_refuses_ontop_of_soft_deleted_children_non_recursively() {
        let (fs, verify_repo, _store, _dir) = setup_deleted_view(true, true);
        fs.mkdir("/dir").unwrap();
        let handle = fs.create("/dir/child.txt").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/dir/child.txt", 0);
        fs.unlink("/dir/child.txt").unwrap();
        fs.rmdir("/dir").unwrap();

        assert_eq!(
            fs.rmdir("/[purge-deleted]/[deleted]/dir").unwrap_err(),
            Errno::ENOTEMPTY
        );
    }

    #[test]
    fn mkdir_and_create_refuse_a_parent_inside_the_view() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);

        assert_eq!(
            fs.mkdir("/[show-deleted]/[deleted]/sub").unwrap_err(),
            Errno::EACCES
        );
        assert_eq!(
            fs.create("/[show-deleted]/[deleted]/new.txt").unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn utimens_and_truncate_refuse_a_target_inside_the_view() {
        let (fs, verify_repo, _store, _dir) = setup(true);
        create_and_delete_a_file(&fs, &verify_repo);

        assert_eq!(
            fs.utimens("/[show-deleted]/[deleted]/a.txt", 123)
                .unwrap_err(),
            Errno::EACCES
        );
        assert_eq!(
            fs.truncate("/[show-deleted]/[deleted]/a.txt", 0)
                .unwrap_err(),
            Errno::EACCES
        );
    }

    #[test]
    fn restore_original_names_substitutes_the_true_name_when_recovering_an_older_version() {
        let (fs, verify_repo, _store, _dir) = setup_with_tuning(
            true,
            Tuning {
                restore_original_names: true,
                zero_fill_report: None,
                ..default_tuning()
            },
        );
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"first").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 5);
        fs.unlink("/a.txt").unwrap();
        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"second").unwrap();
        fs.release(handle);
        wait_for_settled(&verify_repo, "/a.txt", 6);
        fs.unlink("/a.txt").unwrap();

        // The older ("first") entry is only reachable through [all], under a timestamp-suffixed
        // name - moving it with an explicit, different destination name must still land under
        // its own true original name once --restore-original-names is on.
        let all_view = fs.readdir("/[show-deleted]/[deleted]/[all]").unwrap();
        let older_name = all_view
            .iter()
            .find(|e| e.name.starts_with("a [") && e.name != "a.txt")
            .map(|e| e.name.clone())
            .expect("both history entries must be listed under [all]");
        // Pick whichever of the two disambiguated names is not simply reused unchanged, to
        // reliably target the entry that is *not* the current "most recent" one.
        let deleted_children = &all_view;
        assert_eq!(
            deleted_children.len(),
            3,
            "two entries plus [by-time]: {all_view:?}"
        );

        fs.rename(
            &format!("/[show-deleted]/[deleted]/[all]/{older_name}"),
            "/deliberately-different-name.txt",
            false,
        )
        .unwrap();

        assert!(
            fs.getattr("/deliberately-different-name.txt").is_err(),
            "must not use the caller-given name once --restore-original-names is on"
        );
        let attr = fs.getattr("/a.txt");
        assert!(
            attr.is_ok(),
            "must use the entry's own true original name instead"
        );
    }

    #[test]
    fn overwriting_an_existing_file_settles_a_new_generation_with_the_new_content() {
        let (fs, verify_repo, verify_store, _dir) = setup(true);
        let first = fs.create("/a.txt").unwrap();
        fs.write(first, 0, b"one").unwrap();
        fs.release(first);
        let first_entry = wait_for_settled(&verify_repo, "/a.txt", 3);

        let second = fs.open("/a.txt", true).unwrap();
        fs.write(second, 0, b"two-two").unwrap();
        fs.release(second);
        let second_entry = wait_for_settled(&verify_repo, "/a.txt", 7);

        assert_ne!(
            first_entry.id, second_entry.id,
            "a new history entry, not an in-place update"
        );
        let data = crate::content_reader::read_content(
            &verify_repo,
            &verify_store,
            second_entry.content_id.unwrap(),
            0,
            7,
            &crate::content_reader::MissingDataPolicy::Fail,
        )
        .unwrap();
        assert_eq!(data, b"two-two");
    }

    #[test]
    fn write_operations_are_rejected_on_a_read_only_mount() {
        let (fs, _verify_repo, _store, _dir) = setup(false);
        assert_eq!(fs.create("/a.txt").unwrap_err(), Errno::EROFS);
        assert_eq!(fs.truncate("/a.txt", 5).unwrap_err(), Errno::EROFS);
        assert_eq!(fs.unlink("/a.txt").unwrap_err(), Errno::EROFS);
    }

    #[test]
    fn a_systemic_settle_failure_degrades_the_session_to_read_only_and_is_logged() {
        let repo_dir = tempfile::tempdir().unwrap();
        let repo_root = repo_dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(12, 1_700_000_000_000),
        )
        .unwrap();
        let fs_repo = db::open_repository(&repo_root).unwrap();
        // A read-only store deterministically fails every real chunk write, standing in for
        // DESIGN-MOUNT-009's systemic case (e.g. storage full) without actually needing to fill a
        // disk. `create`'s own empty-content settle never calls `store.write` at all (no chunks),
        // so it still succeeds even here - only a settle with real bytes hits this.
        let fs_store = Arc::new(store::ByteStore::new(db::data_dir(&repo_root), true));
        let fs = DedupFs::new(fs_repo, fs_store, true, &repo_root, None, default_tuning()).unwrap();

        let handle = fs.create("/a.txt").unwrap();
        fs.write(handle, 0, b"hello").unwrap();
        fs.release(handle);

        // The failure is recorded asynchronously (DESIGN-MOUNT-006's non-blocking `release`) -
        // poll a fresh write-intent open until it starts observing the degradation.
        let mut degraded = false;
        for _ in 0..500 {
            if fs.create("/probe.txt") == Err(Errno::EROFS) {
                degraded = true;
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(degraded, "session did not degrade to read-only in time");

        let log = std::fs::read_to_string(db::meta_dir(&repo_root).join("write-failures.log"))
            .expect("the failure log file must exist");
        assert!(log.contains("systemic"), "log contents: {log}");
        assert!(log.contains("a.txt"), "log contents: {log}");
    }

    #[test]
    fn a_systemic_db_error_from_a_synchronous_call_is_reported_once_without_degrading_writes() {
        // Exercises `to_errno_reporting` directly with a synthetic
        // `db::Error::Poisoned`, the same way `tree.rs`'s own tests bypass a platform gate to
        // reach the logic underneath it: there is no way to actually poison `db::Repository`'s
        // internal lock through its public API from here, and doing so is `db`'s own concern, not
        // this method's - what this method owns is the mapping/reporting once a systemic
        // `db::Error` surfaces, which this reaches directly.
        let (fs, _verify_repo, _store, repo_dir) = setup(true);
        let repo_root = repo_dir.path().join("repo");

        let errno = fs.to_errno_reporting(db::Error::Poisoned);
        assert_eq!(errno, Errno::EIO);
        assert!(
            !fs.failure_log.as_ref().unwrap().is_degraded(),
            "a connection-dead report must not degrade write-intent opens - reads are equally \
             broken, unlike a crates/store I/O failure"
        );

        let log_path = db::meta_dir(&repo_root).join("write-failures.log");
        let log = std::fs::read_to_string(&log_path).expect("the failure log file must exist");
        assert_eq!(log.lines().count(), 1, "log contents: {log}");
        assert!(log.contains("database error"), "log contents: {log}");

        // A second occurrence still maps to the same errno, but must not add a second line.
        let errno_again = fs.to_errno_reporting(db::Error::Poisoned);
        assert_eq!(errno_again, Errno::EIO);
        let log_after_second = std::fs::read_to_string(&log_path).unwrap();
        assert_eq!(
            log_after_second.lines().count(),
            1,
            "log contents: {log_after_second}"
        );
    }

    #[test]
    fn a_synchronous_change_after_a_failed_group_degrades_writes() {
        let (fs, _verify_repo, _store, repo_dir) = setup(true);
        let repo_root = repo_dir.path().join("repo");
        let repo = fs.repository();
        repo.begin_groups().unwrap();
        fs.mkdir("/a").unwrap();
        repo.end_group(|| Err(std::io::Error::other("device gone")))
            .unwrap_err();

        assert_eq!(fs.mkdir("/b"), Err(Errno::EIO));
        assert!(fs.failure_log.as_ref().unwrap().is_degraded());
        assert_eq!(fs.create("/c.txt"), Err(Errno::EROFS));
        let log = std::fs::read_to_string(db::meta_dir(&repo_root).join("write-failures.log"))
            .expect("the failure log file must exist");
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "log contents: {log}");
        assert!(lines[0].contains("writes stopped"), "log contents: {log}");
        assert!(lines[0].contains("device gone"), "log contents: {log}");
        assert!(lines[1].ends_with(r#" lost: "/a""#), "log contents: {log}");
    }
}
