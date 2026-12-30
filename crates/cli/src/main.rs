mod backpressure;
mod check;
mod chunk_check;
mod content_reader;
mod create_repo;
mod damage_events;
mod dangerous_option;
mod db_backup;
mod db_check_backup;
mod db_compact;
mod db_restore;
mod dedup_fs;
mod del;
mod deleted;
mod entry_format;
mod failure_log;
mod find;
mod group_commit;
mod ignore_rules;
mod ingest;
mod interrupt;
mod list;
mod migrate_content;
mod migrate_scala_repo;
mod mount;
mod pending_files;
mod ram_budget;
mod reclaim;
mod recovery_check;
mod reference_path;
mod repo_path;
mod restore;
mod scala_import;
mod session_state;
mod session_sync;
mod settle;
mod settle_pool;
mod source_links;
mod source_path;
mod stats;
mod target_path;
#[cfg(test)]
mod test_support;
mod time_format;
mod unlock;
mod usage_log;
mod write_cache;
mod zero_fill_report;

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use clap::{Args, CommandFactory, FromArgMatches, Parser, Subcommand, parser::ValueSource};

/// REQ-CLI-005's default when `--cdc-target-size-bits` is not given - content-defined chunking
/// with an average chunk size a little above 1 MiB.
const DEFAULT_CDC_TARGET_SIZE_BITS: u32 = 20;

#[derive(Args)]
struct ChunkingArgs {
    /// Content-defined chunking's target chunk size, in bits (6-23) - average chunk size ends up
    /// slightly above 2^bits. Defaults to 20 if not given. This choice is fixed for the
    /// repository's lifetime once created - it cannot be changed later.
    #[arg(long)]
    cdc_target_size_bits: Option<u32>,
}

/// Resolves `ChunkingArgs` into the value `create_repo::run` expects: an explicit or defaulted
/// target size (REQ-CLI-005) - REQ-STORAGE-003 no longer offers a separate whole-file mode.
fn resolve_cdc_target_size_bits(explicit_bits: Option<u32>) -> u32 {
    explicit_bits.unwrap_or(DEFAULT_CDC_TARGET_SIZE_BITS)
}

#[derive(Args)]
struct RamBudgetArgs {
    /// The memory budget this process aims to stay within, in megabytes. A higher budget allows
    /// more caching, which can improve performance.
    #[arg(long, default_value_t = ram_budget::DEFAULT_GROSS_BUDGET_BYTES / (1024 * 1024))]
    ram_budget_mb: u64,
}

#[derive(Args)]
struct ReadOnlyMediumArgs {
    /// Allows opening a repository that lives on genuinely read-only media, which would
    /// otherwise fail to open. If the repository is nonetheless modified by another process
    /// while this command has it open, the result is undefined behavior and can include data
    /// corruption.
    #[arg(long)]
    assume_read_only_medium: bool,
}

/// REQ-OPERABILITY-008's own opt-in, shared by every command that shows a timestamp: local
/// timezone by default, this command's own escape hatch into UTC.
#[derive(Args)]
struct UtcArgs {
    /// Shows timestamps in UTC instead of the local timezone (the default). Does not affect
    /// `[deleted]`'s own disambiguated names (`dfs list`/`dfs restore`'s output, or a mounted
    /// read-write session's own `[deleted]` view) - that addressing stays UTC unconditionally,
    /// since it is a stable identity meant to be pasted between commands and sessions, not a
    /// place for a display preference to leak into.
    #[arg(long)]
    utc: bool,
}

/// [`UtcArgs::utc`] resolved into the enum [`time_format`] itself works with.
fn time_display(utc: bool) -> time_format::TimeDisplay {
    if utc {
        time_format::TimeDisplay::Utc
    } else {
        time_format::TimeDisplay::Local
    }
}

#[derive(Args)]
struct BackpressureArgs {
    /// Slows writes down once too much data is still waiting to be saved to the repository, so a slow or
    /// busy repository cannot build up an unbounded backlog of not-yet-saved content. Below this
    /// much backlog, in bytes, writes are never slowed down at all.
    #[arg(long, default_value_t = crate::backpressure::DEFAULT_FREE_ZONE_BYTES)]
    backpressure_free_zone_bytes: u64,
    /// How quickly writes get slowed down further as the backlog grows past
    /// `--backpressure-free-zone-bytes` - a smaller value slows writes down faster for the same
    /// backlog.
    #[arg(long, default_value_t = crate::backpressure::DEFAULT_SLOPE_DIVISOR)]
    backpressure_slope_divisor: u128,
}

#[derive(Subcommand)]
enum Commands {
    // REQ-CLI-005.
    /// Creates a new, empty repository.
    CreateRepo {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        #[command(flatten)]
        chunking: ChunkingArgs,
    },
    // REQ-INGEST-001/002/003/004/005/006/009/010.
    /// Imports one or more directories or files into the repository, deduplicating their
    /// content along the way. Follows symbolic links and Windows junctions.
    Ingest {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// An earlier ingest's target repository path to accelerate this run against:
        /// a source file matching a same-named, same-size, same-modified-time
        /// file under it is linked to that existing content without being read again.
        /// Each segment can contain the wildcards `*` and `?`. Of all matching directories with
        /// content, the alphabetically last one is used, for example the latest one of
        /// "/backups/*". Quote the path, so that the shell does not resolve the wildcards.
        #[arg(long)]
        reference: Option<String>,
        /// Skip the likeness check that --reference actually corresponds to the sources being
        /// ingested, and use it regardless. A source file can then be stored with unrelated
        /// content that only matches by name, size and modification time.
        #[arg(long, requires = "reference")]
        force_reference: bool,
        /// One or more directories or files to import, followed by the target repository path.
        /// On Windows, the last segment of a source can contain the wildcards `*` and `?`.
        /// Each `/`-separated segment of the target must already exist by default; prefix a
        /// segment with `+` to create it on demand, or with `!` to require it be
        /// freshly created. Marking a segment either way makes every segment below it default to
        /// `+`. A segment may also contain date/time placeholders in square brackets (`yyyy`/`MM`/`dd`/`HH`/
        /// `mm`/`ss`, e.g. `[yyyy-MM-dd]`), which will be resolved against this run's start time.
        #[arg(required = true, num_args = 2.., value_name = "PATH")]
        paths: Vec<String>,
        #[command(flatten)]
        ram_budget: RamBudgetArgs,
    },
    // REQ-MOUNT-001.
    /// Mounts a repository as a real filesystem.
    Mount {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Directory to mount at. On Linux, this directory must already exist - fuse3 refuses to
        /// mount onto a path that does not. On Windows, it does not need to already exist - WinFSP
        /// creates it itself and removes it again on unmount.
        mountpoint: PathBuf,
        // REQ-MOUNT-002/003.
        /// Allow structural changes, content writes, and modification-time updates through the
        /// mount. Without this, the mount is read-only.
        #[arg(long)]
        read_write: bool,
        // REQ-MOUNT-007.
        /// Additionally shows `[purge-deleted]` at the mount root (alongside the always-present
        /// `[show-deleted]`). Deleting an entry inside `[purge-deleted]` removes it permanently.
        /// Meaningless without `--read-write` - nothing mutating is ever allowed on a read-only
        /// mount regardless of this flag.
        #[arg(long)]
        purge: bool,
        // REQ-MOUNT-012.
        /// A `rename()`-based recovery out of `[all]`/`[all]/[by-time]` (an entry other than the
        /// most recent one for its name) uses that entry's own true, stored name at the
        /// destination, regardless of what name the move itself specified. Off by default, so
        /// `rename()` stays literal - a returned success always means the entry now exists exactly
        /// where and as named as asked. Has no effect on `[deleted]` itself (already the true name
        /// regardless) or on a copy. Meaningless without `--read-write` - recovery only happens on
        /// a read-write mount.
        #[arg(long)]
        restore_original_names: bool,
        #[command(flatten)]
        ram_budget: RamBudgetArgs,
        // DESIGN-MOUNT-018.
        /// Directory content gets cached to on disk when needed, instead of the OS temp
        /// directory (the default). Useful e.g. when the temp directory is on a slow disk or
        /// doesn't have enough free space. Should be a local disk, not a network share - ideally
        /// not the repository's own disk either. Must already exist.
        #[arg(long)]
        spill_directory: Option<PathBuf>,
        #[command(flatten)]
        backpressure: BackpressureArgs,
        // Only meaningful without --read-write - a read-write mount already needs, and holds, the
        // repository-wide write lock (REQ-MAINTENANCE-004), which already rules out a concurrent
        // writer for the reason DESIGN-METADATA-013's assertion cares about.
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
        // Affects only [all]/[by-time] (REQ-TREE-009) - [deleted]/[all]'s own addressing is
        // unaffected (UtcArgs's own doc comment).
        #[command(flatten)]
        utc: UtcArgs,
        /// Logs every call this mount session's own filesystem implementation receives (path,
        /// arguments, result) to this file, one line per call - a diagnostic aid for working out
        /// what a file manager or `rm -rf` actually does against the mount, not something an
        /// ordinary session needs. Overwritten fresh on each `dfs mount` invocation. Off by
        /// default: this can grow large fast, and unlike --purge/--restore-original-names it has
        /// no bearing on repository content, only on this one session's own observability.
        #[arg(long)]
        debug_log: Option<PathBuf>,
        /// Missing, incomplete or unreadable stored data reads as zero-value bytes (0x00) instead
        /// of failing the read - also when a modified file is saved, so the saved content then
        /// contains them. Off by default.
        #[arg(long)]
        best_effort: bool,
    },
    // REQ-RESTORE-001/003/004.
    /// Restores one or more repository paths to a real directory on disk, without mounting.
    Restore {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Overwrite a file that already exists at the destination. Off by default.
        #[arg(long)]
        overwrite: bool,
        /// Check each restored file's content against its recorded hash. Off by default: a
        /// mismatch is never even detected unless this is given.
        #[arg(long)]
        verify: bool,
        /// Restore what can be restored instead of failing an item outright: replace missing,
        /// incomplete or unreadable stored data by zero-value bytes (0x00), and keep content that
        /// fails --verify anyway. Off by default.
        #[arg(long)]
        best_effort: bool,
        /// One or more repository paths to restore, followed by the target directory on disk
        /// (which must already exist).
        #[arg(required = true, num_args = 2.., value_name = "PATH")]
        paths: Vec<String>,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
        #[command(flatten)]
        utc: UtcArgs,
    },
    // REQ-QUERY-001, REQ-CLI-007.
    /// Lists a directory's live, direct contents, without mounting. Deletion history is reached
    /// through `[show-deleted]`, an ordinary entry always present at the repository root - not a
    /// flag - the same way the mount exposes it (REQ-MOUNT-004).
    List {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Repository path to list.
        #[arg(default_value = "/")]
        path: String,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
        #[command(flatten)]
        utc: UtcArgs,
    },
    // REQ-QUERY-002.
    /// Searches live entries anywhere in the repository by name, without mounting.
    Find {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Name pattern to search for - case-insensitive, `*` matches any run of characters and
        /// `?` matches exactly one.
        pattern: String,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
        #[command(flatten)]
        utc: UtcArgs,
    },
    // REQ-QUERY-003.
    /// Reports item counts and size statistics, repository-wide or for one directory's own
    /// subtree, without mounting.
    Stats {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Repository path to report on. Repository age, chunking target size, chunk extents, the
        /// extent of `data/`, metadata size and soft-deleted entries are only reported for the
        /// default, `/`.
        #[arg(default_value = "/")]
        path: String,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
        #[command(flatten)]
        utc: UtcArgs,
    },
    // REQ-CLI-003.
    /// Deletes a tree entry directly against the repository, without mounting.
    Del {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// When the target is a live directory that still has live children, delete them too
        /// (deepest first) instead of refusing. Refused as an error if the target instead
        /// resolves to a soft-deleted entry, where it would have no effect.
        #[arg(long)]
        recursive: bool,
        /// When the target is a specific soft-deleted entry (reached through `[show-deleted]` -
        /// see `dfs list`), permanently remove it instead of refusing. Without this, such a target
        /// is left untouched: an irreversible removal never happens just because the given path
        /// happened to resolve under `[deleted]`. Refused as an error if the target instead
        /// resolves to a live path, where it would have no effect.
        #[arg(long)]
        purge: bool,
        /// Repository path to delete - a live path, or one reached through `[show-deleted]`.
        path: String,
        #[command(flatten)]
        utc: UtcArgs,
    },
    // REQ-MAINTENANCE-008, DESIGN-MAINTENANCE-003.
    /// Checks whether a repository's write lock is stale (nothing currently holds it) and clears
    /// it if so. Never removes an actively held lock.
    Unlock {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
    },
    // REQ-INTEGRITY-001, designed in docs/design/integrity-check.md.
    /// Checks whether the stored data is still what it was when it was stored, and lists the
    /// damaged files. Exit code 0 means no damage, 3 means damage, 1 means that the check could not
    /// be done.
    Check {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// The file or directory in the repository to check. Without it, the whole repository is
        /// checked: the metadata database and all stored data, also that of deleted files.
        path: Option<String>,
        /// Reads no stored data. This is fast, but finds only missing or cut off data. The
        /// metadata database is checked less thoroughly as well.
        #[arg(long)]
        quick: bool,
        /// Checks only the metadata database, not the stored data.
        #[arg(long, conflicts_with = "path")]
        metadata_only: bool,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
    },
    // DESIGN-DURABILITY-005 in docs/design/durable-group-commit.md.
    /// Runs the recovery check that is due after a write session did not end regularly.
    RecoveryCheck {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Runs the check even if the last write session ended regularly, for example after the
        /// device lost power or was unplugged right after that end.
        #[arg(long)]
        force: bool,
    },
    // REQ-RELIABILITY-005.
    /// Lists every finding of damaged data, and what was done about it.
    DamageEvents {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
        #[command(flatten)]
        utc: UtcArgs,
    },
    // REQ-STORAGE-004.
    /// Bulk-purges every soft-deleted entry that has stayed soft-deleted for at least a
    /// caller-chosen minimum age, reclaiming the storage each purge frees along the way.
    Reclaim {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Only purge an entry that has stayed soft-deleted for at least this many days.
        /// Defaults to 0 (purged the next time this command runs at all).
        #[arg(long, default_value_t = 0)]
        min_age_days: u32,
        /// Also purge soft-deleted entries whose content is damaged. Without this option, they are
        /// kept.
        #[arg(long)]
        include_damaged: bool,
    },
    // REQ-MAINTENANCE-001.
    /// Backs up a repository's metadata to a fresh, timestamped, self-contained file. Checks the
    /// metadata first, and writes no backup if they are damaged.
    DbBackup {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// Directory to write the timestamped backup file into (which must already exist).
        target: PathBuf,
        #[command(flatten)]
        read_only_medium: ReadOnlyMediumArgs,
    },
    // REQ-MAINTENANCE-009.
    /// Checks whether a metadata backup still matches the stored data. Exits with 1 unless the
    /// backup is valid.
    DbCheckBackup {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// The backup file to check (produced by `dfs db-backup`).
        backup: PathBuf,
    },
    // REQ-MAINTENANCE-002.
    /// Restores a repository's metadata from a prior `db-backup` file, wholesale-replacing the
    /// live metadata store.
    DbRestore {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
        /// The backup file to restore from (produced by `dfs db-backup`).
        backup: PathBuf,
        /// Restore an invalid backup if at most this many files reference overwritten data.
        /// These files become empty placeholders, and the originals stay as deleted entries.
        #[arg(long, default_value_t = 0)]
        max_affected_files: usize,
        /// For a backup whose validity the overwrite record cannot tell: read the data it needs and
        /// compare it with its hashes. Data that does not match counts against
        /// --max-affected-files.
        #[arg(long)]
        verify: bool,
    },
    // REQ-MAINTENANCE-003.
    /// Compacts a repository's metadata store, reclaiming space freed by past deletions.
    DbCompact {
        /// Repository path. Defaults to a `dedupfs-repository` directory next to the dfs
        /// executable.
        #[arg(long)]
        repository: Option<PathBuf>,
    },
    // REQ-MIGRATION-001 through 006.
    /// Adopts an existing Scala-DedupFS repository in place: imports its `fsc db-backup` SQL
    /// export's metadata into a small, durable staging database, adopts (or reuses) one destination
    /// metadata database per `--cdc-target-size-bits` value against the repository's own, unchanged
    /// `data/` directory, then migrates the whole tree and content into every destination
    /// (docs/design/scala-migration-tool.md). Safely resumable: an interrupted run picks up where
    /// it left off on the next invocation with the same arguments.
    MigrateScalaRepo {
        /// The existing Scala-DedupFS repository to adopt in place. Its `data/` directory must
        /// already exist (REQ-MIGRATION-002) and is only ever read from, never written to
        /// (REQ-MIGRATION-005) - unlike every other command's `--repository`, this is not defaulted,
        /// since guessing wrong here would point the migration at the wrong repository entirely.
        #[arg(long)]
        repository: PathBuf,
        /// Path to the H2 SQL script export produced by the Scala tool's `fsc db-backup` command -
        /// either the zipped script as produced directly, or an already-unzipped `.sql` file.
        #[arg(long)]
        script: PathBuf,
        /// Where to keep the imported metadata. An ordinary file, persisted across runs rather
        /// than rebuilt each time (DESIGN-MIGRATION-001) - reused as-is on a later invocation
        /// unless it is missing or was left behind by an interrupted import. Defaults to
        /// `migrate-staging.db` inside `--repository` itself, removed automatically once every
        /// requested target size has been fully migrated.
        #[arg(long)]
        staging: Option<PathBuf>,
        /// The candidate content-defined-chunking target size(s), in bits, to migrate into - one
        /// destination metadata database per value (DESIGN-MIGRATION-003). Repeat this flag to
        /// compare more than one value from a single read of the source; migrating into more than
        /// one leaves none of the resulting databases immediately usable until one is chosen and
        /// renamed (DESIGN-MIGRATION-004).
        #[arg(long, required = true)]
        cdc_target_size_bits: Vec<u32>,
        /// Continue when old content is missing from `data/` (a missing or too short data file)
        /// instead of stopping at it. The missing bytes are taken as zeros for chunking, a warning
        /// names every affected file, and the affected chunks stay marked so they can never be
        /// mistaken for real all-zero content. Reading such a file through dfs later still reports
        /// the missing data. Without this option the migration stops at the first gap.
        #[arg(long)]
        tolerate_missing_data: bool,
    },
}

#[derive(Parser)]
#[command(
    name = "dfs",
    about = "DedupFS: a deduplicating backup filesystem",
    arg_required_else_help = true
)]
// Version token format: DESIGN-CLI-001 in docs/design/cli-version.md.
// WinFSP notice on Windows builds only: DESIGN-CLI-002 in the same file.
#[cfg_attr(
    windows,
    command(version = concat!(
        env!("CARGO_PKG_VERSION"), " ", env!("DFS_VERSION_DATE"), " ", env!("DFS_VERSION_HASH"),
        "\n\nUses WinFSP for Windows mount support:\n",
        "WinFsp - Windows File System Proxy, Copyright (C) Bill Zissimopoulos\n",
        "https://github.com/winfsp/winfsp",
    ))
)]
#[cfg_attr(
    not(windows),
    command(version = concat!(
        env!("CARGO_PKG_VERSION"), " ", env!("DFS_VERSION_DATE"), " ", env!("DFS_VERSION_HASH"),
    ))
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

/// Resolves an optional repository-path argument into `(path, default_path_used)` - the
/// operator's own path when given, or REQ-CLI-006's default when omitted. Exits with an
/// actionable message if the default itself cannot be determined (a `std::env::current_exe()`
/// failure).
fn resolve_repo_path(path: Option<PathBuf>) -> (PathBuf, bool) {
    match path {
        Some(path) => (path, false),
        None => match repo_path::default_repo_path() {
            Ok(path) => (path, true),
            Err(err) => {
                eprintln!(
                    "error: could not determine the default repository location: {err}\n\
                     Pass the path explicitly instead."
                );
                std::process::exit(1);
            }
        },
    }
}

/// Whether `id` was actually typed on the command line within `matches`, as opposed to a
/// `default_value_t` that is present either way - REQ-OPERABILITY-007's distinction for `mount`'s
/// read-write-only tuning flags (see [`mount::RepoOpenOptions`]'s `_given` fields).
fn explicitly_given(matches: &clap::ArgMatches, id: &str) -> bool {
    matches.value_source(id) == Some(ValueSource::CommandLine)
}

/// Unix epoch milliseconds for right now - used only for [`usage_log::log_invocation`]'s own
/// timestamp column, one per process invocation, so a fresh call per command (rather than a
/// shared helper) is not worth factoring out.
fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the Unix epoch")
        .as_millis() as i64
}

fn main() {
    // The two-step equivalent of `Cli::parse()`, kept apart so `matches` (which flags were
    // actually passed on the command line) survives past parsing for `usage_log::log_invocation`
    // - `Parser::parse()` itself does exactly this internally, just without exposing `matches`.
    let matches = Cli::command().get_matches();
    let cli = Cli::from_arg_matches(&matches)
        .expect("matches were parsed against exactly this Cli::command(), so this cannot fail");
    // A second, distinct, unconsumed `Command` tree for the log call below - `get_matches` above
    // already consumed its own.
    let top = Cli::command();
    let time_millis = now_millis();

    match cli.command {
        Commands::CreateRepo {
            repository,
            chunking,
        } => {
            let cdc_target_size_bits = resolve_cdc_target_size_bits(chunking.cdc_target_size_bits);
            let (path, default_path_used) = resolve_repo_path(repository);
            create_repo::run(&path, cdc_target_size_bits, default_path_used);
            // Only reached once create_repo::run has actually succeeded (it exits the process on
            // failure) - meta/ does not exist yet beforehand, unlike every other command below.
            usage_log::log_invocation(&db::meta_dir(&path), &top, &matches, time_millis);
        }
        Commands::Ingest {
            repository,
            reference,
            force_reference,
            paths,
            ram_budget,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            let (sources, target) = paths.split_at(paths.len() - 1);
            if force_reference {
                dangerous_option::warn("--force-reference", ingest::FORCE_REFERENCE_CONSEQUENCE);
            }
            ingest::run(
                &repository,
                default_path_used,
                sources,
                &target[0],
                reference.as_deref(),
                force_reference,
                ram_budget.ram_budget_mb * 1024 * 1024,
            );
        }
        Commands::Mount {
            repository,
            mountpoint,
            read_write,
            read_only_medium,
            purge,
            restore_original_names,
            ram_budget,
            spill_directory,
            backpressure,
            utc,
            debug_log,
            best_effort,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            let mount_matches = matches
                .subcommand_matches("mount")
                .expect("cli.command matched Commands::Mount, so its own matches must exist");
            mount::run(
                &repository,
                &mountpoint,
                read_write,
                default_path_used,
                spill_directory.as_deref(),
                mount::RepoOpenOptions {
                    assume_read_only_medium: read_only_medium.assume_read_only_medium,
                    ram_budget_mb_given: explicitly_given(mount_matches, "ram_budget_mb"),
                    backpressure_free_zone_bytes_given: explicitly_given(
                        mount_matches,
                        "backpressure_free_zone_bytes",
                    ),
                    backpressure_slope_divisor_given: explicitly_given(
                        mount_matches,
                        "backpressure_slope_divisor",
                    ),
                },
                dedup_fs::Tuning {
                    ram_budget_gross_bytes: ram_budget.ram_budget_mb * 1024 * 1024,
                    backpressure_free_zone_bytes: backpressure.backpressure_free_zone_bytes,
                    backpressure_slope_divisor: backpressure.backpressure_slope_divisor,
                    allow_purge: purge,
                    restore_original_names,
                    time_display: time_display(utc.utc),
                    zero_fill_report: best_effort
                        .then(|| std::sync::Arc::new(zero_fill_report::ZeroFillReport::new())),
                },
                debug_log.as_deref(),
            );
        }
        Commands::Restore {
            repository,
            overwrite,
            verify,
            best_effort,
            paths,
            read_only_medium,
            utc,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            let (sources, target) = paths.split_at(paths.len() - 1);
            restore::run(
                &repository,
                default_path_used,
                sources,
                Path::new(&target[0]),
                restore::RestoreOptions {
                    overwrite,
                    verify,
                    best_effort,
                },
                read_only_medium.assume_read_only_medium,
                time_display(utc.utc),
            );
        }
        Commands::List {
            repository,
            path,
            read_only_medium,
            utc,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            list::run(
                &repository,
                default_path_used,
                &path,
                read_only_medium.assume_read_only_medium,
                time_display(utc.utc),
            );
        }
        Commands::DamageEvents {
            repository,
            read_only_medium,
            utc,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            damage_events::run(
                &repository,
                default_path_used,
                read_only_medium.assume_read_only_medium,
                time_display(utc.utc),
            );
        }
        Commands::Find {
            repository,
            pattern,
            read_only_medium,
            utc,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            find::run(
                &repository,
                default_path_used,
                &pattern,
                read_only_medium.assume_read_only_medium,
                time_display(utc.utc),
            );
        }
        Commands::Stats {
            repository,
            path,
            read_only_medium,
            utc,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            stats::run(
                &repository,
                default_path_used,
                &path,
                read_only_medium.assume_read_only_medium,
                time_display(utc.utc),
            );
        }
        Commands::Del {
            repository,
            recursive,
            purge,
            path,
            utc,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            del::run(
                &repository,
                default_path_used,
                &path,
                recursive,
                purge,
                time_display(utc.utc),
            );
        }
        Commands::Unlock { repository } => {
            let (path, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&path), &top, &matches, time_millis);
            unlock::run(&path, default_path_used);
        }
        Commands::Check {
            repository,
            path,
            quick,
            metadata_only,
            read_only_medium,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            check::run(
                &repository,
                default_path_used,
                &check::Options {
                    path,
                    quick,
                    metadata_only,
                    assume_read_only_medium: read_only_medium.assume_read_only_medium,
                },
                time_millis,
            );
        }
        Commands::RecoveryCheck { repository, force } => {
            let (path, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&path), &top, &matches, time_millis);
            recovery_check::run(&path, default_path_used, time_millis, force);
        }
        Commands::Reclaim {
            repository,
            min_age_days,
            include_damaged,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            reclaim::run(
                &repository,
                default_path_used,
                min_age_days,
                include_damaged,
                time_millis,
            );
        }
        Commands::DbBackup {
            repository,
            target,
            read_only_medium,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            db_backup::run(
                &repository,
                default_path_used,
                &target,
                time_millis,
                read_only_medium.assume_read_only_medium,
            );
        }
        Commands::DbCheckBackup { repository, backup } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            db_check_backup::run(&repository, default_path_used, &backup);
        }
        Commands::DbRestore {
            repository,
            backup,
            max_affected_files,
            verify,
        } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            db_restore::run(
                &repository,
                default_path_used,
                &backup,
                db_restore::Choices {
                    max_affected_files,
                    verify,
                },
                time_millis,
            );
        }
        Commands::DbCompact { repository } => {
            let (repository, default_path_used) = resolve_repo_path(repository);
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
            db_compact::run(&repository, default_path_used);
        }
        Commands::MigrateScalaRepo {
            repository,
            script,
            staging,
            cdc_target_size_bits,
            tolerate_missing_data,
        } => {
            migrate_scala_repo::run(
                &repository,
                &script,
                staging.as_deref(),
                &cdc_target_size_bits,
                tolerate_missing_data,
            );
            // Only reached once migrate_scala_repo::run has actually succeeded (it exits the
            // process on failure) - meta/ may not exist yet beforehand (or ever, if more than one
            // target size was requested), the same reasoning as Commands::CreateRepo above.
            usage_log::log_invocation(&db::meta_dir(&repository), &top, &matches, time_millis);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_cdc_target_size_bits_defaults_to_20_when_not_given() {
        assert_eq!(resolve_cdc_target_size_bits(None), 20);
    }

    #[test]
    fn resolve_cdc_target_size_bits_respects_an_explicit_target_size() {
        assert_eq!(resolve_cdc_target_size_bits(Some(22)), 22);
    }

    #[test]
    fn create_repo_and_unlock_take_the_repository_path_as_an_option() {
        for command in ["create-repo", "unlock"] {
            let cli = Cli::try_parse_from(["dfs", command, "--repository", "some/repo"]).unwrap();
            let repository = match cli.command {
                Commands::CreateRepo { repository, .. } | Commands::Unlock { repository } => {
                    repository
                }
                _ => panic!("{command} parsed as another command"),
            };
            assert_eq!(repository, Some(PathBuf::from("some/repo")));
        }
    }

    #[test]
    fn create_repo_and_unlock_refuse_a_positional_repository_path() {
        for command in ["create-repo", "unlock"] {
            assert!(Cli::try_parse_from(["dfs", command, "some/repo"]).is_err());
        }
    }

    #[test]
    fn db_restore_has_no_restore_unknown_validity_option() {
        let cli = Cli::try_parse_from(["dfs", "db-restore", "backup.sqlite3", "--verify"]).unwrap();
        assert!(matches!(
            cli.command,
            Commands::DbRestore { verify: true, .. }
        ));
        assert!(
            Cli::try_parse_from([
                "dfs",
                "db-restore",
                "backup.sqlite3",
                "--restore-unknown-validity"
            ])
            .is_err()
        );
    }
}
