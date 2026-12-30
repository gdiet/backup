//! `dfs mount`'s real implementation - REQ-MOUNT-001. Read-only by default (REQ-MOUNT-002);
//! `--read-write` opts into the directory operations REQ-MOUNT-003 requires (mkdir/rmdir/rename/
//! utimens - see `dedup_fs::DedupFs`) and, before any of that, the whole-session repository write
//! lock (REQ-MAINTENANCE-004, DESIGN-MAINTENANCE-001 in
//! `docs/design/repository-locking.md`) - a read-only mount never acquires it. REQ-CLI-006's
//! default repository path (`crate::repo_path`) applies here too - see `try_run`'s
//! `default_path_used`.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::dedup_fs::{DedupFs, Tuning};
use crate::group_commit::GroupCommitter;

/// Database-connection-opening knobs `try_run` itself consumes, entirely before `DedupFs::new`
/// (and thus `Tuning`, which that constructor needs) ever comes into play. Bundled into their own
/// struct purely to keep `try_run`/[`run`]'s own parameter counts under clippy's
/// `too_many_arguments` threshold - not otherwise a meaningful grouping elsewhere.
pub struct RepoOpenOptions {
    /// DESIGN-METADATA-013's opt-in (`--assume-read-only-medium`) - meaningless together with a
    /// read-write mount, which already holds the repository-wide write lock, ruling out a
    /// concurrent writer for the same reason this assertion would otherwise exist to guarantee.
    /// `try_run` refuses that combination outright rather than silently ignoring it.
    pub assume_read_only_medium: bool,
    /// Whether `--ram-budget-mb`/`--backpressure-free-zone-bytes`/`--backpressure-slope-divisor`
    /// were actually typed on the command line - distinct from their own resolved values
    /// (`Tuning`'s fields), which are always present (`default_value_t`) regardless of whether the
    /// operator gave them explicitly. Needed for REQ-OPERABILITY-007: these flags only matter for
    /// a read-write mount's write cache, so an explicit one given without `--read-write` is
    /// refused rather than silently ignored - but a value that is merely the untouched default
    /// must not trigger that refusal just because it happens to be present in `Tuning` either way.
    pub ram_budget_mb_given: bool,
    pub backpressure_free_zone_bytes_given: bool,
    pub backpressure_slope_divisor_given: bool,
}

/// `mount`'s core logic, separated from `main`'s process-exit/eprintln side effects so the error
/// path stays testable without touching a real mount. `default_path_used` distinguishes a
/// `repo_path` the operator gave explicitly from one resolved via
/// [`crate::repo_path::default_repo_path`], so a failure can point at passing the path explicitly
/// only when there was no explicit path already (REQ-CLI-006, REQ-OPERABILITY-004).
// `debug_log` does not fit `RepoOpenOptions` (a database-connection-opening knob, consumed before
// `DedupFs::new` exists) or `Tuning` (`DedupFs`'s own runtime knobs - `DedupFs` never sees this
// one, since it wraps the *outer* `MountFilesystem` only, at the `mountfs::mount` call site) - a
// third one-field struct for just this would be its own premature abstraction, so `#[allow]`
// instead.
#[allow(clippy::too_many_arguments)]
fn try_run(
    repo_path: &Path,
    mountpoint: &Path,
    read_write: bool,
    default_path_used: bool,
    spill_dir: Option<&Path>,
    open_options: RepoOpenOptions,
    tuning: Tuning,
    debug_log: Option<&Path>,
) -> Result<(), String> {
    // libfuse changes the working directory to `/` when the mount starts. Data files, the
    // overwrite record, the lock file and spill files are opened by path after that, so a relative
    // path would point to a different place by then.
    let repo_path = &absolute_path(repo_path)?;
    let spill_dir = spill_dir.map(absolute_path).transpose()?;
    let spill_dir = spill_dir.as_deref();
    let zero_fill_report = tuning.zero_fill_report.clone();
    // DESIGN-METADATA-013's assertion only exists to let a read-only open succeed on storage no
    // writer could reach anyway - a read-write mount already holds the repository-wide write lock
    // (REQ-MAINTENANCE-004), which rules out a concurrent writer for that same reason. Refused
    // outright, rather than silently ignored, so passing both together does not read as "this
    // combination is supported" when it is not.
    if read_write && open_options.assume_read_only_medium {
        return Err(
            "error: --assume-read-only-medium has no effect together with --read-write - a \
             read-write mount already rules out a concurrent writer on its own. Drop one of the \
             two flags."
                .to_string(),
        );
    }

    // REQ-OPERABILITY-007: an option given without the one thing its whole purpose depends on
    // would otherwise be silently accepted and do nothing at all. `[show-deleted]` itself needs no
    // such check any more (DESIGN-MOUNT-020): it is always present, on a read-only mount too -
    // browsing works without --read-write, only recovery and purging need it, and `--utc`
    // (REQ-OPERABILITY-008) affects `[all]/[by-time]`, reachable through `[show-deleted]`
    // regardless of --read-write, so it is never meaningless here either.
    if !read_write {
        let mut needs_read_write = Vec::new();
        if tuning.allow_purge {
            needs_read_write.push("--purge");
        }
        if tuning.restore_original_names {
            needs_read_write.push("--restore-original-names");
        }
        if spill_dir.is_some() {
            needs_read_write.push("--spill-directory");
        }
        if open_options.ram_budget_mb_given {
            needs_read_write.push("--ram-budget-mb");
        }
        if open_options.backpressure_free_zone_bytes_given {
            needs_read_write.push("--backpressure-free-zone-bytes");
        }
        if open_options.backpressure_slope_divisor_given {
            needs_read_write.push("--backpressure-slope-divisor");
        }
        if !needs_read_write.is_empty() {
            let flags = needs_read_write.join(", ");
            let pronoun = if needs_read_write.len() == 1 {
                "it"
            } else {
                "them"
            };
            return Err(format!(
                "error: {flags} only matter together with --read-write - add --read-write, or \
                 drop {pronoun}."
            ));
        }
    }

    // A read-only mount uses a genuinely read-only connection (DESIGN-METADATA-003) rather than
    // open_repository's write-mode one - it needs neither WAL/foreign_keys/auto_vacuum setup nor
    // migration, and it keeps working on a filesystem where a write-mode open is unreliable
    // (Error::ConnectionUnreliable's case) even though the mount itself never writes.
    //
    // DESIGN-METADATA-013: the read-only branch validates an explicit --assume-read-only-medium
    // against what actually happens, rather than trusting it blindly - see
    // open_repository_read_only_with_medium_assertion's own doc comment. The combination with
    // read_write is already refused above, so assume_read_only_medium can only be true here when
    // read_write is false.
    let open_result = if read_write {
        db::open_repository(repo_path)
    } else {
        crate::dangerous_option::open_read_only(repo_path, open_options.assume_read_only_medium)
    };
    let repo = match open_result {
        Ok(repo) => repo,
        Err(db::Error::NoRepositoryHere(_)) if default_path_used => {
            return Err(format!(
                "error: no repository found at the default location ({}).\n\
                 Pass a repository path explicitly instead.",
                repo_path.display()
            ));
        }
        Err(err) => return Err(format!("error: {err}")),
    };
    // A read-write mount runs the recovery check below instead of warning.
    if !read_write {
        crate::session_state::warn_if_session_open(&repo);
    }

    // Held for the rest of this function, across the blocking `mountfs::mount` call below, for
    // as long as this read-write mount session runs (DESIGN-MOUNT-008) - dropped, releasing the
    // lock, once `mountfs::mount` returns after unmount. A read-only mount never acquires it
    // (REQ-MAINTENANCE-004: read-only operations are unaffected).
    let _write_lock = if read_write {
        Some(db::acquire_write_lock(repo_path).map_err(|err| format!("error: {err}"))?)
    } else {
        None
    };

    // No write session starts before a due recovery check has run (DESIGN-DURABILITY-005). Its
    // report goes to stderr, because the mount itself has no output of its own.
    if read_write
        && let Some(report) = crate::recovery_check::run_before_write_session(
            &repo,
            &store::ByteStore::new(db::data_dir(repo_path), true),
            crate::dedup_fs::now_millis(),
            &std::sync::atomic::AtomicBool::new(false),
        )
        .map_err(|err| crate::recovery_check::write_session_refused(&err))?
    {
        eprintln!("{report}");
    }

    // Built now, while this session already holds the write lock, so the first write does not pay
    // for it (DESIGN-STORE-006). It must not be built before the lock is held: another writer
    // could still change `chunk_extents` in between.
    if read_write {
        crate::session_state::load_free_space(&repo).map_err(|err| format!("error: {err}"))?;
    }

    // Linux's FUSE backend refuses to mount onto a path that does not already exist, and only
    // reports that via a raw line on stderr, not through this crate's `Err`. Catching it here
    // first gives an actionable message instead (REQ-OPERABILITY-004) - Windows needs no such
    // check, since WinFSP creates the mountpoint itself.
    #[cfg(target_os = "linux")]
    if !mountpoint.is_dir() {
        return Err(format!(
            "error: mountpoint {} does not exist. Create it first (e.g. `mkdir -p`) - unlike on \
             Windows, this platform's FUSE backend does not create the mountpoint directory \
             itself.",
            mountpoint.display()
        ));
    }

    // Checked eagerly, before the blocking mount call, rather than left to surface lazily the
    // first time the write cache actually needs to spill (DESIGN-MOUNT-018) - the same
    // fail-fast-with-an-actionable-message treatment as the mountpoint check above.
    if let Some(dir) = spill_dir
        && !dir.is_dir()
    {
        return Err(format!(
            "error: --spill-directory {} does not exist or is not a directory. Create it first, \
             or omit --spill-directory to use the OS temp directory instead.",
            dir.display()
        ));
    }

    // Opened eagerly, before the blocking mount call, same treatment as the spill-directory
    // check above - an unwritable --debug-log path should fail fast with an actionable message,
    // not silently surface as "logging just never happened" partway through the session.
    // Truncated fresh rather than appended to: this is meant to show one session's own calls,
    // not accumulate across repeated `dfs mount` invocations while iterating on a test.
    let debug_log_file = debug_log
        .map(|path| {
            File::create(path)
                .map_err(|err| format!("error: --debug-log {}: {err}", path.display()))
        })
        .transpose()?;

    if let Err(err) = mountfs::preflight() {
        return Err(format!("error: {err}"));
    }
    let warnings =
        dangerous_option_warnings(read_write, tuning.allow_purge, zero_fill_report.is_some());
    let store = Arc::new(store::ByteStore::new(db::data_dir(repo_path), !read_write));
    if read_write {
        crate::session_state::warn_if_directories_cannot_be_flushed(&store);
    }
    let fs = DedupFs::new(
        repo,
        Arc::clone(&store),
        read_write,
        repo_path,
        spill_dir.map(Path::to_path_buf),
        tuning,
    )
    .map_err(|err| format!("error: {err}"))?;
    // Every change of a read-write session enters a group that is committed only after a store
    // sync (DESIGN-DURABILITY-001 in `docs/design/durable-group-commit.md`).
    // A group that cannot be made durable stops the session's writes at once, not only at its
    // end (DESIGN-DURABILITY-006): the failure log degrades writes and reports it. A failure of the
    // last group at unmount reaches the failure log through the same hook.
    let committer = if read_write {
        let store = Arc::clone(&store);
        let failure_log = fs.failure_log();
        let repo = fs.repository();
        Some(
            GroupCommitter::start_with_failure_hook(
                fs.repository(),
                Arc::new(move || store.sync()),
                db::GroupBounds::DEFAULT,
                Box::new(move |err: &db::Error| {
                    if let Some(log) = &failure_log {
                        log.report_writes_stopped_once(
                            crate::dedup_fs::now_millis(),
                            &err.to_string(),
                            || crate::failure_log::lost_paths(&repo),
                        );
                    }
                }),
            )
            .map_err(|err| format!("error: {err}"))?,
        )
    } else {
        None
    };
    for (option, consequence) in &warnings {
        crate::dangerous_option::warn(option, consequence);
    }
    let mount_result = match debug_log_file {
        Some(log) => mountfs::mount(
            mountfs::LoggingFilesystem::new(fs, log),
            mountpoint,
            !read_write,
        ),
        None => mountfs::mount(fs, mountpoint, !read_write),
    };
    if let Some(summary) = zero_fill_report.and_then(|report| report.summary()) {
        eprintln!("{summary}");
    }
    let mount_result = mount_result.map_err(|err| format!("mount failed: {err}"));
    let Some(committer) = committer else {
        return mount_result;
    };
    // Both backends drop the filesystem, and with it the settle pool, which joins its workers,
    // before `mountfs::mount` returns. Every write into the store has therefore returned, and the
    // sync of the last group makes all of them durable (DESIGN-STORE-008 in
    // `docs/design/byte-store.md`). A successful mount has no message of its own.
    crate::session_sync::finish_session(mount_result.map(|()| String::new()), committer.finish())
        .map(|_| ())
}

/// `path`, resolved against the current working directory if it is relative.
fn absolute_path(path: &Path) -> Result<PathBuf, String> {
    std::path::absolute(path)
        .map_err(|err| format!("error: cannot resolve the path {}: {err}", path.display()))
}

/// The REQ-OPERABILITY-009 warnings for the potentially dangerous options this mount was given, as
/// pairs of option and consequence, in the order they are printed. `--assume-read-only-medium` is
/// not among them: it warns when the repository opens, see [`crate::dangerous_option::open_read_only`].
fn dangerous_option_warnings(
    read_write: bool,
    allow_purge: bool,
    best_effort: bool,
) -> Vec<(&'static str, String)> {
    let mut warnings = Vec::new();
    if allow_purge {
        warnings.push((
            "--purge",
            "deleting an entry inside [purge-deleted] removes it permanently".to_string(),
        ));
    }
    if best_effort {
        warnings.push(("--best-effort", best_effort_consequence(read_write)));
    }
    warnings
}

fn best_effort_consequence(read_write: bool) -> String {
    let mut text =
        "missing or unreadable stored data reads as zero-value bytes (0x00) instead of failing"
            .to_string();
    if read_write {
        text.push_str(". Files modified through this mount are saved with those zero-value bytes");
    }
    text
}

#[allow(clippy::too_many_arguments)] // see try_run's own comment just above it
pub fn run(
    repo_path: &Path,
    mountpoint: &Path,
    read_write: bool,
    default_path_used: bool,
    spill_dir: Option<&Path>,
    open_options: RepoOpenOptions,
    tuning: Tuning,
    debug_log: Option<&Path>,
) {
    if let Err(message) = try_run(
        repo_path,
        mountpoint,
        read_write,
        default_path_used,
        spill_dir,
        open_options,
        tuning,
        debug_log,
    ) {
        eprintln!("{message}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ram_budget;

    fn warned_options(warnings: Vec<(&'static str, String)>) -> Vec<&'static str> {
        warnings.into_iter().map(|(option, _)| option).collect()
    }

    #[test]
    fn dangerous_option_warnings_name_each_given_dangerous_option() {
        assert!(dangerous_option_warnings(true, false, false).is_empty());
        assert_eq!(
            warned_options(dangerous_option_warnings(true, true, true)),
            ["--purge", "--best-effort"]
        );
        assert_eq!(
            warned_options(dangerous_option_warnings(false, false, true)),
            ["--best-effort"]
        );
    }

    #[test]
    fn best_effort_warning_adds_the_saving_consequence_only_with_read_write() {
        let read_only = best_effort_consequence(false);
        let read_write = best_effort_consequence(true);
        assert!(read_only.contains("zero-value bytes (0x00)"));
        assert!(!read_only.contains("saved"));
        assert!(read_write.starts_with(&read_only));
        assert!(read_write.contains("saved with those zero-value bytes"));
    }

    fn default_tuning() -> Tuning {
        Tuning {
            ram_budget_gross_bytes: ram_budget::DEFAULT_GROSS_BUDGET_BYTES,
            backpressure_free_zone_bytes: crate::backpressure::DEFAULT_FREE_ZONE_BYTES,
            backpressure_slope_divisor: crate::backpressure::DEFAULT_SLOPE_DIVISOR,
            allow_purge: false,
            restore_original_names: false,
            zero_fill_report: None,
            time_display: crate::time_format::TimeDisplay::Local,
        }
    }

    #[test]
    fn try_run_refuses_read_write_together_with_assume_read_only_medium() {
        // No filesystem setup needed: this check fires before try_run ever touches the repository
        // or mountpoint paths.
        let repo_path = std::env::temp_dir().join("dfs-mount-test-read-write-and-assume-ro-repo");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-read-write-and-assume-ro-mnt");

        let message = try_run(
            &repo_path,
            &mountpoint,
            true,
            false,
            None,
            RepoOpenOptions {
                assume_read_only_medium: true,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err(
            "must fail - --read-write and --assume-read-only-medium together make no sense",
        );
        assert!(
            message.contains("--assume-read-only-medium"),
            "expected an actionable message naming the flag, got: {message}"
        );
        assert!(
            message.contains("--read-write"),
            "expected an actionable message naming the other flag, got: {message}"
        );
    }

    #[test]
    fn try_run_refuses_read_write_only_flags_given_without_read_write() {
        // No filesystem setup needed: this check fires before try_run ever touches the repository
        // or mountpoint paths.
        let repo_path = std::env::temp_dir().join("dfs-mount-test-rw-only-flags-repo");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-rw-only-flags-mnt");
        let spill_dir = std::env::temp_dir().join("dfs-mount-test-rw-only-flags-spill");

        let message = try_run(
            &repo_path,
            &mountpoint,
            false,
            false,
            Some(&spill_dir),
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: true,
                backpressure_free_zone_bytes_given: true,
                backpressure_slope_divisor_given: false,
            },
            Tuning {
                allow_purge: true,
                restore_original_names: true,
                zero_fill_report: None,
                ..default_tuning()
            },
            None,
        )
        .expect_err("must fail - several read-write-only flags given without --read-write");
        for flag in [
            "--purge",
            "--restore-original-names",
            "--spill-directory",
            "--ram-budget-mb",
            "--backpressure-free-zone-bytes",
        ] {
            assert!(
                message.contains(flag),
                "expected the message to name {flag}, got: {message}"
            );
        }
        assert!(
            !message.contains("--backpressure-slope-divisor"),
            "must not name a flag that was not actually given, got: {message}"
        );
    }

    #[test]
    fn try_run_does_not_refuse_read_only_without_any_read_write_only_flag() {
        // [show-deleted] is deliberately meaningful on a read-only mount (browsing works without
        // --read-write, only recovery/purging need it) and needs no flag of its own any more
        // (DESIGN-MOUNT-020) - a plain read-only mount with nothing else set must get past the
        // read-write-only-flags check untouched. Fails for the usual "no repository here" reason
        // instead, proving this got past that check.
        let repo_path = std::env::temp_dir().join("dfs-mount-test-read-only-plain-repo-here");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-read-only-plain-mnt");

        let message = try_run(
            &repo_path,
            &mountpoint,
            false,
            false,
            None,
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err("must fail - repo_path holds no repository");
        assert!(
            message.contains("no repository"),
            "expected the no-repository message (not a superfluous-flags refusal), got: {message}"
        );
    }

    #[test]
    fn try_run_gives_an_actionable_message_when_the_default_path_holds_no_repository() {
        // No filesystem setup needed: a path that simply does not exist already answers
        // NoRepositoryHere (both db::open_repository and db::open_repository_read_only share the
        // same ensure_repository_exists guard for this), before try_run ever reaches mountfs.
        let repo_path = std::env::temp_dir().join("dfs-mount-test-no-default-repository-here");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-unused-mountpoint");

        let message = try_run(
            &repo_path,
            &mountpoint,
            false,
            true,
            None,
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err("must fail - repo_path holds no repository");
        assert!(
            message.contains("no repository"),
            "expected the actionable default-path message, got: {message}"
        );
        assert!(
            message.contains("explicitly"),
            "expected a hint to pass the path explicitly, got: {message}"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn try_run_gives_an_actionable_message_when_the_mountpoint_does_not_exist() {
        let repo_path = std::env::temp_dir().join("dfs-mount-test-mountpoint-does-not-exist-repo");
        let _ = std::fs::remove_dir_all(&repo_path);
        db::init_repository(
            &repo_path,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .expect("repository setup for this test must succeed");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-mountpoint-does-not-exist-mnt");
        let _ = std::fs::remove_dir_all(&mountpoint);

        let message = try_run(
            &repo_path,
            &mountpoint,
            false,
            false,
            None,
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err("must fail - mountpoint does not exist");
        assert!(
            message.contains("does not exist"),
            "expected an actionable does-not-exist message, got: {message}"
        );

        std::fs::remove_dir_all(&repo_path).expect("test cleanup must succeed");
    }

    #[test]
    fn try_run_gives_an_actionable_message_when_spill_dir_does_not_exist() {
        let repo_path = std::env::temp_dir().join("dfs-mount-test-spill-dir-does-not-exist-repo");
        let _ = std::fs::remove_dir_all(&repo_path);
        db::init_repository(
            &repo_path,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .expect("repository setup for this test must succeed");
        // Created (not just built as a path), so the platform-specific mountpoint check above
        // this one in try_run - which on Linux requires the mountpoint to already exist - never
        // gets in the way of reaching the spill_dir check this test actually targets.
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-spill-dir-mountpoint");
        std::fs::create_dir_all(&mountpoint).expect("test mountpoint setup must succeed");
        let spill_dir = std::env::temp_dir().join("dfs-mount-test-spill-dir-that-does-not-exist");
        let _ = std::fs::remove_dir_all(&spill_dir);

        // read_write: true - a superfluous-flags refusal (REQ-OPERABILITY-007) would otherwise
        // pre-empt this test's own target (the spill-dir-existence check) for a read-only mount,
        // since --spill-directory only matters together with --read-write.
        let message = try_run(
            &repo_path,
            &mountpoint,
            true,
            false,
            Some(&spill_dir),
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err("must fail - spill_dir does not exist");
        assert!(
            message.contains("--spill-directory"),
            "expected the actionable spill-directory message, got: {message}"
        );
        assert!(
            message.contains("does not exist"),
            "expected an actionable does-not-exist message, got: {message}"
        );

        std::fs::remove_dir_all(&repo_path).expect("test cleanup must succeed");
        std::fs::remove_dir_all(&mountpoint).expect("test cleanup must succeed");
    }

    #[test]
    fn try_run_gives_an_actionable_message_when_debug_log_cannot_be_created() {
        let repo_path = std::env::temp_dir().join("dfs-mount-test-debug-log-repo");
        let _ = std::fs::remove_dir_all(&repo_path);
        db::init_repository(
            &repo_path,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .expect("repository setup for this test must succeed");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-debug-log-mountpoint");
        std::fs::create_dir_all(&mountpoint).expect("test mountpoint setup must succeed");
        // A path whose parent directory does not exist - File::create must fail eagerly, before
        // ever reaching the blocking mount call.
        let debug_log = std::env::temp_dir()
            .join("dfs-mount-test-debug-log-no-such-parent-dir")
            .join("debug.log");

        let message = try_run(
            &repo_path,
            &mountpoint,
            false,
            false,
            None,
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            Some(&debug_log),
        )
        .expect_err("must fail - debug_log's parent directory does not exist");
        assert!(
            message.contains("--debug-log"),
            "expected an actionable message naming --debug-log, got: {message}"
        );

        std::fs::remove_dir_all(&repo_path).expect("test cleanup must succeed");
        std::fs::remove_dir_all(&mountpoint).expect("test cleanup must succeed");
    }

    #[test]
    fn try_run_surfaces_the_raw_error_when_an_explicit_path_holds_no_repository() {
        let repo_path = std::env::temp_dir().join("dfs-mount-test-no-explicit-repository-here");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-unused-mountpoint");

        let message = try_run(
            &repo_path,
            &mountpoint,
            false,
            false,
            None,
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err("must fail - repo_path holds no repository");
        assert!(
            !message.contains("Pass a repository path"),
            "did not expect the default-path hint for an explicit path, got: {message}"
        );
    }

    #[test]
    fn try_run_read_write_refuses_a_repository_another_process_already_locked_for_writing() {
        let repo_path =
            std::env::temp_dir().join("dfs-mount-test-read-write-refused-while-locked-repo");
        let _ = std::fs::remove_dir_all(&repo_path);
        db::init_repository(
            &repo_path,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .expect("repository setup for this test must succeed");
        let mountpoint = std::env::temp_dir().join("dfs-mount-test-unused-mountpoint-locked");

        // Simulates a second process already holding the write lock - try_run must be refused
        // before ever reaching the (blocking) mountfs::mount call below.
        let _held_elsewhere = db::acquire_write_lock(&repo_path)
            .expect("acquiring the write lock for the first time must succeed");

        let message = try_run(
            &repo_path,
            &mountpoint,
            true,
            false,
            None,
            RepoOpenOptions {
                assume_read_only_medium: false,
                ram_budget_mb_given: false,
                backpressure_free_zone_bytes_given: false,
                backpressure_slope_divisor_given: false,
            },
            default_tuning(),
            None,
        )
        .expect_err("must fail - the write lock is already held");
        assert!(
            message.contains("already locked"),
            "expected an actionable already-locked message, got: {message}"
        );

        std::fs::remove_dir_all(&repo_path).expect("test cleanup must succeed");
    }
}
