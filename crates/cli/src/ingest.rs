//! `dfs ingest` - REQ-INGEST-001 to -010 in `requirements/functional/ingest.md`.
//! Recursively imports one or more real filesystem paths into a repository target directory,
//! deduplicating their content along the way. The target path is resolved via `crate::target_path`
//! (REQ-INGEST-007's templated/creatable segments, DESIGN-CLI-006). DESIGN-INGEST-001 (`docs/
//! design/ingest-bounded-pipeline.md`) is the bounded, per-file-sequential, cross-file-parallel
//! chunk pipeline this module implements: `FileJobPool` below.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::UNIX_EPOCH;

use time::OffsetDateTime;

use crate::group_commit::GroupCommitter;
use crate::ignore_rules::{self, BackupIgnore, EffectiveRules};
use crate::ram_budget::{self, DispatchPool};
use crate::reference_path::{self, Reference};
use crate::session_sync;
use crate::settle::{self, SettleError};
use crate::source_links::{self, FollowedLinks, Link};
use crate::source_path::{self, Source};
use crate::target_path;

/// The consequence of `--force-reference` (REQ-OPERABILITY-009).
pub const FORCE_REFERENCE_CONSEQUENCE: &str = "a source file that matches a file under the \
                                               reference by name, size and modification time is \
                                               stored with that file's content without being read, \
                                               even if the reference belongs to other sources";

/// Shared, read-only state every ingest worker thread needs - DESIGN-INGEST-001's own analogue of
/// `crate::settle_pool::JobPool`'s `Context`.
struct PoolCtx {
    repo: Arc<db::Repository>,
    store: Arc<store::ByteStore>,
    cdc_target_size_bits: u32,
    /// Set once the run is to stop: no further chunk is read.
    stop: Arc<AtomicBool>,
}

/// One file ready to be read, chunked, and settled.
struct FileJob {
    source_path: PathBuf,
    metadata: fs::Metadata,
    target_parent_id: i64,
    name: String,
    reference: Option<Arc<HashMap<String, db::Entry>>>,
    result_tx: mpsc::Sender<Result<Outcome, String>>,
}

/// A submitted [`FileJob`]'s eventual result - unlike `crate::settle_pool::JobPool::submit`, this
/// pool's caller needs to wait for specific jobs (a directory's own REQ-INGEST-005 mtime touch is
/// only safe once that directory's own direct file children have actually settled, not merely been
/// queued), not just hand work off and move on.
struct FileJobHandle(mpsc::Receiver<Result<Outcome, String>>);

impl FileJobHandle {
    fn wait(self) -> Result<Outcome, String> {
        self.0
            .recv()
            .expect("the worker that received this job always sends a result before exiting")
    }
}

/// DESIGN-INGEST-001's bounded worker pool: `worker_count` threads (`min(ram_budget /
/// max_chunk_size, available_parallelism())`) process queued file-import jobs, each file strictly
/// sequential on its own thread - no intra-file parallelism.
struct FileJobPool {
    sender: Option<mpsc::Sender<FileJob>>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl FileJobPool {
    fn new(worker_count: usize, ctx: PoolCtx) -> Self {
        let (sender, receiver) = mpsc::channel::<FileJob>();
        let receiver = Arc::new(Mutex::new(receiver));
        let ctx = Arc::new(ctx);
        let workers = (0..worker_count.max(1))
            .map(|_| {
                let receiver = Arc::clone(&receiver);
                let ctx = Arc::clone(&ctx);
                thread::Builder::new()
                    .stack_size(ram_budget::RUST_THREAD_STACK_RESERVE_BYTES as usize)
                    .spawn(move || {
                        loop {
                            let job = {
                                let receiver = receiver.lock().expect("not poisoned");
                                receiver.recv()
                            };
                            let Ok(job) = job else {
                                return;
                            };
                            let result = ingest_file_job(
                                &ctx,
                                &job.source_path,
                                &job.metadata,
                                job.target_parent_id,
                                &job.name,
                                job.reference.as_deref(),
                            );
                            // The receiving end (FileJobHandle) may already have been dropped if a
                            // caller only ever waits on a subset of submitted jobs - not the case
                            // today (every submit is eventually waited on), but not this worker's
                            // concern either way.
                            let _ = job.result_tx.send(result);
                        }
                    })
                    .expect("spawning an ingest worker thread must succeed")
            })
            .collect();
        Self {
            sender: Some(sender),
            workers,
        }
    }

    /// Submits `source_path`/`metadata` (named `name` under `target_parent_id`, with `reference`'s
    /// REQ-INGEST-003 acceleration data) and returns a handle the caller can [`FileJobHandle::wait`]
    /// on - never blocks itself, the same non-blocking hand-off shape as
    /// `crate::settle_pool::JobPool::submit`.
    fn submit(
        &self,
        source_path: PathBuf,
        metadata: fs::Metadata,
        target_parent_id: i64,
        name: String,
        reference: Option<Arc<HashMap<String, db::Entry>>>,
    ) -> FileJobHandle {
        let (result_tx, result_rx) = mpsc::channel();
        self.sender
            .as_ref()
            .expect("only cleared in Drop, after which submit can no longer be called")
            .send(FileJob {
                source_path,
                metadata,
                target_parent_id,
                name,
                reference,
                result_tx,
            })
            .expect("worker threads only exit once every sender is dropped, including this one");
        FileJobHandle(result_rx)
    }
}

impl Drop for FileJobPool {
    fn drop(&mut self) {
        // Dropping the sender closes the channel, so each worker's `recv()` returns `Err` once
        // every already-queued job has been delivered - only then do the joins below return.
        self.sender = None;
        for worker in std::mem::take(&mut self.workers) {
            let _ = worker.join();
        }
    }
}

/// The handles one ingest run needs, threaded unchanged through every level of its recursion.
struct Ctx {
    repo: Arc<db::Repository>,
    pool: FileJobPool,
    /// Set once the run is to stop: no further source or directory entry is submitted.
    stop: Arc<AtomicBool>,
}

/// Accumulates one ingest run's result: how many files actually landed in the repository, plus a
/// message per source-side item that was skipped rather than imported (REQ-INGEST-004) - a
/// backend failure instead aborts the run outright via `Result::Err`, so it never reaches here.
#[derive(Default)]
struct Outcome {
    imported: u64,
    warnings: Vec<String>,
    /// The links that were not followed on purpose, with the reason (REQ-INGEST-009). They are
    /// reported, but they are no skipped items.
    links: Vec<String>,
    /// Whether the stop flag made the run skip an item it would otherwise have imported.
    interrupted: bool,
}

impl Outcome {
    fn warning(message: String) -> Self {
        Self {
            warnings: vec![message],
            ..Self::default()
        }
    }

    fn link(line: String) -> Self {
        Self {
            links: vec![line],
            ..Self::default()
        }
    }

    fn imported() -> Self {
        Self {
            imported: 1,
            ..Self::default()
        }
    }

    /// A file the stop flag skipped. It gets no warning of its own: the run's summary already
    /// says that files not yet imported were skipped, and a file whose read was cut short is as
    /// absent from the repository as one that was never opened.
    fn interrupted() -> Self {
        Self {
            interrupted: true,
            ..Self::default()
        }
    }

    fn merge(&mut self, other: Outcome) {
        self.imported += other.imported;
        self.warnings.extend(other.warnings);
        self.links.extend(other.links);
        self.interrupted |= other.interrupted;
    }
}

// `stop` and `write_lock` are the parameters `run` creates itself rather than passing through from
// the command line; grouping them with unrelated options into a struct only to stay under the
// threshold would be its own premature abstraction, so `#[allow]` instead.
#[allow(clippy::too_many_arguments)]
fn try_run(
    repo_path: &Path,
    default_path_used: bool,
    sources: &[String],
    target: &str,
    reference: Option<&str>,
    force_reference: bool,
    ram_budget_gross_bytes: u64,
    stop: &Arc<AtomicBool>,
    write_lock: &crate::interrupt::LockSlot,
) -> Result<Imported, String> {
    let repo = match db::open_repository(repo_path) {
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
    // Held for the rest of this run (DESIGN-MAINTENANCE-001 in
    // `docs/design/repository-locking.md`), same as a read-write mount session. It is kept in
    // `write_lock`, so that a second Ctrl+C can release it before it ends the process.
    let _write_lock = crate::interrupt::hold_write_lock(repo_path, write_lock)
        .map_err(|err| format!("error: {err}"))?;
    // No write session starts before a due recovery check has run, so nothing of this run can
    // deduplicate against unchecked data (DESIGN-DURABILITY-005). A stop ends the check early, and
    // nothing is imported.
    let check_report = match crate::recovery_check::run_before_write_session(
        &repo,
        &store::ByteStore::new(db::data_dir(repo_path), true),
        crate::dedup_fs::now_millis(),
        stop,
    ) {
        Ok(report) => report,
        Err(err @ crate::recovery_check::CheckError::Stopped) => {
            return Err(format!("{INTERRUPTED}\n{err}"));
        }
        Err(err) => return Err(crate::recovery_check::write_session_refused(&err)),
    };
    // Built now, while this run already holds the write lock (DESIGN-STORE-006): ingest reserves
    // space for almost every new chunk, so nothing is gained by waiting for the first one.
    crate::session_state::load_free_space(&repo).map_err(|err| format!("error: {err}"))?;

    // DESIGN-INGEST-001: refuse to start if the RAM budget cannot even hold one chunk of this
    // repository's own configured size (REQ-OPERABILITY-006), before opening the store or
    // touching the target path. The reserve below uses available_parallelism() as the worker
    // count - the largest this pipeline could ever use - so the computed budget is never
    // optimistic about how many threads it is actually reserving for.
    let cdc_target_size_bits = repo.settings().cdc_target_size_bits();
    let max_chunk_size = cdc::ChunkerConfig::new(Some(cdc_target_size_bits))
        .expect("cdc_target_size_bits was already validated when the repository was created")
        .max_chunk_size()
        .expect("Some(bits) always yields a bounded max_chunk_size");
    let available_parallelism = std::thread::available_parallelism()
        .map(std::num::NonZero::get)
        .unwrap_or(1);
    let cache_size_bytes = repo
        .cache_size_bytes()
        .map_err(|err| format!("error: {err}"))?;
    let caching_budget_bytes = ram_budget::caching_budget_bytes(
        ram_budget_gross_bytes,
        cache_size_bytes,
        available_parallelism as u64,
        DispatchPool::None,
    );
    ram_budget::check_fits_max_chunk_size(caching_budget_bytes, max_chunk_size)
        .map_err(|err| format!("error: {err}"))?;
    let worker_count =
        ((caching_budget_bytes / max_chunk_size).max(1) as usize).min(available_parallelism);

    let store = store::ByteStore::new(db::data_dir(repo_path), false);
    crate::session_state::warn_if_directories_cannot_be_flushed(&store);
    let repo = Arc::new(repo);
    let store = Arc::new(store);
    // Every change of this run enters a group that is committed only after a store sync
    // (DESIGN-DURABILITY-001 in `docs/design/durable-group-commit.md`).
    let committer = GroupCommitter::start(
        Arc::clone(&repo),
        {
            let store = Arc::clone(&store);
            Arc::new(move || store.sync())
        },
        db::GroupBounds::DEFAULT,
    )
    .map_err(|err| format!("error: {err}"))?;
    let pool = FileJobPool::new(
        worker_count,
        PoolCtx {
            repo: Arc::clone(&repo),
            store: Arc::clone(&store),
            cdc_target_size_bits,
            stop: Arc::clone(stop),
        },
    );
    let ctx = Ctx {
        repo: Arc::clone(&repo),
        pool,
        stop: Arc::clone(stop),
    };
    // The pool must be gone before the last group ends, so that every write its workers made has
    // returned and is covered by the final sync (DESIGN-STORE-008 in `docs/design/byte-store.md`).
    // `ingest_all` takes `ctx` by value, so the pool is dropped, which joins its workers, when it
    // returns, also on an error.
    let ingested = ingest_all(ctx, sources, target, reference, force_reference);
    let interrupted = matches!(&ingested, Ok(ingested) if ingested.interrupted);
    let skipped = matches!(&ingested, Ok(ingested) if ingested.skipped);
    let result = session_sync::finish_session(
        ingested.map(|ingested| ingested.message),
        committer.finish(),
    )
    .map_err(|message| match not_imported_report(&repo) {
        Some(report) => format!("{message}\n{report}"),
        None => message,
    });
    let result = match check_report {
        Some(report) => match result {
            Ok(message) => Ok(format!("{report}\n{message}")),
            Err(message) => Err(format!("{report}\n{message}")),
        },
        None => result,
    };
    // An interrupted run ended its session regularly above, but it is not a success: the files
    // it had not imported yet were skipped. A stop that came when nothing was left to import
    // skipped nothing, so that run is a success.
    if interrupted {
        let (Ok(message) | Err(message)) = result;
        return Err(format!("{INTERRUPTED}\n{message}"));
    }
    result.map(|message| Imported { message, skipped })
}

/// A run that did not fail.
#[derive(Debug)]
struct Imported {
    message: String,
    /// Whether the run skipped a source item with a warning (REQ-INGEST-004).
    skipped: bool,
}

/// The exit code of a run that imported what it could and skipped at least one source item.
// Not 2, which clap uses for a wrong command line.
const SKIPPED_EXIT_CODE: i32 = 3;

const INTERRUPTED: &str = "interrupted: files not yet imported were skipped";

/// The files of the group a stopped write session rolled back (DESIGN-DURABILITY-006 in
/// `docs/design/durable-group-commit.md`), `None` if it held none. Directories are not listed: a
/// rolled-back directory holds no content of its own, and its files are listed.
fn not_imported_report(repo: &db::Repository) -> Option<String> {
    let files: Vec<String> = repo
        .lost_entries()
        .ok()?
        .into_iter()
        .filter(|entry| entry.kind == db::EntryKind::File)
        .map(|entry| entry.path)
        .collect();
    if files.is_empty() {
        return None;
    }
    Some(format!(
        "the write session stopped; these files were in the rolled-back group and are not \
         imported:\n{}",
        files.join("\n")
    ))
}

/// What [`ingest_all`] reports for a run that did not fail.
#[derive(Debug)]
struct Ingested {
    message: String,
    /// Whether at least one source item was skipped with a warning.
    skipped: bool,
    /// Whether the stop flag made the run skip an item it would otherwise have imported.
    interrupted: bool,
}

/// Ingests every source into the resolved target, using the pool of `ctx`, which it drops when it
/// returns.
fn ingest_all(
    ctx: Ctx,
    sources: &[String],
    target: &str,
    reference: Option<&str>,
    force_reference: bool,
) -> Result<Ingested, String> {
    let repo = Arc::clone(&ctx.repo);

    let mut outcome = Outcome::default();
    let mut source_paths = Vec::new();
    for source in sources {
        // Every other shell resolves wildcards itself, and `*` and `?` are ordinary characters of
        // a file name there (REQ-INGEST-008).
        if cfg!(windows) {
            match source_path::expand(Path::new(source)) {
                Ok(found) => source_paths.extend(found),
                Err(warning) => outcome.warnings.push(warning),
            }
        } else {
            source_paths.push(Source::named(source));
        }
    }

    // Before the target is resolved, which can create directories: a wildcard would find the new,
    // empty target, and a refused reference would leave it behind.
    let reference = match reference {
        Some(reference) => {
            let found =
                reference_path::resolve(&repo, reference).map_err(|err| format!("error: {err}"))?;
            if !force_reference {
                validate_reference(&repo, &found, &source_paths)
                    .map_err(|err| format!("error: {err}"))?;
            }
            Some(found)
        }
        None => None,
    };
    let reference_dir_id = reference.as_ref().map(|found| found.id);

    // REQ-INGEST-007's own "current date/time at run start" - captured once, so every
    // placeholder across the whole target path resolves against the same moment.
    let resolved_target = target_path::resolve(&repo, target, OffsetDateTime::now_utc())?;

    for Source {
        path: source_path,
        from_wildcard,
    } in &source_paths
    {
        if ctx.stop.load(Ordering::SeqCst) {
            outcome.interrupted = true;
            break;
        }
        let Some(name) = source_path.file_name().and_then(|n| n.to_str()) else {
            outcome.warnings.push(format!(
                "{}: has no usable file name - skipped",
                source_path.display()
            ));
            continue;
        };
        outcome.merge(
            ingest_entry(
                &ctx,
                source_path,
                *from_wildcard,
                resolved_target.id,
                name,
                &EffectiveRules::none(),
                reference_dir_id,
            )
            .map_err(|err| format!("error: {err}"))?,
        );
    }

    let mut message = format!(
        "imported {} file(s) into {}",
        outcome.imported, resolved_target.path
    );
    if let Some(found) = reference.filter(|found| found.from_wildcard) {
        message.push_str(&format!("\nreference: {}", found.path));
    }
    if !outcome.warnings.is_empty() {
        message.push_str(&format!(
            "\n{} warning(s):\n{}",
            outcome.warnings.len(),
            outcome.warnings.join("\n")
        ));
    }
    if !outcome.links.is_empty() {
        message.push_str(&format!(
            "\n{} link(s) not followed:\n{}",
            outcome.links.len(),
            outcome.links.join("\n")
        ));
    }
    Ok(Ingested {
        message,
        skipped: !outcome.warnings.is_empty(),
        interrupted: outcome.interrupted,
    })
}

/// Imports `source_path` (and, if a directory, everything beneath it that survives REQ-INGEST-002
/// exclusion) into `target_parent_id/name`. Returns `Ok` with a per-item warning for a
/// source-*read* failure (REQ-INGEST-004: that item is skipped, the run continues); returns `Err`
/// for a *backend* failure (a `crates/store`/metadata write), which aborts the whole run.
/// `from_wildcard` tells that the source was not named itself, which matters for a link.
fn ingest_entry(
    ctx: &Ctx,
    source_path: &Path,
    from_wildcard: bool,
    target_parent_id: i64,
    name: &str,
    rules: &EffectiveRules,
    reference_dir_id: Option<i64>,
) -> Result<Outcome, String> {
    let mut metadata = match fs::symlink_metadata(source_path) {
        Ok(m) => m,
        Err(err) => {
            return Ok(Outcome::warning(format!(
                "{}: {err}",
                source_path.display()
            )));
        }
    };
    let mut links = FollowedLinks::default();
    if metadata.is_symlink() {
        let link = if from_wildcard {
            links.found(source_path, &metadata)
        } else {
            source_links::named(source_path)
        };
        match link {
            Link::Follow(target, followed) => (metadata, links) = (target, followed),
            Link::List(line) => return Ok(Outcome::link(line)),
            Link::Skip(warning) => return Ok(Outcome::warning(warning)),
        }
    }
    if metadata.is_dir() {
        ingest_dir(
            ctx,
            &SourceDir {
                path: source_path,
                metadata: &metadata,
                links: &links,
            },
            target_parent_id,
            name,
            rules,
            reference_dir_id,
        )
    } else if metadata.is_file() {
        let reference = reference_children(&ctx.repo, reference_dir_id)?.map(Arc::new);
        ctx.pool
            .submit(
                source_path.to_path_buf(),
                metadata,
                target_parent_id,
                name.to_string(),
                reference,
            )
            .wait()
    } else {
        Ok(Outcome::warning(format!(
            "{}: not a regular file or directory - skipped",
            source_path.display()
        )))
    }
}

/// A directory of a source, or one that a link in a source leads to.
struct SourceDir<'a> {
    path: &'a Path,
    metadata: &'a fs::Metadata,
    /// The links followed on the way to it.
    links: &'a FollowedLinks,
}

fn ingest_dir(
    ctx: &Ctx,
    source: &SourceDir,
    target_parent_id: i64,
    name: &str,
    rules: &EffectiveRules,
    reference_dir_id: Option<i64>,
) -> Result<Outcome, String> {
    let source_dir = source.path;
    let mut outcome = Outcome::default();

    let backupignore_path = source_dir.join(".backupignore");
    let own_ignore = match fs::read_to_string(&backupignore_path) {
        Ok(content) => Some(ignore_rules::parse(&content)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => {
            outcome
                .warnings
                .push(format!("{}: {err}", backupignore_path.display()));
            None
        }
    };
    if matches!(own_ignore, Some(BackupIgnore::ExcludeWholeDirectory)) {
        return Ok(outcome);
    }
    let effective = match &own_ignore {
        Some(BackupIgnore::Rules(own_rules)) => rules.combined_with(own_rules),
        Some(BackupIgnore::ExcludeWholeDirectory) => {
            unreachable!("returned above already")
        }
        None => rules.clone(),
    };

    let dir_mtime = match mtime_millis(source.metadata) {
        Ok(m) => m,
        Err(err) => {
            outcome
                .warnings
                .push(format!("{}: {err}", source_dir.display()));
            return Ok(outcome);
        }
    };

    let target_id = match ctx.repo.mkdir(target_parent_id, name, dir_mtime) {
        Ok(id) => id,
        Err(db::Error::EntryAlreadyExists { .. }) => {
            match find_child(&ctx.repo, target_parent_id, name)? {
                Some(entry) if entry.kind == db::EntryKind::Dir => entry.id,
                _ => {
                    outcome.warnings.push(format!(
                        "{}: a non-directory entry already exists at the target - skipped",
                        source_dir.display()
                    ));
                    return Ok(outcome);
                }
            }
        }
        Err(err) => return Err(format!("{}: {err}", source_dir.display())),
    };

    let reference = reference_children(&ctx.repo, reference_dir_id)?.map(Arc::new);

    let entries = match fs::read_dir(source_dir) {
        Ok(entries) => entries,
        Err(err) => {
            outcome
                .warnings
                .push(format!("{}: {err}", source_dir.display()));
            return Ok(outcome);
        }
    };

    // DESIGN-INGEST-001: this directory's own direct file children are submitted to the shared
    // pool and run concurrently with each other (and with other directories' own in-flight jobs,
    // up to the pool's worker count) - collected here so this directory's own REQ-INGEST-005
    // mtime touch below can wait for exactly its own children, not the whole run.
    let mut file_jobs = Vec::new();

    for entry in entries {
        if ctx.stop.load(Ordering::SeqCst) {
            outcome.interrupted = true;
            break;
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                outcome
                    .warnings
                    .push(format!("{}: {err}", source_dir.display()));
                continue;
            }
        };
        let child_name_os = entry.file_name();
        let Some(child_name) = child_name_os.to_str() else {
            outcome.warnings.push(format!(
                "{}: non-UTF-8 file name - skipped",
                entry.path().display()
            ));
            continue;
        };
        let mut child_metadata = match entry.metadata() {
            Ok(m) => m,
            Err(err) => {
                outcome
                    .warnings
                    .push(format!("{}: {err}", entry.path().display()));
                continue;
            }
        };
        let is_link = child_metadata.is_symlink();
        let is_dir = child_metadata.is_dir()
            || is_link && source_links::leads_to_directory(&entry.path(), &child_metadata);
        if effective.excludes(child_name, is_dir) {
            continue;
        }
        let mut child_links = Cow::Borrowed(source.links);
        if is_link {
            match source.links.found(&entry.path(), &child_metadata) {
                Link::Follow(target, followed) => {
                    child_metadata = target;
                    child_links = Cow::Owned(followed);
                }
                Link::List(line) => {
                    outcome.links.push(line);
                    continue;
                }
                Link::Skip(warning) => {
                    outcome.warnings.push(warning);
                    continue;
                }
            }
        }

        if child_metadata.is_dir() {
            let child_reference_dir_id = reference
                .as_ref()
                .and_then(|children| children.get(child_name))
                .filter(|entry| entry.kind == db::EntryKind::Dir)
                .map(|entry| entry.id);
            let child_outcome = ingest_dir(
                ctx,
                &SourceDir {
                    path: &entry.path(),
                    metadata: &child_metadata,
                    links: &child_links,
                },
                target_id,
                child_name,
                &effective.propagate_into(child_name),
                child_reference_dir_id,
            )?;
            outcome.merge(child_outcome);
        } else if child_metadata.is_file() {
            file_jobs.push(ctx.pool.submit(
                entry.path(),
                child_metadata,
                target_id,
                child_name.to_string(),
                reference.clone(),
            ));
        } else {
            outcome.warnings.push(format!(
                "{}: not a regular file or directory - skipped",
                entry.path().display()
            ));
        }
    }

    for handle in file_jobs {
        outcome.merge(handle.wait()?);
    }

    // REQ-INGEST-005: overrides every per-child `touch()` bump `mkdir`/`settle_file` above already
    // applied while populating this directory, so it ends up carrying the source directory's own
    // modification time rather than "when the import happened" - `docs/design/
    // directory-mtime-touch.md`'s directed-import case. Applied unconditionally, even for a
    // directory with no children at all. Safe to apply only once every one of this directory's own
    // direct file jobs above has actually settled (waited for just above) - each recursive
    // ingest_dir call above already waited for its own children before returning, so nothing
    // beneath this directory is still in flight by this point.
    ctx.repo
        .set_mtime(target_id, dir_mtime)
        .map_err(|err| format!("{}: {err}", source_dir.display()))?;

    Ok(outcome)
}

/// Imports one source file, run on a [`FileJobPool`] worker thread. Reuses a matching `reference`
/// entry's already-settled content without reading this file again if its name, size, and
/// modification time all match (REQ-INGEST-003) and the content is not marked damaged
/// (DESIGN-INTEGRITY-003); otherwise reads, chunks, and hashes it via
/// [`settle::settle`], the same engine a mounted write's own background settle job uses.
fn ingest_file_job(
    ctx: &PoolCtx,
    source_path: &Path,
    metadata: &fs::Metadata,
    target_parent_id: i64,
    name: &str,
    reference: Option<&HashMap<String, db::Entry>>,
) -> Result<Outcome, String> {
    // A directory submits all its files at once, so after a stop the pool may still hold many
    // queued jobs. Checking here lets them finish without opening their files.
    if ctx.stop.load(Ordering::SeqCst) {
        return Ok(Outcome::interrupted());
    }
    let size = metadata.len();
    let mtime_millis = match mtime_millis(metadata) {
        Ok(m) => m,
        Err(err) => {
            return Ok(Outcome::warning(format!(
                "{}: {err}",
                source_path.display()
            )));
        }
    };

    let reference_content_id = match reference.and_then(|children| children.get(name)) {
        Some(reference_entry)
            if reference_entry.kind == db::EntryKind::File
                && reference_entry.size == size
                && reference_entry.time_millis == mtime_millis =>
        {
            reference_entry.content_id
        }
        _ => None,
    };
    if let Some(content_id) = reference_content_id {
        // DESIGN-INTEGRITY-003: damaged content is never reused; the source is read instead.
        let damaged = ctx
            .repo
            .is_content_damaged(content_id)
            .map_err(|err| format!("{}: {err}", source_path.display()))?;
        if !damaged {
            return match ctx
                .repo
                .settle_file(target_parent_id, name, mtime_millis, content_id)
            {
                Ok(_) => Ok(Outcome::imported()),
                Err(err) => Err(format!("{}: {err}", source_path.display())),
            };
        }
    }

    let mut file = match fs::File::open(source_path) {
        Ok(file) => file,
        Err(err) => {
            return Ok(Outcome::warning(format!(
                "{}: {err}",
                source_path.display()
            )));
        }
    };
    let content_id = settle::settle(
        &ctx.repo,
        &ctx.store,
        ctx.cdc_target_size_bits,
        size,
        {
            use std::io::Read;
            let stop = Arc::clone(&ctx.stop);
            move |_pos, len| {
                if stop.load(Ordering::SeqCst) {
                    return Err(io::Error::new(io::ErrorKind::Interrupted, "interrupted"));
                }
                let mut buf = vec![0u8; len as usize];
                file.read_exact(&mut buf)?;
                Ok(buf)
            }
        },
        |_| {},
    );
    match content_id {
        Ok(content_id) => {
            match ctx
                .repo
                .settle_file(target_parent_id, name, mtime_millis, content_id)
            {
                Ok(_) => Ok(Outcome::imported()),
                Err(err) => Err(format!("{}: {err}", source_path.display())),
            }
        }
        Err(SettleError::Read(err)) if err.kind() == io::ErrorKind::Interrupted => {
            Ok(Outcome::interrupted())
        }
        Err(SettleError::Read(err)) => Ok(Outcome::warning(format!(
            "{}: {err}",
            source_path.display()
        ))),
        Err(err @ (SettleError::Write(_) | SettleError::Db(_))) => {
            Err(format!("{}: {err}", source_path.display()))
        }
    }
}

/// `metadata`'s modification time as Unix epoch milliseconds - negative for a source predating
/// 1970, which `tree_entries.time` (a plain `INTEGER`) accepts without complaint.
fn mtime_millis(metadata: &fs::Metadata) -> io::Result<i64> {
    let modified = metadata.modified()?;
    Ok(match modified.duration_since(UNIX_EPOCH) {
        Ok(since_epoch) => since_epoch.as_millis() as i64,
        Err(before_epoch) => -(before_epoch.duration().as_millis() as i64),
    })
}

/// The live entry named `name` directly inside `parent_id`, if any - used to recover from
/// `db::Error::EntryAlreadyExists` and decide whether the existing entry is itself a directory
/// ingest can descend into.
fn find_child(
    repo: &db::Repository,
    parent_id: i64,
    name: &str,
) -> Result<Option<db::Entry>, String> {
    repo.list_children(parent_id)
        .map(|children| {
            children
                .into_iter()
                .find(|(child_name, _)| child_name == name)
                .map(|(_, entry)| entry)
        })
        .map_err(|err| err.to_string())
}

/// `reference_dir_id`'s own direct children, by name - `None` if there is no reference directory
/// at this level (either no `--reference` was given, or an ancestor's reference lookup already
/// missed). Looked up once per directory rather than once per file, since both REQ-INGEST-003's
/// file-content matching and this same directory's own children's REQ-INGEST-003 lookups one
/// level down need it.
fn reference_children(
    repo: &db::Repository,
    reference_dir_id: Option<i64>,
) -> Result<Option<HashMap<String, db::Entry>>, String> {
    match reference_dir_id {
        None => Ok(None),
        Some(id) => repo
            .list_children(id)
            .map(|children| Some(children.into_iter().collect()))
            .map_err(|err| err.to_string()),
    }
}

/// REQ-INGEST-006: checks that the contents of `reference` roughly correspond to what
/// `sources` are about to import, before [`ingest_file_job`] is trusted to use it for
/// REQ-INGEST-003's accelerated matching. The comparison covers `reference`'s and
/// `sources`'s own top-level entries, plus - for any name present as a directory on both sides -
/// that directory's own immediate children one level deeper. Fails if the larger side's entry
/// count exceeds 1.6 times the number of entries actually shared between the two sides, plus 1.
fn validate_reference(
    repo: &db::Repository,
    reference: &Reference,
    sources: &[Source],
) -> Result<(), String> {
    let reference_top: HashMap<String, db::Entry> = repo
        .list_children(reference.id)
        .map_err(|err| err.to_string())?
        .into_iter()
        .collect();

    let mut total_reference = reference_top.len();
    let mut total_sources = 0usize;
    let mut total_shared = 0usize;

    for Source {
        path: source,
        from_wildcard,
    } in sources
    {
        let Some(name) = source.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let source_metadata = if *from_wildcard {
            source_links::metadata_to_import(source)
        } else {
            fs::metadata(source).ok()
        };
        let Some(source_metadata) = source_metadata else {
            continue;
        };
        let source_is_dir = source_metadata.is_dir();
        total_sources += 1;

        let Some(reference_entry) = reference_top.get(name) else {
            continue;
        };
        let reference_is_dir = reference_entry.kind == db::EntryKind::Dir;
        if reference_is_dir != source_is_dir {
            continue;
        }
        total_shared += 1;
        if source_is_dir {
            let (deeper_sources, deeper_reference, deeper_shared) =
                compare_one_level_deeper(repo, source, reference_entry.id);
            total_sources += deeper_sources;
            total_reference += deeper_reference;
            total_shared += deeper_shared;
        }
    }

    // max(reference, sources) > shared * 1.6 + 1, in exact integer arithmetic (1.6 = 8/5):
    // multiplying both sides by 5 avoids floating-point rounding for what is otherwise a purely
    // integer comparison.
    let max_count = total_reference.max(total_sources) as u64;
    let shared_count = total_shared as u64;
    if 5 * max_count > 8 * shared_count + 5 {
        return Err(format!(
            "reference {} does not correspond closely enough to the sources being ingested \
             ({total_shared} of {total_reference} reference / {total_sources} source entries \
             considered match) - pass --force-reference to use it anyway",
            reference.path
        ));
    }
    Ok(())
}

/// One directory's own immediate children on both sides, for [`validate_reference`]'s one-level-
/// deeper comparison - `(source_count, reference_count, shared_count)`. A listing failure on
/// either side (the source directory disappeared, a transient database error) contributes nothing
/// rather than aborting validation outright: this is a best-effort correspondence check, not part
/// of the ingest write path itself.
fn compare_one_level_deeper(
    repo: &db::Repository,
    source_dir: &Path,
    reference_dir_id: i64,
) -> (usize, usize, usize) {
    let Ok(reference_children) = repo.list_children(reference_dir_id) else {
        return (0, 0, 0);
    };
    let reference_children: HashMap<String, db::Entry> = reference_children.into_iter().collect();
    let Ok(source_entries) = fs::read_dir(source_dir) else {
        return (0, reference_children.len(), 0);
    };

    let mut source_count = 0usize;
    let mut shared_count = 0usize;
    for entry in source_entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let Some(source_metadata) = source_links::metadata_to_import(&entry.path()) else {
            continue;
        };
        let source_is_dir = source_metadata.is_dir();
        source_count += 1;
        if let Some(reference_entry) = reference_children.get(&name)
            && (reference_entry.kind == db::EntryKind::Dir) == source_is_dir
        {
            shared_count += 1;
        }
    }
    (source_count, reference_children.len(), shared_count)
}

pub fn run(
    repo_path: &Path,
    default_path_used: bool,
    sources: &[String],
    target: &str,
    reference: Option<&str>,
    force_reference: bool,
    ram_budget_gross_bytes: u64,
) {
    // The first Ctrl+C lets the run end its session regularly, so the repository is not left
    // possibly damaged (DESIGN-DURABILITY-005). The second one exits at once and leaves the
    // "write session open" flag set, so the recovery check runs before the next write session.
    let interrupt = crate::interrupt::Interrupt::graceful(
        "stopping: files not yet imported are skipped; press Ctrl+C again to stop at once",
    );
    match try_run(
        repo_path,
        default_path_used,
        sources,
        target,
        reference,
        force_reference,
        ram_budget_gross_bytes,
        &interrupt.stop,
        &interrupt.write_lock,
    ) {
        Ok(imported) => {
            println!("{}", imported.message);
            if imported.skipped {
                std::process::exit(SKIPPED_EXIT_CODE);
            }
        }
        Err(message) => {
            eprintln!("{message}");
            let code = if message.starts_with(INTERRUPTED) {
                crate::interrupt::INTERRUPTED_EXIT_CODE
            } else {
                1
            };
            std::process::exit(code);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime};

    fn setup() -> (db::Repository, tempfile::TempDir, tempfile::TempDir) {
        let repo_dir = tempfile::tempdir().unwrap();
        let repo_root = repo_dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .unwrap();
        let repo = db::open_repository(&repo_root).unwrap();
        (repo, repo_dir, tempfile::tempdir().unwrap())
    }

    fn set_mtime(path: &Path, millis: i64) {
        let time = UNIX_EPOCH + Duration::from_millis(millis as u64);
        filetime_set(path, time);
    }

    /// Sets a path's modification time without adding a new dependency - `std::fs::File::
    /// set_modified` covers both files and directories on every platform this project targets,
    /// given a handle opened the right way for each (see `directory_handle` for why a directory
    /// needs its own platform-specific open).
    fn filetime_set(path: &Path, time: SystemTime) {
        if path.is_dir() {
            directory_handle(path).set_modified(time).unwrap();
        } else {
            fs::File::options()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(time)
                .unwrap();
        }
    }

    /// Opens a directory for `set_modified`. Unix accepts a plain read-only handle for this
    /// (`futimens` on an `O_RDONLY` fd succeeds), but Windows' `SetFileTime` needs a write-access
    /// handle, and `CreateFileW` (what `File::open`/`OpenOptions` call into) refuses to open a
    /// directory with write access at all unless `FILE_FLAG_BACKUP_SEMANTICS` is also requested -
    /// Microsoft's documented way to "obtain a handle to a directory"
    /// (<https://learn.microsoft.com/en-us/windows/win32/fileio/obtaining-a-handle-to-a-directory>),
    /// the same approach the widely-used `filetime` crate takes for this exact case.
    #[cfg(windows)]
    fn directory_handle(path: &Path) -> fs::File {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        fs::OpenOptions::new()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .unwrap()
    }

    #[cfg(not(windows))]
    fn directory_handle(path: &Path) -> fs::File {
        fs::File::open(path).unwrap()
    }

    /// Every test below uses this - large enough that an ordinary target size (20 bits, per
    /// `setup`'s own repository) comfortably fits.
    fn default_ram_budget() -> u64 {
        ram_budget::DEFAULT_GROSS_BUDGET_BYTES
    }

    #[test]
    fn try_run_gives_an_actionable_message_when_the_default_path_holds_no_repository() {
        let repo_path = std::env::temp_dir().join("dfs-ingest-test-no-default-repository-here");
        let source_dir = tempfile::tempdir().unwrap();

        let message = try_run(
            &repo_path,
            true,
            &[source_dir.path().display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect_err("must fail - repo_path holds no repository");
        assert!(
            message.contains("no repository"),
            "expected the actionable default-path message, got: {message}"
        );
    }

    #[test]
    fn try_run_refuses_a_ram_budget_too_small_for_the_configured_chunk_size() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        fs::write(source_root.path().join("a.txt"), b"hello").unwrap();

        // setup()'s repository is configured at 20 bits - a ~2 MiB max chunk size - so a 1 KiB
        // gross budget cannot possibly hold one.
        let message = try_run(
            &repo_root,
            false,
            &[source_root.path().display().to_string()],
            "/",
            None,
            false,
            1024,
            &no_stop(),
            &Mutex::new(None),
        )
        .expect_err("the RAM budget cannot fit even one chunk of this repository's chunk size");
        assert!(message.contains("RAM budget too small"), "got: {message}");
    }

    #[test]
    fn try_run_refuses_a_nonexistent_target() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");

        let message = try_run(
            &repo_root,
            false,
            &[source_root.path().display().to_string()],
            "/no-such-target",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect_err("must fail - the target does not exist");
        assert!(message.contains("no such repository path"));
    }

    #[test]
    fn try_run_imports_into_a_templated_creatable_target_path() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        fs::write(source_root.path().join("a.txt"), b"hello").unwrap();

        // REQ-INGEST-007: neither /backups nor its dated subdirectory exist yet - the leading `+`
        // creates both, since marking one segment creatable cascades to the segments below it.
        let message = try_run(
            &repo_root,
            false,
            &[source_root.path().display().to_string()],
            "/+backups/[yyyy]",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed - the target path is creatable")
        .message;
        assert!(message.contains("imported"));

        let repo = db::open_repository(&repo_root).unwrap();
        let backups = repo.resolve_path("/backups").unwrap().unwrap();
        assert_eq!(backups.kind, db::EntryKind::Dir);
        let year = time::OffsetDateTime::now_utc().year();
        let dated = repo
            .resolve_path(&format!("/backups/{year}"))
            .unwrap()
            .unwrap();
        assert_eq!(dated.kind, db::EntryKind::Dir);
    }

    #[test]
    fn ingest_aborts_with_the_cause_once_the_write_session_stopped() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "earlier", 1).unwrap();
        // What the group commit thread meets when the device fails a flush.
        let _ = repo.end_group(|| Err(io::Error::other("device gone")));
        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"hello world").unwrap();
        let repo = Arc::new(repo);
        let ctx = ctx_with_store(
            &repo,
            store::ByteStore::new(db::data_dir(&repo_root), false),
            &no_stop(),
        );

        let err = ingest_all(ctx, &[file_path.display().to_string()], "/", None, false)
            .expect_err("a stopped session must abort the run");
        assert!(err.contains("device gone"), "got: {err}");
        assert!(repo.resolve_path("/a.txt").unwrap().is_none());
    }

    #[test]
    fn a_stop_before_the_run_imports_nothing_and_ends_regularly() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        fs::write(source_root.path().join("a.txt"), b"hello").unwrap();
        let stop = Arc::new(AtomicBool::new(true));

        let err = try_run(
            &repo_root,
            false,
            &[source_root.path().join("a.txt").display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &stop,
            &Mutex::new(None),
        )
        .expect_err("an interrupted run must not report success");

        assert!(err.starts_with("interrupted:"), "got: {err}");
        let repo = db::open_repository(&repo_root).unwrap();
        assert!(repo.resolve_path("/a.txt").unwrap().is_none());
        assert!(!repo.write_session_open().unwrap());
    }

    #[test]
    fn a_stop_during_the_recovery_check_imports_nothing_and_keeps_the_check_due() {
        let (repo, repo_dir, source_root) = setup();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "in-session", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        fs::write(source_root.path().join("a.txt"), b"hello").unwrap();
        let stop = Arc::new(AtomicBool::new(true));

        let err = try_run(
            &repo_root,
            false,
            &[source_root.path().join("a.txt").display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &stop,
            &Mutex::new(None),
        )
        .expect_err("an interrupted run must not report success");

        assert!(err.starts_with("interrupted:"), "got: {err}");
        assert!(err.contains("recovery check stopped"), "got: {err}");
        let repo = db::open_repository(&repo_root).unwrap();
        assert!(repo.resolve_path("/a.txt").unwrap().is_none());
        assert!(repo.write_session_open().unwrap());
    }

    #[test]
    fn a_run_releases_its_write_lock_also_when_it_ends_with_an_error() {
        let (repo, repo_dir, _source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let slot = Mutex::new(None);

        try_run(
            &repo_root,
            false,
            &["does-not-exist".to_string()],
            "/no/such/target",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &slot,
        )
        .expect_err("the target does not exist");

        assert!(slot.lock().unwrap().is_none());
        db::acquire_write_lock(&repo_root).expect("the lock must be free again");
    }

    #[test]
    fn a_stop_with_nothing_left_to_import_ends_as_a_success() {
        let (repo, repo_dir, _source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let stop = Arc::new(AtomicBool::new(true));

        let message = try_run(
            &repo_root,
            false,
            &[],
            "/",
            None,
            false,
            default_ram_budget(),
            &stop,
            &Mutex::new(None),
        )
        .expect("a stop that skipped nothing is no interruption")
        .message;

        assert!(message.starts_with("imported 0 file(s)"), "got: {message}");
    }

    #[test]
    fn a_file_job_that_starts_after_a_stop_skips_its_file_without_opening_it() {
        let (repo, repo_dir, source_root) = setup();
        let data_dir = db::data_dir(&repo_dir.path().join("repo"));
        repo.load_free_space().unwrap();
        let repo = Arc::new(repo);
        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"not empty").unwrap();
        let metadata = fs::metadata(&file_path).unwrap();
        // Opening the file would now fail with a warning, so a quiet result shows it was not
        // opened.
        fs::remove_file(&file_path).unwrap();
        let stop = Arc::new(AtomicBool::new(true));
        let ctx = pool_ctx(&repo, store::ByteStore::new(data_dir, false), &stop);

        let outcome = ingest_file_job(&ctx, &file_path, &metadata, 0, "a.txt", None)
            .expect("a skipped file is not a backend failure");

        assert_eq!(outcome.imported, 0);
        assert!(outcome.warnings.is_empty(), "got: {:?}", outcome.warnings);
        assert!(outcome.interrupted);
        assert!(repo.resolve_path("/a.txt").unwrap().is_none());
    }

    #[test]
    fn files_settled_before_a_stop_are_committed() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        let data_dir = db::data_dir(&repo_root);
        repo.load_free_space().unwrap();
        let repo = Arc::new(repo);
        // One store for the writes and the sync, so that the sync covers the writes.
        let store = Arc::new(store::ByteStore::new(data_dir, false));
        let committer = GroupCommitter::start(
            Arc::clone(&repo),
            {
                let store = Arc::clone(&store);
                Arc::new(move || store.sync())
            },
            db::GroupBounds::DEFAULT,
        )
        .unwrap();
        fs::write(source_root.path().join("a.txt"), b"first").unwrap();
        fs::write(source_root.path().join("b.txt"), b"second").unwrap();
        let stop = no_stop();

        ingest_all(
            ctx_with_store(&repo, Arc::clone(&store), &stop),
            &[source_root.path().join("a.txt").display().to_string()],
            "/",
            None,
            false,
        )
        .unwrap();
        stop.store(true, Ordering::SeqCst);
        ingest_all(
            ctx_with_store(&repo, Arc::clone(&store), &stop),
            &[source_root.path().join("b.txt").display().to_string()],
            "/",
            None,
            false,
        )
        .unwrap();
        committer.finish().unwrap();

        let fresh = db::open_repository(&repo_root).unwrap();
        assert!(fresh.resolve_path("/a.txt").unwrap().is_some());
        assert!(fresh.resolve_path("/b.txt").unwrap().is_none());
        assert!(!fresh.write_session_open().unwrap());
    }

    /// A stop flag that is never set.
    fn no_stop() -> Arc<AtomicBool> {
        Arc::new(AtomicBool::new(false))
    }

    /// The [`PoolCtx`] of one ingest run over `store`.
    fn pool_ctx(
        repo: &Arc<db::Repository>,
        store: impl Into<Arc<store::ByteStore>>,
        stop: &Arc<AtomicBool>,
    ) -> PoolCtx {
        PoolCtx {
            repo: Arc::clone(repo),
            store: store.into(),
            cdc_target_size_bits: 20,
            stop: Arc::clone(stop),
        }
    }

    /// A [`Ctx`] with a one-worker pool over `store`.
    fn ctx_with_store(
        repo: &Arc<db::Repository>,
        store: impl Into<Arc<store::ByteStore>>,
        stop: &Arc<AtomicBool>,
    ) -> Ctx {
        Ctx {
            repo: Arc::clone(repo),
            pool: FileJobPool::new(1, pool_ctx(repo, store, stop)),
            stop: Arc::clone(stop),
        }
    }

    #[test]
    fn a_failed_chunk_write_aborts_the_run_and_keeps_the_files_before_it() {
        let (repo, repo_dir, source_root) = setup();
        let data_dir = db::data_dir(&repo_dir.path().join("repo"));
        repo.load_free_space().unwrap();
        let repo = Arc::new(repo);
        // The content of a.txt is stored before, so importing a.txt writes no data.
        let seed = source_root.path().join("seed");
        fs::create_dir(&seed).unwrap();
        fs::write(seed.join("stored.txt"), b"already stored").unwrap();
        ingest_all(
            ctx_with_store(
                &repo,
                store::ByteStore::new(data_dir.clone(), false),
                &no_stop(),
            ),
            &[seed.display().to_string()],
            "/",
            None,
            false,
        )
        .unwrap();
        let sources = source_root.path().join("sources");
        fs::create_dir(&sources).unwrap();
        fs::write(sources.join("a.txt"), b"already stored").unwrap();
        fs::write(sources.join("b.txt"), b"new content").unwrap();

        // A read-only store fails every write, as a failing device does. The write failure aborts
        // the run (REQ-INGEST-004); a.txt, imported before it without a write, stays.
        let err = ingest_all(
            ctx_with_store(&repo, store::ByteStore::new(data_dir, true), &no_stop()),
            &[
                sources.join("a.txt").display().to_string(),
                sources.join("b.txt").display().to_string(),
            ],
            "/",
            None,
            false,
        )
        .expect_err("a failed write must abort the run");

        assert!(err.contains("b.txt: store is read-only"), "got: {err}");
        assert!(repo.resolve_path("/a.txt").unwrap().is_some());
        assert!(repo.resolve_path("/b.txt").unwrap().is_none());
    }

    #[test]
    fn a_stopped_session_names_the_files_of_the_rolled_back_group() {
        let (repo, repo_dir, source_root) = setup();
        let data_dir = db::data_dir(&repo_dir.path().join("repo"));
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        let repo = Arc::new(repo);
        fs::write(source_root.path().join("a.txt"), b"first").unwrap();
        fs::create_dir(source_root.path().join("d")).unwrap();
        fs::write(source_root.path().join("d").join("b.txt"), b"second").unwrap();
        ingest_all(
            ctx_with_store(&repo, store::ByteStore::new(data_dir, false), &no_stop()),
            &[
                source_root.path().join("a.txt").display().to_string(),
                source_root.path().join("d").display().to_string(),
            ],
            "/",
            None,
            false,
        )
        .unwrap();
        let _ = repo.end_group(|| Err(io::Error::other("device gone")));

        let report = not_imported_report(&repo).expect("the group held files");
        assert_eq!(
            report,
            "the write session stopped; these files were in the rolled-back group and are not \
             imported:\n/a.txt\n/d/b.txt"
        );
    }

    #[test]
    fn try_run_runs_a_due_recovery_check_before_importing() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        // A chunk row whose bytes only partly reached the store, as after a device that ignored a
        // flush.
        let (chunk_id, ranges) = crate::test_support::test_chunk(&repo, 10, &[0xAA; 20]).unwrap();
        store::ByteStore::new(db::data_dir(&repo_root), false)
            .write(ranges[0].0, b"part")
            .unwrap();
        let content_id = repo
            .find_or_create_content(10, &[0xBB; 20], &[chunk_id])
            .unwrap();
        repo.settle_file(0, "x.txt", 1_700_000_000_000, content_id)
            .unwrap();
        repo.end_group(|| Ok(())).unwrap();
        drop(repo);
        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"hello world").unwrap();

        let message = try_run(
            &repo_root,
            false,
            &[file_path.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed")
        .message;

        assert!(
            message.starts_with("the last write session did not end regularly; recovery check:"),
            "got: {message}"
        );
        assert!(message.contains("/x.txt"), "got: {message}");
        assert!(message.contains("imported 1 file"), "got: {message}");
        let repo = db::open_repository_read_only(&repo_root).unwrap();
        assert!(!repo.write_session_open().unwrap());
        assert_eq!(repo.resolve_path("/x.txt").unwrap().unwrap().size, 0);
    }

    #[test]
    fn try_run_imports_a_single_file_preserving_bytes_and_mtime() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"hello world").unwrap();
        set_mtime(&file_path, 1_650_000_000_000);

        let message = try_run(
            &repo_root,
            false,
            &[file_path.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed")
        .message;
        assert!(message.contains("imported 1 file"));

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        let entry = repo.resolve_path("/a.txt").unwrap().unwrap();
        assert_eq!(entry.size, 11);
        assert_eq!(entry.time_millis, 1_650_000_000_000);
        let content_id = entry.content_id.unwrap();
        let mut bytes = Vec::new();
        for (start, stop) in repo.resolve_extents(content_id).unwrap() {
            let mut buf = vec![0u8; (stop - start) as usize];
            let store = store::ByteStore::new(db::data_dir(&repo_root), true);
            store.read(start, &mut buf).unwrap();
            bytes.extend(buf);
        }
        assert_eq!(bytes, b"hello world");
    }

    #[test]
    fn try_run_imports_a_directory_recursively_preserving_structure_and_mtimes() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let photos = source_root.path().join("photos");
        fs::create_dir(&photos).unwrap();
        fs::write(photos.join("one.jpg"), b"one").unwrap();
        let nested = photos.join("nested");
        fs::create_dir(&nested).unwrap();
        fs::write(nested.join("two.jpg"), b"two").unwrap();
        set_mtime(&nested, 1_600_000_000_000);
        set_mtime(&photos, 1_600_000_000_000);

        let message = try_run(
            &repo_root,
            false,
            &[photos.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed")
        .message;
        assert!(message.contains("imported 2 file"));

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        assert!(repo.resolve_path("/photos/one.jpg").unwrap().is_some());
        assert!(
            repo.resolve_path("/photos/nested/two.jpg")
                .unwrap()
                .is_some()
        );
        let dir_entry = repo.resolve_path("/photos").unwrap().unwrap();
        assert_eq!(
            dir_entry.time_millis, 1_600_000_000_000,
            "the directory's own mtime must be the source's, not just whatever the last child \
             settle happened to bump it to"
        );
    }

    #[test]
    fn try_run_imports_a_directory_with_many_files_concurrently() {
        // Exercises DESIGN-INGEST-001's cross-file parallelism with more files than a single
        // worker could plausibly process this fast if it were still strictly sequential - not a
        // timing assertion (too flaky), just a larger-than-trivial fan-out through the same code
        // path the smaller tests above already cover one or two files at a time.
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let bulk = source_root.path().join("bulk");
        fs::create_dir(&bulk).unwrap();
        for i in 0..50 {
            fs::write(bulk.join(format!("f{i}.txt")), format!("content {i}")).unwrap();
        }

        let message = try_run(
            &repo_root,
            false,
            &[bulk.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed")
        .message;
        assert!(message.contains("imported 50 file"), "got: {message}");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        for i in 0..50 {
            assert!(
                repo.resolve_path(&format!("/bulk/f{i}.txt"))
                    .unwrap()
                    .is_some(),
                "f{i}.txt must have been imported"
            );
        }
    }

    #[test]
    fn try_run_excludes_entries_matched_by_a_backupignore_rule() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let src = source_root.path().join("src");
        fs::create_dir(&src).unwrap();
        fs::write(src.join(".backupignore"), "*.log\n").unwrap();
        fs::write(src.join("keep.txt"), b"keep").unwrap();
        fs::write(src.join("drop.log"), b"drop").unwrap();

        try_run(
            &repo_root,
            false,
            &[src.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        assert!(repo.resolve_path("/src/keep.txt").unwrap().is_some());
        assert!(repo.resolve_path("/src/drop.log").unwrap().is_none());
    }

    #[test]
    fn try_run_excludes_a_whole_directory_holding_an_empty_backupignore() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let src = source_root.path().join("src");
        fs::create_dir(&src).unwrap();
        let excluded = src.join("excluded");
        fs::create_dir(&excluded).unwrap();
        fs::write(excluded.join(".backupignore"), "").unwrap();
        fs::write(excluded.join("inside.txt"), b"never imported").unwrap();
        fs::write(src.join("kept.txt"), b"kept").unwrap();

        try_run(
            &repo_root,
            false,
            &[src.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        assert!(repo.resolve_path("/src/kept.txt").unwrap().is_some());
        assert!(repo.resolve_path("/src/excluded").unwrap().is_none());
    }

    #[test]
    fn try_run_propagates_a_multi_segment_backupignore_rule_into_the_named_subdirectory_only() {
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let src = source_root.path().join("src");
        fs::create_dir(&src).unwrap();
        fs::write(src.join(".backupignore"), "log/*.log\n").unwrap();
        let log_dir = src.join("log");
        fs::create_dir(&log_dir).unwrap();
        fs::write(log_dir.join("a.log"), b"excluded").unwrap();
        fs::write(log_dir.join("a.txt"), b"kept").unwrap();
        let other_dir = src.join("other");
        fs::create_dir(&other_dir).unwrap();
        fs::write(
            other_dir.join("a.log"),
            b"kept - rule only applies inside log/",
        )
        .unwrap();

        try_run(
            &repo_root,
            false,
            &[src.display().to_string()],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        assert!(repo.resolve_path("/src/log/a.log").unwrap().is_none());
        assert!(repo.resolve_path("/src/log/a.txt").unwrap().is_some());
        assert!(repo.resolve_path("/src/other/a.log").unwrap().is_some());
    }

    #[test]
    fn try_run_skips_a_source_that_disappeared_with_a_warning_and_continues() {
        // A source that cannot be read at all (REQ-INGEST-004's "something that disappears
        // mid-run") - simulated here as a path that was simply never there, which fails the very
        // first `fs::symlink_metadata` call the same way a permission error or a mid-run deletion
        // would. Unlike a permission bit, this is reliable regardless of which user runs the
        // test suite (in particular, root - which this sandboxed environment always runs as -
        // bypasses ordinary file permission checks entirely, so a chmod-based test would not
        // actually exercise this path here).
        let (repo, repo_dir, source_root) = setup();
        drop(repo);
        let repo_root = repo_dir.path().join("repo");
        let missing = source_root.path().join("does-not-exist.txt");
        fs::write(source_root.path().join("ok.txt"), b"ok").unwrap();

        let message = try_run(
            &repo_root,
            false,
            &[
                missing.display().to_string(),
                source_root.path().join("ok.txt").display().to_string(),
            ],
            "/",
            None,
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed overall - only one item was unreadable")
        .message;
        assert!(message.contains("imported 1 file"));
        assert!(message.contains("1 warning"));

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        assert!(repo.resolve_path("/ok.txt").unwrap().is_some());
        assert!(repo.resolve_path("/does-not-exist.txt").unwrap().is_none());
    }

    #[test]
    fn try_run_accelerates_a_matching_file_via_reference_without_rereading_it() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        let store = store::ByteStore::new(db::data_dir(&repo_root), false);

        // Build a reference tree directly, with content that deliberately differs from what the
        // real source file holds below - REQ-INGEST-003 says a size/mtime match reuses the
        // reference's own content "without re-reading" the source, so if acceleration actually
        // happened, the reference's bytes (not the source's real, different bytes) end up stored.
        let (chunk_id, ranges) = crate::test_support::test_chunk(&repo, 3, &[1u8; 20]).unwrap();
        store.write(ranges[0].0, b"REF").unwrap();
        let reference_content_id = repo
            .find_or_create_content(3, &[2u8; 20], &[chunk_id])
            .unwrap();
        repo.settle_file(0, "a.txt", 1_650_000_000_000, reference_content_id)
            .unwrap();
        let reference_dir_id = repo.mkdir(0, "reference", 1_650_000_000_000).unwrap();
        repo.settle_file(
            reference_dir_id,
            "a.txt",
            1_650_000_000_000,
            reference_content_id,
        )
        .unwrap();
        let target_dir_id = repo.mkdir(0, "target", 1_650_000_000_000).unwrap();
        drop(repo);
        drop(store);

        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"NEW").unwrap();
        set_mtime(&file_path, 1_650_000_000_000);
        let _ = target_dir_id;

        try_run(
            &repo_root,
            false,
            &[file_path.display().to_string()],
            "/target",
            Some("/reference"),
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        let entry = repo.resolve_path("/target/a.txt").unwrap().unwrap();
        assert_eq!(
            entry.content_id,
            Some(reference_content_id),
            "a size/mtime match must link the reference's content id directly"
        );
    }

    #[test]
    fn a_reference_with_damaged_content_is_not_reused() {
        // DESIGN-INTEGRITY-003: a matching reference entry whose content is marked damaged must
        // not be linked; the source file is read again instead.
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        let store = store::ByteStore::new(db::data_dir(&repo_root), false);
        let (chunk_id, ranges) = crate::test_support::test_chunk(&repo, 3, &[1u8; 20]).unwrap();
        store.write(ranges[0].0, b"REF").unwrap();
        let reference_content_id = repo
            .find_or_create_content(3, &[2u8; 20], &[chunk_id])
            .unwrap();
        repo.settle_file(0, "a.txt", 1_650_000_000_000, reference_content_id)
            .unwrap();
        let reference_dir_id = repo.mkdir(0, "reference", 1_650_000_000_000).unwrap();
        repo.settle_file(
            reference_dir_id,
            "a.txt",
            1_650_000_000_000,
            reference_content_id,
        )
        .unwrap();
        repo.mkdir(0, "target", 1_650_000_000_000).unwrap();
        // The verification keeps the entries in the tree, so no placeholder content is needed.
        repo.record_damage(
            &[chunk_id],
            db::DamageCheck::Verification,
            1_660_000_000_000,
            reference_content_id,
        )
        .unwrap();
        drop(repo);
        drop(store);

        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"NEW").unwrap();
        set_mtime(&file_path, 1_650_000_000_000);

        try_run(
            &repo_root,
            false,
            &[file_path.display().to_string()],
            "/target",
            Some("/reference"),
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        let content_id = repo
            .resolve_path("/target/a.txt")
            .unwrap()
            .and_then(|entry| entry.content_id)
            .expect("the file was ingested");
        assert_ne!(content_id, reference_content_id);
        assert!(!repo.is_content_damaged(content_id).unwrap());
        let store = store::ByteStore::new(db::data_dir(&repo_root), true);
        let mut bytes = Vec::new();
        for (start, stop) in repo.resolve_extents(content_id).unwrap() {
            let mut buf = vec![0u8; (stop - start) as usize];
            store.read(start, &mut buf).unwrap();
            bytes.extend(buf);
        }
        assert_eq!(bytes, b"NEW");
    }

    #[test]
    fn try_run_reads_a_file_normally_when_reference_mtime_does_not_match() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        let (chunk_id, ranges) = crate::test_support::test_chunk(&repo, 3, &[1u8; 20]).unwrap();
        let store = store::ByteStore::new(db::data_dir(&repo_root), false);
        store.write(ranges[0].0, b"REF").unwrap();
        let reference_content_id = repo
            .find_or_create_content(3, &[2u8; 20], &[chunk_id])
            .unwrap();
        let reference_dir_id = repo.mkdir(0, "reference", 1_650_000_000_000).unwrap();
        repo.settle_file(
            reference_dir_id,
            "a.txt",
            1_650_000_000_000,
            reference_content_id,
        )
        .unwrap();
        drop(repo);
        drop(store);

        let file_path = source_root.path().join("a.txt");
        fs::write(&file_path, b"NEW").unwrap();
        // Deliberately not matching the reference's recorded mtime (1_650_000_000_000).
        set_mtime(&file_path, 1_651_000_000_000);

        try_run(
            &repo_root,
            false,
            &[file_path.display().to_string()],
            "/",
            Some("/reference"),
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect("must succeed");

        let repo = db::open_repository_read_only(&repo_root).unwrap();
        let entry = repo.resolve_path("/a.txt").unwrap().unwrap();
        assert_ne!(
            entry.content_id,
            Some(reference_content_id),
            "an mtime mismatch must fall back to actually reading the source"
        );
    }

    #[test]
    fn try_run_aborts_when_the_reference_barely_corresponds_to_the_sources() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        // A reference with entries that share almost nothing in common with the sources below.
        for i in 0..10 {
            repo.mkdir(0, &format!("unrelated-{i}"), 1_650_000_000_000)
                .unwrap();
        }
        drop(repo);

        fs::write(source_root.path().join("a.txt"), b"a").unwrap();

        let message = try_run(
            &repo_root,
            false,
            &[source_root.path().join("a.txt").display().to_string()],
            "/",
            Some("/"),
            false,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        )
        .expect_err("must fail - the reference does not correspond to the sources");
        assert!(message.contains("does not correspond closely enough"));
    }

    #[test]
    fn try_run_force_reference_bypasses_the_correspondence_check() {
        let (repo, repo_dir, source_root) = setup();
        let repo_root = repo_dir.path().join("repo");
        for i in 0..10 {
            repo.mkdir(0, &format!("unrelated-{i}"), 1_650_000_000_000)
                .unwrap();
        }
        drop(repo);

        fs::write(source_root.path().join("a.txt"), b"a").unwrap();

        let message = try_run(
            &repo_root,
            false,
            &[source_root.path().join("a.txt").display().to_string()],
            "/",
            Some("/"),
            true,
            default_ram_budget(),
            &no_stop(),
            &Mutex::new(None),
        );
        assert!(
            message.is_ok(),
            "must succeed once --force-reference bypasses the check: {message:?}"
        );
    }
}
