//! DESIGN-MOUNT-006's background chunking/hashing/store-write pool in
//! `docs/design/mount-write-path.md`: a small, fixed set of worker threads, separate from the
//! FUSE/WinFSP dispatch pool, that runs [`crate::settle::settle`] on a generation
//! [`PendingFiles::release`](crate::pending_files::PendingFiles::release) hands off. `submit`
//! never blocks on the job itself finishing - the point of a separate pool at all.
//!
//! What happens when a job actually fails is not this module's concern - a caller-supplied
//! `on_failure` hook is the only seam for that, kept deliberately generic here; DESIGN-MOUNT-009's
//! actual log-file/read-only-degradation behavior lives in `crate::failure_log`, wired to this
//! hook by `crate::dedup_fs::DedupFs`.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;

use crate::content_reader::MissingDataPolicy;
use crate::pending_files::{ChainTarget, GenerationSlot};

/// One generation ready to be committed - DESIGN-MOUNT-013's hand-off from `release()`.
/// `parent_id`/`name` are a best-effort snapshot from whenever this job was submitted, never
/// consulted for the commit itself (which re-resolves its actual target fresh, by id -
/// DESIGN-MOUNT-015's fix, `GenerationSlot::resolve_or_defer`) - only for a failure-log message,
/// where slightly-stale-or-absent information is an acceptable, purely cosmetic cost.
pub struct SettleJob {
    pub parent_id: i64,
    pub name: String,
    pub time_millis: i64,
    pub generation: Arc<GenerationSlot>,
}

/// Why a [`SettleJob`] did not end in [`GenerationSlot::mark_settled`].
#[derive(Debug)]
pub enum JobError {
    /// Failed while chunking/hashing/writing the content itself.
    Settle(crate::settle::SettleError),
    /// The content settled successfully, but committing it into the tree
    /// ([`db::Repository::settle_pending_write`]) failed - the generation is left as-is, still
    /// readable this session (DESIGN-MOUNT-007) but never marked settled, since nothing
    /// committed under its own tree entry.
    Commit(db::Error),
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobError::Settle(err) => write!(f, "{err}"),
            JobError::Commit(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for JobError {}

impl JobError {
    /// Whether this failure's underlying cause would just as certainly doom every other queued
    /// or future job, not only this one - DESIGN-MOUNT-009's systemic/isolated split
    /// (`docs/design/mount-write-path.md`). True for either of [`Self::write_degrades_session`]
    /// or [`Self::systemic_db_error`]; this project's own typed logic errors, tied to this one
    /// settle attempt's specific file/parent/name, are isolated instead.
    pub fn is_systemic(&self) -> bool {
        self.write_degrades_session() || self.systemic_db_error().is_some()
    }

    /// Whether this failure degrades the whole session's future write-intent opens to read-only
    /// (DESIGN-MOUNT-009) - true for an I/O failure reading the write cache or writing
    /// `crates/store` (e.g. storage full); both are this project's own local, persistent state,
    /// not external input, so either failing is equally a backend problem. Deliberately narrower
    /// than [`Self::is_systemic`]: such a failure leaves the metadata connection - and therefore
    /// every read - unaffected, so read-only degradation is an accurate signal here. A systemic
    /// `db::Error` ([`Self::systemic_db_error`]) does not set this, since it is not that shape of
    /// failure at all.
    ///
    /// A write session that stopped writing after a failed group (DESIGN-DURABILITY-006 in
    /// `docs/design/durable-group-commit.md`) degrades writes the same way: every later change
    /// fails, while reads keep working.
    pub fn write_degrades_session(&self) -> bool {
        match self {
            JobError::Settle(
                crate::settle::SettleError::Read(_) | crate::settle::SettleError::Write(_),
            ) => true,
            JobError::Settle(crate::settle::SettleError::Db(err)) | JobError::Commit(err) => {
                stops_writes(err)
            }
        }
    }

    /// The underlying [`db::Error`], if this failure is a database error not specific to this job
    /// (`is_systemic_db_error`) - e.g. a poisoned connection mutex, which stays poisoned forever.
    /// Unlike [`Self::write_degrades_session`], this can affect every future call through that
    /// connection, reads included, not just writes - so it is not the read-only-degradation case;
    /// DESIGN-MOUNT-009's actual response is a one-time
    /// [`crate::failure_log::FailureLog::report_database_error_once`] instead, not a flag that
    /// would make future write-intent opens the only ones refused.
    pub fn systemic_db_error(&self) -> Option<&db::Error> {
        let err = match self {
            JobError::Settle(crate::settle::SettleError::Db(err)) | JobError::Commit(err) => err,
            JobError::Settle(
                crate::settle::SettleError::Read(_) | crate::settle::SettleError::Write(_),
            ) => return None,
        };
        is_systemic_db_error(err).then_some(err)
    }
}

/// Whether `err` is a database error not specific to one call: a poisoned connection mutex,
/// which fails every future call through the connection, or an I/O, SQLite, or migration error,
/// which may. Read and write calls alike can be affected.
/// Shared with [`crate::dedup_fs`]'s synchronous FUSE calls, which hit the same connection through
/// the same `db::Error` variants (DESIGN-MOUNT-009).
pub(crate) fn is_systemic_db_error(err: &db::Error) -> bool {
    matches!(
        err,
        db::Error::Io(_)
            | db::Error::Sqlite(_)
            | db::Error::WalUnavailable(_)
            | db::Error::Migration(_)
            // A poisoned connection mutex (an earlier panic while holding it) stays poisoned
            // forever, dooming every future access through this same `db::Repository` - not
            // specific to this one settle attempt.
            | db::Error::Poisoned
    )
}

/// Whether `err` means the write session stopped writing because a group could not be made
/// durable (DESIGN-DURABILITY-006). Every later change fails; reads are unaffected.
pub(crate) fn stops_writes(err: &db::Error) -> bool {
    matches!(
        err,
        db::Error::GroupSyncFailed(_) | db::Error::WriteSessionFailed(_) | db::Error::GroupLost
    )
}

/// See [`JobPool::new`]'s `on_failure` parameter.
type FailureHook = Box<dyn Fn(&SettleJob, JobError) + Send + Sync>;

/// Shared, read-only state every worker thread needs - `Arc`-shared (not just borrowed) so a
/// deferred commit ([`GenerationSlot::resolve_or_defer`]'s queued case) can carry it along to
/// wherever it actually runs, possibly a different worker thread than the one that first tried.
struct Context {
    repo: Arc<db::Repository>,
    store: Arc<store::ByteStore>,
    cdc_target_size_bits: u32,
    read_policy: MissingDataPolicy,
    on_failure: FailureHook,
}

/// DESIGN-MOUNT-006's background pool. Dropping it waits for every already-submitted job to
/// finish - an unmount's own "flush" needs that, and DESIGN-MOUNT-008 already scopes the
/// single-writer slot to the whole mount session, background jobs included.
pub struct JobPool {
    sender: Option<mpsc::Sender<SettleJob>>,
    workers: Vec<thread::JoinHandle<()>>,
    /// DESIGN-MOUNT-006's `bytesInPersistQueue` backpressure signal: every byte belonging to a
    /// generation that has been handed off to this pool and is not yet fully settled, whether
    /// still resident in memory or spilled to disk. Incremented by a generation's full size at
    /// `submit`, decremented per chunk as `settle::settle`'s `on_chunk_settled` reports each one
    /// finishing - not in one step only once the whole job completes.
    bytes_in_persist_queue: Arc<AtomicU64>,
}

impl JobPool {
    /// Spawns `worker_count.max(1)` worker threads sharing `repo`/`store`. `on_failure` is called
    /// from whichever worker thread hit the failure, for a job that did not end in
    /// `mark_settled` - see [`JobError`].
    pub fn new(
        worker_count: usize,
        repo: Arc<db::Repository>,
        store: Arc<store::ByteStore>,
        cdc_target_size_bits: u32,
        read_policy: MissingDataPolicy,
        on_failure: impl Fn(&SettleJob, JobError) + Send + Sync + 'static,
    ) -> Self {
        let (sender, receiver) = mpsc::channel::<SettleJob>();
        let receiver = Arc::new(Mutex::new(receiver));
        let context = Arc::new(Context {
            repo,
            store,
            cdc_target_size_bits,
            read_policy,
            on_failure: Box::new(on_failure),
        });
        let bytes_in_persist_queue = Arc::new(AtomicU64::new(0));

        let workers = (0..worker_count.max(1))
            .map(|_| {
                let receiver = Arc::clone(&receiver);
                let context = Arc::clone(&context);
                let queue = Arc::clone(&bytes_in_persist_queue);
                thread::Builder::new()
                    .stack_size(crate::ram_budget::RUST_THREAD_STACK_RESERVE_BYTES as usize)
                    .spawn(move || worker_loop(&receiver, &context, &queue))
                    .expect("spawning a settle worker thread must succeed")
            })
            .collect();

        Self {
            sender: Some(sender),
            workers,
            bytes_in_persist_queue,
        }
    }

    /// Hands `job` off to the pool - returns immediately, never waiting for the job itself to
    /// finish (DESIGN-MOUNT-006).
    pub fn submit(&self, job: SettleJob) {
        self.bytes_in_persist_queue
            .fetch_add(job.generation.size(), Ordering::AcqRel);
        self.sender
            .as_ref()
            .expect("only cleared in Drop, after which submit can no longer be called")
            .send(job)
            .expect("worker threads only exit once every sender is dropped, including this one");
    }

    /// DESIGN-MOUNT-006's `bytesInPersistQueue` backpressure signal - the total bytes belonging to
    /// generations released and awaiting or undergoing settling right now, whether resident in
    /// memory or spilled to disk. Consulted by `DedupFs::write` via
    /// [`crate::backpressure::write_backpressure_delay`].
    pub fn bytes_in_persist_queue(&self) -> u64 {
        self.bytes_in_persist_queue.load(Ordering::Acquire)
    }
}

impl Drop for JobPool {
    fn drop(&mut self) {
        // Dropping the sender closes the channel, so each worker's `recv()` returns `Err` once
        // every already-queued job has been delivered - only then do the joins below return.
        self.sender = None;
        for worker in std::mem::take(&mut self.workers) {
            let _ = worker.join();
        }
    }
}

fn worker_loop(
    receiver: &Mutex<mpsc::Receiver<SettleJob>>,
    context: &Arc<Context>,
    bytes_in_persist_queue: &AtomicU64,
) {
    loop {
        let job = {
            let receiver = receiver.lock().expect("not poisoned");
            receiver.recv()
        };
        let Ok(job) = job else {
            return;
        };
        run_job(context, job, bytes_in_persist_queue);
    }
}

/// Chunks, hashes, and writes `job`'s generation's content, then resolves what committing it
/// should target and either commits it right away or defers that to whichever thread eventually
/// resolves it ([`GenerationSlot::resolve_or_defer`], DESIGN-MOUNT-015's fix).
fn run_job(context: &Arc<Context>, job: SettleJob, bytes_in_persist_queue: &AtomicU64) {
    let repo = context.repo.as_ref();
    let store = context.store.as_ref();
    let size = job.generation.size();

    let resolve_content = |content_id: i64, position: u64, len: u32| {
        crate::content_reader::read_content(
            repo,
            store,
            content_id,
            position,
            len,
            &context.read_policy,
        )
        .map_err(|errno| io::Error::from_raw_os_error(errno.0))
    };
    let read = |position: u64, len: u32| job.generation.read(position, len, &resolve_content);
    // DESIGN-MOUNT-006: drains bytesInPersistQueue as soon as each chunk finishes (persisted, or
    // found already deduplicated) - not only once this whole job completes - so a large file's
    // contribution to the backlog shrinks incrementally as it is worked through.
    let on_chunk_settled = |chunk_len: u64| {
        bytes_in_persist_queue.fetch_sub(chunk_len, Ordering::AcqRel);
    };

    match crate::settle::settle(
        repo,
        store,
        context.cdc_target_size_bits,
        size,
        read,
        on_chunk_settled,
    ) {
        Ok(content_id) => {
            let SettleJob {
                parent_id,
                name,
                time_millis,
                generation,
            } = job;
            let collapsible_placeholder_id = generation.collapsible_placeholder_id();
            let commit_context = Arc::clone(context);
            let commit_generation = Arc::clone(&generation);
            generation.resolve_or_defer(Box::new(move |target| {
                commit(
                    &commit_context,
                    &commit_generation,
                    content_id,
                    size,
                    time_millis,
                    collapsible_placeholder_id,
                    parent_id,
                    &name,
                    target,
                );
            }));
        }
        Err(err) => (context.on_failure)(&job, JobError::Settle(err)),
    }
}

/// Actually commits (or abandons) a generation's already-settled content, once `target` is known -
/// the part of a settle job [`GenerationSlot::resolve_or_defer`] may defer, so it never needs to
/// redo the possibly-expensive chunking/hashing/writing step above it just to retry.
#[allow(clippy::too_many_arguments)]
fn commit(
    context: &Context,
    generation: &Arc<GenerationSlot>,
    content_id: i64,
    size: u64,
    time_millis: i64,
    collapsible_placeholder_id: Option<i64>,
    parent_id: i64,
    name: &str,
    target: ChainTarget,
) {
    let base_row_id = match target {
        ChainTarget::RowId(id) => id,
        // The chain this generation is built on top of has nothing left to replace either -
        // propagates the same abandonment DESIGN-MOUNT-015's fix already gives a first generation
        // whose own base row was deleted out from under it.
        ChainTarget::Abandoned => {
            generation.mark_abandoned();
            return;
        }
    };
    match context.repo.settle_pending_write(
        base_row_id,
        time_millis,
        content_id,
        collapsible_placeholder_id,
    ) {
        Ok(db::SettleOutcome::Committed(row_id)) => {
            generation.mark_settled(content_id, size, row_id)
        }
        Ok(db::SettleOutcome::Abandoned { .. }) => generation.mark_abandoned(),
        Err(err) => {
            let job = SettleJob {
                parent_id,
                name: name.to_string(),
                time_millis,
                generation: Arc::clone(generation),
            };
            (context.on_failure)(&job, JobError::Commit(err));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pending_files::{NewGeneration, PendingFiles};
    use crate::write_cache::MemoryBudget;

    #[test]
    fn an_io_failure_is_systemic_regardless_of_which_stage_it_came_from() {
        assert!(
            JobError::Settle(crate::settle::SettleError::Write(io::Error::other(
                "disk full"
            )))
            .is_systemic()
        );
        assert!(
            JobError::Settle(crate::settle::SettleError::Db(db::Error::Io(
                io::Error::other("disk full")
            )))
            .is_systemic()
        );
        assert!(JobError::Commit(db::Error::Io(io::Error::other("disk full"))).is_systemic());
    }

    #[test]
    fn a_stopped_write_session_degrades_writes_but_keeps_the_connection() {
        let failures = [
            JobError::Commit(db::Error::WriteSessionFailed("device gone".to_string())),
            JobError::Settle(crate::settle::SettleError::Db(db::Error::GroupLost)),
            JobError::Commit(db::Error::GroupSyncFailed(io::Error::other("device gone"))),
        ];
        for failure in failures {
            assert!(failure.is_systemic(), "{failure}");
            assert!(failure.write_degrades_session(), "{failure}");
            assert!(failure.systemic_db_error().is_none(), "{failure}");
        }
    }

    #[test]
    fn a_typed_logic_error_tied_to_one_settle_attempt_is_isolated() {
        assert!(
            !JobError::Settle(crate::settle::SettleError::Db(db::Error::NoSuchEntry(1)))
                .is_systemic()
        );
        assert!(!JobError::Commit(db::Error::WrongKind(1)).is_systemic());
        assert!(
            !JobError::Commit(db::Error::EntryAlreadyExists {
                parent_id: 1,
                name: "a".to_string(),
            })
            .is_systemic()
        );
    }

    fn repo_and_store() -> (
        Arc<db::Repository>,
        tempfile::TempDir,
        Arc<store::ByteStore>,
        tempfile::TempDir,
    ) {
        let repo_dir = tempfile::tempdir().unwrap();
        let repo_root = repo_dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(12, 1_700_000_000_000),
        )
        .unwrap();
        let repo = Arc::new(db::open_repository(&repo_root).unwrap());
        let store_dir = tempfile::tempdir().unwrap();
        let store = Arc::new(store::ByteStore::new(store_dir.path(), false));
        (repo, repo_dir, store, store_dir)
    }

    /// Writes `data` as a brand new generation for `file_id` and releases it - the same sequence
    /// `dedup_fs.rs`'s eventual `create`/`write`/`release` will drive, minus the FUSE plumbing.
    fn write_and_release(
        registry: &PendingFiles,
        file_id: i64,
        data: &[u8],
        budget: &Arc<MemoryBudget>,
        temp_dir: &std::path::Path,
    ) -> Arc<GenerationSlot> {
        registry.open(file_id);
        registry
            .write(
                file_id,
                0,
                data,
                NewGeneration {
                    budget,
                    temp_dir,
                    base_content_id: None,
                    base_size: 0,
                },
            )
            .unwrap();
        registry.release(file_id).unwrap()
    }

    #[test]
    fn a_submitted_job_settles_and_commits_a_tree_entry() {
        let (repo, _rd, store, _sd) = repo_and_store();
        // An ordinary pre-existing file's first write this session.
        let old_content = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        let base_id = repo
            .settle_file(0, "hello.txt", 1_700_000_000_000, old_content)
            .unwrap();

        let registry = PendingFiles::new();
        let budget = Arc::new(MemoryBudget::new(1000));
        let temp_dir = tempfile::tempdir().unwrap();
        let generation =
            write_and_release(&registry, base_id, b"hello world", &budget, temp_dir.path());

        let failures: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let failures_for_hook = Arc::clone(&failures);
        let pool = JobPool::new(
            1,
            Arc::clone(&repo),
            Arc::clone(&store),
            12,
            MissingDataPolicy::Fail,
            move |_job, err| failures_for_hook.lock().unwrap().push(err.to_string()),
        );
        pool.submit(SettleJob {
            parent_id: 0,
            name: "hello.txt".to_string(),
            time_millis: 1_700_000_000_100,
            generation,
        });
        drop(pool); // Drop joins every worker, so the job has finished once this returns.

        assert!(failures.lock().unwrap().is_empty());
        let entry = repo.resolve_path("/hello.txt").unwrap().unwrap();
        assert_ne!(
            entry.id, base_id,
            "an overwrite is a new history entry, not an in-place update"
        );
        assert_eq!(entry.size, 11);
    }

    #[test]
    fn a_job_whose_target_was_deleted_before_it_ran_does_not_resurrect_it() {
        let (repo, _rd, store, _sd) = repo_and_store();
        let old_content = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        let base_id = repo
            .settle_file(0, "a.txt", 1_700_000_000_000, old_content)
            .unwrap();

        let registry = PendingFiles::new();
        let budget = Arc::new(MemoryBudget::new(1000));
        let temp_dir = tempfile::tempdir().unwrap();
        let generation =
            write_and_release(&registry, base_id, b"hello world", &budget, temp_dir.path());

        // The exact race DESIGN-MOUNT-015's own "Fixed" section describes: a client deletes the
        // file while its own just-finished write is still waiting to be committed.
        repo.unlink_file(base_id, 1_700_000_000_050).unwrap();

        let failures: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let failures_for_hook = Arc::clone(&failures);
        let pool = JobPool::new(
            1,
            Arc::clone(&repo),
            Arc::clone(&store),
            12,
            MissingDataPolicy::Fail,
            move |_job, err| failures_for_hook.lock().unwrap().push(err.to_string()),
        );
        pool.submit(SettleJob {
            parent_id: 0,
            name: "a.txt".to_string(),
            time_millis: 1_700_000_000_100,
            generation,
        });
        drop(pool);

        assert!(
            failures.lock().unwrap().is_empty(),
            "an abandoned write is an expected outcome of the race, not a failure"
        );
        assert!(
            repo.resolve_path("/a.txt").unwrap().is_none(),
            "the file must not resurrect under its old name"
        );
    }

    #[test]
    fn a_chained_generations_job_is_also_abandoned_once_its_predecessor_is() {
        let (repo, _rd, store, _sd) = repo_and_store();
        let old_content = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        let base_id = repo
            .settle_file(0, "a.txt", 1_700_000_000_000, old_content)
            .unwrap();

        let registry = PendingFiles::new();
        let budget = Arc::new(MemoryBudget::new(1000));
        let temp_dir = tempfile::tempdir().unwrap();

        // Two generations for the same file, both still in flight - the second chained on top of
        // the first (DESIGN-MOUNT-013), neither settled yet.
        registry.open(base_id);
        registry
            .write(
                base_id,
                0,
                b"one",
                NewGeneration {
                    budget: &budget,
                    temp_dir: temp_dir.path(),
                    base_content_id: Some(old_content),
                    base_size: 0,
                },
            )
            .unwrap();
        let first = registry.release(base_id).unwrap();

        registry.open(base_id);
        registry
            .write(
                base_id,
                0,
                b"two",
                NewGeneration {
                    budget: &budget,
                    temp_dir: temp_dir.path(),
                    base_content_id: None,
                    base_size: 3,
                },
            )
            .unwrap();
        let second = registry.release(base_id).unwrap();

        // The file is deleted while both are still in flight.
        repo.unlink_file(base_id, 1_700_000_000_050).unwrap();

        let failures: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let failures_for_hook = Arc::clone(&failures);
        let pool = JobPool::new(
            1,
            Arc::clone(&repo),
            Arc::clone(&store),
            12,
            MissingDataPolicy::Fail,
            move |_job, err| failures_for_hook.lock().unwrap().push(err.to_string()),
        );
        pool.submit(SettleJob {
            parent_id: 0,
            name: "a.txt".to_string(),
            time_millis: 1_700_000_000_100,
            generation: first,
        });
        pool.submit(SettleJob {
            parent_id: 0,
            name: "a.txt".to_string(),
            time_millis: 1_700_000_000_200,
            generation: second,
        });
        drop(pool);

        assert!(
            failures.lock().unwrap().is_empty(),
            "an abandoned write is an expected outcome of the race, not a failure"
        );
        assert!(
            repo.resolve_path("/a.txt").unwrap().is_none(),
            "the file must not resurrect under its old name, however many generations deep"
        );
    }

    #[test]
    fn a_job_for_a_freshly_created_files_first_write_collapses_the_placeholder() {
        let (repo, _rd, store, _sd) = repo_and_store();
        // Mirrors DedupFs::create's own direct settle_file call for the canonical empty content.
        let empty_content_id = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        let placeholder_id = repo
            .settle_file(0, "a.txt", 1_700_000_000_000, empty_content_id)
            .unwrap();

        let registry = PendingFiles::new();
        let budget = Arc::new(MemoryBudget::new(1000));
        let temp_dir = tempfile::tempdir().unwrap();
        registry.open_freshly_created(placeholder_id);
        registry
            .write(
                placeholder_id,
                0,
                b"hello world",
                NewGeneration {
                    budget: &budget,
                    temp_dir: temp_dir.path(),
                    base_content_id: None,
                    base_size: 0,
                },
            )
            .unwrap();
        let generation = registry.release(placeholder_id).unwrap();
        assert_eq!(
            generation.collapsible_placeholder_id(),
            Some(placeholder_id)
        );

        let failures: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let failures_for_hook = Arc::clone(&failures);
        let pool = JobPool::new(
            1,
            Arc::clone(&repo),
            Arc::clone(&store),
            12,
            MissingDataPolicy::Fail,
            move |_job, err| failures_for_hook.lock().unwrap().push(err.to_string()),
        );
        pool.submit(SettleJob {
            parent_id: 0,
            name: "a.txt".to_string(),
            time_millis: 1_700_000_000_001,
            generation,
        });
        drop(pool);

        assert!(failures.lock().unwrap().is_empty());
        let entry = repo.resolve_path("/a.txt").unwrap().unwrap();
        assert_ne!(entry.id, placeholder_id);
        assert_eq!(entry.size, 11);
    }

    #[test]
    fn a_commit_failure_is_reported_and_leaves_the_generation_unsettled() {
        let (repo, _rd, store, _sd) = repo_and_store();
        let old_content = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        let base_id = repo
            .settle_file(0, "x.txt", 1_700_000_000_000, old_content)
            .unwrap();

        let registry = PendingFiles::new();
        let budget = Arc::new(MemoryBudget::new(1000));
        let temp_dir = tempfile::tempdir().unwrap();
        let generation = write_and_release(&registry, base_id, b"x", &budget, temp_dir.path());

        let failures: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let failures_for_hook = Arc::clone(&failures);
        let context = Context {
            repo: Arc::clone(&repo),
            store: Arc::clone(&store),
            cdc_target_size_bits: 12,
            read_policy: MissingDataPolicy::Fail,
            on_failure: Box::new(move |_job: &SettleJob, err: JobError| {
                failures_for_hook.lock().unwrap().push(err.to_string());
            }),
        };

        // A content_id that was never actually created - violates tree_entries' own foreign key
        // on contents(id) (open_repository turns foreign_keys on), forcing a genuine commit-stage
        // failure to test against, distinct from an ordinary abandonment.
        commit(
            &context,
            &generation,
            999_999,
            1,
            1_700_000_000_100,
            None,
            0,
            "x.txt",
            ChainTarget::RowId(base_id),
        );

        assert_eq!(failures.lock().unwrap().len(), 1);
        // Never committed - still readable this session (DESIGN-MOUNT-007), not settled.
        let data = generation
            .read(0, 1, &|_, _, _| {
                panic!("no committed content exists to fall back to")
            })
            .unwrap();
        assert_eq!(data, b"x");
    }

    #[test]
    fn a_settled_generation_is_no_longer_spilled() {
        let (repo, _rd, store, _sd) = repo_and_store();
        let old_content = repo.find_or_create_content(0, &[0xEE; 20], &[]).unwrap();
        let base_id = repo
            .settle_file(0, "x.txt", 1_700_000_000_000, old_content)
            .unwrap();

        let registry = PendingFiles::new();
        // A zero budget forces an immediate spill to disk on the very first write.
        let budget = Arc::new(MemoryBudget::new(0));
        let temp_dir = tempfile::tempdir().unwrap();
        let generation = write_and_release(&registry, base_id, b"x", &budget, temp_dir.path());
        assert_eq!(generation.spilled_bytes(), 1);

        let pool = JobPool::new(
            1,
            Arc::clone(&repo),
            Arc::clone(&store),
            12,
            MissingDataPolicy::Fail,
            |_, _| {},
        );
        pool.submit(SettleJob {
            parent_id: 0,
            name: "x.txt".to_string(),
            time_millis: 1_700_000_000_100,
            generation: Arc::clone(&generation),
        });
        drop(pool);

        // Settled: no longer spilled anywhere - the generation's own accounting already reflects
        // it once mark_settled runs.
        assert_eq!(generation.spilled_bytes(), 0);
    }
}
