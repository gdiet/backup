//! Ends the groups of a write session (DESIGN-DURABILITY-002 in
//! `docs/design/durable-group-commit.md`): a background thread ends the open group once it reaches
//! a bound, and [`GroupCommitter::finish`] ends the last one when the session ends.

use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// Makes every chunk byte written so far durable - `store::ByteStore::sync` in a real session.
pub(crate) type SyncFn = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;

/// How often the thread checks whether the open group is due. Short against every bound of
/// `db::GroupBounds::DEFAULT`, and a check costs one uncontended lock.
const CHECK_INTERVAL: Duration = Duration::from_millis(250);

/// Called by the thread with its first failure, as soon as it happens. The session's end reports
/// the same failure again through [`GroupCommitter::finish`].
pub(crate) type FailureHook = Box<dyn Fn(&db::Error) + Send>;

/// The running group committer of one write session.
pub(crate) struct GroupCommitter {
    repo: Arc<db::Repository>,
    sync: SyncFn,
    stop: Arc<(Mutex<bool>, Condvar)>,
    thread: JoinHandle<Result<(), db::Error>>,
}

impl GroupCommitter {
    /// Switches `repo` to commit in groups and starts the thread that ends them by `bounds`.
    pub(crate) fn start(
        repo: Arc<db::Repository>,
        sync: SyncFn,
        bounds: db::GroupBounds,
    ) -> Result<GroupCommitter, db::Error> {
        Self::start_with_failure_hook(repo, sync, bounds, Box::new(|_| {}))
    }

    /// Like [`Self::start`], and calls `on_failure` with the thread's first failure.
    pub(crate) fn start_with_failure_hook(
        repo: Arc<db::Repository>,
        sync: SyncFn,
        bounds: db::GroupBounds,
        on_failure: FailureHook,
    ) -> Result<GroupCommitter, db::Error> {
        repo.begin_groups()?;
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let thread = {
            let repo = Arc::clone(&repo);
            let sync = Arc::clone(&sync);
            let stop = Arc::clone(&stop);
            std::thread::Builder::new()
                .name("group-commit".to_string())
                .spawn(move || {
                    let result = run(&repo, &sync, &stop, &bounds);
                    if let Err(err) = &result {
                        on_failure(err);
                    }
                    result
                })
                .expect("spawning the group commit thread must succeed")
        };
        Ok(GroupCommitter {
            repo,
            sync,
            stop,
            thread,
        })
    }

    /// Stops the thread, then ends the last group. Returns the first failure: the thread's, or
    /// that of the last group end.
    pub(crate) fn finish(self) -> Result<(), db::Error> {
        {
            let (stopped, condvar) = &*self.stop;
            *stopped.lock().map_err(|_| db::Error::Poisoned)? = true;
            condvar.notify_all();
        }
        // Joining waits for a group end the thread is running, so the final one below never
        // overlaps it.
        match self.thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(panic) => std::panic::resume_unwind(panic),
        }
        self.repo.end_group(|| (self.sync)())
    }
}

/// The loop of the group commit thread: until stopped, ends the open group whenever it is due.
/// Stops at the first failure, which the session then reports.
fn run(
    repo: &db::Repository,
    sync: &SyncFn,
    stop: &(Mutex<bool>, Condvar),
    bounds: &db::GroupBounds,
) -> Result<(), db::Error> {
    let (stopped, condvar) = stop;
    let mut guard = stopped.lock().map_err(|_| db::Error::Poisoned)?;
    loop {
        if *guard {
            return Ok(());
        }
        guard = condvar
            .wait_timeout(guard, CHECK_INTERVAL)
            .map_err(|_| db::Error::Poisoned)?
            .0;
        if *guard {
            return Ok(());
        }
        // The stop flag is not held during a group end, so `finish` can set it meanwhile.
        drop(guard);
        if repo.group_due(std::time::Instant::now(), bounds)? {
            repo.end_group(|| sync())?;
        }
        guard = stopped.lock().map_err(|_| db::Error::Poisoned)?;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use super::*;

    fn repo() -> (tempfile::TempDir, std::path::PathBuf, Arc<db::Repository>) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(12, 1_700_000_000_000),
        )
        .unwrap();
        let repo = db::open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        (dir, repo_root, Arc::new(repo))
    }

    /// Whether a freshly opened repository, which sees only committed changes, has `/name`.
    fn committed(repo_root: &std::path::Path, name: &str) -> bool {
        db::open_repository_read_only(repo_root)
            .unwrap()
            .resolve_path(&format!("/{name}"))
            .unwrap()
            .is_some()
    }

    fn counting_sync() -> (SyncFn, Arc<AtomicUsize>) {
        let count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&count);
        let sync: SyncFn = Arc::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        (sync, count)
    }

    fn idle_bounds(max_idle: Duration) -> db::GroupBounds {
        db::GroupBounds {
            max_idle,
            ..db::GroupBounds::DEFAULT
        }
    }

    #[test]
    fn an_idle_group_is_ended_by_the_thread() {
        let (_dir, repo_root, repo) = repo();
        let (sync, count) = counting_sync();
        let committer = GroupCommitter::start(
            Arc::clone(&repo),
            sync,
            idle_bounds(Duration::from_millis(50)),
        )
        .unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !committed(&repo_root, "a") {
            assert!(Instant::now() < deadline, "the idle group was not ended");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
        committer.finish().unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1, "nothing left to end");
    }

    #[test]
    fn finish_ends_the_open_group() {
        let (_dir, repo_root, repo) = repo();
        let (sync, count) = counting_sync();
        let committer =
            GroupCommitter::start(Arc::clone(&repo), sync, db::GroupBounds::DEFAULT).unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        assert!(!committed(&repo_root, "a"));
        committer.finish().unwrap();
        assert!(committed(&repo_root, "a"));
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn finish_waits_for_a_running_group_end() {
        let (_dir, repo_root, repo) = repo();
        let started = Arc::new((Mutex::new(false), Condvar::new()));
        let signal = Arc::clone(&started);
        let sync: SyncFn = Arc::new(move || {
            let (flag, condvar) = &*signal;
            let first = !std::mem::replace(&mut *flag.lock().unwrap(), true);
            condvar.notify_all();
            if first {
                std::thread::sleep(Duration::from_millis(300));
            }
            Ok(())
        });
        let committer = GroupCommitter::start(
            Arc::clone(&repo),
            sync,
            idle_bounds(Duration::from_millis(10)),
        )
        .unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        {
            let (flag, condvar) = &*started;
            let guard = flag.lock().unwrap();
            let (_guard, timeout) = condvar
                .wait_timeout_while(guard, Duration::from_secs(2), |started| !*started)
                .unwrap();
            assert!(!timeout.timed_out(), "the thread never started a group end");
        }
        repo.mkdir(0, "b", 1).unwrap();
        committer.finish().unwrap();
        assert!(committed(&repo_root, "a"));
        assert!(committed(&repo_root, "b"));
    }

    #[test]
    fn a_failure_of_the_thread_is_reported_at_once() {
        let (_dir, _repo_root, repo) = repo();
        let sync: SyncFn = Arc::new(|| Err(io::Error::other("device gone")));
        let (reported_tx, reported_rx) = std::sync::mpsc::channel();
        let committer = GroupCommitter::start_with_failure_hook(
            Arc::clone(&repo),
            sync,
            idle_bounds(Duration::from_millis(10)),
            Box::new(move |err: &db::Error| reported_tx.send(err.to_string()).unwrap()),
        )
        .unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        let reported = reported_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the failure was not reported before finish");
        assert!(reported.contains("device gone"), "got: {reported}");
        assert!(committer.finish().is_err());
    }

    #[test]
    fn a_failed_sync_is_returned_by_finish() {
        let (_dir, _repo_root, repo) = repo();
        let sync: SyncFn = Arc::new(|| Err(io::Error::other("device gone")));
        let committer = GroupCommitter::start(
            Arc::clone(&repo),
            sync,
            idle_bounds(Duration::from_millis(10)),
        )
        .unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        let err = committer.finish().unwrap_err();
        assert!(matches!(err, db::Error::GroupSyncFailed(_)), "got: {err:?}");
    }
}
