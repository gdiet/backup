//! Ends the groups of a write session (DESIGN-DURABILITY-002 in
//! `docs/design/durable-group-commit.md`): a background thread ends the open group once it reaches
//! a bound, and [`GroupCommitter::finish`] ends the last one and with it the session
//! (DESIGN-DURABILITY-005).

use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

/// Makes every chunk byte written so far durable - `store::ByteStore::sync` in a real session.
pub(crate) type SyncFn = Arc<dyn Fn() -> io::Result<()> + Send + Sync>;

/// How often the thread checks whether the open group is due. Short against every bound of
/// `db::GroupBounds::DEFAULT`, and a check costs one uncontended lock.
const CHECK_INTERVAL: Duration = Duration::from_millis(250);

/// Called with the session's first failure, as soon as it happens: by the thread when a group end
/// fails, or by [`GroupCommitter::finish`] when the last group end fails. `finish` also returns the
/// failure.
pub(crate) type FailureHook = Box<dyn Fn(&db::Error) + Send + Sync>;

/// The running group committer of one write session.
///
/// Dropping it without [`Self::finish`], for example on an early return, stops the thread and
/// commits nothing more. The open group is then rolled back when the repository closes.
pub(crate) struct GroupCommitter {
    repo: Arc<db::Repository>,
    sync: SyncFn,
    stop: Arc<(Mutex<bool>, Condvar)>,
    /// `None` once the thread was stopped and joined.
    thread: Option<JoinHandle<Result<(), db::Error>>>,
    on_failure: Arc<dyn Fn(&db::Error) + Send + Sync>,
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

    /// Like [`Self::start`], and calls `on_failure` with the session's first failure.
    pub(crate) fn start_with_failure_hook(
        repo: Arc<db::Repository>,
        sync: SyncFn,
        bounds: db::GroupBounds,
        on_failure: FailureHook,
    ) -> Result<GroupCommitter, db::Error> {
        repo.begin_groups()?;
        let on_failure: Arc<dyn Fn(&db::Error) + Send + Sync> = Arc::from(on_failure);
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let thread = {
            let repo = Arc::clone(&repo);
            let sync = Arc::clone(&sync);
            let stop = Arc::clone(&stop);
            let on_failure = Arc::clone(&on_failure);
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
            thread: Some(thread),
            on_failure,
        })
    }

    /// Stops the thread, then ends the last group and the session, which clears the "write session
    /// open" flag. Returns the first failure: the thread's, or that of the last group end.
    pub(crate) fn finish(mut self) -> Result<(), db::Error> {
        // Joining waits for a group end the thread is running, so the final one below never
        // overlaps it.
        match self.stop_thread() {
            Some(Ok(Ok(()))) | None => {}
            Some(Ok(Err(err))) => return Err(err),
            Some(Err(panic)) => std::panic::resume_unwind(panic),
        }
        let result = self.repo.end_session(|| (self.sync)());
        if let Err(err) = &result {
            (self.on_failure)(err);
        }
        result
    }

    /// Sets the stop flag and joins the thread. `None` if it was already joined.
    fn stop_thread(&mut self) -> Option<std::thread::Result<Result<(), db::Error>>> {
        let thread = self.thread.take()?;
        let (stopped, condvar) = &*self.stop;
        // The flag is a plain bool, so a poisoned lock still holds a usable value.
        *stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        condvar.notify_all();
        Some(thread.join())
    }
}

impl Drop for GroupCommitter {
    fn drop(&mut self) {
        // Without `finish`, the session ended early. Its error is reported elsewhere, and so is a
        // panic of the thread, by the panic hook. Neither is raised again here.
        let _ = self.stop_thread();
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
    use std::sync::mpsc;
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
    fn finish_during_a_running_group_end_returns_after_it_and_commits_everything() {
        let (_dir, repo_root, repo) = repo();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&count);
        // The first sync blocks until the test releases it.
        let sync: SyncFn = Arc::new(move || {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = started_tx.send(());
                let _ = release_rx.lock().unwrap().recv();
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
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the thread never started a group end");
        // A metadata change enters the closing group.
        repo.mkdir(0, "b", 1).unwrap();

        let (finished_tx, finished_rx) = mpsc::channel();
        std::thread::spawn(move || {
            let _ = finished_tx.send(committer.finish());
        });
        assert!(
            finished_rx
                .recv_timeout(Duration::from_millis(100))
                .is_err(),
            "finish returned while the group end was still running"
        );
        release_tx.send(()).unwrap();
        finished_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("finish did not return after the group end")
            .unwrap();
        assert!(committed(&repo_root, "a"));
        assert!(committed(&repo_root, "b"));
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "b was part of the closing group"
        );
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
    fn a_failure_of_the_last_group_end_is_reported_by_finish() {
        let (_dir, _repo_root, repo) = repo();
        let sync: SyncFn = Arc::new(|| Err(io::Error::other("device gone")));
        let (reported_tx, reported_rx) = std::sync::mpsc::channel();
        let committer = GroupCommitter::start_with_failure_hook(
            Arc::clone(&repo),
            sync,
            db::GroupBounds::DEFAULT,
            Box::new(move |err: &db::Error| reported_tx.send(err.to_string()).unwrap()),
        )
        .unwrap();
        repo.mkdir(0, "a", 1).unwrap();

        assert!(committer.finish().is_err());
        let reported = reported_rx
            .try_recv()
            .expect("the failure of the last group end was not reported");
        assert!(reported.contains("device gone"), "got: {reported}");
    }

    #[test]
    fn dropping_the_committer_stops_its_thread_without_committing() {
        let (_dir, repo_root, repo) = repo();
        let (sync, count) = counting_sync();
        let committer =
            GroupCommitter::start(Arc::clone(&repo), sync, db::GroupBounds::DEFAULT).unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        drop(committer);
        assert_eq!(
            Arc::strong_count(&repo),
            1,
            "the thread still holds the repository"
        );
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert!(!committed(&repo_root, "a"));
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

    #[test]
    fn finish_ends_the_session_and_clears_the_flag() {
        let (_dir, repo_root, repo) = repo();
        let (sync, _count) = counting_sync();
        let committer =
            GroupCommitter::start(Arc::clone(&repo), sync, db::GroupBounds::DEFAULT).unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        committer.finish().unwrap();
        let fresh = db::open_repository_read_only(&repo_root).unwrap();
        assert_eq!(fresh.write_session_open().unwrap(), None);
        assert!(committed(&repo_root, "a"));
    }
}
