//! Ctrl+C for the commands that hold the repository's write lock (DESIGN-MAINTENANCE-007 in
//! `docs/design/repository-locking.md`).
//!
//! A command ends with `std::process::exit` on Ctrl+C, which runs no destructors. Its write lock
//! is therefore kept in a [`LockSlot`] that the Ctrl+C handler empties before it exits, so the lock
//! file does not stay behind and the next command does not ask for `dfs unlock`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The exit code of a command that Ctrl+C stopped: 128 plus the number of `SIGINT`, the shell
/// convention.
pub(crate) const INTERRUPTED_EXIT_CODE: i32 = 130;

/// Holds the write lock of a running command, so that the Ctrl+C handler can release it.
pub(crate) type LockSlot = Mutex<Option<db::WriteLock>>;

/// The state that a command shares with its Ctrl+C handler.
pub(crate) struct Interrupt {
    /// Set by the first Ctrl+C of a command that stops cleanly ([`Interrupt::graceful`]).
    pub(crate) stop: Arc<AtomicBool>,
    /// Whether the first Ctrl+C only sets `stop`.
    pub(crate) clean_stop: Arc<AtomicBool>,
    pub(crate) write_lock: Arc<LockSlot>,
}

impl Interrupt {
    /// Installs the Ctrl+C handler of a command that stops cleanly. The first Ctrl+C sets
    /// [`Interrupt::stop`] and prints `stopping`. The second releases the write lock and exits.
    pub(crate) fn graceful(stopping: &'static str) -> Self {
        let interrupt = Self::graceful_later(stopping);
        interrupt.stop_cleanly_from_now_on();
        interrupt
    }

    /// Like [`Interrupt::immediate`] until [`Interrupt::stop_cleanly_from_now_on`] is called, and
    /// like [`Interrupt::graceful`] after that.
    pub(crate) fn graceful_later(stopping: &'static str) -> Self {
        Self::install(stopping)
    }

    /// Ends the first phase of [`Interrupt::graceful_later`].
    pub(crate) fn stop_cleanly_from_now_on(&self) {
        self.clean_stop.store(true, Ordering::SeqCst);
    }

    /// Installs the Ctrl+C handler of a command that stops at once. The first Ctrl+C releases the
    /// write lock and exits. Everything such a command changes in the repository runs in
    /// database transactions, so an abrupt end leaves every change either done or not done.
    pub(crate) fn immediate() -> Self {
        // Never stops cleanly, so it never prints a text.
        Self::install("")
    }

    /// The state of a command whose Ctrl+C handler is not installed.
    pub(crate) fn new() -> Self {
        Interrupt {
            stop: Arc::new(AtomicBool::new(false)),
            clean_stop: Arc::new(AtomicBool::new(false)),
            write_lock: Arc::new(Mutex::new(None)),
        }
    }

    /// What a Ctrl+C does: returns `true` if the command stops cleanly, `false` if it ends at once.
    fn request_stop(stop: &AtomicBool, clean_stop: &AtomicBool) -> bool {
        clean_stop.load(Ordering::SeqCst) && !stop.swap(true, Ordering::SeqCst)
    }

    fn install(stopping: &'static str) -> Self {
        let interrupt = Self::new();
        let stop = Arc::clone(&interrupt.stop);
        let clean_stop = Arc::clone(&interrupt.clean_stop);
        let write_lock = Arc::clone(&interrupt.write_lock);
        if let Err(err) = ctrlc::set_handler(move || {
            if Self::request_stop(&stop, &clean_stop) {
                eprintln!("{stopping}");
                return;
            }
            // The other threads of the command can still write in the moment between the release
            // and the end of the process. A second process would have to take the lock and open
            // the repository within that moment, which takes far longer than `exit`.
            release_write_lock(&write_lock);
            std::process::exit(INTERRUPTED_EXIT_CODE);
        }) {
            eprintln!("warning: Ctrl+C cannot stop this command cleanly: {err}");
        }
        interrupt
    }
}

/// Acquires the write lock of the repository at `repo_path` into `slot`. It is released when the
/// returned guard is dropped, or by the Ctrl+C handler before that.
pub(crate) fn hold_write_lock<'a>(
    repo_path: &Path,
    slot: &'a LockSlot,
) -> Result<HeldWriteLock<'a>, db::Error> {
    let lock = db::acquire_write_lock(repo_path)?;
    *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(lock);
    Ok(HeldWriteLock(slot))
}

/// Releases the write lock in its [`LockSlot`] when dropped.
pub(crate) struct HeldWriteLock<'a>(&'a LockSlot);

impl Drop for HeldWriteLock<'_> {
    fn drop(&mut self) {
        release_write_lock(self.0);
    }
}

/// Releases the write lock in `slot`, if it holds one.
fn release_write_lock(slot: &LockSlot) {
    drop(slot.lock().unwrap_or_else(PoisonError::into_inner).take());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo_root() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("repo");
        db::init_repository(&root, db::RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
        (dir, root)
    }

    #[test]
    fn a_ctrl_c_stops_cleanly_once_and_only_after_the_first_phase() {
        let interrupt = Interrupt::new();
        let ctrl_c = || Interrupt::request_stop(&interrupt.stop, &interrupt.clean_stop);
        assert!(!ctrl_c());
        interrupt.stop_cleanly_from_now_on();
        assert!(ctrl_c());
        assert!(interrupt.stop.load(Ordering::SeqCst));
        assert!(!ctrl_c());
    }

    #[test]
    fn a_held_write_lock_sits_in_its_slot_and_is_released_when_dropped() {
        let (_dir, root) = repo_root();
        let slot = LockSlot::default();

        let held = hold_write_lock(&root, &slot).unwrap();
        assert!(slot.lock().unwrap().is_some());
        assert!(db::acquire_write_lock(&root).is_err());
        drop(held);

        assert!(slot.lock().unwrap().is_none());
        db::acquire_write_lock(&root).expect("the lock must be free again");
    }

    #[test]
    fn releasing_the_write_lock_from_its_slot_lets_the_next_writer_acquire_it() {
        let (_dir, root) = repo_root();
        let slot = LockSlot::default();
        let held = hold_write_lock(&root, &slot).unwrap();

        // What the Ctrl+C handler does while the command still holds its guard.
        release_write_lock(&slot);

        assert!(slot.lock().unwrap().is_none());
        db::acquire_write_lock(&root).expect("the lock must be free again");
        drop(held);
    }
}
