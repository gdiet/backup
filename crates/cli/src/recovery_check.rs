//! The recovery check (DESIGN-DURABILITY-005 in `docs/design/durable-group-commit.md`): after a
//! write session that did not end regularly, reads the newest chunks backwards, also those of
//! sessions before it, hands every chunk whose bytes no longer match its hash to
//! [`db::Repository::record_damage`], and clears the "write session open" flag. Runs before the
//! next write session, and as `dfs recovery-check`. `dfs recovery-check --force` runs it also when
//! the last write session ended regularly.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::settle::{self, HASH_WIDTH};
use crate::time_format::TimeDisplay;

/// The amount of chunk data the check reads at once: always the newest window, and the next one
/// further back as long as the window read last held damage.
pub(crate) const WINDOW_BYTES: u64 = 256 * 1024 * 1024;

/// What one run of the check read and found.
#[derive(Debug, Default)]
pub(crate) struct CheckOutcome {
    /// Whether the check was due: the last write session did not end regularly.
    pub due: bool,
    pub chunks_read: u64,
    pub bytes_read: u64,
    /// The findings, as [`db::Repository::record_damage`] recorded them.
    pub events: Vec<db::DamageEvent>,
}

/// Why a check did not complete. The "write session open" flag stays set in both cases.
#[derive(Debug)]
pub(crate) enum CheckError {
    /// The stop flag was set. The check ended before it marked anything.
    Stopped,
    /// Reading the store or the metadata failed.
    Failed(String),
}

impl CheckError {
    fn failed(err: impl std::fmt::Display) -> Self {
        Self::Failed(err.to_string())
    }
}

impl std::fmt::Display for CheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped => write!(
                f,
                "the recovery check stopped before it finished; it runs again before the next \
                 write session"
            ),
            Self::Failed(err) => write!(f, "the recovery check failed: {err}"),
        }
    }
}

/// Runs the check if one is due, or always with `force`, reading `window_bytes` at a time.
/// `Ok(None)` when the flag is not set and `force` is not given. A failed read of the store stops
/// the check before anything is marked, and the flag stays set: a device that is gone again must
/// not turn every chunk into damage. `stop` ends the check before its next window in the same way,
/// with [`CheckError::Stopped`].
pub(crate) fn run_check(
    repo: &db::Repository,
    store: &store::ByteStore,
    now_millis: i64,
    window_bytes: u64,
    force: bool,
    stop: &AtomicBool,
) -> Result<Option<CheckOutcome>, CheckError> {
    let due = repo.write_session_open().map_err(CheckError::failed)?;
    if !due && !force {
        return Ok(None);
    }
    let mut outcome = CheckOutcome {
        due,
        ..CheckOutcome::default()
    };
    let mut damaged = Vec::new();
    let mut below = None;
    loop {
        // Nothing is marked before the last window was read, so stopping here is safe.
        if stop.load(Ordering::SeqCst) {
            return Err(CheckError::Stopped);
        }
        let window = repo
            .recent_chunks(below, window_bytes)
            .map_err(CheckError::failed)?;
        let Some(oldest) = window.last() else {
            break;
        };
        below = Some(oldest.id);
        let damaged_before = damaged.len();
        for chunk in &window {
            if !is_intact(store, &chunk.location)? {
                damaged.push(chunk.id);
            }
            outcome.chunks_read += 1;
            outcome.bytes_read += chunk.location.length;
        }
        if damaged.len() == damaged_before {
            break;
        }
    }
    if !damaged.is_empty() {
        let empty_content_id = repo
            .find_or_create_content(0, &settle::empty_content_hash(), &[])
            .map_err(CheckError::failed)?;
        outcome.events = repo
            .record_damage(
                &damaged,
                db::DamageCheck::RecoveryCheck,
                now_millis,
                empty_content_id,
            )
            .map_err(CheckError::failed)?;
    }
    repo.clear_write_session().map_err(CheckError::failed)?;
    Ok(Some(outcome))
}

/// Whether the bytes of `chunk` match its hash. Bytes missing from the store count as damage.
fn is_intact(store: &store::ByteStore, chunk: &db::ChunkLocation) -> Result<bool, CheckError> {
    let mut hasher = blake3::Hasher::new();
    for &(start, stop) in &chunk.extents {
        let mut buf = vec![0u8; (stop - start) as usize];
        match store.read(start, &mut buf) {
            Ok(store::ReadIntegrity::Complete) => {}
            Ok(store::ReadIntegrity::Incomplete { .. }) => return Ok(false),
            Err(err) => {
                return Err(CheckError::Failed(format!(
                    "could not read stored data: {err}"
                )));
            }
        }
        hasher.update(&buf);
    }
    let hash = hasher.finalize();
    Ok(hash.as_bytes()[..HASH_WIDTH] == *chunk.original_hash())
}

/// The report of a check that ran.
pub(crate) fn report(outcome: &CheckOutcome) -> String {
    let cause = if outcome.due {
        "the last write session did not end regularly; "
    } else {
        ""
    };
    let mut lines = vec![format!(
        "{cause}recovery check: read {} chunk(s), {}",
        outcome.chunks_read,
        crate::stats::human_size(outcome.bytes_read)
    )];
    if outcome.events.is_empty() {
        lines.push("no damage found".to_string());
    } else {
        lines.push(format!(
            "{} damaged file(s) or data without a file:",
            outcome.events.len()
        ));
        lines.extend(
            outcome
                .events
                .iter()
                .map(|event| crate::damage_events::format_event(event, TimeDisplay::Local)),
        );
    }
    lines.join("\n")
}

/// Runs the check that is due before a write session starts. Returns the report to show, `None`
/// when no check was due. A check that did not complete is an error: the write session must not
/// start, and [`write_session_refused`] gives its message. `stop` ends the check early, see
/// [`run_check`].
pub(crate) fn run_before_write_session(
    repo: &db::Repository,
    store: &store::ByteStore,
    now_millis: i64,
    stop: &AtomicBool,
) -> Result<Option<String>, CheckError> {
    run_check(repo, store, now_millis, WINDOW_BYTES, false, stop)
        .map(|outcome| outcome.as_ref().map(report))
}

/// The error message of a write session that did not start because its check did not complete.
pub(crate) fn write_session_refused(err: &CheckError) -> String {
    format!("error: {err}. The write session did not start.")
}

fn try_run(
    repo_path: &Path,
    default_path_used: bool,
    now_millis: i64,
    force: bool,
    write_lock: &crate::interrupt::LockSlot,
) -> Result<String, String> {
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
    // The check changes the repository, so it holds the write lock (DESIGN-DURABILITY-005).
    let _write_lock = crate::interrupt::hold_write_lock(repo_path, write_lock)
        .map_err(|err| format!("error: {err}"))?;
    let store = store::ByteStore::new(db::data_dir(repo_path), true);
    // No Ctrl+C handler stops this check early: it marks everything at its end, so ending the
    // process at once leaves the flag set, and the check runs again.
    match run_check(
        &repo,
        &store,
        now_millis,
        WINDOW_BYTES,
        force,
        &AtomicBool::new(false),
    ) {
        Ok(Some(outcome)) => Ok(report(&outcome)),
        Ok(None) => {
            Ok("no recovery check is due: the last write session ended regularly".to_string())
        }
        Err(err) => Err(format!("error: {err}")),
    }
}

/// Runs the check if one is due, or always with `force`, and prints its report.
pub fn run(repo_path: &Path, default_path_used: bool, now_millis: i64, force: bool) {
    let interrupt = crate::interrupt::Interrupt::immediate();
    match try_run(
        repo_path,
        default_path_used,
        now_millis,
        force,
        &interrupt.write_lock,
    ) {
        Ok(message) => println!("{message}"),
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::interrupt::LockSlot;
    use std::path::PathBuf;

    use super::*;

    const NOW: i64 = 1_700_000_100_000;
    /// Room for two chunks of [`CHUNK`] bytes, so the third one completes a window.
    const WINDOW: u64 = 100;
    const CHUNK: usize = 40;

    struct Fixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("repo");
            db::init_repository(&root, db::RepositorySettings::new(12, 1_700_000_000_000)).unwrap();
            Fixture { _dir: dir, root }
        }

        fn store(&self) -> store::ByteStore {
            store::ByteStore::new(db::data_dir(&self.root), false)
        }

        /// A write session that writes one file of one chunk per name. Ends regularly if
        /// `regular_end`, otherwise as if the process ended right after its last commit. Returns
        /// the files' chunk ranges.
        fn session(&self, names: &[&str], regular_end: bool) -> Vec<Vec<(u64, u64)>> {
            let repo = db::open_repository(&self.root).unwrap();
            repo.load_free_space().unwrap();
            repo.begin_groups().unwrap();
            let store = self.store();
            let ranges = names
                .iter()
                .map(|name| write_file(&repo, &store, name))
                .collect();
            if regular_end {
                repo.end_session(|| store.sync()).unwrap();
            } else {
                repo.end_group(|| store.sync()).unwrap();
            }
            ranges
        }

        fn damage(&self, ranges: &[(u64, u64)]) {
            let store = self.store();
            store.write(ranges[0].0, &[0xFF; 4]).unwrap();
            store.sync().unwrap();
        }

        fn check(&self) -> Result<Option<CheckOutcome>, CheckError> {
            let repo = db::open_repository(&self.root).unwrap();
            run_check(
                &repo,
                &self.store(),
                NOW,
                WINDOW,
                false,
                &AtomicBool::new(false),
            )
        }

        fn forced_check(&self) -> Result<Option<CheckOutcome>, CheckError> {
            let repo = db::open_repository(&self.root).unwrap();
            run_check(
                &repo,
                &self.store(),
                NOW,
                WINDOW,
                true,
                &AtomicBool::new(false),
            )
        }

        fn flag(&self) -> bool {
            db::open_repository_read_only(&self.root)
                .unwrap()
                .write_session_open()
                .unwrap()
        }
    }

    /// Writes a file `/name` of one chunk whose bytes depend on `name`, with its real hash.
    fn write_file(repo: &db::Repository, store: &store::ByteStore, name: &str) -> Vec<(u64, u64)> {
        let seed = blake3::hash(name.as_bytes());
        let bytes: Vec<u8> = seed
            .as_bytes()
            .iter()
            .cycle()
            .take(CHUNK)
            .copied()
            .collect();
        let ranges = repo.reserve_chunk_space(CHUNK as i64).unwrap();
        let mut offset = 0;
        for &(start, stop) in &ranges {
            let len = (stop - start) as usize;
            store.write(start, &bytes[offset..offset + len]).unwrap();
            offset += len;
        }
        let full_hash = blake3::hash(&bytes);
        let hash = &full_hash.as_bytes()[..HASH_WIDTH];
        let chunk_id = repo.insert_chunk(CHUNK as i64, hash, &ranges).unwrap();
        let content_id = repo
            .find_or_create_content(CHUNK as i64, hash, &[chunk_id])
            .unwrap();
        repo.settle_file(0, name, 1_700_000_000_000, content_id)
            .unwrap();
        ranges
    }

    fn paths(outcome: &CheckOutcome) -> Vec<&str> {
        outcome
            .events
            .iter()
            .map(|event| event.path.as_deref().unwrap_or("-"))
            .collect()
    }

    #[test]
    fn no_check_is_due_after_a_regular_end() {
        let f = Fixture::new();
        f.session(&["a"], true);
        assert!(f.check().unwrap().is_none());
    }

    #[test]
    fn an_intact_session_is_read_and_the_flag_cleared() {
        let f = Fixture::new();
        f.session(&["a", "b"], false);
        let outcome = f.check().unwrap().expect("a check is due");
        assert_eq!(outcome.chunks_read, 2);
        assert_eq!(outcome.bytes_read, 2 * CHUNK as u64);
        assert!(outcome.events.is_empty());
        assert!(!f.flag());
    }

    #[test]
    fn damage_in_the_newest_window_becomes_a_placeholder() {
        let f = Fixture::new();
        let ranges = f.session(&["a", "b"], false);
        f.damage(&ranges[1]);
        let outcome = f.check().unwrap().expect("a check is due");
        assert_eq!(paths(&outcome), vec!["/b"]);
        assert_eq!(
            outcome.events[0].action,
            db::DamageAction::ReplacedByPlaceholder
        );
        let repo = db::open_repository_read_only(&f.root).unwrap();
        assert_eq!(repo.resolve_path("/b").unwrap().unwrap().size, 0);
        assert_eq!(repo.resolve_path("/a").unwrap().unwrap().size, CHUNK as u64);
        assert!(!f.flag());
    }

    #[test]
    fn damage_leads_to_the_next_window_and_a_clean_window_ends_the_check() {
        let names = ["f1", "f2", "f3", "f4", "f5", "f6", "f7", "f8"];
        // Windows of three chunks, newest first: f8-f6, f5-f3, f2-f1.
        let f = Fixture::new();
        let ranges = f.session(&names, false);
        f.damage(&ranges[7]);
        f.damage(&ranges[4]);
        let outcome = f.check().unwrap().expect("a check is due");
        assert_eq!(paths(&outcome), vec!["/f5", "/f8"]);
        assert_eq!(outcome.chunks_read, 8);

        let f = Fixture::new();
        let ranges = f.session(&names, false);
        f.damage(&ranges[4]);
        let outcome = f.check().unwrap().expect("a check is due");
        assert!(outcome.events.is_empty());
        assert_eq!(outcome.chunks_read, 3);
    }

    #[test]
    fn the_check_reads_into_a_session_that_ended_regularly_before() {
        // A device that ignores flushes can lose data of a session that ended regularly just
        // before the interrupted one.
        let f = Fixture::new();
        let earlier = f.session(&["old"], true);
        f.session(&["a"], false);
        f.damage(&earlier[0]);
        let outcome = f.check().unwrap().expect("a check is due");
        assert_eq!(paths(&outcome), vec!["/old"]);
        assert_eq!(outcome.chunks_read, 2);
    }

    #[test]
    fn a_session_interrupted_before_its_first_group_commit_still_runs_the_check() {
        let f = Fixture::new();
        let earlier = f.session(&["old"], true);
        {
            let repo = db::open_repository(&f.root).unwrap();
            repo.load_free_space().unwrap();
            repo.begin_groups().unwrap();
            write_file(&repo, &f.store(), "a");
            // The process ends before the group commits.
        }
        f.damage(&earlier[0]);
        let outcome = f.check().unwrap().expect("a check is due");
        assert_eq!(paths(&outcome), vec!["/old"]);
    }

    #[test]
    fn a_reclaim_before_the_check_keeps_the_check_working() {
        let f = Fixture::new();
        let ranges = {
            let repo = db::open_repository(&f.root).unwrap();
            repo.load_free_space().unwrap();
            repo.begin_groups().unwrap();
            let store = f.store();
            let a = write_file(&repo, &store, "a");
            let b = write_file(&repo, &store, "b");
            // The newest chunk belongs to a file whose import did not finish.
            let unlinked = repo.reserve_chunk_space(CHUNK as i64).unwrap();
            repo.insert_chunk(CHUNK as i64, &[0x5A; HASH_WIDTH], &unlinked)
                .unwrap();
            repo.end_group(|| store.sync()).unwrap();
            vec![a, b]
        };
        f.damage(&ranges[1]);

        let result = db::open_repository(&f.root)
            .unwrap()
            .reclaim(NOW, 0, false)
            .unwrap();

        assert_eq!(result.unlinked_bytes, CHUNK as u64);
        let outcome = f.check().unwrap().expect("a check is due");
        assert_eq!(paths(&outcome), vec!["/b"]);
        assert_eq!(outcome.chunks_read, 2);
        assert!(!f.flag());
    }

    #[test]
    fn a_chunk_already_marked_is_skipped() {
        let f = Fixture::new();
        let ranges = f.session(&["a", "b"], false);
        f.damage(&ranges[1]);
        {
            let repo = db::open_repository(&f.root).unwrap();
            let chunk_id = repo.recent_chunks(None, WINDOW).unwrap()[0].id;
            let empty = repo
                .find_or_create_content(0, &settle::empty_content_hash(), &[])
                .unwrap();
            repo.record_damage(&[chunk_id], db::DamageCheck::Verification, NOW, empty)
                .unwrap();
        }
        let outcome = f.check().unwrap().expect("a check is due");
        assert!(outcome.events.is_empty());
        assert_eq!(outcome.chunks_read, 1);
    }

    #[test]
    fn a_read_error_stops_the_check_and_keeps_the_flag() {
        let f = Fixture::new();
        f.session(&["a"], false);
        let data_file = only_file_below(&db::data_dir(&f.root));
        std::fs::remove_file(&data_file).unwrap();
        std::fs::create_dir(&data_file).unwrap();
        let err = f
            .check()
            .expect_err("an unreadable store must stop the check");
        assert!(
            matches!(&err, CheckError::Failed(message) if message.contains("could not read stored data")),
            "got: {err:?}"
        );
        assert!(
            db::open_repository_read_only(&f.root)
                .unwrap()
                .damage_events()
                .unwrap()
                .is_empty()
        );
        assert!(f.flag());
    }

    #[test]
    fn a_stop_ends_the_check_before_it_marks_anything() {
        let f = Fixture::new();
        let ranges = f.session(&["a", "b"], false);
        f.damage(&ranges[1]);
        let repo = db::open_repository(&f.root).unwrap();

        let err = run_check(
            &repo,
            &f.store(),
            NOW,
            WINDOW,
            false,
            &AtomicBool::new(true),
        )
        .expect_err("a set stop flag must end the check");

        assert!(matches!(err, CheckError::Stopped), "got: {err:?}");
        assert!(repo.damage_events().unwrap().is_empty());
        drop(repo);
        assert!(f.flag());
    }

    #[test]
    fn try_run_reports_that_no_check_is_due() {
        let f = Fixture::new();
        let message = try_run(&f.root, false, NOW, false, &LockSlot::default()).unwrap();
        assert_eq!(
            message,
            "no recovery check is due: the last write session ended regularly"
        );
    }

    #[test]
    fn a_forced_check_reads_the_newest_data_after_a_regular_end() {
        // A device that ignores flushes can lose data of a session that ended regularly, if it
        // loses power right after that end.
        let f = Fixture::new();
        let ranges = f.session(&["a", "b"], true);
        f.damage(&ranges[1]);
        let outcome = f.forced_check().unwrap().expect("a forced check runs");
        assert_eq!(paths(&outcome), vec!["/b"]);
        assert!(!outcome.due);
        assert!(!f.flag());
    }

    #[test]
    fn a_forced_check_after_an_irregular_end_is_reported_as_due() {
        let f = Fixture::new();
        f.session(&["a"], false);
        let outcome = f.forced_check().unwrap().expect("a forced check runs");
        assert!(outcome.due);
        assert!(!f.flag());
    }

    #[test]
    fn try_run_reports_a_forced_check_without_an_irregular_end() {
        let f = Fixture::new();
        f.session(&["a"], true);
        let message = try_run(&f.root, false, NOW, true, &LockSlot::default()).unwrap();
        assert_eq!(
            message,
            "recovery check: read 1 chunk(s), 40 bytes\nno damage found"
        );
    }

    fn only_file_below(dir: &Path) -> PathBuf {
        let mut files = Vec::new();
        let mut pending = vec![dir.to_path_buf()];
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    files.push(path);
                }
            }
        }
        assert_eq!(files.len(), 1, "expected one data file, got {files:?}");
        files.remove(0)
    }
}
