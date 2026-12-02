//! DESIGN-MOUNT-009's background write-failure log in `docs/design/mount-write-path.md`: a
//! plain, append-only file in `meta/`, plus the read-only degradation flag a `crates/store` I/O
//! failure sets - the mount session's single record of a [`crate::settle_pool::JobPool`] job that
//! did not end in [`crate::pending_files::GenerationSlot::mark_settled`], and (via
//! [`FailureLog::report_database_error_once`]) of a database error not specific to one call,
//! whether that was found by a background job or a synchronous FUSE call.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

const FILE_NAME: &str = "write-failures.log";

/// A background settle job's outcome, once it did not end in success - what [`FailureLog::record`]
/// needs to write one line.
pub struct Failure<'a> {
    pub parent_id: i64,
    pub name: &'a str,
    pub time_millis: i64,
    /// Whether this failure's cause is not specific to this one job - the log line's own
    /// "systemic"/"isolated" category text ([`crate::settle_pool::JobError::is_systemic`]).
    pub systemic: bool,
    /// Whether this failure should also degrade the session's future write-intent opens to
    /// read-only ([`crate::settle_pool::JobError::write_degrades_session`]) - narrower than
    /// `systemic`: a systemic `db::Error` is reported via
    /// [`FailureLog::report_database_error_once`] instead, since it can affect reads too, not
    /// only writes.
    pub degrades_writes: bool,
    pub message: String,
}

pub struct FailureLog {
    file: Mutex<File>,
    path: PathBuf,
    degraded: AtomicBool,
    database_error: AtomicBool,
    writes_stopped: AtomicBool,
}

impl FailureLog {
    /// Opens (creating if missing) the log file inside `meta_dir` (`crates/db`'s
    /// [`db::meta_dir`]) - kept open for the log's whole lifetime rather than reopened per
    /// record, so concurrent settle jobs serialize on one already-open file instead of each
    /// paying to open/close it.
    pub fn open(meta_dir: &Path) -> io::Result<Self> {
        let path = meta_dir.join(FILE_NAME);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            file: Mutex::new(file),
            path,
            degraded: AtomicBool::new(false),
            database_error: AtomicBool::new(false),
            writes_stopped: AtomicBool::new(false),
        })
    }

    /// Whether a `crates/store` I/O failure has already degraded this session's future
    /// write-intent opens to read-only - DESIGN-MOUNT-009: once `true`, it never resets until the
    /// mount is unmounted and started again.
    pub fn is_degraded(&self) -> bool {
        self.degraded.load(Ordering::Acquire)
    }

    /// Appends one line for `failure` and, if it degrades writes, degrades the session
    /// ([`Self::is_degraded`]) - a write failure that cannot be recorded (the log file itself
    /// became unwritable) still degrades the session on a write-degrading failure, since silently
    /// continuing to queue more doomed work would be worse than losing this one log line.
    pub fn record(&self, failure: Failure<'_>) {
        if failure.degrades_writes {
            self.degraded.store(true, Ordering::Release);
        }
        let category = if failure.systemic {
            "systemic"
        } else {
            "isolated"
        };
        let line = format!(
            "{} {category} parent_id={} name={:?}: {}\n",
            failure.time_millis, failure.parent_id, failure.name, failure.message
        );
        if let Ok(mut file) = self.file.lock() {
            let _ = file.write_all(line.as_bytes());
        }
    }

    /// Reports, at most once per session, a database error that is not specific to one call
    /// (`crate::settle_pool::is_systemic_db_error`): a poisoned connection lock, which fails every
    /// further call, or an I/O or SQLite error, which may. Distinct from [`Self::record`]'s per-job
    /// outcome: every future call through the connection, read or write, background job or
    /// synchronous FUSE call alike, independently returns its own `EIO` if it fails, so there is
    /// nothing left to gate here (unlike [`Self::record`]'s
    /// `degrades_writes`) - only one actionable line, the first time, telling the operator what
    /// happened and that the process needs restarting. `swap` (not a plain `is_degraded`-style
    /// load-then-store) is what makes "at most once" hold under concurrent callers: only the
    /// caller that actually flips the flag from `false` to `true` writes the line.
    pub fn report_database_error_once(&self, time_millis: i64, message: &str) {
        if self.database_error.swap(true, Ordering::AcqRel) {
            return;
        }
        let line = format!(
            "{time_millis} database error: {message} - further calls in this session may fail as \
             well; unmount and restart the process\n"
        );
        if let Ok(mut file) = self.file.lock() {
            let _ = file.write_all(line.as_bytes());
        }
        eprintln!(
            "dfs: database error: {message} - further calls in this session may fail as well; \
             unmount and restart the process"
        );
    }

    /// Reports, at most once per session, that the session stopped writing because a group could
    /// not be made durable (DESIGN-DURABILITY-006 in `docs/design/durable-group-commit.md`).
    /// Degrades the session ([`Self::is_degraded`]), since every later change fails. Reads keep
    /// working, unlike in [`Self::report_database_error_once`].
    ///
    /// `lost` gives the paths of the entries whose changes the rolled-back group held. Only the
    /// first call evaluates it, and the log gets one `lost:` line per path.
    pub fn report_writes_stopped_once(
        &self,
        time_millis: i64,
        message: &str,
        lost: impl FnOnce() -> Vec<String>,
    ) {
        self.degraded.store(true, Ordering::Release);
        if self.writes_stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        let lost = lost();
        let mut lines = format!(
            "{time_millis} writes stopped: {message} - changes since the last commit are lost; \
             files can still be read; unmount and mount again to write\n"
        );
        for path in &lost {
            // Quoted like the names in `record`, so that a line break in a name cannot split the
            // line.
            lines.push_str(&format!("{time_millis} lost: {path:?}\n"));
        }
        if let Ok(mut file) = self.file.lock() {
            let _ = file.write_all(lines.as_bytes());
        }
        let lost_note = if lost.is_empty() {
            String::new()
        } else {
            format!(
                "; {} changed entries are lost, see {}",
                lost.len(),
                self.path.display()
            )
        };
        eprintln!(
            "dfs: writes stopped: {message} - changes since the last commit are lost; files can \
             still be read; unmount and mount again to write{lost_note}"
        );
    }
}

/// The paths of the entries the rolled-back group of `repo` held, for
/// [`FailureLog::report_writes_stopped_once`]. Empty if they cannot be read: the "writes stopped"
/// line itself still says that changes are lost.
pub fn lost_paths(repo: &db::Repository) -> Vec<String> {
    repo.lost_entries()
        .map(|entries| entries.into_iter().map(|entry| entry.path).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_an_isolated_failure_appends_a_line_and_does_not_degrade() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.record(Failure {
            parent_id: 1,
            name: "a.txt",
            time_millis: 100,
            systemic: false,
            degrades_writes: false,
            message: "no such entry".to_string(),
        });
        assert!(!log.is_degraded());
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        assert!(contents.contains("isolated"));
        assert!(contents.contains("parent_id=1"));
        assert!(contents.contains("\"a.txt\""));
        assert!(contents.contains("no such entry"));
    }

    #[test]
    fn a_stopped_write_session_degrades_writes_and_is_logged_once() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.report_writes_stopped_once(100, "device gone", Vec::new);
        log.report_writes_stopped_once(200, "device gone again", Vec::new);
        assert!(log.is_degraded());
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        assert_eq!(contents.lines().count(), 1, "got: {contents}");
        assert!(contents.contains("device gone"));
    }

    #[test]
    fn writes_stopped_lists_each_lost_entry_once() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.report_writes_stopped_once(100, "device gone", || {
            vec!["/a.txt".to_string(), "/d/b.txt".to_string()]
        });
        log.report_writes_stopped_once(200, "device gone again", || vec!["/c.txt".to_string()]);
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 3, "got: {contents}");
        assert!(lines[0].starts_with("100 writes stopped: device gone"));
        assert_eq!(lines[1], "100 lost: \"/a.txt\"");
        assert_eq!(lines[2], "100 lost: \"/d/b.txt\"");
    }

    #[test]
    fn a_lost_path_with_a_line_break_stays_on_one_line() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.report_writes_stopped_once(100, "device gone", || vec!["/a\nb".to_string()]);
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2, "got: {contents}");
        assert_eq!(lines[1], r#"100 lost: "/a\nb""#);
    }

    #[test]
    fn recording_a_write_degrading_failure_degrades_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.record(Failure {
            parent_id: 1,
            name: "a.txt",
            time_millis: 100,
            systemic: true,
            degrades_writes: true,
            message: "no space left on device".to_string(),
        });
        assert!(log.is_degraded());
    }

    #[test]
    fn recording_a_systemic_but_non_write_degrading_failure_does_not_degrade() {
        // The systemic `db::Error` case: systemic (not this job's fault), but reported via
        // `report_database_error_once` instead of the write-degradation flag - see that method's
        // own doc comment for why (it can affect reads too, not only writes).
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.record(Failure {
            parent_id: 1,
            name: "a.txt",
            time_millis: 100,
            systemic: true,
            degrades_writes: false,
            message: "an internal repository lock was poisoned".to_string(),
        });
        assert!(!log.is_degraded());
    }

    #[test]
    fn degradation_is_sticky_across_further_isolated_failures() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.record(Failure {
            parent_id: 1,
            name: "a.txt",
            time_millis: 100,
            systemic: true,
            degrades_writes: true,
            message: "no space left on device".to_string(),
        });
        log.record(Failure {
            parent_id: 2,
            name: "b.txt",
            time_millis: 200,
            systemic: false,
            degrades_writes: false,
            message: "unrelated".to_string(),
        });
        assert!(log.is_degraded());
    }

    #[test]
    fn appending_more_than_one_record_keeps_every_line() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        for i in 0..3 {
            log.record(Failure {
                parent_id: i,
                name: "a.txt",
                time_millis: 100 + i,
                systemic: false,
                degrades_writes: false,
                message: format!("failure {i}"),
            });
        }
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        assert_eq!(contents.lines().count(), 3);
    }

    #[test]
    fn report_database_error_once_appends_a_line_but_does_not_degrade_writes() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.report_database_error_once(100, "an internal repository lock was poisoned");
        assert!(!log.is_degraded());
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        assert!(contents.contains("database error"));
        assert!(contents.contains("an internal repository lock was poisoned"));
    }

    #[test]
    fn report_database_error_once_only_logs_the_first_occurrence() {
        let dir = tempfile::tempdir().unwrap();
        let log = FailureLog::open(dir.path()).unwrap();
        log.report_database_error_once(100, "first");
        log.report_database_error_once(200, "second");
        let contents = std::fs::read_to_string(dir.path().join(FILE_NAME)).unwrap();
        assert_eq!(contents.lines().count(), 1);
        assert!(contents.contains("first"));
        assert!(!contents.contains("second"));
    }
}
