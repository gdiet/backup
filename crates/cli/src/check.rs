//! `dfs check` - REQ-INTEGRITY-001 in `requirements/functional/integrity.md`, designed in
//! `docs/design/integrity-check.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::chunk_check::{ChunkState, chunk_state, quick_chunk_state};
use crate::dangerous_option::open_read_only;
use crate::interrupt::{
    HeldWriteLock, INTERRUPTED_EXIT_CODE, Interrupt, LockSlot, hold_write_lock,
};
use crate::recovery_check;
use crate::stats::human_size;

/// One check of stored data.
pub(crate) struct CheckRun<'a> {
    pub(crate) repo: &'a db::Repository,
    pub(crate) store: &'a store::ByteStore,
    pub(crate) scope: db::CheckScope,
    /// Only looks at the data files and reads no data.
    pub(crate) quick: bool,
    /// Whether damage is recorded in the repository. Needs write access and the write lock.
    pub(crate) record: bool,
    pub(crate) now_millis: i64,
    /// Ends the check before the next chunk.
    pub(crate) stop: &'a AtomicBool,
    pub(crate) record_interval: Duration,
    pub(crate) progress_interval: Duration,
}

#[derive(Debug)]
pub(crate) struct CheckResult {
    pub(crate) report: String,
    /// Whether there is damage in scope, found by this check or before.
    pub(crate) damaged: bool,
    /// Whether [`CheckRun::stop`] ended the check early.
    pub(crate) stopped: bool,
}

/// Why a check of the stored data could not be completed.
#[derive(Debug)]
pub(crate) enum CheckError {
    /// The metadata database reported this error.
    Metadata(db::Error),
    /// The data directory is not there, or it is empty.
    Store(std::io::Error),
    /// This process may not read a data file, with this message.
    NoAccess(String),
}

impl std::fmt::Display for CheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Metadata(err) => write!(f, "{err}"),
            Self::Store(err) => write!(
                f,
                "the stored data is no longer available, or the data directory is missing: {err}. \
                 The check ended without a result."
            ),
            Self::NoAccess(err) => write!(
                f,
                "the stored data cannot be checked, because a data file cannot be opened for \
                 reading: {err}. The check ended without a result."
            ),
        }
    }
}

/// What is wrong with a file. The order is the one of the report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Missing,
    Unreadable,
    WrongLength,
    WrongData,
    /// Marked by an earlier check. This check did not look, or not closely enough.
    Known,
}

impl Kind {
    fn label(self) -> &'static str {
        match self {
            Kind::Missing => "missing data",
            Kind::Unreadable => "unreadable data",
            Kind::WrongLength => "wrong length",
            Kind::WrongData => "wrong data",
            Kind::Known => "known damage",
        }
    }
}

/// What a check has found so far.
#[derive(Default)]
struct Findings {
    chunks: BTreeMap<i64, Kind>,
    /// Contents whose recorded length is wrong.
    contents: Vec<i64>,
    /// Marked chunks whose data is intact.
    intact_again: Vec<i64>,
    first_read_error: Option<String>,
    chunks_done: u64,
    bytes_done: u64,
}

/// Checks the stored data in the scope of `run`, records what it finds, and returns the report.
/// Writes a progress line to `progress` from time to time.
///
/// Fails if the store is not available, also if it disappears during the check, and if a data file
/// cannot be opened for lack of permission. What was found since the last recording is dropped in
/// that case, because it can be a result of the disappearing.
pub(crate) fn check_data(
    run: &CheckRun<'_>,
    progress: &mut dyn Write,
) -> Result<CheckResult, CheckError> {
    let known = run
        .repo
        .known_damaged_contents()
        .map_err(CheckError::Metadata)?;
    // Data that no file uses belongs to no path.
    let known_pieces = match run.scope {
        db::CheckScope::Repository => run
            .repo
            .damaged_chunks_without_content()
            .map_err(CheckError::Metadata)?,
        db::CheckScope::Entry(_) => BTreeSet::new(),
    };
    let totals = run
        .repo
        .begin_check(run.scope)
        .map_err(CheckError::Metadata)?;
    if totals.chunks > 0 {
        ensure_available(run.store)?;
    }
    let (findings, stopped) = find_damage(run, totals, progress)?;

    let intact_again = run
        .repo
        .intact_again(&findings.intact_again)
        .map_err(CheckError::Metadata)?;
    let mut unread_pieces = known_pieces.clone();
    let mut pieces_intact_again = 0;
    for chunk_id in &findings.intact_again {
        // A kept mark is not reported, because it would come up again in every check.
        if unread_pieces.remove(chunk_id)
            && !run
                .repo
                .has_unmarked_copy(*chunk_id)
                .map_err(CheckError::Metadata)?
        {
            pieces_intact_again += 1;
        }
    }
    if run.record {
        run.repo
            .clear_damage(&findings.intact_again, run.now_millis)
            .map_err(CheckError::Metadata)?;
    }
    let mut report = Report::new(run, &findings, totals, stopped);
    report.add_damage(run, &findings, &known, &intact_again, unread_pieces)?;
    report.add_intact_again(run, &intact_again, pieces_intact_again)?;
    Ok(CheckResult {
        report: report.lines.join("\n"),
        damaged: report.damaged,
        stopped,
    })
}

/// Goes through every chunk in scope and records the damage. Returns the findings and whether the
/// check was stopped.
fn find_damage(
    run: &CheckRun<'_>,
    totals: db::CheckTotals,
    progress: &mut dyn Write,
) -> Result<(Findings, bool), CheckError> {
    let problems = run
        .repo
        .length_problems(run.scope)
        .map_err(CheckError::Metadata)?;
    let mut findings = Findings {
        chunks: problems
            .chunks
            .iter()
            .map(|&id| (id, Kind::WrongLength))
            .collect(),
        contents: problems.contents,
        ..Findings::default()
    };
    let record = |chunks: &mut Vec<i64>, contents: &[i64]| -> Result<(), CheckError> {
        if run.record && !(chunks.is_empty() && contents.is_empty()) {
            run.repo
                .record_verified_damage(chunks, contents, run.now_millis)
                .map_err(CheckError::Metadata)?;
        }
        chunks.clear();
        Ok(())
    };
    let mut unrecorded = problems.chunks;
    record(&mut unrecorded, &findings.contents)?;

    let start = Instant::now();
    let mut last_progress = start;
    let mut last_record = start;
    let mut cursor = db::CheckCursor::default();
    loop {
        let chunks = run
            .repo
            .next_chunks(run.scope, &mut cursor)
            .map_err(CheckError::Metadata)?;
        if chunks.is_empty() {
            record(&mut unrecorded, &[])?;
            return Ok((findings, false));
        }
        for chunk in chunks {
            if run.stop.load(Ordering::SeqCst) {
                record(&mut unrecorded, &[])?;
                return Ok((findings, true));
            }
            if let Some(kind) = check_chunk(run, &chunk, &mut findings)? {
                findings.chunks.insert(chunk.id, kind);
                unrecorded.push(chunk.id);
            }
            findings.chunks_done += 1;
            findings.bytes_done += chunk.location.length;
            if last_record.elapsed() >= run.record_interval {
                record(&mut unrecorded, &[])?;
                last_record = Instant::now();
            }
            if last_progress.elapsed() >= run.progress_interval {
                last_progress = Instant::now();
                // The progress line is informative only, so failing to write it does not matter.
                let _ = writeln!(
                    progress,
                    "checking: {} of {}, {}",
                    human_size(findings.bytes_done),
                    human_size(totals.bytes),
                    remaining_time(start.elapsed(), findings.bytes_done, totals.bytes)
                );
            }
        }
    }
}

/// What is wrong with `chunk`, `None` if nothing is. Notes a marked chunk that is intact.
fn check_chunk(
    run: &CheckRun<'_>,
    chunk: &db::StoredChunk,
    findings: &mut Findings,
) -> Result<Option<Kind>, CheckError> {
    let state = if run.quick {
        quick_chunk_state(run.store, &chunk.location)
    } else {
        chunk_state(run.store, &chunk.location)
    };
    Ok(match state {
        ChunkState::Intact => {
            if !run.quick && chunk.location.is_marked_damaged() {
                findings.intact_again.push(chunk.id);
            }
            None
        }
        ChunkState::MissingData => {
            ensure_available(run.store)?;
            Some(Kind::Missing)
        }
        ChunkState::Unreadable(err) => {
            ensure_available(run.store)?;
            findings.first_read_error.get_or_insert(err);
            Some(Kind::Unreadable)
        }
        // The same as for a missing store: this says nothing about the data.
        ChunkState::NoAccess(err) => return Err(CheckError::NoAccess(err)),
        ChunkState::WrongLength => Some(Kind::WrongLength),
        ChunkState::WrongData => Some(Kind::WrongData),
    })
}

/// A store that is not there is not damage (DESIGN-INTEGRITY-006).
fn ensure_available(store: &store::ByteStore) -> Result<(), CheckError> {
    store.ensure_available().map_err(CheckError::Store)
}

struct Report {
    lines: Vec<String>,
    damaged: bool,
    stopped: bool,
}

impl Report {
    /// The part of the report that says what was checked.
    fn new(
        run: &CheckRun<'_>,
        findings: &Findings,
        totals: db::CheckTotals,
        stopped: bool,
    ) -> Self {
        let mut lines = Vec::new();
        if !run.record {
            lines.push(
                "the repository cannot be written to, so damage is reported but not recorded"
                    .to_string(),
            );
        }
        lines.push(if run.quick {
            format!(
                "looked at {} chunk(s) without reading them, so only missing or cut off data is \
                 found",
                findings.chunks_done
            )
        } else {
            format!(
                "checked {} in {} chunk(s)",
                human_size(findings.bytes_done),
                findings.chunks_done
            )
        });
        if stopped {
            lines.push(format!(
                "the check was stopped after {} of {}",
                human_size(findings.bytes_done),
                human_size(totals.bytes)
            ));
        }
        Report {
            lines,
            damaged: false,
            stopped,
        }
    }

    /// Adds the damaged files. `known` are the contents that counted as damaged before the check,
    /// and `known_pieces` the damaged chunks without a file that it did not find intact.
    fn add_damage(
        &mut self,
        run: &CheckRun<'_>,
        findings: &Findings,
        known: &BTreeSet<i64>,
        intact_again: &BTreeSet<i64>,
        known_pieces: BTreeSet<i64>,
    ) -> Result<(), CheckError> {
        let mut kinds: BTreeMap<i64, BTreeSet<Kind>> = BTreeMap::new();
        let mut without_file = known_pieces;
        without_file.extend(findings.chunks.keys());
        let chunk_ids: Vec<i64> = findings.chunks.keys().copied().collect();
        for (chunk_id, content_id) in run
            .repo
            .contents_using(&chunk_ids)
            .map_err(CheckError::Metadata)?
        {
            without_file.remove(&chunk_id);
            let kind = findings.chunks[&chunk_id];
            kinds.entry(content_id).or_default().insert(kind);
        }
        for &content_id in &findings.contents {
            let kinds = kinds.entry(content_id).or_default();
            kinds.insert(Kind::WrongLength);
        }
        // Damage that this check neither found again nor refuted.
        let known_in_scope = run
            .repo
            .contents_in_scope(run.scope, known)
            .map_err(CheckError::Metadata)?;
        for content_id in known_in_scope.difference(intact_again) {
            kinds
                .entry(*content_id)
                .or_insert_with(|| BTreeSet::from([Kind::Known]));
        }

        let contents: BTreeSet<i64> = kinds.keys().copied().collect();
        let affected = run
            .repo
            .affected_files(run.scope, &contents)
            .map_err(CheckError::Metadata)?;
        let mut files = Vec::new();
        let mut outside = 0;
        let mut pieces = without_file.len();
        for file in affected {
            match file.path {
                Some(path) if file.in_scope => {
                    files.push((file.content_id, path, file.deleted));
                }
                Some(_) => outside += 1,
                None if file.in_scope => pieces += 1,
                None => {}
            }
        }
        self.damaged = !files.is_empty() || pieces > 0;
        if !self.damaged {
            self.lines.push(if self.stopped {
                "no damage found up to there".to_string()
            } else {
                "no damage found".to_string()
            });
        }
        if !files.is_empty() {
            self.add_files(&files, &kinds, known);
        }
        if let Some(err) = &findings.first_read_error {
            self.lines.push(format!("the first read error was: {err}"));
        }
        if pieces > 0 {
            self.lines.push(format!(
                "{pieces} damaged piece(s) of data that no file uses"
            ));
        }
        if outside > 0 {
            self.lines.push(format!(
                "{outside} more file(s) use the same damaged data, outside the given path or \
                 deleted"
            ));
        }
        Ok(())
    }

    /// Adds one line per damaged file `(content, path, deleted)`.
    fn add_files(
        &mut self,
        files: &[(i64, String, bool)],
        kinds: &BTreeMap<i64, BTreeSet<Kind>>,
        known: &BTreeSet<i64>,
    ) {
        let labels: BTreeMap<i64, String> = kinds
            .iter()
            .map(|(&content_id, kinds)| {
                let labels: Vec<&str> = kinds.iter().map(|kind| kind.label()).collect();
                (content_id, labels.join(", "))
            })
            .collect();
        let new = files.iter().filter(|(id, ..)| !known.contains(id)).count();
        self.lines.push(format!(
            "{} damaged file(s), {new} of them found now:",
            files.len()
        ));
        let width = files
            .iter()
            .map(|(id, ..)| labels[id].len())
            .max()
            .unwrap_or_default();
        for (content_id, path, deleted) in files {
            let label = &labels[content_id];
            // The label "known damage" says it already.
            let known = known.contains(content_id) && !kinds[content_id].contains(&Kind::Known);
            let note = match (deleted, known) {
                (false, false) => "",
                (true, false) => " (deleted)",
                (false, true) => " (known before)",
                (true, true) => " (deleted, known before)",
            };
            self.lines.push(format!("{label:<width$}   {path}{note}"));
        }
    }

    /// Adds the files whose earlier damage no longer exists.
    fn add_intact_again(
        &mut self,
        run: &CheckRun<'_>,
        contents: &BTreeSet<i64>,
        pieces_intact_again: u64,
    ) -> Result<(), CheckError> {
        let mut paths = Vec::new();
        let mut pieces = pieces_intact_again;
        for file in run
            .repo
            .affected_files(run.scope, contents)
            .map_err(CheckError::Metadata)?
        {
            match file.path {
                Some(path) if file.deleted => paths.push(format!("{path} (deleted)")),
                Some(path) => paths.push(path),
                None => pieces += 1,
            }
        }
        if !paths.is_empty() {
            self.lines
                .push(format!("{} file(s) no longer damaged:", paths.len()));
            self.lines.extend(paths);
        }
        if pieces > 0 {
            self.lines.push(format!(
                "{pieces} piece(s) of data that no file uses no longer damaged"
            ));
        }
        Ok(())
    }
}

/// An estimate from the time that `done` of `total` bytes took.
fn remaining_time(elapsed: Duration, done: u64, total: u64) -> String {
    let left = total.saturating_sub(done) as f64;
    let seconds = elapsed.as_secs_f64() * left / done.max(1) as f64;
    if seconds < 60.0 {
        return "less than a minute left".to_string();
    }
    let minutes = (seconds / 60.0).round() as u64;
    if minutes < 60 {
        format!("about {minutes} min left")
    } else {
        format!("about {} h {} min left", minutes / 60, minutes % 60)
    }
}

/// What `dfs check` was asked to do.
pub struct Options {
    /// The file or directory to check, `None` for the whole repository.
    pub path: Option<String>,
    pub quick: bool,
    pub metadata_only: bool,
    pub assume_read_only_medium: bool,
}

const EXIT_DAMAGE: i32 = 3;

/// How often findings are recorded. An abrupt end loses at most this much.
const RECORD_INTERVAL: Duration = Duration::from_secs(5);
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// Why a check could not be done, or why it did not get as far as the stored data.
enum Failure {
    /// An error message. The check gives no answer.
    Error(String),
    /// The metadata database is damaged, and these are the findings.
    DamagedMetadata(Vec<String>),
}

impl From<db::Error> for Failure {
    fn from(err: db::Error) -> Self {
        if err.is_database_damage() {
            Self::DamagedMetadata(vec![err.to_string()])
        } else {
            Self::Error(format!("error: {err}"))
        }
    }
}

/// Opens the repository for a check. With write access, the write lock is held as well
/// (DESIGN-INTEGRITY-006). Without it, or on a medium that is asserted to be read-only, the
/// repository is opened for reading, and there is no lock.
fn open<'a>(
    repo_path: &Path,
    assume_read_only_medium: bool,
    write_lock: &'a LockSlot,
) -> Result<(db::Repository, Option<HeldWriteLock<'a>>), db::Error> {
    if assume_read_only_medium {
        return Ok((open_read_only(repo_path, true)?, None));
    }
    let result = db::open_repository(repo_path)
        .and_then(|repo| Ok((repo, Some(hold_write_lock(repo_path, write_lock)?))));
    match result {
        Err(err) if err.is_missing_write_access() => Ok((open_read_only(repo_path, false)?, None)),
        result => result,
    }
}

/// Prints the report and returns the exit code.
fn try_run(
    repo_path: &Path,
    options: &Options,
    now_millis: i64,
    interrupt: &Interrupt,
) -> Result<i32, Failure> {
    let check_metadata = |repo: &db::Repository| match repo.check_metadata(options.quick)? {
        findings if findings.is_empty() => Ok(()),
        findings => Err(Failure::DamagedMetadata(findings)),
    };
    // Opening the repository would create a missing database and fill an empty one.
    if let Some(problem) = db::missing_metadata_database(repo_path) {
        return Err(Failure::DamagedMetadata(vec![problem.to_string()]));
    }
    if options.path.is_none() {
        // Only for speed. If it fails, opening the repository reports the reason.
        let _ = db::read_ahead_metadata(repo_path);
    }
    if options.metadata_only {
        // It only reads, so it needs no lock and can run next to a write session.
        check_metadata(&open_read_only(repo_path, options.assume_read_only_medium)?)?;
        println!("the metadata database is intact; the stored data was not checked");
        return Ok(0);
    }

    let (repo, write_lock) = open(
        repo_path,
        options.assume_read_only_medium,
        &interrupt.write_lock,
    )?;
    let store = store::ByteStore::new(db::data_dir(repo_path), true);
    // The metadata come first, because everything after this can write to the database.
    if options.path.is_none() {
        check_metadata(&repo)?;
        println!("the metadata database is intact");
    }
    // Before this, there is no report to give and nothing to record.
    interrupt.stop_cleanly_from_now_on();
    if write_lock.is_some() {
        match recovery_check::run_before_write_session(&repo, &store, now_millis, &interrupt.stop) {
            Ok(None) => {}
            Ok(Some(report)) => println!("{report}"),
            Err(recovery_check::CheckError::Stopped) => return Ok(INTERRUPTED_EXIT_CODE),
            Err(err) => return Err(Failure::Error(format!("error: {err}"))),
        }
    } else {
        crate::session_state::warn_if_session_open(&repo);
    }
    // The recovery check can replace the file at the path, so the path is resolved after it.
    let scope = match &options.path {
        None => db::CheckScope::Repository,
        Some(path) => match repo.resolve_path(path)? {
            Some(entry) => db::CheckScope::Entry(entry.id),
            None => {
                return Err(Failure::Error(format!(
                    "error: no such repository path: {path}"
                )));
            }
        },
    };
    let run = CheckRun {
        repo: &repo,
        store: &store,
        scope,
        quick: options.quick,
        record: write_lock.is_some(),
        now_millis,
        stop: &interrupt.stop,
        record_interval: RECORD_INTERVAL,
        progress_interval: PROGRESS_INTERVAL,
    };
    let result = check_data(&run, &mut std::io::stderr()).map_err(|err| match err {
        CheckError::Metadata(err) => Failure::from(err),
        err => Failure::Error(format!("error: {err}")),
    })?;
    println!("{}", result.report);
    Ok(if result.stopped {
        INTERRUPTED_EXIT_CODE
    } else if result.damaged {
        EXIT_DAMAGE
    } else {
        0
    })
}

/// Runs the check, prints its report, and ends the process with the exit code of
/// DESIGN-INTEGRITY-005.
pub fn run(repo_path: &Path, default_path_used: bool, options: &Options, now_millis: i64) -> ! {
    let interrupt = if options.metadata_only {
        Interrupt::immediate()
    } else {
        Interrupt::graceful_later(
            "stopping after the current step; press Ctrl+C again to stop at once",
        )
    };
    let result = match db::ensure_repository_exists(repo_path) {
        Err(db::Error::NoRepositoryHere(_)) if default_path_used => Err(Failure::Error(format!(
            "error: no repository found at the default location ({}).\n\
             Pass a repository path explicitly instead.",
            repo_path.display()
        ))),
        Err(err) => Err(err.into()),
        Ok(()) => try_run(repo_path, options, now_millis, &interrupt),
    };
    let code = match result {
        Ok(code) => code,
        Err(Failure::Error(message)) => {
            eprintln!("{message}");
            1
        }
        Err(Failure::DamagedMetadata(findings)) => {
            println!(
                "the metadata database is damaged:\n{}\nRestore the metadata from a backup with \
                 dfs db-restore. The stored data was not checked.",
                findings.join("\n")
            );
            EXIT_DAMAGE
        }
    };
    std::process::exit(code);
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    const NOW: i64 = 1_700_000_500_000;
    /// The size of a data file of the store.
    const DATA_FILE: u64 = 100_000_000;

    struct Fixture {
        repo: db::Repository,
        store: store::ByteStore,
        dir: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let repo_root = dir.path().join("repo");
            db::init_repository(&repo_root, db::RepositorySettings::new(20, NOW)).unwrap();
            Fixture {
                repo: db::open_repository(&repo_root).unwrap(),
                store: store::ByteStore::new(db::data_dir(&repo_root), false),
                dir,
            }
        }

        fn data_dir(&self) -> std::path::PathBuf {
            db::data_dir(&self.dir.path().join("repo"))
        }

        /// Writes and flushes, so that no data file stays open. The tests remove and rename them.
        fn write(&self, start: u64, data: &[u8]) {
            self.store.write(start, data).unwrap();
            self.store.sync().unwrap();
        }

        /// Stores 100 bytes `[fill; 100]` as a chunk at `start`.
        fn chunk(&self, fill: u8, start: u64) -> i64 {
            let data = [fill; 100];
            self.write(start, &data);
            let hash = blake3::hash(&data);
            let hash = &hash.as_bytes()[..crate::settle::HASH_WIDTH];
            self.repo
                .insert_chunk(100, hash, &[(start, start + 100)])
                .unwrap()
        }

        /// A file made of `chunks`, whose content has the hash `[tag; 20]`.
        fn file(&self, dir: i64, name: &str, tag: u8, chunks: &[i64]) -> i64 {
            let content = self
                .repo
                .find_or_create_content(100 * chunks.len() as i64, &[tag; 20], chunks)
                .unwrap();
            self.repo.settle_file(dir, name, 100, content).unwrap()
        }

        fn damage(&self, start: u64) {
            self.write(start, b"damage");
        }

        fn repair(&self, start: u64, fill: u8) {
            self.write(start, &[fill; 100]);
        }

        fn events(&self) -> usize {
            self.repo.damage_events().unwrap().len()
        }

        fn check(&self, scope: db::CheckScope, quick: bool) -> CheckResult {
            let stop = AtomicBool::new(false);
            check_data(&self.run(scope, quick, &stop), &mut std::io::sink()).unwrap()
        }

        fn run<'a>(
            &'a self,
            scope: db::CheckScope,
            quick: bool,
            stop: &'a AtomicBool,
        ) -> CheckRun<'a> {
            CheckRun {
                repo: &self.repo,
                store: &self.store,
                scope,
                quick,
                record: true,
                now_millis: NOW,
                stop,
                record_interval: Duration::ZERO,
                progress_interval: Duration::ZERO,
            }
        }
    }

    /// Calls `f` for the first progress line.
    struct OnFirstLine<F: FnMut()> {
        f: F,
        text: RefCell<String>,
    }

    impl<F: FnMut()> Write for OnFirstLine<F> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let mut text = self.text.borrow_mut();
            if text.is_empty() {
                (self.f)();
            }
            text.push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    const ALL: db::CheckScope = db::CheckScope::Repository;

    #[test]
    fn an_intact_repository_has_no_damage() {
        let f = Fixture::new();
        let c = f.chunk(1, 0);
        f.file(0, "a", 1, &[c]);
        let result = f.check(ALL, false);
        assert_eq!(
            result.report,
            "checked 100 bytes in 1 chunk(s)\nno damage found"
        );
        assert!(!result.damaged && !result.stopped);
        assert_eq!(
            f.check(ALL, true).report,
            "looked at 1 chunk(s) without reading them, so only missing or cut off data is \
             found\nno damage found"
        );
    }

    #[test]
    fn an_empty_repository_has_no_damage() {
        let f = Fixture::new();
        assert_eq!(
            f.check(ALL, false).report,
            "checked 0 bytes in 0 chunk(s)\nno damage found"
        );
    }

    /// `/a` misses data, `/b` has wrong data, `/both` uses both, `/old` is deleted and like `/b`.
    fn damaged() -> Fixture {
        let f = Fixture::new();
        let (missing, wrong) = (f.chunk(1, DATA_FILE), f.chunk(2, 0));
        f.file(0, "a", 1, &[missing]);
        f.file(0, "b", 2, &[wrong]);
        f.file(0, "both", 3, &[wrong, missing]);
        let old = f.file(0, "old", 2, &[wrong]);
        f.repo.unlink_file(old, 200).unwrap();
        std::fs::remove_file(f.data_dir().join("00/00/0100000000")).unwrap();
        f.damage(0);
        f
    }

    #[test]
    fn each_kind_of_damage_is_named() {
        let result = damaged().check(ALL, false);
        assert_eq!(
            result.report,
            "checked 200 bytes in 2 chunk(s)\n\
             4 damaged file(s), 4 of them found now:\n\
             missing data               /a\n\
             wrong data                 /b\n\
             missing data, wrong data   /both\n\
             wrong data                 /old (deleted)"
        );
        assert!(result.damaged);
    }

    #[test]
    fn a_second_run_reports_the_damage_as_known_and_records_nothing_new() {
        let f = damaged();
        f.check(ALL, false);
        assert_eq!(f.events(), 4);
        let result = f.check(ALL, false);
        assert_eq!(
            result.report,
            "checked 200 bytes in 2 chunk(s)\n\
             4 damaged file(s), 0 of them found now:\n\
             missing data               /a (known before)\n\
             wrong data                 /b (known before)\n\
             missing data, wrong data   /both (known before)\n\
             wrong data                 /old (deleted, known before)"
        );
        assert!(result.damaged);
        assert_eq!(f.events(), 4);
    }

    #[test]
    fn restored_data_is_reported_once_as_no_longer_damaged() {
        let f = damaged();
        f.check(ALL, false);
        f.repair(0, 2);
        let result = f.check(ALL, false);
        assert_eq!(
            result.report,
            "checked 200 bytes in 2 chunk(s)\n\
             2 damaged file(s), 0 of them found now:\n\
             missing data   /a (known before)\n\
             missing data   /both (known before)\n\
             2 file(s) no longer damaged:\n\
             /b\n\
             /old (deleted)"
        );
        f.repair(DATA_FILE, 1);
        let result = f.check(ALL, false);
        assert!(!result.damaged);
        assert_eq!(
            result.report,
            "checked 200 bytes in 2 chunk(s)\n\
             no damage found\n\
             2 file(s) no longer damaged:\n\
             /a\n\
             /both"
        );
        assert_eq!(
            f.check(ALL, false).report,
            "checked 200 bytes in 2 chunk(s)\nno damage found"
        );
    }

    #[test]
    fn quick_finds_missing_data_and_keeps_marks() {
        let f = damaged();
        let result = f.check(ALL, true);
        assert!(result.damaged);
        assert!(result.report.ends_with(
            "2 damaged file(s), 2 of them found now:\n\
             missing data   /a\n\
             missing data   /both"
        ));

        f.check(ALL, false);
        f.repair(0, 2);
        f.repair(DATA_FILE, 1);
        let result = f.check(ALL, true);
        assert!(result.damaged);
        assert!(
            result.report.ends_with(
                "4 damaged file(s), 0 of them found now:\n\
                 known damage   /a\n\
                 known damage   /b\n\
                 known damage   /both\n\
                 known damage   /old (deleted)"
            ),
            "{}",
            result.report
        );
    }

    #[test]
    fn a_shared_chunk_is_read_once() {
        let f = Fixture::new();
        let c = f.chunk(1, 0);
        f.file(0, "a", 1, &[c, c]);
        f.file(0, "b", 2, &[c]);
        assert_eq!(
            f.check(db::CheckScope::Entry(0), false).report,
            "checked 100 bytes in 1 chunk(s)\nno damage found"
        );
    }

    #[test]
    fn a_damaged_chunk_without_a_file_counts_as_damage() {
        let f = Fixture::new();
        f.chunk(1, 0);
        f.damage(0);
        for _ in 0..2 {
            let result = f.check(ALL, false);
            assert!(result.damaged);
            assert_eq!(
                result.report,
                "checked 100 bytes in 1 chunk(s)\n\
                 1 damaged piece(s) of data that no file uses"
            );
        }
        f.repair(0, 1);
        let result = f.check(ALL, false);
        assert!(!result.damaged);
        assert_eq!(
            result.report,
            "checked 100 bytes in 1 chunk(s)\n\
             no damage found\n\
             1 piece(s) of data that no file uses no longer damaged"
        );
    }

    #[test]
    fn known_damage_without_a_file_is_reported_without_reading_it() {
        let f = Fixture::new();
        f.chunk(1, 0);
        f.damage(0);
        f.check(ALL, false);

        let result = f.check(ALL, true);
        assert!(result.damaged);
        let line = "\n1 damaged piece(s) of data that no file uses";
        assert!(result.report.ends_with(line), "{}", result.report);

        let stop = AtomicBool::new(true);
        let result = check_data(&f.run(ALL, false, &stop), &mut std::io::sink()).unwrap();
        assert!(result.stopped && result.damaged);
        assert!(result.report.ends_with(line), "{}", result.report);
    }

    /// The mark stays, because the copy holds the length and hash.
    #[test]
    fn data_without_a_file_that_has_an_intact_copy_is_not_reported_in_every_check() {
        let f = Fixture::new();
        f.chunk(1, 0);
        f.damage(0);
        f.check(ALL, false);
        f.file(0, "a", 1, &[f.chunk(1, 200)]);
        f.repair(0, 1);
        assert_eq!(
            f.check(ALL, false).report,
            "checked 200 bytes in 2 chunk(s)\nno damage found"
        );
    }

    #[test]
    fn a_wrong_recorded_length_is_damage() {
        let f = Fixture::new();
        let c = f.chunk(1, 0);
        let content = f.repo.find_or_create_content(7, &[1; 20], &[c]).unwrap();
        f.repo.settle_file(0, "a", 100, content).unwrap();
        for known in [
            "1 of them found now:\nwrong length   /a",
            "0 of them found now:\nwrong length   /a (known before)",
        ] {
            let result = f.check(ALL, false);
            assert!(result.damaged);
            assert!(result.report.ends_with(known), "{}", result.report);
        }
    }

    #[test]
    fn files_outside_the_path_are_counted() {
        let f = damaged();
        let b = f.repo.resolve_path("/b").unwrap().unwrap().id;
        assert_eq!(
            f.check(db::CheckScope::Entry(b), false).report,
            "checked 100 bytes in 1 chunk(s)\n\
             1 damaged file(s), 1 of them found now:\n\
             wrong data   /b\n\
             2 more file(s) use the same damaged data, outside the given path or deleted"
        );
    }

    #[test]
    fn a_store_that_disappears_ends_the_check_without_marks() {
        let f = Fixture::new();
        // A quick check, because it keeps no data file open. Windows does not rename a directory
        // with an open file in it.
        f.file(0, "a", 1, &[f.chunk(1, 0)]);
        f.file(0, "b", 2, &[f.chunk(2, DATA_FILE)]);
        std::fs::remove_file(f.data_dir().join("00/00/0000000000")).unwrap();
        let data = f.data_dir();
        let gone = data.with_extension("gone");
        let mut progress = OnFirstLine {
            f: || std::fs::rename(&data, &gone).unwrap(),
            text: RefCell::default(),
        };
        let stop = AtomicBool::new(false);
        let run = CheckRun {
            record_interval: Duration::from_secs(3600),
            ..f.run(ALL, true, &stop)
        };

        let err = check_data(&run, &mut progress).unwrap_err().to_string();

        assert!(
            err.contains("the stored data is no longer available"),
            "{err}"
        );
        assert_eq!(f.events(), 0);
    }

    /// Here, reading fails with an error, instead of finding no data.
    #[test]
    #[cfg(unix)]
    fn a_store_that_disappears_with_a_read_error_ends_the_check_without_marks() {
        let f = Fixture::new();
        f.file(0, "a", 1, &[f.chunk(1, 0)]);
        f.file(0, "b", 2, &[f.chunk(2, DATA_FILE)]);
        let data = f.data_dir();
        let mut progress = OnFirstLine {
            f: || {
                std::fs::rename(&data, data.with_extension("gone")).unwrap();
                std::fs::write(&data, b"not a directory").unwrap();
            },
            text: RefCell::default(),
        };
        let stop = AtomicBool::new(false);
        let err = check_data(&f.run(ALL, false, &stop), &mut progress).unwrap_err();
        assert!(matches!(err, CheckError::Store(_)), "{err}");
        assert_eq!(f.events(), 0);
    }

    #[test]
    fn findings_are_recorded_while_the_check_runs() {
        let f = damaged();
        let mut recorded = 0;
        let mut progress = OnFirstLine {
            f: || recorded = f.events(),
            text: RefCell::default(),
        };
        let stop = AtomicBool::new(false);
        check_data(&f.run(ALL, false, &stop), &mut progress).unwrap();
        assert_eq!(recorded, 3);
        assert_eq!(f.events(), 4);
    }

    #[test]
    fn a_missing_store_is_an_error_and_not_damage() {
        let f = Fixture::new();
        f.file(0, "a", 1, &[f.chunk(1, 0)]);
        std::fs::remove_dir_all(f.data_dir()).unwrap();
        let stop = AtomicBool::new(false);
        let result = check_data(&f.run(ALL, false, &stop), &mut std::io::sink());
        assert!(result.is_err());
        assert_eq!(f.events(), 0);
    }

    /// The mount point of a data device that is not mounted, for example.
    #[test]
    fn an_empty_store_is_an_error_and_not_damage() {
        let f = Fixture::new();
        f.file(0, "a", 1, &[f.chunk(1, 0)]);
        std::fs::remove_dir_all(f.data_dir()).unwrap();
        std::fs::create_dir(f.data_dir()).unwrap();
        let stop = AtomicBool::new(false);
        let result = check_data(&f.run(ALL, false, &stop), &mut std::io::sink());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("empty"), "{err}");
        assert_eq!(f.events(), 0);
    }

    #[test]
    #[cfg(unix)]
    fn data_without_read_permission_is_an_error_and_not_damage() {
        use std::os::unix::fs::PermissionsExt;
        let f = Fixture::new();
        f.file(0, "a", 1, &[f.chunk(1, 0)]);
        let data_file = f.data_dir().join("00/00/0000000000");
        std::fs::set_permissions(&data_file, std::fs::Permissions::from_mode(0o000)).unwrap();
        // A user with all rights, such as root in a container, can read all the same.
        if std::fs::File::open(&data_file).is_ok() {
            return;
        }
        let stop = AtomicBool::new(false);
        let result = check_data(&f.run(ALL, false, &stop), &mut std::io::sink());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("0000000000"), "{err}");
        assert_eq!(f.events(), 0);
    }

    #[test]
    fn a_stop_reports_the_part_that_is_done() {
        let f = damaged();
        let stop = AtomicBool::new(false);
        let mut progress = OnFirstLine {
            f: || stop.store(true, Ordering::SeqCst),
            text: RefCell::default(),
        };
        let result = check_data(&f.run(ALL, false, &stop), &mut progress).unwrap();
        assert!(result.stopped);
        assert_eq!(
            result.report,
            "checked 100 bytes in 1 chunk(s)\n\
             the check was stopped after 100 bytes of 200 bytes\n\
             3 damaged file(s), 3 of them found now:\n\
             wrong data   /b\n\
             wrong data   /both\n\
             wrong data   /old (deleted)"
        );
        assert_eq!(f.events(), 3);
    }

    #[test]
    fn without_recording_the_report_is_the_same_and_nothing_is_written() {
        let f = damaged();
        // No file uses this data.
        f.chunk(3, 200);
        f.store.write(200, b"damage").unwrap();
        let stop = AtomicBool::new(false);
        let read_only = db::open_repository_read_only(&f.dir.path().join("repo")).unwrap();
        let check = || {
            let run = CheckRun {
                repo: &read_only,
                record: false,
                ..f.run(ALL, false, &stop)
            };
            check_data(&run, &mut std::io::sink()).unwrap().report
        };
        let note = "the repository cannot be written to, so damage is reported but not recorded\n";

        let report = check();
        assert_eq!(f.events(), 0);
        assert_eq!(report, format!("{note}{}", f.check(ALL, false).report));

        f.repair(0, 2);
        f.repair(200, 3);
        let report = check();
        assert!(
            report.ends_with("no file uses no longer damaged"),
            "{report}"
        );
        assert_eq!(f.events(), 4);
        assert_eq!(report, format!("{note}{}", f.check(ALL, false).report));
    }

    #[test]
    #[cfg(unix)]
    fn the_first_read_error_is_shown() {
        let f = Fixture::new();
        f.file(0, "a", 1, &[f.chunk(1, 0)]);
        let data_file = f.data_dir().join("00/00/0000000000");
        std::fs::remove_file(&data_file).unwrap();
        std::fs::create_dir(&data_file).unwrap();
        let report =
            std::thread::scope(|scope| scope.spawn(|| f.check(ALL, false).report).join().unwrap());
        assert!(report.contains("\nunreadable data   /a\n"), "{report}");
        assert!(report.contains("\nthe first read error was: "), "{report}");
    }

    #[test]
    fn the_progress_line_names_done_total_and_remaining_time() {
        let f = damaged();
        let mut progress = OnFirstLine {
            f: || {},
            text: RefCell::default(),
        };
        let stop = AtomicBool::new(false);
        check_data(&f.run(ALL, false, &stop), &mut progress).unwrap();
        assert_eq!(
            progress.text.into_inner(),
            "checking: 100 bytes of 200 bytes, less than a minute left\n\
             checking: 200 bytes of 200 bytes, less than a minute left\n"
        );
    }

    /// Ctrl+C ends the command at once while it checks the metadata, and cleanly after that.
    #[test]
    fn ctrl_c_stops_cleanly_only_after_the_check_of_the_metadata() {
        let clean_stop_after = |repo_root: &Path| {
            let options = Options {
                path: None,
                quick: false,
                metadata_only: false,
                assume_read_only_medium: false,
            };
            let interrupt = Interrupt::new();
            let ok = try_run(repo_root, &options, NOW, &interrupt).is_ok();
            (ok, interrupt.clean_stop.load(Ordering::SeqCst))
        };
        let Fixture { repo, dir, .. } = Fixture::new();
        drop(repo);
        let repo_root = dir.path().join("repo");
        assert_eq!(clean_stop_after(&repo_root), (true, true));
        std::fs::write(repo_root.join("meta/repository.sqlite3"), b"").unwrap();
        assert_eq!(clean_stop_after(&repo_root), (false, false));
    }

    #[test]
    fn the_remaining_time_is_rounded_to_minutes() {
        let left = |seconds| remaining_time(Duration::from_secs(seconds), 50, 100);
        assert_eq!(left(59), "less than a minute left");
        assert_eq!(left(90), "about 2 min left");
        assert_eq!(left(3 * 3600 + 5 * 60), "about 3 h 5 min left");
        assert_eq!(
            remaining_time(Duration::from_secs(90), 0, 0),
            "less than a minute left"
        );
    }
}
