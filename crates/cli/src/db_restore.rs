//! `dfs db-restore` - REQ-MAINTENANCE-002 in `requirements/functional/maintenance.md`. Restores a
//! repository's metadata from a prior REQ-MAINTENANCE-001 backup file, wholesale-replacing the
//! live metadata store, without mounting.

use std::io::Write;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::stats::human_size;

/// How often a verification reports its progress.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

/// How the restore deals with a backup that is not known to be valid (DESIGN-MAINTENANCE-006 and
/// DESIGN-MAINTENANCE-008 in `docs/design/stale-backup-detection.md`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Choices {
    /// `--max-affected-files`.
    pub max_affected_files: usize,
    /// `--verify`.
    pub verify: bool,
}

/// Reads the chunks that a backup of unknown validity needs and compares them with their hashes
/// (DESIGN-MAINTENANCE-008). Reports its progress to `out` at most once per `interval`.
struct StoreVerifier<'a> {
    store: store::ByteStore,
    out: &'a mut dyn Write,
    interval: Duration,
    last_report: Instant,
    chunks: u64,
    bytes: u64,
    chunks_done: u64,
    bytes_done: u64,
}

impl<'a> StoreVerifier<'a> {
    fn new(store: store::ByteStore, out: &'a mut dyn Write, interval: Duration) -> Self {
        StoreVerifier {
            store,
            out,
            interval,
            last_report: Instant::now(),
            chunks: 0,
            bytes: 0,
            chunks_done: 0,
            bytes_done: 0,
        }
    }
}

impl db::Verifier for StoreVerifier<'_> {
    fn start(&mut self, chunks: u64, bytes: u64) {
        self.chunks = chunks;
        self.bytes = bytes;
        self.last_report = Instant::now();
    }

    fn verify_chunk(&mut self, chunk: &db::ChunkLocation) -> Result<bool, String> {
        let result = crate::chunk_check::chunk_is_intact(&self.store, chunk);
        self.chunks_done += 1;
        self.bytes_done += chunk.length;
        if self.last_report.elapsed() >= self.interval {
            self.last_report = Instant::now();
            // The progress line is informative only. Failing to write it does not change the
            // verification.
            let _ = writeln!(
                self.out,
                "verifying: {}/{} chunk(s), {}/{}",
                self.chunks_done,
                self.chunks,
                human_size(self.bytes_done),
                human_size(self.bytes)
            );
        }
        result
    }

    fn store_problem(&mut self) -> Option<String> {
        self.store
            .ensure_available()
            .err()
            .map(|err| err.to_string())
    }
}

fn try_run(
    repo_path: &Path,
    default_path_used: bool,
    backup_path: &Path,
    choices: Choices,
    time_millis: i64,
    write_lock: &crate::interrupt::LockSlot,
) -> Result<String, String> {
    if !backup_path.is_file() {
        return Err(format!(
            "error: backup file {} does not exist",
            backup_path.display()
        ));
    }
    if let Err(err) = db::ensure_repository_exists(repo_path) {
        return match err {
            db::Error::NoRepositoryHere(_) if default_path_used => Err(format!(
                "error: no repository found at the default location ({}).\n\
                 Pass a repository path explicitly instead.",
                repo_path.display()
            )),
            err => Err(format!("error: {err}")),
        };
    }

    // Held for the rest of this run (DESIGN-MAINTENANCE-001 in
    // `docs/design/repository-locking.md`) - REQ-MAINTENANCE-004's exclusivity applies to a
    // metadata restore like any other mutating operation (REQ-MAINTENANCE-002's own text).
    let _write_lock = crate::interrupt::hold_write_lock(repo_path, write_lock)
        .map_err(|err| format!("error: {err}"))?;

    let options = db::RestoreOptions {
        max_affected_files: choices.max_affected_files,
        empty_content_hash: crate::settle::empty_content_hash().to_vec(),
        time_millis,
    };
    let mut stderr = std::io::stderr();
    let mut verifier = choices.verify.then(|| {
        StoreVerifier::new(
            store::ByteStore::new(db::data_dir(repo_path), true),
            &mut stderr,
            PROGRESS_INTERVAL,
        )
    });
    let report = db::restore_metadata(
        repo_path,
        backup_path,
        &options,
        verifier.as_mut().map(|v| v as &mut dyn db::Verifier),
    )
    .map_err(|err| refusal(&err))?;
    let mut message = format!(
        "restored repository metadata from {}",
        backup_path.display()
    );
    if let db::Verification::Done {
        chunks,
        bytes,
        mismatches,
        unreadable,
        ..
    } = report.verification
        && chunks > 0
    {
        message.push_str(&verified_lines(chunks, bytes, mismatches, unreadable));
    }
    match &report.validity {
        db::Validity::Valid => message.push_str("\nbackup validity: valid"),
        // The restore answers Unknown with a refusal, so this line is only a fallback.
        db::Validity::Unknown(reason) => {
            message.push_str(&format!("\nbackup validity: unknown ({reason})"))
        }
        db::Validity::Invalid { .. } => {
            message.push_str(&invalid_validity_line(&report.placeholders));
        }
    }
    if report.record_replaced_next {
        message.push_str(replaced_record_note(&report.verification));
    }
    // A restore carries the "write session open" flag in both directions (DESIGN-DURABILITY-005
    // in `docs/design/durable-group-commit.md`).
    match report.replaced_session_open {
        Some(true) => message.push_str(
            "\nnote: the replaced metadata had an open write session; its recovery check no \
             longer runs",
        ),
        Some(false) => {}
        // An unreadable live database is the case in which a check may have been dropped
        // unnoticed, so it is named.
        None => message.push_str(
            "\nnote: the replaced metadata could not be read; if it had an open write session, \
             its recovery check no longer runs",
        ),
    }
    if report.restored_session_open {
        message.push_str(
            "\nnote: the restored metadata has an open write session; the recovery check runs \
             before the next write session",
        );
    }
    Ok(message)
}

/// The note of a restore over a record that the replaced metadata did not trust
/// (DESIGN-MAINTENANCE-008): the restored metadata counts the record as older than itself.
fn replaced_record_note(verification: &db::Verification) -> &'static str {
    match verification {
        db::Verification::Done {
            reason: db::UnknownReason::ForeignRecord,
            ..
        } => {
            "\nnote: the overwrite record is not the one the replaced metadata named; the \
             restored metadata counts it as older than itself, so every other backup now has \
             the answer unknown, and the next write session replaces the record"
        }
        _ => {
            "\nnote: the overwrite record is an older copy of itself, so every other backup now \
             has the answer unknown, and the next write session replaces the record"
        }
    }
}

/// What a verification read and found, with a note if some chunks could not be read.
fn verified_lines(chunks: u64, bytes: u64, mismatches: u64, unreadable: u64) -> String {
    let mut lines = format!(
        "\nverified {chunks} chunk(s), {}: {mismatches} mismatch(es), {unreadable} unreadable",
        human_size(bytes)
    );
    if unreadable > 0 {
        lines.push_str(
            "\nnote: a read error can be temporary; restoring again reads these chunks again",
        );
    }
    lines
}

/// The affected files of a refused backup, as a continuation of the error message.
fn affected_list(live_paths: &[String]) -> String {
    format!(
        ":\n{}",
        crate::db_check_backup::path_lines(live_paths).join("\n")
    )
}

/// The message of a restore that failed, with the option that gets past a refusal.
fn refusal(err: &db::Error) -> String {
    match err {
        // The counts come before the advice to accept placeholders, so that a read error is seen
        // first.
        db::Error::BackupInvalid {
            live_paths,
            verification:
                db::Verification::Done {
                    chunks,
                    bytes,
                    mismatches,
                    unreadable,
                    ..
                },
        } => format!(
            "error: {err}{}{}\nPass --max-affected-files {} to restore it with these files \
             replaced by empty placeholders.\nThe verification is not kept; a restore with \
             a higher --max-affected-files reads the data again. Give the acceptable maximum \
             together with --verify.",
            affected_list(live_paths),
            verified_lines(*chunks, *bytes, *mismatches, *unreadable),
            live_paths.len()
        ),
        db::Error::BackupInvalid { live_paths, .. } => format!(
            "error: {err}{}\nPass --max-affected-files {} to restore it with these files replaced \
             by empty placeholders.",
            affected_list(live_paths),
            live_paths.len()
        ),
        db::Error::BackupValidityUnknown { chunks, bytes, .. } => format!(
            "error: {err}\nPass --verify to read {chunks} chunk(s), {} and compare them with \
             their hashes.",
            human_size(*bytes)
        ),
        err => format!("error: {err}"),
    }
}

/// The line of an invalid backup, with the files that became placeholders. An invalid backup can
/// affect only deleted entries, which stay as they are.
fn invalid_validity_line(placeholders: &[String]) -> String {
    if placeholders.is_empty() {
        return "\nbackup validity: invalid; no live file was affected".to_string();
    }
    let mut line = format!(
        "\nbackup validity: invalid; {} file(s) replaced by empty placeholders:",
        placeholders.len()
    );
    for path in placeholders {
        line.push_str(&format!("\n  {path}"));
    }
    line
}

pub fn run(
    repo_path: &Path,
    default_path_used: bool,
    backup_path: &Path,
    choices: Choices,
    time_millis: i64,
) {
    let interrupt = crate::interrupt::Interrupt::immediate();
    match try_run(
        repo_path,
        default_path_used,
        backup_path,
        choices,
        time_millis,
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
    use super::*;
    use crate::interrupt::LockSlot;
    use crate::settle::HASH_WIDTH;
    use std::path::PathBuf;
    use std::time::Duration;

    #[test]
    fn an_invalid_backup_without_replaced_files_gets_no_dangling_list() {
        assert_eq!(
            invalid_validity_line(&[]),
            "\nbackup validity: invalid; no live file was affected"
        );
        assert_eq!(
            invalid_validity_line(&["/a.txt".to_string()]),
            "\nbackup validity: invalid; 1 file(s) replaced by empty placeholders:\n  /a.txt"
        );
    }

    fn session(repo_root: &Path, f: impl FnOnce(&db::Repository)) {
        let repo = db::open_repository(repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        f(&repo);
        repo.end_session(|| Ok(())).unwrap();
    }

    fn add_file(repo: &db::Repository, name: &str, length: i64, fill: u8) -> i64 {
        let (chunk, _) = crate::test_support::test_chunk(repo, length, &[fill; 20]).unwrap();
        let content = repo
            .find_or_create_content(length, &[fill ^ 0xFF; 20], &[chunk])
            .unwrap();
        repo.settle_file(0, name, 100, content).unwrap()
    }

    /// A backup that references `/a.txt`, whose space a later session reused.
    fn an_invalid_backup() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
        let (repo, dir) = setup();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let mut first = 0;
        session(&repo_root, |repo| {
            first = add_file(repo, "a.txt", 100, 0xA0);
            add_file(repo, "b.txt", 50, 0xB0);
        });
        let backup = dir.path().join("backup.sqlite3");
        {
            let repo = db::open_repository(&repo_root).unwrap();
            repo.backup_metadata(&backup).unwrap();
            repo.unlink_file(first, 200).unwrap();
            repo.purge_deleted_entry(first, false).unwrap();
        }
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        (dir, repo_root, backup)
    }

    #[test]
    fn db_restore_reports_the_number_of_affected_files_when_it_refuses() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        let message = try_run(
            &repo_root,
            false,
            &backup,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .unwrap_err();
        assert_eq!(
            message,
            "error: the backup is invalid: 1 file(s) reference data that was overwritten since \
             the backup was taken:\n  /a.txt\nPass --max-affected-files 1 to restore it with \
             these files replaced by empty placeholders."
        );
    }

    #[test]
    fn db_restore_lists_the_placeholders_within_the_maximum() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        let choices = Choices {
            max_affected_files: 1,
            verify: false,
        };
        let message =
            try_run(&repo_root, false, &backup, choices, 0, &LockSlot::default()).unwrap();
        assert!(
            message.contains(
                "backup validity: invalid; 1 file(s) replaced by empty placeholders:\n  /a.txt"
            ),
            "got: {message}"
        );
    }

    /// Writes a file `/name` of one chunk of `length` bytes `fill` to the store, with its real
    /// hash.
    fn store_file(
        repo: &db::Repository,
        store: &store::ByteStore,
        name: &str,
        length: usize,
        fill: u8,
    ) -> i64 {
        let bytes = vec![fill; length];
        let ranges = repo.reserve_chunk_space(length as i64).unwrap();
        let mut offset = 0;
        for &(start, stop) in &ranges {
            let len = (stop - start) as usize;
            store.write(start, &bytes[offset..offset + len]).unwrap();
            offset += len;
        }
        let full_hash = blake3::hash(&bytes);
        let hash = &full_hash.as_bytes()[..HASH_WIDTH];
        let chunk = repo.insert_chunk(length as i64, hash, &ranges).unwrap();
        let content = repo
            .find_or_create_content(length as i64, hash, &[chunk])
            .unwrap();
        repo.settle_file(0, name, 100, content).unwrap()
    }

    /// A backup of unknown validity whose only chunk to read is the one of `/a.txt`: the file is
    /// purged, the overwrite record deleted, and a later session puts `/c.txt` into the space of
    /// `/a.txt`. With `overwrite`, that session also writes the bytes of `/c.txt` to the store.
    fn an_unknown_backup(overwrite: bool) -> (tempfile::TempDir, PathBuf, PathBuf) {
        let (repo, dir) = setup();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let store = store::ByteStore::new(db::data_dir(&repo_root), false);
        let mut first = 0;
        session(&repo_root, |repo| {
            first = store_file(repo, &store, "a.txt", 100, 0xA0);
            store_file(repo, &store, "b.txt", 50, 0xB0);
        });
        let backup = dir.path().join("backup.sqlite3");
        {
            let repo = db::open_repository(&repo_root).unwrap();
            repo.backup_metadata(&backup).unwrap();
            repo.unlink_file(first, 200).unwrap();
            repo.purge_deleted_entry(first, false).unwrap();
        }
        std::fs::remove_file(repo_root.join("overwrite-record")).unwrap();
        session(&repo_root, |repo| {
            if overwrite {
                store_file(repo, &store, "c.txt", 30, 0xC0);
            } else {
                add_file(repo, "c.txt", 30, 0xC0);
            }
        });
        (dir, repo_root, backup)
    }

    fn verifying(max_affected_files: usize) -> Choices {
        Choices {
            max_affected_files,
            verify: true,
        }
    }

    #[test]
    fn db_restore_names_verify_for_a_backup_of_unknown_validity() {
        let (_dir, repo_root, backup) = an_unknown_backup(false);
        let message = try_run(
            &repo_root,
            false,
            &backup,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .unwrap_err();
        assert!(
            message.starts_with("error: the validity of the backup is unknown: "),
            "got: {message}"
        );
        assert!(
            message.ends_with(
                "\nPass --verify to read 1 chunk(s), 100 bytes and compare them with their hashes."
            ),
            "got: {message}"
        );
    }

    #[test]
    fn db_restore_with_verify_restores_an_unknown_backup() {
        let (_dir, repo_root, backup) = an_unknown_backup(false);
        let message = try_run(
            &repo_root,
            false,
            &backup,
            verifying(0),
            0,
            &LockSlot::default(),
        )
        .unwrap();
        assert!(
            message.contains(
                "\nverified 1 chunk(s), 100 bytes: 0 mismatch(es), 0 unreadable\nbackup \
                 validity: valid"
            ),
            "got: {message}"
        );
        let repo = db::open_repository(&repo_root).unwrap();
        assert!(repo.resolve_path("/a.txt").unwrap().is_some());
    }

    #[test]
    fn db_restore_with_verify_finds_overwritten_data() {
        let (_dir, repo_root, backup) = an_unknown_backup(true);
        let message = try_run(
            &repo_root,
            false,
            &backup,
            verifying(0),
            0,
            &LockSlot::default(),
        )
        .unwrap_err();
        assert!(
            message.starts_with(
                "error: the backup is invalid: 1 file(s) reference data that does not match its \
                 hash or could not be read:\n  /a.txt\nverified 1 chunk(s), "
            ),
            "got: {message}"
        );
        assert!(message.contains("reads the data again"), "got: {message}");
        let message = try_run(
            &repo_root,
            false,
            &backup,
            verifying(1),
            0,
            &LockSlot::default(),
        )
        .unwrap();
        assert!(
            message.contains(
                "\nverified 1 chunk(s), 100 bytes: 1 mismatch(es), 0 unreadable\nbackup \
                 validity: invalid; 1 file(s) replaced by empty placeholders:\n  /a.txt"
            ),
            "got: {message}"
        );
    }

    /// A device that is not mounted must not turn the files into placeholders.
    #[test]
    fn db_restore_with_verify_refuses_if_the_stored_data_is_not_there() {
        for empty in [false, true] {
            let (_dir, repo_root, backup) = an_unknown_backup(false);
            let data = db::data_dir(&repo_root);
            let away = data.with_extension("away");
            std::fs::rename(&data, &away).unwrap();
            if empty {
                std::fs::create_dir(&data).unwrap();
            }
            let restore = || {
                try_run(
                    &repo_root,
                    false,
                    &backup,
                    verifying(1),
                    0,
                    &LockSlot::default(),
                )
            };

            let message = restore().unwrap_err();

            assert!(
                message.starts_with("error: the stored data is not available: "),
                "got: {message}"
            );
            assert!(message.contains("nothing was changed"), "got: {message}");
            if empty {
                std::fs::remove_dir(&data).unwrap();
            }
            std::fs::rename(&away, &data).unwrap();
            let repo = db::open_repository(&repo_root).unwrap();
            assert!(repo.resolve_path("/c.txt").unwrap().is_some());
            drop(repo);
            assert!(restore().unwrap().contains("backup validity: valid"));
        }
    }

    fn done(reason: db::UnknownReason) -> db::Verification {
        db::Verification::Done {
            reason,
            chunks: 1,
            bytes: 100,
            mismatches: 0,
            unreadable: 0,
        }
    }

    #[test]
    fn the_note_on_a_replaced_record_names_its_case() {
        assert_eq!(
            replaced_record_note(&done(db::UnknownReason::ForeignRecord)),
            "\nnote: the overwrite record is not the one the replaced metadata named; the restored \
             metadata counts it as older than itself, so every other backup now has the answer \
             unknown, and the next write session replaces the record"
        );
        assert_eq!(
            replaced_record_note(&done(db::UnknownReason::OlderRecord)),
            "\nnote: the overwrite record is an older copy of itself, so every other backup now \
             has the answer unknown, and the next write session replaces the record"
        );
    }

    #[test]
    fn a_refusal_after_a_read_error_names_it_before_the_maximum() {
        let err = db::Error::BackupInvalid {
            live_paths: vec!["/a.txt".to_string()],
            verification: db::Verification::Done {
                reason: db::UnknownReason::OtherRecord,
                chunks: 1,
                bytes: 100,
                mismatches: 0,
                unreadable: 1,
            },
        };
        let message = refusal(&err);
        assert!(
            message.contains(
                "\nverified 1 chunk(s), 100 bytes: 0 mismatch(es), 1 unreadable\nnote: a read \
                 error can be temporary; restoring again reads these chunks again\nPass \
                 --max-affected-files 1 "
            ),
            "got: {message}"
        );
    }

    #[test]
    fn the_progress_line_names_done_and_total() {
        let dir = tempfile::tempdir().unwrap();
        let store = store::ByteStore::new(dir.path(), false);
        let chunks: Vec<db::ChunkLocation> = [(0u64, 0x11u8), (100, 0x22)]
            .iter()
            .map(|&(start, fill)| {
                let bytes = [fill; 100];
                store.write(start, &bytes).unwrap();
                db::ChunkLocation {
                    hash: blake3::hash(&bytes).as_bytes()[..HASH_WIDTH].to_vec(),
                    length: 100,
                    extents: vec![(start, start + 100)],
                }
            })
            .collect();
        let mut out = Vec::new();
        {
            let mut verifier = StoreVerifier::new(store, &mut out, Duration::ZERO);
            db::Verifier::start(&mut verifier, 2, 200);
            for chunk in &chunks {
                assert_eq!(db::Verifier::verify_chunk(&mut verifier, chunk), Ok(true));
            }
        }
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "verifying: 1/2 chunk(s), 100 bytes/200 bytes\n\
             verifying: 2/2 chunk(s), 200 bytes/200 bytes\n"
        );
    }

    fn setup() -> (db::Repository, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .unwrap();
        let repo = db::open_repository(&repo_root).unwrap();
        (repo, dir)
    }

    #[test]
    fn try_run_gives_an_actionable_message_when_the_default_path_holds_no_repository() {
        let repo_path = std::env::temp_dir().join("dfs-db-restore-test-no-default-repository-here");
        let backup_path = std::env::temp_dir().join("dfs-db-restore-test-backup.sqlite3");
        std::fs::write(&backup_path, b"irrelevant - fails before this is opened").unwrap();

        let message = try_run(
            &repo_path,
            true,
            &backup_path,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect_err("must fail - repo_path holds no repository");
        assert!(
            message.contains("no repository"),
            "expected the actionable default-path message, got: {message}"
        );
        let _ = std::fs::remove_file(&backup_path);
    }

    #[test]
    fn try_run_refuses_a_backup_path_that_does_not_exist() {
        let (repo, dir) = setup();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let missing_backup = dir.path().join("does-not-exist.sqlite3");

        let message = try_run(
            &repo_root,
            false,
            &missing_backup,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect_err("must fail - the backup file does not exist");
        assert!(message.contains("does not exist"));
    }

    #[test]
    fn try_run_restores_the_backed_up_metadata_over_the_live_repository() {
        let (repo, dir) = setup();
        repo.mkdir(0, "before-backup", 1_700_000_000_000).unwrap();
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
        repo.mkdir(0, "after-backup", 1_700_000_100_000).unwrap();
        drop(repo);
        let repo_root = dir.path().join("repo");

        let message = try_run(
            &repo_root,
            false,
            &backup_path,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect("restore must succeed");
        assert!(message.contains("restored repository metadata"));

        let repo = db::open_repository(&repo_root).unwrap();
        assert!(repo.resolve_path("/before-backup").unwrap().is_some());
        assert!(repo.resolve_path("/after-backup").unwrap().is_none());
    }

    #[test]
    fn try_run_notes_a_replaced_open_write_session() {
        let (repo, dir) = setup();
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "in-session", 1_700_000_100_000).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        drop(repo);
        let repo_root = dir.path().join("repo");

        let message = try_run(
            &repo_root,
            false,
            &backup_path,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect("restore must succeed");
        assert!(
            message.contains(
                "note: the replaced metadata had an open write session; its recovery check no \
                 longer runs"
            ),
            "got: {message}"
        );
    }

    #[test]
    fn try_run_notes_a_replaced_metadata_it_could_not_read() {
        let (repo, dir) = setup();
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
        drop(repo);
        let repo_root = dir.path().join("repo");
        for entry in std::fs::read_dir(db::meta_dir(&repo_root)).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "sqlite3") {
                std::fs::write(&path, b"not a database").unwrap();
            }
        }

        let message = try_run(
            &repo_root,
            false,
            &backup_path,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect("restore must succeed");
        assert!(
            message.contains(
                "note: the replaced metadata could not be read; if it had an open write session, \
                 its recovery check no longer runs"
            ),
            "got: {message}"
        );
    }

    #[test]
    fn try_run_notes_a_restored_open_write_session() {
        let (repo, dir) = setup();
        repo.begin_groups().unwrap();
        repo.mkdir(0, "in-session", 1_700_000_100_000).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let backup_path = dir.path().join("backup.sqlite3");
        db::open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup_path)
            .unwrap();

        let message = try_run(
            &repo_root,
            false,
            &backup_path,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect("restore must succeed");
        assert!(
            message.contains(
                "note: the restored metadata has an open write session; the recovery check runs \
                 before the next write session"
            ),
            "got: {message}"
        );
    }

    #[test]
    fn try_run_refuses_a_file_that_is_not_a_dedupfs_backup() {
        let (repo, dir) = setup();
        repo.mkdir(0, "still-here", 1_700_000_000_000).unwrap();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let bogus_backup = dir.path().join("bogus.sqlite3");
        std::fs::write(&bogus_backup, b"not a database").unwrap();

        let message = try_run(
            &repo_root,
            false,
            &bogus_backup,
            Choices::default(),
            0,
            &LockSlot::default(),
        )
        .expect_err("must fail - not a genuine backup");
        assert!(message.contains("does not look like"));

        let repo = db::open_repository(&repo_root).unwrap();
        assert!(
            repo.resolve_path("/still-here").unwrap().is_some(),
            "a refused restore must leave the live repository untouched"
        );
    }
}
