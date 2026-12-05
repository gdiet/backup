//! `dfs db-restore` - REQ-MAINTENANCE-002 in `requirements/functional/maintenance.md`. Restores a
//! repository's metadata from a prior REQ-MAINTENANCE-001 backup file, wholesale-replacing the
//! live metadata store, without mounting.

use std::path::Path;

/// The consequence of `--restore-unknown-validity`.
pub const RESTORE_UNKNOWN_VALIDITY_CONSEQUENCE: &str =
    "the restored metadata may resolve files to overwritten data";

/// How the restore deals with a backup that is not known to be valid (DESIGN-MAINTENANCE-006 in
/// `docs/design/stale-backup-detection.md`).
#[derive(Debug, Clone, Copy, Default)]
pub struct Choices {
    /// `--max-affected-files`.
    pub max_affected_files: usize,
    /// `--restore-unknown-validity`.
    pub restore_unknown_validity: bool,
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
        restore_unknown: choices.restore_unknown_validity,
        empty_content_hash: crate::settle::empty_content_hash().to_vec(),
        time_millis,
    };
    let report =
        db::restore_metadata(repo_path, backup_path, &options).map_err(|err| match err {
            db::Error::BackupInvalid { affected_files } => format!(
                "error: {err}\nPass --max-affected-files {affected_files} to restore it with these \
             files replaced by empty placeholders; dfs db-check-backup lists them."
            ),
            db::Error::BackupValidityUnknown { .. } => format!(
                "error: {err}\nRestoring it may resolve files to overwritten data. Pass \
             --restore-unknown-validity to restore it anyway."
            ),
            err => format!("error: {err}"),
        })?;
    let mut message = format!(
        "restored repository metadata from {}",
        backup_path.display()
    );
    match &report.validity {
        db::Validity::Valid => message.push_str("\nbackup validity: valid"),
        db::Validity::Unknown(reason) => message.push_str(&format!(
            "\nbackup validity: unknown ({reason}); restored as it is"
        )),
        db::Validity::Invalid { .. } => {
            message.push_str(&invalid_validity_line(&report.placeholders));
        }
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
    if choices.restore_unknown_validity {
        crate::dangerous_option::warn(
            "--restore-unknown-validity",
            RESTORE_UNKNOWN_VALIDITY_CONSEQUENCE,
        );
    }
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

    /// For the tests that are not about the validity check: their repositories have no overwrite
    /// record, so their backups are of unknown validity.
    const ANY_VALIDITY: Choices = Choices {
        max_affected_files: 0,
        restore_unknown_validity: true,
    };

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
             the backup was taken\nPass --max-affected-files 1 to restore it with these files \
             replaced by empty placeholders; dfs db-check-backup lists them."
        );
    }

    #[test]
    fn db_restore_lists_the_placeholders_within_the_maximum() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        let choices = Choices {
            max_affected_files: 1,
            restore_unknown_validity: false,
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

    #[test]
    fn db_restore_names_the_option_for_a_backup_of_unknown_validity() {
        let (repo, dir) = setup();
        let backup_path = dir.path().join("backup.sqlite3");
        repo.backup_metadata(&backup_path).unwrap();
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
        .unwrap_err();
        assert_eq!(
            message,
            "error: the validity of the backup is unknown: the repository has no overwrite \
             record\nRestoring it may resolve files to overwritten data. Pass \
             --restore-unknown-validity to restore it anyway."
        );
        let message = try_run(
            &repo_root,
            false,
            &backup_path,
            ANY_VALIDITY,
            0,
            &LockSlot::default(),
        )
        .unwrap();
        assert!(
            message.contains(
                "backup validity: unknown (the repository has no overwrite record); restored as \
                 it is"
            ),
            "got: {message}"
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
            ANY_VALIDITY,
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
            ANY_VALIDITY,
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
            ANY_VALIDITY,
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
            ANY_VALIDITY,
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
            ANY_VALIDITY,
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
            ANY_VALIDITY,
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
            ANY_VALIDITY,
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
