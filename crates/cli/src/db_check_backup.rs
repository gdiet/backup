//! `dfs db-check-backup` - REQ-MAINTENANCE-009 in `requirements/functional/maintenance.md`. Tells
//! whether a metadata backup still matches the stored data (DESIGN-MAINTENANCE-005 in
//! `docs/design/stale-backup-detection.md`).

use std::path::Path;

/// How many affected paths the report lists before it only counts the rest.
const LISTED_PATHS: usize = 20;

/// The report, and whether the backup is valid. Needs no write lock: the check only reads.
fn try_run(
    repo_path: &Path,
    default_path_used: bool,
    backup_path: &Path,
) -> Result<(String, bool), String> {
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
    let check = db::check_backup(repo_path, backup_path).map_err(|err| format!("error: {err}"))?;
    let (mut lines, valid) = match &check.validity {
        db::Validity::Valid => (vec!["valid".to_string()], true),
        db::Validity::Invalid { live_paths, .. } => (affected_lines(live_paths), false),
        db::Validity::Unknown(reason) => (vec![format!("unknown: {reason}")], false),
    };
    // The check does not read data; it names how much a verifying restore reads
    // (DESIGN-MAINTENANCE-008 in `docs/design/stale-backup-detection.md`).
    if let db::Verification::Needed { chunks, bytes } = check.verification {
        lines.push(format!(
            "dfs db-restore --verify would read {chunks} chunk(s), {}",
            crate::stats::human_size(bytes)
        ));
    }
    lines.push(if check.session_open {
        "the backup records an open write session; it was not taken from a cleanly ended \
         repository"
            .to_string()
    } else {
        "the backup records no open write session".to_string()
    });
    Ok((lines.join("\n"), valid))
}

/// The lines for an invalid backup: the count, then the paths as in [`path_lines`].
fn affected_lines(live_paths: &[String]) -> Vec<String> {
    let mut lines = vec![format!("invalid: {} file(s) affected", live_paths.len())];
    lines.extend(path_lines(live_paths));
    lines
}

/// One line for each of the first [`LISTED_PATHS`] paths, then the number of the others, if any.
pub(crate) fn path_lines(live_paths: &[String]) -> Vec<String> {
    let mut lines: Vec<String> = live_paths
        .iter()
        .take(LISTED_PATHS)
        .map(|path| format!("  {path}"))
        .collect();
    if live_paths.len() > LISTED_PATHS {
        lines.push(format!("  and {} more", live_paths.len() - LISTED_PATHS));
    }
    lines
}

pub fn run(repo_path: &Path, default_path_used: bool, backup_path: &Path) {
    match try_run(repo_path, default_path_used, backup_path) {
        Ok((message, valid)) => {
            println!("{message}");
            if !valid {
                std::process::exit(1);
            }
        }
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;

    fn new_repo(dir: &Path) -> PathBuf {
        let repo_root = dir.join("repo");
        db::init_repository(
            &repo_root,
            db::RepositorySettings::new(20, 1_700_000_000_000),
        )
        .unwrap();
        repo_root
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

    #[test]
    fn db_check_backup_reports_a_valid_backup() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = new_repo(dir.path());
        session(&repo_root, |repo| {
            add_file(repo, "a.txt", 100, 0xA0);
        });
        let backup = dir.path().join("backup.sqlite3");
        db::open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup)
            .unwrap();
        let (message, valid) = try_run(&repo_root, false, &backup).unwrap();
        assert!(valid);
        assert_eq!(message, "valid\nthe backup records no open write session");
    }

    #[test]
    fn db_check_backup_lists_the_affected_files_and_fails() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = new_repo(dir.path());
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
        let (message, valid) = try_run(&repo_root, false, &backup).unwrap();
        assert!(!valid);
        assert_eq!(
            message,
            "invalid: 1 file(s) affected\n  /a.txt\nthe backup records no open write session"
        );
    }

    #[test]
    fn an_affected_file_list_is_cut_after_twenty_paths() {
        let paths: Vec<String> = (0..25).map(|i| format!("/f{i:02}")).collect();
        let lines = affected_lines(&paths);
        assert_eq!(lines.len(), 22);
        assert_eq!(lines[0], "invalid: 25 file(s) affected");
        assert_eq!(lines[20], "  /f19");
        assert_eq!(lines[21], "  and 5 more");
    }

    #[test]
    fn db_check_backup_reports_an_unknown_validity_with_its_reason() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = new_repo(dir.path());
        session(&repo_root, |repo| {
            add_file(repo, "a.txt", 100, 0xA0);
        });
        let backup = dir.path().join("backup.sqlite3");
        db::open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup)
            .unwrap();
        std::fs::remove_file(repo_root.join("overwrite-record")).unwrap();
        let (message, valid) = try_run(&repo_root, false, &backup).unwrap();
        assert!(!valid);
        assert!(
            message.starts_with("unknown: the repository has no overwrite record\n"),
            "{message}"
        );
    }

    #[test]
    fn db_check_backup_names_the_amount_a_restore_reads() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = new_repo(dir.path());
        session(&repo_root, |repo| {
            add_file(repo, "a.txt", 100, 0xA0);
        });
        let backup = dir.path().join("backup.sqlite3");
        db::open_repository(&repo_root)
            .unwrap()
            .backup_metadata(&backup)
            .unwrap();
        std::fs::remove_file(repo_root.join("overwrite-record")).unwrap();
        let (message, valid) = try_run(&repo_root, false, &backup).unwrap();
        assert!(!valid);
        assert!(
            message.contains("\ndfs db-restore --verify would read 1 chunk(s), 100 bytes\n"),
            "{message}"
        );
    }
    #[test]
    fn db_check_backup_refuses_a_missing_backup_file() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = new_repo(dir.path());
        let message = try_run(&repo_root, false, &dir.path().join("missing")).unwrap_err();
        assert!(message.contains("does not exist"), "{message}");
    }
}
