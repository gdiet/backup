//! `dfs db-backup` - REQ-MAINTENANCE-001 in `requirements/functional/maintenance.md`. Backs up a
//! repository's metadata to a fresh, timestamped, self-contained SQLite file in a target directory,
//! without mounting. A damaged database is refused (DESIGN-INTEGRITY-008 in
//! `docs/design/integrity-check.md`).

use std::path::Path;

use crate::time_format::format_deletion_suffix;

/// The error message for a damaged database with these findings.
fn damaged(findings: &[String]) -> String {
    format!(
        "error: the metadata database is damaged:\n{}\nNo backup was written. Restore the metadata \
         from an earlier backup with dfs db-restore.",
        findings.join("\n")
    )
}

fn message(err: &db::Error) -> String {
    if err.is_database_damage() {
        damaged(&[err.to_string()])
    } else {
        format!("error: {err}")
    }
}

fn try_run(
    repo_path: &Path,
    default_path_used: bool,
    target_dir: &Path,
    time_millis: i64,
    assume_read_only_medium: bool,
) -> Result<String, String> {
    if !target_dir.is_dir() {
        return Err(format!(
            "error: target {} is not a directory",
            target_dir.display()
        ));
    }

    if db::ensure_repository_exists(repo_path).is_ok() {
        if let Some(problem) = db::missing_metadata_database(repo_path) {
            return Err(damaged(&[problem.to_string()]));
        }
        // Only for speed. If it fails, opening the repository reports the reason.
        let _ = db::read_ahead_metadata(repo_path);
    }

    // DESIGN-METADATA-013: validates an explicit --assume-read-only-medium against what actually
    // happens, rather than trusting it blindly - see the called function's own doc comment.
    let repo = match crate::dangerous_option::open_read_only(repo_path, assume_read_only_medium) {
        Ok(repo) => repo,
        Err(db::Error::NoRepositoryHere(_)) if default_path_used => {
            return Err(format!(
                "error: no repository found at the default location ({}).\n\
                 Pass a repository path explicitly instead.",
                repo_path.display()
            ));
        }
        Err(err) => return Err(message(&err)),
    };
    crate::session_state::warn_if_session_open(&repo);
    let findings = repo.check_metadata(false).map_err(|err| message(&err))?;
    if !findings.is_empty() {
        return Err(damaged(&findings));
    }

    let target_path = target_dir.join(format!(
        "dedupfs-backup-{}.sqlite3",
        format_deletion_suffix(time_millis)
    ));
    repo.backup_metadata(&target_path)
        .map(|()| format!("backed up repository metadata to {}", target_path.display()))
        .map_err(|err| message(&err))
}

pub fn run(
    repo_path: &Path,
    default_path_used: bool,
    target_dir: &Path,
    time_millis: i64,
    assume_read_only_medium: bool,
) {
    match try_run(
        repo_path,
        default_path_used,
        target_dir,
        time_millis,
        assume_read_only_medium,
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
        let repo_path = std::env::temp_dir().join("dfs-db-backup-test-no-default-repository-here");
        let target_dir = tempfile::tempdir().unwrap();

        let message = try_run(
            &repo_path,
            true,
            target_dir.path(),
            1_700_000_100_000,
            false,
        )
        .expect_err("must fail - repo_path holds no repository");
        assert!(
            message.contains("no repository"),
            "expected the actionable default-path message, got: {message}"
        );
    }

    #[test]
    fn try_run_refuses_a_target_that_is_not_a_directory() {
        let (repo, dir) = setup();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let not_a_dir = dir.path().join("not-a-dir.txt");
        std::fs::write(&not_a_dir, b"hi").unwrap();

        let message = try_run(&repo_root, false, &not_a_dir, 1_700_000_100_000, false)
            .expect_err("must fail - the target is not a directory");
        assert!(message.contains("not a directory"));
    }

    #[test]
    fn try_run_writes_a_timestamped_self_contained_backup_file() {
        let (repo, dir) = setup();
        repo.mkdir(0, "a", 1_700_000_000_000).unwrap();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let target_dir = tempfile::tempdir().unwrap();

        let message = try_run(
            &repo_root,
            false,
            target_dir.path(),
            1_700_000_100_000,
            false,
        )
        .expect("must succeed");
        assert!(message.contains("backed up repository metadata to"));

        let entries: Vec<_> = std::fs::read_dir(target_dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(entries.len(), 1, "got: {entries:?}");
        assert!(entries[0].starts_with("dedupfs-backup-"));
        assert!(entries[0].ends_with(".sqlite3"));
    }
}
