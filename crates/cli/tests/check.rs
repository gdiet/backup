//! End-to-end check of `dfs check` (REQ-INTEGRITY-001): its exit codes, what it records, and how it
//! deals with a locked, a damaged and a write-protected repository. Also covers that a metadata
//! backup refuses a damaged database.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Runs `dfs` with `--repository` after the subcommand. Returns the exit code, stdout and stderr.
fn dfs(repo: &Path, args: &[&str]) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_dfs"))
        .arg(args[0])
        .arg("--repository")
        .arg(repo)
        .args(&args[1..])
        .output()
        .expect("dfs starts");
    (
        output.status.code().expect("dfs exits on its own"),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// A repository with the files `/a.txt` and `/d/b.txt`.
fn new_repo() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    assert_eq!(dfs(&repo, &["create-repo"]).0, 0);
    let source = dir.path().join("source");
    fs::create_dir_all(source.join("d")).unwrap();
    fs::write(source.join("a.txt"), b"hello a").unwrap();
    fs::write(source.join("d/b.txt"), b"hello b").unwrap();
    let source = source.to_str().unwrap();
    let (code, _, stderr) = dfs(
        &repo,
        &[
            "ingest",
            &format!("{source}/a.txt"),
            &format!("{source}/d"),
            "/",
        ],
    );
    assert_eq!(code, 0, "{stderr}");
    (dir, repo)
}

fn data_file(repo: &Path) -> PathBuf {
    repo.join("data/00/00/0000000000")
}

fn database(repo: &Path) -> PathBuf {
    repo.join("meta/repository.sqlite3")
}

/// Replaces `from` in the stored data by `to`, which must have the same length.
fn change_data(repo: &Path, from: &[u8], to: &[u8]) {
    let mut data = fs::read(data_file(repo)).unwrap();
    let at = data
        .windows(from.len())
        .position(|window| window == from)
        .expect("the data is stored as it is");
    data[at..at + from.len()].copy_from_slice(to);
    fs::write(data_file(repo), data).unwrap();
}

#[test]
fn exit_codes() {
    let (_dir, repo) = new_repo();
    let (code, stdout, _) = dfs(&repo, &["check"]);
    assert_eq!(code, 0);
    assert_eq!(
        stdout,
        "the metadata database is intact\nchecked 14 bytes in 2 chunk(s)\nno damage found\n"
    );

    change_data(&repo, b"hello b", b"jello b");
    let (code, stdout, _) = dfs(&repo, &["check"]);
    assert_eq!(code, 3);
    assert!(
        stdout.ends_with("1 damaged file(s), 1 of them found now:\nwrong data   /d/b.txt\n"),
        "{stdout}"
    );
    assert_eq!(dfs(&repo, &["check"]).0, 3, "known damage is damage");
    assert_eq!(dfs(&repo, &["check", "--quick"]).0, 3);
    assert_eq!(dfs(&repo, &["check", "/a.txt"]).0, 0);
    assert_eq!(dfs(&repo, &["check", "/d"]).0, 3);

    let (code, _, stderr) = dfs(&repo, &["check", "/missing"]);
    assert_eq!(code, 1);
    assert_eq!(stderr, "error: no such repository path: /missing\n");
    assert_eq!(dfs(&repo, &["check", "--metadata-only", "/d"]).0, 2);

    change_data(&repo, b"jello b", b"hello b");
    let (code, stdout, _) = dfs(&repo, &["check"]);
    assert_eq!(code, 0);
    assert!(
        stdout.ends_with("no damage found\n1 file(s) no longer damaged:\n/d/b.txt\n"),
        "{stdout}"
    );
}

#[test]
fn damage_events_show_the_finding_and_its_end() {
    let (_dir, repo) = new_repo();
    change_data(&repo, b"hello b", b"jello b");
    dfs(&repo, &["check"]);
    change_data(&repo, b"jello b", b"hello b");
    dfs(&repo, &["check"]);
    let (_, events, _) = dfs(&repo, &["damage-events"]);
    let events: Vec<&str> = events.lines().collect();
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(events[0].contains("verification") && events[0].contains("kept unchanged"));
    assert!(events[1].contains("no longer damaged") && events[1].ends_with("/d/b.txt"));
}

#[test]
fn a_held_lock_refuses_the_check_but_not_the_one_of_the_metadata() {
    let (_dir, repo) = new_repo();
    change_data(&repo, b"hello b", b"jello b");
    let lock = db::acquire_write_lock(&repo).unwrap();
    let (code, stdout, stderr) = dfs(&repo, &["check"]);
    assert_eq!(code, 1, "{stdout}");
    assert!(stderr.contains("dfs unlock"), "{stderr}");

    for quick in [
        &["check", "--metadata-only"][..],
        &["check", "--metadata-only", "--quick"],
    ] {
        let (code, stdout, stderr) = dfs(&repo, quick);
        assert_eq!(code, 0, "{stderr}");
        assert_eq!(
            stdout,
            "the metadata database is intact; the stored data was not checked\n"
        );
    }
    drop(lock);
}

/// Overwrites the metadata database from `offset` on, at most `len` bytes.
fn damage_database(repo: &Path, offset: usize, len: usize) {
    let mut data = fs::read(database(repo)).unwrap();
    let end = data.len().min(offset + len);
    data[offset..end].fill(0xFF);
    fs::write(database(repo), data).unwrap();
}

#[test]
fn a_damaged_database_points_to_db_restore() {
    // The header, and every page after the first two: the schema stays readable.
    for (offset, len) in [(0, 100), (4096 * 8, usize::MAX / 2)] {
        for args in [
            &["check"][..],
            &["check", "--metadata-only"],
            &["check", "/d"],
        ] {
            let (_dir, repo) = new_repo();
            damage_database(&repo, offset, len);
            let (code, stdout, stderr) = dfs(&repo, args);
            assert_eq!(code, 3, "{offset} {args:?}: {stdout}{stderr}");
            assert!(
                stdout.contains("the metadata database is damaged:\n")
                    && stdout.ends_with(
                        "Restore the metadata from a backup with dfs db-restore. The stored data \
                         was not checked.\n"
                    ),
                "{offset} {args:?}: {stdout}{stderr}"
            );
        }
    }
}

#[test]
fn a_due_recovery_check_runs_first() {
    let (_dir, repo) = new_repo();
    change_data(&repo, b"hello b", b"jello b");
    rusqlite::Connection::open(database(&repo))
        .unwrap()
        .execute("UPDATE repository_settings SET write_session_open = 1", [])
        .unwrap();

    let (code, stdout, _) = dfs(&repo, &["check"]);

    assert_eq!(code, 3);
    assert!(stdout.contains("replaced by a placeholder"), "{stdout}");
    assert!(
        stdout.ends_with("wrong data   /d/b.txt (deleted, known before)\n"),
        "{stdout}"
    );
}

/// The recovery check must not turn files into placeholders because the stored data is not there.
#[test]
fn a_missing_store_stays_untouched_when_a_recovery_check_is_due() {
    for empty in [false, true] {
        for args in [&["check"][..], &["recovery-check"]] {
            let (dir, repo) = new_repo();
            rusqlite::Connection::open(database(&repo))
                .unwrap()
                .execute("UPDATE repository_settings SET write_session_open = 1", [])
                .unwrap();
            let away = dir.path().join("away");
            fs::rename(repo.join("data"), &away).unwrap();
            if empty {
                fs::create_dir(repo.join("data")).unwrap();
            }

            let (code, stdout, stderr) = dfs(&repo, args);

            assert_eq!(code, 1, "{args:?}: {stdout}{stderr}");
            assert_eq!(dfs(&repo, &["damage-events"]).1, "no damage recorded\n");
            if empty {
                fs::remove_dir(repo.join("data")).unwrap();
            }
            fs::rename(&away, repo.join("data")).unwrap();
            let (code, stdout, stderr) = dfs(&repo, &["check"]);
            assert_eq!(code, 0, "{stdout}{stderr}");
            assert!(stdout.contains("the last write session did not end regularly"));
        }
    }
}

#[test]
fn a_missing_or_empty_database_points_to_db_restore_and_stays_as_it_is() {
    for empty in [false, true] {
        for args in [
            &["check"][..],
            &["check", "--metadata-only"],
            &["check", "/d"],
        ] {
            let (_dir, repo) = new_repo();
            fs::remove_file(database(&repo)).unwrap();
            if empty {
                fs::write(database(&repo), b"").unwrap();
            }
            let (code, stdout, stderr) = dfs(&repo, args);
            assert_eq!(code, 3, "{args:?}: {stdout}{stderr}");
            assert!(stdout.contains("dfs db-restore"), "{stdout}{stderr}");
            assert_eq!(
                fs::metadata(database(&repo)).ok().map(|m| m.len()),
                empty.then_some(0)
            );
        }
    }
}

/// SQLite copies some damage into the backup without an error, such as a changed bit in a name.
#[test]
fn a_backup_of_a_damaged_database_is_refused() {
    let (dir, repo) = new_repo();
    let target = dir.path().join("backups");
    fs::create_dir(&target).unwrap();
    let target = target.to_str().unwrap();
    let intact = fs::read(database(&repo)).unwrap();
    let refused = |case: &str| {
        let (code, stdout, stderr) = dfs(&repo, &["db-backup", target]);
        assert_eq!(code, 1, "{case}: {stdout}{stderr}");
        assert!(
            stderr.starts_with("error: the metadata database is damaged:\n")
                && stderr.ends_with(
                    "No backup was written. Restore the metadata from an earlier backup with dfs \
                     db-restore.\n"
                ),
            "{case}: {stderr}"
        );
        assert_eq!(fs::read_dir(target).unwrap().count(), 0, "{case}");
    };

    damage_database(&repo, 0, 100);
    refused("header");
    // The first pages hold the schema.
    for page in 8..intact.len() / 4096 {
        fs::write(database(&repo), &intact).unwrap();
        damage_database(&repo, page * 4096, 4096);
        refused(&format!("page {page}"));
    }
    let mut changed = intact.clone();
    let name = b"a.txt";
    let at = intact.windows(name.len()).position(|w| w == name).unwrap();
    changed[at] = b'b';
    fs::write(database(&repo), changed).unwrap();
    refused("changed bit");
    fs::write(database(&repo), b"").unwrap();
    refused("empty");
    fs::remove_file(database(&repo)).unwrap();
    refused("missing");
    assert!(!database(&repo).exists());

    fs::write(database(&repo), &intact).unwrap();
    let (code, _, stderr) = dfs(&repo, &["db-backup", target]);
    assert_eq!((code, stderr.as_str()), (0, ""));
    assert_eq!(fs::read_dir(target).unwrap().count(), 1);
}

/// Unix only: a read-only directory attribute on Windows does not stop SQLite from creating its
/// files there.
#[cfg(unix)]
#[test]
fn a_write_protected_repository_names_the_option_and_works_with_it() {
    use std::os::unix::fs::PermissionsExt;
    let (_dir, repo) = new_repo();
    change_data(&repo, b"hello b", b"jello b");
    let set_mode = |mode| {
        for path in [repo.join("meta"), repo.clone()] {
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    set_mode(0o555);
    let write_protected = fs::write(repo.join("meta/probe"), b"").is_err();
    let without = dfs(&repo, &["check"]);
    let list = dfs(&repo, &["list", "/"]);
    let with = dfs(&repo, &["check", "--assume-read-only-medium"]);
    set_mode(0o755);
    // A user with all rights, such as root in a container, can write all the same.
    if !write_protected {
        return;
    }
    let hint = "If the repository is on a read-only medium, use --assume-read-only-medium.\n";
    for (code, _, stderr) in [without, list] {
        assert_eq!(code, 1, "{stderr}");
        assert!(stderr.ends_with(hint), "{stderr}");
    }
    let (code, stdout, stderr) = with;
    assert_eq!(code, 3, "{stderr}");
    assert!(stderr.contains("warning: --assume-read-only-medium: "));
    assert!(
        stdout.contains("damage is reported but not recorded")
            && stdout.ends_with("wrong data   /d/b.txt\n"),
        "{stdout}"
    );
    assert_eq!(dfs(&repo, &["damage-events"]).1, "no damage recorded\n");
}

/// The user cannot create files in the repository, but another process has it open, so SQLite's
/// files exist and the plain read-only open works.
#[cfg(unix)]
#[test]
fn without_write_access_the_check_runs_and_records_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let (_dir, repo) = new_repo();
    change_data(&repo, b"hello b", b"jello b");
    let open = db::open_repository(&repo).unwrap();
    assert!(open.resolve_path("/a.txt").unwrap().is_some());
    let meta = repo.join("meta");
    let set_mode = |dir_mode, file_mode| {
        for entry in fs::read_dir(&meta).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                fs::set_permissions(path, fs::Permissions::from_mode(file_mode)).unwrap();
            }
        }
        for path in [&meta, &repo] {
            fs::set_permissions(path, fs::Permissions::from_mode(dir_mode)).unwrap();
        }
    };
    set_mode(0o555, 0o444);
    let write_protected = fs::write(meta.join("probe"), b"").is_err();
    let (code, stdout, stderr) = dfs(&repo, &["check"]);
    set_mode(0o755, 0o644);
    if !write_protected {
        return;
    }
    assert_eq!(code, 3, "{stdout}{stderr}");
    assert!(stdout.contains("damage is reported but not recorded"));
    assert!(open.damage_events().unwrap().is_empty());
}
