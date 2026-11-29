//! End-to-end check of REQ-OPERABILITY-009: an explicitly given, potentially dangerous option makes
//! the real binary print its one warning line on stderr, and the command still runs.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const POINTER: &str = "(see \"Potentially dangerous options\" in the manual)";

fn dfs(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_dfs"))
        .args(args)
        .output()
        .expect("dfs starts")
}

fn ok(output: Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(output.status.success(), "dfs failed: {stderr}");
    stderr
}

fn repo_with_one_ingest(dir: &Path) -> String {
    let repo = dir.join("repo");
    let source = dir.join("src");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("a.txt"), b"hello").unwrap();
    let repo = repo.to_str().unwrap().to_string();
    ok(dfs(&["create-repo", "--repository", &repo]));
    ok(dfs(&[
        "ingest",
        "--repository",
        &repo,
        source.to_str().unwrap(),
        "/+first",
    ]));
    repo
}

/// On a medium the process can write to, the option has no effect and is refused, so it does not
/// warn either.
#[test]
fn an_unnecessary_assume_read_only_medium_is_refused_without_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let repo = repo_with_one_ingest(dir.path());
    let output = dfs(&["list", "--repository", &repo, "--assume-read-only-medium"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(!stderr.contains("warning:"), "{stderr}");
}

/// A repository whose `meta/` directory the process cannot write to opens only with the option,
/// and then warns. Unix only: a read-only directory attribute on Windows does not stop SQLite from
/// creating its files there.
#[cfg(unix)]
#[test]
fn assume_read_only_medium_warns_when_it_takes_effect() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let repo = repo_with_one_ingest(dir.path());
    let meta = Path::new(&repo).join("meta");
    fs::set_permissions(&meta, fs::Permissions::from_mode(0o555)).unwrap();
    let output = dfs(&["list", "--repository", &repo, "--assume-read-only-medium"]);
    fs::set_permissions(&meta, fs::Permissions::from_mode(0o755)).unwrap();
    let stderr = ok(output);
    assert!(
        stderr.contains("warning: --assume-read-only-medium: "),
        "{stderr}"
    );
    assert!(stderr.contains(POINTER), "{stderr}");
}

#[test]
fn an_option_not_given_does_not_warn() {
    let dir = tempfile::tempdir().unwrap();
    let repo = repo_with_one_ingest(dir.path());
    let stderr = ok(dfs(&["list", "--repository", &repo]));
    assert!(!stderr.contains("warning:"), "{stderr}");
}

#[test]
fn force_reference_warns_on_stderr_and_the_ingest_runs() {
    let dir = tempfile::tempdir().unwrap();
    let repo = repo_with_one_ingest(dir.path());
    let source = dir.path().join("src");
    let stderr = ok(dfs(&[
        "ingest",
        "--repository",
        &repo,
        "--reference",
        "/first",
        "--force-reference",
        source.to_str().unwrap(),
        "/+second",
    ]));
    assert!(stderr.contains("warning: --force-reference: "), "{stderr}");
    assert!(stderr.contains(POINTER), "{stderr}");
}
