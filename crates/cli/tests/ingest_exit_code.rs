//! End-to-end check of REQ-INGEST-004: a caller can tell from the exit code alone whether an
//! ingest imported everything, skipped some source files, or failed.

use std::path::Path;
use std::process::Command;

fn dfs(args: &[&str]) -> (i32, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_dfs"))
        .args(args)
        .output()
        .expect("dfs starts");
    let text = [output.stdout, output.stderr].concat();
    (
        output.status.code().expect("dfs exits on its own"),
        String::from_utf8_lossy(&text).into_owned(),
    )
}

fn new_repo(dir: &Path) -> String {
    let repo = dir.join("repo").to_str().unwrap().to_string();
    let (code, text) = dfs(&["create-repo", "--repository", &repo]);
    assert_eq!(code, 0, "{text}");
    std::fs::write(dir.join("a.txt"), b"hello").unwrap();
    repo
}

#[test]
fn an_ingest_that_imports_everything_exits_with_0() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let source = dir.path().join("a.txt");
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &repo,
        source.to_str().unwrap(),
        "/",
    ]);
    assert_eq!(code, 0, "{text}");
}

#[test]
fn an_ingest_that_skips_a_source_exits_with_3() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let source = dir.path().join("a.txt");
    let missing = dir.path().join("missing.txt");
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &repo,
        missing.to_str().unwrap(),
        source.to_str().unwrap(),
        "/",
    ]);
    assert_eq!(code, 3, "{text}");
    assert!(text.contains("imported 1 file(s) into /"), "{text}");
    assert!(text.contains("missing.txt"), "{text}");
}

#[test]
fn an_ingest_that_fails_exits_with_1() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let source = dir.path().join("a.txt");
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &repo,
        source.to_str().unwrap(),
        "/no-such-directory",
    ]);
    assert_eq!(code, 1, "{text}");
}

/// Windows creates junctions in user profiles on its own. A link inside a source must therefore
/// not hide whether anything could not be read.
#[cfg(unix)]
#[test]
fn a_link_inside_a_source_is_reported_but_exits_with_0() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let source = dir.path().join("src");
    std::fs::create_dir(&source).unwrap();
    std::os::unix::fs::symlink("../a.txt", source.join("link")).unwrap();
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &repo,
        source.to_str().unwrap(),
        "/",
    ]);
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("1 link(s) not imported:\n"), "{text}");
    assert!(text.contains("src/link"), "{text}");
}

#[cfg(unix)]
#[test]
fn a_link_named_as_the_source_exits_with_3() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let link = dir.path().join("link");
    std::os::unix::fs::symlink("a.txt", &link).unwrap();
    let (code, text) = dfs(&["ingest", "--repository", &repo, link.to_str().unwrap(), "/"]);
    assert_eq!(code, 3, "{text}");
}

/// The Windows shells pass a wildcard on as it is (REQ-INGEST-008).
#[cfg(windows)]
#[test]
fn a_wildcard_is_resolved_on_windows() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let source = dir.path().join("*.TXT");
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &repo,
        source.to_str().unwrap(),
        "/",
    ]);
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("imported 1 file(s) into /"), "{text}");
}

/// Elsewhere the shell resolves wildcards, and `*` is an ordinary character of a file name.
#[cfg(unix)]
#[test]
fn a_file_named_like_a_wildcard_is_imported_as_such() {
    let dir = tempfile::tempdir().unwrap();
    let repo = new_repo(dir.path());
    let source = dir.path().join("*.txt");
    std::fs::write(&source, b"star").unwrap();
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &repo,
        source.to_str().unwrap(),
        "/",
    ]);
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("imported 1 file(s) into /"), "{text}");
}
