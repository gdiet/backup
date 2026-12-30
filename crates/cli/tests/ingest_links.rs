//! End-to-end check of REQ-INGEST-009: an ingest follows symbolic links and Windows junctions,
//! except for loops and the junctions Windows creates itself.

use std::fs;
use std::path::{Path, PathBuf};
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

/// Links `link` to the directory `target`, with a junction on Windows, which needs no privileges.
fn link_dir(target: &Path, link: &Path) {
    #[cfg(unix)]
    std::os::unix::fs::symlink(target, link).unwrap();
    #[cfg(windows)]
    {
        let output = Command::new("cmd")
            .args(["/c", "mklink", "/J"])
            .args([link, target])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
}

struct Setup {
    dir: tempfile::TempDir,
    repo: String,
    /// The directory the tests ingest. It holds `own.txt`.
    source: PathBuf,
    /// A directory next to `source` that holds `sub/far.txt`.
    outside: PathBuf,
}

fn setup() -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo").to_str().unwrap().to_string();
    let (code, text) = dfs(&["create-repo", "--repository", &repo]);
    assert_eq!(code, 0, "{text}");
    let source = dir.path().join("src");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("own.txt"), b"own").unwrap();
    let outside = dir.path().join("outside");
    fs::create_dir_all(outside.join("sub")).unwrap();
    fs::write(outside.join("sub").join("far.txt"), b"far away").unwrap();
    Setup {
        dir,
        repo,
        source,
        outside,
    }
}

impl Setup {
    fn ingest(&self, source: &Path, more: &[&str]) -> (i32, String) {
        let mut args = vec!["ingest", "--repository", &self.repo];
        args.extend(more);
        args.extend([source.to_str().unwrap(), "/"]);
        dfs(&args)
    }

    /// The paths of all files in the repository whose name matches `pattern`, sorted.
    fn find(&self, pattern: &str) -> Vec<String> {
        let (code, text) = dfs(&["find", "--repository", &self.repo, pattern]);
        assert_eq!(code, 0, "{text}");
        let mut paths: Vec<String> = text
            .lines()
            .filter_map(|line| line.find('/').map(|start| line[start..].to_string()))
            .collect();
        paths.sort();
        paths
    }
}

#[test]
fn a_linked_directory_is_imported_under_the_name_of_the_link() {
    let setup = setup();
    link_dir(&setup.outside, &setup.source.join("link"));
    let (code, text) = setup.ingest(&setup.source, &[]);
    assert_eq!(code, 0, "{text}");
    assert_eq!(setup.find("far.txt"), ["/src/link/sub/far.txt"]);
}

#[test]
fn a_link_named_as_the_source_is_imported() {
    let setup = setup();
    let link = setup.dir.path().join("link");
    link_dir(&setup.outside, &link);
    let (code, text) = setup.ingest(&link, &[]);
    assert_eq!(code, 0, "{text}");
    assert_eq!(setup.find("far.txt"), ["/link/sub/far.txt"]);
}

#[cfg(unix)]
#[test]
fn a_linked_file_is_imported_with_the_content_of_its_target() {
    let setup = setup();
    let target = setup.outside.join("sub").join("far.txt");
    std::os::unix::fs::symlink(target, setup.source.join("link.txt")).unwrap();
    let (code, text) = setup.ingest(&setup.source, &[]);
    assert_eq!(code, 0, "{text}");
    let restored = setup.dir.path().join("restored");
    fs::create_dir(&restored).unwrap();
    let (code, text) = dfs(&[
        "restore",
        "--repository",
        &setup.repo,
        "/src/link.txt",
        restored.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "{text}");
    assert_eq!(fs::read(restored.join("link.txt")).unwrap(), b"far away");
}

/// For example, the junction leads to a removable disk that is not connected.
#[test]
fn a_link_without_its_target_is_a_skipped_item() {
    let setup = setup();
    let link = setup.source.join("link");
    link_dir(&setup.outside, &link);
    fs::remove_dir_all(&setup.outside).unwrap();
    for source in [&setup.source, &link] {
        let (code, text) = setup.ingest(source, &[]);
        assert_eq!(code, 3, "{text}");
        assert!(text.contains("1 warning(s)"), "{text}");
        assert!(text.contains(link.to_str().unwrap()), "{text}");
        assert!(text.contains("the link leads to"), "{text}");
        assert!(text.contains("outside"), "{text}");
    }
    assert_eq!(setup.find("own.txt"), ["/src/own.txt"]);
}

#[test]
fn a_link_to_a_directory_that_contains_it_is_listed_but_not_followed() {
    let setup = setup();
    let inner = setup.source.join("inner");
    fs::create_dir(&inner).unwrap();
    link_dir(&setup.source, &inner.join("to-source"));
    link_dir(setup.dir.path(), &inner.join("to-parent-of-source"));
    link_dir(&inner, &inner.join("to-itself"));
    let (code, text) = setup.ingest(&setup.source, &[]);
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("3 link(s) not followed:\n"), "{text}");
    assert!(
        text.contains("to-source: leads to a directory that contains the link"),
        "{text}"
    );
    assert_eq!(setup.find("own.txt"), ["/src/own.txt"]);
}

#[test]
fn a_loop_over_two_links_ends() {
    let setup = setup();
    link_dir(&setup.outside, &setup.source.join("there"));
    link_dir(&setup.source, &setup.outside.join("back"));
    let (code, text) = setup.ingest(&setup.source, &[]);
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("1 link(s) not followed:\n"), "{text}");
    assert_eq!(setup.find("own.txt"), ["/src/own.txt"]);
    assert_eq!(setup.find("far.txt"), ["/src/there/sub/far.txt"]);
}

#[test]
fn a_rule_for_directories_excludes_a_linked_directory_even_without_its_target() {
    let setup = setup();
    link_dir(&setup.outside, &setup.source.join("link"));
    fs::write(setup.source.join(".backupignore"), "link/\n").unwrap();
    let (code, text) = setup.ingest(&setup.source, &[]);
    assert_eq!(code, 0, "{text}");
    assert!(setup.find("far.txt").is_empty());
    // Elsewhere, a link does not tell whether its missing target was a directory.
    if cfg!(windows) {
        fs::remove_dir_all(&setup.outside).unwrap();
        let (code, text) = setup.ingest(&setup.source, &[]);
        assert_eq!(code, 0, "{text}");
    }
}

/// The likeness check of a reference counts a linked directory as the directory it was imported as.
#[test]
fn a_source_of_links_corresponds_to_its_earlier_ingest() {
    let setup = setup();
    for name in ["a", "b", "c", "d", "e"] {
        link_dir(&setup.outside, &setup.source.join(name));
    }
    let (code, text) = dfs(&[
        "ingest",
        "--repository",
        &setup.repo,
        setup.source.to_str().unwrap(),
        "/+first",
    ]);
    assert_eq!(code, 0, "{text}");
    let (code, text) = setup.ingest(&setup.source, &["--reference", "/first"]);
    assert_eq!(code, 0, "{text}");
}

/// Hides `link` the way Windows hides the junctions it creates.
#[cfg(windows)]
fn hide_as_system(link: &Path) {
    let output = Command::new("attrib")
        .args(["+s", "+h"])
        .arg(link)
        .arg("/L")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}

/// Without this, the likeness check of a reference refuses a small `Documents` directory.
#[cfg(windows)]
#[test]
fn hidden_system_junctions_do_not_count_as_entries_missing_in_the_reference() {
    let setup = setup();
    for name in ["My Music", "My Pictures", "My Videos"] {
        let link = setup.source.join(name);
        link_dir(&setup.outside, &link);
        hide_as_system(&link);
    }
    let source = setup.source.to_str().unwrap();
    let (code, text) = dfs(&["ingest", "--repository", &setup.repo, source, "/+first"]);
    assert_eq!(code, 0, "{text}");
    let (code, text) = setup.ingest(&setup.source, &["--reference", "/first"]);
    assert_eq!(code, 0, "{text}");
}

/// The junctions Windows creates for old programs, such as `Documents\My Music`, are both hidden
/// and system files, and their content cannot be listed.
#[cfg(windows)]
#[test]
fn a_hidden_system_junction_is_listed_but_followed_only_if_named() {
    let setup = setup();
    let link = setup.source.join("My Music");
    link_dir(&setup.outside, &link);
    hide_as_system(&link);
    let (code, text) = setup.ingest(&setup.source, &[]);
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("1 link(s) not followed:\n"), "{text}");
    assert!(
        text.contains("My Music: a hidden system link, as Windows creates them"),
        "{text}"
    );
    assert!(setup.find("far.txt").is_empty());

    let (code, text) = setup.ingest(&link, &[]);
    assert_eq!(code, 0, "{text}");
    assert_eq!(setup.find("far.txt"), ["/My Music/sub/far.txt"]);
}
