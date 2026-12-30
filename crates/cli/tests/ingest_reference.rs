//! End-to-end check of the wildcards in `--reference` (REQ-INGEST-010).

use std::fs;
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

/// A repeated backup names the previous one with a pattern that its own target matches as well.
#[test]
fn a_repeated_backup_finds_the_previous_one() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo").to_str().unwrap().to_string();
    let (code, text) = dfs(&["create-repo", "--repository", &repo]);
    assert_eq!(code, 0, "{text}");
    let source = dir.path().join("src");
    fs::create_dir(&source).unwrap();
    for name in ["a.txt", "b.txt", "c.txt"] {
        fs::write(source.join(name), name).unwrap();
    }
    let source = source.to_str().unwrap();
    for target in ["+backup/!1", "+backup/!2"] {
        let (code, text) = dfs(&["ingest", "--repository", &repo, source, target]);
        assert_eq!(code, 0, "{text}");
    }

    let backup = |target: &str| {
        dfs(&[
            "ingest",
            "--repository",
            &repo,
            "--reference",
            "/backup/*",
            source,
            target,
        ])
    };
    let (code, text) = backup("/backup/!3");
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("reference: /backup/2\n"), "{text}");

    // A refused reference leaves no new target behind, so the same command can run again.
    fs::remove_dir_all(source).unwrap();
    fs::create_dir(source).unwrap();
    for name in ["x", "y", "z"] {
        fs::write(std::path::Path::new(source).join(name), name).unwrap();
    }
    for _ in 0..2 {
        let (code, text) = backup("/backup/!4");
        assert_eq!(code, 1, "{text}");
        assert!(
            text.contains("reference /backup/3 does not correspond"),
            "{text}"
        );
    }
}
