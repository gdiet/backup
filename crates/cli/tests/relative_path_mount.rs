//! End-to-end check that `dfs mount` accepts relative paths, through the real binary and a real
//! FUSE mount. libfuse changes the working directory of the process to `/` when the mount starts,
//! so a relative path that is only opened later would point to a different place. A unit test
//! cannot show that, because it needs a process of its own with a working directory of its own.

#![cfg(target_os = "linux")]

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(10);

fn dfs_in(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dfs"));
    command.current_dir(dir);
    command
}

/// A running `dfs mount`. An early end of the test unmounts it.
struct Mounted {
    child: Child,
    mount_point: PathBuf,
}

impl Mounted {
    /// Unmounts regularly, and returns whether the session succeeded and what it wrote to stderr.
    fn unmount(mut self) -> (bool, String) {
        fusermount_unmount(&self.mount_point);
        let start = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(start.elapsed() < DEADLINE, "dfs mount did not stop");
            std::thread::sleep(Duration::from_millis(50));
        };
        let mut stderr = String::new();
        self.child
            .stderr
            .take()
            .expect("stderr was piped")
            .read_to_string(&mut stderr)
            .unwrap();
        (status.success(), stderr)
    }
}

impl Drop for Mounted {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            fusermount_unmount(&self.mount_point);
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn fusermount_unmount(mount_point: &Path) {
    let _ = Command::new("fusermount3")
        .arg("-u")
        .arg(mount_point)
        .status();
}

/// Creates the repository `repo` in `dir` and mounts it there read-write at `mnt`, with relative
/// paths only.
fn mount_with_relative_paths(dir: &Path, extra_args: &[&str]) -> Mounted {
    let created = dfs_in(dir)
        .args(["create-repo", "--repository", "repo"])
        .output()
        .expect("dfs starts");
    assert!(created.status.success(), "{created:?}");
    let mount_point = dir.join("mnt");
    fs::create_dir(&mount_point).unwrap();
    let child = dfs_in(dir)
        .args(["mount", "--repository", "repo", "--read-write"])
        .args(extra_args)
        .arg("mnt")
        .stderr(Stdio::piped())
        .spawn()
        .expect("dfs starts");
    let mut mounted = Mounted { child, mount_point };
    let marker = format!(" {} fuse", mounted.mount_point.display());
    let start = Instant::now();
    while !fs::read_to_string("/proc/mounts").is_ok_and(|mounts| mounts.contains(&marker)) {
        assert!(start.elapsed() < DEADLINE, "the mount did not come up");
        assert!(
            mounted.child.try_wait().unwrap().is_none(),
            "dfs mount exited early"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    mounted
}

#[test]
fn real_mount_with_a_relative_repository_path_keeps_what_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let content = vec![0x5A_u8; 8192];
    let mounted = mount_with_relative_paths(dir.path(), &[]);
    fs::write(mounted.mount_point.join("a.bin"), &content).unwrap();
    let (success, stderr) = mounted.unmount();
    assert!(success, "{stderr}");

    let target = dir.path().join("out");
    fs::create_dir(&target).unwrap();
    let restored = dfs_in(dir.path())
        .args(["restore", "--repository", "repo", "/a.bin", "out"])
        .output()
        .expect("dfs starts");
    assert!(restored.status.success(), "{restored:?}");
    assert_eq!(fs::read(target.join("a.bin")).unwrap(), content);
    assert!(
        !dir.path().join("repo/meta/lock").exists(),
        "the write lock is removed at the end"
    );
}

#[test]
fn real_mount_with_a_relative_spill_directory_can_spill() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("spill")).unwrap();
    // More than the write cache keeps in memory with this budget, so the write has to spill.
    let content = vec![0x5A_u8; 160 * 1024 * 1024];
    let mounted = mount_with_relative_paths(
        dir.path(),
        &["--spill-directory", "spill", "--ram-budget-mb", "160"],
    );
    let written = fs::write(mounted.mount_point.join("a.bin"), &content);
    let (success, stderr) = mounted.unmount();
    assert!(written.is_ok(), "{written:?}: {stderr}");
    assert!(success, "{stderr}");
}
