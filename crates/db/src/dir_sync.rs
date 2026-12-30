//! Makes created, renamed and removed directory entries durable. A sync of a file covers its
//! content, not its name: that is an entry of the parent directory, which needs a sync of its own
//! (DESIGN-STORE-007 in `docs/design/byte-store.md`).

use std::fs::File;
use std::io;
use std::path::Path;

/// Flushes the directory `dir` to the storage device, which makes earlier changes of its entries
/// durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    recorder::record(dir)?;
    open_dir(dir)?.sync_all()
}

/// Like [`sync_dir`], but succeeds without a flush where the file system or the permissions of
/// `dir` do not allow one. Windows, for example, refuses it for a directory on a network share.
pub(crate) fn sync_dir_where_possible(dir: &Path) -> io::Result<()> {
    match sync_dir(dir) {
        Err(err) if is_not_possible(&err) => Ok(()),
        result => result,
    }
}

/// The parent directory of `path`. The parent of a bare relative name is the current directory.
pub(crate) fn parent_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Whether `err` says that a directory cannot be flushed at all, as opposed to a flush that was
/// tried and failed.
fn is_not_possible(err: &io::Error) -> bool {
    // ERROR_INVALID_FUNCTION and ERROR_NOT_SUPPORTED, which have no `ErrorKind` of their own.
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(1 | 50)) {
        return true;
    }
    matches!(
        err.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported
    )
}

#[cfg(unix)]
fn open_dir(dir: &Path) -> io::Result<File> {
    File::open(dir)
}

#[cfg(windows)]
fn open_dir(dir: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    // FILE_FLAG_BACKUP_SEMANTICS from the Windows API (winbase.h). Without it, opening a
    // directory fails. Write access is required as well, because FlushFileBuffers (behind
    // sync_all) refuses a handle opened without GENERIC_WRITE.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)
}

/// Records every directory flush of the current thread together with the entries at that time.
/// Whether a flush makes an entry durable cannot be observed without cutting the power, but its
/// place in the order of the steps can.
#[cfg(test)]
pub(crate) mod recorder {
    use std::cell::{Cell, RefCell};
    use std::io;
    use std::path::{Path, PathBuf};

    pub(crate) struct Flush {
        pub(crate) dir: PathBuf,
        pub(crate) entries: Vec<String>,
    }

    thread_local! {
        static FLUSHES: RefCell<Vec<Flush>> = const { RefCell::new(Vec::new()) };
        static REFUSAL: Cell<Option<io::ErrorKind>> = const { Cell::new(None) };
    }

    /// Makes every later directory flush of the current thread fail with `kind`.
    pub(crate) fn refuse(kind: io::ErrorKind) {
        REFUSAL.set(Some(kind));
    }

    pub(super) fn record(dir: &Path) -> io::Result<()> {
        if let Some(kind) = REFUSAL.get() {
            return Err(kind.into());
        }
        let mut entries: Vec<String> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
            .collect();
        entries.sort();
        let dir = dir.to_path_buf();
        FLUSHES.with_borrow_mut(|flushes| flushes.push(Flush { dir, entries }));
        Ok(())
    }

    /// The flushes of `dir` since the last call, as the entries that each of them covered. Drops
    /// the recorded flushes of all other directories.
    pub(crate) fn take(dir: &Path) -> Vec<Vec<String>> {
        FLUSHES
            .take()
            .into_iter()
            .filter(|flush| flush.dir == dir)
            .map(|flush| flush.entries)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_directory_that_cannot_be_flushed_is_told_apart_from_a_failed_flush() {
        for kind in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::InvalidInput,
            io::ErrorKind::Unsupported,
        ] {
            assert!(is_not_possible(&kind.into()), "{kind:?}");
        }
        assert!(!is_not_possible(&io::ErrorKind::NotFound.into()));
        assert!(!is_not_possible(&io::Error::other("the device failed")));
    }

    #[test]
    fn a_missing_directory_is_an_error_even_where_a_flush_is_optional() {
        let dir = tempfile::tempdir().unwrap();
        sync_dir_where_possible(dir.path()).unwrap();
        sync_dir_where_possible(&dir.path().join("missing")).unwrap_err();
    }

    #[test]
    fn the_parent_of_a_bare_name_is_the_current_directory() {
        assert_eq!(parent_of(Path::new("repo")), Path::new("."));
        assert_eq!(parent_of(Path::new("a/repo")), Path::new("a"));
    }
}
