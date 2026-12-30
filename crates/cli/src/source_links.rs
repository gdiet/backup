//! How `dfs ingest` treats symbolic links and Windows junctions in its sources (REQ-INGEST-009 in
//! `requirements/functional/ingest.md`, DESIGN-INGEST-002 in `docs/design/ingest-links.md`).

use std::fs::{self, Metadata};
use std::path::{Path, PathBuf};

/// The links that were followed to reach a directory of a source.
#[derive(Debug, Clone, Default)]
pub(crate) struct FollowedLinks {
    /// For each link, the real path of the directory that holds it.
    holders: Vec<PathBuf>,
}

/// What becomes of a link.
#[derive(Debug)]
pub(crate) enum Link {
    /// The link is imported as the file or directory it leads to, which has this metadata.
    Follow(Metadata, FollowedLinks),
    /// The link is only listed, with this line.
    List(String),
    /// The link is a skipped item, with this warning.
    Skip(String),
}

impl FollowedLinks {
    /// Decides about `link`, which was found inside a source. `metadata` is that of the link
    /// itself.
    pub(crate) fn found(&self, link: &Path, metadata: &Metadata) -> Link {
        // Checked first: such a link needs no working target, and its target is not reported.
        if is_hidden_system(metadata) {
            return Link::List(format!(
                "{}: a hidden system link, as Windows creates them for old programs",
                link.display()
            ));
        }
        let target = match target_metadata(link) {
            Ok(target) => target,
            Err(warning) => return Link::Skip(warning),
        };
        if !target.is_dir() {
            return Link::Follow(target, self.clone());
        }
        let holder = link.parent().unwrap_or(Path::new("."));
        let (target_path, holder) = match (fs::canonicalize(link), fs::canonicalize(holder)) {
            (Ok(target_path), Ok(holder)) => (target_path, holder),
            (Err(err), _) | (_, Err(err)) => return Link::Skip(warning(link, &err)),
        };
        let mut links = self.clone();
        links.holders.push(holder);
        // Every loop enters a directory again that is already being imported. All of these are the
        // holders and directories above them.
        if links
            .holders
            .iter()
            .any(|holder| holder.starts_with(&target_path))
        {
            return Link::List(format!(
                "{}: leads to a directory that contains the link",
                link.display()
            ));
        }
        Link::Follow(target, links)
    }
}

/// Decides about `link`, which was named as a source. It is always followed. A loop back to it ends
/// at the first link inside it that leads to a directory above.
pub(crate) fn named(link: &Path) -> Link {
    match target_metadata(link) {
        Ok(target) => Link::Follow(target, FollowedLinks::default()),
        Err(warning) => Link::Skip(warning),
    }
}

/// The metadata of what an import of `path`, found inside a source, stores. `None` if there is
/// nothing to store. A loop is not detected here.
pub(crate) fn metadata_to_import(path: &Path) -> Option<Metadata> {
    let metadata = fs::symlink_metadata(path).ok()?;
    if !metadata.is_symlink() {
        Some(metadata)
    } else if is_hidden_system(&metadata) {
        None
    } else {
        fs::metadata(path).ok()
    }
}

/// Whether the link at `path` with the metadata `metadata` leads to a directory. On Windows, the
/// link itself tells, even if its target is missing.
pub(crate) fn leads_to_directory(path: &Path, metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        let _ = path;
        metadata.file_type().is_symlink_dir()
    }
    #[cfg(not(windows))]
    {
        let _ = metadata;
        fs::metadata(path).is_ok_and(|target| target.is_dir())
    }
}

/// The metadata of what `link` leads to, or the warning that there is nothing to import.
fn target_metadata(link: &Path) -> Result<Metadata, String> {
    fs::metadata(link).map_err(|err| warning(link, &err))
}

fn warning(link: &Path, err: &std::io::Error) -> String {
    match fs::read_link(link) {
        Ok(target) => format!(
            "{}: the link leads to {}: {err}",
            link.display(),
            target.display()
        ),
        Err(_) => format!("{}: {err}", link.display()),
    }
}

/// Whether both the "hidden" and the "system" attribute are set. Windows sets both on the junctions
/// it creates, such as `Documents\My Music`, and `mklink` sets neither.
fn is_hidden_system(metadata: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_HIDDEN: u32 = 0x2;
        const FILE_ATTRIBUTE_SYSTEM: u32 = 0x4;
        const BOTH: u32 = FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_SYSTEM;
        metadata.file_attributes() & BOTH == BOTH
    }
    #[cfg(not(windows))]
    {
        let _ = metadata;
        false
    }
}
