//! Tells the user when a command opens a repository whose "write session open" flag is set
//! (DESIGN-DURABILITY-005 in `docs/design/durable-group-commit.md`, REQ-RELIABILITY-003).

/// The warning for a repository with the flag set, `None` without it. The flag is also set while
/// another process runs a write session, which a reading command cannot tell apart from an abrupt
/// end, so the text names both.
pub(crate) fn open_session_warning(repo: &db::Repository) -> Result<Option<String>, db::Error> {
    Ok(repo.write_session_open()?.map(|_| WARNING.to_string()))
}

const WARNING: &str = "warning: a write session of this repository is running, or the last one \
                       did not end regularly. In the second case, the repository is possibly \
                       damaged, and the recovery check runs before the next ingest or read-write \
                       mount, or with dfs recovery-check.";

/// Prints [`open_session_warning`] to stderr. A failure to read the flag is not reported here:
/// the command's own work meets the same failure and reports it.
pub(crate) fn warn_if_session_open(repo: &db::Repository) {
    if let Ok(Some(warning)) = open_session_warning(repo) {
        eprintln!("{warning}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_session_warning_names_both_possibilities() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("repo");
        db::init_repository(&root, db::RepositorySettings::new(20, 1_700_000_000_000)).unwrap();
        let repo = db::open_repository(&root).unwrap();
        assert_eq!(open_session_warning(&repo).unwrap(), None);

        repo.begin_groups().unwrap();
        repo.mkdir(0, "a", 1).unwrap();
        repo.end_group(|| Ok(())).unwrap();
        assert_eq!(
            open_session_warning(&repo).unwrap().as_deref(),
            Some(
                "warning: a write session of this repository is running, or the last one did \
                 not end regularly. In the second case, the repository is possibly damaged, and \
                 the recovery check runs before the next ingest or read-write mount, or with dfs \
                 recovery-check."
            )
        );
    }
}
