//! Tells the user when a command opens a repository whose "write session open" flag is set
//! (DESIGN-DURABILITY-005 in `docs/design/durable-group-commit.md`, REQ-RELIABILITY-003).

/// The warning for a repository with the flag set, `None` without it. The flag is also set while
/// another process runs a write session, which a reading command cannot tell apart from an abrupt
/// end, so the text names both.
pub(crate) fn open_session_warning(repo: &db::Repository) -> Result<Option<String>, db::Error> {
    Ok(repo.write_session_open()?.then(|| WARNING.to_string()))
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

/// The warnings for what building the free space found about the overwrite record
/// (DESIGN-MAINTENANCE-004 in `docs/design/stale-backup-detection.md`), one line each.
pub(crate) fn space_warnings(report: &db::SpaceReport) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Some(reason) = &report.record_replaced {
        warnings.push(format!(
            "warning: {reason}. A new overwrite record was created, so the validity of every \
             earlier metadata backup is unknown."
        ));
    }
    if report.horizon_raised_by_size {
        warnings.push(
            "warning: the overwrite record reached its size limit and dropped entries younger \
             than six months. The validity of metadata backups from before that point is unknown."
                .to_string(),
        );
    }
    warnings
}

/// Builds the free space of a write session and prints [`space_warnings`] to stderr.
pub(crate) fn load_free_space(repo: &db::Repository) -> Result<(), db::Error> {
    for warning in space_warnings(&repo.load_free_space()?) {
        eprintln!("{warning}");
    }
    Ok(())
}

/// The warning for a write session on a file system that cannot flush directories
/// (DESIGN-STORE-007 in `docs/design/byte-store.md`), `None` where it can.
fn directory_flush_warning(can_flush_directories: bool) -> Option<&'static str> {
    (!can_flush_directories).then_some(
        "warning: the storage of this repository does not allow flushing directories, as on many \
         network drives. After a power loss there, data that was already stored can be missing.",
    )
}

/// Prints [`directory_flush_warning`] to stderr. Call it once per write session.
pub(crate) fn warn_if_directories_cannot_be_flushed(store: &store::ByteStore) {
    if let Some(warning) = directory_flush_warning(store.can_flush_directories()) {
        eprintln!("{warning}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_flush_warning_names_the_risk() {
        assert_eq!(directory_flush_warning(true), None);
        assert_eq!(
            directory_flush_warning(false),
            Some(
                "warning: the storage of this repository does not allow flushing directories, as on many \
         network drives. After a power loss there, data that was already stored can be missing."
            )
        );
    }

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

    #[test]
    fn space_warnings_name_the_consequence_for_older_backups() {
        assert!(space_warnings(&db::SpaceReport::default()).is_empty());
        let report = db::SpaceReport {
            record_replaced: Some("the overwrite record is missing".to_string()),
            horizon_raised_by_size: true,
        };
        assert_eq!(
            space_warnings(&report),
            vec![
                "warning: the overwrite record is missing. A new overwrite record was created, \
                 so the validity of every earlier metadata backup is unknown."
                    .to_string(),
                "warning: the overwrite record reached its size limit and dropped entries \
                 younger than six months. The validity of metadata backups from before that \
                 point is unknown."
                    .to_string(),
            ]
        );
    }
}
