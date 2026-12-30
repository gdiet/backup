//! The validity check of a metadata backup (DESIGN-MAINTENANCE-005 in
//! `docs/design/stale-backup-detection.md`).

use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;

use rusqlite::{Connection, OpenFlags};

use crate::overwrite::{self, OverwriteRecord, RECORD_FILE, RecordError};
use crate::{Error, backup_verification, read_settings, session};

/// The result of [`check_backup`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupCheck {
    pub validity: Validity,
    /// Whether the backup records an open write session, so it was not taken from a cleanly ended
    /// repository (DESIGN-DURABILITY-005).
    pub session_open: bool,
    /// Whether the data of the backup needs reading to settle an unknown answer, or was read
    /// (DESIGN-MAINTENANCE-008).
    pub verification: Verification,
}

/// The verification of a backup whose validity the overwrite record cannot tell
/// (DESIGN-MAINTENANCE-008 in `docs/design/stale-backup-detection.md`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verification {
    /// The record answers, so nothing needs reading.
    NotNeeded,
    /// The answer is unknown. A verification reads this many chunks and bytes.
    Needed { chunks: u64, bytes: u64 },
    /// A verification settled the answer. `reason` tells why the record could not answer. The
    /// counts tell what was read, how many chunks did not match their hash, and how many could not
    /// be read. Nothing was read if the live metadata holds all data of the backup.
    Done {
        reason: UnknownReason,
        chunks: u64,
        bytes: u64,
        mismatches: u64,
        unreadable: u64,
    },
}

/// Whether the data that a metadata backup references is still in the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Validity {
    /// Nothing that the backup references was overwritten since it was taken.
    Valid,
    /// Space that the backup references was handed out again since it was taken.
    Invalid {
        /// The chunks of the backup whose extents overlap overwritten space, ascending.
        chunk_ids: Vec<i64>,
        /// The contents of the backup that use one of these chunks, ascending.
        content_ids: Vec<i64>,
        /// The paths of the live files of the backup that have one of these contents, sorted.
        live_paths: Vec<String>,
    },
    /// The repository cannot tell. This is an answer for the whole backup.
    Unknown(UnknownReason),
}

/// Why the validity of a backup is unknown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnknownReason {
    /// The repository has no overwrite record.
    NoRecord,
    /// The overwrite record cannot be read, for the given reason.
    UnreadableRecord(String),
    /// The backup was taken before the current overwrite record existed.
    OtherRecord,
    /// The backup is older than what the overwrite record still covers (six months).
    BeforeHorizon,
    /// The overwrite record is an older copy of itself: the backup or the current metadata knows
    /// sequence numbers that the record does not.
    OlderRecord,
    /// The overwrite record is not the one that the current metadata names.
    ForeignRecord,
}

impl fmt::Display for UnknownReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UnknownReason::NoRecord => write!(f, "the repository has no overwrite record"),
            UnknownReason::UnreadableRecord(reason) => {
                write!(f, "the overwrite record is unreadable: {reason}")
            }
            UnknownReason::OtherRecord => write!(
                f,
                "the backup was taken before the current overwrite record was created"
            ),
            UnknownReason::BeforeHorizon => write!(
                f,
                "the backup is older than what the overwrite record still covers"
            ),
            UnknownReason::OlderRecord => {
                write!(f, "the overwrite record is older than the metadata")
            }
            UnknownReason::ForeignRecord => write!(
                f,
                "the overwrite record is not the one the current metadata names"
            ),
        }
    }
}

/// Checks the metadata backup at `backup_path` against the overwrite record of the repository at
/// `repo_root`. Reads only, and needs no lock.
///
/// If the record cannot answer, the check tells how much a verification would read
/// ([`Verification::Needed`]). If the live metadata holds all data of the backup, nothing needs
/// reading, and the answer is [`Validity::Valid`] (DESIGN-MAINTENANCE-008).
pub fn check_backup(repo_root: &Path, backup_path: &Path) -> Result<BackupCheck, Error> {
    let invalid_backup = || Error::InvalidBackup(backup_path.to_path_buf());
    let conn = Connection::open_with_flags(backup_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| invalid_backup())?;
    read_settings(&conn).map_err(|_| invalid_backup())?;
    crate::ensure_schema_not_newer(&conn, backup_path)?;
    let live = LiveState::open(repo_root);
    let (mut check, record) = check_against_record_of(&conn, repo_root, live.as_ref())?;
    if let Validity::Unknown(reason) = &check.validity {
        let candidates = backup_verification::candidates(&conn, record.as_ref(), live.as_ref())?;
        let (chunks, bytes) = backup_verification::amount(&candidates);
        if chunks == 0 {
            check.verification = Verification::Done {
                reason: reason.clone(),
                chunks: 0,
                bytes: 0,
                mismatches: 0,
                unreadable: 0,
            };
            check.validity = Validity::Valid;
        } else {
            check.verification = Verification::Needed { chunks, bytes };
        }
    }
    Ok(check)
}

/// A read-only view of the live metadata of a repository. The check uses it to tell whether the
/// overwrite record belongs to the live metadata, and a verification to skip the chunks it holds
/// (DESIGN-MAINTENANCE-008).
pub(crate) struct LiveState {
    pub(crate) conn: Connection,
    /// The "write session open" flag (DESIGN-DURABILITY-005).
    pub(crate) session_open: bool,
    /// The overwrite counter of the live metadata.
    pub(crate) counter: i64,
    /// The identity of the overwrite record that the live metadata names.
    pub(crate) record_id: Option<i64>,
}

impl LiveState {
    /// Opens the live metadata of the repository at `repo_root` read-only. `None` if it cannot be
    /// opened or its settings cannot be read, for example after the metadata was lost.
    pub(crate) fn open(repo_root: &Path) -> Option<LiveState> {
        let path = repo_root.join(crate::META_DIR).join(crate::META_DB_FILE);
        let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).ok()?;
        let (counter, record_id, open): (i64, Option<i64>, i64) = conn
            .query_row(
                "SELECT overwrite_counter, overwrite_record_id, write_session_open \
                 FROM repository_settings WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .ok()?;
        Some(LiveState {
            conn,
            session_open: open == 1,
            counter,
            record_id,
        })
    }
}

/// The check of [`check_backup`] on an open connection to a backup, against the overwrite record
/// of the repository at `repo_root` and the live metadata `live`, if it is readable. Also returns
/// the record, if it is readable.
pub(crate) fn check_against_record_of(
    conn: &Connection,
    repo_root: &Path,
    live: Option<&LiveState>,
) -> Result<(BackupCheck, Option<OverwriteRecord>), Error> {
    let record = match overwrite::load(&repo_root.join(RECORD_FILE)) {
        Ok(record) => record,
        Err(RecordError::Unreadable(reason)) => {
            let check = BackupCheck {
                validity: Validity::Unknown(UnknownReason::UnreadableRecord(reason)),
                session_open: session::is_open(conn)?,
                verification: Verification::NotNeeded,
            };
            return Ok((check, None));
        }
        Err(RecordError::Io(err)) => return Err(err.into()),
    };
    let check = check_connection(conn, record.as_ref(), live)?;
    Ok((check, record))
}

/// Lets the restore copy behind `conn` refer to the current overwrite record of the repository at
/// `repo_root`. `record_reason` tells why the record could not answer for the backup, if it could
/// not. Nothing without a readable record. Returns whether the next write session replaces the
/// record.
///
/// A record that belongs to the replaced metadata is adopted, with its highest sequence number as
/// the counter (DESIGN-MAINTENANCE-006). The next write session then keeps it, so every other
/// backup stays checkable. The next group commit would write the same values. A record that does
/// not belong to it, the answer `OlderRecord` or `ForeignRecord`, can miss overwrites. The copy
/// then names it with a counter above its highest sequence number, so the next write session
/// replaces it (DESIGN-MAINTENANCE-008).
pub(crate) fn settle_record_reference(
    conn: &Connection,
    repo_root: &Path,
    record_reason: Option<&UnknownReason>,
) -> Result<bool, Error> {
    let record = match overwrite::load(&repo_root.join(RECORD_FILE)) {
        Ok(Some(record)) => record,
        Ok(None) | Err(RecordError::Unreadable(_)) => return Ok(false),
        Err(RecordError::Io(err)) => return Err(err.into()),
    };
    let untrusted = matches!(
        record_reason,
        Some(UnknownReason::OlderRecord | UnknownReason::ForeignRecord)
    );
    let counter = if untrusted {
        record.highest_seq() + 1
    } else {
        record.highest_seq()
    };
    conn.execute(
        "UPDATE repository_settings SET overwrite_counter = ?1, overwrite_record_id = ?2 \
         WHERE id = 1",
        (counter, record.id()),
    )?;
    Ok(untrusted)
}

/// The check of [`check_backup`] on an open connection to the backup, with the live metadata
/// `live`, if it is readable.
pub(crate) fn check_connection(
    conn: &Connection,
    record: Option<&OverwriteRecord>,
    live: Option<&LiveState>,
) -> Result<BackupCheck, Error> {
    let session_open = session::is_open(conn)?;
    let unknown = |reason| {
        Ok(BackupCheck {
            validity: Validity::Unknown(reason),
            session_open,
            verification: Verification::NotNeeded,
        })
    };
    let Some(record) = record else {
        return unknown(UnknownReason::NoRecord);
    };
    // A record that does not belong to the live metadata can miss overwrites that the live
    // metadata already counts as known (DESIGN-MAINTENANCE-008).
    if let Some(live_id) = live.and_then(|live| live.record_id) {
        if live_id != record.id() {
            return unknown(UnknownReason::ForeignRecord);
        }
        if live.is_some_and(|live| live.counter > record.highest_seq()) {
            return unknown(UnknownReason::OlderRecord);
        }
    }
    let (counter, record_id): (i64, Option<i64>) = conn.query_row(
        "SELECT overwrite_counter, overwrite_record_id FROM repository_settings WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if record_id != Some(record.id()) {
        return unknown(UnknownReason::OtherRecord);
    }
    // A record put back to an older copy would hand out sequence numbers that this backup already
    // counts as known, and miss their overwrites.
    if counter > record.highest_seq() {
        return unknown(UnknownReason::OlderRecord);
    }
    if counter < record.horizon() {
        return unknown(UnknownReason::BeforeHorizon);
    }
    let overwritten = record.entries_after(counter);
    // Both lists are sorted by start, so one merge pass finds every overlap. The extents are
    // disjoint, and so are the entries.
    let mut statement = conn.prepare(
        "SELECT e.chunk_id, e.start, e.stop FROM chunk_extents e \
         WHERE EXISTS (SELECT 1 FROM content_chunks c WHERE c.chunk_id = e.chunk_id) \
         ORDER BY e.start",
    )?;
    let mut extents = statement.query([])?;
    let mut chunk_ids = BTreeSet::new();
    let mut entry = 0;
    while let Some(row) = extents.next()? {
        let chunk_id: i64 = row.get(0)?;
        let start = row.get::<_, i64>(1)? as u64;
        let stop = row.get::<_, i64>(2)? as u64;
        while entry < overwritten.len() && overwritten[entry].1 <= start {
            entry += 1;
        }
        if entry < overwritten.len() && overwritten[entry].0 < stop {
            chunk_ids.insert(chunk_id);
        }
    }
    Ok(BackupCheck {
        validity: affected(conn, chunk_ids)?,
        session_open,
        verification: Verification::NotNeeded,
    })
}

/// The answer for a backup behind `conn` whose chunks `chunk_ids` hold overwritten or mismatched
/// data: [`Validity::Valid`] if there are none, otherwise [`Validity::Invalid`] with the contents
/// and live files that use them.
pub(crate) fn affected(conn: &Connection, chunk_ids: BTreeSet<i64>) -> Result<Validity, Error> {
    if chunk_ids.is_empty() {
        return Ok(Validity::Valid);
    }
    let mut content_ids = BTreeSet::new();
    let mut contents_of_chunk =
        conn.prepare("SELECT content_id FROM content_chunks WHERE chunk_id = ?1")?;
    for chunk_id in &chunk_ids {
        for content_id in contents_of_chunk.query_map([chunk_id], |row| row.get::<_, i64>(0))? {
            content_ids.insert(content_id?);
        }
    }
    let mut live_paths = Vec::new();
    let mut files_of_content =
        conn.prepare("SELECT id FROM tree_entries WHERE content_id = ?1 AND deleted_at IS NULL")?;
    for content_id in &content_ids {
        for id in files_of_content.query_map([content_id], |row| row.get::<_, i64>(0))? {
            live_paths.push(crate::tree::full_path(conn, id?)?);
        }
    }
    live_paths.sort();
    Ok(Validity::Invalid {
        chunk_ids: chunk_ids.into_iter().collect(),
        content_ids: content_ids.into_iter().collect(),
        live_paths,
    })
}

/// Repositories and backups for the tests of this module and of `backup_verification`.
#[cfg(test)]
pub(crate) mod test_support {
    use std::fs;
    use std::path::{Path, PathBuf};

    use crate::overwrite::RECORD_FILE;
    use crate::{Repository, RepositorySettings, init_repository, open_repository};

    pub(crate) fn new_repo() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000)).unwrap();
        (dir, repo_root)
    }

    /// Stores a file `/<name>` of `length` bytes as one new chunk. Returns the chunk id and the
    /// file's entry id.
    pub(crate) fn add_file(repo: &Repository, name: &str, length: i64, fill: u8) -> (i64, i64) {
        let (chunk, _) = crate::test_chunk(repo, length, &[fill; 20]).unwrap();
        let content = repo
            .find_or_create_content(length, &[fill ^ 0xFF; 20], &[chunk])
            .unwrap();
        let entry = repo.settle_file(0, name, 100, content).unwrap();
        (chunk, entry)
    }

    /// Runs `f` as one write session that ends regularly.
    pub(crate) fn session(repo_root: &Path, f: impl FnOnce(&Repository)) {
        let repo = open_repository(repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        f(&repo);
        repo.end_session(|| Ok(())).unwrap();
    }

    pub(crate) fn backup(repo_root: &Path, dir: &Path) -> PathBuf {
        let path = dir.join("backup.sqlite3");
        open_repository(repo_root)
            .unwrap()
            .backup_metadata(&path)
            .unwrap();
        path
    }

    /// `/a.txt` at 0..100 and `/b.txt` at 100..150, written in one session, then a backup.
    pub(crate) fn two_files_and_a_backup() -> (tempfile::TempDir, PathBuf, PathBuf, i64, i64) {
        let (dir, repo_root) = new_repo();
        let mut ids = (0, 0);
        session(&repo_root, |repo| {
            ids = add_file(repo, "a.txt", 100, 0xA0);
            add_file(repo, "b.txt", 50, 0xB0);
        });
        let backup = backup(&repo_root, dir.path());
        (dir, repo_root, backup, ids.0, ids.1)
    }

    pub(crate) fn purge(repo_root: &Path, entry: i64) {
        let repo = open_repository(repo_root).unwrap();
        repo.unlink_file(entry, 200).unwrap();
        repo.purge_deleted_entry(entry, false).unwrap();
    }

    /// [`two_files_and_a_backup`], then `/a.txt` purged, the record deleted, and a session that
    /// stores `/c.txt` in the space of `/a.txt` under a new record. The backup has the answer
    /// `Unknown(OtherRecord)`. The live metadata is clean and trusted, holds `/b.txt` and no
    /// longer holds `/a.txt`. Also returns the chunk id of `/a.txt` in the backup.
    pub(crate) fn an_unknown_backup_with_a_purged_file()
    -> (tempfile::TempDir, PathBuf, PathBuf, i64) {
        let (dir, repo_root, backup, a_chunk, a_entry) = two_files_and_a_backup();
        purge(&repo_root, a_entry);
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        (dir, repo_root, backup, a_chunk)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::test_support::*;
    use super::*;
    use crate::open_repository;
    use crate::overwrite::{self, PERIOD_MILLIS, RECORD_FILE};

    #[test]
    fn a_backup_is_valid_while_freed_space_was_not_reused() {
        let (_dir, repo_root, backup, _, a_entry) = two_files_and_a_backup();
        purge(&repo_root, a_entry);
        let check = check_backup(&repo_root, &backup).unwrap();
        assert_eq!(check.validity, Validity::Valid);
        assert!(!check.session_open);
    }

    #[test]
    fn a_backup_is_invalid_once_space_it_references_was_reused() {
        let (_dir, repo_root, backup, a_chunk, a_entry) = two_files_and_a_backup();
        purge(&repo_root, a_entry);
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        let check = check_backup(&repo_root, &backup).unwrap();
        let Validity::Invalid {
            chunk_ids,
            content_ids,
            live_paths,
        } = check.validity
        else {
            panic!("expected invalid, got {:?}", check.validity);
        };
        assert_eq!(chunk_ids, vec![a_chunk]);
        assert_eq!(content_ids.len(), 1);
        assert_eq!(live_paths, vec!["/a.txt".to_string()]);
    }

    #[test]
    fn the_check_ignores_chunks_that_no_content_links() {
        let (dir, repo_root) = new_repo();
        session(&repo_root, |repo| {
            // Stored but never linked, as after a failed import.
            crate::test_chunk(repo, 100, &[0x55; 20]).unwrap();
            add_file(repo, "b.txt", 50, 0xB0);
        });
        let backup = backup(&repo_root, dir.path());
        {
            let repo = open_repository(&repo_root).unwrap();
            repo.reclaim(1_000, 0, false).unwrap();
        }
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 100, 0xC0);
        });
        let check = check_backup(&repo_root, &backup).unwrap();
        assert_eq!(check.validity, Validity::Valid);
    }

    #[test]
    fn a_repository_without_a_record_answers_unknown() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        let check = check_backup(&repo_root, &backup).unwrap();
        assert_eq!(check.validity, Validity::Unknown(UnknownReason::NoRecord));
        // Without a record, the live metadata cannot be trusted, so every chunk needs reading.
        assert_eq!(
            check.verification,
            Verification::Needed {
                chunks: 2,
                bytes: 150
            }
        );
    }

    #[test]
    fn a_backup_without_a_record_identity_is_unknown_until_verified() {
        let (dir, repo_root) = new_repo();
        let backup = backup(&repo_root, dir.path());
        session(&repo_root, |repo| {
            add_file(repo, "a.txt", 10, 0xA0);
        });
        let check = check_backup(&repo_root, &backup).unwrap();
        // The backup holds no data, so nothing needs reading.
        assert_eq!(check.validity, Validity::Valid);
        assert!(matches!(
            check.verification,
            Verification::Done {
                reason: UnknownReason::OtherRecord,
                chunks: 0,
                ..
            }
        ));
    }

    #[test]
    fn a_backup_from_a_replaced_record_is_unknown() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        session(&repo_root, |_| {});
        let check = check_backup(&repo_root, &backup).unwrap();
        // No group commit wrote the new identity, so the live metadata still names the replaced
        // record. A record put back from an old copy looks the same, so the new one is not trusted
        // either.
        assert_eq!(
            check.validity,
            Validity::Unknown(UnknownReason::ForeignRecord)
        );
    }

    #[test]
    fn an_unreadable_record_answers_unknown() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        fs::write(repo_root.join(RECORD_FILE), "garbage\n").unwrap();
        let check = check_backup(&repo_root, &backup).unwrap();
        assert!(matches!(
            check.validity,
            Validity::Unknown(UnknownReason::UnreadableRecord(_))
        ));
    }

    #[test]
    fn a_backup_below_the_horizon_is_unknown() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        let path = repo_root.join(RECORD_FILE);
        let mut record = overwrite::load(&path).unwrap().unwrap();
        record.announce(&[(1000, 2000)], 0).unwrap();
        record.maintain(PERIOD_MILLIS + 1).unwrap();
        assert_eq!(record.horizon(), 1);
        let check = check_backup(&repo_root, &backup).unwrap();
        assert_eq!(
            check.validity,
            Validity::Unknown(UnknownReason::BeforeHorizon)
        );
    }

    #[test]
    fn the_check_reports_the_open_write_session_of_the_backup() {
        let (dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        add_file(&repo, "a.txt", 10, 0xA0);
        repo.end_group(|| Ok(())).unwrap();
        let backup = dir.path().join("backup.sqlite3");
        // Taken by another process while the session is running.
        crate::open_repository_read_only(&repo_root)
            .unwrap()
            .backup_metadata(&backup)
            .unwrap();
        let check = check_backup(&repo_root, &backup).unwrap();
        assert!(check.session_open);
        assert_eq!(check.validity, Validity::Valid);
    }

    #[test]
    fn a_file_that_is_not_a_backup_is_refused() {
        let (dir, repo_root) = new_repo();
        let not_a_backup = dir.path().join("not-a-backup");
        fs::write(&not_a_backup, "no database").unwrap();
        assert!(matches!(
            check_backup(&repo_root, &not_a_backup),
            Err(crate::Error::InvalidBackup(_))
        ));
    }

    const EMPTY_HASH: [u8; 20] = [0xEE; 20];

    fn options(max_affected_files: usize) -> crate::RestoreOptions {
        crate::RestoreOptions {
            max_affected_files,
            empty_content_hash: EMPTY_HASH.to_vec(),
            time_millis: 5_000,
        }
    }

    /// [`two_files_and_a_backup`], then `/a.txt` purged and its space reused by `/c.txt`.
    fn an_invalid_backup() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let (dir, repo_root, backup, _, a_entry) = two_files_and_a_backup();
        purge(&repo_root, a_entry);
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        (dir, repo_root, backup)
    }

    #[test]
    fn restore_refuses_an_invalid_backup_and_leaves_the_live_metadata_untouched() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        let err = crate::restore_metadata(&repo_root, &backup, &options(0), None).unwrap_err();
        assert!(
            matches!(
                &err,
                crate::Error::BackupInvalid {
                    live_paths,
                    verification: Verification::NotNeeded
                } if *live_paths == ["/a.txt"]
            ),
            "{err:?}"
        );
        let repo = open_repository(&repo_root).unwrap();
        assert!(repo.resolve_path("/c.txt").unwrap().is_some());
        assert!(repo.resolve_path("/a.txt").unwrap().is_none());
    }

    #[test]
    fn restore_turns_the_affected_files_into_placeholders_within_the_maximum() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        let report = crate::restore_metadata(&repo_root, &backup, &options(1), None).unwrap();
        assert!(matches!(report.validity, Validity::Invalid { .. }));
        assert_eq!(report.placeholders, vec!["/a.txt".to_string()]);
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.resolve_path("/a.txt").unwrap().unwrap().size, 0);
        assert_eq!(repo.resolve_path("/b.txt").unwrap().unwrap().size, 50);
        assert!(repo.resolve_path("/c.txt").unwrap().is_none());
    }

    #[test]
    fn a_restore_placeholder_is_recorded_as_a_damage_event_of_the_restore_check() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        crate::restore_metadata(&repo_root, &backup, &options(1), None).unwrap();
        let events = open_repository(&repo_root)
            .unwrap()
            .damage_events()
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].found_by, crate::DamageCheck::RestoreValidity);
        assert_eq!(events[0].action, crate::DamageAction::ReplacedByPlaceholder);
        assert_eq!(events[0].path.as_deref(), Some("/a.txt"));
        assert_eq!(events[0].time_millis, 5_000);
    }

    #[test]
    fn restore_of_a_valid_backup_reports_it_and_marks_nothing() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        let report = crate::restore_metadata(&repo_root, &backup, &options(0), None).unwrap();
        assert_eq!(report.validity, Validity::Valid);
        assert!(report.placeholders.is_empty());
        let repo = open_repository(&repo_root).unwrap();
        assert!(repo.damage_events().unwrap().is_empty());
    }

    /// A verifier that finds every chunk intact.
    fn intact(_: &crate::ChunkLocation) -> Result<bool, String> {
        Ok(true)
    }

    /// A verifier that finds the chunk of `/a.txt` (filled with 0xA0) mismatched.
    fn a_mismatched(chunk: &crate::ChunkLocation) -> Result<bool, String> {
        Ok(chunk.original_hash() != [0xA0; 20])
    }

    /// A verifier that cannot read the chunk of `/a.txt`.
    fn a_unreadable(chunk: &crate::ChunkLocation) -> Result<bool, String> {
        if chunk.original_hash() == [0xA0; 20] {
            Err("read error".to_string())
        } else {
            Ok(true)
        }
    }

    fn no_restore_temp_file(repo_root: &std::path::Path) -> bool {
        !fs::read_dir(repo_root.join("meta")).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains("dfs-restore-tmp")
        })
    }

    #[test]
    fn restore_refuses_an_unknown_backup_and_names_the_amount() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let err = crate::restore_metadata(&repo_root, &backup, &options(0), None).unwrap_err();
        assert!(
            matches!(
                err,
                crate::Error::BackupValidityUnknown {
                    reason: UnknownReason::OtherRecord,
                    chunks: 1,
                    bytes: 100
                }
            ),
            "{err:?}"
        );
        let repo = open_repository(&repo_root).unwrap();
        assert!(repo.resolve_path("/c.txt").unwrap().is_some());
        assert!(repo.resolve_path("/a.txt").unwrap().is_none());
    }

    #[test]
    fn a_verified_restore_keeps_the_current_record() {
        let (dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let current_id = overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap()
            .id();
        let newer_dir = dir.path().join("newer");
        fs::create_dir(&newer_dir).unwrap();
        let newer_backup = super::test_support::backup(&repo_root, &newer_dir);
        let mut calls = 0;
        let mut counting = |chunk: &crate::ChunkLocation| {
            calls += 1;
            intact(chunk)
        };
        let report =
            crate::restore_metadata(&repo_root, &backup, &options(0), Some(&mut counting)).unwrap();
        assert_eq!(calls, 1);
        assert_eq!(report.validity, Validity::Valid);
        assert!(matches!(
            report.verification,
            Verification::Done {
                reason: UnknownReason::OtherRecord,
                chunks: 1,
                bytes: 100,
                mismatches: 0,
                unreadable: 0
            }
        ));
        assert!(!report.record_replaced_next);
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.load_free_space().unwrap().record_replaced, None);
        drop(repo);
        let record = overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap();
        assert_eq!(record.id(), current_id);
        assert_eq!(
            check_backup(&repo_root, &newer_backup).unwrap().validity,
            Validity::Valid
        );
    }

    #[test]
    fn a_verified_mismatch_becomes_a_placeholder_within_the_maximum() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let err =
            crate::restore_metadata(&repo_root, &backup, &options(0), Some(&mut a_mismatched))
                .unwrap_err();
        assert!(
            matches!(
                &err,
                crate::Error::BackupInvalid {
                    live_paths,
                    verification: Verification::Done {
                        reason: UnknownReason::OtherRecord,
                        chunks: 1,
                        bytes: 100,
                        mismatches: 1,
                        unreadable: 0
                    }
                } if *live_paths == ["/a.txt"]
            ),
            "{err:?}"
        );
        let report =
            crate::restore_metadata(&repo_root, &backup, &options(1), Some(&mut a_mismatched))
                .unwrap();
        assert_eq!(report.placeholders, vec!["/a.txt".to_string()]);
        assert!(matches!(
            report.verification,
            Verification::Done { mismatches: 1, .. }
        ));
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.resolve_path("/a.txt").unwrap().unwrap().size, 0);
        assert_eq!(repo.resolve_path("/b.txt").unwrap().unwrap().size, 50);
        let events = repo.damage_events().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].found_by, crate::DamageCheck::RestoreValidity);
        assert_eq!(events[0].path.as_deref(), Some("/a.txt"));
    }

    #[test]
    fn a_marked_chunk_that_mismatches_turns_its_kept_files_into_placeholders() {
        let (dir, repo_root) = new_repo();
        let mut a = (0, 0);
        session(&repo_root, |repo| {
            a = add_file(repo, "a.txt", 100, 0xA0);
            add_file(repo, "b.txt", 50, 0xB0);
        });
        // A verification found /a.txt damaged and kept it in the tree.
        open_repository(&repo_root)
            .unwrap()
            .record_damage(&[a.0], crate::DamageCheck::Verification, 150, 0)
            .unwrap();
        let backup_path = super::test_support::backup(&repo_root, dir.path());
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        let mut calls = 0;
        let mut counting = |chunk: &crate::ChunkLocation| {
            calls += 1;
            a_mismatched(chunk)
        };
        let report =
            crate::restore_metadata(&repo_root, &backup_path, &options(1), Some(&mut counting))
                .unwrap();
        assert_eq!(calls, 1);
        assert_eq!(report.placeholders, vec!["/a.txt".to_string()]);
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.resolve_path("/a.txt").unwrap().unwrap().size, 0);
    }

    #[test]
    fn an_unreadable_chunk_counts_against_the_maximum() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let err =
            crate::restore_metadata(&repo_root, &backup, &options(0), Some(&mut a_unreadable))
                .unwrap_err();
        assert!(
            matches!(
                &err,
                crate::Error::BackupInvalid {
                    live_paths,
                    verification: Verification::Done {
                        reason: UnknownReason::OtherRecord,
                        chunks: 1,
                        bytes: 100,
                        mismatches: 0,
                        unreadable: 1
                    }
                } if *live_paths == ["/a.txt"]
            ),
            "{err:?}"
        );
        assert!(no_restore_temp_file(&repo_root));
        {
            let repo = open_repository(&repo_root).unwrap();
            assert!(repo.resolve_path("/c.txt").unwrap().is_some());
        }
        let report =
            crate::restore_metadata(&repo_root, &backup, &options(1), Some(&mut a_unreadable))
                .unwrap();
        assert!(matches!(
            report.verification,
            Verification::Done {
                mismatches: 0,
                unreadable: 1,
                ..
            }
        ));
        assert_eq!(report.placeholders, vec!["/a.txt".to_string()]);
    }

    #[test]
    fn nothing_to_read_restores_without_a_verifier() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        let report = crate::restore_metadata(&repo_root, &backup, &options(0), None).unwrap();
        assert_eq!(report.validity, Validity::Valid);
        assert!(matches!(
            report.verification,
            Verification::Done { chunks: 0, .. }
        ));
    }

    /// [`two_files_and_a_backup`], then `/a.txt` purged and its space reused by `/c.txt`, a later
    /// backup with counter 1, and the record put back to an older copy of itself, with the same
    /// identity and the highest sequence number 0. Returns the backup taken before the purge and
    /// the later one.
    fn a_record_older_than_the_backup() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
        let (dir, repo_root, early, _, a_entry) = two_files_and_a_backup();
        let old_record = fs::read(repo_root.join(RECORD_FILE)).unwrap();
        purge(&repo_root, a_entry);
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        let later_dir = dir.path().join("later");
        fs::create_dir(&later_dir).unwrap();
        let later = backup(&repo_root, &later_dir);
        fs::write(repo_root.join(RECORD_FILE), old_record).unwrap();
        (dir, repo_root, early, later)
    }

    #[test]
    fn a_backup_newer_than_the_record_is_unknown() {
        let (_dir, repo_root, _, later) = a_record_older_than_the_backup();
        assert_eq!(
            check_backup(&repo_root, &later).unwrap().validity,
            Validity::Unknown(UnknownReason::OlderRecord)
        );
    }

    #[test]
    fn a_record_older_than_the_live_state_makes_every_backup_unknown() {
        // The early backup knows only sequence number 0, which the old record holds. But the old
        // record misses the announcement that let /c.txt overwrite /a.txt.
        let (_dir, repo_root, early, _) = a_record_older_than_the_backup();
        assert_eq!(
            check_backup(&repo_root, &early).unwrap().validity,
            Validity::Unknown(UnknownReason::OlderRecord)
        );
    }

    /// [`two_files_and_a_backup`], then the record replaced by a new one that the live metadata
    /// names, then the first record put back.
    fn a_foreign_record() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let (dir, repo_root, backup, _, _) = two_files_and_a_backup();
        let first_record = fs::read(repo_root.join(RECORD_FILE)).unwrap();
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        fs::write(repo_root.join(RECORD_FILE), first_record).unwrap();
        (dir, repo_root, backup)
    }

    #[test]
    fn a_foreign_record_makes_every_backup_unknown() {
        let (_dir, repo_root, backup) = a_foreign_record();
        assert_eq!(
            check_backup(&repo_root, &backup).unwrap().validity,
            Validity::Unknown(UnknownReason::ForeignRecord)
        );
    }

    #[test]
    fn a_restore_over_an_older_record_makes_the_next_session_replace_it() {
        let (_dir, repo_root, early, later) = a_record_older_than_the_backup();
        let report =
            crate::restore_metadata(&repo_root, &later, &options(0), Some(&mut intact)).unwrap();
        assert!(report.record_replaced_next);
        assert_eq!(
            check_backup(&repo_root, &early).unwrap().validity,
            Validity::Unknown(UnknownReason::OlderRecord)
        );
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(
            repo.load_free_space().unwrap().record_replaced.as_deref(),
            Some("the overwrite record is older than the metadata")
        );
    }

    #[test]
    fn a_restore_over_a_foreign_record_does_not_adopt_it() {
        let (_dir, repo_root, backup) = a_foreign_record();
        let report =
            crate::restore_metadata(&repo_root, &backup, &options(0), Some(&mut intact)).unwrap();
        assert!(report.record_replaced_next);
        let repo = open_repository(&repo_root).unwrap();
        assert!(repo.load_free_space().unwrap().record_replaced.is_some());
    }

    #[test]
    fn a_write_session_replaces_a_record_older_than_the_metadata() {
        let (_dir, repo_root, _, _) = a_record_older_than_the_backup();
        let old_id = overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap()
            .id();
        let repo = open_repository(&repo_root).unwrap();
        let report = repo.load_free_space().unwrap();
        assert_eq!(
            report.record_replaced.as_deref(),
            Some("the overwrite record is older than the metadata")
        );
        drop(repo);
        let record = overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap();
        assert_ne!(record.id(), old_id);
    }

    #[test]
    fn restore_replaces_a_file_whose_content_was_already_marked_damaged() {
        let (dir, repo_root) = new_repo();
        let mut a = (0, 0);
        session(&repo_root, |repo| {
            a = add_file(repo, "a.txt", 100, 0xA0);
            add_file(repo, "b.txt", 50, 0xB0);
        });
        // A verification found /a.txt damaged and kept it in the tree.
        open_repository(&repo_root)
            .unwrap()
            .record_damage(&[a.0], crate::DamageCheck::Verification, 150, 0)
            .unwrap();
        let backup_path = backup(&repo_root, dir.path());
        purge(&repo_root, a.1);
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });

        let report = crate::restore_metadata(&repo_root, &backup_path, &options(1), None).unwrap();
        assert_eq!(report.placeholders, vec!["/a.txt".to_string()]);
        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.resolve_path("/a.txt").unwrap().unwrap().size, 0);
        let events = repo.damage_events().unwrap();
        let last = events.last().unwrap();
        assert_eq!(last.found_by, crate::DamageCheck::RestoreValidity);
        assert_eq!(last.action, crate::DamageAction::ReplacedByPlaceholder);
        assert_eq!(last.path.as_deref(), Some("/a.txt"));
    }

    #[test]
    fn a_backup_taken_right_after_restoring_an_invalid_backup_is_valid() {
        let (dir, repo_root, backup_path) = an_invalid_backup();
        crate::restore_metadata(&repo_root, &backup_path, &options(1), None).unwrap();
        let later_dir = dir.path().join("later");
        fs::create_dir(&later_dir).unwrap();
        let later = backup(&repo_root, &later_dir);
        assert_eq!(
            check_backup(&repo_root, &later).unwrap().validity,
            Validity::Valid
        );
    }

    #[test]
    fn after_a_restore_new_announcements_continue_from_the_record() {
        let (_dir, repo_root, backup) = an_invalid_backup();
        let before = overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap();
        assert_eq!(before.highest_seq(), 1);
        crate::restore_metadata(&repo_root, &backup, &options(1), None).unwrap();
        {
            // Frees the space of the damaged original of /a.txt.
            let repo = open_repository(&repo_root).unwrap();
            repo.reclaim(10_000, 0, true).unwrap();
        }
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        add_file(&repo, "d.txt", 10, 0xD0);
        repo.end_session(|| Ok(())).unwrap();
        let after = overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap();
        assert_eq!(after.id(), before.id());
        assert_eq!(after.highest_seq(), 2);
        assert_eq!(after.entries_after(1)[0].2, 2);
        assert!(after.high_water() >= before.high_water());
        let counter: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT overwrite_counter FROM repository_settings",
                    [],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(counter, 2);
    }
}
