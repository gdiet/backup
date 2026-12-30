//! Damaged data (DESIGN-INTEGRITY-001 in `docs/design/damaged-data.md`): a damaged chunk, and
//! every content that uses it, carries an extended hash. A lookup always passes an intact-width
//! hash and therefore never finds such a row, so no deduplication and no reference ingest reuses
//! it (REQ-INTEGRITY-004).
//!
//! The functions are `pub(crate)` and reached only through [`crate::Repository`]
//! (DESIGN-METADATA-006). [`DamageCheck`], [`DamageAction`] and [`DamageEvent`] are public, as the
//! vocabulary of [`crate::Repository::record_damage`] and [`crate::Repository::damage_events`].

use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, params};

use crate::Error;
use crate::name_cache::NameCache;
use crate::tree;

/// The width of an intact `chunks.hash` or `contents.hash`.
pub(crate) const HASH_WIDTH: usize = 20;
/// The width of a damaged row's hash: the original hash, then the row's own id as 8 bytes
/// big-endian. The id makes it unique, so the same bytes can be stored and damaged again.
pub(crate) const DAMAGED_HASH_WIDTH: usize = HASH_WIDTH + 8;

/// Marks every chunk in `chunk_ids` that is not marked yet, then every content that uses one of
/// them and is not marked yet. Returns the ids of the contents this call marked, ascending.
/// Unknown ids are skipped. Runs inside the caller's transaction.
pub(crate) fn mark_chunks(conn: &Connection, chunk_ids: &[i64]) -> Result<Vec<i64>, Error> {
    for &chunk_id in chunk_ids {
        extend_hash(conn, "chunks", chunk_id)?;
    }
    let mut contents = BTreeSet::new();
    let mut stmt = conn.prepare(
        "SELECT DISTINCT cc.content_id FROM content_chunks cc \
         JOIN contents c ON c.id = cc.content_id \
         WHERE cc.chunk_id = ?1 AND length(c.hash) = ?2",
    )?;
    for &chunk_id in chunk_ids {
        let ids = stmt
            .query_map(params![chunk_id, HASH_WIDTH as i64], |row| row.get(0))?
            .collect::<Result<Vec<i64>, _>>()?;
        contents.extend(ids);
    }
    for &content_id in &contents {
        extend_hash(conn, "contents", content_id)?;
    }
    Ok(contents.into_iter().collect())
}

/// Marks every content in `content_ids` that is not marked yet. Unknown ids are skipped. Runs
/// inside the caller's transaction.
pub(crate) fn mark_contents(conn: &Connection, content_ids: &[i64]) -> Result<(), Error> {
    for &content_id in content_ids {
        extend_hash(conn, "contents", content_id)?;
    }
    Ok(())
}

/// Whether `content_id` is marked damaged.
pub(crate) fn is_content_damaged(conn: &Connection, content_id: i64) -> Result<bool, Error> {
    let width: Option<i64> = conn
        .query_row(
            "SELECT length(hash) FROM contents WHERE id = ?1",
            params![content_id],
            |row| row.get(0),
        )
        .optional()?;
    match width {
        Some(width) => Ok(width == DAMAGED_HASH_WIDTH as i64),
        None => Err(Error::NoSuchContent(content_id)),
    }
}

/// Whether the tree entry `id` or one of its descendants has one of the contents `damaged`.
pub(crate) fn subtree_uses_one_of(
    conn: &Connection,
    id: i64,
    damaged: &BTreeSet<i64>,
) -> Result<bool, Error> {
    let mut stmt = conn.prepare_cached(
        "WITH RECURSIVE subtree(id) AS ( \
           SELECT ?1 \
           UNION ALL \
           SELECT t.id FROM tree_entries t JOIN subtree s ON t.parent_id = s.id WHERE t.id != 0 \
         ) \
         SELECT e.content_id FROM subtree s JOIN tree_entries e ON e.id = s.id \
         WHERE e.content_id IS NOT NULL",
    )?;
    let mut rows = stmt.query([id])?;
    while let Some(row) = rows.next()? {
        if damaged.contains(&row.get(0)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Extends the hash of row `id` in `table` (`chunks` or `contents`) if it is not extended yet.
fn extend_hash(conn: &Connection, table: &str, id: i64) -> Result<(), Error> {
    let hash: Option<Vec<u8>> = conn
        .query_row(
            &format!("SELECT hash FROM {table} WHERE id = ?1"),
            params![id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(mut hash) = hash else {
        return Ok(());
    };
    if hash.len() != HASH_WIDTH {
        return Ok(());
    }
    hash.extend_from_slice(&id.to_be_bytes());
    conn.execute(
        &format!("UPDATE {table} SET hash = ?2 WHERE id = ?1"),
        params![id, hash],
    )?;
    Ok(())
}

/// Which check found damaged data (DESIGN-INTEGRITY-002). Stored as its discriminant in
/// `damage_events.found_by`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DamageCheck {
    /// The recovery check after an abrupt termination (REQ-RELIABILITY-004).
    RecoveryCheck = 0,
    /// The verification of REQ-INTEGRITY-001.
    Verification = 1,
    /// The validity check of a metadata restore, which found data that the restored metadata
    /// references overwritten (DESIGN-MAINTENANCE-006 in `docs/design/stale-backup-detection.md`).
    RestoreValidity = 2,
}

/// What was done with one tree entry whose content was found damaged (DESIGN-INTEGRITY-002).
/// Stored as its discriminant in `damage_events.action`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DamageAction {
    /// The live entry was soft-deleted and a zero-byte placeholder took its place.
    ReplacedByPlaceholder = 0,
    /// The live entry stays in the tree unchanged.
    KeptInTree = 1,
    /// The entry was already soft-deleted and stays as it is.
    AlreadyDeleted = 2,
    /// No entry uses the damaged content.
    NoEntry = 3,
    /// The content was marked damaged, and a verification found its data intact again
    /// (DESIGN-INTEGRITY-007 in `docs/design/integrity-check.md`).
    NoLongerDamaged = 4,
}

/// One row of the lasting record of damage findings (REQ-RELIABILITY-005).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DamageEvent {
    pub time_millis: i64,
    pub found_by: DamageCheck,
    pub action: DamageAction,
    /// The entry's repository path at the time of the finding. `None` if no entry uses the content.
    pub path: Option<String>,
    /// The damaged content. A record only: the content may be reclaimed later, and its id reused
    /// for an unrelated content.
    pub content_id: i64,
}

impl DamageCheck {
    fn from_code(code: i64) -> Option<Self> {
        match code {
            0 => Some(Self::RecoveryCheck),
            1 => Some(Self::Verification),
            2 => Some(Self::RestoreValidity),
            _ => None,
        }
    }

    /// Whether a live file whose content this check found damaged is replaced by a placeholder.
    /// The verification keeps it in the tree instead.
    fn replaces_live_files(self) -> bool {
        match self {
            Self::RecoveryCheck | Self::RestoreValidity => true,
            Self::Verification => false,
        }
    }
}

impl DamageAction {
    fn from_code(code: i64) -> Option<Self> {
        match code {
            0 => Some(Self::ReplacedByPlaceholder),
            1 => Some(Self::KeptInTree),
            2 => Some(Self::AlreadyDeleted),
            3 => Some(Self::NoEntry),
            4 => Some(Self::NoLongerDamaged),
            _ => None,
        }
    }
}

/// Marks `chunk_ids` damaged ([`mark_chunks`]) and deals with every entry that uses a content this
/// marked (DESIGN-INTEGRITY-002): a live entry becomes a placeholder with content
/// `empty_content_id` if the recovery check or the restore validity check found the damage, and
/// stays in the tree otherwise. A soft-deleted entry stays as it is. Records one event per entry,
/// or one event without a path for a content no entry uses, and returns the events ordered by
/// path. Already marked chunks record nothing. Runs inside the caller's transaction.
///
/// For the two checks that replace live files, `empty_content_id` must name the empty content
/// (length 0, intact hash). This is checked before anything changes. The verification ignores
/// `empty_content_id`.
pub(crate) fn record_damage(
    conn: &Connection,
    cache: &mut NameCache,
    chunk_ids: &[i64],
    found_by: DamageCheck,
    time_millis: i64,
    empty_content_id: i64,
) -> Result<Vec<DamageEvent>, Error> {
    if found_by.replaces_live_files() {
        require_empty_content(conn, empty_content_id)?;
    }
    let mut events = Vec::new();
    for content_id in mark_chunks(conn, chunk_ids)? {
        for (entry_id, soft_deleted) in entries_of(conn, content_id)? {
            let path = tree::full_path(conn, entry_id)?;
            let action = if soft_deleted {
                DamageAction::AlreadyDeleted
            } else if found_by.replaces_live_files() {
                tree::replace_with_placeholder(
                    conn,
                    cache,
                    entry_id,
                    time_millis,
                    empty_content_id,
                )?;
                DamageAction::ReplacedByPlaceholder
            } else {
                DamageAction::KeptInTree
            };
            events.push(DamageEvent {
                time_millis,
                found_by,
                action,
                path: Some(path),
                content_id,
            });
        }
        if events
            .last()
            .is_none_or(|event| event.content_id != content_id)
        {
            events.push(DamageEvent {
                time_millis,
                found_by,
                action: DamageAction::NoEntry,
                path: None,
                content_id,
            });
        }
    }
    store_events(conn, &mut events)?;
    Ok(events)
}

/// Replaces every live file that uses one of `content_ids` by a placeholder with the content
/// `empty_content_id`, and records it as a finding of `found_by`, which must be a check that
/// replaces live files. This covers contents that an earlier check marked damaged but kept in the
/// tree: [`record_damage`] records nothing for them again. Returns this call's events, ordered by
/// path. Runs inside the caller's transaction.
pub(crate) fn replace_live_files_of(
    conn: &Connection,
    cache: &mut NameCache,
    content_ids: &[i64],
    found_by: DamageCheck,
    time_millis: i64,
    empty_content_id: i64,
) -> Result<Vec<DamageEvent>, Error> {
    debug_assert!(found_by.replaces_live_files());
    require_empty_content(conn, empty_content_id)?;
    let mut events = Vec::new();
    let mut live_files = conn.prepare(
        "SELECT id FROM tree_entries WHERE content_id = ?1 AND deleted_at IS NULL ORDER BY id",
    )?;
    for &content_id in content_ids {
        let entries: Vec<i64> = live_files
            .query_map(params![content_id], |row| row.get(0))?
            .collect::<Result<_, _>>()?;
        for entry_id in entries {
            let path = tree::full_path(conn, entry_id)?;
            tree::replace_with_placeholder(conn, cache, entry_id, time_millis, empty_content_id)?;
            events.push(DamageEvent {
                time_millis,
                found_by,
                action: DamageAction::ReplacedByPlaceholder,
                path: Some(path),
                content_id,
            });
        }
    }
    store_events(conn, &mut events)?;
    Ok(events)
}

/// The entries that use `content_id`, live and soft-deleted, by id: `(id, soft-deleted)`.
pub(crate) fn entries_of(conn: &Connection, content_id: i64) -> Result<Vec<(i64, bool)>, Error> {
    conn.prepare_cached(
        "SELECT id, deleted_at IS NOT NULL FROM tree_entries WHERE content_id = ?1 ORDER BY id",
    )?
    .query_map(params![content_id], |row| Ok((row.get(0)?, row.get(1)?)))?
    .collect::<Result<_, _>>()
    .map_err(Error::from)
}

/// Sorts `events` by path, events without a path last, and inserts them into the table of damage
/// events.
pub(crate) fn store_events(conn: &Connection, events: &mut [DamageEvent]) -> Result<(), Error> {
    events.sort_by(|a, b| (a.path.is_none(), &a.path).cmp(&(b.path.is_none(), &b.path)));
    let mut insert = conn.prepare(
        "INSERT INTO damage_events (time, found_by, action, path, content_id) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
    )?;
    for event in events.iter() {
        insert.execute(params![
            event.time_millis,
            event.found_by as i64,
            event.action as i64,
            event.path,
            event.content_id
        ])?;
    }
    Ok(())
}

/// Fails unless `content_id` names a content of length 0 with an intact hash.
fn require_empty_content(conn: &Connection, content_id: i64) -> Result<(), Error> {
    let row: Option<(i64, i64)> = conn
        .query_row(
            "SELECT length, length(hash) FROM contents WHERE id = ?1",
            params![content_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match row {
        None => Err(Error::NoSuchContent(content_id)),
        Some((0, width)) if width == HASH_WIDTH as i64 => Ok(()),
        Some(_) => Err(Error::NotTheEmptyContent(content_id)),
    }
}

/// Every recorded damage event, in the order it was recorded.
pub(crate) fn damage_events(conn: &Connection) -> Result<Vec<DamageEvent>, Error> {
    conn.prepare("SELECT time, found_by, action, path, content_id FROM damage_events ORDER BY id")?
        .query_map([], |row| {
            let found_by: i64 = row.get(1)?;
            let action: i64 = row.get(2)?;
            Ok(DamageEvent {
                time_millis: row.get(0)?,
                found_by: DamageCheck::from_code(found_by)
                    .ok_or(rusqlite::Error::IntegralValueOutOfRange(1, found_by))?,
                action: DamageAction::from_code(action)
                    .ok_or(rusqlite::Error::IntegralValueOutOfRange(2, action))?,
                path: row.get(3)?,
                content_id: row.get(4)?,
            })
        })?
        .collect::<Result<_, _>>()
        .map_err(Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RepositorySettings, init_repository, open_repository};

    const HASH_A: &[u8] = &[0xAAu8; 20];
    const HASH_X: &[u8] = &[0xEEu8; 20];

    fn repo() -> (crate::Repository, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000))
            .expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        (repo, dir)
    }

    fn mark(repo: &crate::Repository, chunk_ids: &[i64]) -> Vec<i64> {
        repo.with_transaction(|conn, _cache| mark_chunks(conn, chunk_ids))
            .unwrap()
    }

    fn chunk_hash(repo: &crate::Repository, id: i64) -> Vec<u8> {
        repo.with_connection(|conn, _cache| {
            Ok(
                conn.query_row("SELECT hash FROM chunks WHERE id = ?1", [id], |row| {
                    row.get(0)
                })?,
            )
        })
        .unwrap()
    }

    fn content_hash(repo: &crate::Repository, id: i64) -> Vec<u8> {
        repo.with_connection(|conn, _cache| {
            Ok(
                conn.query_row("SELECT hash FROM contents WHERE id = ?1", [id], |row| {
                    row.get(0)
                })?,
            )
        })
        .unwrap()
    }

    fn find_content(repo: &crate::Repository, length: i64, hash: &[u8]) -> Option<i64> {
        repo.with_connection(|conn, _cache| crate::content::find_content(conn, length, hash))
            .unwrap()
    }

    fn extended(hash: &[u8], id: i64) -> Vec<u8> {
        let mut extended = hash.to_vec();
        extended.extend_from_slice(&id.to_be_bytes());
        extended
    }

    #[test]
    fn a_marked_chunk_is_no_longer_found_by_its_original_hash() {
        let (repo, _dir) = repo();
        let (id, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        assert_eq!(repo.find_chunk(100, HASH_A).unwrap(), Some(id));

        mark(&repo, &[id]);

        assert_eq!(repo.find_chunk(100, HASH_A).unwrap(), None);
        assert_eq!(chunk_hash(&repo, id), extended(HASH_A, id));
    }

    #[test]
    fn an_intact_copy_can_be_stored_again_and_damaged_again() {
        let (repo, _dir) = repo();
        let (first, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        mark(&repo, &[first]);

        let (second, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        assert_ne!(first, second, "the intact copy must be a new row");
        mark(&repo, &[second]);

        let first_hash = chunk_hash(&repo, first);
        let second_hash = chunk_hash(&repo, second);
        assert!(first_hash.starts_with(HASH_A));
        assert!(second_hash.starts_with(HASH_A));
        assert_ne!(first_hash, second_hash);
    }

    #[test]
    fn every_content_using_a_marked_chunk_is_marked() {
        let (repo, _dir) = repo();
        let (chunk, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let (other, _) = crate::test_chunk(&repo, 50, HASH_X).unwrap();
        let c1 = repo
            .find_or_create_content(100, &[0x01; 20], &[chunk])
            .unwrap();
        let c2 = repo
            .find_or_create_content(150, &[0x02; 20], &[other, chunk])
            .unwrap();
        let c3 = repo
            .find_or_create_content(50, &[0x03; 20], &[other])
            .unwrap();

        assert_eq!(mark(&repo, &[chunk]), vec![c1, c2]);

        assert_eq!(find_content(&repo, 100, &[0x01; 20]), None);
        assert_eq!(find_content(&repo, 150, &[0x02; 20]), None);
        assert_eq!(find_content(&repo, 50, &[0x03; 20]), Some(c3));
        assert_eq!(content_hash(&repo, c1), extended(&[0x01; 20], c1));
        assert!(repo.is_content_damaged(c1).unwrap());
        assert!(repo.is_content_damaged(c2).unwrap());
        assert!(!repo.is_content_damaged(c3).unwrap());
    }

    #[test]
    fn marking_twice_changes_nothing() {
        let (repo, _dir) = repo();
        let (chunk, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let content = repo
            .find_or_create_content(100, &[0x01; 20], &[chunk])
            .unwrap();
        mark(&repo, &[chunk]);
        let chunk_before = chunk_hash(&repo, chunk);
        let content_before = content_hash(&repo, content);

        assert_eq!(mark(&repo, &[chunk]), Vec::<i64>::new());

        assert_eq!(chunk_hash(&repo, chunk), chunk_before);
        assert_eq!(content_hash(&repo, content), content_before);
    }

    #[test]
    fn resolve_chunks_still_returns_the_extents_of_a_marked_chunk() {
        let (repo, _dir) = repo();
        let (chunk, ranges) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let content = repo
            .find_or_create_content(100, &[0x01; 20], &[chunk])
            .unwrap();
        mark(&repo, &[chunk]);

        let chunks = repo.resolve_chunks(content).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].extents, ranges);
        assert_eq!(chunks[0].original_hash(), HASH_A);
        assert!(chunks[0].is_marked_damaged());
    }

    #[test]
    fn an_intact_chunk_is_not_marked_damaged() {
        let (repo, _dir) = repo();
        let (chunk, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let content = repo
            .find_or_create_content(100, &[0x01; 20], &[chunk])
            .unwrap();

        let chunks = repo.resolve_chunks(content).unwrap();
        assert_eq!(chunks[0].original_hash(), HASH_A);
        assert!(!chunks[0].is_marked_damaged());
    }

    #[test]
    fn a_missing_content_is_reported_as_such() {
        let (repo, _dir) = repo();
        assert!(matches!(
            repo.is_content_damaged(42),
            Err(crate::Error::NoSuchContent(42))
        ));
    }

    /// A file at `parent_id/name` with its own one-chunk content; returns `(entry, chunk,
    /// content)`. `tag` keeps the hashes of different files apart.
    fn file(repo: &crate::Repository, parent_id: i64, name: &str, tag: u8) -> (i64, i64, i64) {
        let (chunk, _) = crate::test_chunk(repo, 10, &[tag; 20]).unwrap();
        let content = repo
            .find_or_create_content(10, &[tag ^ 0xFF; 20], &[chunk])
            .unwrap();
        let entry = repo.settle_file(parent_id, name, 100, content).unwrap();
        (entry, chunk, content)
    }

    fn empty_content(repo: &crate::Repository) -> i64 {
        repo.find_or_create_content(0, &[0x00; 20], &[]).unwrap()
    }

    fn event(
        found_by: DamageCheck,
        action: DamageAction,
        path: Option<&str>,
        content_id: i64,
        time_millis: i64,
    ) -> DamageEvent {
        DamageEvent {
            time_millis,
            found_by,
            action,
            path: path.map(str::to_string),
            content_id,
        }
    }

    #[test]
    fn a_live_file_with_damaged_content_becomes_a_placeholder() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let d = repo.mkdir(0, "d", 50).unwrap();
        let (original, chunk, content) = file(&repo, d, "a.txt", 0x11);
        let d_time = repo.entry_by_id(d).unwrap().unwrap().time_millis;

        let events = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();

        let placeholder = repo.resolve_path("/d/a.txt").unwrap().unwrap();
        assert_ne!(placeholder.id, original);
        assert_eq!(placeholder.kind, crate::EntryKind::File);
        assert_eq!(placeholder.size, 0);
        assert_eq!(placeholder.time_millis, 100);
        assert_eq!(placeholder.content_id, Some(empty));
        let deleted = repo.deleted_entry_by_id(original).unwrap().unwrap();
        assert_eq!(deleted.deleted_at, 500);
        assert_eq!(deleted.entry.content_id, Some(content));
        assert_eq!(repo.entry_by_id(d).unwrap().unwrap().time_millis, d_time);
        assert_eq!(
            events,
            vec![event(
                DamageCheck::RecoveryCheck,
                DamageAction::ReplacedByPlaceholder,
                Some("/d/a.txt"),
                content,
                500
            )]
        );
        assert_eq!(repo.damage_events().unwrap(), events);
    }

    #[test]
    fn every_entry_of_a_damaged_content_is_recorded() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (a, chunk, content) = file(&repo, 0, "a", 0x22);
        let b = repo.settle_file(0, "b", 100, content).unwrap();
        let x = repo.mkdir(0, "x", 100).unwrap();
        let c = repo.settle_file(x, "c", 100, content).unwrap();
        repo.unlink_file(b, 200).unwrap();
        repo.unlink_file(c, 200).unwrap();
        repo.rmdir(x, 200).unwrap();

        let events = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();

        assert!(repo.deleted_entry_by_id(a).unwrap().is_some());
        let expected = vec![
            event(
                DamageCheck::RecoveryCheck,
                DamageAction::ReplacedByPlaceholder,
                Some("/a"),
                content,
                500,
            ),
            event(
                DamageCheck::RecoveryCheck,
                DamageAction::AlreadyDeleted,
                Some("/b"),
                content,
                500,
            ),
            event(
                DamageCheck::RecoveryCheck,
                DamageAction::AlreadyDeleted,
                Some("/x/c"),
                content,
                500,
            ),
        ];
        assert_eq!(events, expected);
        assert_eq!(repo.damage_events().unwrap(), expected);
    }

    #[test]
    fn the_verification_never_creates_placeholders() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (a, chunk, content) = file(&repo, 0, "a", 0x33);

        let events = repo
            .record_damage(&[chunk], DamageCheck::Verification, 500, empty)
            .unwrap();

        let live = repo.resolve_path("/a").unwrap().unwrap();
        assert_eq!(live.id, a);
        assert_eq!(live.content_id, Some(content));
        assert_eq!(
            events,
            vec![event(
                DamageCheck::Verification,
                DamageAction::KeptInTree,
                Some("/a"),
                content,
                500
            )]
        );
    }

    #[test]
    fn a_damaged_content_without_entries_is_recorded_once() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (chunk, _) = crate::test_chunk(&repo, 10, &[0x44; 20]).unwrap();
        let content = repo
            .find_or_create_content(10, &[0x45; 20], &[chunk])
            .unwrap();

        let events = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();

        assert_eq!(
            events,
            vec![event(
                DamageCheck::RecoveryCheck,
                DamageAction::NoEntry,
                None,
                content,
                500
            )]
        );
    }

    #[test]
    fn an_already_marked_chunk_records_nothing() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (_, chunk, _) = file(&repo, 0, "a", 0x55);
        let first = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();

        let second = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 600, empty)
            .unwrap();

        assert_eq!(second, Vec::new());
        assert_eq!(repo.damage_events().unwrap(), first);
    }

    #[test]
    fn damage_events_survive_reopening() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000)).unwrap();
        let events = {
            let repo = open_repository(&repo_root).unwrap();
            let empty = empty_content(&repo);
            let (_, chunk, _) = file(&repo, 0, "a", 0x66);
            repo.record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
                .unwrap()
        };

        let repo = open_repository(&repo_root).unwrap();
        assert_eq!(repo.damage_events().unwrap(), events);
    }

    #[test]
    fn reclaim_keeps_a_soft_deleted_file_with_damaged_content() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (original, chunk, _) = file(&repo, 0, "a.txt", 0x77);
        repo.record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();

        let result = repo.reclaim(10_000, 0, false).unwrap();

        assert!(repo.deleted_entry_by_id(original).unwrap().is_some());
        assert_eq!(result.kept_damaged, 1);
        assert_eq!(result.purged, 0);
    }

    /// The mark stays, because the intact copy holds the length and hash.
    #[test]
    fn reclaim_purges_a_file_that_is_intact_again_although_its_mark_stayed() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (original, chunk, content) = file(&repo, 0, "a.txt", 0x7D);
        repo.record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();
        file(&repo, 0, "copy.txt", 0x7D);
        repo.clear_damage(&[chunk], 600).unwrap();
        assert!(repo.is_content_damaged(content).unwrap());

        let result = repo.reclaim(10_000, 0, false).unwrap();

        assert_eq!(result.kept_damaged, 0);
        assert!(repo.deleted_entry_by_id(original).unwrap().is_none());
    }

    #[test]
    fn reclaim_keeps_a_soft_deleted_directory_with_a_damaged_descendant() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let d = repo.mkdir(0, "d", 100).unwrap();
        let (old, _, _) = file(&repo, d, "old.txt", 0x78);
        let (original, chunk, _) = file(&repo, d, "new.txt", 0x79);
        repo.record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();
        let placeholder = repo.resolve_path("/d/new.txt").unwrap().unwrap().id;
        repo.unlink_file(old, 600).unwrap();
        repo.unlink_file(placeholder, 600).unwrap();
        repo.rmdir(d, 600).unwrap();

        let result = repo.reclaim(10_000, 0, false).unwrap();

        assert!(repo.deleted_entry_by_id(d).unwrap().is_some());
        assert!(repo.deleted_entry_by_id(original).unwrap().is_some());
        assert!(repo.deleted_entry_by_id(old).unwrap().is_none());
        assert!(repo.deleted_entry_by_id(placeholder).unwrap().is_none());
        assert_eq!(result.kept_damaged, 2);
        assert_eq!(result.purged, 2);
    }

    #[test]
    fn reclaim_frees_a_damaged_chunk_that_no_content_links() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (chunk, _) = crate::test_chunk(&repo, 10, &[0x7C; 20]).unwrap();
        let events = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();
        assert_eq!(events, Vec::new(), "a chunk without a content has no event");

        let result = repo.reclaim(10_000, 0, false).unwrap();

        assert_eq!(result.unlinked_bytes, 10);
        assert_eq!(result.kept_damaged, 0);
        let remaining: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM chunks WHERE id = ?1",
                    [chunk],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(remaining, 0);
    }

    #[test]
    fn reclaim_with_include_damaged_purges_them_as_well() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (original, chunk, _) = file(&repo, 0, "a.txt", 0x7A);
        repo.record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();

        let result = repo.reclaim(10_000, 0, true).unwrap();

        assert!(repo.deleted_entry_by_id(original).unwrap().is_none());
        assert_eq!(result.kept_damaged, 0);
        assert_eq!(result.purged, 1);
    }

    #[test]
    fn the_recovery_check_refuses_a_placeholder_content_that_is_not_empty() {
        let (repo, _dir) = repo();
        let (a, chunk, content) = file(&repo, 0, "a", 0x7B);
        let (_, _, other) = file(&repo, 0, "b", 0x7C);

        let err = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, other)
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::NotTheEmptyContent(id) if id == other),
            "got: {err:?}"
        );
        assert_eq!(repo.find_chunk(10, &[0x7B; 20]).unwrap(), Some(chunk));
        assert_eq!(
            repo.resolve_path("/a").unwrap().unwrap().content_id,
            Some(content)
        );
        assert!(repo.entry_by_id(a).unwrap().is_some());
        assert_eq!(repo.damage_events().unwrap(), Vec::new());
    }

    #[test]
    fn the_recovery_check_refuses_a_missing_placeholder_content() {
        let (repo, _dir) = repo();
        let (_, chunk, _) = file(&repo, 0, "a", 0x7D);

        let err = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, 4242)
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::NoSuchContent(4242)),
            "got: {err:?}"
        );
        assert_eq!(repo.find_chunk(10, &[0x7D; 20]).unwrap(), Some(chunk));
    }

    #[test]
    fn one_call_records_every_content_and_sorts_an_entryless_one_last() {
        let (repo, _dir) = repo();
        let empty = empty_content(&repo);
        let (shared, _) = crate::test_chunk(&repo, 10, &[0x81; 20]).unwrap();
        let orphan = repo
            .find_or_create_content(10, &[0x82; 20], &[shared])
            .unwrap();
        let used = repo
            .find_or_create_content(20, &[0x83; 20], &[shared, shared])
            .unwrap();
        repo.settle_file(0, "z", 100, used).unwrap();
        let d = repo.mkdir(0, "d", 100).unwrap();
        repo.settle_file(d, "a", 100, used).unwrap();

        let events = repo
            .record_damage(&[shared], DamageCheck::Verification, 500, empty)
            .unwrap();

        let expected = vec![
            event(
                DamageCheck::Verification,
                DamageAction::KeptInTree,
                Some("/d/a"),
                used,
                500,
            ),
            event(
                DamageCheck::Verification,
                DamageAction::KeptInTree,
                Some("/z"),
                used,
                500,
            ),
            event(
                DamageCheck::Verification,
                DamageAction::NoEntry,
                None,
                orphan,
                500,
            ),
        ];
        assert_eq!(events, expected);
        assert_eq!(repo.damage_events().unwrap(), expected);
    }

    #[test]
    fn record_damage_in_group_mode_becomes_visible_when_the_group_ends() {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000)).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        let empty = empty_content(&repo);
        let (_, chunk, _) = file(&repo, 0, "a", 0x84);
        let other =
            rusqlite::Connection::open(crate::meta_dir(&repo_root).join(crate::META_DB_FILE))
                .unwrap();
        let committed_events = |conn: &rusqlite::Connection| -> i64 {
            conn.query_row("SELECT count(*) FROM damage_events", [], |row| row.get(0))
                .unwrap()
        };
        repo.begin_groups().unwrap();

        let events = repo
            .record_damage(&[chunk], DamageCheck::RecoveryCheck, 500, empty)
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(
            committed_events(&other),
            0,
            "the open group is not committed"
        );

        repo.end_group(|| Ok(())).unwrap();

        assert_eq!(committed_events(&other), 1);
        let placeholder = repo.resolve_path("/a").unwrap().unwrap();
        assert_eq!(placeholder.content_id, Some(empty));
    }
}
