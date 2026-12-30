//! The metadata side of the integrity check (DESIGN-INTEGRITY-005 to -007 in
//! `docs/design/integrity-check.md`).
//!
//! The functions are `pub(crate)` and reached only through [`crate::Repository`]
//! (DESIGN-METADATA-006).

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, params};

use crate::damage::{
    DAMAGED_HASH_WIDTH, HASH_WIDTH, entries_of, mark_chunks, mark_contents, store_events,
};
use crate::{DamageAction, DamageCheck, DamageEvent, Error, tree};

/// Checks the structure of the metadata database. Without `quick`, also compares every index with
/// its table, and looks for references to missing rows. Returns what SQLite found, empty for an
/// intact database. An error that says that the database is damaged is a finding as well.
pub(crate) fn check_metadata(conn: &Connection, quick: bool) -> Result<Vec<String>, Error> {
    let pragma = if quick {
        "PRAGMA quick_check(100)"
    } else {
        "PRAGMA integrity_check(100)"
    };
    let mut findings = Vec::new();
    let result = (|| {
        for finding in conn.prepare(pragma)?.query_map([], |row| row.get(0))? {
            findings.push(finding?);
        }
        if findings == ["ok"] {
            findings.clear();
            if !quick {
                findings = missing_references(conn)?;
            }
        }
        Ok(())
    })();
    match result {
        Ok(()) => {}
        Err(err) => {
            let err = Error::Sqlite(err);
            if !err.is_database_damage() {
                return Err(err);
            }
            findings.push(err.to_string());
        }
    }
    Ok(findings)
}

/// One text per pair of tables with references to missing rows.
fn missing_references(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut counts: BTreeMap<(String, String), u64> = BTreeMap::new();
    let mut stmt = conn.prepare("PRAGMA foreign_key_check")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        *counts.entry((row.get(0)?, row.get(2)?)).or_default() += 1;
    }
    Ok(counts
        .into_iter()
        .map(|((table, parent), count)| {
            format!("{table}: {count} row(s) refer to a missing row of {parent}")
        })
        .collect())
}

/// The chunks that are marked damaged and that no content uses.
pub(crate) fn damaged_chunks_without_content(conn: &Connection) -> Result<BTreeSet<i64>, Error> {
    conn.prepare(
        "SELECT id FROM chunks c WHERE length(hash) = ?1 \
         AND NOT EXISTS (SELECT 1 FROM content_chunks WHERE chunk_id = c.id)",
    )?
    .query_map([DAMAGED_HASH_WIDTH as i64], |row| row.get(0))?
    .collect::<Result<_, _>>()
    .map_err(Error::from)
}

/// Whether an unmarked chunk holds the length and original hash of the marked chunk `chunk_id`, so
/// that [`clear_damage`] has to keep the mark.
pub(crate) fn has_unmarked_copy(conn: &Connection, chunk_id: i64) -> Result<bool, Error> {
    conn.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM chunks m JOIN chunks c \
           ON c.length = m.length AND c.hash = substr(m.hash, 1, ?2) WHERE m.id = ?1)",
    )?
    .query_row(params![chunk_id, HASH_WIDTH as i64], |row| row.get(0))
    .map_err(Error::from)
}

/// The contents that are marked damaged and whose latest event does not say that the damage no
/// longer exists. A mark can outlive the damage: see [`clear_damage`].
pub(crate) fn known_damaged_contents(conn: &Connection) -> Result<BTreeSet<i64>, Error> {
    let latest: BTreeMap<i64, i64> = conn
        .prepare(
            "SELECT content_id, action FROM damage_events \
             WHERE id IN (SELECT MAX(id) FROM damage_events GROUP BY content_id)",
        )?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut marked: BTreeSet<i64> = conn
        .prepare("SELECT id FROM contents WHERE length(hash) = ?1")?
        .query_map([DAMAGED_HASH_WIDTH as i64], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    marked.retain(|id| latest.get(id) != Some(&(DamageAction::NoLongerDamaged as i64)));
    Ok(marked)
}

/// Marks `chunk_ids`, every content that uses one of them, and `content_ids` damaged. Records the
/// files of each of these contents that was not known to be damaged, and returns these events
/// ordered by path. Live files stay in the tree. Runs inside the caller's transaction.
pub(crate) fn record_verified_damage(
    conn: &Connection,
    chunk_ids: &[i64],
    content_ids: &[i64],
    time_millis: i64,
) -> Result<Vec<DamageEvent>, Error> {
    let known = known_damaged_contents(conn)?;
    let mut contents: BTreeSet<i64> = content_ids.iter().copied().collect();
    contents.extend(
        contents_using(conn, chunk_ids)?
            .into_iter()
            .map(|(_, id)| id),
    );
    mark_chunks(conn, chunk_ids)?;
    mark_contents(conn, content_ids)?;
    let mut events = Vec::new();
    for &content_id in contents.difference(&known) {
        push_events(
            conn,
            content_id,
            time_millis,
            &mut events,
            |deleted| match deleted {
                Some(true) => DamageAction::AlreadyDeleted,
                Some(false) => DamageAction::KeptInTree,
                None => DamageAction::NoEntry,
            },
        )?;
    }
    store_events(conn, &mut events)?;
    Ok(events)
}

/// Removes the marks of `intact_chunk_ids`, whose data a verification found intact, and of the
/// contents that have no other damage. Runs inside the caller's transaction.
///
/// If an intact copy with the same length and hash was stored in the meantime, the mark has to
/// stay, because only one row can hold them. The event is recorded all the same, and
/// [`known_damaged_contents`] no longer names the content.
pub(crate) fn clear_damage(
    conn: &Connection,
    intact_chunk_ids: &[i64],
    time_millis: i64,
) -> Result<Vec<DamageEvent>, Error> {
    let contents = intact_again(conn, intact_chunk_ids)?;
    for &chunk_id in intact_chunk_ids {
        unmark(conn, "chunks", chunk_id)?;
    }
    let mut events = Vec::new();
    for content_id in contents {
        unmark(conn, "contents", content_id)?;
        push_events(conn, content_id, time_millis, &mut events, |_| {
            DamageAction::NoLongerDamaged
        })?;
    }
    store_events(conn, &mut events)?;
    Ok(events)
}

/// The contents known to be damaged that have no damage left if the data of `intact_chunk_ids` is
/// intact.
pub(crate) fn intact_again(
    conn: &Connection,
    intact_chunk_ids: &[i64],
) -> Result<BTreeSet<i64>, Error> {
    let known = known_damaged_contents(conn)?;
    let intact: BTreeSet<i64> = intact_chunk_ids.iter().copied().collect();
    // Each content once, however many of its chunks are listed.
    let users: BTreeSet<i64> = contents_using(conn, intact_chunk_ids)?
        .into_iter()
        .map(|(_, content_id)| content_id)
        .collect();
    let mut contents = BTreeSet::new();
    for &content_id in users.intersection(&known) {
        if is_intact(conn, content_id, &intact)? {
            contents.insert(content_id);
        }
    }
    Ok(contents)
}

/// Whether every marked chunk of `content_id` is in `intact`, and its length is the sum of its
/// chunk lengths.
fn is_intact(conn: &Connection, content_id: i64, intact: &BTreeSet<i64>) -> Result<bool, Error> {
    let length: i64 = conn.query_row(
        "SELECT length FROM contents WHERE id = ?1",
        [content_id],
        |row| row.get(0),
    )?;
    let mut stmt = conn.prepare_cached(
        "SELECT c.id, c.length, length(c.hash) FROM content_chunks cc \
         JOIN chunks c ON c.id = cc.chunk_id WHERE cc.content_id = ?1",
    )?;
    let mut rows = stmt.query([content_id])?;
    let mut sum = 0;
    while let Some(row) = rows.next()? {
        if row.get::<_, i64>(2)? != HASH_WIDTH as i64 && !intact.contains(&row.get(0)?) {
            return Ok(false);
        }
        sum += row.get::<_, i64>(1)?;
    }
    Ok(sum == length)
}

/// Every pair `(chunk, content)` of a chunk in `chunk_ids` and a content that uses it.
pub(crate) fn contents_using(
    conn: &Connection,
    chunk_ids: &[i64],
) -> Result<Vec<(i64, i64)>, Error> {
    let mut stmt =
        conn.prepare_cached("SELECT DISTINCT content_id FROM content_chunks WHERE chunk_id = ?1")?;
    let mut pairs = Vec::new();
    for &chunk_id in chunk_ids {
        for content_id in stmt.query_map([chunk_id], |row| row.get(0))? {
            pairs.push((chunk_id, content_id?));
        }
    }
    Ok(pairs)
}

/// Adds one event per entry that uses `content_id`, or one without a path. `action` gets whether
/// the entry is soft-deleted, `None` if there is no entry.
fn push_events(
    conn: &Connection,
    content_id: i64,
    time_millis: i64,
    events: &mut Vec<DamageEvent>,
    action: impl Fn(Option<bool>) -> DamageAction,
) -> Result<(), Error> {
    let mut push = |deleted, path| {
        events.push(DamageEvent {
            time_millis,
            found_by: DamageCheck::Verification,
            action: action(deleted),
            path,
            content_id,
        });
    };
    let entries = entries_of(conn, content_id)?;
    if entries.is_empty() {
        push(None, None);
    }
    for (entry_id, deleted) in entries {
        push(Some(deleted), Some(tree::full_path(conn, entry_id)?));
    }
    Ok(())
}

/// Gives row `id` of `table` (`chunks` or `contents`) its original hash back. Does nothing if it is
/// not marked, or if another row holds the same length and hash.
fn unmark(conn: &Connection, table: &str, id: i64) -> Result<(), Error> {
    // `OR IGNORE` skips the row if the unique constraint on length and hash would be violated.
    conn.execute(
        &format!(
            "UPDATE OR IGNORE {table} SET hash = substr(hash, 1, ?2) \
             WHERE id = ?1 AND length(hash) = ?3"
        ),
        params![id, HASH_WIDTH as i64, DAMAGED_HASH_WIDTH as i64],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        DamageAction, DamageCheck, Repository, RepositorySettings, init_repository, open_repository,
    };

    fn repo() -> (Repository, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000))
            .expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        (repo, dir)
    }

    /// A chunk of 10 bytes with the hash `[tag; 20]`.
    fn chunk(repo: &Repository, tag: u8) -> i64 {
        crate::test_chunk(repo, 10, &[tag; 20]).unwrap().0
    }

    /// A content made of `chunks`, 10 bytes each, with the hash `[tag; 20]`.
    fn content(repo: &Repository, tag: u8, chunks: &[i64]) -> i64 {
        repo.find_or_create_content(10 * chunks.len() as i64, &[tag; 20], chunks)
            .unwrap()
    }

    /// The events as `(action, path)`.
    fn short(events: &[crate::DamageEvent]) -> Vec<(DamageAction, Option<&str>)> {
        events
            .iter()
            .map(|event| (event.action, event.path.as_deref()))
            .collect()
    }

    #[test]
    fn verified_damage_keeps_live_files_and_records_them_once() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        let content = content(&repo, 2, &[c]);
        repo.settle_file(0, "a.txt", 100, content).unwrap();
        let old = repo.settle_file(0, "old.txt", 100, content).unwrap();
        repo.unlink_file(old, 200).unwrap();

        let events = repo.record_verified_damage(&[c], &[], 500).unwrap();

        assert_eq!(
            short(&events),
            [
                (DamageAction::KeptInTree, Some("/a.txt")),
                (DamageAction::AlreadyDeleted, Some("/old.txt")),
            ]
        );
        assert!(events.iter().all(|event| event.time_millis == 500
            && event.found_by == DamageCheck::Verification
            && event.content_id == content));
        assert!(repo.is_content_damaged(content).unwrap());
        assert!(repo.resolve_path("/a.txt").unwrap().is_some());

        assert_eq!(repo.record_verified_damage(&[c], &[], 600).unwrap(), []);
        assert_eq!(repo.damage_events().unwrap(), events);
    }

    #[test]
    fn a_content_can_be_recorded_without_a_damaged_chunk() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        let content = content(&repo, 2, &[c]);

        let events = repo.record_verified_damage(&[], &[content], 500).unwrap();

        assert_eq!(short(&events), [(DamageAction::NoEntry, None)]);
        assert!(repo.is_content_damaged(content).unwrap());
        assert_eq!(repo.find_chunk(10, &[1; 20]).unwrap(), Some(c));
    }

    #[test]
    fn clearing_restores_the_hash_and_records_an_event() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        let content = content(&repo, 2, &[c]);
        repo.settle_file(0, "a.txt", 100, content).unwrap();
        repo.record_verified_damage(&[c], &[], 500).unwrap();
        assert_eq!(
            repo.known_damaged_contents().unwrap(),
            BTreeSet::from([content])
        );

        let cleared = repo.clear_damage(&[c], 600).unwrap();

        assert_eq!(
            short(&cleared),
            [(DamageAction::NoLongerDamaged, Some("/a.txt"))]
        );
        assert_eq!(repo.find_chunk(10, &[1; 20]).unwrap(), Some(c));
        assert!(!repo.is_content_damaged(content).unwrap());
        assert_eq!(
            repo.find_or_create_content(10, &[2; 20], &[c]).unwrap(),
            content
        );
        assert_eq!(
            repo.damage_events().unwrap().last(),
            cleared.last(),
            "the event is stored"
        );
        assert!(repo.known_damaged_contents().unwrap().is_empty());
    }

    #[test]
    fn a_content_with_another_damaged_chunk_stays_marked() {
        let (repo, _dir) = repo();
        let (c1, c2) = (chunk(&repo, 1), chunk(&repo, 2));
        let content = content(&repo, 3, &[c1, c2]);
        repo.record_verified_damage(&[c1, c2], &[], 500).unwrap();

        assert_eq!(repo.clear_damage(&[c1], 600).unwrap(), []);
        assert!(repo.is_content_damaged(content).unwrap());

        assert_eq!(repo.clear_damage(&[c2], 700).unwrap().len(), 1);
        assert!(!repo.is_content_damaged(content).unwrap());
    }

    /// The effort must not grow with the square of the number of chunks: with 6000 chunks, that
    /// took 36 million steps instead of 6000.
    #[test]
    fn a_large_file_is_cleared_in_one_pass() {
        let (repo, _dir) = repo();
        let count = 6000i64;
        let chunks: Vec<i64> = repo
            .with_transaction(|conn, _cache| {
                (0..count)
                    .map(|i| {
                        let mut hash = [0u8; 20];
                        hash[..8].copy_from_slice(&i.to_be_bytes());
                        let start = i as u64 * 10;
                        crate::content::insert_chunk_at(conn, 10, &hash, &[(start, start + 10)])
                    })
                    .collect()
            })
            .unwrap();
        content(&repo, 2, &chunks);
        repo.record_verified_damage(&chunks, &[], 500).unwrap();

        let start = std::time::Instant::now();
        assert_eq!(repo.clear_damage(&chunks, 600).unwrap().len(), 1);
        let elapsed = start.elapsed();
        assert!(elapsed.as_secs() < 3, "took {elapsed:?}");
    }

    #[test]
    fn a_content_with_a_wrong_length_stays_marked() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        let content = repo.find_or_create_content(99, &[2; 20], &[c]).unwrap();
        repo.record_verified_damage(&[c], &[content], 500).unwrap();

        assert_eq!(repo.clear_damage(&[c], 600).unwrap(), []);
        assert!(repo.is_content_damaged(content).unwrap());
    }

    /// A damaged chunk and content at `/a.txt`, and an intact second copy of both at `/b.txt`.
    fn damaged_with_an_intact_copy(repo: &Repository) -> (i64, i64) {
        let c = chunk(repo, 1);
        let damaged = content(repo, 2, &[c]);
        repo.settle_file(0, "a.txt", 100, damaged).unwrap();
        repo.record_verified_damage(&[c], &[], 500).unwrap();
        let copy = chunk(repo, 1);
        let copy_content = content(repo, 2, &[copy]);
        repo.settle_file(0, "b.txt", 100, copy_content).unwrap();
        (c, damaged)
    }

    #[test]
    fn a_chunk_with_an_intact_copy_keeps_its_mark_and_is_reported_once() {
        let (repo, _dir) = repo();
        let (c, damaged) = damaged_with_an_intact_copy(&repo);

        let cleared = repo.clear_damage(&[c], 600).unwrap();

        assert_eq!(
            short(&cleared),
            [(DamageAction::NoLongerDamaged, Some("/a.txt"))]
        );
        assert!(repo.is_content_damaged(damaged).unwrap());
        assert!(repo.known_damaged_contents().unwrap().is_empty());
        assert_eq!(repo.clear_damage(&[c], 700).unwrap(), []);
    }

    #[test]
    fn damage_after_a_kept_mark_is_recorded_again() {
        let (repo, _dir) = repo();
        let (c, damaged) = damaged_with_an_intact_copy(&repo);
        repo.clear_damage(&[c], 600).unwrap();

        let events = repo.record_verified_damage(&[c], &[], 700).unwrap();

        assert_eq!(short(&events), [(DamageAction::KeptInTree, Some("/a.txt"))]);
        assert_eq!(
            repo.known_damaged_contents().unwrap(),
            BTreeSet::from([damaged])
        );
    }

    #[test]
    fn a_chunk_without_a_content_is_known_and_cleared() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        repo.record_verified_damage(&[c], &[], 500).unwrap();
        assert_eq!(repo.find_chunk(10, &[1; 20]).unwrap(), None);
        assert_eq!(
            repo.damaged_chunks_without_content().unwrap(),
            BTreeSet::from([c])
        );
        assert!(!repo.has_unmarked_copy(c).unwrap());

        let cleared = repo.clear_damage(&[c], 600).unwrap();

        assert_eq!(cleared, []);
        assert_eq!(
            repo.damaged_chunks_without_content().unwrap(),
            BTreeSet::new()
        );
        assert_eq!(repo.find_chunk(10, &[1; 20]).unwrap(), Some(c));
    }

    /// Overwrites `len` bytes at `offset` of the metadata database of the closed repository.
    fn overwrite_database(dir: &tempfile::TempDir, offset: u64, len: usize) {
        use std::io::{Seek, SeekFrom, Write};
        let path = crate::meta_dir(&dir.path().join("repo")).join("repository.sqlite3");
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&vec![0xFF; len]).unwrap();
    }

    #[test]
    fn an_intact_database_has_no_findings() {
        let (repo, _dir) = repo();
        for quick in [false, true] {
            assert_eq!(repo.check_metadata(quick).unwrap(), Vec::<String>::new());
        }
    }

    #[test]
    fn a_reference_to_a_missing_row_is_a_finding() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        let content = content(&repo, 2, &[c]);
        repo.settle_file(0, "a.txt", 100, content).unwrap();
        repo.settle_file(0, "b.txt", 100, content).unwrap();
        repo.with_connection(|conn, _cache| {
            conn.execute_batch(
                "PRAGMA foreign_keys = OFF; DELETE FROM contents; PRAGMA foreign_keys = ON;",
            )?;
            Ok(())
        })
        .unwrap();

        assert_eq!(
            repo.check_metadata(false).unwrap(),
            [
                "content_chunks: 1 row(s) refer to a missing row of contents",
                "tree_entries: 2 row(s) refer to a missing row of contents",
            ]
        );
        assert_eq!(repo.check_metadata(true).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn reading_ahead_covers_the_whole_database() {
        let (repo, dir) = repo();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let database = crate::meta_dir(&repo_root).join("repository.sqlite3");
        assert_eq!(
            crate::read_ahead_metadata(&repo_root).unwrap(),
            std::fs::metadata(database).unwrap().len()
        );
    }

    #[test]
    fn a_damaged_page_is_a_finding() {
        let (repo, dir) = repo();
        repo.with_transaction(|conn, _cache| {
            for i in 0..2000i64 {
                conn.execute(
                    "INSERT INTO damage_events (time, found_by, action, path, content_id) \
                     VALUES (1, 0, 0, printf('/%0200d', ?1), ?1)",
                    [i],
                )?;
            }
            Ok(())
        })
        .unwrap();
        drop(repo);
        overwrite_database(&dir, 4096 * 60, 4096 * 5);

        let repo = open_repository(&dir.path().join("repo")).unwrap();
        for quick in [false, true] {
            assert_ne!(repo.check_metadata(quick).unwrap(), Vec::<String>::new());
        }
    }

    #[test]
    fn a_file_that_is_not_a_database_counts_as_database_damage() {
        let (repo, dir) = repo();
        drop(repo);
        overwrite_database(&dir, 0, 100);
        let repo_root = dir.path().join("repo");
        for result in [
            open_repository(&repo_root),
            crate::open_repository_read_only(&repo_root),
        ] {
            let err = result.expect_err("the open must fail");
            assert!(err.is_database_damage(), "got: {err}");
            assert!(!err.is_missing_write_access(), "got: {err}");
        }
    }

    #[test]
    #[cfg(unix)]
    fn a_write_protected_repository_counts_as_missing_write_access() {
        use std::os::unix::fs::PermissionsExt;
        let (repo, dir) = repo();
        drop(repo);
        let repo_root = dir.path().join("repo");
        let meta = crate::meta_dir(&repo_root);
        let set_mode = |mode| {
            std::fs::set_permissions(&meta, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        set_mode(0o555);
        let results = [
            open_repository(&repo_root),
            crate::open_repository_read_only(&repo_root),
        ];
        // A user with all rights, such as root in a container, can write all the same.
        let write_protected = std::fs::File::create(meta.join("probe")).is_err();
        set_mode(0o755);
        if write_protected {
            for result in results {
                let err = result.expect_err("the open must fail");
                assert!(err.is_missing_write_access(), "got: {err}");
                assert!(!err.is_database_damage(), "got: {err}");
            }
        }
    }
}
