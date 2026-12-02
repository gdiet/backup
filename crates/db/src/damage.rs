//! Damaged data (DESIGN-INTEGRITY-001 in `docs/design/damaged-data.md`): a damaged chunk, and
//! every content that uses it, carries an extended hash. A lookup always passes an intact-width
//! hash and therefore never finds such a row, so no deduplication and no reference ingest reuses
//! it (REQ-INTEGRITY-004).
//!
//! `pub(crate)` only, reached exclusively through [`crate::Repository`] (DESIGN-METADATA-006).

use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, params};

use crate::Error;

/// The width of an intact `chunks.hash` or `contents.hash`.
pub(crate) const HASH_WIDTH: usize = 20;
/// The width of a damaged row's hash: the original hash, then the row's own id as 8 bytes
/// big-endian. The id makes it unique, so the same bytes can be stored and damaged again.
pub(crate) const DAMAGED_HASH_WIDTH: usize = HASH_WIDTH + 8;

/// Marks every chunk in `chunk_ids` that is not marked yet, then every content that uses one of
/// them and is not marked yet. Returns the ids of the contents this call marked, ascending.
/// Unknown ids are skipped. Runs inside the caller's transaction.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Repository::record_damage, its caller, follows in the next commit"
    )
)]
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

/// Extends the hash of row `id` in `table` (`chunks` or `contents`) if it is not extended yet.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Repository::record_damage, its caller, follows in the next commit"
    )
)]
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
}
