//! What an integrity check covers (DESIGN-INTEGRITY-005 in `docs/design/integrity-check.md`): the
//! chunks in the order of their position in the store, and the files that use a content.
//!
//! The functions are `pub(crate)` and reached only through [`crate::Repository`]
//! (DESIGN-METADATA-006).

use std::collections::BTreeSet;

use rusqlite::{Connection, params};

use crate::content::{ChunkLocation, StoredChunk};
use crate::damage::entries_of;
use crate::{Error, tree};

/// What an integrity check covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckScope {
    /// Every stored chunk, also those of deleted files and those that no file uses.
    Repository,
    /// The live file with this id, or every live file below the live directory with this id.
    Entry(i64),
}

/// The amount of data in a [`CheckScope`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckTotals {
    pub chunks: u64,
    pub bytes: u64,
}

/// How far [`crate::Repository::next_chunks`] has come. The default is the position before the
/// first chunk.
#[derive(Debug)]
pub struct CheckCursor {
    start: i64,
    key: i64,
}

impl Default for CheckCursor {
    fn default() -> Self {
        CheckCursor { start: -1, key: 0 }
    }
}

/// Recorded lengths that contradict each other.
#[derive(Debug, Default)]
pub struct LengthProblems {
    /// Chunks with a length but without a recorded position in the store.
    pub chunks: Vec<i64>,
    /// Contents whose length is not the sum of their chunk lengths.
    pub contents: Vec<i64>,
}

/// A file that uses a damaged content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AffectedFile {
    pub content_id: i64,
    /// `None` for a content that no file uses.
    pub path: Option<String>,
    pub deleted: bool,
    pub in_scope: bool,
}

/// How many chunks [`next_chunks`] returns at once.
const BATCH: i64 = 1000;

// A start is not unique if the metadata is wrong, so the row id completes the order.
const NEXT_IN_REPOSITORY_SQL: &str = "SELECT e.start, e.rowid, c.id, c.hash, c.length \
     FROM chunk_extents e CROSS JOIN chunks c ON c.id = e.chunk_id \
     WHERE e.seq = 0 AND (e.start, e.rowid) > (?1, ?2) \
     ORDER BY e.start, e.rowid LIMIT ?3";

const NEXT_IN_ENTRY_SQL: &str = "SELECT s.start, s.chunk_id, c.id, c.hash, c.length \
     FROM temp.check_chunks s CROSS JOIN chunks c ON c.id = s.chunk_id \
     WHERE (s.start, s.chunk_id) > (?1, ?2) \
     ORDER BY s.start, s.chunk_id LIMIT ?3";

/// Prepares `scope` on this connection and returns the amount of data in it. For
/// [`CheckScope::Entry`], this fills two temporary tables, which also works on a read-only
/// connection. They keep the memory use independent of the number of files.
pub(crate) fn begin(conn: &Connection, scope: CheckScope) -> Result<CheckTotals, Error> {
    let from = match scope {
        CheckScope::Repository => "chunks c",
        CheckScope::Entry(id) => {
            conn.execute_batch(
                "DROP TABLE IF EXISTS temp.check_contents; \
                 DROP TABLE IF EXISTS temp.check_chunks; \
                 CREATE TEMP TABLE check_contents (id INTEGER PRIMARY KEY); \
                 CREATE TEMP TABLE check_chunks ( \
                   start INTEGER NOT NULL, chunk_id INTEGER NOT NULL, \
                   PRIMARY KEY (start, chunk_id) \
                 ) WITHOUT ROWID;",
            )?;
            conn.execute(
                "WITH RECURSIVE subtree(id) AS ( \
                   SELECT ?1 \
                   UNION ALL \
                   SELECT t.id FROM tree_entries t JOIN subtree s ON t.parent_id = s.id \
                   WHERE t.id != 0 AND t.deleted_at IS NULL \
                 ) \
                 INSERT OR IGNORE INTO temp.check_contents \
                 SELECT e.content_id FROM subtree s JOIN tree_entries e ON e.id = s.id \
                 WHERE e.content_id IS NOT NULL",
                [id],
            )?;
            conn.execute(
                "INSERT OR IGNORE INTO temp.check_chunks \
                 SELECT e.start, e.chunk_id FROM temp.check_contents s \
                 CROSS JOIN content_chunks cc ON cc.content_id = s.id \
                 CROSS JOIN chunk_extents e ON e.chunk_id = cc.chunk_id AND e.seq = 0",
                [],
            )?;
            "temp.check_chunks s JOIN chunks c ON c.id = s.chunk_id"
        }
    };
    let (chunks, bytes): (i64, i64) = conn.query_row(
        &format!("SELECT COUNT(*), COALESCE(SUM(c.length), 0) FROM {from}"),
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(CheckTotals {
        chunks: chunks as u64,
        bytes: bytes as u64,
    })
}

/// The next chunks of `scope` in the order of their first extent in the store, marked ones
/// included. Moves `cursor` past them. Empty at the end. [`begin`] must have prepared the scope.
pub(crate) fn next_chunks(
    conn: &Connection,
    scope: CheckScope,
    cursor: &mut CheckCursor,
) -> Result<Vec<StoredChunk>, Error> {
    let mut next = conn.prepare_cached(match scope {
        CheckScope::Repository => NEXT_IN_REPOSITORY_SQL,
        CheckScope::Entry(_) => NEXT_IN_ENTRY_SQL,
    })?;
    let mut extents = conn
        .prepare_cached("SELECT start, stop FROM chunk_extents WHERE chunk_id = ?1 ORDER BY seq")?;
    let mut rows = next.query(params![cursor.start, cursor.key, BATCH])?;
    let mut chunks = Vec::new();
    while let Some(row) = rows.next()? {
        cursor.start = row.get(0)?;
        cursor.key = row.get(1)?;
        let id: i64 = row.get(2)?;
        chunks.push(StoredChunk {
            id,
            location: ChunkLocation {
                hash: row.get(3)?,
                length: row.get::<_, i64>(4)? as u64,
                extents: extents
                    .query_map([id], |row| {
                        Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64))
                    })?
                    .collect::<Result<_, _>>()?,
            },
        });
    }
    Ok(chunks)
}

/// The recorded lengths in `scope` that contradict each other. [`next_chunks`] does not return the
/// chunks listed here.
pub(crate) fn length_problems(
    conn: &Connection,
    scope: CheckScope,
) -> Result<LengthProblems, Error> {
    let (chunks, contents) = match scope {
        CheckScope::Repository => ("", ""),
        CheckScope::Entry(_) => (
            "AND c.id IN (SELECT cc.chunk_id FROM temp.check_contents s \
             CROSS JOIN content_chunks cc ON cc.content_id = s.id)",
            "AND c.id IN (SELECT id FROM temp.check_contents)",
        ),
    };
    let ids = |sql: &str| -> Result<Vec<i64>, Error> {
        conn.prepare(sql)?
            .query_map([], |row| row.get(0))?
            .collect::<Result<_, _>>()
            .map_err(Error::from)
    };
    Ok(LengthProblems {
        chunks: ids(&format!(
            "SELECT c.id FROM chunks c WHERE c.length != 0 AND NOT EXISTS ( \
               SELECT 1 FROM chunk_extents e WHERE e.chunk_id = c.id AND e.seq = 0 \
             ) {chunks} ORDER BY c.id"
        ))?,
        contents: ids(&format!(
            "SELECT c.id FROM contents c WHERE c.length != ( \
               SELECT COALESCE(SUM(ch.length), 0) FROM content_chunks cc \
               JOIN chunks ch ON ch.id = cc.chunk_id WHERE cc.content_id = c.id \
             ) {contents} ORDER BY c.id"
        ))?,
    })
}

/// Those of `content_ids` that a file in `scope` uses, or all of them for the whole repository.
pub(crate) fn contents_in_scope(
    conn: &Connection,
    scope: CheckScope,
    content_ids: &BTreeSet<i64>,
) -> Result<BTreeSet<i64>, Error> {
    if scope == CheckScope::Repository {
        return Ok(content_ids.clone());
    }
    let mut stmt = conn.prepare("SELECT 1 FROM temp.check_contents WHERE id = ?1")?;
    let mut in_scope = BTreeSet::new();
    for &id in content_ids {
        if stmt.exists([id])? {
            in_scope.insert(id);
        }
    }
    Ok(in_scope)
}

/// The files that use one of `content_ids`: live ones first, then deleted ones, each ordered by
/// path. A content without a file follows at the end, without a path.
pub(crate) fn affected_files(
    conn: &Connection,
    scope: CheckScope,
    content_ids: &BTreeSet<i64>,
) -> Result<Vec<AffectedFile>, Error> {
    let root = match scope {
        CheckScope::Repository => None,
        CheckScope::Entry(id) => Some(tree::full_path(conn, id)?),
    };
    let in_scope = |path: Option<&str>, deleted: bool| match (&root, path) {
        (None, _) => true,
        (Some(root), Some(path)) if !deleted => {
            let below = path.strip_prefix(root.trim_end_matches('/'));
            below.is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        }
        _ => false,
    };
    let mut files = Vec::new();
    for &content_id in content_ids {
        let entries = entries_of(conn, content_id)?;
        if entries.is_empty() {
            files.push(AffectedFile {
                content_id,
                path: None,
                deleted: false,
                in_scope: in_scope(None, false),
            });
        }
        for (entry_id, deleted) in entries {
            let path = tree::full_path(conn, entry_id)?;
            files.push(AffectedFile {
                content_id,
                in_scope: in_scope(Some(&path), deleted),
                path: Some(path),
                deleted,
            });
        }
    }
    files.sort_by(|a, b| {
        (a.path.is_none(), a.deleted, &a.path).cmp(&(b.path.is_none(), b.deleted, &b.path))
    });
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Repository, RepositorySettings, init_repository, open_repository, open_repository_read_only,
    };

    fn repo() -> (Repository, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000))
            .expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        (repo, dir)
    }

    fn chunk(repo: &Repository, tag: u8) -> i64 {
        crate::test_chunk(repo, 10, &[tag; 20]).unwrap().0
    }

    fn file(repo: &Repository, dir: i64, name: &str, tag: u8, chunks: &[i64]) -> (i64, i64) {
        let content = repo
            .find_or_create_content(10 * chunks.len() as i64, &[tag; 20], chunks)
            .unwrap();
        (repo.settle_file(dir, name, 100, content).unwrap(), content)
    }

    fn chunk_ids(repo: &Repository, scope: CheckScope) -> Vec<i64> {
        let mut cursor = CheckCursor::default();
        let mut ids = Vec::new();
        loop {
            let chunks = repo.next_chunks(scope, &mut cursor).unwrap();
            if chunks.is_empty() {
                return ids;
            }
            ids.extend(chunks.iter().map(|chunk| chunk.id));
        }
    }

    #[test]
    fn the_whole_repository_comes_in_store_order_and_every_chunk_once() {
        let (repo, _dir) = repo();
        let count = 2500u64;
        repo.with_transaction(|conn, _cache| {
            for i in 0..count {
                let mut hash = [0u8; 20];
                hash[..8].copy_from_slice(&i.to_be_bytes());
                // Two extents each: the second one lies far behind all first ones.
                let start = (count - i) * 100;
                crate::content::insert_chunk_at(
                    conn,
                    15,
                    &hash,
                    &[(start, start + 10), (start + 1_000_000, start + 1_000_005)],
                )?;
            }
            Ok(())
        })
        .unwrap();

        let totals = repo.begin_check(CheckScope::Repository).unwrap();
        assert_eq!((totals.chunks, totals.bytes), (count, 15 * count));
        let mut cursor = CheckCursor::default();
        let mut starts = Vec::new();
        loop {
            let chunks = repo
                .next_chunks(CheckScope::Repository, &mut cursor)
                .unwrap();
            if chunks.is_empty() {
                break;
            }
            for chunk in chunks {
                let extents = &chunk.location.extents;
                assert_eq!(extents.len(), 2);
                assert_eq!(extents[1].0, extents[0].0 + 1_000_000);
                assert_eq!(chunk.location.length, 15);
                starts.push(extents[0].0);
            }
        }
        let expected: Vec<u64> = (1..=count).map(|i| i * 100).collect();
        assert_eq!(starts, expected);
    }

    #[test]
    fn the_whole_repository_is_walked_along_the_index() {
        let (repo, _dir) = repo();
        let plan: Vec<String> = repo
            .with_connection(|conn, _cache| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {NEXT_IN_REPOSITORY_SQL}"))?
                    .query_map([-1, 0, 1000], |row| row.get(3))?
                    .collect::<Result<_, _>>()
                    .map_err(Error::from)
            })
            .unwrap();
        assert!(
            plan[0].starts_with("SEARCH") && plan[0].contains("chunk_extents_start_idx"),
            "got: {plan:?}"
        );
        assert!(!plan.iter().any(|s| s.contains("TEMP B-TREE")), "{plan:?}");
    }

    #[test]
    fn a_directory_scope_has_the_chunks_of_its_live_files_only() {
        let (repo, _dir) = repo();
        let c: Vec<i64> = (1..=5).map(|tag| chunk(&repo, tag)).collect();
        let d = repo.mkdir(0, "d", 50).unwrap();
        let sub = repo.mkdir(d, "sub", 50).unwrap();
        let other = repo.mkdir(0, "other", 50).unwrap();
        file(&repo, d, "a", 0x11, &[c[0], c[1]]);
        let (b, _) = file(&repo, sub, "b", 0x12, &[c[1], c[2], c[1]]);
        file(&repo, other, "c", 0x13, &[c[3]]);
        let (x, _) = file(&repo, d, "x", 0x14, &[c[4]]);
        repo.unlink_file(x, 200).unwrap();

        let scope = CheckScope::Entry(d);
        let totals = repo.begin_check(scope).unwrap();
        assert_eq!((totals.chunks, totals.bytes), (3, 30));
        assert_eq!(chunk_ids(&repo, scope), [c[0], c[1], c[2]]);

        // A second check on the same connection starts from scratch.
        let scope = CheckScope::Entry(b);
        assert_eq!(repo.begin_check(scope).unwrap().chunks, 2);
        assert_eq!(chunk_ids(&repo, scope), [c[1], c[2]]);

        let scope = CheckScope::Entry(0);
        assert_eq!(repo.begin_check(scope).unwrap().chunks, 4);
    }

    #[test]
    fn the_whole_repository_includes_deleted_files_and_chunks_without_a_content() {
        let (repo, _dir) = repo();
        let (deleted, orphan) = (chunk(&repo, 1), chunk(&repo, 2));
        let (x, _) = file(&repo, 0, "x", 0x11, &[deleted]);
        repo.unlink_file(x, 200).unwrap();

        repo.begin_check(CheckScope::Repository).unwrap();
        assert_eq!(chunk_ids(&repo, CheckScope::Repository), [deleted, orphan]);
    }

    #[test]
    fn a_scope_works_on_a_read_only_connection() {
        let (repo, dir) = repo();
        let c = chunk(&repo, 1);
        let (_, content) = file(&repo, 0, "a", 0x11, &[c]);
        let read_only = open_repository_read_only(&dir.path().join("repo")).unwrap();

        let scope = CheckScope::Entry(0);
        assert_eq!(read_only.begin_check(scope).unwrap().chunks, 1);
        assert_eq!(chunk_ids(&read_only, scope), [c]);
        assert_eq!(
            read_only
                .contents_in_scope(scope, &BTreeSet::from([content, 99]))
                .unwrap(),
            BTreeSet::from([content])
        );
    }

    #[test]
    fn a_chunk_without_extents_and_a_content_with_a_wrong_length_are_length_problems() {
        let (repo, _dir) = repo();
        let (c1, c2, c3) = (chunk(&repo, 1), chunk(&repo, 2), chunk(&repo, 3));
        let d = repo.mkdir(0, "d", 50).unwrap();
        file(&repo, 0, "a", 0x11, &[c1]);
        let (_, wrong) = file(&repo, d, "b", 0x12, &[c2, c3]);
        repo.with_transaction(|conn, _cache| {
            conn.execute("DELETE FROM chunk_extents WHERE chunk_id = ?1", [c1])?;
            conn.execute("UPDATE contents SET length = 7 WHERE id = ?1", [wrong])?;
            Ok(())
        })
        .unwrap();

        let problems = |scope| {
            repo.begin_check(scope).unwrap();
            let found = repo.length_problems(scope).unwrap();
            (found.chunks, found.contents)
        };
        assert_eq!(problems(CheckScope::Repository), (vec![c1], vec![wrong]));
        assert_eq!(problems(CheckScope::Entry(0)), (vec![c1], vec![wrong]));
        assert_eq!(problems(CheckScope::Entry(d)), (vec![], vec![wrong]));
    }

    #[test]
    fn affected_files_outside_the_scope_are_flagged() {
        let (repo, _dir) = repo();
        let c = chunk(&repo, 1);
        let d = repo.mkdir(0, "d", 50).unwrap();
        let dd = repo.mkdir(0, "dd", 50).unwrap();
        let (_, content) = file(&repo, d, "a", 0x11, &[c]);
        file(&repo, dd, "b", 0x11, &[c]);
        let (x, _) = file(&repo, d, "x", 0x11, &[c]);
        repo.unlink_file(x, 200).unwrap();
        let unused = repo
            .find_or_create_content(20, &[0x12; 20], &[c, c])
            .unwrap();

        let files = |scope| -> Vec<(Option<String>, bool, bool)> {
            repo.affected_files(scope, &BTreeSet::from([content, unused]))
                .unwrap()
                .into_iter()
                .map(|file| (file.path, file.deleted, file.in_scope))
                .collect()
        };
        let path = |path: &str| Some(path.to_string());
        assert_eq!(
            files(CheckScope::Repository),
            [
                (path("/d/a"), false, true),
                (path("/dd/b"), false, true),
                (path("/d/x"), true, true),
                (None, false, true),
            ]
        );
        assert_eq!(
            files(CheckScope::Entry(d)),
            [
                (path("/d/a"), false, true),
                (path("/dd/b"), false, false),
                (path("/d/x"), true, false),
                (None, false, false),
            ]
        );
    }
}
