//! Deduplication-index bookkeeping - `contents`/`chunks`/`content_chunks` (REQ-STORAGE-001/002 in
//! `requirements/functional/storage.md`): find-or-create lookups by `(length, hash)`, and
//! recording a newly-resolved chunk's byte range(s). Byte positions for an ordinary new chunk come
//! from [`crate::allocation`] and are recorded by [`insert_chunk`]; [`insert_chunk_at`] is the one
//! exception, taking caller-supplied positions instead (temporary, migration-only - see its own
//! doc comment). Either way this module never touches `crates/store` itself, only records where a
//! chunk's bytes belong (DESIGN-STORE-002/003 in `docs/design/byte-store.md`) - actually writing
//! them there, if that has not already happened, is the caller's job.
//!
//! `pub(crate)` only, reached exclusively through [`crate::Repository`] (DESIGN-METADATA-006).

use rusqlite::{Connection, OptionalExtension, params};

use crate::Error;

/// Looks up an existing content by its whole-content `(length, hash)` - DESIGN-METADATA-007's
/// hash-of-chunk-hashes, not a hash of the content's raw bytes.
pub(crate) fn find_content(
    conn: &Connection,
    length: i64,
    hash: &[u8],
) -> Result<Option<i64>, Error> {
    conn.query_row(
        "SELECT id FROM contents WHERE length = ?1 AND hash = ?2",
        params![length, hash],
        |row| row.get(0),
    )
    .optional()
    .map_err(Error::from)
}

/// Looks up an existing chunk by its own `(length, hash)`.
pub(crate) fn find_chunk(
    conn: &Connection,
    length: i64,
    hash: &[u8],
) -> Result<Option<i64>, Error> {
    conn.query_row(
        "SELECT id FROM chunks WHERE length = ?1 AND hash = ?2",
        params![length, hash],
        |row| row.get(0),
    )
    .optional()
    .map_err(Error::from)
}

/// Records a chunk whose bytes the caller has already written to `ranges`, which it reserved from
/// the free space: a fresh `chunks` row plus the `chunk_extents` row(s) covering `ranges`. Returns
/// the new chunk id.
///
/// If a chunk with the same `(length, hash)` already exists, nothing is inserted and its id is
/// returned instead. Two writers can both miss [`find_chunk`] and write the same new chunk; the
/// second one then links to the first, and its reserved ranges stay unused until the session ends
/// (DESIGN-STORE-006).
pub(crate) fn insert_chunk(
    conn: &Connection,
    length: i64,
    hash: &[u8],
    ranges: &[(u64, u64)],
) -> Result<i64, Error> {
    let inserted = conn.execute(
        "INSERT INTO chunks (length, hash) VALUES (?1, ?2) ON CONFLICT (length, hash) DO NOTHING",
        params![length, hash],
    )?;
    if inserted == 0 {
        return find_chunk(conn, length, hash)?
            .ok_or_else(|| Error::Sqlite(rusqlite::Error::QueryReturnedNoRows));
    }
    let chunk_id = conn.last_insert_rowid();
    for (seq, &(start, stop)) in ranges.iter().enumerate() {
        conn.execute(
            "INSERT INTO chunk_extents (chunk_id, seq, start, stop) VALUES (?1, ?2, ?3, ?4)",
            params![chunk_id, seq as i64, start as i64, stop as i64],
        )?;
    }
    Ok(chunk_id)
}

/// Records a chunk not already known (caller already checked [`find_chunk`] returned `None`) whose
/// bytes already exist at `extents`, rather than deciding where to put them: a fresh `chunks` row
/// plus the `chunk_extents` row(s) covering exactly those caller-supplied ranges, never touching
/// the free space at all. Returns the new chunk id.
///
/// Temporary - exists only for the Scala-repository migration tool (DESIGN-MIGRATION-006 in
/// `docs/design/scala-migration-tool.md`), which never writes new bytes anywhere
/// (REQ-MIGRATION-005 in `requirements/functional/repository-migration.md`): a migrated chunk's
/// bytes already sit at a known position in the adopted repository's own, unchanged byte store.
/// The in-memory free space (DESIGN-STORE-006) does not know about the ranges recorded here, so
/// this must not be used in a session that has already reserved space.
pub(crate) fn insert_chunk_at(
    conn: &Connection,
    length: i64,
    hash: &[u8],
    extents: &[(u64, u64)],
) -> Result<i64, Error> {
    conn.execute(
        "INSERT INTO chunks (length, hash) VALUES (?1, ?2)",
        params![length, hash],
    )?;
    let chunk_id = conn.last_insert_rowid();
    for (seq, &(start, stop)) in extents.iter().enumerate() {
        conn.execute(
            "INSERT INTO chunk_extents (chunk_id, seq, start, stop) VALUES (?1, ?2, ?3, ?4)",
            params![chunk_id, seq as i64, start as i64, stop as i64],
        )?;
    }
    Ok(chunk_id)
}

/// Returns `content_id`'s complete physical layout: every `chunk_extents` `(start, stop)` range
/// backing it, in logical order - first by the content's own chunk sequence
/// (`content_chunks.seq`), then by each chunk's own extent sequence
/// (`chunk_extents.seq`, for a chunk split across more than one reserved range). Concatenating the
/// bytes at these ranges, in this order, reproduces the content's own bytes exactly; their total
/// length equals the content's own `length`. An unknown `content_id` returns an empty `Vec`, the
/// same as a content genuinely made of zero chunks (a zero-length content) - callers that need to
/// tell the two apart already have the content's own row (e.g. via [`find_content`]).
pub(crate) fn resolve_extents(
    conn: &Connection,
    content_id: i64,
) -> Result<Vec<(u64, u64)>, Error> {
    let mut stmt = conn.prepare(
        "SELECT ce.start, ce.stop \
         FROM content_chunks cc \
         JOIN chunk_extents ce ON ce.chunk_id = cc.chunk_id \
         WHERE cc.content_id = ?1 \
         ORDER BY cc.seq, ce.seq",
    )?;
    stmt.query_map([content_id], |row| {
        let start: i64 = row.get(0)?;
        let stop: i64 = row.get(1)?;
        Ok((start as u64, stop as u64))
    })?
    .collect::<Result<Vec<_>, _>>()
    .map_err(Error::from)
}

/// One occurrence of a chunk within a content's own chunk sequence - its recorded `(length,
/// hash)`, the chunk's own primary key in `chunks`, plus every `chunk_extents` range backing it
/// (more than one if the chunk is split across separate reserved ranges).
/// Concatenating the bytes at `extents`, in order, reproduces exactly `length` bytes - the same
/// bytes `hash` (BLAKE3 of the chunk's own raw bytes, truncated the same way `chunks.hash` is)
/// was computed over when the chunk was first written.
pub struct ChunkLocation {
    pub hash: Vec<u8>,
    pub length: u64,
    pub extents: Vec<(u64, u64)>,
}

impl ChunkLocation {
    /// The hash the chunk's bytes were computed to when it was written - `hash` without the
    /// extension a damaged chunk carries (DESIGN-INTEGRITY-001 in `docs/design/damaged-data.md`).
    pub fn original_hash(&self) -> &[u8] {
        &self.hash[..crate::damage::HASH_WIDTH]
    }

    /// Whether the chunk is marked damaged (DESIGN-INTEGRITY-001).
    pub fn is_marked_damaged(&self) -> bool {
        self.hash.len() == crate::damage::DAMAGED_HASH_WIDTH
    }
}

/// Like [`resolve_extents`], but grouped back into the individual chunk occurrences that make up
/// `content_id`'s own chunk sequence, each carrying its own recorded hash - what a caller
/// verifying restored bytes against their recorded hash needs that a flat extent list alone does
/// not provide. The same chunk can appear more than once (a content repeating identical chunk
/// content internally); each occurrence is its own [`ChunkLocation`], not merged with the others,
/// since `content_chunks.seq` - not chunk identity - is what this groups by.
pub(crate) fn resolve_chunks(
    conn: &Connection,
    content_id: i64,
) -> Result<Vec<ChunkLocation>, Error> {
    let mut stmt = conn.prepare(
        "SELECT cc.seq, c.hash, c.length, ce.start, ce.stop \
         FROM content_chunks cc \
         JOIN chunks c ON c.id = cc.chunk_id \
         JOIN chunk_extents ce ON ce.chunk_id = cc.chunk_id \
         WHERE cc.content_id = ?1 \
         ORDER BY cc.seq, ce.seq",
    )?;
    let rows: Vec<(i64, Vec<u8>, i64, i64, i64)> = stmt
        .query_map([content_id], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?
        .collect::<Result<_, _>>()?;

    let mut chunks: Vec<ChunkLocation> = Vec::new();
    let mut current_seq: Option<i64> = None;
    for (seq, hash, length, start, stop) in rows {
        if current_seq != Some(seq) {
            chunks.push(ChunkLocation {
                hash,
                length: length as u64,
                extents: Vec::new(),
            });
            current_seq = Some(seq);
        }
        chunks
            .last_mut()
            .expect("just pushed a fresh ChunkLocation for this seq, above")
            .extents
            .push((start as u64, stop as u64));
    }
    Ok(chunks)
}

/// A chunk the recovery check reads (DESIGN-DURABILITY-005 in
/// `docs/design/durable-group-commit.md`): its id and where its bytes are.
pub struct RecentChunk {
    pub id: i64,
    pub location: ChunkLocation,
}

// `CROSS JOIN` makes SQLite keep `chunks` as the outer loop, which its documentation guarantees
// for this join operator. The planner can then walk the id range backwards between both bounds
// and needs no sort. With a plain `JOIN`, it moves the bounds over to `chunk_extents`, makes that
// the outer loop, and sorts the whole range before the first row. Measured with 10 million chunks,
// the newest window of a session spanning them all took about 7 s that way. Walking the range
// takes about a millisecond for any window.
const RECENT_CHUNKS_SQL: &str = "SELECT c.id, c.hash, c.length, ce.start, ce.stop \
     FROM chunks c \
     CROSS JOIN chunk_extents ce ON ce.chunk_id = c.id \
     WHERE c.id >= ?1 AND c.id < ?2 AND length(c.hash) = ?3 \
     ORDER BY c.id DESC, ce.seq";

/// The intact chunks with `first_id <= id < below_id` (no upper bound without `below_id`), newest
/// first, until their summed length reaches `max_bytes`. The chunk that reaches it is included.
/// Chunks marked damaged are skipped (DESIGN-INTEGRITY-001).
pub(crate) fn recent_chunks(
    conn: &Connection,
    first_id: i64,
    below_id: Option<i64>,
    max_bytes: u64,
) -> Result<Vec<RecentChunk>, Error> {
    let mut stmt = conn.prepare(RECENT_CHUNKS_SQL)?;
    // No chunk gets the id `i64::MAX`: SQLite refuses to give out an `AUTOINCREMENT` id beyond it.
    let mut rows = stmt.query(params![
        first_id,
        below_id.unwrap_or(i64::MAX),
        crate::damage::HASH_WIDTH as i64
    ])?;
    let mut chunks: Vec<RecentChunk> = Vec::new();
    let mut bytes = 0u64;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        if chunks.last().is_none_or(|chunk| chunk.id != id) {
            if bytes >= max_bytes {
                break;
            }
            let length = row.get::<_, i64>(2)? as u64;
            bytes += length;
            chunks.push(RecentChunk {
                id,
                location: ChunkLocation {
                    hash: row.get(1)?,
                    length,
                    extents: Vec::new(),
                },
            });
        }
        chunks
            .last_mut()
            .expect("a chunk for this row was pushed just above")
            .location
            .extents
            .push((row.get::<_, i64>(3)? as u64, row.get::<_, i64>(4)? as u64));
    }
    Ok(chunks)
}

/// Reclaims `content_id` if nothing references it any more - REQ-STORAGE-004's reclaim cascade,
/// performed here for a single content id rather than the full repository-wide sweep. Two callers
/// share this: [`crate::tree::purge_deleted_entry`] (scoped to what one purge just orphaned) and
/// [`crate::Repository::reclaim`] (the bulk sweep) - see "Purging a tree entry is also an arming
/// point" in `docs/design/stale-backup-detection.md` for why purge performs this immediately
/// rather than leaving it to a later sweep.
///
/// A `contents` row's own `ref_count` reaching zero (via `tree_entries_ref_count_del`) does not by
/// itself free anything: deleting it cascades to its `content_chunks` rows and, through
/// `content_chunks_ref_count_del`, decrements each referenced chunk's own `ref_count` - but a chunk
/// is not itself deleted by that cascade, even once its `ref_count` reaches zero too, since a chunk
/// can be shared by more than one content. This walks exactly that one level further: after
/// deleting `content_id`'s row, any chunk whose `ref_count` reached zero as a result is deleted in
/// turn, cascading to its own `chunk_extents` rows - which is what actually makes those byte ranges
/// eligible for reuse - by the next session, since a running session's in-memory free space is not
/// told about them (DESIGN-STORE-006).
///
/// Returns the number of bytes freed (the sum of every deleted chunk's own `chunk_extents`
/// ranges) - `0` if `content_id` is still referenced, or no longer exists (already reclaimed).
pub(crate) fn reclaim_content(conn: &Connection, content_id: i64) -> Result<u64, Error> {
    let ref_count: Option<i64> = conn
        .query_row(
            "SELECT ref_count FROM contents WHERE id = ?1",
            params![content_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(ref_count) = ref_count else {
        return Ok(0);
    };
    if ref_count > 0 {
        return Ok(0);
    }

    let chunk_ids: Vec<i64> = conn
        .prepare("SELECT DISTINCT chunk_id FROM content_chunks WHERE content_id = ?1")?
        .query_map(params![content_id], |row| row.get(0))?
        .collect::<Result<Vec<_>, _>>()?;

    conn.execute("DELETE FROM contents WHERE id = ?1", params![content_id])?;

    let mut reclaimed_bytes = 0u64;
    for chunk_id in chunk_ids {
        let chunk_ref_count: i64 = conn.query_row(
            "SELECT ref_count FROM chunks WHERE id = ?1",
            params![chunk_id],
            |row| row.get(0),
        )?;
        if chunk_ref_count == 0 {
            let extents_len: i64 = conn.query_row(
                "SELECT COALESCE(SUM(stop - start), 0) FROM chunk_extents WHERE chunk_id = ?1",
                params![chunk_id],
                |row| row.get(0),
            )?;
            conn.execute("DELETE FROM chunks WHERE id = ?1", params![chunk_id])?;
            reclaimed_bytes += extents_len as u64;
        }
    }
    Ok(reclaimed_bytes)
}

/// Deletes every chunk that no content links, cascading to its `chunk_extents` rows, and returns
/// the bytes they held (DESIGN-STORE-009 in `docs/design/byte-store.md`). Must not run while a
/// write session runs: that session holds the chunks of its files in progress unlinked.
pub(crate) fn delete_unlinked_chunks(conn: &Connection) -> Result<u64, Error> {
    let bytes: i64 = conn.query_row(
        "SELECT COALESCE(SUM(ce.stop - ce.start), 0) \
         FROM chunks c \
         JOIN chunk_extents ce ON ce.chunk_id = c.id \
         WHERE c.ref_count = 0",
        [],
        |row| row.get(0),
    )?;
    // `content_chunks.chunk_id` references `chunks` without `ON DELETE CASCADE`. If `ref_count`
    // ever drifted to 0 for a chunk that a content still links, this statement fails on that
    // foreign key instead of deleting data that a file needs. The test
    // `freeing_unlinked_chunks_keeps_a_linked_chunk_whose_count_drifted` checks this.
    conn.execute("DELETE FROM chunks WHERE ref_count = 0", [])?;
    Ok(bytes as u64)
}

/// Finds or creates the `contents` row for the whole-content `(length, hash)`, linking
/// `chunk_ids` (in order) via `content_chunks` if it did not already exist - an empty `chunk_ids`
/// is valid (a zero-length content). Returns the content id.
pub(crate) fn find_or_create_content(
    conn: &Connection,
    length: i64,
    hash: &[u8],
    chunk_ids: &[i64],
) -> Result<i64, Error> {
    if let Some(id) = find_content(conn, length, hash)? {
        return Ok(id);
    }
    conn.execute(
        "INSERT INTO contents (length, hash) VALUES (?1, ?2)",
        params![length, hash],
    )?;
    let content_id = conn.last_insert_rowid();
    for (seq, &chunk_id) in chunk_ids.iter().enumerate() {
        conn.execute(
            "INSERT INTO content_chunks (content_id, seq, chunk_id) VALUES (?1, ?2, ?3)",
            params![content_id, seq as i64, chunk_id],
        )?;
    }
    Ok(content_id)
}

#[cfg(test)]
mod tests {
    use rusqlite::params;

    use super::RECENT_CHUNKS_SQL;
    use crate::{RepositorySettings, init_repository, open_repository};

    const HASH_A: &[u8] = &[0xAAu8; 20];
    const HASH_B: &[u8] = &[0xBBu8; 20];
    const CONTENT_HASH: &[u8] = &[0xCCu8; 20];

    fn repo() -> (crate::Repository, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        let settings = RepositorySettings::new(20, 1_700_000_000_000);
        init_repository(&repo_root, settings).expect("init must succeed");
        let repo = open_repository(&repo_root).expect("open must succeed");
        (repo, dir)
    }

    #[test]
    fn find_chunk_and_find_content_return_none_when_nothing_is_stored() {
        let (repo, _dir) = repo();
        let found = repo
            .with_connection(|conn, _cache| super::find_chunk(conn, 100, HASH_A))
            .unwrap();
        assert_eq!(found, None);
        let found = repo
            .with_connection(|conn, _cache| super::find_content(conn, 100, CONTENT_HASH))
            .unwrap();
        assert_eq!(found, None);
    }

    #[test]
    fn insert_chunk_of_an_already_known_chunk_returns_the_existing_id() {
        let (repo, _dir) = repo();
        let first_ranges = repo.reserve_chunk_space(100).unwrap();
        let second_ranges = repo.reserve_chunk_space(100).unwrap();
        let first = repo.insert_chunk(100, HASH_A, &first_ranges).unwrap();
        let second = repo.insert_chunk(100, HASH_A, &second_ranges).unwrap();
        assert_eq!(first, second);
        let extents: Vec<(i64, i64)> = repo
            .with_connection(|conn, _cache| {
                let mut stmt =
                    conn.prepare("SELECT start, stop FROM chunk_extents ORDER BY start")?;
                let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
                Ok(rows.collect::<Result<Vec<_>, _>>()?)
            })
            .unwrap();
        assert_eq!(extents, vec![(0, 100)]);
    }

    #[test]
    fn test_chunk_creates_a_findable_chunk_with_extents_at_position_zero() {
        let (repo, _dir) = repo();
        let (chunk_id, ranges) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        assert_eq!(ranges, vec![(0, 100)]);

        let found = repo
            .with_connection(|conn, _cache| super::find_chunk(conn, 100, HASH_A))
            .unwrap();
        assert_eq!(found, Some(chunk_id));
    }

    #[test]
    fn reserving_a_second_chunk_extends_past_the_first() {
        let (repo, _dir) = repo();
        crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let (_id, ranges) = crate::test_chunk(&repo, 50, HASH_B).unwrap();
        assert_eq!(ranges, vec![(100, 150)]);
    }

    #[test]
    fn insert_chunk_at_creates_a_findable_chunk_with_the_given_extents() {
        let (repo, _dir) = repo();
        let chunk_id = repo
            .with_connection(|conn, _cache| {
                super::insert_chunk_at(conn, 100, HASH_A, &[(500, 600)])
            })
            .unwrap();

        let found = repo
            .with_connection(|conn, _cache| super::find_chunk(conn, 100, HASH_A))
            .unwrap();
        assert_eq!(found, Some(chunk_id));

        let content_id = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 100, CONTENT_HASH, &[chunk_id])
            })
            .unwrap();
        let extents = repo
            .with_connection(|conn, _cache| super::resolve_extents(conn, content_id))
            .unwrap();
        assert_eq!(extents, vec![(500, 600)]);
    }

    #[test]
    fn insert_chunk_at_supports_a_chunk_split_across_several_extents() {
        let (repo, _dir) = repo();
        let chunk_id = repo
            .with_connection(|conn, _cache| {
                super::insert_chunk_at(conn, 30, HASH_A, &[(0, 10), (1000, 1020)])
            })
            .unwrap();
        let content_id = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 30, CONTENT_HASH, &[chunk_id])
            })
            .unwrap();
        let extents = repo
            .with_connection(|conn, _cache| super::resolve_extents(conn, content_id))
            .unwrap();
        assert_eq!(extents, vec![(0, 10), (1000, 1020)]);
    }

    #[test]
    fn insert_chunk_at_does_not_touch_allocation_so_a_later_reserve_treats_it_as_occupied() {
        let (repo, _dir) = repo();
        // insert_chunk_at must never consult (or update any separate state in) the allocator -
        // yet an ordinary reserve afterward must still see this extent occupied and start past
        // it, purely by rescanning chunk_extents. Placed at position 0 (rather than somewhere in
        // the middle) so a reserve that wrongly ignored it would visibly return (0, 50) instead.
        repo.with_connection(|conn, _cache| super::insert_chunk_at(conn, 100, HASH_A, &[(0, 100)]))
            .unwrap();

        let (_id, ranges) = crate::test_chunk(&repo, 50, HASH_B).unwrap();
        assert_eq!(ranges, vec![(100, 150)]);
    }

    #[test]
    fn find_or_create_content_creates_a_new_content_linking_its_chunks_in_order() {
        let (repo, _dir) = repo();
        let (chunk_a, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let (chunk_b, _) = crate::test_chunk(&repo, 50, HASH_B).unwrap();

        let content_id = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 150, CONTENT_HASH, &[chunk_a, chunk_b])
            })
            .unwrap();

        let seq_and_chunk: Vec<(i64, i64)> = repo
            .with_connection(|conn, _cache| {
                let mut stmt = conn.prepare(
                    "SELECT seq, chunk_id FROM content_chunks WHERE content_id = ?1 ORDER BY seq",
                )?;
                let rows = stmt
                    .query_map([content_id], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .unwrap();
        assert_eq!(seq_and_chunk, vec![(0, chunk_a), (1, chunk_b)]);
    }

    #[test]
    fn resolve_extents_returns_ranges_in_content_chunk_order_not_insertion_order() {
        let (repo, _dir) = repo();
        let (chunk_a, ranges_a) = crate::test_chunk(&repo, 100, HASH_A).unwrap();
        let (chunk_b, ranges_b) = crate::test_chunk(&repo, 50, HASH_B).unwrap();

        // Content order is deliberately the reverse of chunk-creation order, so this only passes
        // if resolve_extents actually follows content_chunks.seq rather than chunk id/insertion
        // order.
        let content_id = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 150, CONTENT_HASH, &[chunk_b, chunk_a])
            })
            .unwrap();

        let extents = repo
            .with_connection(|conn, _cache| super::resolve_extents(conn, content_id))
            .unwrap();
        let mut expected = ranges_b;
        expected.extend(ranges_a);
        assert_eq!(extents, expected);
    }

    #[test]
    fn resolve_extents_follows_a_chunk_split_across_multiple_ranges_in_its_own_order() {
        let (repo, _dir) = repo();
        // Force chunk_a to spill into two ranges by reserving and freeing a small gap first is
        // not available here (no reclaim yet) - instead exercise the seq ordering directly via
        // raw rows, since that is what resolve_extents must actually respect.
        repo.with_connection(|conn, _cache| {
            conn.execute(
                "INSERT INTO chunks (id, length, hash) VALUES (1, 30, X'0102030405060708090A0B0C0D0E0F1011121314')",
                (),
            )?;
            conn.execute(
                "INSERT INTO chunk_extents (chunk_id, seq, start, stop) VALUES (1, 1, 1000, 1010)",
                (),
            )?;
            conn.execute(
                "INSERT INTO chunk_extents (chunk_id, seq, start, stop) VALUES (1, 0, 0, 20)",
                (),
            )?;
            conn.execute(
                "INSERT INTO contents (id, length, hash) VALUES (1, 30, X'2122232425262728292A2B2C2D2E2F3031323334')",
                (),
            )?;
            conn.execute(
                "INSERT INTO content_chunks (content_id, seq, chunk_id) VALUES (1, 0, 1)",
                (),
            )?;
            Ok(())
        })
        .unwrap();

        let extents = repo
            .with_connection(|conn, _cache| super::resolve_extents(conn, 1))
            .unwrap();
        // seq 0 (0..20) before seq 1 (1000..1010), even though it was inserted second.
        assert_eq!(extents, vec![(0, 20), (1000, 1010)]);
    }

    #[test]
    fn resolve_extents_returns_empty_for_an_unknown_content_id() {
        let (repo, _dir) = repo();
        let extents = repo
            .with_connection(|conn, _cache| super::resolve_extents(conn, 999))
            .unwrap();
        assert_eq!(extents, Vec::<(u64, u64)>::new());
    }

    #[test]
    fn find_or_create_content_returns_the_same_id_for_an_already_known_content() {
        let (repo, _dir) = repo();
        let (chunk_a, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();

        let first = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 100, CONTENT_HASH, &[chunk_a])
            })
            .unwrap();
        let second = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 100, CONTENT_HASH, &[chunk_a])
            })
            .unwrap();
        assert_eq!(first, second);

        // Only one content_chunks link exists - the second call did not insert a duplicate.
        let link_count: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM content_chunks WHERE content_id = ?1",
                    [first],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(link_count, 1);
    }

    #[test]
    fn find_or_create_content_supports_a_zero_length_content_with_no_chunks() {
        let (repo, _dir) = repo();
        let content_id = repo
            .with_connection(|conn, _cache| {
                super::find_or_create_content(conn, 0, CONTENT_HASH, &[])
            })
            .unwrap();

        let found = repo
            .with_connection(|conn, _cache| super::find_content(conn, 0, CONTENT_HASH))
            .unwrap();
        assert_eq!(found, Some(content_id));
    }

    #[test]
    fn a_new_chunk_leaves_ref_count_at_zero_until_linked() {
        let (repo, _dir) = repo();
        let (chunk_id, _) = crate::test_chunk(&repo, 100, HASH_A).unwrap();

        let ref_count: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT ref_count FROM chunks WHERE id = ?1",
                    [chunk_id],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(ref_count, 0);

        repo.with_connection(|conn, _cache| {
            super::find_or_create_content(conn, 100, CONTENT_HASH, &[chunk_id])
        })
        .unwrap();

        let ref_count: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT ref_count FROM chunks WHERE id = ?1",
                    [chunk_id],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(
            ref_count, 1,
            "content_chunks_ref_count_ins must have fired once linked"
        );
    }

    #[test]
    fn recent_chunks_returns_the_newest_intact_chunks_of_the_range_up_to_the_amount() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        let ids: Vec<i64> = (1..=5u8)
            .map(|n| crate::test_chunk(&repo, 10, &[n; 20]).unwrap().0)
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);
        repo.with_connection(|conn, _cache| crate::damage::mark_chunks(conn, &[4]))
            .unwrap();

        let ids_of = |chunks: &[crate::RecentChunk]| -> Vec<i64> {
            chunks.iter().map(|chunk| chunk.id).collect()
        };
        assert_eq!(
            ids_of(&repo.recent_chunks(2, None, 25).unwrap()),
            vec![5, 3, 2]
        );
        assert_eq!(
            ids_of(&repo.recent_chunks(2, Some(3), 100).unwrap()),
            vec![2]
        );
        let newest = repo.recent_chunks(1, None, 1).unwrap();
        assert_eq!(ids_of(&newest), vec![5]);
        assert_eq!(newest[0].location.length, 10);
        assert_eq!(newest[0].location.hash, vec![5u8; 20]);
        assert_eq!(newest[0].location.extents.len(), 1);
    }

    #[test]
    fn reclaim_frees_chunks_that_no_content_links() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        let (linked, _) = crate::test_chunk(&repo, 10, HASH_A).unwrap();
        crate::test_chunk(&repo, 25, HASH_B).unwrap();
        // A content that no entry uses still holds its chunks.
        repo.find_or_create_content(10, CONTENT_HASH, &[linked])
            .unwrap();

        let result = repo.reclaim(10_000, 0, false).unwrap();

        assert_eq!(result.unlinked_bytes, 25);
        assert_eq!(repo.find_chunk(25, HASH_B).unwrap(), None);
        assert_eq!(repo.find_chunk(10, HASH_A).unwrap(), Some(linked));
        // The freed range is gone from the extents, which the free space is built from.
        let extents: Vec<i64> = repo
            .with_connection(|conn, _cache| {
                let mut stmt = conn.prepare("SELECT chunk_id FROM chunk_extents")?;
                let ids = stmt
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ids)
            })
            .unwrap();
        assert_eq!(extents, vec![linked]);
    }

    #[test]
    fn freeing_unlinked_chunks_checks_for_groups_under_its_own_lock_hold() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        crate::test_chunk(&repo, 25, HASH_B).unwrap();

        // Called directly, past the check that `reclaim` makes before its purges, so only the
        // check under the lock hold of the deletion can refuse.
        let result = repo.delete_unlinked_chunks();

        assert!(
            matches!(result, Err(crate::Error::InGroupMode)),
            "got: {result:?}"
        );
        assert!(repo.find_chunk(25, HASH_B).unwrap().is_some());
    }

    #[test]
    fn a_reclaim_that_fails_after_purges_reports_them() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        let (old_chunk, _) = crate::test_chunk(&repo, 10, HASH_A).unwrap();
        let old = repo
            .find_or_create_content(10, CONTENT_HASH, &[old_chunk])
            .unwrap();
        let old_entry = repo.settle_file(0, "old", 100, old).unwrap();
        repo.unlink_file(old_entry, 200).unwrap();
        let (kept_chunk, _) = crate::test_chunk(&repo, 25, HASH_B).unwrap();
        let kept = repo
            .find_or_create_content(25, &[0xDDu8; 20], &[kept_chunk])
            .unwrap();
        repo.settle_file(0, "kept", 100, kept).unwrap();
        // A drifted count makes the last step fail on the foreign key.
        repo.with_connection(|conn, _cache| {
            Ok(conn.execute(
                "UPDATE chunks SET ref_count = 0 WHERE id = ?1",
                params![kept_chunk],
            )?)
        })
        .unwrap();

        let err = repo
            .reclaim(10_000, 0, false)
            .expect_err("the last step fails on the foreign key");

        let crate::Error::ReclaimStopped {
            purged,
            reclaimed_bytes,
            ..
        } = &err
        else {
            panic!("got: {err:?}");
        };
        assert_eq!((*purged, *reclaimed_bytes), (1, 10));
        assert!(
            err.to_string()
                .contains("stopped after it purged 1 soft-deleted entries, 10 bytes"),
            "got: {err}"
        );
        assert!(repo.deleted_entry_by_id(old_entry).unwrap().is_none());
    }

    #[test]
    fn reclaim_counts_every_extent_of_an_unlinked_chunk() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        let ranges = repo.reserve_chunk_space(25).unwrap();
        assert_eq!(ranges.len(), 1, "a fresh store hands out one range");
        let (start, stop) = ranges[0];
        // The same 25 bytes, recorded as two extents.
        repo.insert_chunk(25, HASH_B, &[(start, start + 10), (start + 10, stop)])
            .unwrap();

        let result = repo.reclaim(10_000, 0, false).unwrap();

        assert_eq!(result.unlinked_bytes, 25);
    }

    #[test]
    fn freeing_unlinked_chunks_keeps_a_linked_chunk_whose_count_drifted() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        let (linked, _) = crate::test_chunk(&repo, 10, HASH_A).unwrap();
        repo.find_or_create_content(10, CONTENT_HASH, &[linked])
            .unwrap();

        let result = repo.with_connection(|conn, _cache| {
            conn.execute(
                "UPDATE chunks SET ref_count = 0 WHERE id = ?1",
                params![linked],
            )?;
            super::delete_unlinked_chunks(conn)
        });

        assert!(result.is_err(), "got: {result:?}");
        let links: i64 = repo
            .with_connection(|conn, _cache| {
                Ok(conn.query_row(
                    "SELECT COUNT(*) FROM content_chunks WHERE chunk_id = ?1",
                    params![linked],
                    |row| row.get(0),
                )?)
            })
            .unwrap();
        assert_eq!(links, 1);
        assert_eq!(repo.find_chunk(10, HASH_A).unwrap(), Some(linked));
    }

    #[test]
    fn the_next_session_reuses_the_range_of_a_chunk_that_reclaim_freed() {
        let (repo, dir) = repo();
        repo.load_free_space().unwrap();
        let (linked, _) = crate::test_chunk(&repo, 10, HASH_A).unwrap();
        let (_, unlinked_ranges) = crate::test_chunk(&repo, 25, HASH_B).unwrap();
        repo.find_or_create_content(10, CONTENT_HASH, &[linked])
            .unwrap();
        repo.reclaim(10_000, 0, false).unwrap();
        drop(repo);

        let repo = open_repository(&dir.path().join("repo")).unwrap();
        repo.load_free_space().unwrap();

        assert_eq!(repo.reserve_chunk_space(25).unwrap(), unlinked_ranges);
    }

    #[test]
    fn reclaim_is_refused_while_a_write_session_commits_in_groups() {
        let (repo, _dir) = repo();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        // The chunk of a file in progress: no content links it yet.
        crate::test_chunk(&repo, 25, HASH_B).unwrap();

        let result = repo.reclaim(10_000, 0, false);

        assert!(
            matches!(result, Err(crate::Error::InGroupMode)),
            "got: {result:?}"
        );
        assert!(repo.find_chunk(25, HASH_B).unwrap().is_some());
    }

    #[test]
    fn recent_chunks_walks_the_id_range_without_sorting_it() {
        let (repo, _dir) = repo();
        let plan: Vec<String> = repo
            .with_connection(|conn, _cache| {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {RECENT_CHUNKS_SQL}"))?;
                let steps = stmt
                    .query_map(params![1, i64::MAX, 20], |row| row.get::<_, String>(3))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(steps)
            })
            .unwrap();
        // A sort reads the whole id range before the first row, so a window at the newest end of a
        // long session would cost as much as the session.
        assert!(
            !plan.iter().any(|step| step.contains("TEMP B-TREE")),
            "plan: {plan:?}"
        );
        // Both bounds of the range limit the search, so a window deep in a long session does not
        // skip every newer chunk first.
        assert!(
            plan[0].starts_with("SEARCH c ") && plan[0].contains("rowid<"),
            "plan: {plan:?}"
        );
    }
}
