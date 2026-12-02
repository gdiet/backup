//! Helpers shared by the unit tests of several modules.

/// Reserves space for a chunk and records it at once, without writing its bytes - a test sets up
/// chunk rows this way and writes the bytes afterwards where it needs them. Production code writes
/// the bytes between the two steps (DESIGN-DURABILITY-001 in `docs/design/durable-group-commit.md`).
pub fn test_chunk(
    repo: &db::Repository,
    length: i64,
    hash: &[u8],
) -> Result<(i64, Vec<(u64, u64)>), db::Error> {
    let ranges = repo.reserve_chunk_space(length)?;
    let id = repo.insert_chunk(length, hash, &ranges)?;
    Ok((id, ranges))
}
