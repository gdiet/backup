//! Whether the stored bytes of a chunk still match its hash. Used by the recovery check
//! (DESIGN-DURABILITY-005 in `docs/design/durable-group-commit.md`) and by the verifying restore
//! (DESIGN-MAINTENANCE-008 in `docs/design/stale-backup-detection.md`).

use crate::settle::HASH_WIDTH;

/// Whether the bytes of `chunk` match its hash. Bytes missing from the store count as a mismatch.
/// An error is a read that failed.
pub(crate) fn chunk_is_intact(
    store: &store::ByteStore,
    chunk: &db::ChunkLocation,
) -> Result<bool, String> {
    let mut hasher = blake3::Hasher::new();
    for &(start, stop) in &chunk.extents {
        let mut buf = vec![0u8; (stop - start) as usize];
        match store.read(start, &mut buf) {
            Ok(store::ReadIntegrity::Complete) => {}
            Ok(store::ReadIntegrity::Incomplete { .. }) => return Ok(false),
            Err(err) => return Err(format!("could not read stored data: {err}")),
        }
        hasher.update(&buf);
    }
    let hash = hasher.finalize();
    Ok(hash.as_bytes()[..HASH_WIDTH] == *chunk.original_hash())
}
