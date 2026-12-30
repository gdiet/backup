//! Whether the stored bytes of a chunk still match its hash. Used by the integrity check
//! (DESIGN-INTEGRITY-005 in `docs/design/integrity-check.md`), the recovery check
//! (DESIGN-DURABILITY-005 in `docs/design/durable-group-commit.md`) and the verifying restore
//! (DESIGN-MAINTENANCE-008 in `docs/design/stale-backup-detection.md`).

use crate::settle::HASH_WIDTH;

/// How many bytes are read at once.
const READ_SIZE: u64 = 1024 * 1024;

/// What is wrong with a chunk, if anything (DESIGN-INTEGRITY-005 in
/// `docs/design/integrity-check.md`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ChunkState {
    Intact,
    /// A data file does not exist or is too short.
    MissingData,
    /// The storage device reported an error, with this message.
    Unreadable(String),
    /// This process may not read the data file, or another one has locked it, with this message.
    /// This says nothing about the data.
    NoAccess(String),
    /// The recorded positions do not add up to the recorded length.
    WrongLength,
    /// The bytes do not match the hash.
    WrongData,
}

/// Reads the bytes of `chunk` and compares them with its original hash.
pub(crate) fn chunk_state(store: &store::ByteStore, chunk: &db::ChunkLocation) -> ChunkState {
    if !lengths_match(chunk) {
        return ChunkState::WrongLength;
    }
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; chunk.length.min(READ_SIZE) as usize];
    for &(start, stop) in &chunk.extents {
        let mut position = start;
        while position < stop {
            let part = &mut buf[..(stop - position).min(READ_SIZE) as usize];
            match store.read(position, part) {
                Ok(store::ReadIntegrity::Complete) => {}
                Ok(store::ReadIntegrity::Incomplete { .. }) => return ChunkState::MissingData,
                Err(err) => return read_failed(&err),
            }
            hasher.update(part);
            position += part.len() as u64;
        }
    }
    if hasher.finalize().as_bytes()[..HASH_WIDTH] == *chunk.original_hash() {
        ChunkState::Intact
    } else {
        ChunkState::WrongData
    }
}

/// Like [`chunk_state`], but only looks at the data files and reads no data, so it never returns
/// [`ChunkState::WrongData`].
pub(crate) fn quick_chunk_state(store: &store::ByteStore, chunk: &db::ChunkLocation) -> ChunkState {
    if !lengths_match(chunk) {
        return ChunkState::WrongLength;
    }
    for &(start, stop) in &chunk.extents {
        match store.missing_or_short(start, stop) {
            Ok(files) if files.is_empty() => {}
            Ok(_) => return ChunkState::MissingData,
            Err(err) => return read_failed(&err),
        }
    }
    ChunkState::Intact
}

fn read_failed(err: &std::io::Error) -> ChunkState {
    match err.kind() {
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ResourceBusy => {
            ChunkState::NoAccess(err.to_string())
        }
        _ => ChunkState::Unreadable(err.to_string()),
    }
}

fn lengths_match(chunk: &db::ChunkLocation) -> bool {
    let sum = chunk.extents.iter().try_fold(0u64, |sum, &(start, stop)| {
        sum.checked_add(stop.checked_sub(start)?)
    });
    sum == Some(chunk.length)
}

/// Whether the bytes of `chunk` match its hash. Bytes missing from the store count as a mismatch.
/// An error is a read that failed.
pub(crate) fn chunk_is_intact(
    store: &store::ByteStore,
    chunk: &db::ChunkLocation,
) -> Result<bool, String> {
    match chunk_state(store, chunk) {
        ChunkState::Intact => Ok(true),
        ChunkState::Unreadable(err) | ChunkState::NoAccess(err) => {
            Err(format!("could not read stored data: {err}"))
        }
        ChunkState::MissingData | ChunkState::WrongLength | ChunkState::WrongData => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store with 3 MiB of data at position 7, and the chunk that describes it.
    fn stored() -> (tempfile::TempDir, store::ByteStore, db::ChunkLocation) {
        let dir = tempfile::tempdir().unwrap();
        let store = store::ByteStore::new(dir.path().join("data"), false);
        let data: Vec<u8> = (0..3 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
        let split = 1_500_000;
        store.write(7, &data[..split]).unwrap();
        store.write(5_000_000, &data[split..]).unwrap();
        let chunk = db::ChunkLocation {
            hash: blake3::hash(&data).as_bytes()[..HASH_WIDTH].to_vec(),
            length: data.len() as u64,
            extents: vec![
                (7, 7 + split as u64),
                (5_000_000, 5_000_000 + (data.len() - split) as u64),
            ],
        };
        (dir, store, chunk)
    }

    fn data_file(dir: &tempfile::TempDir) -> std::path::PathBuf {
        dir.path().join("data/00/00/0000000000")
    }

    fn states(store: &store::ByteStore, chunk: &db::ChunkLocation) -> (ChunkState, ChunkState) {
        (chunk_state(store, chunk), quick_chunk_state(store, chunk))
    }

    #[test]
    fn intact_data_is_intact_also_if_it_is_marked() {
        let (_dir, store, mut chunk) = stored();
        assert_eq!(
            states(&store, &chunk),
            (ChunkState::Intact, ChunkState::Intact)
        );
        chunk.hash.extend_from_slice(&[0; 8]);
        assert_eq!(chunk_state(&store, &chunk), ChunkState::Intact);
    }

    #[test]
    fn a_cut_off_file_is_missing_data() {
        let (dir, store, chunk) = stored();
        std::fs::OpenOptions::new()
            .write(true)
            .open(data_file(&dir))
            .unwrap()
            .set_len(5_000_001)
            .unwrap();
        assert_eq!(
            states(&store, &chunk),
            (ChunkState::MissingData, ChunkState::MissingData)
        );
        assert_eq!(chunk_is_intact(&store, &chunk), Ok(false));
    }

    #[test]
    fn quick_does_not_notice_wrong_data() {
        let (_dir, store, chunk) = stored();
        store.write(5_000_100, &[0xFF; 3]).unwrap();
        assert_eq!(
            states(&store, &chunk),
            (ChunkState::WrongData, ChunkState::Intact)
        );
        assert_eq!(chunk_is_intact(&store, &chunk), Ok(false));
    }

    #[test]
    fn extents_that_do_not_add_up_are_a_wrong_length() {
        let (_dir, store, mut chunk) = stored();
        chunk.length += 1;
        assert_eq!(
            states(&store, &chunk),
            (ChunkState::WrongLength, ChunkState::WrongLength)
        );
        chunk.extents = vec![(10, 5)];
        assert_eq!(chunk_state(&store, &chunk), ChunkState::WrongLength);
    }

    #[test]
    #[cfg(unix)]
    fn a_read_error_is_unreadable_data() {
        let (dir, store, chunk) = stored();
        std::fs::remove_file(data_file(&dir)).unwrap();
        std::fs::create_dir(data_file(&dir)).unwrap();
        // The store caches open files per thread, so another thread opens the path anew.
        let state = std::thread::scope(|scope| {
            scope
                .spawn(|| (chunk_state(&store, &chunk), chunk_is_intact(&store, &chunk)))
                .join()
                .unwrap()
        });
        assert!(matches!(state.0, ChunkState::Unreadable(_)), "{state:?}");
        assert!(state.1.is_err());
    }
}
