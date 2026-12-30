//! The verification of a backup whose validity is unknown (DESIGN-MAINTENANCE-008 in
//! `docs/design/stale-backup-detection.md`).

use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension};

use crate::content::ChunkLocation;
use crate::overwrite::OverwriteRecord;
use crate::validity::{LiveState, Validity, check_connection};
use crate::{Error, session};

/// Reads the bytes of one chunk and compares them with its hash. The `db` crate does not read the
/// store, so the caller passes this to a restore.
pub trait Verifier {
    /// Called once, before the first chunk, with the number of chunks and bytes that will be read.
    fn start(&mut self, _chunks: u64, _bytes: u64) {}

    /// Whether the bytes at `chunk.extents` match `chunk.original_hash()`. `Ok(false)` for wrong
    /// or missing bytes, `Err` for a chunk that could not be read. Neither ends the verification.
    fn verify_chunk(&mut self, chunk: &ChunkLocation) -> Result<bool, String>;

    /// Why the store as a whole is not available, `None` if it is. Called after every chunk that
    /// did not match or could not be read. A reason ends the verification, and the restore fails
    /// with [`Error::StoreNotAvailable`].
    fn store_problem(&mut self) -> Option<String> {
        None
    }
}

impl<F: FnMut(&ChunkLocation) -> Result<bool, String>> Verifier for F {
    fn verify_chunk(&mut self, chunk: &ChunkLocation) -> Result<bool, String> {
        self(chunk)
    }
}

/// A chunk of a backup that a verification reads.
pub(crate) struct Candidate {
    pub(crate) chunk_id: i64,
    pub(crate) location: ChunkLocation,
}

/// The chunks of the backup behind `backup` that a verification reads: those that a content
/// links, except those whose content the live metadata `live` still holds, if it can be trusted.
/// `record` is the overwrite record of the repository, if it is readable.
pub(crate) fn candidates(
    backup: &Connection,
    record: Option<&OverwriteRecord>,
    live: Option<&LiveState>,
) -> Result<Vec<Candidate>, Error> {
    let mut all = linked_chunks(backup)?;
    let (Some(record), Some(live)) = (record, live) else {
        return Ok(all);
    };
    // One read transaction, so that the flag, the check and the lookups see the same state. The
    // record was read before, so every overwrite after this state has a higher sequence number.
    live.conn.execute_batch("BEGIN")?;
    let kept = skip_held_chunks(&live.conn, record, &mut all);
    // The transaction only reads, so its end cannot lose anything. An error of the lookups comes
    // first, because a failed COMMIT after it would only hide its cause.
    let committed = live.conn.execute_batch("COMMIT");
    kept?;
    committed?;
    Ok(all)
}

/// Removes from `all` the chunks whose content the live metadata behind `live` holds, if it can be
/// trusted: its "write session open" flag is clear, and the record answers "valid" for it.
fn skip_held_chunks(
    live: &Connection,
    record: &OverwriteRecord,
    all: &mut Vec<Candidate>,
) -> Result<(), Error> {
    if session::is_open(live)?
        || check_connection(live, Some(record), None)?.validity != Validity::Valid
    {
        return Ok(());
    }
    // Only a linked live chunk counts: the check above covers only the extents of linked chunks.
    let mut find = live.prepare(
        "SELECT c.id FROM chunks c WHERE c.length = ?1 AND c.hash = ?2 \
         AND EXISTS (SELECT 1 FROM content_chunks cc WHERE cc.chunk_id = c.id)",
    )?;
    let mut extents_of =
        live.prepare("SELECT start, stop FROM chunk_extents WHERE chunk_id = ?1 ORDER BY seq")?;
    let mut held = |candidate: &Candidate| -> Result<bool, Error> {
        let location = &candidate.location;
        // A marked chunk carries the extended hash and never matches, so it is always read.
        if location.is_marked_damaged() {
            return Ok(false);
        }
        let Some(live_id) = find
            .query_row((location.length as i64, &location.hash), |row| {
                row.get::<_, i64>(0)
            })
            .optional()?
        else {
            return Ok(false);
        };
        let extents = extents_of
            .query_map([live_id], |row| {
                Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(extents == location.extents)
    };
    let mut kept = Vec::with_capacity(all.len());
    for candidate in all.drain(..) {
        if !held(&candidate)? {
            kept.push(candidate);
        }
    }
    *all = kept;
    Ok(())
}

/// Every chunk of the backup behind `conn` that a content links, marked ones included, in the
/// order of their first extent in the store, so that a verification reads mostly sequentially.
fn linked_chunks(conn: &Connection) -> Result<Vec<Candidate>, Error> {
    let mut statement = conn.prepare(
        "SELECT c.id, c.hash, c.length, e.start, e.stop FROM chunks c \
         JOIN chunk_extents e ON e.chunk_id = c.id \
         WHERE EXISTS (SELECT 1 FROM content_chunks cc WHERE cc.chunk_id = c.id) \
         ORDER BY c.id, e.seq",
    )?;
    let mut rows = statement.query([])?;
    let mut all: Vec<Candidate> = Vec::new();
    while let Some(row) = rows.next()? {
        let chunk_id: i64 = row.get(0)?;
        let extent = (row.get::<_, i64>(3)? as u64, row.get::<_, i64>(4)? as u64);
        match all.last_mut() {
            Some(last) if last.chunk_id == chunk_id => last.location.extents.push(extent),
            _ => all.push(Candidate {
                chunk_id,
                location: ChunkLocation {
                    hash: row.get(1)?,
                    length: row.get::<_, i64>(2)? as u64,
                    extents: vec![extent],
                },
            }),
        }
    }
    all.sort_by_key(|candidate| candidate.location.extents.first().map(|extent| extent.0));
    Ok(all)
}

/// The number of chunks and bytes in `candidates`.
pub(crate) fn amount(candidates: &[Candidate]) -> (u64, u64) {
    let bytes = candidates.iter().map(|c| c.location.length).sum();
    (candidates.len() as u64, bytes)
}

/// What [`verify`] found.
pub(crate) struct Outcome {
    /// The ids of the chunks that mismatched or could not be read.
    pub(crate) mismatched: BTreeSet<i64>,
    pub(crate) mismatches: u64,
    pub(crate) unreadable: u64,
}

/// Lets `verifier` read every one of `candidates`. Fails if the store is not available.
pub(crate) fn verify(
    candidates: &[Candidate],
    verifier: &mut dyn Verifier,
) -> Result<Outcome, Error> {
    let (chunks, bytes) = amount(candidates);
    verifier.start(chunks, bytes);
    let mut outcome = Outcome {
        mismatched: BTreeSet::new(),
        mismatches: 0,
        unreadable: 0,
    };
    for candidate in candidates {
        match verifier.verify_chunk(&candidate.location) {
            Ok(true) => continue,
            Ok(false) => outcome.mismatches += 1,
            Err(_) => outcome.unreadable += 1,
        }
        if let Some(reason) = verifier.store_problem() {
            return Err(Error::StoreNotAvailable(reason));
        }
        outcome.mismatched.insert(candidate.chunk_id);
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use rusqlite::{Connection, OpenFlags};

    use super::*;
    use crate::overwrite::{self, RECORD_FILE};
    use crate::validity::test_support::*;
    use crate::validity::{LiveState, UnknownReason, Validity, Verification, check_backup};
    use crate::{DamageCheck, open_repository};

    fn record(repo_root: &std::path::Path) -> OverwriteRecord {
        overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .unwrap()
    }

    fn open_backup(path: &std::path::Path) -> Connection {
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }

    fn live_sql(repo_root: &std::path::Path, sql: &str) {
        let conn = Connection::open(repo_root.join("meta").join("repository.sqlite3")).unwrap();
        conn.execute_batch(sql).unwrap();
    }

    fn candidate_hashes(repo_root: &std::path::Path, backup: &std::path::Path) -> Vec<Vec<u8>> {
        let live = LiveState::open(repo_root);
        let found = candidates(
            &open_backup(backup),
            Some(&record(repo_root)),
            live.as_ref(),
        )
        .unwrap();
        found
            .into_iter()
            .map(|candidate| candidate.location.original_hash().to_vec())
            .collect()
    }

    #[test]
    fn only_the_chunks_the_live_state_lacks_are_candidates() {
        let (_dir, repo_root, backup, a_chunk) = an_unknown_backup_with_a_purged_file();
        let live = LiveState::open(&repo_root);
        let found = candidates(
            &open_backup(&backup),
            Some(&record(&repo_root)),
            live.as_ref(),
        )
        .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].chunk_id, a_chunk);
        assert_eq!(found[0].location.hash, vec![0xA0; 20]);
        assert_eq!(found[0].location.length, 100);
    }

    #[test]
    fn check_backup_reports_what_a_verification_reads() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let check = check_backup(&repo_root, &backup).unwrap();
        assert_eq!(
            check.validity,
            Validity::Unknown(UnknownReason::OtherRecord)
        );
        assert_eq!(
            check.verification,
            Verification::Needed {
                chunks: 1,
                bytes: 100
            }
        );
    }

    #[test]
    fn nothing_to_read_answers_valid() {
        let (_dir, repo_root, backup, _, _) = two_files_and_a_backup();
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        let check = check_backup(&repo_root, &backup).unwrap();
        assert_eq!(check.validity, Validity::Valid);
        assert_eq!(
            check.verification,
            Verification::Done {
                reason: UnknownReason::OtherRecord,
                chunks: 0,
                bytes: 0,
                mismatches: 0,
                unreadable: 0
            }
        );
    }

    #[test]
    fn an_unlinked_live_chunk_does_not_hold_the_data_of_a_candidate() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let all = candidates(&open_backup(&backup), None, None).unwrap();
        let a = all
            .iter()
            .find(|candidate| candidate.location.hash == vec![0xA0; 20])
            .unwrap();
        // The live check covers only linked chunks, so an unlinked row with the same hash and
        // extents says nothing about the bytes there.
        session(&repo_root, |repo| {
            repo.insert_chunk(100, &[0xA0; 20], &a.location.extents)
                .unwrap();
        });
        let live = Connection::open(repo_root.join("meta").join("repository.sqlite3")).unwrap();
        let unlinked: i64 = live
            .query_row(
                "SELECT COUNT(*) FROM chunks c WHERE c.hash = ?1 \
                 AND NOT EXISTS (SELECT 1 FROM content_chunks cc WHERE cc.chunk_id = c.id)",
                [vec![0xA0u8; 20]],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unlinked, 1);
        drop(live);
        assert_eq!(candidate_hashes(&repo_root, &backup), vec![vec![0xA0; 20]]);
    }

    #[test]
    fn candidates_come_in_store_order() {
        let (dir, repo_root) = new_repo();
        let mut a_entry = 0;
        session(&repo_root, |repo| {
            a_entry = add_file(repo, "a.txt", 100, 0xA0).1;
            add_file(repo, "b.txt", 50, 0xB0);
        });
        purge(&repo_root, a_entry);
        // `/c.txt` gets the highest chunk id and the lowest position.
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        let backup = backup(&repo_root, dir.path());
        let found = candidates(&open_backup(&backup), None, None).unwrap();
        let hashes: Vec<Vec<u8>> = found
            .iter()
            .map(|candidate| candidate.location.hash.clone())
            .collect();
        assert_eq!(hashes, vec![vec![0xC0; 20], vec![0xB0; 20]]);
        assert!(found[0].chunk_id > found[1].chunk_id);
    }

    #[test]
    fn the_shortcut_compares_content_not_ids() {
        let (_dir, repo_root, _, _, _) = two_files_and_a_backup();
        // Another repository with the same file sizes, so the same chunk ids and extents, but
        // other bytes.
        let (other_dir, other_root) = new_repo();
        session(&other_root, |repo| {
            add_file(repo, "a.txt", 100, 0x11);
            add_file(repo, "b.txt", 50, 0x22);
        });
        let other_backup = backup(&other_root, other_dir.path());
        assert_eq!(
            candidate_hashes(&repo_root, &other_backup),
            vec![vec![0x11; 20], vec![0x22; 20]]
        );
    }

    #[test]
    fn no_shortcut_while_the_live_state_has_an_open_session() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        live_sql(
            &repo_root,
            "UPDATE repository_settings SET write_session_open = 1",
        );
        assert_eq!(candidate_hashes(&repo_root, &backup).len(), 2);
    }

    #[test]
    fn no_shortcut_when_the_live_metadata_is_unreadable() {
        let (_dir, repo_root, backup, _) = an_unknown_backup_with_a_purged_file();
        let meta = repo_root.join("meta");
        for name in ["repository.sqlite3-wal", "repository.sqlite3-shm"] {
            let _ = fs::remove_file(meta.join(name));
        }
        fs::write(meta.join("repository.sqlite3"), "not a database").unwrap();
        assert!(LiveState::open(&repo_root).is_none());
        assert_eq!(candidate_hashes(&repo_root, &backup).len(), 2);
    }

    #[test]
    fn no_shortcut_when_the_live_state_is_not_valid_for_the_record() {
        // /c.txt lies in announced space that the live counter no longer counts as known, as for
        // a metadata file copied into the repository by hand.
        let (_dir, repo_root, backup, _, a_entry) = two_files_and_a_backup();
        purge(&repo_root, a_entry);
        session(&repo_root, |repo| {
            add_file(repo, "c.txt", 30, 0xC0);
        });
        live_sql(
            &repo_root,
            "UPDATE repository_settings SET overwrite_counter = 0",
        );
        assert_eq!(candidate_hashes(&repo_root, &backup).len(), 2);
    }

    #[test]
    fn a_marked_chunk_is_a_candidate() {
        let (dir, repo_root) = new_repo();
        let mut a = (0, 0);
        session(&repo_root, |repo| {
            a = add_file(repo, "a.txt", 100, 0xA0);
            add_file(repo, "b.txt", 50, 0xB0);
        });
        open_repository(&repo_root)
            .unwrap()
            .record_damage(&[a.0], DamageCheck::Verification, 150, 0)
            .unwrap();
        let backup = backup(&repo_root, dir.path());
        let live = LiveState::open(&repo_root);
        let found = candidates(
            &open_backup(&backup),
            Some(&record(&repo_root)),
            live.as_ref(),
        )
        .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].chunk_id, a.0);
        assert!(found[0].location.is_marked_damaged());
        assert_eq!(found[0].location.original_hash(), &[0xA0; 20][..]);
    }

    fn candidate(chunk_id: i64, fill: u8, length: u64) -> Candidate {
        Candidate {
            chunk_id,
            location: ChunkLocation {
                hash: vec![fill; 20],
                length,
                extents: vec![(0, length)],
            },
        }
    }

    #[test]
    fn verify_counts_mismatches_and_unreadable_chunks_apart() {
        let found = vec![
            candidate(1, 1, 10),
            candidate(2, 2, 20),
            candidate(3, 3, 30),
        ];
        let mut started = Vec::new();
        let mut called = Vec::new();
        struct Recording<'a> {
            started: &'a mut Vec<(u64, u64)>,
            called: &'a mut Vec<u8>,
        }
        impl Verifier for Recording<'_> {
            fn start(&mut self, chunks: u64, bytes: u64) {
                self.started.push((chunks, bytes));
            }
            fn verify_chunk(&mut self, chunk: &ChunkLocation) -> Result<bool, String> {
                self.called.push(chunk.hash[0]);
                match chunk.hash[0] {
                    1 => Ok(true),
                    2 => Ok(false),
                    _ => Err("read error".to_string()),
                }
            }
        }
        let outcome = verify(
            &found,
            &mut Recording {
                started: &mut started,
                called: &mut called,
            },
        )
        .unwrap();
        assert_eq!(started, vec![(3, 60)]);
        assert_eq!(called, vec![1, 2, 3]);
        assert_eq!(outcome.mismatches, 1);
        assert_eq!(outcome.unreadable, 1);
        assert_eq!(
            outcome.mismatched.into_iter().collect::<Vec<_>>(),
            vec![2, 3]
        );
    }

    #[test]
    fn a_closure_is_a_verifier() {
        let found = vec![candidate(1, 1, 10)];
        let outcome = verify(&found, &mut |_: &ChunkLocation| Ok(false)).unwrap();
        assert_eq!(outcome.mismatches, 1);
    }
}
