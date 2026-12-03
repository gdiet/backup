//! The free space of the byte store together with the overwrite record (DESIGN-STORE-006 in
//! `docs/design/byte-store.md`, DESIGN-MAINTENANCE-004 in `docs/design/stale-backup-detection.md`).
//!
//! Both live behind a mutex of their own, separate from the connection lock, because announcing
//! syncs the record, and mount clients must not wait for that (DESIGN-DURABILITY-003). The lock
//! order is always the connection first, then the space.

use std::fs;
use std::path::Path;
#[cfg(test)]
use std::sync::{Arc, Barrier};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;

use crate::Error;
use crate::allocation::FreeSpace;
use crate::overwrite::{
    self, BLOCK_BYTES, MAX_GAPS_PER_ANNOUNCEMENT, OverwriteRecord, RECORD_FILE, RecordError,
};

/// What building the free space found that the user should know about.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SpaceReport {
    /// The overwrite record had to be replaced by a new one, for this reason. Every metadata
    /// backup taken before is then of unknown validity (DESIGN-MAINTENANCE-005).
    pub record_replaced: Option<String>,
    /// The record grew beyond its size limit, so it dropped entries younger than six months.
    /// Older backups then are of unknown validity.
    pub horizon_raised_by_size: bool,
}

/// The free space of a write session and the overwrite record that announces its reuse.
#[derive(Debug)]
pub(crate) struct Space {
    free: FreeSpace,
    pub(crate) record: OverwriteRecord,
    /// Every free byte below this position that is below the high-water mark is announced.
    announced_until: u64,
    /// The highest `stop` handed out so far.
    pub(crate) max_stop_handed_out: u64,
    /// Lets a test hold a reservation right before it announces.
    #[cfg(test)]
    pub(crate) announce_gate: Option<Arc<Barrier>>,
}

impl Space {
    /// Builds the free space and loads, creates or replaces the record. Runs under the connection
    /// lock, after the checkpoint that makes every freeing commit durable (DESIGN-DURABILITY-004).
    pub(crate) fn build(
        conn: &Connection,
        repo_root: &Path,
        now_millis: i64,
    ) -> Result<(Space, SpaceReport), Error> {
        let free = FreeSpace::build(conn)?;
        let (known_id, counter): (Option<i64>, i64) = conn.query_row(
            "SELECT overwrite_record_id, overwrite_counter FROM repository_settings WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let highest_stop: i64 = conn.query_row(
            "SELECT COALESCE(MAX(stop), 0) FROM chunk_extents",
            [],
            |row| row.get(0),
        )?;
        let highest_stop = highest_stop as u64;
        let path = repo_root.join(RECORD_FILE);
        let mut report = SpaceReport::default();
        let loaded = overwrite::load(&path);
        let mut record = match (loaded, known_id) {
            // An older copy of the record would hand out sequence numbers again that the metadata
            // already counts as known.
            (Ok(Some(record)), Some(id)) if record.id() == id && counter > record.highest_seq() => {
                report.record_replaced =
                    Some("the overwrite record is older than the metadata".to_string());
                replace(&path, highest_stop, now_millis)?
            }
            (Ok(Some(record)), Some(id)) if record.id() == id => record,
            // The record of a first session that ended before any group commit.
            (Ok(Some(record)), None) => record,
            (Ok(None), None) => overwrite::create(&path, highest_stop)?,
            (Ok(Some(_)), Some(_)) => {
                report.record_replaced =
                    Some("the overwrite record belongs to another repository state".to_string());
                replace(&path, highest_stop, now_millis)?
            }
            (Ok(None), Some(_)) => {
                report.record_replaced = Some("the overwrite record is missing".to_string());
                overwrite::create(&path, highest_stop)?
            }
            (Err(RecordError::Unreadable(reason)), _) => {
                report.record_replaced =
                    Some(format!("the overwrite record is unreadable: {reason}"));
                replace(&path, highest_stop, now_millis)?
            }
            (Err(RecordError::Io(err)), _) => return Err(err.into()),
        };
        // Committed data may lie above the recorded mark, for example after a crash between the
        // store sync and the raise of a group.
        record.raise_high_water(highest_stop)?;
        report.horizon_raised_by_size = record.maintain(now_millis)?.horizon_raised_by_size;
        Ok((
            Space {
                free,
                record,
                announced_until: 0,
                max_stop_handed_out: 0,
                #[cfg(test)]
                announce_gate: None,
            },
            report,
        ))
    }

    /// Reserves `length` bytes. Before any range below the high-water mark is handed out, the free
    /// space from there on is announced, in synced lines of at most [`BLOCK_BYTES`] and
    /// [`MAX_GAPS_PER_ANNOUNCEMENT`] gaps each.
    pub(crate) fn reserve(
        &mut self,
        length: u64,
        now_millis: i64,
    ) -> Result<Vec<(u64, u64)>, Error> {
        let high_water = self.record.high_water();
        let target = self.free.reach(length).min(high_water);
        // Reservations ascend within a session: the free space is built once and always hands
        // out its lowest gap first. So everything below `announced_until` that is still free was
        // announced.
        while self.announced_until < target {
            let mut ranges = Vec::new();
            let mut bytes = 0;
            for (gap_start, gap_stop) in self.free.gaps() {
                if gap_start >= high_water {
                    break;
                }
                let start = gap_start.max(self.announced_until);
                let stop = gap_stop.min(high_water);
                if start >= stop {
                    continue;
                }
                let take = (stop - start).min(BLOCK_BYTES - bytes);
                ranges.push((start, start + take));
                bytes += take;
                if bytes == BLOCK_BYTES || ranges.len() == MAX_GAPS_PER_ANNOUNCEMENT {
                    break;
                }
            }
            let Some(&(_, end)) = ranges.last() else {
                // No free space below the high-water mark is left.
                break;
            };
            #[cfg(test)]
            if let Some(gate) = &self.announce_gate {
                gate.wait();
                gate.wait();
            }
            self.record.announce(&ranges, now_millis)?;
            self.announced_until = end;
        }
        let ranges = self.free.reserve(length);
        if let Some(&(_, stop)) = ranges.last() {
            self.max_stop_handed_out = self.max_stop_handed_out.max(stop);
        }
        Ok(ranges)
    }
}

/// Keeps the damaged record as `<name>.broken-<millis>` and creates a new one.
fn replace(path: &Path, high_water: u64, now_millis: i64) -> Result<OverwriteRecord, Error> {
    let mut kept_name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_else(|| RECORD_FILE.into());
    kept_name.push(format!(".broken-{now_millis}"));
    fs::rename(path, path.with_file_name(kept_name))?;
    overwrite::create(path, high_water)
}

/// The current time in milliseconds since the Unix epoch.
pub(crate) fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Barrier};

    use crate::overwrite::{self, BLOCK_BYTES, OverwriteRecord, RECORD_FILE};
    use crate::{Repository, RepositorySettings, init_repository, open_repository};

    fn new_repo() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let repo_root = dir.path().join("repo");
        init_repository(&repo_root, RepositorySettings::new(20, 1_700_000_000_000)).unwrap();
        (dir, repo_root)
    }

    fn record(repo_root: &Path) -> OverwriteRecord {
        overwrite::load(&repo_root.join(RECORD_FILE))
            .unwrap()
            .expect("the record exists")
    }

    fn announce_lines(repo_root: &Path) -> usize {
        fs::read_to_string(repo_root.join(RECORD_FILE))
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("announce "))
            .count()
    }

    /// Inserts chunks with one extent each, directly, without reserving space.
    fn insert_extents(repo: &Repository, extents: &[(u64, u64)]) {
        repo.with_connection(|conn, _cache| {
            conn.execute_batch("BEGIN")?;
            for (index, (start, stop)) in extents.iter().enumerate() {
                let id = index as i64 + 1;
                let mut hash = [0u8; 20];
                hash[..8].copy_from_slice(&id.to_le_bytes());
                conn.execute(
                    "INSERT INTO chunks (id, length, hash) VALUES (?1, ?2, ?3)",
                    (id, (stop - start) as i64, &hash[..]),
                )?;
                conn.execute(
                    "INSERT INTO chunk_extents (chunk_id, seq, start, stop) VALUES (?1, 0, ?2, ?3)",
                    (id, *start as i64, *stop as i64),
                )?;
            }
            conn.execute_batch("COMMIT")?;
            Ok(())
        })
        .unwrap();
    }

    fn settings_counter(repo: &Repository) -> (i64, Option<i64>) {
        repo.with_connection(|conn, _cache| {
            Ok(conn.query_row(
                "SELECT overwrite_counter, overwrite_record_id FROM repository_settings",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?)
        })
        .unwrap()
    }

    /// A repository whose first 100 bytes were freed by a purge, followed by 50 live bytes.
    fn repo_with_a_freed_gap() -> (tempfile::TempDir, PathBuf) {
        let (dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let (first, _) = crate::test_chunk(&repo, 100, &[0xAA; 20]).unwrap();
        crate::test_chunk(&repo, 50, &[0xBB; 20]).unwrap();
        let content_id = repo
            .find_or_create_content(100, &[0x11; 20], &[first])
            .unwrap();
        let file_id = repo.settle_file(0, "a.txt", 100, content_id).unwrap();
        repo.unlink_file(file_id, 200).unwrap();
        repo.purge_deleted_entry(file_id, false).unwrap();
        (dir, repo_root)
    }

    #[test]
    fn a_first_write_session_creates_the_record_at_the_end_of_the_highest_extent() {
        let (_dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        insert_extents(&repo, &[(0, 100), (150, 200)]);
        let report = repo.load_free_space().unwrap();
        assert!(report.record_replaced.is_none());
        assert_eq!(record(&repo_root).high_water(), 200);
    }

    #[test]
    fn reusing_freed_space_announces_it_before_handing_it_out() {
        let (_dir, repo_root) = repo_with_a_freed_gap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let (counter, _) = settings_counter(&repo);
        let ranges = repo.reserve_chunk_space(100).unwrap();
        assert_eq!(ranges, vec![(0, 100)]);
        let entries = record(&repo_root).entries_after(counter);
        assert_eq!(entries.len(), 1);
        let (start, stop, seq) = entries[0];
        assert!(start == 0 && stop == 100 && seq > counter);
    }

    #[test]
    fn an_announcement_never_covers_a_live_extent() {
        let (_dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        insert_extents(&repo, &[(0, 100), (110, 200)]);
        repo.load_free_space().unwrap();
        assert_eq!(
            repo.reserve_chunk_space(50).unwrap(),
            vec![(100, 110), (200, 240)]
        );
        assert_eq!(record(&repo_root).entries_after(0), vec![(100, 110, 1)]);
    }

    #[test]
    fn appending_above_the_high_water_mark_announces_nothing() {
        let (_dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.reserve_chunk_space(100).unwrap();
        repo.reserve_chunk_space(100).unwrap();
        assert_eq!(announce_lines(&repo_root), 0);
    }

    #[test]
    fn small_gaps_are_announced_4096_per_sync() {
        let (_dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        // 5000 gaps of 10 bytes: [20 i, 20 i + 10), each followed by a live extent.
        let extents: Vec<(u64, u64)> = (0..5000u64).map(|i| (20 * i + 10, 20 * i + 20)).collect();
        insert_extents(&repo, &extents);
        repo.load_free_space().unwrap();
        let ranges = repo.reserve_chunk_space(50_000).unwrap();
        assert_eq!(ranges.len(), 5000);
        // Every announcement is one line with one sync.
        assert_eq!(announce_lines(&repo_root), 2);
        let entries = record(&repo_root).entries_after(0);
        assert_eq!(entries.len(), 5000);
        assert_eq!(entries.iter().filter(|entry| entry.2 == 1).count(), 4096);
        assert_eq!(entries.iter().filter(|entry| entry.2 == 2).count(), 904);
    }

    #[test]
    fn an_announcement_ends_once_its_gaps_hold_64_mib() {
        let (_dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        let end = 200 * 1024 * 1024;
        insert_extents(&repo, &[(end, end + 10)]);
        repo.load_free_space().unwrap();
        assert_eq!(repo.reserve_chunk_space(1).unwrap(), vec![(0, 1)]);
        assert_eq!(
            record(&repo_root).entries_after(0),
            vec![(0, BLOCK_BYTES, 1)]
        );
        repo.reserve_chunk_space(1).unwrap();
        assert_eq!(announce_lines(&repo_root), 1);
    }

    #[test]
    fn a_group_commit_raises_the_high_water_mark_before_it_commits() {
        let (_dir, repo_root) = repo_with_a_freed_gap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        assert_eq!(record(&repo_root).high_water(), 150);
        repo.begin_groups().unwrap();
        let (_, ranges) = crate::test_chunk(&repo, 120, &[0xCC; 20]).unwrap();
        assert_eq!(ranges, vec![(0, 100), (150, 170)]);
        repo.end_group(|| {
            assert_eq!(record(&repo_root).high_water(), 150, "not before the sync");
            Ok(())
        })
        .unwrap();
        let after = record(&repo_root);
        assert_eq!(after.high_water(), 170);
        assert_eq!(
            settings_counter(&repo),
            (after.highest_seq(), Some(after.id()))
        );
        assert_eq!(after.highest_seq(), 1);
    }

    #[test]
    fn a_failure_to_raise_the_high_water_mark_rolls_the_group_back() {
        let (_dir, repo_root) = new_repo();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        repo.begin_groups().unwrap();
        crate::test_chunk(&repo, 100, &[0xCC; 20]).unwrap();
        let path = repo_root.join(RECORD_FILE);
        let mut permissions = fs::metadata(&path).unwrap().permissions();
        permissions.set_readonly(true);
        fs::set_permissions(&path, permissions.clone()).unwrap();
        let result = repo.end_group(|| Ok(()));
        #[allow(clippy::permissions_set_readonly_false)]
        permissions.set_readonly(false);
        fs::set_permissions(&path, permissions).unwrap();
        assert!(result.is_err());
        assert_eq!(repo.find_chunk(100, &[0xCC; 20]).unwrap(), None);
        assert_eq!(record(&repo_root).high_water(), 0);
    }

    #[test]
    fn a_lost_record_is_replaced_and_reported() {
        let (_dir, repo_root) = new_repo();
        {
            let repo = open_repository(&repo_root).unwrap();
            repo.load_free_space().unwrap();
            repo.begin_groups().unwrap();
            crate::test_chunk(&repo, 100, &[0xCC; 20]).unwrap();
            repo.end_session(|| Ok(())).unwrap();
        }
        let old_id = record(&repo_root).id();
        fs::write(repo_root.join(RECORD_FILE), "garbage\n").unwrap();
        let repo = open_repository(&repo_root).unwrap();
        let report = repo.load_free_space().unwrap();
        assert!(report.record_replaced.is_some());
        let replaced = record(&repo_root);
        assert_ne!(replaced.id(), old_id);
        assert_eq!(replaced.high_water(), 100);
        let kept = fs::read_dir(&repo_root)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("overwrite-record.broken-")
            })
            .count();
        assert_eq!(kept, 1);
    }

    #[test]
    fn a_missing_record_is_replaced_and_reported() {
        let (_dir, repo_root) = new_repo();
        {
            let repo = open_repository(&repo_root).unwrap();
            repo.load_free_space().unwrap();
            repo.begin_groups().unwrap();
            crate::test_chunk(&repo, 100, &[0xCC; 20]).unwrap();
            repo.end_session(|| Ok(())).unwrap();
        }
        fs::remove_file(repo_root.join(RECORD_FILE)).unwrap();
        let repo = open_repository(&repo_root).unwrap();
        let report = repo.load_free_space().unwrap();
        assert!(report.record_replaced.is_some());
        assert_eq!(record(&repo_root).high_water(), 100);
    }

    #[test]
    fn an_announcement_does_not_hold_the_connection_lock() {
        let (_dir, repo_root) = repo_with_a_freed_gap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let gate = Arc::new(Barrier::new(2));
        repo.space.lock().unwrap().as_mut().unwrap().announce_gate = Some(Arc::clone(&gate));
        std::thread::scope(|scope| {
            let reserving = scope.spawn(|| repo.reserve_chunk_space(10).unwrap());
            // The reservation now waits right before it announces.
            gate.wait();
            assert!(repo.resolve_path("/").unwrap().is_some());
            gate.wait();
            assert_eq!(reserving.join().unwrap(), vec![(0, 10)]);
        });
    }

    #[test]
    fn a_reservation_waiting_for_an_announcement_does_not_hold_the_connection_lock() {
        let (_dir, repo_root) = repo_with_a_freed_gap();
        let repo = open_repository(&repo_root).unwrap();
        repo.load_free_space().unwrap();
        let gate = Arc::new(Barrier::new(2));
        repo.space.lock().unwrap().as_mut().unwrap().announce_gate = Some(Arc::clone(&gate));
        let repo = &repo;
        std::thread::scope(|scope| {
            let announcing = scope.spawn(|| repo.reserve_chunk_space(10).unwrap());
            // The first reservation now waits right before it announces, holding the space lock.
            gate.wait();
            let waiting = scope.spawn(|| repo.reserve_chunk_space(10).unwrap());
            // Give the second reservation time to wait for the space lock.
            std::thread::sleep(std::time::Duration::from_millis(300));
            let (sender, receiver) = std::sync::mpsc::channel();
            scope.spawn(move || {
                sender
                    .send(repo.resolve_path("/").unwrap().is_some())
                    .unwrap()
            });
            let resolved = receiver.recv_timeout(std::time::Duration::from_secs(2));
            gate.wait();
            announcing.join().unwrap();
            waiting.join().unwrap();
            assert_eq!(resolved, Ok(true), "a lookup waited for the announcement");
        });
    }
}
