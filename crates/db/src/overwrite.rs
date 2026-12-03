//! The record of overwritten store ranges (DESIGN-MAINTENANCE-004 in
//! `docs/design/stale-backup-detection.md`).
//!
//! The record is a text file in the repository root. Every line ends with a checksum of the text
//! before it. A write session loads the record into memory once and appends one synced line per
//! change. A line is only ever appended after the previous one was synced, so only the last line
//! can be torn by a crash.

use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::Error;

/// The file name of the record, in the repository root.
pub(crate) const RECORD_FILE: &str = "overwrite-record";
/// The most free space that one announcement lists.
pub(crate) const BLOCK_BYTES: u64 = 64 * 1024 * 1024;
/// The age after which an entry is dropped: six months (REQ-MAINTENANCE-010).
pub(crate) const PERIOD_MILLIS: i64 = 183 * 24 * 60 * 60 * 1000;
/// The most ranges the record keeps. Above it, the horizon rises.
pub(crate) const MAX_RANGES: usize = 1_000_000;
/// The most gaps that one announcement lists, which bounds the length of a line.
pub(crate) const MAX_GAPS_PER_ANNOUNCEMENT: usize = 4096;

const HEADER: &str = "dedupfs-overwrite-record";
const FORMAT_VERSION: u32 = 1;

/// Why the record could not be loaded.
#[derive(Debug)]
pub(crate) enum RecordError {
    /// The record exists, but its content is not a valid record.
    Unreadable(String),
    Io(io::Error),
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RecordError::Unreadable(reason) => write!(f, "{reason}"),
            RecordError::Io(err) => write!(f, "{err}"),
        }
    }
}

/// What [`OverwriteRecord::maintain`] did that a caller reports.
#[derive(Debug)]
pub(crate) struct Maintenance {
    /// The record exceeded [`MAX_RANGES`], so the horizon rose beyond what the age requires.
    pub(crate) horizon_raised_by_size: bool,
}

/// The record in memory, together with the file it was loaded from.
#[derive(Debug)]
pub(crate) struct OverwriteRecord {
    path: PathBuf,
    id: i64,
    high_water: u64,
    highest_seq: i64,
    horizon: i64,
    /// Disjoint ranges by start: `start -> (stop, sequence number)`.
    ranges: BTreeMap<u64, (u64, i64)>,
    /// The time stamp of every sequence number above the horizon.
    seq_times: BTreeMap<i64, i64>,
    /// The number of entries in the intact lines of the file: one for each range of an
    /// announcement, and one for every other line. Compaction compares it with the live ranges,
    /// since one announcement line can hold many ranges (DESIGN-MAINTENANCE-004).
    entries: usize,
    /// The length of the file up to the end of its last intact line. The next line goes there,
    /// which also removes a torn last line.
    valid_len: u64,
    /// Opened at the first append, so that loading alone never writes.
    file: Option<File>,
}

/// Creates a new record with a new identity and the given high-water mark, replacing any file at
/// `path`.
pub(crate) fn create(path: &Path, high_water: u64) -> Result<OverwriteRecord, Error> {
    let mut record = OverwriteRecord {
        path: path.to_path_buf(),
        id: random_id(),
        high_water,
        highest_seq: 0,
        horizon: 0,
        ranges: BTreeMap::new(),
        seq_times: BTreeMap::new(),
        entries: 0,
        valid_len: 0,
        file: None,
    };
    record.rewrite()?;
    Ok(record)
}

/// Loads the record at `path`. A missing record is `Ok(None)`.
pub(crate) fn load(path: &Path) -> Result<Option<OverwriteRecord>, RecordError> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(RecordError::Io(err)),
    };
    parse(path, &bytes).map(Some)
}

impl OverwriteRecord {
    pub(crate) fn id(&self) -> i64 {
        self.id
    }

    pub(crate) fn high_water(&self) -> u64 {
        self.high_water
    }

    pub(crate) fn highest_seq(&self) -> i64 {
        self.highest_seq
    }

    pub(crate) fn horizon(&self) -> i64 {
        self.horizon
    }

    /// Every range whose sequence number is greater than `seq`, as `(start, stop, seq)`, sorted
    /// by start.
    pub(crate) fn entries_after(&self, seq: i64) -> Vec<(u64, u64, i64)> {
        self.ranges
            .iter()
            .filter(|(_, (_, entry_seq))| *entry_seq > seq)
            .map(|(start, (stop, entry_seq))| (*start, *stop, *entry_seq))
            .collect()
    }

    /// Announces that `ranges` are about to be overwritten, under the next sequence number, as one
    /// synced line. `ranges` must be non-empty, ascending and disjoint, and hold at most
    /// [`MAX_GAPS_PER_ANNOUNCEMENT`] ranges. Returns the sequence number.
    pub(crate) fn announce(
        &mut self,
        ranges: &[(u64, u64)],
        time_millis: i64,
    ) -> Result<i64, Error> {
        debug_assert!(
            !ranges.is_empty()
                && ranges.len() <= MAX_GAPS_PER_ANNOUNCEMENT
                && ranges_are_ascending_and_disjoint(ranges),
            "an announcement needs between one and {MAX_GAPS_PER_ANNOUNCEMENT} ascending, \
             disjoint ranges"
        );
        let seq = self.highest_seq + 1;
        let mut text = format!("announce {seq} {time_millis}");
        for (start, stop) in ranges {
            text.push_str(&format!(" {start} {stop}"));
        }
        self.append(&text)?;
        self.highest_seq = seq;
        self.seq_times.insert(seq, time_millis);
        for &(start, stop) in ranges {
            self.insert_range(start, stop, seq);
        }
        Ok(seq)
    }

    /// Raises the high-water mark to `mark` with one synced line. A lower or equal mark changes
    /// nothing.
    pub(crate) fn raise_high_water(&mut self, mark: u64) -> Result<(), Error> {
        if mark <= self.high_water {
            return Ok(());
        }
        self.append(&format!("high-water {mark}"))?;
        self.high_water = mark;
        Ok(())
    }

    /// Moves the horizon by age and, as a safety net, by size, and rewrites the file when it
    /// holds many obsolete entries.
    pub(crate) fn maintain(&mut self, now_millis: i64) -> Result<Maintenance, Error> {
        self.maintain_with_limit(now_millis, MAX_RANGES)
    }

    fn maintain_with_limit(
        &mut self,
        now_millis: i64,
        max_ranges: usize,
    ) -> Result<Maintenance, Error> {
        let old_horizon = self.horizon;
        let cutoff = now_millis.saturating_sub(PERIOD_MILLIS);
        if let Some(seq) = self
            .seq_times
            .iter()
            .filter(|(_, time)| **time <= cutoff)
            .map(|(seq, _)| *seq)
            .max()
        {
            self.drop_up_to(seq);
        }
        let mut horizon_raised_by_size = false;
        if self.ranges.len() > max_ranges {
            let mut counts: BTreeMap<i64, usize> = BTreeMap::new();
            for (_, seq) in self.ranges.values() {
                *counts.entry(*seq).or_default() += 1;
            }
            let mut remaining = self.ranges.len();
            let mut horizon = self.horizon;
            for (seq, count) in counts {
                if remaining <= max_ranges {
                    break;
                }
                remaining -= count;
                horizon = seq;
            }
            self.drop_up_to(horizon);
            horizon_raised_by_size = true;
        }
        if self.entries > 2 * self.ranges.len() + 1024 {
            self.rewrite()?;
        } else if self.horizon != old_horizon {
            self.append(&format!("horizon {}", self.horizon))?;
        }
        Ok(Maintenance {
            horizon_raised_by_size,
        })
    }

    /// Writes the current state into a new file and renames it over the record: the header, the
    /// highest sequence number, the horizon, the high-water mark, and one line per range.
    fn rewrite(&mut self) -> Result<(), Error> {
        let mut lines = vec![
            format!("{HEADER} {FORMAT_VERSION} {}", self.id),
            format!("sequence {}", self.highest_seq),
            format!("horizon {}", self.horizon),
            format!("high-water {}", self.high_water),
        ];
        for (start, (stop, seq)) in &self.ranges {
            // Every sequence number that a range carries has a time stamp. A missing one would
            // only make the range drop out early, which makes answers "unknown", never wrong.
            let time = self.seq_times.get(seq).copied().unwrap_or(0);
            lines.push(format!("announce {seq} {time} {start} {stop}"));
        }
        let content: String = lines.iter().map(|line| checksummed_line(line)).collect();
        // The open handle would keep the old file busy on Windows.
        self.file = None;
        let mut temp_name = self
            .path
            .file_name()
            .map(|name| name.to_os_string())
            .unwrap_or_else(|| RECORD_FILE.into());
        temp_name.push(".tmp");
        let temp_path = self.path.with_file_name(temp_name);
        {
            let mut file = File::create(&temp_path)?;
            file.write_all(content.as_bytes())?;
            file.sync_all()?;
        }
        fs::rename(&temp_path, &self.path)?;
        if let Some(dir) = self.path.parent() {
            sync_dir(dir)?;
        }
        self.entries = lines.len();
        self.valid_len = content.len() as u64;
        Ok(())
    }

    /// Appends one line and syncs it. After a failure, the file is cut back to its last intact
    /// line where possible, so that a later line does not continue a partial one.
    fn append(&mut self, text: &str) -> Result<(), Error> {
        let line = checksummed_line(text);
        let valid_len = self.valid_len;
        let file = match &mut self.file {
            Some(file) => file,
            None => {
                let file = OpenOptions::new().write(true).open(&self.path)?;
                file.set_len(valid_len)?;
                self.file.insert(file)
            }
        };
        let result = file
            .seek(SeekFrom::Start(valid_len))
            .and_then(|_| file.write_all(line.as_bytes()))
            .and_then(|_| file.sync_all());
        match result {
            Ok(()) => {
                self.valid_len += line.len() as u64;
                self.entries += line_entries(text);
                Ok(())
            }
            Err(err) => {
                if file.set_len(valid_len).is_err() {
                    // The next append opens the file again and retries the cut first.
                    self.file = None;
                }
                Err(err.into())
            }
        }
    }

    /// Records that `start..stop` was announced under `seq`: the overlapped parts of older ranges
    /// are replaced, and neighbours with the same number merge.
    fn insert_range(&mut self, start: u64, stop: u64, seq: i64) {
        // The ranges are disjoint and sorted, so walking back from `stop`, every range overlaps
        // until the first one that ends at or before `start`.
        let overlapped: Vec<(u64, (u64, i64))> = self
            .ranges
            .range(..stop)
            .rev()
            .take_while(|&(_, &(old_stop, _))| old_stop > start)
            .map(|(old_start, old)| (*old_start, *old))
            .collect();
        for (old_start, (old_stop, old_seq)) in overlapped {
            self.ranges.remove(&old_start);
            if old_start < start {
                self.ranges.insert(old_start, (start, old_seq));
            }
            if old_stop > stop {
                self.ranges.insert(stop, (old_stop, old_seq));
            }
        }
        let mut merged_start = start;
        let mut merged_stop = stop;
        if let Some((&left_start, &(left_stop, left_seq))) = self.ranges.range(..start).next_back()
            && left_stop == start
            && left_seq == seq
        {
            self.ranges.remove(&left_start);
            merged_start = left_start;
        }
        if let Some(&(right_stop, right_seq)) = self.ranges.get(&stop)
            && right_seq == seq
        {
            self.ranges.remove(&stop);
            merged_stop = right_stop;
        }
        self.ranges.insert(merged_start, (merged_stop, seq));
    }

    /// Drops every range and time stamp with a sequence number up to `horizon`.
    fn drop_up_to(&mut self, horizon: i64) {
        if horizon <= self.horizon {
            return;
        }
        self.horizon = horizon;
        self.highest_seq = self.highest_seq.max(horizon);
        self.ranges.retain(|_, (_, seq)| *seq > horizon);
        self.seq_times = self.seq_times.split_off(&(horizon + 1));
    }

    /// Applies one intact line after the header.
    fn apply(&mut self, text: &str) -> Result<(), String> {
        let fields: Vec<&str> = text.split(' ').collect();
        match fields.as_slice() {
            ["sequence", seq] => {
                self.highest_seq = self.highest_seq.max(parse_number(seq)?);
            }
            ["horizon", horizon] => self.drop_up_to(parse_number(horizon)?),
            ["high-water", mark] => {
                self.high_water = self.high_water.max(parse_number(mark)?);
            }
            ["announce", seq, time, positions @ ..] => {
                let seq: i64 = parse_number(seq)?;
                let time: i64 = parse_number(time)?;
                if positions.is_empty() || positions.len() % 2 != 0 {
                    return Err("an announcement needs pairs of positions".to_string());
                }
                let mut ranges = Vec::with_capacity(positions.len() / 2);
                for [start, stop] in positions.as_chunks::<2>().0 {
                    ranges.push((parse_number(start)?, parse_number(stop)?));
                }
                if !ranges_are_ascending_and_disjoint(&ranges) {
                    return Err("the ranges of an announcement overlap".to_string());
                }
                self.highest_seq = self.highest_seq.max(seq);
                if seq > self.horizon {
                    self.seq_times.insert(seq, time);
                    for (start, stop) in ranges {
                        self.insert_range(start, stop, seq);
                    }
                }
            }
            _ => return Err("unknown line".to_string()),
        }
        Ok(())
    }
}

fn parse(path: &Path, bytes: &[u8]) -> Result<OverwriteRecord, RecordError> {
    let mut segments: Vec<&[u8]> = bytes.split(|byte| *byte == b'\n').collect();
    // What follows the last newline is a torn line, or nothing.
    let torn_tail = segments.pop().is_some_and(|tail| !tail.is_empty());
    let last = segments.len().saturating_sub(1);
    let mut intact: Vec<&str> = Vec::with_capacity(segments.len());
    let mut valid_len = 0u64;
    let mut offset = 0u64;
    for (index, segment) in segments.iter().enumerate() {
        offset += segment.len() as u64 + 1;
        match verified_text(segment) {
            Some(text) => {
                intact.push(text);
                valid_len = offset;
            }
            // A crash during the last append can only damage the last line. Nothing that it
            // announced was handed out, because handing out waits for the sync. With a torn line
            // after it, that torn line is the damage of the last append, and this line was
            // synced before: its damage is not explained by a crash.
            None if index == last && !torn_tail => {}
            None => {
                return Err(RecordError::Unreadable(format!(
                    "line {} is damaged",
                    index + 1
                )));
            }
        }
    }
    let Some((header, rest)) = intact.split_first() else {
        return Err(RecordError::Unreadable("the header is missing".to_string()));
    };
    let id = match header.split(' ').collect::<Vec<_>>().as_slice() {
        [HEADER, version, id] => {
            if *version != FORMAT_VERSION.to_string() {
                return Err(RecordError::Unreadable(format!(
                    "unsupported format version {version}"
                )));
            }
            parse_number(id).map_err(RecordError::Unreadable)?
        }
        _ => return Err(RecordError::Unreadable("the header is damaged".to_string())),
    };
    let mut record = OverwriteRecord {
        path: path.to_path_buf(),
        id,
        high_water: 0,
        highest_seq: 0,
        horizon: 0,
        ranges: BTreeMap::new(),
        seq_times: BTreeMap::new(),
        entries: intact.iter().map(|text| line_entries(text)).sum(),
        valid_len,
        file: None,
    };
    for (index, text) in rest.iter().enumerate() {
        record
            .apply(text)
            .map_err(|reason| RecordError::Unreadable(format!("line {}: {reason}", index + 2)))?;
    }
    Ok(record)
}

/// The number of entries that the line `text` adds to the file: the number of ranges of an
/// announcement (`announce <seq> <time>` and then two numbers per range), and one for every other
/// line.
fn line_entries(text: &str) -> usize {
    if text.starts_with("announce ") {
        (text.split(' ').count().saturating_sub(3) / 2).max(1)
    } else {
        1
    }
}

/// The text of a line without its line ending and checksum, if the checksum matches.
fn verified_text(segment: &[u8]) -> Option<&str> {
    let segment = segment.strip_suffix(b"\r").unwrap_or(segment);
    let line = std::str::from_utf8(segment).ok()?;
    let (text, checksum) = line.rsplit_once(' ')?;
    if checksum.len() != 16 || u64::from_str_radix(checksum, 16).ok()? != fnv1a_64(text.as_bytes())
    {
        return None;
    }
    Some(text)
}

fn checksummed_line(text: &str) -> String {
    format!("{text} {:016x}\n", fnv1a_64(text.as_bytes()))
}

/// FNV-1a with 64 bits: enough to detect a torn or damaged line, without a dependency.
fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn parse_number<T: std::str::FromStr>(text: &str) -> Result<T, String> {
    text.parse()
        .map_err(|_| format!("{text:?} is not a number"))
}

fn ranges_are_ascending_and_disjoint(ranges: &[(u64, u64)]) -> bool {
    ranges.iter().all(|(start, stop)| start < stop)
        && ranges.windows(2).all(|pair| pair[0].1 <= pair[1].0)
}

fn random_id() -> i64 {
    let mut hasher = RandomState::new().build_hasher();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    hasher.write_u128(nanos);
    hasher.write_u32(std::process::id());
    hasher.finish() as i64
}

/// Flushes the directory `dir` to the storage device, which makes a rename in it durable.
#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Flushes the directory `dir` to the storage device, which makes a rename in it durable.
#[cfg(windows)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;
    // FILE_FLAG_BACKUP_SEMANTICS from the Windows API (winbase.h). Without it, opening a
    // directory fails. Write access is required as well, because FlushFileBuffers (behind
    // sync_all) refuses a handle opened without GENERIC_WRITE.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)?
        .sync_all()
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use super::*;

    fn record_path(dir: &Path) -> PathBuf {
        dir.join(RECORD_FILE)
    }

    fn line_count(path: &Path) -> usize {
        fs::read_to_string(path).unwrap().lines().count()
    }

    fn append_raw(path: &Path, text: &str) {
        let mut content = fs::read_to_string(path).unwrap();
        content.push_str(text);
        fs::write(path, content).unwrap();
    }

    fn reload(path: &Path) -> OverwriteRecord {
        load(path).unwrap().expect("the record exists")
    }

    #[test]
    fn a_created_record_reloads_with_its_identity_and_high_water_mark() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let created = create(&path, 4096).unwrap();
        let loaded = reload(&path);
        assert_eq!(loaded.id(), created.id());
        assert_eq!(loaded.high_water(), 4096);
        assert_eq!(loaded.highest_seq(), 0);
        assert_eq!(loaded.horizon(), 0);
        assert!(loaded.entries_after(0).is_empty());
    }

    #[test]
    fn a_missing_record_loads_as_none() {
        let dir = tempfile::tempdir().unwrap();
        assert!(load(&record_path(dir.path())).unwrap().is_none());
    }

    #[test]
    fn an_announcement_replaces_the_overlapped_parts_of_older_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        assert_eq!(record.announce(&[(0, 100)], 10).unwrap(), 1);
        assert_eq!(record.announce(&[(50, 150)], 20).unwrap(), 2);
        let expected = vec![(0, 50, 1), (50, 150, 2)];
        assert_eq!(record.entries_after(0), expected);
        assert_eq!(reload(&path).entries_after(0), expected);
        assert_eq!(record.entries_after(1), vec![(50, 150, 2)]);
    }

    #[test]
    fn an_announcement_inside_an_older_entry_splits_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 100)], 10).unwrap();
        record.announce(&[(40, 60)], 20).unwrap();
        let expected = vec![(0, 40, 1), (40, 60, 2), (60, 100, 1)];
        assert_eq!(record.entries_after(0), expected);
        assert_eq!(reload(&path).entries_after(0), expected);
    }

    #[test]
    fn one_announcement_lists_several_ranges_in_one_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        let before = line_count(&path);
        assert_eq!(record.announce(&[(0, 10), (20, 30)], 10).unwrap(), 1);
        assert_eq!(line_count(&path), before + 1);
        assert_eq!(
            reload(&path).entries_after(0),
            vec![(0, 10, 1), (20, 30, 1)]
        );
    }

    #[test]
    fn an_announcement_line_with_an_odd_number_of_positions_is_a_bad_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        append_raw(&path, &checksummed_line("announce 1 10 0 10 20"));
        append_raw(&path, &checksummed_line("high-water 2000"));
        assert!(matches!(load(&path), Err(RecordError::Unreadable(_))));
    }

    #[test]
    fn an_announcement_line_with_overlapping_ranges_is_a_bad_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        append_raw(&path, &checksummed_line("announce 1 10 0 10 5 20"));
        append_raw(&path, &checksummed_line("high-water 2000"));
        assert!(matches!(load(&path), Err(RecordError::Unreadable(_))));
    }

    #[test]
    fn neighbouring_ranges_with_the_same_number_merge() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        append_raw(&path, &checksummed_line("announce 1 10 0 10"));
        append_raw(&path, &checksummed_line("announce 1 10 10 20"));
        assert_eq!(reload(&path).entries_after(0), vec![(0, 20, 1)]);
    }

    #[test]
    fn a_torn_last_line_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 10)], 10).unwrap();
        append_raw(&path, "announce 2 20 10 2");
        let loaded = reload(&path);
        assert_eq!(loaded.entries_after(0), vec![(0, 10, 1)]);
        assert_eq!(loaded.highest_seq(), 1);
    }

    #[test]
    fn a_last_line_with_a_bad_checksum_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        append_raw(&path, "announce 1 10 0 10 0000000000000000\n");
        assert!(reload(&path).entries_after(0).is_empty());
    }

    #[test]
    fn a_bad_line_before_a_torn_last_line_makes_the_record_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        // One crashed append damages one line. Two damaged lines mean damage the record cannot
        // explain, so it is not trusted.
        append_raw(
            &path,
            "announce 1 10 0 10 0000000000000000\nannounce 2 20 10 2",
        );
        assert!(matches!(load(&path), Err(RecordError::Unreadable(_))));
    }

    #[test]
    fn an_append_after_a_torn_last_line_replaces_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        append_raw(&path, "announce 1 10 0 1");
        let mut record = reload(&path);
        record.announce(&[(0, 10)], 20).unwrap();
        let loaded = reload(&path);
        assert_eq!(loaded.entries_after(0), vec![(0, 10, 1)]);
    }

    #[test]
    fn a_damaged_middle_line_makes_the_record_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 10)], 10).unwrap();
        record.announce(&[(20, 30)], 20).unwrap();
        let content = fs::read_to_string(&path).unwrap();
        fs::write(
            &path,
            content.replacen("announce 1 10 0 10", "announce 1 10 0 11", 1),
        )
        .unwrap();
        assert!(matches!(load(&path), Err(RecordError::Unreadable(_))));
    }

    #[test]
    fn a_damaged_header_makes_the_record_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        let content = fs::read_to_string(&path).unwrap();
        fs::write(
            &path,
            content.replacen("dedupfs-overwrite-record 1", "something-else 1", 1),
        )
        .unwrap();
        assert!(matches!(load(&path), Err(RecordError::Unreadable(_))));
    }

    #[test]
    fn the_record_is_written_with_unix_line_endings_and_read_with_either() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 10)], 10).unwrap();
        let content = fs::read_to_string(&path).unwrap();
        assert!(!content.contains('\r'));
        fs::write(&path, content.replace('\n', "\r\n")).unwrap();
        let loaded = reload(&path);
        assert_eq!(loaded.id(), record.id());
        assert_eq!(loaded.entries_after(0), vec![(0, 10, 1)]);
    }

    #[test]
    fn the_highest_sequence_number_survives_when_every_range_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 10)], 0).unwrap();
        record.maintain(PERIOD_MILLIS + 1).unwrap();
        assert!(record.entries_after(0).is_empty());
        assert_eq!(reload(&path).announce(&[(0, 10)], 1).unwrap(), 2);
        // The same after a rewrite, which no longer holds the announcement of number 1. Dropping
        // a range up to the horizon lifts the highest number to at least the horizon, so the
        // horizon line alone carries it here; the `sequence` line is pinned below.
        let mut record = reload(&path);
        record.rewrite().unwrap();
        assert_eq!(reload(&path).highest_seq(), 2);
    }

    #[test]
    fn a_rewrite_keeps_a_highest_sequence_number_that_only_the_sequence_line_holds() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        create(&path, 1000).unwrap();
        append_raw(&path, &checksummed_line("sequence 7"));
        let mut record = reload(&path);
        assert_eq!(record.highest_seq(), 7);
        record.rewrite().unwrap();
        assert_eq!(reload(&path).highest_seq(), 7);
    }

    #[test]
    fn the_horizon_moves_by_age_and_keeps_newer_entries_exact() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 10)], 0).unwrap();
        record.announce(&[(20, 30)], PERIOD_MILLIS + 10).unwrap();
        let maintenance = record.maintain(PERIOD_MILLIS + 5).unwrap();
        assert!(!maintenance.horizon_raised_by_size);
        assert_eq!(record.horizon(), 1);
        assert_eq!(record.entries_after(0), vec![(20, 30, 2)]);
        let loaded = reload(&path);
        assert_eq!(loaded.horizon(), 1);
        assert_eq!(loaded.entries_after(0), vec![(20, 30, 2)]);
    }

    #[test]
    fn the_horizon_moves_by_size_and_reports_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.announce(&[(0, 10)], 1).unwrap();
        record.announce(&[(20, 30)], 2).unwrap();
        record.announce(&[(40, 50)], 3).unwrap();
        let maintenance = record.maintain_with_limit(3, 2).unwrap();
        assert!(maintenance.horizon_raised_by_size);
        assert_eq!(record.horizon(), 1);
        assert_eq!(record.entries_after(0), vec![(20, 30, 2), (40, 50, 3)]);
        assert_eq!(reload(&path).horizon(), 1);
    }

    #[test]
    fn the_high_water_mark_never_moves_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        record.raise_high_water(2000).unwrap();
        let lines = line_count(&path);
        record.raise_high_water(1500).unwrap();
        assert_eq!(line_count(&path), lines);
        assert_eq!(record.high_water(), 2000);
        assert_eq!(reload(&path).high_water(), 2000);
    }

    #[test]
    fn compaction_counts_the_ranges_of_a_line_not_the_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 100_000).unwrap();
        let gaps: Vec<(u64, u64)> = (0..600).map(|i| (i * 20, i * 20 + 10)).collect();
        // Five announcements of the same 600 gaps: 3000 ranges in the file, 600 of them live.
        for time in 1..=5 {
            record.announce(&gaps, time).unwrap();
        }
        assert_eq!(line_count(&path), 4 + 5);
        record.maintain(6).unwrap();
        // The header, sequence, horizon and high-water lines, and one line per live range.
        assert_eq!(line_count(&path), 4 + 600);
        assert_eq!(reload(&path).entries_after(4).len(), 600);
    }

    #[test]
    fn a_rewrite_keeps_every_live_entry_and_shrinks_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = record_path(dir.path());
        let mut record = create(&path, 1000).unwrap();
        for i in 0..1100 {
            record.announce(&[(0, 10)], i).unwrap();
        }
        record.announce(&[(20, 30), (40, 50)], 2000).unwrap();
        let mut record = reload(&path);
        record.maintain(2000).unwrap();
        // Header, sequence, horizon, high-water and one line per live range.
        assert_eq!(line_count(&path), 7);
        let loaded = reload(&path);
        assert_eq!(
            loaded.entries_after(0),
            vec![(0, 10, 1100), (20, 30, 1101), (40, 50, 1101)]
        );
        assert_eq!(loaded.highest_seq(), 1101);
        assert_eq!(loaded.id(), record.id());
        assert_eq!(loaded.high_water(), 1000);
    }
}
