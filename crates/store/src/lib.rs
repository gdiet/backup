//! A flat, position-addressed byte store (DESIGN-STORE-001/002 in
//! `docs/design/byte-store.md`): reads, writes, truncates, and on request flushes raw bytes at a
//! given position, with no knowledge of chunks, content identity, or deduplication - callers own
//! deciding what to write and which positions are free to write into.
//!
//! Backing files are fixed-size and named by a formula matching Scala's own store exactly (see
//! the design doc above), so an existing Scala repository's `data/` directory can be reused
//! unchanged.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

const FILE_SIZE: u64 = 100_000_000;

/// How many recently-used read file handles each thread keeps open - see
/// [`with_read_handle`]'s doc comment for why, and `docs/design/byte-store.md`'s
/// `DESIGN-STORE-004` for the measurement behind this. Not chosen from any specific
/// measurement itself, just a modest cap against unbounded file-descriptor growth.
const READ_HANDLE_CACHE_CAPACITY: usize = 8;

thread_local! {
    // One small LRU per OS thread, not one shared cache - avoids a lock/contention point on
    // what would otherwise be a fully lock-free read path. Keyed by absolute path, so this
    // stays correct even if a single thread uses more than one ByteStore. Most-recently-used
    // at the front; a linear scan to find/evict is fine at this small a capacity.
    static READ_HANDLES: RefCell<VecDeque<(PathBuf, File)>> = const { RefCell::new(VecDeque::new()) };
}

/// Runs `f` with a read handle for `path`, reusing a cached one for this thread if there is
/// one, opening (and caching) a fresh one otherwise. Returns `Ok(None)` if `path` does not
/// exist - a normal, expected condition for [`ByteStore::read`]'s callers, not an error to
/// propagate as one.
///
/// Every successfully opened handle is cached after use regardless of what `f` returned - `f`
/// always seeks to an absolute position before reading, so a handle's cursor position never
/// carries meaning across calls, and a transient read error does not mean the handle itself is
/// broken. A write through a *different* handle to the same file is always immediately visible
/// here, cached or not - ordinary same-file-different-handle behavior, not something this cache
/// has to do anything special for.
///
/// A file removed by [`ByteStore::truncate_to`] is a different case: on a system where deleting
/// a file does not invalidate handles already open to it (true of the platforms this project
/// targets), a handle cached here before that removal would go on reading the old content
/// instead of correctly reporting it missing, for as long as it stays cached. Not addressed
/// here, on the assumption that nothing calls `truncate_to` for a range a concurrent read could
/// still legitimately want; enforcing that is a caller/allocator concern (DESIGN-STORE-003 in
/// `docs/design/byte-store.md`), not this cache's.
fn with_read_handle<T>(
    path: &Path,
    f: impl FnOnce(&mut File) -> io::Result<T>,
) -> io::Result<Option<T>> {
    let cached = READ_HANDLES.with(|cache| {
        let mut cache = cache.borrow_mut();
        cache
            .iter()
            .position(|(p, _)| p == path)
            .map(|i| cache.remove(i).expect("just found via position").1)
    });

    let mut file = match cached {
        Some(file) => file,
        None => match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        },
    };

    let result = f(&mut file);

    READ_HANDLES.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= READ_HANDLE_CACHE_CAPACITY {
            cache.pop_back();
        }
        cache.push_front((path.to_path_buf(), file));
    });

    result.map(Some)
}

/// Whether a [`ByteStore::read`] call's full requested range was backed by real on-disk data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadIntegrity {
    /// The full requested range was read from real data.
    Complete,
    /// The requested range touched one or more missing or too-short backing files, zero-filled
    /// in the output buffer instead - each affected file's path, relative to the store's own
    /// data directory, once per file touched (not deduplicated: a range spanning the same file
    /// twice is not possible, since each read only ever crosses a given file once).
    Incomplete { missing_or_short: Vec<PathBuf> },
}

/// How many data files with unflushed writes the store tracks before a write into a further file
/// flushes the least recently written one (DESIGN-STORE-008 in `docs/design/byte-store.md`).
const DIRTY_FILE_CAPACITY: usize = 5;

const LIST_LOCK: &str = "the list lock is only poisoned if a thread panicked while holding it, \
                         and no code holding it can panic";
const FLUSH_LOCK: &str = "the flush lock is only poisoned if a thread panicked while holding it, \
                          and no code holding it can panic";

/// The first flush failure, kept so that every later [`ByteStore::sync`] fails as well.
/// [`io::Error`] is not `Clone`, so its kind and message are kept instead.
struct FlushFailure {
    kind: io::ErrorKind,
    message: String,
}

/// A data file with unflushed writes and the open handles these writes went through
/// (DESIGN-STORE-010 in `docs/design/byte-store.md`).
struct DirtyFile {
    path: PathBuf,
    /// Usually one. A second one is added if a [`ByteStore::sync`] took the file off the list
    /// during a write, and another write opened the file again before the first one finished.
    handles: Vec<Arc<File>>,
}

impl DirtyFile {
    fn new(path: &Path, file: &Arc<File>) -> Self {
        Self {
            path: path.to_path_buf(),
            handles: vec![Arc::clone(file)],
        }
    }
}

type FlushFileFn = Box<dyn Fn(&Path, &File) -> io::Result<()> + Send + Sync>;
type FlushDirFn = Box<dyn Fn(&Path) -> io::Result<()> + Send + Sync>;

/// See the module documentation.
pub struct ByteStore {
    data_dir: PathBuf,
    read_only: bool,
    /// The list lock: data files with unflushed writes, the most recently written first. Held
    /// only for short list operations, never during a flush.
    dirty: Mutex<VecDeque<DirtyFile>>,
    /// The flush lock, held by everyone who flushes, from before a file leaves `dirty` until its
    /// flush has finished. Always taken before the list lock, never while holding it.
    flush_state: Mutex<Option<FlushFailure>>,
    flush_file: FlushFileFn,
    flush_dir: FlushDirFn,
    /// The answer of [`ByteStore::can_flush_directories`], once it is known.
    dir_flush_possible: OnceLock<bool>,
}

impl ByteStore {
    /// The parent of `data_dir` must already exist. [`ByteStore::write`] creates `data_dir`
    /// itself if it is missing. When `read_only` is `true`, [`ByteStore::write`] and
    /// [`ByteStore::truncate_to`] both fail with [`io::ErrorKind::PermissionDenied`] rather than
    /// touching anything on disk.
    pub fn new(data_dir: impl AsRef<Path>, read_only: bool) -> Self {
        // `sync_data` suffices, because it also flushes a changed file length.
        Self::with_flush_fn(data_dir, read_only, Box::new(|_, file| file.sync_data()))
    }

    /// Like [`ByteStore::new`], with `flush_file` in place of the real flush of a data file.
    fn with_flush_fn(data_dir: impl AsRef<Path>, read_only: bool, flush_file: FlushFileFn) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            read_only,
            dirty: Mutex::new(VecDeque::with_capacity(DIRTY_FILE_CAPACITY)),
            flush_state: Mutex::new(None),
            flush_file,
            flush_dir: Box::new(sync_dir),
            dir_flush_possible: OnceLock::new(),
        }
    }

    /// Writes `data` starting at `position`, creating backing files/directories as needed.
    ///
    /// Every backing file or directory this call creates has its parent directory flushed to
    /// the storage device before the call returns, unless the file system cannot do that (see
    /// [`ByteStore::can_flush_directories`]). The written bytes become durable through
    /// [`ByteStore::sync`]. A write into a data file that would make more than 5 files with
    /// unflushed writes first flushes the least recently written one, and a failure of that
    /// flush is the error of this call.
    ///
    /// A data file stays open from its first write until it is flushed.
    pub fn write(&self, position: u64, mut data: &[u8]) -> io::Result<()> {
        if self.read_only {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "store is read-only",
            ));
        }
        let mut position = position;
        while !data.is_empty() {
            let (path, _, offset_in_file, room) = self.locate(position);
            let n = (data.len() as u64).min(room) as usize;
            let file = self.write_handle(&path)?;
            write_all_at(&file, &data[..n], offset_in_file)?;
            // A `sync` may have taken the file off the list while the write was still running. The
            // next `sync` has to cover this write, so the file is listed again.
            self.list_handle(&path, &file)?;
            data = &data[n..];
            position += n as u64;
        }
        Ok(())
    }

    /// Opens the backing file at `path` (`<data>/<dir1>/<dir2>/<file-start>`, as returned by
    /// [`ByteStore::locate`]) for writing, creating it and its directories if missing.
    /// Every entry this call creates has its parent directory flushed (DESIGN-STORE-007 in
    /// `docs/design/byte-store.md`).
    fn open_for_write(&self, path: &Path) -> io::Result<File> {
        // Fast path (DESIGN-STORE-005): once a file exists, opening it takes only this one call. A
        // NotFound does not tell whether the file or one of its directories is what is missing.
        match OpenOptions::new().write(true).open(path) {
            Ok(file) => return Ok(file),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        // Most new files go into a dir2 that already exists, so try the file alone first.
        let created = match create_new_file(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.create_parent_dirs(path)?;
                create_new_file(path)
            }
            other => other,
        };
        match created {
            Ok(file) => {
                self.flush_new_entry(parent_of(path))?;
                Ok(file)
            }
            // Another write call created the file since the fast path above. That call flushes
            // the parent directory, so there is nothing left to flush here.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                OpenOptions::new().write(true).open(path)
            }
            Err(e) => Err(e),
        }
    }

    /// Creates the data directory, `dir1`, and `dir2` above the backing file at `path` where
    /// missing, one level at a time, and flushes the parent of each level this call actually
    /// created.
    fn create_parent_dirs(&self, path: &Path) -> io::Result<()> {
        let dir2 = parent_of(path);
        let dir1 = parent_of(dir2);
        let data_dir = parent_of(dir1);
        for dir in [data_dir, dir1, dir2] {
            match fs::create_dir(dir) {
                Ok(()) => self.flush_new_entry(parent_of(dir))?,
                // It already exists. If a concurrent write call created it, that call flushes the
                // parent directory.
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Flushes `dir` after a new entry was created in it. Succeeds without a flush if the file
    /// system cannot flush directories at all.
    fn flush_new_entry(&self, dir: &Path) -> io::Result<()> {
        match (self.flush_dir)(dir) {
            Err(err) if is_not_possible(&err) && !self.can_flush_directories() => Ok(()),
            result => result,
        }
    }

    /// Whether the file system can flush directories, tested once per store on the parent of the
    /// data directory. Where it cannot, for example on a Windows network share,
    /// [`ByteStore::write`] works without these flushes. A power loss can then remove whole data
    /// files, including files that were passed to [`ByteStore::sync`].
    pub fn can_flush_directories(&self) -> bool {
        // Any other failure does not answer the question. The next flush meets and reports it.
        *self.dir_flush_possible.get_or_init(|| {
            !matches!((self.flush_dir)(parent_of(&self.data_dir)), Err(err) if is_not_possible(&err))
        })
    }

    /// Makes every [`ByteStore::write`] call that returned before this call durable
    /// (DESIGN-STORE-008 in `docs/design/byte-store.md`). Fails if any flush of this store has
    /// failed, now or earlier: a failed flush is never retried, because on Linux a failed `fsync`
    /// can drop the dirty pages, so a retry may report success for data that is lost.
    pub fn sync(&self) -> io::Result<()> {
        let mut flush_state = self.flush_state.lock().expect(FLUSH_LOCK);
        // One statement, so that the list guard is dropped here, before any flush.
        let files = std::mem::take(&mut *self.dirty.lock().expect(LIST_LOCK));
        for file in files {
            self.flush_and_close(file, &mut flush_state)?;
        }
        match &*flush_state {
            Some(failure) => Err(io::Error::new(
                failure.kind,
                format!("an earlier flush failed: {}", failure.message),
            )),
            None => Ok(()),
        }
    }

    /// The open write handle for `path`. Opens the file if none is listed, and lists the new
    /// handle, so that other threads use it as well.
    fn write_handle(&self, path: &Path) -> io::Result<Arc<File>> {
        if let Some(file) = self.listed_handle(path) {
            return Ok(file);
        }
        let opened = Arc::new(self.open_for_write(path)?);
        // Another thread may have opened and listed the file in the meantime.
        if let Some(file) = self.listed_handle(path) {
            return Ok(file);
        }
        self.list_handle(path, &opened)?;
        Ok(opened)
    }

    fn listed_handle(&self, path: &Path) -> Option<Arc<File>> {
        let dirty = self.dirty.lock().expect(LIST_LOCK);
        let listed = dirty.iter().find(|listed| listed.path == path)?;
        listed.handles.first().map(Arc::clone)
    }

    /// Makes `path` the most recently written file and makes sure that `file`, an open handle for
    /// it, is listed. If the list is full, flushes and closes the least recently written file.
    fn list_handle(&self, path: &Path, file: &Arc<File>) -> io::Result<()> {
        {
            let mut dirty = self.dirty.lock().expect(LIST_LOCK);
            if move_to_front(&mut dirty, path, file) {
                return Ok(());
            }
            if dirty.len() < DIRTY_FILE_CAPACITY {
                dirty.push_front(DirtyFile::new(path, file));
                return Ok(());
            }
        }
        // The list guard is dropped at the end of the block above. The flush lock is always
        // taken first, so taking it while holding the list lock could deadlock with `sync`.
        let mut flush_state = self.flush_state.lock().expect(FLUSH_LOCK);
        let evicted = {
            let mut dirty = self.dirty.lock().expect(LIST_LOCK);
            // Check again: a `sync` or another eviction may have changed the list while this
            // thread waited for the flush lock.
            if move_to_front(&mut dirty, path, file) {
                None
            } else {
                let evicted = if dirty.len() >= DIRTY_FILE_CAPACITY {
                    dirty.pop_back()
                } else {
                    None
                };
                dirty.push_front(DirtyFile::new(path, file));
                evicted
            }
        };
        match evicted {
            Some(file) => self.flush_and_close(file, &mut flush_state),
            None => Ok(()),
        }
    }

    /// Flushes `file` through each of its handles and drops them. A handle that a running write
    /// still uses is closed when that write has finished. The caller holds the flush lock, whose
    /// content `flush_state` is. Records the first failure there.
    fn flush_and_close(
        &self,
        file: DirtyFile,
        flush_state: &mut Option<FlushFailure>,
    ) -> io::Result<()> {
        let DirtyFile { path, handles } = file;
        for handle in &handles {
            (self.flush_file)(&path, handle).map_err(|err| {
                let message = format!("flushing {}: {err}", path.display());
                if flush_state.is_none() {
                    *flush_state = Some(FlushFailure {
                        kind: err.kind(),
                        message: message.clone(),
                    });
                }
                io::Error::new(err.kind(), message)
            })?;
        }
        Ok(())
    }

    /// Reads `buf.len()` bytes starting at `position`. A missing or too-short backing file is
    /// zero-filled in `buf` rather than failing the call - see [`ReadIntegrity`].
    pub fn read(&self, position: u64, buf: &mut [u8]) -> io::Result<ReadIntegrity> {
        buf.fill(0);
        let mut position = position;
        let mut buf_offset = 0usize;
        let mut missing_or_short = Vec::new();
        while buf_offset < buf.len() {
            let (path, relative_path, offset_in_file, room) = self.locate(position);
            let n = ((buf.len() - buf_offset) as u64).min(room) as usize;
            let target = &mut buf[buf_offset..buf_offset + n];
            let read = with_read_handle(&path, |file| {
                file.seek(SeekFrom::Start(offset_in_file))?;
                read_fully(file, target)
            })
            .map_err(|err| name_file(&relative_path, err))?;
            match read {
                Some(read) if read < n => missing_or_short.push(relative_path),
                Some(_) => {}
                None => missing_or_short.push(relative_path),
            }
            position += n as u64;
            buf_offset += n;
        }
        Ok(if missing_or_short.is_empty() {
            ReadIntegrity::Complete
        } else {
            ReadIntegrity::Incomplete { missing_or_short }
        })
    }

    /// The backing files of the range from `start` to `stop` that are missing, or too short to hold
    /// their part of it, relative to the store's own data directory. Compares only file lengths and
    /// reads no data.
    pub fn missing_or_short(&self, start: u64, stop: u64) -> io::Result<Vec<PathBuf>> {
        let mut position = start;
        let mut missing_or_short = Vec::new();
        while position < stop {
            let (path, relative_path, offset_in_file, room) = self.locate(position);
            let n = (stop - position).min(room);
            let len = match fs::metadata(&path) {
                Ok(metadata) if metadata.is_file() => metadata.len(),
                Ok(_) => 0,
                Err(err) if err.kind() == io::ErrorKind::NotFound => 0,
                Err(err) => return Err(name_file(&relative_path, err)),
            };
            if len < offset_in_file + n {
                missing_or_short.push(relative_path);
            }
            position += n;
        }
        Ok(missing_or_short)
    }

    /// Fails if the data directory does not exist, cannot be listed, or is empty, as the mount point
    /// of a device that is not mounted. [`ByteStore::read`] does not tell a missing store from
    /// missing data. Call this only if data was stored before.
    pub fn ensure_available(&self) -> io::Result<()> {
        match fs::read_dir(&self.data_dir)?.next() {
            Some(entry) => entry.map(|_| ()),
            None => Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "{} is empty. If its device is not mounted, mount it first. Otherwise all \
                     stored data is lost",
                    self.data_dir.display()
                ),
            )),
        }
    }

    /// Shrinks the store so no byte at or beyond `len` remains: deletes files entirely past
    /// `len`, truncates the one file straddling it, and removes any directory this empties.
    ///
    /// Never scans for what currently exists to decide what to remove - the numbering scheme
    /// itself (DESIGN-STORE-001 in `docs/design/byte-store.md`) already says which file, and
    /// which `dir1`/`dir2` directory, `len` falls into, and anything numbered higher is beyond
    /// `len` by construction, regardless of whether it happens to exist. No assumption about
    /// gaps in what actually exists is needed as a result: a `dir1`/`dir2` numbered higher than
    /// the boundary is removed whole (`remove_dir_all`) whatever it does or does not contain,
    /// and only the straddling file's own `dir1`/`dir2` is ever actually listed, to find sibling
    /// files/directories above the boundary within it.
    ///
    /// First calls [`ByteStore::sync`], which closes all write handles, so that a later write does
    /// not go into a removed file. Fails if that fails.
    pub fn truncate_to(&self, len: u64) -> io::Result<()> {
        if self.read_only {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "store is read-only",
            ));
        }
        self.sync()?;
        if !self.data_dir.is_dir() {
            return Ok(());
        }

        let straddling_start = (len / FILE_SIZE) * FILE_SIZE;
        let straddling_index = straddling_start / FILE_SIZE;
        let straddling_dir2 = straddling_index % 100;
        let straddling_dir1 = straddling_index / 100;
        let (straddling_path, ..) = self.locate(straddling_start);

        if straddling_path.exists() {
            if len > straddling_start {
                OpenOptions::new()
                    .write(true)
                    .open(&straddling_path)?
                    .set_len(len - straddling_start)?;
            } else {
                fs::remove_file(&straddling_path)?;
            }
        }

        // Any other file in the straddling file's own dir2 is either below the boundary
        // (untouched) or strictly beyond it (its own position says so directly) - delete.
        let dir2_path = self
            .data_dir
            .join(format!("{straddling_dir1:02}"))
            .join(format!("{straddling_dir2:02}"));
        if dir2_path.is_dir() {
            for path in dir_entries(&dir2_path)? {
                if numeric_name(&path).is_some_and(|start| start > straddling_start) {
                    fs::remove_file(&path)?;
                }
            }
            remove_if_empty(&dir2_path)?;
        }

        // Any dir2 numbered higher than the straddling one, within the same dir1, is entirely
        // beyond len by construction - remove it whole, not file by file.
        let dir1_path = self.data_dir.join(format!("{straddling_dir1:02}"));
        if dir1_path.is_dir() {
            for path in dir_entries(&dir1_path)? {
                if numeric_name(&path).is_some_and(|n| n > straddling_dir2) {
                    fs::remove_dir_all(&path)?;
                }
            }
            remove_if_empty(&dir1_path)?;
        }

        // Same reasoning one level up: any dir1 numbered higher than the straddling one.
        for path in dir_entries(&self.data_dir)? {
            if numeric_name(&path).is_some_and(|n| n > straddling_dir1) {
                fs::remove_dir_all(&path)?;
            }
        }

        Ok(())
    }

    /// Returns the backing file's absolute path, its path relative to the store's own data
    /// directory, the write/read offset within it, and how many more bytes fit before the next
    /// file starts.
    fn locate(&self, position: u64) -> (PathBuf, PathBuf, u64, u64) {
        let file_start = (position / FILE_SIZE) * FILE_SIZE;
        let offset_in_file = position - file_start;
        let room = FILE_SIZE - offset_in_file;
        let dir1 = file_start / FILE_SIZE / 100 / 100;
        let dir2 = (file_start / FILE_SIZE / 100) % 100;
        let relative_path = PathBuf::from(format!("{dir1:02}"))
            .join(format!("{dir2:02}"))
            .join(format!("{file_start:010}"));
        let path = self.data_dir.join(&relative_path);
        (path, relative_path, offset_in_file, room)
    }
}

/// Adds the data file to the message of `err`. A file that another process has locked on Windows
/// gets the kind [`io::ErrorKind::ResourceBusy`], because the standard library has none for it.
fn name_file(relative_path: &Path, err: io::Error) -> io::Error {
    // ERROR_SHARING_VIOLATION and ERROR_LOCK_VIOLATION.
    let locked = cfg!(windows) && matches!(err.raw_os_error(), Some(32 | 33));
    let kind = if locked {
        io::ErrorKind::ResourceBusy
    } else {
        err.kind()
    };
    io::Error::new(kind, format!("{}: {err}", relative_path.display()))
}

/// If `path` is listed in `dirty`, moves it to the front, adds `file` to its handles if it is not
/// among them, and returns `true`.
fn move_to_front(dirty: &mut VecDeque<DirtyFile>, path: &Path, file: &Arc<File>) -> bool {
    match dirty.iter().position(|listed| listed.path == path) {
        Some(index) => {
            let mut listed = dirty
                .remove(index)
                .expect("index was just found by position");
            if !listed.handles.iter().any(|h| Arc::ptr_eq(h, file)) {
                listed.handles.push(Arc::clone(file));
            }
            dirty.push_front(listed);
            true
        }
        None => false,
    }
}

/// Writes all of `data` at `offset`. Threads that share `file` do not affect each other, because
/// the position is part of each write and the file cursor is not used.
#[cfg(unix)]
fn write_all_at(file: &File, data: &[u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, data, offset)
}

/// Writes all of `data` at `offset`. Threads that share `file` do not affect each other, because
/// the position is part of each write and the file cursor is not used.
#[cfg(windows)]
fn write_all_at(file: &File, mut data: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        match file.seek_write(data, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                data = &data[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn create_new_file(path: &Path) -> io::Result<File> {
    OpenOptions::new().write(true).create_new(true).open(path)
}

/// The parent directory of `path`, which is a backing file, a `dir1`/`dir2` directory, or the
/// data directory. Only the data directory can have an empty parent (a bare relative path such
/// as `data`), which means the current directory.
fn parent_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        // A file system root holds its own entries.
        None => path,
    }
}

/// Flushes the directory `dir` to the storage device, which makes entries recently created in
/// it durable.
#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// Flushes the directory `dir` to the storage device, which makes entries recently created in
/// it durable.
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

/// Whether `err` says that a directory cannot be flushed at all, as opposed to a flush that was
/// tried and failed.
fn is_not_possible(err: &io::Error) -> bool {
    // ERROR_INVALID_FUNCTION and ERROR_NOT_SUPPORTED, which have no `ErrorKind` of their own.
    #[cfg(windows)]
    if matches!(err.raw_os_error(), Some(1 | 50)) {
        return true;
    }
    matches!(
        err.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput | io::ErrorKind::Unsupported
    )
}

fn dir_entries(dir: &Path) -> io::Result<Vec<PathBuf>> {
    Ok(fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .collect())
}

/// Parses a path's final component (a `dir1`/`dir2` two-digit index or a ten-digit file start
/// position - both are just decimal numbers) as a plain integer.
fn numeric_name(path: &Path) -> Option<u64> {
    path.file_name()?.to_str()?.parse().ok()
}

fn remove_if_empty(dir: &Path) -> io::Result<()> {
    if fs::read_dir(dir)?.next().is_none() {
        fs::remove_dir(dir)?;
    }
    Ok(())
}

/// Reads until `buf` is full or the file is exhausted, returning how many bytes were actually
/// read - unlike a bare `Read::read`, which may return fewer bytes than requested even before
/// EOF.
fn read_fully(file: &mut File, buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match file.read(&mut buf[total..])? {
            0 => break,
            n => total += n,
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, ByteStore) {
        let dir = tempfile::tempdir().expect("tempdir creation cannot fail here");
        let store = ByteStore::new(dir.path(), false);
        (dir, store)
    }

    #[test]
    fn write_then_read_back_exact_bytes() {
        let (_dir, store) = store();
        store.write(1000, b"hello world").unwrap();
        let mut buf = [0u8; 11];
        let integrity = store.read(1000, &mut buf).unwrap();
        assert_eq!(integrity, ReadIntegrity::Complete);
        assert_eq!(&buf, b"hello world");
    }

    #[test]
    fn write_and_read_span_a_file_boundary() {
        let (_dir, store) = store();
        let position = FILE_SIZE - 5;
        let data = b"0123456789";
        store.write(position, data).unwrap();
        let mut buf = [0u8; 10];
        let integrity = store.read(position, &mut buf).unwrap();
        assert_eq!(integrity, ReadIntegrity::Complete);
        assert_eq!(&buf, data);
    }

    #[test]
    fn read_never_written_position_is_zero_filled_and_reported_incomplete() {
        let (_dir, store) = store();
        let mut buf = [0xFFu8; 20];
        let integrity = store.read(5_000_000_000, &mut buf).unwrap();
        assert_eq!(
            integrity,
            ReadIntegrity::Incomplete {
                missing_or_short: vec![PathBuf::from("00").join("00").join("5000000000")]
            }
        );
        assert_eq!(&buf, &[0u8; 20]);
    }

    #[test]
    fn read_past_a_short_file_reports_its_relative_path() {
        let (_dir, store) = store();
        store.write(0, b"short").unwrap();
        let mut buf = [0xFFu8; 10];
        let integrity = store.read(0, &mut buf).unwrap();
        assert_eq!(
            integrity,
            ReadIntegrity::Incomplete {
                missing_or_short: vec![PathBuf::from("00").join("00").join("0000000000")]
            }
        );
        assert_eq!(&buf[..5], b"short");
        assert_eq!(&buf[5..], &[0u8; 5]);
    }

    #[test]
    fn read_spanning_two_missing_files_reports_both_relative_paths() {
        let (_dir, store) = store();
        let mut buf = [0u8; 10];
        let integrity = store.read(FILE_SIZE - 5, &mut buf).unwrap();
        assert_eq!(
            integrity,
            ReadIntegrity::Incomplete {
                missing_or_short: vec![
                    PathBuf::from("00").join("00").join("0000000000"),
                    PathBuf::from("00").join("00").join("0100000000"),
                ]
            }
        );
    }

    #[test]
    fn an_extent_across_two_data_files_names_the_missing_one() {
        let (_dir, store) = store();
        store.write(FILE_SIZE - 5, &[1; 5]).unwrap();
        let second = PathBuf::from("00").join("00").join("0100000000");
        assert_eq!(
            store.missing_or_short(FILE_SIZE - 5, FILE_SIZE).unwrap(),
            Vec::<PathBuf>::new()
        );
        assert_eq!(
            store
                .missing_or_short(FILE_SIZE - 5, FILE_SIZE + 5)
                .unwrap(),
            vec![second]
        );
    }

    #[test]
    fn a_cut_off_file_is_short() {
        let (_dir, store) = store();
        store.write(0, &[1; 10]).unwrap();
        let first = PathBuf::from("00").join("00").join("0000000000");
        assert!(store.missing_or_short(5, 10).unwrap().is_empty());
        assert_eq!(store.missing_or_short(5, 11).unwrap(), vec![first]);
    }

    #[test]
    fn a_missing_data_directory_is_not_available() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let store = ByteStore::new(&data, true);
        assert!(store.ensure_available().is_err());
        fs::create_dir(&data).unwrap();
        let err = store.ensure_available().unwrap_err();
        assert!(err.to_string().contains("empty"), "{err}");
        ByteStore::new(&data, false).write(0, b"x").unwrap();
        assert!(store.ensure_available().is_ok());
    }

    #[test]
    #[cfg(unix)]
    fn a_read_error_names_the_data_file() {
        let (dir, store) = store();
        fs::create_dir_all(dir.path().join("00/00/0000000000")).unwrap();
        let err = store.read(0, &mut [0; 1]).unwrap_err();
        assert!(err.to_string().contains("0000000000"), "{err}");
        assert_eq!(err.kind(), io::ErrorKind::IsADirectory);
    }

    #[test]
    fn locate_matches_scalas_formula() {
        let (_dir, store) = store();
        let (path, relative_path, offset, room) =
            store.locate(FILE_SIZE * 100 * 3 + FILE_SIZE * 7 + 42);
        assert_eq!(
            path,
            store.data_dir.join("00").join("03").join("30700000000")
        );
        assert_eq!(
            relative_path,
            PathBuf::from("00").join("03").join("30700000000")
        );
        assert_eq!(offset, 42);
        assert_eq!(room, FILE_SIZE - 42);
    }

    #[test]
    fn truncate_to_deletes_files_entirely_past_len_and_shrinks_the_straddling_one() {
        let (_dir, store) = store();
        store.write(0, b"first file").unwrap();
        store.write(FILE_SIZE, b"second file").unwrap();
        store.truncate_to(5).unwrap();

        let mut buf = [0u8; 5];
        assert_eq!(store.read(0, &mut buf).unwrap(), ReadIntegrity::Complete);
        assert_eq!(&buf, b"first");

        let mut buf = [0u8; 11];
        assert_eq!(
            store.read(FILE_SIZE, &mut buf).unwrap(),
            ReadIntegrity::Incomplete {
                missing_or_short: vec![PathBuf::from("00").join("00").join("0100000000")]
            }
        );
    }

    #[test]
    fn truncate_to_removes_directories_left_empty() {
        let (dir, store) = store();
        // Contiguous, no gap - truncate_to relies on that, see its own doc comment.
        store.write(0, b"x").unwrap();
        store.write(FILE_SIZE, b"x").unwrap();
        store.truncate_to(0).unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn read_only_store_refuses_write_and_truncate() {
        let dir = tempfile::tempdir().unwrap();
        let store = ByteStore::new(dir.path(), true);

        let write_err = store.write(0, b"x").unwrap_err();
        assert_eq!(write_err.kind(), io::ErrorKind::PermissionDenied);

        let truncate_err = store.truncate_to(0).unwrap_err();
        assert_eq!(truncate_err.kind(), io::ErrorKind::PermissionDenied);
    }

    #[test]
    fn read_only_store_still_allows_reading() {
        let (dir, rw_store) = store();
        rw_store.write(0, b"hello").unwrap();

        let ro_store = ByteStore::new(dir.path(), true);
        let mut buf = [0u8; 5];
        assert_eq!(ro_store.read(0, &mut buf).unwrap(), ReadIntegrity::Complete);
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn truncate_to_removes_everything_past_len_even_across_a_gap() {
        let (_dir, store) = store();
        // A gap: nothing at position 0, something further out. truncate_to never scans for
        // what exists, so this is not a problem for it - the file's own position already says
        // it is beyond len, regardless of what else does or does not exist.
        store.write(FILE_SIZE * 3, b"x").unwrap();
        store.truncate_to(0).unwrap();
        let mut buf = [0u8; 1];
        assert!(matches!(
            store.read(FILE_SIZE * 3, &mut buf).unwrap(),
            ReadIntegrity::Incomplete { .. }
        ));
    }

    #[test]
    fn truncate_to_removes_a_whole_dir1_beyond_the_straddling_one() {
        let (dir, store) = store();
        // dir1 boundary is every 100 * 100 files (1 TB) - well beyond what's practical to write
        // a real file for in a test, so this only ever creates the directory, not FILE_SIZE
        // bytes of content: writing 1 byte still forces the file (and its dir1/dir2) to exist.
        store.write(FILE_SIZE * 100 * 100, b"x").unwrap();
        store.truncate_to(0).unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_write_after_a_cached_read_is_visible_on_the_next_read() {
        let (_dir, store) = store();
        store.write(0, b"before").unwrap();
        let mut buf = [0u8; 6];
        assert_eq!(store.read(0, &mut buf).unwrap(), ReadIntegrity::Complete);
        assert_eq!(&buf, b"before");

        store.write(0, b"after!").unwrap();
        let mut buf = [0u8; 6];
        assert_eq!(store.read(0, &mut buf).unwrap(), ReadIntegrity::Complete);
        assert_eq!(&buf, b"after!");
    }

    #[test]
    fn a_write_into_a_fresh_store_creates_the_directories_and_the_file() {
        let (dir, store) = store();
        store.write(7, b"fresh").unwrap();
        assert!(
            dir.path()
                .join("00")
                .join("00")
                .join("0000000000")
                .is_file()
        );
        let mut buf = [0u8; 5];
        assert_eq!(store.read(7, &mut buf).unwrap(), ReadIntegrity::Complete);
        assert_eq!(&buf, b"fresh");
    }

    #[test]
    fn a_write_creates_a_missing_data_directory() {
        let dir = tempfile::tempdir().unwrap();
        let store = ByteStore::new(dir.path().join("data"), false);
        store.write(0, b"x").unwrap();
        let mut buf = [0u8; 1];
        assert_eq!(store.read(0, &mut buf).unwrap(), ReadIntegrity::Complete);
        assert_eq!(&buf, b"x");
    }

    #[test]
    fn the_parent_of_a_bare_relative_data_directory_is_the_current_directory() {
        assert_eq!(parent_of(Path::new("data")), Path::new("."));
        assert_eq!(
            parent_of(Path::new("data").join("00").as_path()),
            Path::new("data")
        );
    }

    #[test]
    fn writes_crossing_into_a_new_dir2_and_a_new_dir1_create_them() {
        let (dir, store) = store();
        // The last file of dir1 00 / dir2 00 into the first file of dir2 01.
        let into_new_dir2 = FILE_SIZE * 100 - 3;
        store.write(into_new_dir2, b"abcdef").unwrap();
        // The last file of dir1 00 into the first file of dir1 01.
        let into_new_dir1 = FILE_SIZE * 100 * 100 - 3;
        store.write(into_new_dir1, b"ghijkl").unwrap();

        assert!(
            dir.path()
                .join("00")
                .join("01")
                .join("10000000000")
                .is_file()
        );
        assert!(
            dir.path()
                .join("01")
                .join("00")
                .join("1000000000000")
                .is_file()
        );
        for (position, expected) in [(into_new_dir2, b"abcdef"), (into_new_dir1, b"ghijkl")] {
            let mut buf = [0u8; 6];
            assert_eq!(
                store.read(position, &mut buf).unwrap(),
                ReadIntegrity::Complete
            );
            assert_eq!(&buf, expected);
        }
    }

    #[test]
    fn concurrent_writes_into_the_same_new_file_and_directories_all_succeed() {
        const THREADS: u64 = 8;
        const PIECE: u64 = 1000;
        const ROUNDS: u64 = 20;
        let (_dir, store) = store();
        for round in 0..ROUNDS {
            // A new dir1 per round, so every round races on creating dir1, dir2, and the file.
            let base = round * FILE_SIZE * 100 * 100;
            let barrier = std::sync::Barrier::new(THREADS as usize);
            std::thread::scope(|scope| {
                for t in 0..THREADS {
                    let (store, barrier) = (&store, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        store
                            .write(base + t * PIECE, &[t as u8 + 1; PIECE as usize])
                            .unwrap();
                    });
                }
            });
            let mut buf = vec![0u8; (THREADS * PIECE) as usize];
            assert_eq!(store.read(base, &mut buf).unwrap(), ReadIntegrity::Complete);
            for t in 0..THREADS {
                let piece = &buf[(t * PIECE) as usize..((t + 1) * PIECE) as usize];
                assert!(
                    piece.iter().all(|&b| b == t as u8 + 1),
                    "round {round}, thread {t}"
                );
            }
        }
    }

    // Whether the flush makes an entry durable cannot be observed without cutting the power.
    // This only checks that the platform-specific way of opening and flushing a directory works.
    #[test]
    fn sync_dir_succeeds_on_a_directory() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("new")).unwrap();
        sync_dir(dir.path()).unwrap();
    }

    fn store_with_dir_flush(
        flush_dir: impl Fn(&Path) -> io::Result<()> + Send + Sync + 'static,
    ) -> (tempfile::TempDir, ByteStore) {
        let (dir, mut store) = store();
        store.flush_dir = Box::new(flush_dir);
        (dir, store)
    }

    #[test]
    fn a_file_system_that_cannot_flush_directories_still_takes_writes() {
        let (_dir, store) = store_with_dir_flush(|_| Err(io::ErrorKind::Unsupported.into()));
        assert!(!store.can_flush_directories());
        store.write(0, b"data").unwrap();
        store.sync().unwrap();
        let mut buf = [0u8; 4];
        store.read(0, &mut buf).unwrap();
        assert_eq!(&buf, b"data");
    }

    #[test]
    fn a_failed_directory_flush_is_an_error() {
        let (_dir, store) = store_with_dir_flush(|_| Err(io::Error::other("the device failed")));
        assert!(store.can_flush_directories());
        store.write(0, b"data").unwrap_err();
    }

    #[test]
    fn a_single_directory_that_refuses_a_flush_is_an_error() {
        let refused = PathBuf::from("00");
        let (_dir, store) = store_with_dir_flush(move |dir| {
            if dir.ends_with(&refused) {
                Err(io::ErrorKind::PermissionDenied.into())
            } else {
                Ok(())
            }
        });
        assert!(store.can_flush_directories());
        store.write(0, b"data").unwrap_err();
    }

    #[test]
    fn reading_more_distinct_files_than_the_cache_capacity_still_returns_correct_data() {
        let (_dir, store) = store();
        let file_count = READ_HANDLE_CACHE_CAPACITY + 4;
        for i in 0..file_count {
            store.write(i as u64 * FILE_SIZE, &[i as u8]).unwrap();
        }
        // Two rounds: the second re-reads files the first round's later files should have
        // evicted from the small per-thread cache - must still return correct data, not
        // whatever another file's now-reused handle happens to contain.
        for _ in 0..2 {
            for i in 0..file_count {
                let mut buf = [0u8; 1];
                let integrity = store.read(i as u64 * FILE_SIZE, &mut buf).unwrap();
                assert_eq!(integrity, ReadIntegrity::Complete);
                assert_eq!(buf, [i as u8]);
            }
        }
    }

    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;
    use std::time::Duration;

    /// The start position of data file `k`.
    fn pos(k: u64) -> u64 {
        k * FILE_SIZE
    }

    /// The index of the data file at `path`, as `pos` counts it.
    fn file_index(path: &Path) -> u64 {
        numeric_name(path).expect("a data file name is a number") / FILE_SIZE
    }

    fn store_with_flush(
        flush: impl Fn(&Path, &File) -> io::Result<()> + Send + Sync + 'static,
    ) -> (tempfile::TempDir, ByteStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = ByteStore::with_flush_fn(dir.path(), false, Box::new(flush));
        (dir, store)
    }

    /// A store that records the index of every file it flushes, in flush order, instead of
    /// flushing it.
    fn recording_store() -> (tempfile::TempDir, ByteStore, Arc<Mutex<Vec<u64>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let log_in_store = Arc::clone(&log);
        let (dir, store) = store_with_flush(move |path, _| {
            log_in_store.lock().unwrap().push(file_index(path));
            Ok(())
        });
        (dir, store, log)
    }

    fn sorted(log: &Mutex<Vec<u64>>) -> Vec<u64> {
        let mut files = log.lock().unwrap().clone();
        files.sort_unstable();
        files
    }

    #[test]
    fn sync_without_writes_succeeds_also_when_read_only() {
        let (_dir, store, log) = recording_store();
        store.sync().unwrap();
        let dir = tempfile::tempdir().unwrap();
        ByteStore::new(dir.path(), true).sync().unwrap();
        assert!(log.lock().unwrap().is_empty());
    }

    #[test]
    fn sync_flushes_each_written_file_once() {
        let (_dir, store, log) = recording_store();
        store.write(pos(0), b"a").unwrap();
        store.write(pos(1), b"b").unwrap();
        store.write(pos(1) + 10, b"c").unwrap();
        store.write(pos(2), b"d").unwrap();
        store.sync().unwrap();
        assert_eq!(sorted(&log), vec![0, 1, 2]);
        store.sync().unwrap();
        assert_eq!(sorted(&log), vec![0, 1, 2]);
    }

    #[test]
    fn a_sixth_file_flushes_the_least_recently_written_one() {
        let (_dir, store, log) = recording_store();
        for k in 0..=4 {
            store.write(pos(k), b"x").unwrap();
        }
        assert!(log.lock().unwrap().is_empty());
        store.write(pos(1), b"y").unwrap();
        store.write(pos(5), b"x").unwrap();
        assert_eq!(*log.lock().unwrap(), vec![0]);
        store.write(pos(6), b"x").unwrap();
        assert_eq!(*log.lock().unwrap(), vec![0, 2]);
    }

    #[test]
    fn a_write_spanning_a_file_boundary_lists_both_files() {
        let (_dir, store, log) = recording_store();
        store.write(pos(1) - 10, &[7u8; 20]).unwrap();
        store.sync().unwrap();
        assert_eq!(sorted(&log), vec![0, 1]);
    }

    #[test]
    fn a_failed_flush_fails_this_and_every_later_sync() {
        let failing = Arc::new(AtomicBool::new(true));
        let failing_in_store = Arc::clone(&failing);
        let (_dir, store) = store_with_flush(move |path, _| {
            if file_index(path) == 0 && failing_in_store.load(Ordering::SeqCst) {
                Err(io::Error::other("injected flush failure"))
            } else {
                Ok(())
            }
        });
        store.write(pos(0), b"a").unwrap();
        assert!(store.sync().is_err());
        failing.store(false, Ordering::SeqCst);
        store.write(pos(1), b"b").unwrap();
        assert!(store.sync().is_err());
    }

    #[test]
    fn a_failed_eviction_flush_fails_that_write_and_later_syncs() {
        let (_dir, store) = store_with_flush(|path, _| {
            if file_index(path) == 0 {
                Err(io::Error::other("injected flush failure"))
            } else {
                Ok(())
            }
        });
        for k in 0..=4 {
            store.write(pos(k), b"x").unwrap();
        }
        assert!(store.write(pos(5), b"x").is_err());
        assert!(store.sync().is_err());
    }

    /// A store whose flush of file 0 reports on the returned receiver that it started, then
    /// blocks until the returned sender sends or is dropped. Other files flush at once.
    fn store_blocking_on_file_0() -> (
        tempfile::TempDir,
        Arc<ByteStore>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let (dir, store) = store_with_flush(move |path, _| {
            if file_index(path) == 0 {
                started_tx.send(()).unwrap();
                let _ = release_rx.lock().unwrap().recv();
            }
            Ok(())
        });
        (dir, Arc::new(store), started_rx, release_tx)
    }

    #[test]
    fn sync_waits_for_an_eviction_flush_in_progress() {
        let (_dir, store, started, release) = store_blocking_on_file_0();
        let writer = {
            let store = Arc::clone(&store);
            thread::spawn(move || (0..=5).try_for_each(|k| store.write(pos(k), b"x")))
        };
        started.recv_timeout(Duration::from_secs(5)).unwrap();

        let (synced_tx, synced) = mpsc::channel();
        let syncer = {
            let store = Arc::clone(&store);
            thread::spawn(move || synced_tx.send(store.sync()).unwrap())
        };
        assert!(
            synced.recv_timeout(Duration::from_millis(300)).is_err(),
            "sync() returned while the eviction flush of file 0 was still running"
        );

        release.send(()).unwrap();
        synced
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        writer.join().unwrap().unwrap();
        syncer.join().unwrap();
    }

    #[test]
    fn a_write_waiting_to_evict_does_not_hold_the_list_lock() {
        let (_dir, store, started, release) = store_blocking_on_file_0();
        // Evicts file 0 and blocks in its flush, holding the flush lock. The list is then
        // files 1 to 5, which is full.
        let first_evictor = {
            let store = Arc::clone(&store);
            thread::spawn(move || (0..=5).try_for_each(|k| store.write(pos(k), b"x")))
        };
        started.recv_timeout(Duration::from_secs(5)).unwrap();
        // Has to evict as well, so it waits for the flush lock.
        let second_evictor = {
            let store = Arc::clone(&store);
            thread::spawn(move || store.write(pos(6), b"x"))
        };
        thread::sleep(Duration::from_millis(100));

        // File 3 is in the list, so this write needs only the list lock.
        let (written_tx, written) = mpsc::channel();
        let listed_writer = {
            let store = Arc::clone(&store);
            thread::spawn(move || written_tx.send(store.write(pos(3), b"y")).unwrap())
        };
        written
            .recv_timeout(Duration::from_secs(5))
            .expect("a write to a listed file waited although only flushes were in progress")
            .unwrap();

        release.send(()).unwrap();
        first_evictor.join().unwrap().unwrap();
        second_evictor.join().unwrap().unwrap();
        listed_writer.join().unwrap();
        store.sync().unwrap();
    }

    #[test]
    fn sync_with_the_real_flush_succeeds() {
        let (_dir, store) = store();
        store.write(pos(0), b"a").unwrap();
        store.write(pos(1), b"b").unwrap();
        store.sync().unwrap();
    }

    /// Moves data file `k` away from its path. A handle that is already open keeps pointing to the
    /// moved file, and a write that opens the file again creates a new one. Returns the paths
    /// before and after the move.
    fn move_away(store: &ByteStore, k: u64) -> (PathBuf, PathBuf) {
        let (path, ..) = store.locate(pos(k));
        let moved = store.data_dir.join(format!("moved-{k}"));
        fs::rename(&path, &moved).unwrap();
        (path, moved)
    }

    #[test]
    fn writes_until_the_next_sync_go_through_the_same_open_file() {
        let (_dir, store) = store();
        store.write(pos(0), b"a").unwrap();
        let (path, moved) = move_away(&store, 0);
        store.write(pos(0) + 1, b"b").unwrap();
        assert!(!path.exists(), "the second write opened the file again");
        assert_eq!(fs::read(moved).unwrap(), b"ab");
    }

    #[test]
    fn sync_closes_the_written_files() {
        let (_dir, store) = store();
        store.write(pos(0), b"a").unwrap();
        store.sync().unwrap();
        let (path, moved) = move_away(&store, 0);
        store.write(pos(0), b"b").unwrap();
        assert_eq!(fs::read(path).unwrap(), b"b");
        assert_eq!(fs::read(moved).unwrap(), b"a");
    }

    #[test]
    fn a_sixth_file_closes_the_least_recently_written_one() {
        let (_dir, store) = store();
        for k in 0..=5 {
            store.write(pos(k), b"a").unwrap();
        }
        let (path, _) = move_away(&store, 0);
        store.write(pos(0), b"b").unwrap();
        assert_eq!(fs::read(path).unwrap(), b"b");
    }

    #[test]
    fn a_write_after_truncate_removed_its_file_creates_the_file_again() {
        let (_dir, store) = store();
        store.write(pos(0), b"a").unwrap();
        store.write(pos(1), b"b").unwrap();
        store.truncate_to(pos(1)).unwrap();
        store.write(pos(1), b"c").unwrap();
        let mut buf = [0u8; 1];
        assert_eq!(
            store.read(pos(1), &mut buf).unwrap(),
            ReadIntegrity::Complete
        );
        assert_eq!(&buf, b"c");
    }

    #[test]
    fn a_flush_uses_the_handle_that_wrote() {
        let flushed = Arc::new(Mutex::new(Vec::new()));
        let flushed_in_store = Arc::clone(&flushed);
        let (_dir, store) = store_with_flush(move |_, file| {
            flushed_in_store
                .lock()
                .unwrap()
                .push(file.metadata()?.len());
            Ok(())
        });
        store.write(pos(0), b"abc").unwrap();
        // A handle opened by path would now belong to this other, empty file.
        let (path, _) = move_away(&store, 0);
        fs::write(path, b"").unwrap();
        store.sync().unwrap();
        assert_eq!(*flushed.lock().unwrap(), vec![3]);
    }

    #[test]
    fn a_write_that_ends_after_a_sync_took_its_file_is_covered_by_the_next_sync() {
        let (_dir, store, log) = recording_store();
        let (path, ..) = store.locate(pos(0));
        // The steps of `write`, with a `sync` before the write has ended.
        let file = store.write_handle(&path).unwrap();
        store.sync().unwrap();
        log.lock().unwrap().clear();
        write_all_at(&file, b"a", 0).unwrap();
        store.list_handle(&path, &file).unwrap();
        store.sync().unwrap();
        assert_eq!(*log.lock().unwrap(), vec![0]);
    }

    #[test]
    fn sync_flushes_every_handle_that_wrote_to_a_file() {
        let (_dir, store, log) = recording_store();
        let (path, ..) = store.locate(pos(0));
        let file = store.write_handle(&path).unwrap();
        store.sync().unwrap();
        log.lock().unwrap().clear();
        // Another write opens the file again before the first one has ended.
        store.write(pos(0) + 1, b"b").unwrap();
        write_all_at(&file, b"a", 0).unwrap();
        store.list_handle(&path, &file).unwrap();
        store.sync().unwrap();
        assert_eq!(*log.lock().unwrap(), vec![0, 0]);
    }

    #[test]
    fn sync_after_truncate_removed_a_listed_file_succeeds() {
        let (_dir, store) = store();
        store.write(pos(0), b"a").unwrap();
        store.write(pos(1), b"b").unwrap();
        store.truncate_to(pos(1)).unwrap();
        store.sync().unwrap();
    }
}
