# Byte Store

How stored content bytes (chunk/content payloads, addressed by the metadata database's
`chunk_extents` in [`metadata-schema-with-contents-table.md`](metadata-schema-with-contents-table.md))
are physically laid out under `data/` (REQ-STORAGE-007 in
[`../../requirements/functional/storage.md`](../../requirements/functional/storage.md),
[`repository-layout.md`](repository-layout.md)), and how the crate providing this is shaped.

## DESIGN-STORE-001: On-disk layout matches Scala's own exactly
Status: decided

A single flat position (`u64` byte offset into the store as a whole) addresses every byte ever
written. The file physically holding a given position is `<dir1>/<dir2>/<file-start>` under
`data/`, each file exactly `100_000_000` bytes: `dir2 = (position / 100_000_000 / 100) % 100`,
`dir1 = position / 100_000_000 / 100 / 100`, `file-start` the position's file-aligned start,
written as a zero-padded 10-digit decimal. A read or write spanning a file boundary splits
transparently inside the store - nothing calling it needs to know file boundaries exist. Confirmed
directly against the real Scala implementation's own store: the same constant, the same
three-level division, the same zero-padded decimal filename - not approximately similar, the
identical formula.

This is chosen deliberately to match Scala's own layout, not arrived at independently and found to
coincide: REQ-MIGRATION-002 in
[`../../requirements/functional/repository-migration.md`](../../requirements/functional/repository-migration.md)
requires migrating an existing Scala repository without wholesale recopying its stored bytes, and
defers the concrete mechanism to `migration/from-scala.md`. An identical addressing formula is what
makes that possible as directly as REQ-MIGRATION-002 asks for: an adopted repository's `data/`
directory needs nothing rewritten at all, only new metadata built by rereading already-placed
bytes through unchanged addressing.

The scheme is otherwise independent of everything above it - chunk boundaries, hash algorithm,
whole-file-vs-content-defined chunking - it is pure physical byte placement, so REQ-STORAGE-002's
chunk-level deduplication (a departure from Scala's own whole-file granularity) changes nothing
about it. `100_000_000` itself is arbitrary from first principles; any fixed bound satisfies
REQ-STORAGE-007. But it is not free to change independently of the migration goal above: a
different file size would place the same position in a different physical file, breaking direct
reuse of an existing Scala `data/` directory.

### Independently justified by REQ-OPERABILITY-002, not just Scala compatibility

Even without the migration argument above, large fixed-size segments serve REQ-OPERABILITY-002's
"mirrorable with generic file-sync tools" goal (in
[`../../requirements/non-functional/operability.md`](../../requirements/non-functional/operability.md))
better than the seemingly more obvious alternative - one immutable file per chunk, see "Alternative
considered and rejected" below - given this project's actual scale and expected usage.

A size/mtime-based sync tool cannot tell that only the last few bytes of a growing segment changed;
it re-transfers that whole segment. This wastes at most one segment's worth of transfer
(`100_000_000` bytes, roughly half that on average) - a cost bounded by the segment size alone,
independent of the repository's total size or how long it has been since the last sync. What it is
*not* independent of is sync frequency relative to write volume: for an occasional sync against a
repository that has since grown by many times a single segment's size (a personal backup
repository's expected pattern), this waste is a rounding error against the genuinely new data
already being transferred; for frequent, small-increment syncs, the same fixed waste would be
proportionally far more expensive, since there is little genuinely new data to amortize it against.

### Alternative considered and rejected: a new address scheme, translated during migration

Choosing a different (perhaps "better" by some measure) layout and translating positions during
Scala migration was considered and rejected: migration would then need to rewrite every stored
byte into the new layout, exactly the wholesale recopy REQ-MIGRATION-002 exists to avoid - for a
layout property (file size, directory sharding depth) that has no identified benefit over the
existing one to justify that cost.

### Alternative considered and rejected: one file per chunk

One immutable file per chunk (keyed by `chunks.id`, never modified again once written, no shared
growing segments) would eliminate the waste described above entirely - an unchanged file is
skipped exactly by a sync tool, never blindly re-transferred - but was rejected on the other half
of the same trade-off: its file count scales with total data volume divided by chunk size, not by
a large fixed segment size. Content-defined chunking's own default lands chunks around 1 MiB;
against a multi-terabyte repository, that is two or more orders of magnitude more files than the
segment scheme above. A sync tool's own comparison pass has to stat every one of those files on
*every* run, regardless of how little actually changed since the last one - a cost proportional to
total repository size, paid in full each time, unlike the segment scheme's bounded,
sync-frequency-dependent waste above.

## DESIGN-STORE-002: The store crate is a dumb byte mover; allocation lives elsewhere
Status: decided

The store crate's entire public surface is reading and writing raw bytes at a given position, and
truncating the store to a given length - no awareness of chunks, content identity, deduplication,
or which byte ranges are currently free. Deciding *where* to write (REQ-STORAGE-004's reclaim and
reuse of freed ranges) and deciding *what* to write (chunk/content identity, REQ-STORAGE-001/002)
are both concerns of the caller, not this crate.

A read whose backing bytes are missing or short reports that fact back to the caller explicitly
(not a bare `io::Result<()>` that succeeds regardless), rather than silently substituting zero
bytes. This is the store-layer instance of REQ-MOUNT-005's "fail visibly by default" principle in
[`../../requirements/functional/mount.md`](../../requirements/functional/mount.md). It is the layer
that first discovers a gap, so it must not paper over it before anything above - REQ-INTEGRITY-002's
remediation, or a mount's own opt-in zero-fill - ever gets a chance to react to it. Reported as the
affected file's own path (relative to the store's data directory),
not merely a byte count: REQ-INTEGRITY-002's remediation needs to know *which* files are affected
to act on them, not just how much is missing in total.

Rationale for the split itself: a small, single-purpose byte-mover with no dependency on the
metadata database is straightforward to test in isolation (feed it positions and bytes, read them
back) and reusable independent of allocation, which lives elsewhere - see DESIGN-STORE-003 below.

Opened with an explicit read-only flag, checked once at construction rather than per call. A caller
that only ever intends to read (`list`, `stats`, `check`, ...) opens the store that way; a write or
truncate attempted against it then fails immediately (`io::ErrorKind::PermissionDenied`) rather than
silently succeeding. This is a defensive guard against a bug elsewhere accidentally mutating the
store during what was meant to be a read-only operation - not a substitute for
REQ-MAINTENANCE-004's separate, cross-process exclusive lock in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md), of
which this has no awareness.

`truncate_to` never scans the `data/` tree to discover what currently exists. The numbering
scheme itself (DESIGN-STORE-001) already says which file, and which `dir1`/`dir2` directory, a
given `len` falls into - so anything numbered higher than that is beyond `len` by construction,
whether or not it happens to exist, and a whole `dir1`/`dir2` numbered higher can be removed
outright (`remove_dir_all`) without inspecting its contents at all. Only the straddling file's own
`dir1`/`dir2` is ever actually listed, to find sibling files/directories above the boundary within
it. No assumption about gaps in what actually exists is needed as a result - unlike an approach
that probes sequentially outward and stops at the first missing file, which would (incorrectly)
treat a gap as the end of the store.

## DESIGN-STORE-004: Read handle cache

Status: implemented

A small per-OS-thread LRU (capacity 8) of open read file handles, keyed by absolute path -
`read` reuses a cached handle for the same file across calls on the same thread rather than
opening one fresh every time. Write handles are covered by DESIGN-STORE-010.

Measured directly (a runnable benchmark example cites this decision, not the reverse - see
"Reference Direction: One Way Only" in `docs/design/README.md`), within the cache's own capacity -
the case it exists for: roughly 2x faster than opening fresh per call, on this development
machine's local filesystem. Measured again against a real network filesystem mount over Wi-Fi to
another machine: consistently far larger, 130x-190x across four independent runs (roughly 150x on
average) - the full round trip a network mount pays for every fresh open dominates far more there
than on local disk, exactly the mount-driven small-read scenario this cache exists for. A single
mount read at the FUSE/WinFSP layer can be much smaller than an average chunk, bounded by whatever
block size the kernel or client requests rather than by chunk boundaries. So reading one chunk back
can mean many small read calls, each independently paying the open cost unless it is cached.

Deliberately per-thread, not one shared cache: avoids introducing a lock/contention point on what
is otherwise a fully lock-free read path.

### A growing/shrinking thread pool means a periodically cold cache - accepted for now

`mountfs`'s own FUSE dispatch (`crates/mountfs/src/linux/mod.rs`) does not pin a specific worker
thread count or single-threaded mode - it runs under libfuse's default multithreaded loop, whose
pool can grow under load and, depending on version/configuration, shrink again once idle (WinFSP's
own dispatch is presumed similar, not verified). A freshly spawned worker thread starts with an
empty cache, so pool churn means some fraction of requests periodically hit a cold cache, not just
requests on a thread's very first use. Accepted for now rather than designed around: this cache
exists for REQ-PERFORMANCE-003's steady-state per-call overhead, not to smooth over pool churn
itself, and nothing currently measures how much churn a real mount session actually sees. Revisit
if that turns out to matter once `store` is actually wired into a mount.

### A shrinking thread pool does not leak cached handles - verified for Linux and, empirically, for Windows

When a worker thread that has used this cache exits, Rust's `thread_local!` destructor runs the
same way regardless of which library created that thread: on Linux, it rides on `pthread`'s own
TLS-destructor mechanism, which fires for any `pthread` that exits cleanly, including libfuse's own
C-created worker threads, not only ones this process's own Rust code spawned directly. That drops
every cached `File`, closing its descriptor - a shrinking pool does not leak handles, as long as
the underlying OS thread actually exits cleanly rather than being forcibly terminated. Confirmed by
reasoning about Linux's `pthread`-based TLS specifically.

Windows' TLS destructors are documented to not run for some abnormal termination paths (e.g.
`TerminateThread`), so this needed its own check rather than assuming the Linux reasoning transfers
- `store` already ran unmodified on both platforms beforehand (`crates/cli/src/dedup_fs.rs`'s read
path carries no platform-specific gating at all), so nothing about the check itself needed new code.
Checked empirically on real WinFSP (`julius`, native Windows): a repository mounted read-write, 20
files (~9 MB each) written through the mount, then driven with four sustained bursts of 16
concurrent native-OS-thread readers each (2,394 reads total across ~61 s of cumulative concurrent
load, via a throwaway standalone probe - `std::thread`/`std::fs` only, no PowerShell-runspace
involvement after an early attempt using PowerShell runspace pools turned out to hang even against
a *plain NTFS directory* with no mount involved at all, ruling that mechanism out as the load driver
rather than implicating the mount). The mount process's total open-handle count (`Get-Process`'s
`HandleCount`) stayed flat at 157 throughout every burst and a 10 s idle period afterward, after one
small one-time rise from the initial 150 baseline - no upward trend across repeated grow/shrink
cycles, which is what a leak would look like even under this coarse a metric.

This is a real, if imprecise, signal against a leak, not a precise confirmation that cached handles
specifically survive a shrink-then-grow cycle: `HandleCount` totals every kernel handle type in the
process (threads, sync objects, sections, files, ...), not just this cache's own `File` handles, and
no finer-grained per-handle-type tool (e.g. Sysinternals `handle.exe`/Process Explorer) was
available in the environment this check ran in to isolate the file-handle contribution specifically.
Good enough to close the open question this decision was blocked on - a real leak serious enough to
matter in practice would very likely have shown up as a trend across four bursts and an idle period,
and none did - but a more precise, tool-assisted re-check remains open as future work if this ever
becomes a live concern (e.g. a real deployment reporting handle exhaustion).

### A cached handle is never invalidated - depends on the caller

A handle stays cached for as long as its thread's LRU has room for it, with no mechanism to
notice the underlying file was later removed or shrunk by `truncate_to` on a different call. On
the platforms this project targets, deleting a file does not invalidate handles already open to
it - a stale cached handle would go on returning the file's old content instead of correctly
reporting it missing. This is only safe because nothing is expected to call `truncate_to` for a
range a concurrent read could still legitimately want - a caller/allocator responsibility
(DESIGN-STORE-003 below), not something this cache enforces itself.

### Write handles are a separate decision

This cache serves reads only. It has one small list per thread, so reads need no lock. Write handles
have to be shared between threads and closed at a flush. DESIGN-STORE-010 covers them.

## DESIGN-STORE-005: Lazy directory creation on write

Status: implemented

When `ByteStore::write` has to open its target file, it tries that directly first, and only creates
its parent `dir1`/`dir2` directories on a `NotFound` error from that open - not unconditionally
before every open. Confirming a directory already exists still costs a syscall even when there is
nothing to do, and after the first write into a given `dir1`/`dir2` pair, every later write into it
would otherwise pay that cost for no reason.

Measured directly: roughly 1.3-1.5x faster once the target directory already exists (the
steady-state case after the first write), on this development machine's local filesystem. Measured
again against a real network filesystem mount over Wi-Fi: no measurable benefit there - four
independent runs averaged almost exactly 1.0x (0.87x-1.15x), well within the link's own run-to-run
jitter. The round trip this skips is small relative to the total latency a network mount already
pays for the write itself, unlike on local disk where syscall count is what dominates the cost.

Unlike the read handle cache above, this has no real downside worth weighing against - no
cross-call state to keep correct, no invalidation question, just a cheaper path to the exact same
guarantee (the directory exists by the time the file is opened). Kept regardless of the network
mount result above: it costs nothing extra to keep, and the case it measurably helps - any
locally-attached storage, not only an internal disk but also, for many real backups, a fast
external USB drive used as the backup medium - is this project's actual write path, not a network
mount. The distinction the measurement above actually turns on is local-filesystem-call versus
network-round-trip, not internal-versus-external storage: a USB-attached drive is still reached
through the same local filesystem call path as an internal disk, with no network protocol in
between, so the syscall-count argument applies to it the same way.

The direct open does not create a missing file. On its `NotFound` path, the file and any missing
directories are created as described in DESIGN-STORE-007 below.

## DESIGN-STORE-007: New directory entries are flushed immediately
Status: implemented

When `ByteStore::write` creates a directory or a data file, it flushes the parent directory of the
new entry before it returns. This covers the data directory if it is missing, each new `dir1` and
`dir2`, and each new data file. It does not cover the contents of data files. Those are flushed on
request, see DESIGN-STORE-008.

### Why

A new directory entry is not guaranteed to survive a power loss or the removal of the storage
device until its parent directory is flushed. If the entry of a data file is lost, the whole file
is lost, up to 100 MB of stored content, even if its content reached the device. This is the kind
of damage REQ-RELIABILITY-001 and REQ-RELIABILITY-002 in
[`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md)
ask to avoid or to keep rare.

The flush is needed on every file system this project runs on:

- On Linux, flushing a file does not make its directory entry durable. The parent directory has to
  be flushed separately.
- On Windows, Microsoft documents that file system metadata is always cached until it is flushed
  ([File caching](https://learn.microsoft.com/en-us/windows/win32/fileio/file-caching)).
- The NTFS log guarantees a consistent volume after a crash. It does not guarantee that recent
  changes survive.
- No Microsoft documentation states that flushing a file also makes its parent directory entry
  durable
  ([FlushFileBuffers](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers),
  [NtFlushBuffersFileEx](https://learn.microsoft.com/en-us/windows-hardware/drivers/ddi/ntifs/nf-ntifs-ntflushbuffersfileex)).
- exFAT and FAT32, common on removable media, have no journal at all.

### How

On Unix systems such as Linux, the directory is opened read-only and flushed with `fsync`. On
Windows, opening a directory requires the `FILE_FLAG_BACKUP_SEMANTICS` flag. `FlushFileBuffers`
requires a handle with write access, so a read-only directory handle fails to flush. A handle with
write access and that flag works without administrator rights.

Directories are created one level at a time, so that the store knows which levels it actually
created. A recursive creation function cannot report that. A failed flush is returned as the error
of `write` and is not retried. After a failed `fsync`, Linux may drop the affected dirty pages, so a
retry can report success although the data is lost.

### Where a directory cannot be flushed

Some storage does not allow the flush at all. Windows refuses it for a directory on a network share,
and a directory can lack the necessary permission. The store tells this apart from a flush that was
tried and failed. It tests once per store whether the parent of the data directory can be flushed:

- If that directory refuses the flush as well, writes work without the flush. `dfs ingest` and
  `dfs mount --read-write` print a warning when they start.
- If only a single directory refuses it, the write fails.
- A flush that fails for any other reason is always an error.

The overwrite record lies in the same directory as the data directory, so the warning covers the
sync after its rewrite as well (DESIGN-MAINTENANCE-004 in
[`stale-backup-detection.md`](stale-backup-detection.md)).

Refusing to write was considered and rejected. A repository on a network drive is useful, and
without a power loss at the storage nothing is lost. The user learns about the risk and can choose
another place. Continuing without a warning was rejected as well, because the promise that stored
data survives a power loss does not hold there.

### Concurrent writes

The store is shared between threads, and two writes can race to create the same directory or file.
No lock is needed for this. The store creates a directory with a plain create call and a file with
an exclusive create call. When either reports that the entry already exists, a concurrent call has
created it, and that call flushes the parent directory. The store then uses the existing entry and
flushes nothing itself.

As a consequence, a write that finds an entry created by a concurrent call can return before that
call has completed its flush. This does not weaken what `write` promises. Its return does not mean
that the written bytes are durable in any case, because file contents are not flushed.

### Cost

Measured on the development machine's internal SSD (NTFS, non-administrator user): opening and
flushing a parent directory after a new entry took about 0.73 ms median and 1.2 ms at most. The
same flush with nothing changed took about 0.12 ms. External USB storage was not measured. The
cost arises once per new data file, that is once per 100 MB of stored content, plus once per new
`dir2` and `dir1`. It is far below the bound of REQ-RELIABILITY-002.

### Alternative considered and rejected: skipping the flush on NTFS

Detecting the file system and skipping the flush on NTFS was rejected. It needs more code and adds
a way to get the detection wrong. It saves about 1 ms per new 100 MB data file. In addition, no
documentation guarantees that NTFS makes a new directory entry durable without the flush.

## DESIGN-STORE-008: File contents are flushed on request
Status: implemented

`ByteStore` gains a `sync()` call. Every `write` call that returned before `sync()` was called is
durable when `sync()` returns. `write` itself still does not promise durability of the bytes it
wrote. A write session calls `sync()` before every group commit (DESIGN-DURABILITY-001 in
[`durable-group-commit.md`](durable-group-commit.md)). The last group ends when an ingest has
stored all files, or when a read-write mount is unmounted and all pending writes are stored.

### Why

A power loss or the removal of the storage device can lose bytes that the operating system has not
yet written, while the metadata already refers to them. A sync at the end of a session means that
a finished ingest or a clean unmount leaves all stored bytes on the device. It is also the building
block of the durable group commit: a group is committed only after a `sync()` has returned.

### A short list of files with unflushed writes

The store keeps a list of at most 5 data files that received writes since they were last flushed.
The most recently written file is at the front. When a write would add a sixth file, the store
first flushes the file at the end of the list and removes it. `sync()` flushes every file in the
list. The list holds the open write handle of each file, and the flush uses that handle
(DESIGN-STORE-010).

A flush acts on the whole file, not only on the handle that wrote. It therefore covers the writes of
all threads. Both `fsync` on Linux and `FlushFileBuffers` on Windows are documented to write all
modified data of the file. A measurement agrees on NTFS and ext4. After
100 MB were written through one handle and that handle was closed, a flush through a new handle
took 50 to 140 ms on the development machine's internal SSD (NTFS) and about 300 ms on ext4 under
WSL2. A flush with nothing left to write took below 20 ms on both, so the slower flush did write
the earlier data.

The length of 5 follows from the allocator. Ingest and mount both store their bytes through the
same allocator, which fills gaps in ascending order and then appends at the end. The store
therefore sees the same pattern from both, regardless of how many files a user writes at the same
time:

- **Appending:** the chunks that parallel workers write at the same time lie next to each other.
  They touch one data file, and two for a short time at a file boundary.
- **Filling gaps:** the writes move forward through older data files. A chunk can be split across
  gaps in two different files. A file that the writes have left is not written again in the same
  session.

A length of 1 is too small. At every file boundary, parallel workers write into two files at the
same time and would push each other out of the list, so one file would be flushed several times.

The upper bound comes from the planned sync points. Up to 256 MB of new data between two sync
points touch 3, sometimes 4 data files of 100 MB. A flush caused by a sixth file runs in the worker
thread that writes. It usually waits for the device, because a file that was just left still has
its last writes in the cache. A flush in `sync()` does not stop the workers. With a length of at
least the number of files between two sync points, appending never pushes a file out of the list,
and only `sync()` flushes. A length of 5 adds a margin for chunks split across gaps. Until the sync
points exist, the list mainly makes sure that a file the writes have left is flushed once during
the session, so the final `sync()` stays short.

The list itself guarantees nothing. The newest data file stays at the front while writes continue,
so it is never pushed out. The guarantee comes from `sync()`.

### Concurrent flushes

The store is shared between threads. A flush caused by a sixth file can run while `sync()` runs, and
two `sync()` calls can run at the same time. Without care, `sync()` can return too early: a worker
removes file A from the list and starts flushing it, `sync()` takes the remaining list and returns,
and A is not yet durable. A second `sync()` can likewise find an empty list while the first one is
still flushing.

Two locks prevent this:

- **The list lock** protects the list. It is held only for short list operations, never during a
  flush. A write that does not push a file out of the list takes only this lock and never waits for
  a flush.
- **The flush lock** is held by everyone who flushes, from before a file leaves the list until its
  flush has finished. `sync()` takes it before it takes the list. A file can therefore only leave
  the list while its flush is covered by the flush lock, and a later `sync()` waits until that
  flush has finished. Two `sync()` calls run one after the other.

The flush lock is always taken before the list lock, never the other way round, so the two cannot
deadlock. A write that finishes while `sync()` flushes adds its file to the now empty list again.
That write returned after `sync()` was called, so this `sync()` does not have to cover it, and the
next one does.

### Errors

A failed flush is reported, never retried. On Linux, a failed `fsync` can drop the dirty pages, so
a retry may report success for data that is lost. The store also remembers the failure. From then
on, every `sync()` fails, even if its own flushes succeed. Otherwise a later `sync()` would report
success after the earlier failure had lost data. A failed flush of a file pushed out of the list is
the error of the `write` call that pushed it out.

An ingest that stops with an error still ends its last group, with its `sync()`, for what it has
already written, and reports a failed `sync()` in addition to the first error.

### Not covered

- `truncate_to` does not make the removal of files or the shortening of a file durable. No write
  session calls it.
- The store does not count unflushed bytes or measure time since the first unflushed write. The
  sync points decide when a sync is due, and they need state the store does not have, such as the
  chunk ids still being written.

### Alternative considered and rejected: an unbounded set, flushed only by `sync()`

Simpler, but until the sync points exist, the set grows over the whole session. An ingest of 2 TB
touches about 20,000 data files, and the final `sync()` would flush all of them at once, which can
keep `dfs ingest` waiting for a long time at the end.

### Alternative considered and rejected: one lock for the list and the flushes

Holding the list lock during a flush would make the concurrency trivially correct. Every `write`
would then wait while any flush runs, which can take tens of milliseconds on a hard disk.

### Alternative considered and rejected: a list length per caller

Ingest and mount produce the same write pattern in the store, so a separate length for each caller
has no basis. A mount reaches the time and idle rules of the sync points more often than the amount
rule, and therefore touches fewer data files between two syncs, not more.

## DESIGN-STORE-010: A data file stays open from its first write to its flush
Status: implemented

`ByteStore` opens a data file for its first write and keeps it open until the file is flushed. All
threads write through the same handle. The flush uses this handle as well and then closes it. The
handles live in the list of files with unflushed writes (DESIGN-STORE-008), so about 5 data files
are open at most. While nothing is being written, a `sync()` leaves no data file open for writing.

### Why

Linux writes cached data in the background and reports a failure of that to a later `fsync`. A
handle that was opened before the write receives this report. A handle that was opened only for the
flush can miss it: Linux 4.13 and 4.15 report only errors since the open, and later versions report
an earlier error only once, and only while the file is still in the cache ([PostgreSQL
wiki](https://wiki.postgresql.org/wiki/Fsync_Errors)). `sync()` would then succeed although data is
lost.

### How

- **Shared handle, explicit positions.** A write passes its position to the operating system
  together with the data. The threads do not share a file cursor, so they need no lock for the
  write itself.
- **Listed before and after the write.** A handle enters the list when it is opened, so that other
  threads find it. A `sync()` can take the list while a write is still running. The write therefore
  lists its handle again when it has finished, and the next `sync()` covers it.
- **More than one handle for a file.** In that same situation, another thread can have opened a new
  handle for the file in the meantime. The list then holds both, and both are flushed. Otherwise the
  write error of the older handle could be missed.
- **`truncate_to` first calls `sync()`.** This closes all write handles. A later write opens its
  file again, instead of writing into a file that was removed.

### Data files that something else removes during a session

If something other than DedupFS deletes a data file that is open for writing, later writes go into
the deleted file until the next flush. They are lost together with the content the file already had.
Nothing reports this at that moment. `dfs check` finds the missing data. The time until the next
flush is short, because it ends with the group (DESIGN-DURABILITY-002 in
[`durable-group-commit.md`](durable-group-commit.md)). On Windows, a directory that holds an open
data file cannot be renamed.

### Speed

This decision does not make `dfs` measurably faster or slower. A test without DedupFS shows that
opening and closing the file for every block has a cost:

| Device | Blocks | Reopened for every block | Kept open |
|---|---|---|---|
| Internal SSD, NTFS | 3,000 of 30 KB, 1 thread | 1.1 s | 0.1 s |
| Internal SSD, NTFS | 3,000 of 30 KB, 8 threads | 0.7 s | 0.1 s |
| Slow USB stick, FAT | 300 of 30 KB, 1 thread | 44 s | 15 s |
| Slow USB stick, FAT | 300 of 30 KB, 8 threads | 24 s | 16 s |

The times on the SSD do not include the final flush. In `dfs ingest`, this cost does not show. On
the SSD, 3,000 files of 30 KB take 1.7 s with both variants, and 40 files of 10 MB take 1.8 to
1.9 s. On the USB stick, 300 files of 30 KB usually take 11.3 s with both. Single runs with either
variant are slower by about 60%
([`2026-12-30-julius-comparison-with-predecessor.md`](../../performance/notes/2026-12-30-julius-comparison-with-predecessor.md)).

### The file length on FAT

FAT stores the length of a file in its directory entry. On Windows, a flush through the open handle
writes this entry to the device. This was measured by reading the entry from the volume while the
file was still open. Before the flush the entry had the old length, and after it the new one. The
flush does not need the file to be closed first.

### Alternative considered and rejected: keeping the handles open after a flush

This would save one open per data file and group. A group lasts up to 30 seconds, so the gain is
negligible. The files would then stay open while a mount is idle.

### Alternative considered and rejected: one handle per thread

This needs no sharing between threads. It opens each file several times, and a flush has to cover
every handle. On FAT, each close of a grown file can write its directory entry.

## DESIGN-STORE-003: Where allocation and reclaim logic lives
Status: decided

A dedicated module inside `db` (parallel to `tree.rs`), not a new crate of its own or a place
inside `cli`, answers "which byte range is free to write new content into" and "which ranges did
reclaiming just free up" - REQ-STORAGE-004 (reclaim) and REQ-STORAGE-005 (compaction) in
[`../../requirements/functional/storage.md`](../../requirements/functional/storage.md) both need
this; this decision is about where the logic lives, independent of their own remaining
implementation details.

The free-range state this logic answers from is derived entirely from `chunk_extents`, which
already lives in the metadata database - keeping the module there lets an allocation decision and
the extent row recording it happen inside the same database transaction, real atomicity instead of
a two-phase commit coordinated across a crate boundary. It also inherits DESIGN-METADATA-003's
single coordinated writer (in [`metadata-storage.md`](metadata-storage.md)) for free: every writer
already goes through `db::Repository`'s one connection, so the allocator needs no concurrency
mechanism of its own.

This module still only decides *where* - `crates/store`'s `ByteStore` remains the one place that
actually reads or writes bytes at a given position (DESIGN-STORE-002 above); `db` does not gain a
dependency on `store` for this. Whatever orchestrates a real content write (a future mount write
path, an ingest path) is the one holding both: it reserves a position from `db`, writes the bytes
through `store`, then records the resulting extent row back in `db` - an ordering this decision
makes available, not one it enforces.

### Alternative considered and rejected: a new dedicated crate

Would only earn its own crate the way `cdc`/`mountfs` do (see the crate-structuring guidance in
`.claude/rules/rust-code-quality.md`) if the logic were genuinely reusable outside this specific
application. It is not: the allocator is intrinsically shaped by `chunk_extents`' own schema and
this project's own REQ-STORAGE-004/005/007 semantics, not a generic byte-range allocator someone
else could plausibly reuse.

### Alternative considered and rejected: living inside `cli`

Both a future mount write path and any future CLI-driven ingest path need this logic, and both
already reach `db::Repository` today. Putting the allocator there instead of `cli` means one
implementation both entry points share, rather than `cli` re-coordinating `db` and `store`
separately at each call site - which would also risk exactly the write-then-crash-before-commit
inconsistency REQ-TREE-006 in [`../../requirements/functional/tree.md`](../../requirements/functional/tree.md)
exists to rule out.

## DESIGN-STORE-006: Free space is held in memory for the length of a write session
Status: implemented

The allocator of DESIGN-STORE-003 answers "where is free space" from an in-memory list of gaps, not
from a query against `chunk_extents` per reservation. The list is sorted by position. The last gap
always runs from the end of the used range to the end of the address space.

The list is built once, by reading every `chunk_extents` row in order (`FreeSpace::build`). `ingest`
and a read-write mount build it right after they have acquired the repository's write lock. Both
will reserve space in almost every session, and a delay of a few seconds at startup is less
surprising than the same delay at the first write. The write lock is what keeps the list valid: no
other process can change `chunk_extents` while the session runs (DESIGN-MOUNT-008). A caller that
does not build the list up front is still correct, because the first reservation builds it.

The list only ever shrinks during a session. A reservation takes its ranges from the list
immediately. The list never learns about anything that happens to `chunk_extents` afterwards:

- If a reservation is never recorded, the ranges it took stay taken. This happens after a failed
  chunk write, when another writer stored the same chunk first, or when its group is rolled back.
  The ranges are free in the database, so the next session finds them again. A leaked range costs
  some space for a while and cannot cause harm.
- Space freed by reclaim during the session (`purge`, or a write abandoned because its file was
  deleted) is not handed back either. The next session reuses it. Offline reclaim is unaffected,
  because the next session builds its list after reclaim has finished.

Because nothing is ever added, the list can only be too small, never too large. A list that is too
large would hand out a range that a chunk still uses, which would corrupt data. Adding freed ranges
would therefore require handing them back only after the freeing transaction has committed, and
handling rolled-back transactions and migration batches specially. Not adding them removes that whole
class of mistake, at the price described above.

`register_existing_chunk` records extents at caller-chosen positions, which the list would not know
about. It must therefore not be used in a session that has already reserved space. Its only caller is
the temporary migration tool, which never reserves.

The list lives next to the connection, in the same mutex-protected state that already serializes
every write transaction. Its thread safety therefore needs no additional lock.

Measured on the development machine with a synthetic gap-free `chunk_extents` table: scanning all
rows costs about 0.13 s per million rows, which is about 1.4 to 2.2 s at ten million rows. The former
per-reservation scan cost the same amount for every newly written chunk, so populating a repository
with `N` distinct chunks was quadratic in `N`. With the list, each reservation costs a few
operations, and the scan is paid once per session.

### Alternative considered and rejected: scanning `chunk_extents` for every reservation

Simple, and it needs no state beyond the database. It reads every row on every reservation, though.
That is about 1.3 s per new chunk at ten million rows, which is the size a large repository reaches
with a chunk size of 2^17 bits.

### Alternative considered and rejected: a persisted free-space table

Would make a reservation cheap without any startup cost. It needs a schema change and a migration.
Adjacent gaps would have to be merged in the database when reclaim frees a range. The chunks
recorded by `register_existing_chunk` would have to split gaps. All of that complexity buys only the
avoidance of one scan per session.

### Alternative considered and rejected: handing freed ranges back to the running session

Would make space from a `purge` reusable immediately. It requires carrying the freed ranges out of
every reclaiming transaction and adding them to the list only after that transaction has committed.
It also requires discarding and rebuilding the list after a failed reservation, which blocks the
single database connection for the duration of a scan. The only benefit is reusing purged space
without restarting the session.

### Alternative considered and rejected for now: a covering index on `chunk_extents(start, stop)`

Turns the scan into an index-only scan. A small probe showed roughly 25 percent less time. The scan
remains linear, so it does not remove the cost per reservation. Since the scan now runs once per
session, the gain is too small to justify a schema migration. It can still be applied if a
measurement ever shows the startup scan to be a problem.

### Possible later refinement: building the list in the background for a read-write mount

Settle jobs already run asynchronously behind the write cache. Delaying their first reservation
until the list is ready would fit that model. The scan would need its own read-only connection,
because running it on the shared connection would block every read. This is not implemented because
the startup delay of a few seconds does not yet justify the additional code.

## DESIGN-STORE-009: A bulk purge also frees chunks that no content links
Status: implemented

A chunk row is inserted as soon as its bytes are written, with `ref_count` 0. It is linked to a
content only when its whole file is settled. A file that is never settled leaves its chunks
unlinked, for example after a read error in the middle of the file, after a Ctrl+C of an ingest,
or after an interrupted migration from Scala. Their `chunk_extents` keep the byte ranges occupied.

The purge cascade of REQ-STORAGE-004 in
[`../../requirements/functional/storage.md`](../../requirements/functional/storage.md) does not
reach such a chunk. It walks from soft-deleted entries to their contents, and from there to the
chunks. `Repository::reclaim` in `crates/db/src/lib.rs` therefore ends with one more step: it
deletes every chunk with `ref_count = 0`, which cascades to its `chunk_extents` rows, and reports
the bytes separately.

**No write session may run meanwhile.** A running write session holds the chunks of its files in
progress unlinked, and deleting them would leave a settled file without data. The caller holds the
repository's write lock, so no write session of another process runs. `Repository::reclaim`
refuses to run while its own repository commits in groups.

**Damaged chunks are deleted as well.** A bulk purge keeps soft-deleted entries with damaged
content, because they can hold the only intact parts of a file (DESIGN-INTEGRITY-004 in
[`damaged-data.md`](damaged-data.md)). An unlinked chunk belongs to no file, so there is nothing
to keep it for. Damage events refer to contents, not to chunks, so deleting the chunk row loses no
record.

**A metadata restore deletes them too.** Once a reclaim has freed the range of an unlinked chunk, a
later write session can overwrite it. A metadata backup taken before the reclaim still holds the
chunk row. The deduplication lookup ignores `ref_count`, so after a restore of that backup, a later
import would link the chunk and store a file with wrong bytes, unnoticed. `restore_metadata` in
`crates/db/src/lib.rs` therefore deletes the unlinked chunks of the backup before the backup
replaces the live metadata.

**An unfinished migration from Scala is not affected.** `dfs reclaim` refuses a repository whose
migration has not finished (DESIGN-MIGRATION-009 in
[`scala-migration-tool.md`](scala-migration-tool.md)), so it never deletes a chunk that the
migration has committed but not linked yet.

The step scans the whole `chunks` table, because no index covers `ref_count`. It runs only in this
maintenance command, so the scan does not slow down any write.

### Alternative considered and rejected: deleting the chunks of a file at the moment it fails

Would free the space without a separate step. A failed file can share chunks with other files in
progress whose rows are not committed yet, and with chunks that deduplication links to later in the
same session. Deciding which chunks are safe to delete would repeat the reference counting the
database already does. A Ctrl+C or a crash would also leave chunks behind, so the separate step is
needed anyway.

### Alternative considered and rejected: keeping the chunks for a later import of the same file

The deduplication lookup ignores `ref_count`, so a later import of the same file links the unlinked
chunks again. That already happens until the next purge. Keeping them for good would let space grow
without bound for files that never come again, which REQ-STORAGE-004 rules out.
