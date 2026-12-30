# Durable Group Commit

Design for REQ-RELIABILITY-001 to REQ-RELIABILITY-006 in
[`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md)
and for the part of REQ-INTEGRITY-004 in
[`../../requirements/functional/integrity.md`](../../requirements/functional/integrity.md) that
concerns recently written data.

The core idea: a chunk row is only ever committed after the bytes it describes are durable. A write
session therefore commits in groups, and every group commit is preceded by a sync of the byte store.
An abrupt termination then loses at most the open group, and every committed row describes bytes
that are on the device. Damage by an abrupt termination becomes impossible on a device that
honours flush requests, instead of being found and repaired afterwards.

The decisions build on the store's `sync()` (DESIGN-STORE-008) and on the immediate flush of new
directory entries (DESIGN-STORE-007), both in [`byte-store.md`](byte-store.md). The measurements
behind them are in
[`../../performance/notes/2026-12-02-julius-ingest-group-commit-with-store-sync.md`](../../performance/notes/2026-12-02-julius-ingest-group-commit-with-store-sync.md).

## DESIGN-DURABILITY-001: Chunk bytes are durable before their row is committed
Status: implemented

Every write session, ingest and read-write mount alike, keeps one transaction open at a time: the
**group**. All database changes of the session go into the open group. A group ends with these
steps, in this order:

1. `ByteStore::sync()`.
2. `COMMIT` of the group.
3. `BEGIN` of the next group.

Within a group, a new chunk is handled in this order:

1. Reserve space from the in-memory free space (DESIGN-STORE-006).
2. Write the chunk's bytes.
3. Insert the chunk row into the open group.

A chunk row is therefore inserted only after its bytes are written. The sync before the commit
makes those bytes durable. A committed row always describes durable bytes, whatever order the
operating system writes its caches in. The write-ahead log may reach the device before or after the
data files. The guarantee does not depend on that order, because the commit record itself is only
written after `sync()` has returned.

The commit itself is durable when it returns. The write connection uses `synchronous = FULL`, so
every commit syncs the write-ahead log (DESIGN-METADATA-003 in
[`metadata-storage.md`](metadata-storage.md)). Group commits are rare, so this costs one sync of a
small file per group. The alternative `synchronous = NORMAL` was considered and rejected. With it, a
commit becomes durable only at the next checkpoint. A power loss then loses every group since that
checkpoint, which is often the whole session, and not only the open group. On an emulated slow
device, `FULL` made ingests of 4 to 5 s about 0.4 s slower, a fixed cost per commit
([`2026-12-03-julius-mount-latency-during-sync.md`](../../performance/notes/2026-12-03-julius-mount-latency-during-sync.md)).

An abrupt termination loses the open group. Its bytes were written into space that the committed
metadata still knows as free, so they cost nothing and are overwritten later. The repository after
the termination is the state of the last committed group (REQ-RELIABILITY-001).

Readers on the session's own connection see the open group, including chunk rows that are not yet
committed. Every other connection, including `dfs db-backup` in another process, sees only
committed groups. A metadata backup therefore never references bytes that were not durable when it
was taken.

**Measured cost.** Against the same group commit without the sync, the sync cost between -12% and
+5% on a USB stick and a USB hard disk, with both Windows removal policies. Against one commit per
operation, the group commit made the ingest of small files 4.5 to 10 times faster. The sync is
cheap because the operating system writes most of the data in the background anyway. On a device
with a write cache, the intermediate syncs even help: the device writes while the ingest still
reads and chunks, instead of receiving the whole session at the final sync.

### Alternative considered and rejected: a durability watermark

The metadata would record the highest chunk id whose bytes are known to be durable. A chunk row
would be committed before its bytes, and after an abrupt termination a recovery check would hash
every chunk above the watermark. This finds damage instead of preventing it. It needs a set of
chunk ids in flight, special handling of failed writes, an exclusion of unchecked chunks from
deduplication, and a recovery check that runs after every abrupt termination. Each of these is a
separate source of defects. It also does not make the intermediate commits cheaper, so it has no
performance advantage over this decision.

### Alternative considered and rejected: a sync for every commit

One commit per operation with a sync before each was measured on an emulated slow device in
[`../../performance/notes/2026-10-07-ingest-commit-batching-on-throttled-device.md`](../../performance/notes/2026-10-07-ingest-commit-batching-on-throttled-device.md).
It is orders of magnitude too slow for REQ-RELIABILITY-002.

## DESIGN-DURABILITY-002: When a group ends
Status: implemented

A group ends at the first of these events:

- **Amount:** 256 MiB of new chunk bytes since the group began.
- **Time:** 30 s since the first change in the group.
- **Idle:** 5 s without a new change while the group holds changes. This matters for a mount, where
  short bursts of writes are followed by pauses.
- **End of session:** a regular end of ingest or an unmount.

A group that holds no changes does not end and costs nothing.

These are starting values. The measurements support groups of tens of seconds. Groups of one second
cost about 18% on a USB stick, mostly through the number of commits, not through the syncs. A
shorter amount or time bound should therefore only be chosen after measuring it on such a device.
The idle bound does not cost throughput, because it only applies when nothing is being written.

## DESIGN-DURABILITY-003: A sync never blocks the database connection
Status: implemented

A sync can take several seconds on a hard disk with a write cache. The measurements showed single
syncs of seven to ten seconds. A mount must stay responsive during that time.

Ending a group therefore has two phases:

1. **Closing:** under the connection's lock, the group is marked as closing. From then on, no new
   chunk row enters it. Then the lock is released and `sync()` runs.
2. **Committing:** under the connection's lock, `COMMIT` and `BEGIN` run, and the closing mark is
   removed.

While a group is closing:

- **Metadata changes continue** and enter the closing group: creating directories, renaming,
  deleting and updating times. They do not reference new chunk bytes, so the sync does not need to
  cover them.
- **Reads continue** as usual.
- **A settle job whose chunk bytes are written waits** before it inserts the chunk row, and before
  it records anything that references the chunk, until the commit has run. Its row then enters the
  next group, whose sync covers its bytes. Settle jobs run in the background, so this wait is not
  visible to a mount client. The write cache and its backpressure absorb it.
- **A settle job may still write bytes.** Bytes written during the sync are covered by the next
  group's sync.

Every chunk row in the closing group was inserted before the closing mark was set. Its bytes were
written before its row was inserted, so they were written before the sync started, and the sync
covers them.

Because new chunk rows are held back while a group closes, two settle jobs can write the same new
chunk without seeing each other. The second insert then meets the `UNIQUE (length, hash)` constraint.
This is not an error: the job links to the existing chunk. The space it reserved stays unused until
the session ends, like any reservation of a failed transaction under DESIGN-STORE-006.

**Acceptance criterion for the mount:** on a USB hard disk with a write cache, no metadata
operation of a mount client waits for a running sync. On an emulated slow device, with 50 ms per
write request and 20 MB/s, the criterion holds: during a store sync of about 11 s, no lookup,
`mkdir` or listing took longer than 116 ms
([`2026-12-03-julius-mount-latency-during-sync.md`](../../performance/notes/2026-12-03-julius-mount-latency-during-sync.md)).

The commit of phase 2 is not free. Under `synchronous = FULL` (DESIGN-DURABILITY-001), it syncs
the write-ahead log while it holds the lock. A metadata operation that arrives then waits for that
sync, about 250 ms once per group on the emulated device. The log sync does not wait for store
writes, also during a large copy. The commit runs right after the store sync, which has written
the group's store data and flushed the device cache. Bytes that settle jobs write while the group
closes stay in the page cache of the operating system until the next store sync. On Linux, the
emulated device wrote no store data during any log sync
([`2026-12-04-julius-log-sync-at-group-commit-under-load.md`](../../performance/notes/2026-12-04-julius-log-sync-at-group-commit-under-load.md)).
The background writeback of the operating system can still write such bytes during a commit. That
was not observed on Linux, and Windows was not measured.

### Alternative considered and rejected: holding the connection during the sync

Simpler, because no settle job ever has to wait. Every database access of the session would block
for the duration of the sync, which is several seconds on a hard disk with a write cache. In a
mount, every directory listing and every file creation would stall for that long.

### Alternative considered and rejected: a second, short sync under the lock

The first sync runs without the lock. A second sync under the lock covers the bytes written during
the first one, and then the commit runs. The second sync is not short on a device with a write
cache, because the first sync can take long enough for hundreds of megabytes to arrive.

### Alternatives considered and deferred: moving the log sync out of the lock

A stall of about 250 ms, once per group, is accepted. The manual does not mention it. Two ways to
remove the stall were considered. They are worth revisiting if metadata operations of a mount wait
longer than 500 ms at a commit, or if such waits become frequent.

- **`synchronous = NORMAL` and an own sync of the log outside the lock.** The commit then writes
  the log without a sync. After the lock is released, the session syncs the `-wal` file through a
  handle of its own, and only then counts the group as committed. The cost of the sync stays, but
  the stall goes away. This relies on details of SQLite: the name and the lifetime of the `-wal`
  file, and that a sync through another handle covers the same data. On Windows, whether
  `FlushFileBuffers` on another handle does that is unverified.
- **A separate read-only connection for lookups and listings.** In WAL mode, a reader does not wait
  for a commit. Only changing operations such as `mkdir` would still wait for the log sync. This is
  the largest change, and it also allows parallel reads.

## DESIGN-DURABILITY-004: Freed space is durable before it is reused
Status: implemented

A purge or reclaim frees byte ranges in a commit. If a later session reused freed ranges and wrote
new bytes there while the commit that freed them was still only in the operating system's cache, a
power loss would bring the old chunks back with overwritten bytes, and nothing would detect it.

Every commit syncs the write-ahead log before it returns (DESIGN-DURABILITY-001), so the commit
that freed space is durable before a later session can reuse that space. In addition, every write
session runs `PRAGMA wal_checkpoint(FULL)` after acquiring the write lock and before it builds its
free space (DESIGN-STORE-006). A checkpoint syncs the write-ahead log before it copies pages and
syncs the database file after. A trace of the system calls confirmed both syncs for an explicit
`wal_checkpoint(FULL)`. The checkpoint makes the freeing commit durable also when the process that
committed it did not sync its commits.

Space freed during a session is never reused by the same session (DESIGN-STORE-006). The
checkpoint at the start of the next session is therefore enough. It costs one checkpoint per
session.

## DESIGN-DURABILITY-005: Session state and the recovery check
Status: implemented

On a device that honours flush requests, DESIGN-DURABILITY-001 leaves nothing to repair after an
abrupt termination. Not every device does: some USB bridges and cheap flash devices report a flush
as done before the data is on the medium. The recovery check is the safety net for those devices.
It also gives the user the state of REQ-RELIABILITY-003.

**Session state.** The repository settings hold a flag "write session open":

- A write session sets it in a commit of its own, right before its first group begins. The flag
  is therefore durable before the session commits any change. A session can write chunk bytes
  before that, for example when it ingests a single file into an existing directory. No committed
  row references those bytes yet.
- The final commit of a regular end clears it, after the final sync.
- An abrupt termination leaves it set. The next session sees that the repository is possibly
  damaged. This also holds for a termination before the first group was committed.
- A session that changes nothing never begins a group and never sets the flag.

The flag is set before the first group, and not by its commit, because the device's cache can
still hold data of earlier sessions. A session that ended regularly synced its data, but a device
that ignores flushes may not have written it yet. A flag that only the first group commit sets
would miss a termination during the first group, while that older data is still in the cache.

The flag lives in the metadata, so every metadata backup carries it (REQ-RELIABILITY-003). Every
command that opens a repository with the flag set says that the repository is possibly damaged and
that the recovery check is due. The repository statistics show the flag at any time.

**What the check examines.** After an abrupt termination, the recovery check reads the newest
chunks of the repository from the newest backwards and compares each chunk's BLAKE3 hash with the
stored hash:

- It always reads the newest 256 MiB, or the whole repository if it holds less.
- It reads the next 256 MiB further back as long as the 256 MiB it read last contained damage.

The check does not stop at the first chunk of the interrupted session. The newest 256 MiB can
include data of sessions before it, and that data can still be in the device's cache.

This needs chunk ids that only grow, so `chunks.id` is `INTEGER PRIMARY KEY AUTOINCREMENT`.
Without `AUTOINCREMENT`, SQLite may give a new chunk the id of a deleted one. The newest chunks are
then those with the highest ids.

A device that ignores flushes loses what was still in its own cache: the newest writes, normally
far less than 256 MiB. The check is therefore bounded by an amount, not by a number of groups. A
group ended by the idle bound can hold only a few kilobytes, and the device's cache can still hold
data of the groups before it. Reading on while damage is found follows the damage back to its end
instead of guessing its size. 256 MiB read at 30 MB/s from a USB2 hard disk take about 9 s.

Some devices do worse than that. When they lose power, they damage data that they confirmed long
before, or data that was not being written at all. No check of recent writes finds such damage,
and it can hit the metadata database as well. dfs cannot protect against such a device. The manual
warns about it, and a metadata backup on another device is the way back.

An alternative bound, the first chunk of the interrupted session, was considered and rejected. A
short session can end abruptly while the device's cache still holds the end of the session before
it, and that bound would never read it.

The flag does not cover a device that is unplugged right after a regular end, before it has
written its cache. The flag is already cleared then. `dfs recovery-check --force` runs the same
check without the flag, for an operator who knows that this happened. Otherwise, only a check of
the whole repository (REQ-INTEGRITY-001) finds such damage.

**When it runs.** Automatically before the next write session on a possibly damaged repository
starts, and as the command `dfs recovery-check`. A read-only operation does not run it and does not
change the state. The write lock is held while it runs. After the check has run and has dealt with
what it found (DESIGN-INTEGRITY-002 in [`damaged-data.md`](damaged-data.md)), it clears the flag.
It marks what it found only after it has read its last window. A stop before that, such as a
Ctrl+C of the ingest that runs it, therefore ends the check between two windows without marking
anything, and the flag stays set.

A device that is gone must not turn every file into a placeholder. If data is missing, the check
therefore looks whether the store as a whole is there. If the directory `data/` is missing or empty,
the check fails without marking anything, the flag stays set, and the write session does not start.

**Deduplication before the check.** No write session starts before the check has run, so no
deduplication can link to data that is still unchecked. This satisfies REQ-INTEGRITY-004 for
recently written data without any change to the deduplication lookups.

**After a restore.** A restore replaces the flag together with the rest of the metadata, in both
directions:

- **A restored state without the flag** drops a check that the replaced state still needed. That
  is safe for the data of the session that ended abruptly. The flag commit comes before every
  other commit of a session, so a metadata backup taken during the session carries the flag. A
  backup without the flag was therefore taken before that session, and it does not reference that
  session's chunks. Its only risk from that session is space that the session overwrote, and the
  validity check of the restore covers exactly that (DESIGN-MAINTENANCE-005 in
  [`stale-backup-detection.md`](stale-backup-detection.md)). The dropped check would also have read
  the newest data of earlier sessions. That data carries the same risk as on a device unplugged
  right after a regular end (see above). The restore reports that it replaces a state with the
  flag set, so that the dropped check does not go unnoticed.
- **A restored state with the flag** runs the check before the next write session, even if the
  replaced state ended regularly. Such a backup was taken while a session was running. Every chunk
  row in it was committed after a sync, so the check normally finds nothing and clears the flag.
  It costs one check.

The check skips chunks and contents that are already marked damaged (DESIGN-INTEGRITY-001 in
[`damaged-data.md`](damaged-data.md)). A restore can mark them before the check runs
(DESIGN-MAINTENANCE-006), and their extended hash never matches the bytes.

## DESIGN-DURABILITY-006: Failed writes and failed syncs
Status: implemented

**A failed chunk write** fails the operation that wrote it. In a mount, that is the one file
operation, and the group continues. An ingest aborts the run, as REQ-INGEST-004 in
[`../../requirements/functional/ingest.md`](../../requirements/functional/ingest.md) requires for a
backend failure, and ends the session regularly with the files imported before. No chunk row exists
for the failed write yet, so nothing in the metadata refers to the bytes that could not be written.
The reserved space stays unused until the session ends.

**A failed sync or a failed commit** means the group cannot be made durable. Earlier groups are not
affected, because each of them was committed only after its own sync succeeded. The session:

1. rolls the open group back,
2. stops writing, because `ByteStore::sync` never retries a failed flush (DESIGN-STORE-008), and
3. reports every file whose changes were in the rolled-back group. A mount uses its failure log
   for this. An ingest reports the files as not imported.

The session keeps the "write session open" flag set, so that the recovery check runs before the
next write session. A device that has failed a flush is not trusted blindly afterwards.

A full device most often shows up this way: as a failed write, or as a failed sync when the file
system allocates space late. Both cases are covered above, which is REQ-RELIABILITY-006. The
recovery check itself reads and does not need free space. Its repairs write only a little metadata.

The in-memory state of the session has to match the rolled-back database. The name cache in
`Locked` and the set of pending files of a mount must not keep entries that the rollback removed.
Stopping the session after a rollback keeps this simple: nothing is written after the rollback.

## DESIGN-DURABILITY-007: How crash safety is tested
Status: implemented

Three levels, from cheap and automatic to manual:

1. **Unit and integration tests** in `cargo test`: the order of bytes, row and commit; the closing
   phase; the checkpoint before the free space is built; a failed write and a failed sync, with a
   fault-injecting store; the session flag and the recovery check.
2. **Power-loss simulation on Linux** with the device-mapper target `dm-flakey`, in
   `performance/scripts/power-loss/`. A loop runs an ingest or a mount on ext4 over a loop device,
   switches the target to dropping every write at a random moment, and remounts. What the device
   holds then is what a power loss at that moment leaves behind. The test then checks that the
   recovery check finds no damage, that every live file matches its hash, and that every file of a
   committed group is complete. ext4 is mounted with `data=writeback,noauto_da_alloc`, so that it
   does not hide a missing `fsync`. A negative control without the store sync must fail. This
   needs root and device-mapper, so it runs on a developer machine, not in `cargo test`. A run of
   200 iterations is recorded in
   [`2026-12-03-julius-power-loss-loop.md`](../../performance/notes/2026-12-03-julius-power-loss-loop.md).

   An alternative with `dm-log-writes` was considered and rejected. It records every write and
   every flush of a run, and a replay tool restores the device to the state at any of them. That
   covers every moment instead of random ones, and it also loses writes that were not flushed.
   But the target is not part of the WSL2 kernel. Using it would need a custom kernel, rebuilt on
   every kernel update. Random moments over many iterations find the same class of ordering
   error, as long as the negative control shows that the loop detects it.
3. **Unplug tests on real devices** on Windows, in `performance/scripts/unplug/`: a device is
   unplugged during an ingest and during a mount, at chosen moments, and checked as in level 2.
   These are manual. They cover Windows, NTFS and a real device with its own cache.

   A device first passes a device check without dfs. It appends blocks to a file and flushes
   after each, and the device is unplugged during that. Every block the flush confirmed must be
   intact afterwards. A device that fails this check cannot tell a fault in dfs from its own
   behaviour, so it is not used for the unplug test. Losing only the very last confirmed write is
   accepted, because the order of everything before it stays intact. The repository then stays
   consistent. It can lose the group committed last, as after a power loss a moment earlier.

   A run on a USB stick is recorded in
   [`2026-12-04-julius-unplug-test.md`](../../performance/notes/2026-12-04-julius-unplug-test.md).
   An SD card in a built-in card reader failed the device check: it destroyed data that it had
   confirmed seconds before. Level 3 covers a USB stick with the default removal policy of Windows.
   A USB hard disk and the removal policy "better performance" are not part of it. The same
   scripts can test such a device, after the device check.

## DESIGN-DURABILITY-008: Metadata files are replaced durably
Status: implemented

`dfs db-backup`, `dfs db-restore` and `dfs create-repo` report success only when a power loss can no
longer undo their result. Creating, renaming and deleting a file changes an entry of its directory.
A sync of the file does not cover that entry, so each of these commands ends with a sync of the
directory.

**A backup is written under a temporary name.** SQLite deletes its rollback journal at the end of
`VACUUM INTO` and does not sync the directory afterwards. After a power loss, the journal can be
back. SQLite then takes the finished backup for an interrupted one and rolls it back to an empty
file. The backup is therefore written as `<name>.dfs-backup-tmp`, renamed to its final name, and the
directory is synced. A journal that comes back has the temporary name, so SQLite does not apply it
to the backup. This holds even if the final sync is not possible or the power fails before it.

**A restore has two sync points.** Before the restored database replaces the live one, its content
is synced, and so is the removal of the old write-ahead log. SQLite would otherwise apply frames of
the old log to the restored database, if a power loss undid the removal but not the rename. The
second sync follows the rename. A restore also removes a journal that an interrupted earlier
restore left behind, because SQLite would roll it back into the new copy.

**A new repository** is synced after the rename of its metadata directory (DESIGN-REPOSITORY-001 in
[`repository-layout.md`](repository-layout.md)). If the command creates the root directory as well,
the parent of the root is synced too.

**Where a directory cannot be synced**, these commands succeed without that sync. Windows refuses it
for a directory on a network share, and a directory can lack the necessary permission. Refusing the
command was considered and rejected: a network drive is a sensible target for a metadata backup, and
the result is complete. Only a power loss shortly afterwards can still undo it. A sync that is
possible but fails is reported as an error.

### Alternative considered and rejected: `synchronous = EXTRA` for the backup

With this setting, SQLite syncs the directory after it has deleted the journal. That closes the gap
only after the sync, not before it, and not where the directory cannot be synced. The temporary name
covers these cases as well.

## DESIGN-DURABILITY-009: `fsync` through a mount has no effect
Status: implemented

A program that calls `fsync` on a file in a read-write mount, or `FlushFileBuffers` on Windows, gets
success as the answer. The data becomes durable only with the end of the group
(DESIGN-DURABILITY-002) or of the session. The manual says so.

This is acceptable for a backup archive. After an abrupt end, the files written last can be missing,
but the repository and all older files are intact. When files are copied or imported, their source
still exists, and the copy can be repeated. Programs that depend on `fsync` during normal work, such
as databases and virtual machines, are not what a mount is for. Block-level access is a non-goal
([`../../requirements/goals-non-goals.md`](../../requirements/goals-non-goals.md)).

The remaining risk is a program that deletes its source after a successful `fsync`. The manual
therefore advises to delete originals only after a regular end of the mount.

### Alternative considered and rejected: an `fsync` that makes the file durable

Such an `fsync` would store the current state of the file, end the group, and wait for both. It
would protect the case above, but its costs are out of proportion for a backup archive:

- Storing a file reads and chunks its whole content. For a large file with frequent `fsync` calls,
  every call would take as long as storing the file anew.
- Every stored state becomes a history entry (DESIGN-MOUNT-011 in
  [`mount-write-path.md`](mount-write-path.md)). States that only exist because of an `fsync` would
  need a rule of their own.
- The end of a group covers all changes, so an `fsync` would also wait for the data of every other
  file that is being written.

This should be reconsidered if moving files into a mount with programs that rely on `fsync` becomes
a common use.

### Alternative considered and rejected: reporting an error

An error would be the more honest answer. However, programs that call `fsync` when they save a file,
such as many editors, would then report that saving failed, although the file is stored shortly
afterwards.

## Left to the implementation

This point does not change the design:

- The Scala migration tool keeps its own batches. It registers chunks whose bytes already exist and
  writes no chunk bytes, so DESIGN-DURABILITY-001 does not apply to it.

## Hazards the design closes

These hazards were found while comparing earlier plans with the write path. Each is closed by one of
the decisions above.

- **A failed chunk write left a chunk row that deduplication kept finding.** Closed by
  DESIGN-DURABILITY-001: the row is only inserted after the bytes are written.
- **A chunk could be found while its bytes were still being written.** Closed by
  DESIGN-DURABILITY-001 for the same reason.
- **Unchecked data was available to deduplication after an abrupt termination.** Closed by
  DESIGN-DURABILITY-005: no write session starts before the check.
- **Freed space could be overwritten before the freeing commit was durable.** Closed by
  DESIGN-DURABILITY-004.
- **A power loss could lose committed groups, not only the open one.** A commit in WAL mode is
  durable only after a sync of the write-ahead log. Closed by DESIGN-DURABILITY-001: every commit
  syncs the write-ahead log. The power-loss loop of DESIGN-DURABILITY-007 checks it.
- **A clean point needed more than a store sync.** In a mount, files still wait in the write cache,
  in memory or in a temporary spill file. Under DESIGN-DURABILITY-001, a file is in the repository
  once the group holding its settled content is committed. Before that, it is lost by an abrupt
  termination like any other part of the open group.
- **The order of chunk rows and bytes was decided twice, differently.** Settled by
  DESIGN-DURABILITY-001 for ingest and mount alike.
