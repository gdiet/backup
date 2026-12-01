# Crash Recovery: Store Sync, Durability Watermark, Automatic Backups, Recovery Check

Open design questions for REQ-RELIABILITY-001 and REQ-RELIABILITY-002 in
[`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md),
together with REQ-MAINTENANCE-001/002 (metadata backup and restore) in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md).

The byte store writes chunk bytes through the operating system's cache. A power loss or the removal
of the storage device can therefore lose bytes that the metadata already refers to. The
parts below work together. They let the software know which data might be affected after such an
event, let the user check it, and always leave a clean metadata backup to fall back on. None of
them is decided yet.

New directory entries are made durable immediately (DESIGN-STORE-007), and the store flushes file
contents on request with `sync()` (DESIGN-STORE-008), both in [`byte-store.md`](byte-store.md).
Every write session ends with a `sync()`. The parts below build on that call.

## Not yet decided: durability watermark

Status: idea

The repository metadata stores a **durability watermark**: the highest chunk id whose bytes are
known to be durable. It is raised only after `sync()` has returned, at the end of a write session
and at the sync points described below.

- **"Possibly damaged" is a single query.** If `MAX(chunks.id)` is above the watermark, the last
  session ended before its bytes were known to be durable. The query is one lookup on the primary
  key.
- **Nothing has to be durable before the first write.** If the commit of a new chunk row is lost,
  the chunk does not exist. If the row survives but its bytes do not, its id is above the
  watermark. If the commit that raises the watermark is lost, the watermark stays lower, which only
  makes the check do more work. All three outcomes are safe.
- **Chunk ids must only grow.** `chunks.id` is an `INTEGER PRIMARY KEY` without `AUTOINCREMENT`
  today. SQLite may then reuse the ids of deleted rows at the top of the table, and a new chunk
  could get an id below the watermark. `AUTOINCREMENT`, or a separate counter, prevents that.
- **Migration:** chunks registered by the Scala migration point at bytes that already exist. The
  migration sets the watermark when it finishes, so these chunks do not count as unchecked.

### Alternative considered and rejected: a separate "dirty" flag

A flag set when a write session opens the repository and cleared after the final `sync()` would
tell the same thing as the watermark comparison. It is redundant, and it is weaker. The "dirty"
value would have to be durable before the first write, otherwise a lost commit could leave the
repository looking clean. It also only says that something might be wrong, not which chunks to
check. The leftover lock file of a crashed session (DESIGN-MAINTENANCE-002 in
[`repository-locking.md`](repository-locking.md)) is a similar signal, but it is gone once
`dfs unlock` removes it. The watermark survives that, and it is part of every metadata backup.

### Alternative considered and rejected: a timestamp per chunk

A modification time per chunk would let a check tool look at "the last few seconds". The
watermark answers the same question exactly, without guessing a time window and without the index
a "newest chunks" query would need. On storage size alone, seconds since repository creation would
not save anything either. SQLite stores integers in 1 to 8 bytes by size. Both Unix seconds and
seconds since creation need 4 bytes until 2038. Milliseconds need 6 bytes, which is 2 bytes more per
chunk, about 6 to 20 MB for 3 to 10 million chunks.

## Not yet decided: sync points

Status: idea

A write session always ends with `sync()` and a raise of the watermark. In addition, it syncs
during the session.

**Why.** With a sync only at the end, a crash leaves everything written since the session started
above the watermark. After a long migration, a large ingest, or a mount that runs for days, that can
be hundreds of GB. The recovery check would have to hash all of it again, although the operating
system has written almost all of it long before. Intermediate syncs mainly bound this uncertainty,
and only secondarily the possible loss. They also cover a storage device that is unplugged during a
mount without unmounting first: if a sync followed the last change, that state is clean.

**Rule.** A sync is due once something was written since the last sync and one of these holds:

- **Amount:** 256 MB of new data since the last sync. This bounds the recovery check to about one
  second of hashing. On the USB hard disk, 256 MB take about 2.5 s to write.
- **Time:** 30 s since the first write that is not yet synced. This covers slow devices, where
  256 MB can take a minute, and small changes through a mount. Linux writes changed data back after
  a similar time anyway, so the sync mostly confirms what is already on the device.
- **Idle:** 2 to 5 s without a new write, mainly in a mount, where pauses after copying a few files
  are typical.

These numbers are starting values, not measurements.

**Cost.** Each sync flushes at most a few data files and commits the watermark once. Because the
operating system writes in the background anyway, little is usually left to flush. The expected
cost on the USB hard disk is well below 1% of the time. This is an estimate. It has to be measured
on the USB hard disk and the USB stick against the roughly 10% that REQ-RELIABILITY-002 allows. With
the removal policy "Quick removal", Windows may already write through, which would make a sync
almost free.

**Threads.** The watermark is not simply `MAX(chunks.id)` at the time of the sync. The chunk row is
committed before its bytes are written, and several workers write at the same time and finish in
any order. If chunk 105 is written but chunk 103 is still in flight, the watermark may only reach
102. The rule:

1. Right before `sync()`, determine the value: the smallest chunk id still being written, minus 1.
   If nothing is in flight, the highest id assigned so far.
2. Run `sync()`.
3. Only then commit exactly that value.

The write path (the settle step of ingest and of a mount) therefore keeps the set of chunk ids it is
currently writing in memory. Writing the bytes before inserting the chunk row would make this
simpler. That order change belongs to the question of larger ingest transactions in
[`../../agent-todos/ingest-on-slow-removable-media.md`](../../agent-todos/ingest-on-slow-removable-media.md).

## Not yet decided: automatic metadata backup

Status: idea

This answers "Automatic metadata backup before a mutating session" in
[`../../requirements/open-questions.md`](../../requirements/open-questions.md) for two cases.

- **At the start of every read-write mount**, before the session writes anything. If the previous
  session ended with the watermark at the top, the backup is clean.
- **Right after a generation change**, that is, after a reclaim, a purge, or a future compaction
  has freed or moved stored bytes (see the generation counter idea in
  [`stale-backup-detection.md`](stale-backup-detection.md)). The backup belongs to the new
  generation, so restoring it is safe. A backup taken before the change is the dangerous kind,
  which is why the stale-backup warning of REQ-MAINTENANCE-007 is still needed for older backups.
- **Not before `ingest` by default.** An ingest of a few files must stay fast. An option can switch
  it on.
- **Retention is needed**, or the backups fill the disk. One candidate: keep the last N backups plus
  the first backup of each generation. Not decided.
- **Cost:** a metadata database of 2 to 3 GB, as expected for the developer's large repository,
  might take 20 to 30 s to copy on the USB hard disk. This is an estimate, not a measurement.
- A backup records whether it was clean, that is, whether the watermark was at the top when it was
  taken.

## Not yet decided: recovery check

Status: idea

A command checks a repository whose newest chunks lie above the watermark. It reads the bytes of
every such chunk again and compares their BLAKE3 hash with the stored hash.

- **Default:** report the affected files, as a list of repository paths.
- **Option:** delete the affected files, and remove the damaged chunks so that deduplication cannot
  reuse them. This matters: a chunk row whose bytes are wrong still matches its hash in the
  metadata, so a later ingest of the same content would link to it and spread the damage.
- When the check finds nothing, or after the option has removed the damage, the command raises the
  watermark to the top.
- Whether a read-write mount or an ingest refuses to start, or only warns, while chunks lie above
  the watermark is not decided.

## Open questions across the parts

- The final numbers of the sync point rule, after measuring the cost of a sync.
- Where automatic backups are stored, and the retention numbers.
- How the store's `sync()` and the watermark commit interact with SQLite's own durability settings.
  The order "sync the store, then commit the watermark" is the only hard rule found so far.

## Gaps the design has to close

These gaps come from comparing the parts above with the current write path. Each one either breaks
the guarantee of REQ-RELIABILITY-004 ("everything below the watermark is undamaged") or one of the
draft requirements REQ-RELIABILITY-003 to REQ-RELIABILITY-006.

- **A failed chunk write leaves a chunk that deduplication keeps finding.** The settle step commits
  the chunk row in its own transaction (`Repository::reserve_and_insert_chunk`) and then writes the
  bytes (`write_ranges` in `crates/cli/src/settle.rs`). If the write fails, for example on a full
  device, the row stays. `content::find_chunk` does not filter it, and nothing deletes a chunk that
  no content references. Every later chunk with the same bytes links to it. A later successful sync
  would also raise the watermark above it. The watermark rule therefore has to treat a chunk whose
  write failed like a chunk still in flight, or the failed chunk has to be removed before the
  watermark passes it.
- **A chunk can be found while its bytes are still being written.** Another settle worker can find
  the committed row and link to it before the first worker has written the bytes. This is harmless
  only while the first write eventually succeeds.
- **Unchecked data is available to deduplication.** Between an abrupt termination and the recovery
  check, chunks above the watermark and contents that use them can be found by `find_chunk` and
  `find_or_create_content`. REQ-RELIABILITY-005 requires that they cannot. Running the recovery check
  before every write session covers this only if no write session can start without it.
- **Freed space can be overwritten before the freeing commit is durable.** With
  `synchronous = NORMAL`, a commit becomes durable at the next WAL checkpoint, not at commit time.
  If a session that freed space (a purge) is killed, its commit may only be in the operating
  system's cache. The next session builds its free space from that state, writes new bytes into
  the freed ranges and syncs them. A power loss then rolls the metadata back to before the purge,
  and the old chunks are live again with overwritten bytes. These chunks lie below the watermark,
  so the recovery check does not see them. A checkpoint before the free space is built closes this:
  with `synchronous = NORMAL`, a checkpoint syncs the WAL and the database file.
- **A clean point needs more than a store sync.** In a mount, written files may still wait in the
  write cache, which lives in memory or in a temporary spill file. A clean point therefore needs an
  empty settle queue, then `sync()`, then the watermark commit, then a checkpoint that makes that
  commit itself durable.
- **The order of chunk rows and bytes is decided twice, differently.** This document accepts that a
  chunk row is committed before its bytes and handles it with the in-flight rule.
  [`../../agent-todos/ingest-group-commit-after-n-operations.md`](../../agent-todos/ingest-group-commit-after-n-operations.md)
  requires that a chunk row never becomes durable before its bytes. One of the two has to be chosen
  for both ingest and mount.
- **The cost of the recovery check is dominated by reading, not hashing.** 256 MB hash in well
  under a second, but reading them from the USB hard disk takes about 2.5 s. The sync point rule
  should be sized by the read speed of the slowest supported device.
- **Restoring a backup also restores the chunk id counter.** With `AUTOINCREMENT`, the counter
  lives in `sqlite_sequence`, which is part of every backup. After a restore, new chunks get ids
  that chunks of the discarded newer state already had. The watermark comparison is not affected,
  because the restored watermark belongs to the restored state. Any mechanism that uses chunk ids as
  a measure of time across backups, as REQ-MAINTENANCE-010 might suggest, has to take this into
  account.
- **The uniqueness of `(length, hash)` blocks storing an intact copy.** `chunks` and `contents`
  both carry `UNIQUE (length, hash)`. A damaged chunk or content that keeps its row, as
  REQ-INTEGRITY-004 requires for data that stays readable, still holds its `(length, hash)` slot. A
  new, intact copy of the same bytes then cannot be inserted. Damaged rows therefore have to leave
  the uniqueness constraint, for example through a damage marker and a partial unique index.
  Re-hashing a damaged chunk to the hash of its current bytes was considered and rejected. It
  bakes a possibly transient read error into the metadata. Its new hash can also collide with an
  existing chunk, for example when the damage zeroed the bytes. And the reuse it would allow, of
  exactly the damaged bytes, has no practical value.
- **A reference ingest bypasses the deduplication lookup.** An ingest with a reference
  (REQ-INGEST-003) takes the `content_id` of a matching reference entry directly
  (`crates/cli/src/ingest.rs`), without `find_chunk` or `find_or_create_content`. Excluding damaged
  data from those two lookups is therefore not enough for REQ-INTEGRITY-004. The reference match
  has to skip damaged content and read the source file again.
