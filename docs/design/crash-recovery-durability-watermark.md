# Crash Recovery: Store Sync, Durability Watermark, Automatic Backups, Recovery Check

Open design questions for REQ-RELIABILITY-001 and REQ-RELIABILITY-002 in
[`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md),
together with REQ-MAINTENANCE-001/002 (metadata backup and restore) in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md).

The byte store writes chunk bytes through the operating system's cache. A power loss or the removal
of the storage device could therefore lose bytes that the metadata already refers to. The
watermark, the sync points and the recovery check below were ideas to find such damage afterwards.
They are superseded by the decisions in [`durable-group-commit.md`](durable-group-commit.md), which
prevent the damage instead, and are kept for their reasoning. The automatic metadata backup is still
an open idea.

New directory entries are made durable immediately (DESIGN-STORE-007), and the store flushes file
contents on request with `sync()` (DESIGN-STORE-008), both in [`byte-store.md`](byte-store.md).
Every write session ends with a `sync()`. The parts below build on that call.

## Not yet decided: durability watermark

Status: superseded-by DESIGN-DURABILITY-001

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

Status: superseded-by DESIGN-DURABILITY-002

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
[`../../agent-todos/done/ingest-on-slow-removable-media.md`](../../agent-todos/done/ingest-on-slow-removable-media.md).

## Not yet decided: automatic metadata backup

Status: idea

This answers "Automatic metadata backup before a mutating session" in
[`../../requirements/open-questions.md`](../../requirements/open-questions.md) for two cases.

- **At the start of every read-write mount**, before the session writes anything. If the previous
  session ended regularly (DESIGN-DURABILITY-005 in
  [`durable-group-commit.md`](durable-group-commit.md)), the backup is clean.
- **Right after a reclaim, a purge, or a future compaction.** A backup taken right after freeing
  references none of the freed space, so later overwrites of that space do not make it invalid.
  Older backups are checked by DESIGN-MAINTENANCE-005 in
  [`stale-backup-detection.md`](stale-backup-detection.md).
- **Not before `ingest` by default.** An ingest of a few files must stay fast. An option can switch
  it on.
- **Retention is needed**, or the backups fill the disk. One candidate: keep the last N backups plus
  the first backup after each reclaim or purge. Not decided.
- **Cost:** a metadata database of 2 to 3 GB, as expected for the developer's large repository,
  might take 20 to 30 s to copy on the USB hard disk. This is an estimate, not a measurement.
- Every metadata backup records whether it was clean through the "write session open" flag of
  DESIGN-DURABILITY-005.

## Not yet decided: recovery check

Status: superseded-by DESIGN-DURABILITY-005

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

## Open questions about the automatic metadata backup

- Where automatic backups are stored, and the retention numbers.
- How the retention interacts with the horizon of the overwrite record (DESIGN-MAINTENANCE-004 in
  [`stale-backup-detection.md`](stale-backup-detection.md)). The horizon could reach back at least
  to the oldest automatic backup that is kept.
