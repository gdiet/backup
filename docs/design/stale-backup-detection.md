# Backup Validity After Overwrites

Design for REQ-MAINTENANCE-009 to REQ-MAINTENANCE-011 in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md).
Restoring a metadata backup is safe only if no stored bytes that the backup references were
overwritten since it was taken. The decisions DESIGN-MAINTENANCE-004 to DESIGN-MAINTENANCE-006 and
DESIGN-MAINTENANCE-008 at the end of this document detect exactly that. The coarser idea that
comes first is kept for its reasoning and is superseded.

## Not yet decided: how staleness is detected

Status: superseded-by DESIGN-MAINTENANCE-004

No design decision recorded here yet. The gap this leaves is real: metadata backup and restore
(REQ-MAINTENANCE-001/002), space reclamation (`dfs reclaim`, REQ-STORAGE-004) and purge (`dfs del
--purge`, REQ-CLI-003) all exist. Only compaction (REQ-STORAGE-005) does not. A reclaim or purge
frees byte ranges, and the next write session reuses them (DESIGN-STORE-006 in
[`byte-store.md`](byte-store.md)). Until staleness is detected, restoring a backup taken before such
a run can resolve some entries to overwritten bytes without any warning. Only a hash check, such as
`dfs restore --verify`, reveals it.

One candidate approach, worth evaluating fresh against this project's actual implementation rather
than assumed correct: a generation counter held in `repository_settings` (see DESIGN-METADATA-009
in [`metadata-schema-with-contents-table.md`](metadata-schema-with-contents-table.md) for that
table), bumped whenever an operation runs that may have physically relocated or invalidated stored
bytes. A metadata backup stamps the counter's value at backup time. Restore compares the stamped
value against the repository's current one and warns (not refuses) on a mismatch. Not weighed
against alternatives yet, and not assumed to be the answer - named here only so the option is not
lost before this gets picked up.

### Reclamation is the natural arming point, not the eventual overwrite

Reclamation and compaction affect stored bytes differently, but that difference argues for arming
the warning at reclamation time, not against it:

- **Reclamation** only marks a byte range as reusable - it does not itself alter any byte already
  on disk (see REQ-STORAGE-004's own text). But it is the *only* moment that makes a previously
  live, possibly-backed-up byte range eligible for reuse at all - the risk to an existing metadata
  backup is created right there, even though the actual overwrite (if it ever happens) comes later,
  from a separate, ordinary write with no reason to know or care which backups exist.
- **Compaction** actively relocates still-live content as part of the operation itself (see
  REQ-STORAGE-005) - its staleness effect is immediate, at the moment compaction runs.

Both, then, are best treated as arming events in their own right: bumping a shared counter (or
equivalent) at reclamation time itself, not deferred until some later write happens to reuse a
given range. Tracking staleness at the finer granularity of "was this specific reclaimed range
actually reused yet" was the alternative considered here, and is worth naming explicitly as
rejected, not merely undecided. It would require the ordinary store/write path to check, on every
write, whether the range it is about to use might be referenced by some outstanding metadata backup
- a real, ongoing coupling between two otherwise-independent subsystems. This was taken on to
reduce how often a warning fires, without needing to reduce anything else: a false positive here (an
unnecessary warning) is cheap, and a false negative (an undetected stale restore, silently resolving
to wrong bytes) is exactly what REQ-MAINTENANCE-009 exists to prevent. Arming at reclamation time
gets that asymmetry right for free, with a single, simple, well-isolated hook - the fine-grained
alternative would spend real design and implementation complexity buying back a cost (an
occasional, harmless extra warning) this project has no particular reason to minimize.

### Purging a tree entry is also an arming point, on the same terms as reclamation

A purge (REQ-CLI-003's `--purge` case, or reached through the mount under REQ-MOUNT-007) performs
REQ-STORAGE-004's reclaim cascade immediately, scoped to the entry being purged (and, for a
directory, its descendants) - see REQ-CLI-003 in
[`../../requirements/functional/cli-commands.md`](../../requirements/functional/cli-commands.md).
Tracing the actual triggers in
[`metadata-schema-with-contents-table.md`](metadata-schema-with-contents-table.md) shows why this
decision matters here: deleting a `tree_entries` row only fires `tree_entries_ref_count_del`, which
decrements `contents.ref_count` - it does not by itself delete the `contents` row, or cascade down
through `content_chunks`/`chunks`/`chunk_extents`, even once that count reaches zero. Left alone, a
purge would leave every byte range it just orphaned neither freed nor even nominally eligible for
reuse until some later, separate operation walks `ref_count = 0` rows and performs that cascade.
Purge closes that gap itself: after removing the `tree_entries` row(s), it walks any `contents` row
whose `ref_count` it just dropped to zero and performs the same
`contents`/`content_chunks`/`chunks`/`chunk_extents` cascade the bulk reclaim sweep (REQ-STORAGE-004)
performs, just scoped to what that one purge actually orphaned rather than every aged soft-deleted
entry repository-wide - a targeted, small cascade per purge, rather than deferring that work to a
later, separate sweep.

This makes purge exactly as much an arming point for the staleness warning as reclamation is - the
same reasoning under "Reclamation is the natural arming point" above applies to it verbatim, since
purge now performs the identical kind of freeing work, just at a smaller, per-entry granularity
instead of a batched, repository-wide one. Any future implementation of the generation-counter idea
above must bump the counter from both operations, not from the bulk sweep alone.

### Each batch must bump the counter itself, atomically with its own freeing work

Because backup is read-only and REQ-MAINTENANCE-004 leaves it unblocked even while a mutating
reclamation, purge, or compaction run is in progress, a backup can capture a snapshot *during* such
a run, not just before or after it - including between two batches of a bulk reclaim sweep that
commits in several transactions rather than one giant one (likely, for the same
long-exclusive-lock reason REQ-MAINTENANCE-003 already rules out for compaction). Such a backup
stamps whatever counter value was current at that moment, even though some of the run's byte ranges
are already freed by then.

A single bump at the very end of the whole run - as the final batch's last statement, or as a
separate transaction committed right after it - would still be enough to catch *that* case: the
mechanism only has to guarantee `stamped != current` at restore time, not detect staleness the
instant it happens, and the counter is monotonically increasing, so any backup stamped before the
eventual bump still commits necessarily holds a value strictly lower than every `current` value
read afterward, restore included.

What a single end-of-run bump does not survive is the run never reaching its end at all: if the
process loses power (or is killed) after batch A, B, and C have committed - durably, per SQLite's
own guarantees - but before batch D or the planned final bump, and the run is never resumed or
retried, the counter permanently stays at its pre-run value even though A, B, and C's byte ranges
are already freed and durably so. A backup taken before this run then compares as `stamped ==
current` at restore time forever after - not delayed detection, but no detection at all, exactly
the false negative REQ-MAINTENANCE-009 exists to prevent. Deferring the bump to a later transaction
than the freeing work it covers reopens, one level down, the identical gap a naive "bump sometime
after freeing" design has at the level of a single write - it just takes a differently-timed crash
to hit it.

The fix is for every transaction that performs any freeing (or relocating) write to also bump the
counter itself, in that same transaction - never in a separate one, however soon after. Whatever
prefix of a run's batches actually ends up committed, by however abrupt an interruption, the
counter then already reflects exactly that prefix's worth of freed bytes, with no window in which
committed freeing work outruns the counter that is supposed to flag it.

Whether a metadata backup should be allowed to run at all while a mutating session (e.g. a
read-write mount) is active is a separate, still-open question - not decided here. It is already
tracked as an explicit hedge in REQ-MAINTENANCE-001 ("not guaranteed here as an unconditional
property, left to design to determine how far it holds in practice") in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md). One
relevant fact for that question: REQ-MAINTENANCE-004's own concurrent-access safety already rules
out a reclamation run overlapping a mutating mount session in the first place - only one mutating
operation runs against a repository at a time - so the counter can only ever change before or after
such a session, never during it. A backup taken mid-session, itself read-only and so unblocked
under REQ-MAINTENANCE-004, simply captures whatever value was already in effect for that session's
entire duration.

This gets a `DESIGN-...` ID once an approach is actually decided, per this directory's own
[`README.md`](README.md) ID scheme ("assign IDs only once a decision is actually settled") - not
before.

### Why the counter idea above is superseded

A counter bumped at every reclaim or purge reports every older backup as stale, even when none of
the freed space was ever reused. REQ-MAINTENANCE-010 asks for the opposite: a backup is reported as
invalid only when data it references was actually overwritten. The reasoning above rejected
fine-grained tracking for two reasons. It held that false alarms are cheap, but a user who sees
frequent false alarms learns to ignore them. It also held that fine-grained tracking couples the
write path to the backups, but DESIGN-MAINTENANCE-004 below needs no knowledge of backups at all.
The reasoning above about arming points and about bumping in the same transaction as the freeing
work remains correct for a counter. It is just no longer needed.

## DESIGN-MAINTENANCE-004: A record of overwritten store ranges, kept next to the store
Status: implemented

The repository keeps a record of which byte ranges of the store were overwritten, and when. A range
is overwritten when bytes are written below the **high-water mark**, the highest store position
ever written. Writing above the high-water mark overwrites nothing and only raises the mark.

The record lives in `crates/db/src/overwrite.rs`, and the allocator side in
`crates/db/src/space.rs`. It is the file `overwrite-record` in the repository root, next to `data/`
and `meta/`. The name has no extension on purpose: the file is meant for people who know what they
are doing, not for casual viewing. It is a text file with one entry per line and `\n` line endings.
Reading also accepts `\r\n`, so a file that an editor converted stays readable. Every line ends with
an FNV-1a checksum of its text, which is enough to detect a torn or damaged line without a
dependency.

**Identity.** The first line holds a random identity of the record. Every group commit writes it
into the metadata together with the counter (DESIGN-MAINTENANCE-005). A backup whose identity
differs from the record's gets the answer "unknown". If the metadata names a record, and a write
session finds it missing, unreadable or with another identity, the session keeps a damaged file as
`overwrite-record.broken-<time>`, creates a new record with a new identity, and reports it. Every
older backup then gets the answer "unknown", which is the answer for a missing record. Refusing to
write instead was considered and rejected: it would make the repository unusable until a repair
command exists.

**What the record holds:**

- A list of non-overlapping ranges `[start, stop)` of the store's address space, the same
  positions as in `chunk_extents`. Each range carries the sequence number of its latest overwrite.
- The high-water mark.
- The highest sequence number handed out so far, and a time stamp for each sequence number.
- The horizon H, explained below.

A new entry replaces the parts of older entries that it overlaps. Neighbouring entries with the same
sequence number merge. Repeated overwrites of the same place therefore do not make the record grow.

**Who writes it.** Only the allocator (DESIGN-STORE-006 in [`byte-store.md`](byte-store.md)). Before
it hands out space below the high-water mark, it announces the free space ahead of it with a new
sequence number. The announcement lists the gaps in address order, starting at the reservation. It
ends once the listed gaps hold 64 MiB, at the high-water mark, or after 4096 gaps. Each gap is
listed with its own bounds, so an announcement never covers live data. The allocator appends the
announcement to the record as one entry and syncs the record. Only then does it hand out space from
the announced gaps. Later reservations inside announced space need no new entry.

One sync per announcement keeps the cost low, also when the free space is split into many small
gaps. The price is some precision: announced space that is never written counts as overwritten.
Announcing each gap on its own, with a sync for each, was considered and rejected. With many small
gaps, the syncs would cost several times as much as writing the data. Writing several entries and
syncing them together was considered and rejected as well. A crash could then damage an entry in
the middle of the record, not only the last one.

**The high-water mark is durable before it is relied on.** A group commit that references bytes
above the recorded high-water mark first raises the mark in the record and syncs it. This step
belongs to the end of a group (DESIGN-DURABILITY-001 in
[`durable-group-commit.md`](durable-group-commit.md)), after the store sync and before the commit.
Otherwise a lost update could let a later write into that region count as fresh, although committed
data was there.

**Why next to the store and not in the database:**

- A restore replaces the metadata with an older state. A record inside the database would be rolled
  back with it, and backups that are already invalid would look valid again. The record describes
  the physical store, which a restore does not change.
- The record survives the loss of the metadata, which is the situation in which a restore is most
  needed.

**Crash safety.** Every announcement is synced before any byte of the space it announces is
written, so the record never misses an overwrite. Entries carry a checksum. A torn entry at the end
of the record is dropped: none of its space was handed out, because handing out waits for the sync.
A damaged entry anywhere else makes the record unreadable. One crash damages at most the one entry
that was being appended, so a damaged complete entry followed by a torn one makes the record
unreadable as well.

**Compaction.** The file only grows while a write session runs: later announcements of the same
place, the horizon and every new high-water mark make older lines obsolete. When a write session
loads the record and the file holds more than twice as many entries as live ranges plus 1024, the
session rewrites it with only the current state. Each range of an announcement counts as one
entry, and so does every other line. Counting lines instead would let a file of long
announcements grow far beyond twice its necessary size. The factor keeps the file at most about twice
the necessary size. The constant keeps a small file from being rewritten at every session. The
rewrite goes into a new file, which is synced, renamed over the old one, and followed by a sync of
the directory. Storage that does not allow the last step is handled as in DESIGN-STORE-007 in
[`byte-store.md`](byte-store.md).

**Freed space must be durable before it is announced.** The checkpoint of DESIGN-DURABILITY-004
runs before the free space is built, so every commit that freed the space is durable before an
announcement can cover it.

**The horizon.** An entry with sequence number n only matters for backups taken before n. For every
later backup, it describes an overwrite that happened before the backup and is irrelevant. The
record therefore keeps a horizon H and drops every entry with a number up to H:

- **By age, by default:** H moves so that the record covers the last six months, the period of
  REQ-MAINTENANCE-010. The period is fixed.
- **By size, as a safety net:** if the record exceeds an upper limit, H rises until it fits again.
  This only happens after unusually large purges, and the software reports it.

A backup taken at H or later still gets an exact answer. A backup taken before H gets the answer
"unknown".

**Initial high-water mark.** The first write session that finds no record creates it, with the
high-water mark at the end of the highest extent. For a new repository this is zero. For a
repository migrated from Scala, it is the end of the highest migrated extent, so every gap that the
migration left behind counts as overwritten when it is reused. Neither repository creation nor the
migration tool needs a step of its own for this. Every write session also raises the mark to the
end of the highest extent when it starts, so a mark that a crash left too low is corrected before
any space is handed out.

**Other writers below the high-water mark.** A future compaction of the store (REQ-STORAGE-005)
moves live data into freed space. It announces its target ranges in the same way.

### Alternative considered and rejected: merging neighbouring entries to bound the size

Merging neighbours and keeping the higher number bounds the record, but it makes the answers for
backups between the two numbers imprecise. The horizon keeps every answer within it exact and only
limits how old a backup can be.

### Alternative considered and rejected: a counter bumped at the first reuse

A counter bumped when a session first reuses freed space is barely more precise than a counter
bumped at the reclaim. The allocator takes the first gap, so the next write session after a purge
almost always reuses freed space. It also cannot name the affected files, which a partial restore
needs.

## DESIGN-MAINTENANCE-005: The validity check
Status: implemented

The check is `db::check_backup` in `crates/db/src/validity.rs`, and `dfs db-check-backup` reports
it.

The repository settings hold the **overwrite counter**: the highest sequence number of the record
known to this metadata state. Every group commit writes the record's highest sequence number into
it, in the same transaction. A metadata backup is a snapshot of committed metadata, so it carries
the counter value c of its own state.

The check of a backup with counter value c:

1. If the record is missing or unreadable, the answer is **unknown**.
2. If the current metadata names another record identity, or its counter is greater than the
   record's highest sequence number, the record does not belong to the current metadata. It
   belongs to another repository state, or it was put back to an older copy of itself. The answer
   is **unknown** for every backup. A write session replaces such a record, because it would hand
   out sequence numbers again that the metadata already counts as known. If the current metadata
   cannot be read, or names no record, this step is left out.
3. If the backup names another record identity, the answer is **unknown**. A backup that names no
   identity was taken before the record existed.
4. If c is lower than the horizon H, or greater than the record's highest sequence number, the
   answer is **unknown**.
5. Otherwise, the check intersects the backup's `chunk_extents` with the record's entries whose
   sequence number is greater than c. Both are sorted by position, so this is one merge pass.
6. No overlap: **valid**. Otherwise: **invalid**, and the overlapping extents lead to the affected
   chunks, contents and live files of the backup.

An unknown answer also names how much a verification would read (DESIGN-MAINTENANCE-008).

The check leaves out chunks that no content links. A restore deletes them from the backup in any
case (DESIGN-STORE-009 in [`byte-store.md`](byte-store.md)), so an overwrite of their ranges
affects nothing.

The answer also reports the backup's "write session open" flag (DESIGN-DURABILITY-005), which tells
whether the backup was taken from a clean repository.

**Why no overwrite is missed.** A backup references a range with its old bytes only if it was taken
before that range was freed. Every announcement that covers the range comes after the freeing, so
its sequence number is greater than every number the backup's state can know. A backup that
references the new bytes of announced space does so through chunk rows that were committed in a
group, and that group commit wrote a counter value at least as high as the announcement.

**Why the counter is in the database.** `dfs db-backup` may run in another process while a mount
writes. A value read from the record separately from the snapshot would race with it: read before
the snapshot, it causes false alarms, and read after it, it can miss an overwrite. The counter in
the same transaction as the chunk rows is always consistent with the snapshot.

**After a restore,** the restored counter is lower than the record's highest number. New
announcements continue from the record, not from the counter, and the next group commit sets the
counter again. The high-water mark stays in the record and does not move back.

## DESIGN-MAINTENANCE-006: Restoring a partly invalid backup
Status: implemented

The restore is `db::restore_metadata` in `crates/db/src/lib.rs`, with the options
`--max-affected-files` of `dfs db-restore`.

A restore runs the validity check before it replaces anything. It accepts a maximum number of
affected files, zero by default. A backup whose answer is "unknown" is restored only after a
verification turned the answer into valid or invalid (DESIGN-MAINTENANCE-008).

A restore lets the restored metadata name the current record, with its highest sequence number as
the counter. The next group commit would write the same values. Without this, a backup that names
an older record would make the next write session replace the current one, as if it were damaged.
Every other backup would then lose its answer. A record that does not belong to the replaced
metadata is the exception (DESIGN-MAINTENANCE-008).

The check and the marking run on the copy of the backup that is about to replace the live
metadata. If the backup is invalid and affects no more files than the maximum, the restore, in one
transaction on that copy:

- marks the affected chunks and contents as damaged (DESIGN-INTEGRITY-001 in
  [`damaged-data.md`](damaged-data.md)),
- replaces the affected files by placeholders and records them as damage events of the restore
  check (DESIGN-INTEGRITY-002 in [`damaged-data.md`](damaged-data.md)).

Only then does the copy replace the live metadata. If more files are affected, the restore changes
nothing, reports the number and lists the first affected files.

The affected chunks stay referenced by the soft-deleted originals, so the allocator does not hand
out their ranges again until a purge frees them.

## DESIGN-MAINTENANCE-008: Verifying a backup whose validity is unknown
Status: implemented

When the overwrite record cannot answer, a restore reads the data of the backup and compares it
with its hashes. `dfs db-restore` takes the option `--verify` for this. The verification runs only
when the answer is "unknown". A valid or an invalid answer is already exact and needs no reading.

Without `--verify`, a restore refuses an unknown backup. `dfs db-check-backup` reports it as
unknown. Both name the number of chunks and bytes that a verification would read, so the user can
judge its cost before starting it. If nothing needs to be read, the answer is "valid" without the
option. Restoring an unknown backup as it is, without reading anything, was considered and
rejected. The restored chunk rows would be unmarked. Deduplication would then link new files to
data that may have been overwritten, which REQ-INTEGRITY-004 forbids.

**Only the restore verifies.** The restore holds the write lock, so nothing writes to the store
while it reads. Its result is kept in the restored metadata: the copy that replaces the live
metadata names the current record, so the record answers for every later backup of it. A
verification as part of `dfs db-check-backup` was considered and rejected. That command holds no
lock, so a write session can reuse space while it reads. Its result would then be lost, or, if kept
in a verified copy of the backup, it could report overwritten data as valid. A write session
announces free space ahead of its reservations and writes into announced space without a new
entry. A record created after a backup also does not cover the part of the store above its first
high-water mark. Both let an overwrite during or after such a verification escape the record.

**What is read.** The candidates are the chunks of the backup that a content links, marked chunks
included. The others are deleted by a restore in any case (DESIGN-STORE-009 in
[`byte-store.md`](byte-store.md)). A candidate is skipped if the live metadata has an unmarked chunk
that a content links, with the same length, the same hash and the same extents in the same order.
The data of such a chunk was written and is still referenced, so nothing overwrote it. An unlinked
live chunk does not count, because the record answers only for linked chunks. A marked candidate
carries the extended hash and never matches, so it is always read.

The shortcut applies only if the live metadata can be trusted:

- It is readable, and its "write session open" flag is clear (DESIGN-DURABILITY-005). Otherwise it
  may itself reference damaged data.
- It names the current record, and the record answers "valid" for it. Otherwise it may reference
  overwritten data, for example after a metadata file was copied into the repository by hand.

The record is read first, then the live metadata in one read transaction. The shortcut compares
content, never chunk ids. A restore copies the backup as it is, and chunk ids continue from the
restored state. The same id can therefore name different data in the backup and in the live
metadata.

The amount read grows with the data that changed between the backup and the live state, not with
the size of the repository. For a backup that is older than the horizon or that names another
record, this is usually a small part of the repository. If the live metadata is lost, which is the
usual reason for a restore of an unknown backup, it is the whole backup. The restore therefore
reports its progress while it reads. It lists all candidates before it reads the first one, and
reads them in the order of their position in the store, so that the reads are mostly sequential.
The list is held in memory.

**Who reads.** The `db` crate does not read the store. The caller passes a verifier that reads the
extents of one chunk, hashes them and compares the hash. The CLI uses the same function as the
recovery check (DESIGN-DURABILITY-005). Bytes missing from the store count as a mismatch.

A chunk that cannot be read counts as a mismatch as well, and the answer reports such chunks
separately. Ending the verification at a read error was considered and rejected. A permanent read
error, such as a defective sector, would then make the backup impossible to restore, in exactly the
situation a restore is meant for. The user sees that the cause was a read error, not overwritten
data. After a temporary error, the user restores again. After a permanent one, the user accepts the
affected files as placeholders.

A store that is not there at all is a different case. If the directory `data/` is missing, cannot be
listed or is empty, for example because its device is not mounted, the restore fails and changes
nothing. Otherwise a high maximum of affected files would turn every file into a placeholder. The
restore looks at `data/` after each chunk that mismatches or cannot be read.

**What a mismatch does.** The mismatched chunks lead to their contents and live files, as for an
invalid answer of DESIGN-MAINTENANCE-005. The answer is then "invalid", and the restore deals with
it as DESIGN-MAINTENANCE-006 describes, with the same maximum of affected files. A marked chunk that
mismatches is not marked again, but the live files of its contents still become placeholders. A
marked chunk that matches keeps its mark: the verification confirms only that its bytes are those
of its hash now, not why it was marked.

**More affected files than the maximum.** The restore refuses, reports the number and lists the
first affected files, as for an invalid answer of the record. The result of the verification is
then lost, and a second restore with a higher maximum reads the data again. The user avoids this by
giving the maximum that is acceptable together with `--verify`, before the reading starts. Asking
at a terminal whether to accept the affected files was considered and rejected. No other command
reads input from the user. The restore would hold the write lock while it waits for an answer, and
it would behave differently in a script. Keeping the result of a refused verification for a later
restore was considered and rejected as well. The write lock is free between the two restores, so
the kept result could miss overwrites, for the same reasons as a verification without the lock.

**A record that does not belong to the live metadata.** The record is an older copy of itself if a
metadata state that names it knows a higher sequence number than the record holds. The record is
foreign if the live metadata names another record. In both cases it can miss overwrites that the
live metadata already counts as known. The check compares the record with the backup and with the
live metadata, if it is readable, and answers "unknown" in all these cases. A backup that is
checked against such a record could otherwise be reported as valid although its data was
overwritten.

A restore after such an answer does not let the copy adopt the record. The copy names the record
with a counter one above the record's highest sequence number. The next write session then replaces
the record, as it does for the live metadata in this case (DESIGN-MAINTENANCE-004), and every other
backup gets the answer "unknown". The restore says so. For a foreign record, the restored metadata
thus counts the record as older than itself, and the next write session names it as older. Every
other restore adopts the current record as DESIGN-MAINTENANCE-006 describes: after a verification,
the copy accounts for every overwrite that happened before it.

If the live metadata is lost, an older copy of the record can be recognized only by a backup whose
counter is higher than the record's. A record that a device put back to an earlier state, together
with the metadata, is the case of a device that loses confirmed writes (REQ-RELIABILITY-001), which
the check does not cover.

**What the answer reports.** For an unknown answer, the number of chunks and bytes a verification
would read. After a verification, the number it read, the number of mismatches, and the number of
chunks that could not be read.
