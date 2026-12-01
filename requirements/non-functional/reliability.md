# Reliability

### REQ-RELIABILITY-001: The repository as a whole survives abrupt termination
Status: agreed
Importance: must

An abrupt termination does not make the repository as a whole unusable. Abrupt termination means
a kill signal, a power loss, or the removal of the storage device while the software is using it.
To the best of the project's knowledge, no sequence of such events destroys the metadata database
or makes the file tree unreachable. A sequence that is later found to do so is a defect, not an
accepted limitation.

Changes that were not yet durable at the time of the termination may be lost. The next start of
the software finds a consistent repository that reflects an earlier point in time.

Rationale: the metadata database is the only way to reach the stored content. Losing it loses the
whole archive, which is a far larger harm than losing the last few changes. Removable storage in
particular is unplugged during use often enough that this case must be planned for.

### REQ-RELIABILITY-002: A stronger guarantee for individual data is bought only at a bounded performance cost
Status: agreed
Importance: should

Beyond REQ-RELIABILITY-001, an abrupt termination may in rare cases damage a small amount of
individual data. High performance takes precedence over closing this gap completely. A design that
closes the gap in addition to high performance is preferred. Such a design may cost about 10% of
the maximum attainable performance. It does not cost 50% or 90%.

Rationale: the guarantee in REQ-RELIABILITY-001 protects the repository as a whole. The remaining
risk concerns a few data items after a rare event. Paying a large share of the throughput on every
run for that remaining risk is a poor trade for a tool whose usability on slow storage is itself a
goal (REQ-PERFORMANCE-004 in [`performance.md`](performance.md)). A small, bounded price is
acceptable because it buys a stronger statement about the archive.

### REQ-RELIABILITY-003: The repository knows whether it is clean or possibly damaged
Status: draft
Importance: must

The repository always records whether all data written to it is known to be durable. A write
session that ends regularly leaves the repository **clean**. A write session that ends abruptly
leaves it **possibly damaged** until the recovery check of REQ-RELIABILITY-004 has run. Abrupt
termination has the same meaning as in REQ-RELIABILITY-001.

The user can see the state of a repository at any time. Every command that opens a possibly
damaged repository says so. A read-only operation does not change the state. Removing a stale lock
(REQ-MAINTENANCE-008 in [`../functional/maintenance.md`](../functional/maintenance.md)) does not
change it either.

Every metadata backup (REQ-MAINTENANCE-001 in
[`../functional/maintenance.md`](../functional/maintenance.md)) records the state the repository
was in when the backup was taken.

Rationale: REQ-RELIABILITY-001 and REQ-RELIABILITY-002 accept that an abrupt termination may damage
a small amount of recent data. That is only acceptable if the damage does not stay unnoticed. A
user who knows that a repository is clean can rely on it, for example before copying it or before
taking a backup. A user who knows that it is possibly damaged knows that a check is due.

### REQ-RELIABILITY-004: The recovery check only examines recent writes
Status: draft
Importance: must

A recovery check finds the damage an abrupt termination may have caused. It examines only the data
written after the last point at which all written data was known to be durable. All data written
before that point is known to be undamaged by the termination, without examining it.

The repository reaches such points regularly during a long write session, not only at its end. A
recovery check therefore takes seconds, not hours, also after a mount session that ran for days or
after a large ingest. The cost of reaching these points stays within the budget of
REQ-RELIABILITY-002.

The recovery check runs automatically before the next write session on a possibly damaged
repository starts. It can also be run on its own. Once it has run and has dealt with what it found
(REQ-RELIABILITY-005), the repository is clean again.

The recovery check is not a general integrity check. Damage that is unrelated to an abrupt
termination, such as a defect of the storage medium, is the subject of REQ-INTEGRITY-001 in
[`../functional/integrity.md`](../functional/integrity.md).

Rationale: a check that has to read the whole repository after every unplugged disk would take
hours on a large repository and would in practice be skipped. A check that is bounded by the amount
of recent writes is cheap enough to run every time, and running it automatically before the next
write means that it cannot be forgotten.

### REQ-RELIABILITY-005: Damaged data is never reused by deduplication
Status: draft
Importance: must

After an abrupt termination or a failed write, stored data whose bytes may not match their
metadata is never reused by deduplication for new content. This holds for chunks and for whole-file
content, and it holds from the moment the damage may have occurred until the recovery check of
REQ-RELIABILITY-004 has dealt with it. New content that equals such data is stored again, intact.

The recovery check reports every file that references damaged data, by its repository path. Such a
file may stay in the tree as it is, or be soft-deleted in the way REQ-INTEGRITY-002 in
[`../functional/integrity.md`](../functional/integrity.md) describes for missing data. Damaged data
found by the recovery check is the expected trace of an abrupt termination, so a hash mismatch found
there may be remediated in the same way as missing data.

Rationale: deduplication links new content to data that is already stored, without reading that
data again. A damaged chunk that stays available for deduplication would silently damage every
later file that contains the same bytes, possibly long after the event that caused the damage. A
damaged file that stays in the tree affects only that file, which the user knows about from the
report.

### REQ-RELIABILITY-006: A full storage device is handled like an abrupt termination
Status: draft
Importance: could

A write that fails while the software is running, in particular because the storage device is full,
leaves the repository in the same state an abrupt termination at that moment would leave: it is
possibly damaged in the sense of REQ-RELIABILITY-003, and REQ-RELIABILITY-004 applies. The recovery
check may need free space on the storage device. Until enough space is available, it reports what
it needs instead of running, and the repository stays possibly damaged.

Rationale: a full removable device is a common event during a large backup. Treating it with the
same mechanism as an abrupt termination avoids a second, separately tested recovery path.
REQ-RELIABILITY-005 already protects deduplication in this case. This requirement adds the clean
recovery afterwards.
