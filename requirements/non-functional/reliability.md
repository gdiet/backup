# Reliability

### REQ-RELIABILITY-001: The repository as a whole survives abrupt termination
Status: agreed
Importance: must

An abrupt termination does not make the repository as a whole unusable. Abrupt termination means
a kill signal, a power loss, or the removal of the storage device while the software is using it.
To the best of the project's knowledge, no sequence of such events destroys the metadata database
or makes the file tree unreachable. A sequence that is later found to do so is a defect, not an
accepted limitation.

The guarantee assumes a storage device that keeps the data it has confirmed as written. A device
that damages such data, for example data it confirmed seconds before it was unplugged, can damage
the repository in a way that no software can prevent. Such damage is not a defect of DedupFS. A
device that loses only the last write it confirmed still leaves a consistent repository. The
repository may then lack the changes committed last.

Changes that were not yet durable at the time of the termination may be lost. The next start of
the software finds a consistent repository that reflects an earlier point in time. A long write
session makes its changes durable regularly, not only at its end, so an abrupt termination loses
only recent changes. The cost of this stays within the budget of REQ-RELIABILITY-002.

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
Status: agreed
Importance: must

The repository always records whether all data written to it is known to be durable. A write
session that ends regularly leaves the repository **clean**. A write session that ends abruptly
leaves it **possibly damaged** until the recovery check of REQ-RELIABILITY-004 has run. Abrupt
termination has the same meaning as in REQ-RELIABILITY-001. A write session is an ingest or a
read-write mount. Once it has changed the repository, the repository counts as possibly damaged
until the session ends regularly.

The state reflects what the software knows. A device that confirms writes before they are durable
can still lose data of a session that ended regularly, if it loses power right after. The state
does not show that. REQ-RELIABILITY-004 lets the user run the check anyway.

The user can see the state of a repository at any time. Every command that opens a possibly
damaged repository says so. A read-only operation does not change the state. Removing a stale lock
(REQ-MAINTENANCE-008 in [`../functional/maintenance.md`](../functional/maintenance.md)) does not
change it either. A metadata restore (REQ-MAINTENANCE-002 in
[`../functional/maintenance.md`](../functional/maintenance.md)) sets the state that the backup
recorded. It says so when it replaces a possibly damaged state, because the recovery check that was
due then no longer runs.

Every metadata backup (REQ-MAINTENANCE-001 in
[`../functional/maintenance.md`](../functional/maintenance.md)) records the state the repository
was in when the backup was taken.

Rationale: REQ-RELIABILITY-001 and REQ-RELIABILITY-002 accept that an abrupt termination may damage
a small amount of recent data. That is only acceptable if the damage does not stay unnoticed. A
user who knows that a repository is clean can rely on it, for example before copying it or before
taking a backup. A user who knows that it is possibly damaged knows that a check is due.

### REQ-RELIABILITY-004: The recovery check only examines recent writes
Status: agreed
Importance: must

A recovery check finds the damage an abrupt termination may have caused. It examines the most
recently written data, also data of earlier write sessions, and reads further back as long as it
finds damage. On a device that keeps what it confirmed as written, an abrupt termination damages
nothing that the repository refers to. The check is there for devices that confirm writes before
they are durable. Such a device usually loses its newest writes.

The amount the check reads does not grow with the size of the repository or with the length of the
write session. A recovery check therefore takes seconds, not hours, also after a mount session that
ran for days or after a large ingest.

The recovery check runs automatically before the next write session on a possibly damaged
repository starts. It can also be run on its own. Once it has run and has dealt with what it found
(REQ-RELIABILITY-005), the repository is clean again. After a regular end, the repository is clean
and no check runs on its own. A user who knows that the device was unplugged or lost power right
after a regular end can still run the check.

The recovery check is not a general integrity check. Damage that is unrelated to an abrupt
termination, such as a defect of the storage medium, is the subject of REQ-INTEGRITY-001 in
[`../functional/integrity.md`](../functional/integrity.md).

Rationale: a check that has to read the whole repository after every unplugged disk would take
hours on a large repository and would in practice be skipped. A check that is bounded by the amount
of recent writes is cheap enough to run every time, and running it automatically before the next
write means that it cannot be forgotten.

### REQ-RELIABILITY-005: Files with damaged recent data are replaced by placeholders
Status: agreed
Importance: must

The recovery check of REQ-RELIABILITY-004 deals with every live file that references damaged
recently written data before the next write session starts. Such a file is soft-deleted and a
zero-byte placeholder with the original's modification time takes its place, in the way
REQ-INTEGRITY-002 in [`../functional/integrity.md`](../functional/integrity.md) describes for
missing data. The soft-deleted original stays readable as far as its data is intact.

The repository keeps a lasting record of every file the recovery check found, with its repository
path and what was done to it. The user can list this record at any later time, unless a metadata
restore returns the repository to a state from before the finding.

Rationale: damage among recently written data is the expected trace of an abrupt termination. It is
not an unexplained defect that needs investigation first, unlike a hash mismatch in older data
(REQ-INTEGRITY-002). A placeholder makes the loss visible in the tree. A damaged file that stays in
place looks intact, and reading or restoring it returns damaged bytes without any notice. The
soft-deleted original still keeps whatever is intact, for a user who needs it. Because the
placeholder has a different size than the original, the next ingest that uses an earlier ingest as
a reference (REQ-INGEST-003 in [`../functional/ingest.md`](../functional/ingest.md)) reads the
source file again. A regular backup run therefore repairs the file without any extra step. The
recovery check usually runs unattended, before a mount or an ingest, so its findings have to stay
available after its output has scrolled away.

### REQ-RELIABILITY-006: A full storage device does not damage the repository
Status: agreed
Importance: could

A write that fails while the software is running, in particular because the storage device is
full, fails the operation that made it. An ingest stops. In a read-write mount, the file whose data
could not be stored is lost and reported, and the mount refuses further changes of file content.
The repository stays consistent. Data written before stays intact, and nothing in the repository
refers to the data that could not be written.

Some file systems report a full device only when written data is made durable. A failure at that
point loses the changes that were not yet durable, and the software reports the affected files. The
repository is then in the state an abrupt termination at that moment would leave: it is possibly
damaged in the sense of REQ-RELIABILITY-003, and REQ-RELIABILITY-004 applies. If the recovery check
cannot record its findings because the device is still full, it fails, and the repository stays
possibly damaged.

Rationale: a full removable device is a common event during a large backup. A failed write changes
nothing that the repository refers to, so a recovery check after it would find nothing to repair. A
failure to make data durable can affect data written before as well. It therefore uses the same
mechanism as an abrupt termination, which avoids a second, separately tested recovery path.
REQ-INTEGRITY-004 in [`../functional/integrity.md`](../functional/integrity.md) already protects
deduplication in this case. This requirement adds the clean recovery afterwards.
