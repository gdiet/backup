# Integrity

### REQ-INTEGRITY-001: Verify stored content against metadata
Status: agreed
Importance: must

Content can be verified on demand, scoped to the whole repository or a specific path, at either of
two depths: a quick check that stored data exists and has the recorded length, or a thorough check
that also re-reads and re-hashes the content to confirm it still matches. Missing or short data,
data that cannot be read, length mismatches, and hash mismatches are reported as distinct problem
categories, as far as the depth can find them, with a result usable at the file level. A thorough
check also reports files whose data was found damaged before and is intact again.

A check of the whole repository includes the metadata store itself. The metadata store can also be
checked alone. Verification also works on a repository that cannot be written to. Its findings are
then reported, but not recorded.

Cost scaling with respect to deduplication is covered separately
by REQ-PERFORMANCE-001 in
[`non-functional/performance.md`](../non-functional/performance.md).

Rationale: a backup system's core promise is that stored data is still what it claims to be - that
needs a way to actually check it, not just assume it. A thorough, hash-verifying check reads every
byte back from disk, which can take a long time over a large repository. That cost should be chosen
deliberately, not paid every time just to confirm data physically exists. The stored data is only
usable through the metadata, so a check that leaves the metadata out would answer only half of the
question. Checking the metadata alone takes a small part of the time. Making thoroughness a depth on
one capability keeps "is my data OK" a single question with an adjustable confidence level, rather
than two separately named tools whose difference needs explaining.

### REQ-INTEGRITY-002: Remediate files affected by missing data
Status: agreed
Importance: should

A file affected by missing or short stored data can be soft-deleted in bulk, optionally leaving a
zero-byte placeholder with the original's last-modified time in its place, so the tree reflects the
loss without requiring manual cleanup entry by entry. This applies only to that one problem
category — content that is present but does not match its recorded hash or length is a different
kind of problem and is not remediated automatically here.

Rationale: once missing data is confirmed unrecoverable, the tree should be able to reflect that
state directly rather than continuing to reference content that is not there. Only missing data is
something this system can safely act on by itself; a mismatch where wrong-but-present data was
found needs investigation, not an automatic response.

### REQ-INTEGRITY-003: Automatic safe-to-purge tracking
Status: agreed
Importance: must

The system always knows, accurately and without requiring manual accounting or a separate repair
step in normal operation, which stored content is no longer referenced by any tree entry and is
therefore safe to purge.

Rationale: this knowledge silently drifting out of sync with what is actually referenced would risk
purging content still in use. It could also mean never being able to reclaim content that is
genuinely unused. Short of either extreme, it would force a purge operation to verify references
itself before trusting anything it deletes, turning what should be a cheap, already-known lookup
into a slow, full-repository scan every time it runs. All three are unacceptable when users are
trusting the system to keep their data safe.

### REQ-INTEGRITY-004: Damaged data is never reused for new content
Status: agreed
Importance: must

Stored data whose bytes may not match their metadata is never reused for new content, as far as
the software knows of the possible damage. This holds for deduplication and for an ingest that
links a file to the content of a matching file in a reference without reading it (REQ-INGEST-003
in [`ingest.md`](ingest.md)). The ingest then reads the source file instead. This covers data that
a check found damaged, whether the recovery check of REQ-RELIABILITY-004 in
[`../non-functional/reliability.md`](../non-functional/reliability.md) or the verification of
REQ-INTEGRITY-001. It also covers recently written data after an abrupt termination or a failure
to make written data durable, from the moment the damage may have occurred until the recovery
check has dealt with it. It holds for chunks and for whole-file content. New content that equals
the original data is stored again, intact.

Data that a restored metadata backup references is reused only once the validity of that backup
is known (REQ-MAINTENANCE-009 in [`maintenance.md`](maintenance.md)). Data that the backup
references but that was overwritten or does not match its hash counts as damaged.

The software does not know of every possible damage. On a device that confirms writes before they
are durable, data lost right after a regular end is not known to be damaged. It stays available for
reuse until a check finds it.

Data that the verification of REQ-INTEGRITY-001 found damaged stays readable. The files that
reference it stay in the tree as they are, unless the user remediates them.

If a later verification reads the data and finds it intact, it no longer counts as damaged. For
example, a missing data file was added again, or a faulty cable was replaced.

Rationale: deduplication links new content to data that is already stored, without reading that
data again. A damaged chunk that stays available for deduplication would silently damage every
later file that contains the same bytes, possibly long after the event that caused the damage.
Damage in older data, such as a bit error on the storage medium or a write by another tool, often
affects only a small part of a file. Keeping such a file readable lets the user recover as much of
it as possible. Excluding the damaged data from deduplication is what keeps the damage from
spreading.
