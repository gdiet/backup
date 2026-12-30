# Maintenance

### REQ-MAINTENANCE-001: Point-in-time metadata backup
Status: agreed
Importance: must

The repository's metadata can be backed up to a self-contained, timestamped snapshot. Doing so
without blocking, or being blocked by, another operation already using the repository at the same
time (see REQ-MAINTENANCE-004: backup itself does not mutate the repository) is desirable wherever
the storage engine actually allows it - not guaranteed here as an unconditional property, left to
design to determine how far it holds in practice.

Rationale: metadata is what makes stored bytes meaningful at all — losing it without a way back
would make the actual stored content effectively unusable, even though the bytes are still there.

### REQ-MAINTENANCE-002: Metadata restore
Status: agreed
Importance: must

The repository's metadata can be restored from a prior backup, recovering the repository to that
backup's point in time. Restoring wholesale-replaces the metadata store, so it is a mutating
operation like any other under REQ-MAINTENANCE-004's concurrent-access safety: no other mutating
operation runs at the same time. REQ-MAINTENANCE-004's read-only-unblocked guarantee does not hold through the actual replace step: a
concurrent read may fail or see an inconsistent result while the store is being swapped - an
accepted, documented limitation, not something this requirement commits to preventing unless an
implementation avoids it at no real cost.

Rationale: a backup that cannot be restored provides no actual safety — this is the other half of
REQ-MAINTENANCE-001.

### REQ-MAINTENANCE-003: Metadata compaction
Status: agreed
Importance: should

Space freed inside the metadata store by past deletions can be compacted back down without
requiring a long exclusive lock on the repository.

Rationale: metadata churn (files added and removed over years of use) should not leave the metadata
store permanently bloated, and reclaiming that space should not cost meaningful downtime.

### REQ-MAINTENANCE-004: Concurrent-access safety
Status: agreed
Importance: must

Only one repository-mutating operation runs against a repository at a time: if such an operation is
already in progress, a second one is refused rather than allowed to proceed. Read-only operations
remain unaffected and unblocked throughout, regardless of whether a mutating operation is currently
running.

Rationale: an operation that physically allocates or relocates stored bytes, or wholesale-replaces
the metadata store, would corrupt the repository if run concurrently with another such operation.
One that only writes metadata would not corrupt the repository this way — the database engine's own
cross-process locking already serializes those. Requiring the same exclusivity for every mutating
operation is nonetheless simpler to reason about than a rule depending on which kind of write is
involved, and it does not rely on that safety margin holding indefinitely as the code changes. An
occasional unnecessary refusal is a far smaller cost than the alternative.

### REQ-MAINTENANCE-005: Local usage logging
Status: agreed
Importance: could

Every operation run against a repository is recorded locally (what ran, which options were used —
not argument values like paths or ids), purely for later review of how the repository has
actually been used. This record stays entirely local and is never transmitted anywhere. See
DESIGN-CLI-005 in [`../../docs/design/usage-log.md`](../../docs/design/usage-log.md) for the
record's exact format and mechanism.

Rationale: knowing which features actually see real use, well after the fact, is what makes it
possible to confidently simplify or remove the ones that do not.

### REQ-MAINTENANCE-006: Wait instead of immediate refusal
Status: agreed
Importance: should

Instead of being refused immediately, a caller can specify a duration to wait for a conflicting
operation (see REQ-MAINTENANCE-004) to finish before being refused.

Rationale: retrying manually after being refused is a routine annoyance for a caller that already
knows the conflicting operation will finish soon (e.g. a scheduled backup script) — waiting once,
up to a bound the caller controls, avoids that without weakening the safety REQ-MAINTENANCE-004
provides.

### REQ-MAINTENANCE-007: Stale-backup warning after reclamation or compaction
Status: superseded-by REQ-MAINTENANCE-009
Importance: must

Restoring a metadata backup warns the user if any operation that may have physically relocated or
invalidated stored bytes — space reclamation and compaction in particular — has run against the
repository since that backup was taken, because the backup's tree entries may then resolve to the
wrong physical bytes.

Rationale: without this warning, restoring an outdated-but-not-obviously-outdated backup after such
an operation would silently read back wrong bytes for some entries, with no symptom pointing at the
cause. This directly undermines the trust REQ-MAINTENANCE-001/002 exist to provide in the first
place — it is not just a convenience gap.

### REQ-MAINTENANCE-008: Manual stale-lock recovery
Status: agreed
Importance: should

A command explicitly checks whether a repository's write lock (REQ-MAINTENANCE-004) is still
actually held and clears it if it is not, without ever removing a lock that genuinely is still
held. This is a separate, explicitly invoked action - REQ-MAINTENANCE-004's refusal on an existing
lock is unconditional on the ordinary path into a repository, regardless of whether that lock
happens to be stale.

Rationale: a lock left behind by a process that exited without releasing it (a crash, a hard kill)
should be recoverable without an operator having to manually delete a file inside the repository
and hope they judged correctly that nothing is actually still using it - a dedicated command can at
least verify that mechanically before acting, and puts the final judgment call where it belongs:
with the operator, not with unattended, automatic behavior.

### REQ-MAINTENANCE-009: A metadata backup is known to be valid or invalid before it is restored
Status: agreed
Importance: must

For every metadata backup, the user can find out whether the stored data that it references was
overwritten since the backup was taken. The answer is one of three:

- **valid**: none of this data was overwritten.
- **invalid**: some of this data may have been overwritten. The answer names the affected files
  that are not deleted, by their paths in the backup. A long list may be shortened to its first
  entries and the total number.
- **unknown**: the repository cannot tell, for example because its record of past overwrites is
  missing or does not belong to the current metadata.

A backup is never reported as valid while referenced data may have been overwritten. The answer is
available as a check on its own, without restoring anything. It also says whether the backup was
taken from a clean repository (REQ-RELIABILITY-003 in
[`../non-functional/reliability.md`](../non-functional/reliability.md)).

A restore (REQ-MAINTENANCE-002) determines the answer before it replaces anything:

- A valid backup is restored.
- An invalid backup is restored only within the limit of REQ-MAINTENANCE-011.
- A backup whose validity is unknown is restored only after the stored data it needs was read and
  compared with its hashes. This turns the answer into valid or invalid. Data that does not match
  or cannot be read counts as affected.

The answer "valid" does not rule out other damage, such as a defect of the storage medium. Finding
such damage is the subject of REQ-INTEGRITY-001 in [`integrity.md`](integrity.md).

Rationale: a metadata backup is most useful right after something went wrong, when the user wants
to fall back to an earlier state as a precaution. In that situation, restoring a backup that
silently resolves some files to overwritten bytes does more harm than not restoring at all. The
user needs a clear answer before deciding, not a general warning that applies to every older
backup.

### REQ-MAINTENANCE-010: The validity check rarely rejects a valid backup
Status: agreed
Importance: should

The check of REQ-MAINTENANCE-009 reports a backup as invalid only when space that holds data the
backup references was freed and then taken for new data. Freed space close to the space actually
written can count as taken. Reclaiming or purging data alone does not make a backup invalid, as
long as the freed space has not been reused. Writing new data does not make a backup invalid as
long as it does not reuse space that the backup references.

This precision holds for every backup that is at most six months old, unless the record of past
overwrites reached its size limit. The software reports that case. An older backup may get the
answer "unknown" instead.

Rationale: a check that declares every backup older than the last purge invalid would be right in
the dangerous case, but it would also reject most backups that are still perfectly usable. A user
who sees false alarms regularly learns to ignore them, which defeats the purpose of the check. A
precise answer needs a record of past overwrites, and that record has to stay small. A backup that
is used as a precaution after a problematic operation is rarely older than a few months.

### REQ-MAINTENANCE-011: A partly invalid backup can still be restored
Status: agreed
Importance: should

The user can tell a restore (REQ-MAINTENANCE-002) how many affected files to accept at most. An
invalid backup (REQ-MAINTENANCE-009) is restored if no more files than that are affected. The
maximum is zero unless the user gives another value. If more files are affected, the restore is
refused and reports the actual number.

Only files that are not deleted count. Each of them is replaced by a zero-byte placeholder, in the
same way and with the same lasting record as REQ-RELIABILITY-005 in
[`../non-functional/reliability.md`](../non-functional/reliability.md) describes. The overwritten
data of deleted files is treated as damaged (REQ-INTEGRITY-004 in [`integrity.md`](integrity.md)),
but does not prevent the restore.

Rationale: a backup is usually only partly affected by later overwrites, often only a few files out
of many. Refusing it as a whole would throw away the rest, which is still usable. A single
unreadable spot on the storage device would make a backup of unknown validity impossible to
restore. A maximum chosen by the user keeps that decision with the user, and the reported number
tells the user what a higher maximum would cost.
