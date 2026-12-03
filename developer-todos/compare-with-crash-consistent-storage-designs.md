# Compare the durability design with other crash-consistent storage systems

**Noted**: 2026-12-03, during the power-loss tests of the crash-safety work (branch
`crash-recovery-requirements`), as a consideration for after that plan.
**Size**: medium/large (confirm with the user first)
**Context**: `docs/design/durable-group-commit.md` (DESIGN-DURABILITY-001 to -007),
`docs/design/stale-backup-detection.md`, `performance/scripts/power-loss/README.md`

The developer's question: DedupFS is a special journaling file system. Could a comparison with
other journaling file systems give tips and tricks that make the code simpler, the file system more
robust, or faster?

DedupFS is closer to a copy-on-write design than to a classic journaling file system. New data goes
to free space and is synced, and only the SQLite commit makes it valid. Live data is never
overwritten. The fitting comparisons are therefore ZFS and btrfs, and even more so deduplicating
backup tools such as restic, borg and Kopia. A broad comparison of many file systems is not the
goal. Most of their mechanisms solve problems that SQLite as the commit authority already solves.

The intended form is a bounded research of about 1 to 2 hours. Its result is a checklist: what
DedupFS already covers, where it has gaps, and which ideas deserve a design document of their own.

Starting points, in the order of expected value:

- **Crash-consistency research.** The ALICE study ("All File Systems Are Not Created Equal",
  OSDI 2014) lists typical wrong assumptions of applications: a missing `fsync` of the directory
  after a file is created or renamed, and assumptions about the atomicity of `rename`. Check the
  store files, the lock file and the metadata backups against that list.
- **fsync error handling** ("fsyncgate", PostgreSQL 2018; "Can Applications Recover from fsync
  Failures?", USENIX ATC 2020). After a failed `fsync`, Linux can mark the pages clean, and a second
  `fsync` then reports success. Check that a sync error in a group commit never leads to a retry
  that is taken as success.
- **ZFS.** Freed blocks are reused only after a few transaction groups ("deferred free"), so recent
  states stay valid without a record. This cannot replace the overwrite record, because metadata
  backups can be arbitrarily old. It may still simplify cases close to the crash. The transaction
  groups of ZFS, bounded by time and size, compare to the group commit. The ZFS intent log (ZIL)
  is relevant if a fast `fsync` through the mount becomes important.
- **ext4/jbd2.** A group costs two flushes: the store sync and the WAL sync with
  `synchronous = FULL`. `journal_async_commit` saves a flush by protecting the commit with
  checksums. The DedupFS counterpart would be to trust the chunk hashes and the recovery check
  instead of the store sync. The negative control of the power-loss loop shows why that is a risky
  trade: the check would have to cover everything since the last truly durable point.
- **restic and borg.** Their data is self-describing, so the index can be rebuilt from the pack
  files (`restic repair index`). The question for DedupFS: is a minimal self-description in the
  store worth it, so that chunks stay findable if the metadata is lost? This relates to
  REQ-INTEGRITY-001 and the metadata backups.
