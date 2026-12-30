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

## Done on 2026-12-30

The comparison was done from the sources listed at the end, the code at c5845cb6, system call traces
of the main commands on Linux, and simulated power losses. The group commit itself holds up. The
gaps lie around it: in backups, restores, and `fsync` through a mount. They are described with their
suggested remedies in
[`../../agent-todos/crash-consistency-gaps-from-the-comparison.md`](../../agent-todos/crash-consistency-gaps-from-the-comparison.md)
as G1 to G8.

### Covered

| Known problem or technique | Source | DedupFS |
| --- | --- | --- |
| A new file is lost because its directory was not synced | ALICE | Data files and their directories: every created entry is followed by a sync of its parent directory. |
| An append leaves garbage at the end of a log | ALICE | The overwrite record has a checksum per line. SQLite checks the frames of its log. |
| Data reaches the device after the commit that refers to it | ALICE, jbd2 | The store sync precedes the commit. The trace confirms the order. |
| A failed `fsync` is retried and taken as success | PostgreSQL, ATC 2020 | The first failure is remembered, the group is rolled back, and the session stops writing. |
| Freed space is overwritten while an earlier state still needs it | ZFS | Freed space is reused in a later session at the earliest, after a checkpoint. ZFS waits for two transaction groups. |
| An old backup refers to space that was reused | restic, Kopia | The overwrite record answers this exactly. Kopia relies on waiting times. |
| Commits are grouped by time and size | ZFS, btrfs, ext4 | 256 MiB, 30 s, or 5 s idle. ZFS and ext4 use 5 s, btrfs 30 s. |
| The "WAL-reset" bug of SQLite can damage a database | SQLite | Fixed in SQLite 3.51.3. The bundled version is 3.54.1. |
| A stale lock blocks the repository after a crash | restic | `dfs unlock`. A lock file lost in a power loss does no harm, because its process is gone too. |

### Gaps

| | Gap | Weight |
| --- | --- | --- |
| G1 | A finished metadata backup can be unusable after a power loss | high, simulated |
| G2 | `fsync` through a mount reports success without effect | high, tested |
| G3 | `dfs db-restore` does not sync its last steps | medium, simulated |
| G4 | `dfs create-repo` does not sync its last rename | low |
| G5 | `dfs restore` does not sync the restored files | low |
| G6 | A background write error can be missed on Linux | low, not tested |
| G7 | The page cache hides the device state after a failed flush | low |
| G8 | No command checks the metadata database itself | medium |

G1, G3 and G4 were fixed on the same day (DESIGN-DURABILITY-008). Testing that fix showed one more
gap, G9: a repository on a Windows network share could not be written to. It was fixed as well
(DESIGN-STORE-007). For G2, the developer decided to leave `fsync` without effect and to document it
(DESIGN-DURABILITY-009).

One more defect turned up in a control run and is fixed: on Linux, a mount with a relative
`--repository` path lost everything that was written through it, and a relative `--spill-directory`
failed as soon as it was needed. libfuse changes the working directory to `/`. The tests are in
`crates/cli/tests/relative_path_mount.rs`.

### Ideas

- **Considered and rejected: an effective `fsync` through the mount** (G2). Its costs are out of
  proportion for a backup archive. DESIGN-DURABILITY-009 in
  [`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md) holds the
  reasons, and says when to reconsider.
- **Worth a decision: an automatic metadata backup.** The idea is already in
  [`../../requirements/open-questions.md`](../../requirements/open-questions.md). The comparison
  adds an argument: restic, borg and Kopia can rebuild their index from the data files, and ZFS and
  btrfs by default keep more than one copy of their metadata. DedupFS has one copy, and a backup
  only if the user thinks of it.
- **Worth a requirement: partial verification.** `restic check --read-data-subset`, `borg check
  --max-duration` and `kopia snapshot verify --verify-files-percent` spread the reading of a large
  repository over many runs. This belongs to the verification command of REQ-INTEGRITY-001.
- **Not worth it: self-describing data in the store.** A pack of restic lists the blobs it contains,
  and directory listings are stored as blobs too, so names survive as well. In DedupFS, the same
  header would only give back anonymous chunks, because names and the order of the chunks are in the
  metadata alone. It would also change a data layout that is taken over unchanged from migrated
  repositories. An automatic metadata backup gives back more for less.
- **Not worth it: saving the store sync with checksums**, as `journal_async_commit` does. The reason
  in the description above still holds.
- **Not worth it: a waiting time before space is reused.** The overwrite record already gives an
  exact answer.
- **Not worth it: `synchronous = EXTRA` for the repository database.** SQLite documents no
  difference to `FULL` in WAL mode.

### Not examined

No real power loss was caused, and nothing was tested on Windows, btrfs or XFS. The documentation of
borg and Kopia says nothing about `fsync`, so their behavior in a power loss remains open.

### Sources

- Pillai et al.,
  [All File Systems Are Not Created Equal](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai),
  OSDI 2014 (the ALICE study)
- Rebello et al.,
  [Can Applications Recover from fsync Failures?](https://www.usenix.org/conference/atc20/presentation/rebello),
  USENIX ATC 2020
- PostgreSQL wiki, [Fsync Errors](https://wiki.postgresql.org/wiki/Fsync_Errors)
- SQLite: [VACUUM](https://sqlite.org/lang_vacuum.html), [WAL](https://sqlite.org/wal.html),
  [How To Corrupt](https://sqlite.org/howtocorrupt.html), [PRAGMA](https://sqlite.org/pragma.html)
- OpenZFS: [`txg.h`](https://github.com/openzfs/zfs/blob/master/include/sys/txg.h),
  [`zfs.4`](https://openzfs.github.io/openzfs-docs/man/master/4/zfs.4.html),
  [`zfsprops.7`](https://openzfs.github.io/openzfs-docs/man/master/7/zfsprops.7.html)
- btrfs: [mount options](https://btrfs.readthedocs.io/en/latest/btrfs-man5.html),
  [`mkfs.btrfs`](https://btrfs.readthedocs.io/en/latest/mkfs.btrfs.html)
- Linux: [ext4](https://www.kernel.org/doc/html/latest/admin-guide/ext4.html),
  [jbd2](https://www.kernel.org/doc/html/latest/filesystems/ext4/journal.html)
- restic: [design](https://restic.readthedocs.io/en/stable/100_references.html),
  [repositories](https://restic.readthedocs.io/en/stable/045_working_with_repos.html); borg:
  [data structures](https://borgbackup.readthedocs.io/en/stable/internals/data-structures.html),
  [check](https://borgbackup.readthedocs.io/en/stable/usage/check.html); Kopia:
  [consistency](https://kopia.io/docs/advanced/consistency/),
  [maintenance](https://kopia.io/docs/advanced/maintenance/)
