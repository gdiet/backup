# First Release

What the first release contains, what comes later, and what is not planned. The goals behind the
sorting are in [`../requirements/goals-non-goals.md`](../requirements/goals-non-goals.md). The
release delivers the current range of functions in a dependable state. It adds new functions only
where the core or the parity with the predecessor needs them.

Status: draft

## The bar

To the best of the project's knowledge, the release is at least as stable, as safe and as fast as
the predecessor. Better is desired. A feature of the predecessor is missing only if the developer
has confirmed that explicitly.

### Missing features

The developer confirmed on 2026-12-30 which features of the predecessor the release does not have.
They are listed under "Later" and "Not planned", and per feature in
[`../migration/feature-comparison.md`](../migration/feature-comparison.md).

## In the release

### To build

1. **An integrity check command** (REQ-INTEGRITY-001, REQ-PERFORMANCE-001). The minimum is the
   predecessor's `check`, which verifies one file. The intended scope is larger, because most parts
   exist already:
   - `dfs check [PATH]` checks a file, a directory, or the whole repository.
   - By default it reads all data in scope and compares it with its hashes. `--quick` only checks
     that the data exists and has the recorded length.
   - It shows its progress and an estimate of the remaining time.
   - It lists the affected files.
   - It records the damage it finds in the repository, so that damaged data is never reused
     (REQ-INTEGRITY-004). It therefore holds the write lock and does not run next to a read-write
     mount. On a repository that cannot be written to, it runs without recording anything.
   - It reports files whose earlier damage no longer exists.
   - `--metadata-only` checks only the metadata database.

   The design is in [`design/integrity-check.md`](design/integrity-check.md).

   If the larger scope turns out to be expensive, the release ships the minimum.
2. **A release build** (DESIGN-CLI-008 in [`design/distribution.md`](design/distribution.md)). One
   download with the Linux and the Windows binary, the manual with its version line, the licenses
   and the WinFSP notice.
3. **Wildcards in the reference of an ingest.** The predecessor accepts a pattern such as
   `/backup/????/*` and takes the alphabetically last match at every level. `--reference` does the
   same (REQ-INGEST-010). This point is done.
4. **A quick start guide in German.** It is part of the download, next to the manual.

### The promise between versions

5. The first release makes this promise, and every later release keeps it:
   - Every version of a major release opens the repositories of all earlier versions of the same
     major release.
   - The next major release opens the repositories of the previous one directly or migrates them.
     A migration works in place and does not need space for a second copy of the stored data. The
     same holds for the metadata backups. To skip a major release, the user migrates step by step.
   - An older version is not promised to open the repository of a newer one. It refuses it with a
     clear message.
   - The command line can change incompatibly in a major or minor release, but not in a patch
     release. The release notes name every incompatible change.
   - A patch release does not change the repository format either. The user can always go back to
     an earlier patch release.

   From the release on, the database schema changes only through a new migration step, no longer by
   editing `V1` in `crates/db/src/migrations.rs`.

### To finish

6. **The version number.** The release is 7.0.0. The predecessor is at 6.2.0, and its repositories
   can be migrated, so the promise of point 5 already holds for the step from 6 to 7.
7. **The feature comparison.** Every row of
   [`../migration/feature-comparison.md`](../migration/feature-comparison.md) has a confirmed state.
   The rows of points 1, 3 and 4 become `implemented`.
8. **The README.** It drops "Alpha" and states the promise of point 5.
9. **The merge.** The crash-safety work is on `rust`. This point is done.

### To verify before the release

10. The full test suite passes on Linux and on a real Windows machine with WinFSP.
11. A new user can follow the manual from the downloaded files alone, on Linux and on Windows.
12. A real repository of the predecessor is migrated, checked with `dfs check`, and used for some
    time.
13. **Performance against the predecessor.** Both versions run the same workloads on the same
    devices, on Linux and on Windows: a first ingest, a repeated ingest with a reference, writing
    and reading through the mount, browsing, and a restore. The devices include a slow external
    one. No such comparison exists yet.
14. **Stability and safety against the predecessor.** A list compares how both versions behave
    after a kill, a power loss, a full device, a lost device and missing data, and which known
    problems of the predecessor exist here. The power-loss and unplug tests of this version exist
    in `performance/`. Known problems of this version are either solved or accepted explicitly.
15. **A copy without the data files.** The predecessor documents a copy of the repository without
    `data/`. It can be browsed, and its files read as zeros. A test shows whether such a copy can be
    browsed here, and read with `--best-effort`.

## Later

| Topic | Why not now |
|---|---|
| Replacing files with missing data by placeholders in bulk (REQ-INTEGRITY-002) | builds on the check command, which already names the affected files |
| Defragmentation of the store (REQ-STORAGE-005) | freed space is reused by later writes, and saving more space is not a goal |
| Waiting for a lock instead of refusing (REQ-MAINTENANCE-006) | running the command again is an acceptable workaround |
| Clean stop of `dfs restore` on Ctrl+C | an abrupt stop leaves no damaged output, only an incomplete run |
| Clearer errors after a lost storage device | does not affect the data |
| Automatic metadata backup before a read-write mount, and as an option of an ingest | `dfs db-backup` exists, and an abrupt end no longer endangers the metadata |
| Graphical interface, and starting by double-click | a convenience; the command line and the mount cover the functions |
| Built-in encryption | an encrypted volume can provide it |
| More measurements on real devices, and the comparison with other storage designs | neither blocks the release |
| Shortening the requirement texts | does not change the product |

The remaining entries of
[`../requirements/open-questions.md`](../requirements/open-questions.md) also stay open after the
release.

## Not planned

- **"Copy when moving".** It is a throughput trick for one workflow. `dfs ingest --reference`
  serves the same purpose: a repeated backup does not read unchanged files again (REQ-INGEST-003).
  A sync tool that writes through the mount does not benefit from it.
- **A default mountpoint.** A mountpoint has no natural relationship to the location of the
  software.
- **Content blacklisting.** It is not in active use.
- **`db-restore` without a file name.** It returned to the state before the last write operation. It
  needs the automatic metadata backup.
- **Log files with all messages.** The usage log, the log of failed writes and `--debug-log` of the
  mount cover the known needs.
- **A question before `dfs db-restore` replaces the metadata.** An invalid backup is refused
  instead.
- **Switches for investigation.** The predecessor can suppress certain internal errors and give
  access to its database over TCP.
- **Compaction of the metadata at the end of `dfs reclaim`.** `dfs db-compact` does it separately.
