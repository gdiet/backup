# First Release

What the first release contains, what comes later, and what is not planned. The goals behind the
sorting are in [`../requirements/goals-non-goals.md`](../requirements/goals-non-goals.md). The
release delivers the current range of functions in a dependable state. It adds new functions only
where the core or the parity with the predecessor needs them.

Status: draft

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
     mount.

   If the larger scope turns out to be expensive, the release ships the minimum.
2. **A release build** (DESIGN-CLI-008 in [`design/distribution.md`](design/distribution.md)). One
   download with the Linux and the Windows binary, the manual with its version line, the licenses
   and the WinFSP notice.
3. **Wildcards in the source paths of `dfs ingest` on Windows.** The Windows shells do not expand
   `*` and `?` for a program. `dfs ingest C:\notes\* /notes` therefore imports nothing. On Linux,
   the shell expands them. The matching itself exists in `crates/cli/src/ignore_rules.rs`.
4. **An exit code for skipped files.** `dfs ingest` ends with exit code 0 even if it skipped source
   files, or all of them. REQ-INGEST-004 (`must`) demands that a script can tell this apart from
   complete success.
5. **The affected files after a refused verification.** `dfs db-restore --verify` reads the data
   and then reports only the number of affected files. `dfs db-check-backup` cannot list them
   either, because its answer is still "unknown". REQ-MAINTENANCE-009 demands their names.
6. **A clear message for a repository of a newer version.** A read-only command currently says that
   the repository needs a migration, although it is newer than the software.

### The promise between versions

7. The first release makes this promise, and every later release keeps it:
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

8. **The version number.** The release is 7.0.0. The predecessor is at 6.2.0, and its repositories
   can be migrated, so the promise of point 7 already holds for the step from 6 to 7.
9. **The feature comparison.** Every row of
   [`../migration/feature-comparison.md`](../migration/feature-comparison.md) needs a deliberate
   state. The rows that this document moves to "Later" or "Not planned" are updated accordingly.
10. **The README.** It drops "Alpha" and states the promise of point 7.
11. **The merge.** The branch `goals` contains the crash-safety work and goes to `rust`.

### To verify before the release

12. The full test suite passes on Linux and on a real Windows machine with WinFSP.
13. A new user can follow the manual from the downloaded files alone, on Linux and on Windows.
14. A real repository of the predecessor is migrated, checked with `dfs check`, and used for some
    time.

## Later

| Topic | Why not now |
|---|---|
| Replacing files with missing data by placeholders in bulk (REQ-INTEGRITY-002) | builds on the check command, which already names the affected files |
| Defragmentation of the store (REQ-STORAGE-005) | freed space is reused by later writes, and saving more space is not a goal |
| Waiting for a lock instead of refusing (REQ-MAINTENANCE-006) | running the command again is an acceptable workaround |
| Clean stop of `dfs restore` on Ctrl+C | an abrupt stop leaves no damaged output, only an incomplete run |
| Clearer errors after a lost storage device | does not affect the data |
| Automatic metadata backup before a write session | `dfs db-backup` exists, and an abrupt end no longer endangers the metadata |
| Graphical interface | a convenience; the command line and the mount cover the functions |
| Content blacklisting | not in active use |
| Built-in encryption | an encrypted volume can provide it |
| More measurements on real devices, and the comparison with other storage designs | neither blocks the release |
| Shortening the requirement texts | does not change the product |

The remaining entries of
[`../requirements/open-questions.md`](../requirements/open-questions.md) also stay open after the
release.

## Not planned

- **"Copy when moving".** It is a throughput trick for one workflow. `dfs ingest --reference`
  serves the same purpose: a repeated backup does not read unchanged files again (REQ-INGEST-003).
- **A default mountpoint.** A mountpoint has no natural relationship to the location of the
  software.
