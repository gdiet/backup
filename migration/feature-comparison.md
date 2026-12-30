# Feature Comparison: Scala Implementation vs. Rust Implementation

Per-feature parity tracking against the Scala implementation.

Status values: `implemented` | `planned` | `not planned` (requires a one-line reason).

| Scala Feature | Status | Notes |
|---|---|---|
| Whole-file content deduplication (MD5-based) | implemented | content-defined chunking (REQ-STORAGE-002/003), using `blake3` instead of MD5, deduplicates identical whole files as a byproduct of deduplicating their identical chunks - there is no separate whole-file chunking mode; a bounded, large target chunk size serves the same "skip most sub-file-matching overhead for unlikely-to-benefit content" motivation without an unbounded-memory code path (`crates/cli/src/settle.rs`, DESIGN-MEMORY-001 in [`../docs/design/ram-budget.md`](../docs/design/ram-budget.md)) |
| Mount read-write (real content writes: create/write/truncate/unlink) | implemented | `crates/cli/src/dedup_fs.rs`, DESIGN-MOUNT-006/007/008/009/010/012/013/015 in [`../docs/design/mount-write-path.md`](../docs/design/mount-write-path.md); DESIGN-MOUNT-009's failure log is a plain file only, not yet queryable |
| `list` command (directory listing without mounting) | implemented | `crates/cli/src/list.rs`, REQ-QUERY-001, REQ-CLI-007's `--show-deleted` |
| `backup`/`restore` commands' restore direction (repository paths to a real directory on disk) | implemented | `crates/cli/src/restore.rs`, REQ-RESTORE-001/002/003/004 |
| Browsing/restoring soft-deleted entries without mounting | implemented | REQ-TREE-009 (`[deleted]` path addressing, `requirements/functional/tree.md`), `crates/cli/src/deleted.rs`; wired into `dfs list --show-deleted` and `dfs restore` |
| `ingest` command (real filesystem into the repository) | implemented | `crates/cli/src/ingest.rs`, `crates/cli/src/ignore_rules.rs`, `crates/cli/src/target_path.rs`, REQ-INGEST-001 to -010; REQ-INGEST-007's `[...]` date/time placeholders and `+`/`!` per-segment existence markers are DESIGN-CLI-006's concrete syntax |
| `check <path>` (single-file integrity check) | implemented | `crates/cli/src/check.rs`, REQ-INTEGRITY-001, [`../docs/design/integrity-check.md`](../docs/design/integrity-check.md) - broader than Scala's: a file, a directory, the whole repository or only the metadata database, quick or thorough, and it records the damage it finds |
| `db-backup`/`db-restore` (metadata backup/restore) | implemented | `crates/cli/src/db_backup.rs`, `crates/cli/src/db_restore.rs`, `crates/cli/src/db_check_backup.rs`, REQ-MAINTENANCE-001/002/007/009/010/011; backup is `VACUUM INTO` (read-only, never blocks or is blocked by a concurrent mutating operation); `dfs db-check-backup` and every restore check a backup against the overwrite record (DESIGN-MAINTENANCE-004/005/006 in [`../docs/design/stale-backup-detection.md`](../docs/design/stale-backup-detection.md)) and refuse a backup that may resolve files to overwritten data |
| `db-compact` (metadata compaction) | implemented | `crates/cli/src/db_compact.rs`, REQ-MAINTENANCE-003 - `PRAGMA incremental_vacuum`, no long exclusive lock |
| `del <path>` (delete a tree entry without mounting) | implemented | `crates/cli/src/del.rs`, REQ-CLI-003; deliberately diverges from Scala's unconditional recursive delete - a live directory with live children needs an explicit `--recursive` opt-in. Also covers permanent purge of a specific soft-deleted entry (REQ-TREE-009 `[deleted]` addressing) behind an explicit `--purge` flag - REQ-CLI-004 is folded into REQ-CLI-003. `--purge` performs REQ-STORAGE-004's reclaim cascade immediately, scoped to the purged entry, rather than leaving that entry's storage to a later `dfs reclaim` run |
| `find <matcher>` (search entries by name/path pattern) | implemented | `crates/cli/src/find.rs`, REQ-QUERY-002 - name/path pattern with `*`/`?` wildcards, case-insensitive |
| `stats` / `stats <path>` (repository or path statistics) | implemented | `crates/cli/src/stats.rs`, REQ-QUERY-003 - item counts, logical/physical size, dedup ratio and space saved, chunk statistics, file time range; repository age, chunking target size, extents, data end, metadata size and soft-deleted counts are repository-wide only |
| `reclaimSpace` (bulk purge of aged soft-deleted entries and space reclamation) | implemented | `crates/cli/src/reclaim.rs` (`dfs reclaim`, deliberately shortened rather than mirroring Scala's `reclaimSpace`), REQ-STORAGE-004; `--min-age-days` (defaulting to 0) selects the minimum soft-deleted age to purge; soft-deleted entries with damaged content are kept unless `--include-damaged` is given (DESIGN-INTEGRITY-004 in `../docs/design/damaged-data.md`) |
| `blacklist` (mark content forbidden, rejected if re-stored) | not planned | not in active use; the idea stays in "Content blacklisting" in [`../requirements/open-questions.md`](../requirements/open-questions.md) |
| `mount`'s `gui` option (a graphical front end), and starting by double-click | planned | after the first release; a convenience, because the command line and the mount cover the functions - see "User interface beyond the command line" in [`../requirements/open-questions.md`](../requirements/open-questions.md) |
| `mount`'s `copyWhenMoving` option | not planned | `dfs ingest --reference` (REQ-INGEST-003) covers repeated backups without reading unchanged files again; a sync tool that writes through the mount does not benefit from it - see "'Copy when moving' semantics" in [`../requirements/open-questions.md`](../requirements/open-questions.md) |
| `dbBackup` option of `mount` and `backup` (auto-backup before a mutating session) | planned | after the first release; `dfs db-backup` exists - see "Automatic metadata backup before a mutating session" in [`../requirements/open-questions.md`](../requirements/open-questions.md) |
| `mount`'s default mountpoint (`J:\`/`/mnt/dedupfs` when none given) | not planned | a fixed OS-specific default is a much weaker fit here than REQ-CLI-006's "next to the executable" repository-path default, since a mountpoint has no natural relationship to where the software lives - see "Default mountpoint when none is given" in [`../requirements/open-questions.md`](../requirements/open-questions.md), left open to a genuinely better default rather than adopted for parity's sake |
| Graceful interrupt (Ctrl+C/SIGTERM) during a long `backup` run | implemented | `dfs ingest` stops before the next chunk read, does not import the files in progress, and ends its write session regularly, exit code 130; a second Ctrl+C stops at once and leaves the recovery check due (`crates/cli/src/ingest.rs`, DESIGN-DURABILITY-005 in [`../docs/design/durable-group-commit.md`](../docs/design/durable-group-commit.md)) |
| Graceful interrupt (Ctrl+C/SIGTERM) during a long `restore` run | planned | after the first release - "Graceful interrupt during a long-running restore run" in [`../requirements/open-questions.md`](../requirements/open-questions.md); an abrupt kill of a restore is safe, only incomplete, because every restored file is written to a temporary file first and then renamed |
| `dbMigrateStep1`/`dbMigrateStep2` (upgrading an old Scala database to a newer Scala schema version) | not planned | internal to Scala's own release history, unrelated to migrating a Scala repository into this implementation (see [`from-scala.md`](from-scala.md) for that separate concern) - this implementation has its own independent schema-migration mechanism (DESIGN-METADATA-005) |
| Symbolic links and Windows junctions in the sources of `backup` are followed | implemented | `crates/cli/src/source_links.rs`, REQ-INGEST-009 - loops and the hidden system junctions of Windows are listed instead, and a link without its target leads to exit code 3 |
| Wildcards in the source paths of `backup` | implemented | `crates/cli/src/source_path.rs`, REQ-INGEST-008 - on Windows; on Linux, the shell resolves them |
| Wildcards in the `reference` of `backup` (the alphabetically last match) | implemented | `crates/cli/src/reference_path.rs`, REQ-INGEST-010; unlike there, directories without content are passed over |
| Quick start guide in German | planned | for the first release |
| `temp` option (directory for data that does not fit into memory) | implemented | `--spill-directory` of `dfs mount` |
| `db-restore` without a file name (the state before the last write operation) | not planned | needs the automatic metadata backup; `dfs db-restore` takes the backup file to restore |
| Log files with all console messages and debug entries | not planned | the usage log (DESIGN-CLI-005), the log of failed writes and `--debug-log` of `dfs mount` cover the known needs |
| Question before the `db-restore` helper script replaces the metadata | not planned | an invalid backup is refused instead (REQ-MAINTENANCE-009) |
| Metadata compaction at the end of `reclaimSpace` | not planned | `dfs db-compact` is a separate command |
| Repository copy without the data files ("shallow copy", browsable, files read as zeros) | planned | to be tested before the first release; `dfs mount --best-effort` is expected to cover it - see "Shallow/data-less repository copies" in [`../requirements/open-questions.md`](../requirements/open-questions.md) |
| Switches to suppress certain internal errors, and database access over TCP | not planned | tools for investigating the predecessor's own implementation |

## Non-Functional Parity

Beyond matching individual features one-for-one above, this implementation's performance and
usability are each at least as good as the Scala implementation's, and better where achievable -
not a specific feature to check off, but a standing bar the rewrite is held to throughout.

- **Performance**: this project's own `REQ-PERFORMANCE-*` requirements in
  [`../requirements/non-functional/performance.md`](../requirements/non-functional/performance.md)
  set an independently-motivated bar (matching or beating the *native* filesystem on slow storage),
  not a Scala comparison - meeting them does not by itself establish Scala parity, since the Scala
  implementation may itself already match or beat native storage for some operations (not yet
  measured here). Verifying this bullet needs an actual head-to-head measurement against the Scala
  implementation, not an inference from the native-filesystem requirements alone.
- **Usability**: not yet broken out into individual requirements the way performance is - judged
  holistically for now (installation effort, defaults, error messages, day-to-day operation) against
  the Scala implementation as the baseline to match or beat, per `../requirements/non-functional/operability.md`'s
  existing usability-adjacent requirements (REQ-OPERABILITY-001/003/004). Revisit this bullet if a
  concrete usability shortfall against Scala is ever identified and needs its own tracked
  requirement.
