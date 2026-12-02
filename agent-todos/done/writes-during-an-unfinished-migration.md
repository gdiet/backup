# Writes into a repository whose migration from Scala is not finished

**Why parked**: out-of-scope finding. It came up while checking whether `dfs reclaim` may delete
chunks with `ref_count = 0` (DESIGN-STORE-009 in `docs/design/byte-store.md`). It concerns the
migration tool, not that change.
**Size**: medium (confirm with the developer first)
**Opened**: 2026-12-02, by a native Windows session (Desktop app)
**Context**: `docs/design/scala-migration-tool.md` (DESIGN-MIGRATION-001, -006),
`crates/cli/src/migrate_content.rs`, `crates/db/src/migration.rs`

A migration into one target size writes its metadata at the conventional `meta/` location, so the
destination is usable by every other command at once. The content migration is resumable. Between
an interrupted run and its resume, nothing stops a write session on that destination: `dfs ingest`
or a read-write mount opens it like any other repository.

Such a write session builds its free space from `chunk_extents`. The old store ranges of contents
that are not migrated yet are not in `chunk_extents`, so the session can write new chunks over
them. The resumed migration then reads the new bytes as the old content and records them under the
old file's name. The result is a file with wrong content and a matching hash, which no later check
detects.

`dfs reclaim` makes this only marginally worse. The chunk rows of a file that the migration
committed in the middle of that file protect their old store ranges from a write session. After a
reclaim, those ranges are free too. The rest of that file and every content not migrated yet were
never protected. A reclaim during a running migration also deletes such rows, because the
migration does not take the write lock. The migration then fails with a database error, and a
resumed run registers them again. The fix below should therefore also make the migration tool
take the write lock, or make `dfs reclaim` refuse while a migration is unfinished.

A possible fix, to be decided: every write session, and `dfs reclaim`, refuses to start while the
migration progress tables (`migration_content_cache`, `migration_migrated`,
`migration_damaged_content`) exist and the migration has not finished. Check first how the
migration tool itself tells a finished destination from an unfinished one ("A destination whose
tables are gone while its tree holds more than the root entry has been fully migrated").

## Decision

2026-12-03, by the developer: do it ("die anderen geparkten todos"). The agent chose one check in
`open_repository` instead of one per command, so every command that changes the repository refuses
an unfinished migration, and the migration tool takes the write lock with one target size.

## Done

2026-12-03, by a native Windows session (Desktop app): DESIGN-MIGRATION-009 in
`docs/design/scala-migration-tool.md`. `open_repository` returns `Error::MigrationUnfinished` while
the progress tables exist, and `adopt_repository` creates them together with the database. Tests:
`open_repository_refuses_a_destination_whose_migration_has_not_finished`,
`an_adopted_destination_counts_as_an_unfinished_migration` (`crates/db/src/lib.rs`) and
`try_run_into_the_repository_metadata_refuses_while_another_process_holds_the_write_lock`
(`crates/cli/src/migrate_scala_repo.rs`). Each failed before the change. `migration/from-scala.md`
and DESIGN-STORE-009 in `docs/design/byte-store.md` describe the new behavior.
