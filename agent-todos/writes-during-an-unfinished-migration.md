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

`dfs reclaim` does not make this worse. It only deletes chunk rows that a resumed migration
registers again.

A possible fix, to be decided: every write session, and `dfs reclaim`, refuses to start while the
migration progress tables (`migration_content_cache`, `migration_migrated`,
`migration_damaged_content`) exist and the migration has not finished. Check first how the
migration tool itself tells a finished destination from an unfinished one ("A destination whose
tables are gone while its tree holds more than the root entry has been fully migrated").
