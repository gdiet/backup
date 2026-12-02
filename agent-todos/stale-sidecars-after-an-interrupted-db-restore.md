# Stale `-wal`/`-shm` files after an interrupted `dfs db-restore`

**Why parked**: out-of-scope finding. It came up while adding the Ctrl+C handler to the locking
commands (DESIGN-MAINTENANCE-007 in `docs/design/repository-locking.md`). The gap is older than that
change and is not made worse by it.
**Size**: small to medium (confirm with the developer first)
**Opened**: 2026-12-03, by a native Windows session (Desktop app)
**Context**: `restore_metadata` in `crates/db/src/lib.rs`

`restore_metadata` renames the restored copy over the database file and only then removes the
`-wal` and `-shm` files of the replaced database. An end of the process between the two steps (a
crash, a power loss, Ctrl+C) leaves those files next to the restored database. If the `-wal` file
still holds frames, the next open would apply them to the restored database, which corrupts it.

The `-wal` file normally holds no frames at that point: the last regular close of the replaced
database checkpoints it and deletes it. Frames remain only after an earlier abrupt end that no
regular open and close followed. So the gap needs two abrupt ends in a row.

Not verified yet: whether SQLite detects such a foreign `-wal` file by its header salts, and
ignores it. Check that empirically first. If it does not, possible fixes to compare:

- Checkpoint the replaced database (`PRAGMA wal_checkpoint(TRUNCATE)`) before the rename, best
  effort, so that no frames remain.
- Remove the sidecar files before the rename. That loses committed changes of the replaced
  database if the process ends before the rename, which a user who stops the restore does not
  expect.
