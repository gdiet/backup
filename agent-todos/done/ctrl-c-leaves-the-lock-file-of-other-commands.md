# Ctrl+C on a locking command other than ingest leaves the lock file behind

**Why parked**: out-of-scope finding. It came up during the manual Ctrl+C check of `dfs ingest`
(deferred finding 8 in `agent-todos/session-flag-review-deferred-findings.md`), which found that a
second Ctrl+C left the write lock file behind. That is fixed for `dfs ingest` only. The other
commands are a separate change.
**Size**: medium (confirm with the developer first)
**Opened**: 2026-12-03, by a native Windows session (Desktop app)
**Context**: `crates/cli/src/{reclaim,recovery_check,db_compact,db_restore,del}.rs`,
`crates/cli/src/ingest.rs` (`release_write_lock`, the handler in `run`), DESIGN-MAINTENANCE-001
and -003 in `docs/design/repository-locking.md`

`dfs reclaim`, `dfs recovery-check`, `dfs db-compact`, `dfs db-restore` and `dfs del` hold the
write lock (`db::acquire_write_lock`) but install no Ctrl+C handler. Ctrl+C therefore ends the
process with the default action, which runs no destructors. The operating system releases the
`fd_lock`, but the lock file in `meta/` stays. The next command that needs the lock refuses and asks
for `dfs unlock`. A read-write mount is not affected: its blocking mount call returns on Ctrl+C,
and the lock is dropped regularly.

This is the documented behavior after a crash, so nothing is damaged. It is an avoidable extra step
for the user, most of all after `dfs recovery-check`, `dfs reclaim` and `dfs db-compact`, which can
run long enough that a user stops them.

To decide:

- Whether each of these commands should stop cleanly on Ctrl+C (like `dfs ingest` does, for
  example `recovery-check` between two windows), or only release the lock before it exits.
- Whether a shared helper in the `cli` crate should install the handler, so every locking command
  gets the same behavior and the same exit code 130.
- What a Ctrl+C in the middle of `dfs db-restore` does: the rename is atomic, but the copy before it
  is not, and a leftover `.dfs-restore-tmp` file next to the database is possible.

## Decision

2026-12-03, by the developer: do it ("die anderen geparkten todos"). The agent decided the open
points as follows. One shared module installs the handler for every locking command. `dfs ingest`
keeps its two-step behavior. Every other locking command, `dfs recovery-check` included, releases
the lock and ends on the first Ctrl+C with exit code 130, because each of them changes the
repository only in database transactions or, for `dfs db-restore`, by one rename.

## Done

2026-12-03, by a native Windows session (Desktop app), in commit `f661430e`: the module
`crates/cli/src/interrupt.rs` and DESIGN-MAINTENANCE-007 in `docs/design/repository-locking.md`.
Tests in that module fail when the release is disabled. A manual check on Linux (WSL): `SIGINT`
during `dfs recovery-check` ended it with exit code 130 and left no lock file, and the next
`dfs recovery-check` ran without `dfs unlock`.

A Ctrl+C in the moment between the rename of `dfs db-restore` and its removal of the old `-wal` and
`-shm` files is not covered. This is the same as a crash or the default Ctrl+C action at that
moment, so this change does not make it worse. It is parked separately in
`agent-todos/stale-sidecars-after-an-interrupted-db-restore.md`.
