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
