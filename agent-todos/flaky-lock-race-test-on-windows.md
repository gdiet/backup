# Flaky lock race test on Windows

**Why parked**: out-of-scope finding. It came up during Task 1 of the damaged-data plan (Plan 2a),
which does not touch `crates/db/src/lock.rs`.
**Size**: medium/large (confirm with the user first)
**Opened**: 2026-12-02, by a native Windows session (Desktop app)
**Context**: `crates/db/src/lock.rs`, test
`lock::tests::a_racing_acquirer_never_sees_anything_but_already_locked_or_success`

During a full `cargo test -p db` run on Windows, the test failed once:

```
a racing acquisition attempt hit something other than AlreadyLocked or success while racing the
release: LockFileInaccessible { path: "C:\\Users\\...\\Temp\\.tmpcQtUEk", source: Os { code: 5,
kind: PermissionDenied, message: "Zugriff verweigert" } }
```

Five isolated runs of the test right afterwards passed. The failure therefore appears under load,
when the pending-delete window of the lock file is wider than usual.

To decide:

- Is this a real product defect? A second `dfs` process that tries to open a repository while the
  first one releases its lock would then report an inaccessible lock file instead of "already
  locked". That is a misleading message, not a safety problem, since the second process does not
  proceed either way.
- If so, `try_acquire_write_lock` could map `PermissionDenied` on Windows to `AlreadyLocked`, or
  retry briefly. Check first how the pending-delete state is reported, and whether
  `PermissionDenied` can also mean a genuinely inaccessible lock file there.
- If not, the test needs a more reliable way to tell the two cases apart.
