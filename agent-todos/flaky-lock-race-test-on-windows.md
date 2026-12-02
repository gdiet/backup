# A racing lock acquisition on Windows can report an inaccessible lock file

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

Five isolated runs of the test right afterwards passed.

## What is known

The test calls the real `try_acquire_write_lock`, so the failure is in the product code, not only
in the test:

- `WriteLock::drop` deletes the lock file while its own handle is still open and closes the handle
  only afterwards. That order is deliberate (DESIGN-MAINTENANCE-002).
- On Windows/NTFS, the deleted file stays "pending delete" until that handle closes. A
  `create_new` in that window fails with `PermissionDenied`, not `AlreadyExists`.
- `create_new_lock_file_with_pending_delete_retry` already retries `PermissionDenied`: at most
  `PENDING_DELETE_RETRY_ATTEMPTS = 10` times, `PENDING_DELETE_RETRY_DELAY = 1 ms` apart.
- Under load, the releasing thread can be descheduled between `remove_file` and closing the handle
  for longer than that budget. The retry then runs out, and the acquirer reports
  `Error::LockFileInaccessible`.

Effect on a user: a second `dfs` process that starts exactly while the first one releases its lock
reports an inaccessible lock file instead of "already locked". It does not proceed either way, so
the exclusion holds. The message is misleading, and a second attempt succeeds. This is rare.

## To decide

A longer fixed budget only makes the failure rarer, because a thread can be descheduled for any
length of time. Options:

- After the retry budget runs out, tell the pending-delete case apart from a genuine access problem,
  for example by checking whether a lock file is still listed or by opening it with delete-sharing
  to learn its state. Report the first as `AlreadyLocked`. `PermissionDenied` alone must not be
  reported as `AlreadyLocked`, because it also covers a wrong ACL or a read-only medium.
- Accept the rare misleading message, but word `LockFileInaccessible` so that it suggests trying
  again, and make the test accept that error inside the release window only.

Any change here must keep the acquisition from ever taking a lock that another live session holds.
