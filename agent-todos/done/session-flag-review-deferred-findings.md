# Deferred findings of the session-flag final review

**Why parked**: deferred review findings. The executing agent (Claude Opus 5.5, Native execution)
classified them as deferred in the final whole-branch review of Plan 2b "session flag and recovery
check". The reviewer was a fresh Opus 5.5 subagent. The findings are waiting for the developer's
decision.
**Size**: small (each item), but no agent acts on this file before the developer has decided
**Opened**: 2026-12-02, by a native Windows session (Desktop app)
**Context**: commits `4e18dda1..87691ae2` on `crash-recovery-requirements`;
[`../docs/design/durable-group-commit.md`](../docs/design/durable-group-commit.md)
(DESIGN-DURABILITY-005 and -006)

The reviewer's verdict was "Ready to merge: With fixes". Its two Important findings are fixed in
`87691ae2`. Its Minor finding 1 (a feature-comparison row that contradicted the Ctrl+C behaviour)
was re-graded to Important and fixed in the same commit. The executing agent kept the other seven
Minor findings at Minor after re-grading them by their effect on a user. They are listed here
unfixed, in the reviewer's full text. The numbering is the reviewer's.

## Minor findings (reviewer's text)

2. **A Ctrl+C during the final sync, or after the last file was submitted, reports an interruption
   that skipped nothing.**
   - File: `crates/cli/src/ingest.rs:305`.
   - `stop` set at any time turns the result into `Err("interrupted: files not yet imported were
     skipped…")` with exit 130, even when every file was imported.
   - Fix: only treat the run as interrupted when the walk actually broke early or a job returned
     the interrupted warning. One way is a counter or flag in `Outcome`.

3. **A replaced flag that could not be read is reported silently.**
   - File: `crates/db/src/lib.rs:1815`, together with `crates/cli/src/db_restore.rs`.
   - When `replaced_session_open` is `None`, `db-restore` prints nothing. DESIGN-DURABILITY-005
     wants a dropped check not to go unnoticed. An unreadable live database is exactly the case
     where one may have been dropped.
   - Fix: print a note such as "the replaced metadata could not be read; if it had an open write
     session, its recovery check no longer runs".

4. **Lost-path lines are not escaped.**
   - File: `crates/cli/src/failure_log.rs:138`. The same applies to `not_imported_report` in
     `ingest.rs`.
   - `lost: {path}` writes raw paths. A name containing a newline (legal on Linux) splits the
     record across lines. `record()` already uses `{:?}` for names.
   - Fix: use the same escaping in both places.

5. **One test syncs a different store than the one that wrote the data.**
   - File: `crates/cli/src/ingest.rs:1209`.
   - In `files_settled_before_a_stop_are_committed`, the committer syncs its own `ByteStore`
     instance, while the files are written through separate instances from `ctx_with_store`. That
     breaks the invariant that the sync covers the session's writes. The assertions still hold, but
     the test models the wrong pairing.
   - Fix: pass the same `Arc<ByteStore>`.

6. **The recovery check's warning covers files that are skipped anyway.**
   - Ctrl+C before or during the recovery check prints "stopping: files not yet imported are
     skipped", but the check keeps running to completion, which can take several windows. This is
     harmless.
   - Fix (optional): mention the running check, or install the handler after the check.

7. **Several changed doc lines exceed the 100-column wrap used everywhere else.**
   - `docs/design/durable-group-commit.md:206`.
   - `docs/design/metadata-schema-with-contents-table.md:34`.
   - The `stats` paragraph in `docs/manual.md`, around line 66.

8. **The second Ctrl+C and the handler installation have no test.** The ledger already notes this.
   A manual check on Windows and Linux before release would close it.

## Decision

2026-12-02, by the developer: fix all seven. The executing agent recommended these variants, and
the developer agreed:

- Finding 4: escape the paths in the failure log. The ingest report on stderr uses the same form as
  the other ingest messages.
- Finding 6: the recovery check stops between two windows when the stop flag is set. It marks
  nothing then, and the flag stays set.
- Finding 8: a manual check instead of an automated test. The agent checks Linux with `kill -INT`,
  and the developer checks Windows in a real console.

## Progress

2026-12-03, by a native Windows session (Desktop app): findings 1 to 7 are fixed in `6e86fade`,
`40018b7a`, `c8da8c68`, `ec74a663` and `011e8565`.

Finding 8, the manual check on Linux (WSL, `kill -INT` and `kill -TERM`): one signal ends with exit
130, imports the files finished so far and closes the session. Two signals end at once with exit
130. That check found that the second signal left the write lock file behind, fixed in `3b034fd7`
and confirmed by a second run. The manual check on Windows in a real console is still open. Move
this file to `done/` once it has passed.

## Done

2026-12-03, the manual check on Windows, run by the developer in a real PowerShell console with
the release build of `80403f6a`:

- One Ctrl+C during `dfs ingest`: the run printed the "stopping" notice, imported the finished
  files, listed the skipped ones as warnings and ended with exit 130. No lock file was left, and
  `dfs stats` reported "write session: none open".
- Two Ctrl+C: the run ended at once with exit 130, and no lock file was left.
- The following `dfs recovery-check` reported that no check was due. This is correct, because the
  second Ctrl+C came before the session's first group commit, which is what sets the flag. A due
  check after Ctrl+C on Windows was therefore not exercised. The Linux check covered it, and
  `recovery-check` releases the lock through the same immediate-stop path that the two-Ctrl+C
  ingest run confirmed here.
