# Deferred review findings: `dfs check`

**Size**: small to medium

**Context**: On 2026-12-30, a reviewer agent reviewed the branch `dfs-check` (3144abaf..3c5a0a95).
The implementing agent fixed the critical finding and the important ones. It classified the findings
below as deferred.

**Decision of the developer**: fix now (2026-12-30)

The text of the reviewer:

- **M1. `--quick` can answer "no damage" for known damage.** A marked chunk that no file uses gives
  exit code 3 in a full check, but "no damage found" and exit code 0 with `--quick` (verified).
  `known_damaged_contents` only covers contents. By the code, a stopped check has the same gap. The
  exit code table promises "found now or before".
- **M2. The read-only report is not the same.** "N piece(s) of data that no file uses no longer
  damaged" is missing without write access, because the number only comes from `clear_damage`
  (verified; `check.rs`, `check_data`).
- **M3. "This does no harm" is not quite right** (DESIGN-INTEGRITY-007 in
  `docs/design/integrity-check.md`). After a kept mark, `check` calls the file intact, but
  `dfs reclaim` keeps its deleted entry as "damaged content" until `--include-damaged` is given
  (verified).
- **M5. Two behaviors have no test.** Removing `ensure_available` after `Unreadable`, or switching
  off the periodic recording, leaves all `check::` tests green.
- **M7. Ctrl+C during the metadata check** only takes effect after the PRAGMA has finished. On a
  large database this takes a while, and the message "after the current step" does not suggest it.
- **Recommendation**: consider `PRAGMA foreign_key_check` in the thorough metadata check. SQLite's
  check does not see logical errors, such as a file entry whose content row is gone: `check` says
  "no damage" (verified by deleting the row with SQL). Foreign keys normally prevent this.

Found by the implementing agent while fixing the critical finding, not verified by running it:

- `dfs db-restore --verify` counts missing data as damage without looking whether the store as a
  whole is there. With `data/` missing, the restore is refused by default, because every file counts
  as affected. With a large `--max-affected-files`, files would become placeholders.

## Done

Fixed on 2026-12-30 by Claude Opus 5.6 on Linux (WSL2), on the branch `check-review-findings`:

- **M1**: `dfs check` reports marked data that no file uses also if it does not read it.
- **M2**: The number of such pieces that are intact again no longer depends on write access.
- **M3**: `dfs reclaim` no longer keeps a deleted file whose damage is gone, even if its mark
  stayed. The design describes it.
- **M5**: Both behaviors have a test. Each test fails without the behavior.
- **M7**: Ctrl+C ends the command at once while it checks the metadata, and cleanly after that.
- **Recommendation**: The thorough metadata check runs `PRAGMA foreign_key_check`.
- **`dfs db-restore --verify`**: The restore fails and changes nothing if `data/` is missing or
  empty.
