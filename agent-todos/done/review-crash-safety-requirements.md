# Review the crash-safety requirements with the developer

**Why parked**: the developer wants to review and agree these draft requirements once they have
proven themselves during the design work. That work is done. The review needs the developer.
**Size**: medium/large (confirm with the user first)
**Opened**: 2026-12-04, by the Windows desktop session on julius, from the points collected in
[`implement-durable-group-commit.md`](implement-durable-group-commit.md)
**Context**: [`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md),
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md),
[`../../requirements/functional/integrity.md`](../../requirements/functional/integrity.md)

The draft requirements REQ-RELIABILITY-003 to -006, REQ-INTEGRITY-004 and REQ-MAINTENANCE-009 to
-011 are implemented. Their statuses are the developer's call. Points for the review:

1. REQ-MAINTENANCE-007 is meant to become `superseded-by REQ-MAINTENANCE-009`.
2. The wording of REQ-RELIABILITY-004 promises more than a device that ignores flushes allows.
3. REQ-RELIABILITY-001 says that, to the best of the project's knowledge, no sequence of abrupt
   terminations destroys the metadata database. The unplug test found a device for which this
   cannot hold: an SD card that destroys data it confirmed long before the pull, see
   [`../../performance/notes/2026-12-04-julius-unplug-test.md`](../../performance/notes/2026-12-04-julius-unplug-test.md).
   The requirement could state its premise, a device that keeps what it confirmed as written, in
   the way DESIGN-DURABILITY-001 does. The manual now warns about such devices.

## Progress

- 2026-12-04: points 2 and 3 are done, with the developer's agreement to the wording.
  REQ-RELIABILITY-001 states its premise, a device that keeps what it confirmed as written.
  REQ-RELIABILITY-003 says that its state reflects what the software knows. REQ-RELIABILITY-004
  describes the check as it is built: it reads the most recent data across sessions, and further
  back as long as it finds damage. It also names the gap after a regular end. The statuses of the
  draft requirements are still open.
- 2026-12-05: an independent reviewer (a fresh Opus agent) checked the requirements against the
  code, the design and the test records. Its wording fixes are applied to REQ-RELIABILITY-001 and
  -003 to -006, REQ-INTEGRITY-004, REQ-MAINTENANCE-010 and the manual. As agreed with the
  developer, REQ-RELIABILITY-003 to -006 and REQ-MAINTENANCE-010 are now `agreed`.
  REQ-INTEGRITY-004, REQ-MAINTENANCE-009 and -011 stay `draft`: they change with Plan 5, a
  verifying restore that replaces `--restore-unknown-validity` and fixes the adoption of an older
  copy of the overwrite record. REQ-MAINTENANCE-007 becomes `superseded-by REQ-MAINTENANCE-009`
  together with that plan.
- Further point raised by the developer: whether REQ-MAINTENANCE-011, the restore of a partly
  invalid backup, is worth its cost, and how precise REQ-MAINTENANCE-010 needs to be. Most of the
  complexity of the overwrite record serves REQ-MAINTENANCE-010.
- 2026-12-05: Plan 5 is implemented. `dfs db-restore --verify` reads the data of a backup of
  unknown validity and compares it with its hashes; `--restore-unknown-validity` is removed. A
  record that the live metadata does not name, or an older copy of it, no longer answers for any
  backup. REQ-MAINTENANCE-007 is `superseded-by REQ-MAINTENANCE-009` (point 1). REQ-INTEGRITY-004,
  REQ-MAINTENANCE-009 and -011 describe the verifying restore. Their statuses, and the status of
  DESIGN-MAINTENANCE-008, are the developer's call.
- 2026-12-30: at the developer's request, the three remaining drafts were checked for wording,
  sense for the user and contradictions, not only against the code. REQ-MAINTENANCE-009 and -011
  are now `agreed`, with these changes. The rule that a backup of unknown validity is never restored
  unread moved from -011 (`should`) to -009 (`must`). -009 no longer calls a valid backup "safe",
  because the answer does not cover other damage. -011 says that deleted files do not count.
  REQ-INTEGRITY-004 is `agreed` as well: the developer decided that the integrity check of
  REQ-INTEGRITY-001 records the damage it finds. DESIGN-MAINTENANCE-008 is `implemented`.

## Done

2026-12-30, by a WSL session (Desktop app): every point is settled and every status is decided. The
review found gaps in the code, which are listed in
[`../../docs/first-release.md`](../../docs/first-release.md).
