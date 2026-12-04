# Plan and implement the durable group commit, damaged-data and backup-validity design

**Why parked**: large planned feature, designed in the cloud session "cloud rust Superpowers" and
handed off on purpose. Its implementation needs Windows with WinFSP, Linux with device-mapper, and
at the end real USB devices, which the cloud container does not have. It is meant to be planned and
built in one local session on `julius`.
**Size**: medium/large. **Do not start without talking to the developer first.**
**Opened**: 2026-12-02, by the cloud session "cloud rust Superpowers"
**Context**: branch `crash-recovery-requirements`, which holds everything below. The throwaway spike
is on branch `spike/group-commit-sync` and is not merged.

## What is decided

The developer approved the design on 2026-12-02. All decisions below are `Status: decided`:

- [`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md):
  DESIGN-DURABILITY-001 to -007. Chunk bytes are durable before their row is committed, through a
  store sync before every group commit. Also the group bounds, a sync that never blocks the
  database connection, the checkpoint before freed space is reused, the session flag and the
  recovery check, failed writes and syncs, and how crash safety is tested.
- [`../../docs/design/damaged-data.md`](../../docs/design/damaged-data.md): DESIGN-INTEGRITY-001 to -003.
  Damaged rows carry an extended hash, files with damaged recent data become placeholders, and a
  reference ingest skips damaged content.
- [`../../docs/design/stale-backup-detection.md`](../../docs/design/stale-backup-detection.md):
  DESIGN-MAINTENANCE-004 to -006. A record of overwritten store ranges next to the store, the
  validity check of a backup, and the partial restore.

The requirements behind them are draft requirements REQ-RELIABILITY-003 to -006,
REQ-INTEGRITY-004 and REQ-MAINTENANCE-009 to -011. The developer wants to review and agree them
later, once they have proven themselves during the design work. The points for that review are in
[`../review-crash-safety-requirements.md`](../review-crash-safety-requirements.md). REQ-RELIABILITY-006
was narrowed on 2026-12-02, with the developer's agreement: a failed write leaves the repository
consistent, and only a failed sync makes it possibly damaged, as DESIGN-DURABILITY-006 already
decided.

The measurements behind the design are in
[`../../performance/notes/2026-12-02-julius-ingest-group-commit-with-store-sync.md`](../../performance/notes/2026-12-02-julius-ingest-group-commit-with-store-sync.md).

## How to start

1. Confirm with the developer before starting, as for any medium/large item.
2. Write the implementation plan (the `superpowers:writing-plans` skill), in slices that each leave
   the repository working. A suggested order, to be checked while planning:
   1. The `v1` schema changes: `chunks.id` with `AUTOINCREMENT`, the extended hash width on `chunks`
      and `contents`, the new repository settings, and the table of damage events.
   2. DESIGN-DURABILITY-004, the checkpoint before the free space is built. Small, and it closes an
      existing hazard on its own.
   3. DESIGN-DURABILITY-001 and -002 for ingest: bytes before row, group commit with sync. This
      also closes the existing hazard of a failed chunk write.
   4. DESIGN-DURABILITY-003 and the group commit for the read-write mount, with the idle bound.
   5. DESIGN-DURABILITY-006, failed writes and syncs.
   6. DESIGN-DURABILITY-005 and DESIGN-INTEGRITY-001 to -003: session flag, recovery check, marking,
      placeholders, damage events, reference ingest.
   7. DESIGN-MAINTENANCE-004 to -006: overwrite record, validity check, partial restore.
   8. DESIGN-DURABILITY-007 levels 2 and 3: the `dm-log-writes` power-loss harness and the unplug
      tests.
3. Build it test-first.

## Environment needs

- **Windows with WinFSP:** the mount slices, and the acceptance criterion of DESIGN-DURABILITY-003
  (no metadata operation of a mount client waits for a running sync).
- **WSL2 / Linux with device-mapper:** the `dm-log-writes` harness. Check first whether the WSL2
  kernel on `julius` provides the `dm-log-writes` target and the `replay-log` tool. `3327` is known
  to provide `dm-delay`.
- **USB devices**, only at the end: the USB hard disk with a write cache for the mount acceptance
  measurement, and the USB stick and the USB hard disk with both removal policies for the unplug
  tests. Tell the developer in advance when they are needed.

## Progress

- **2026-12-02, Windows desktop session on julius: started, with the developer's agreement.** The
  work is split into five plans. They are kept in `.local/plans/` on julius and are not committed:
  1. **Plan 1, durable write path (done):** DESIGN-DURABILITY-001 to -004, steps 2 to 4 of the
     order above, and the stopping and reporting part of DESIGN-DURABILITY-006. Commits
     `5ab7ec50` to `ac2a9636` on `crash-recovery-requirements`, including the fixes of the final
     review and of every deferred finding.
  2. **Plan 2a, damaged data (done):** DESIGN-INTEGRITY-001 to -004. Commits `3e49b2ea` to
     `7199a1b2`. The final review found nothing Critical or Important. Its nine Minor findings
     are fixed, see
     [`damaged-data-review-deferred-findings.md`](damaged-data-review-deferred-findings.md).
  3. **Plan 2b (done):** DESIGN-DURABILITY-005 and the rest of DESIGN-DURABILITY-006: session
     flag, recovery check, per-file reporting of a rolled-back group, ingest Ctrl+C, the report of
     `dfs db-restore`. Commits `4e18dda1` to `87691ae2`, including the fixes of the final review.
     Its seven deferred Minor findings are in
     [`session-flag-review-deferred-findings.md`](session-flag-review-deferred-findings.md).
     A failed chunk write still aborts an ingest, as REQ-INGEST-004 requires;
     DESIGN-DURABILITY-006 says so now.
  4. **Plan 3 (done):** DESIGN-MAINTENANCE-004 to -006: the overwrite
     record, `dfs db-check-backup`, and the validity check of `dfs db-restore` with placeholders.
     Commits `9a9ad84a` to `c7be1784`, including the fixes of the final review. Its deferred
     findings are in
     [`backup-validity-review-deferred-findings.md`](backup-validity-review-deferred-findings.md).
  5. **Plan 4:** DESIGN-DURABILITY-007 levels 2 and 3, and the mount acceptance measurement.
     Tasks 1 to 3 are done: the power-loss loop passes 200 of 200 iterations, its negative control
     fails 39 of 50, and the acceptance criterion of DESIGN-DURABILITY-003 holds on the emulated
     device. Along the way: `synchronous = FULL` (DESIGN-DURABILITY-001), the session flag in its
     own transaction and a recovery check across sessions (DESIGN-DURABILITY-005), and
     `dfs recovery-check --force`. The log sync under the connection lock stays, see
     [`wal-sync-under-the-connection-lock.md`](wal-sync-under-the-connection-lock.md).
     Task 4, the unplug test, is done: all four pulls on a USB stick pass, see
     [`../../performance/notes/2026-12-04-julius-unplug-test.md`](../../performance/notes/2026-12-04-julius-unplug-test.md).
     An SD card failed the device check and is not suitable. The final review found nothing
     Critical. Its findings are fixed or parked, see
     [`power-loss-tests-review-deferred-findings.md`](power-loss-tests-review-deferred-findings.md).

## Closed

2026-12-04, Windows desktop session on julius: all five plans are done, on branch
`crash-recovery-requirements`. What is left is parked in tasks of its own:

- [`../review-crash-safety-requirements.md`](../review-crash-safety-requirements.md): the developer's
  review of the draft requirements.
- [`../error-output-after-a-lost-device.md`](../error-output-after-a-lost-device.md): the error
  output after a lost device.
- [`../power-loss-loop-phase-coverage.md`](../power-loss-loop-phase-coverage.md): a rerun of the
  power-loss loop that shows which phases it hits.
- [`../real-device-gaps-on-windows.md`](../real-device-gaps-on-windows.md): measurements on further
  real devices under Windows.
