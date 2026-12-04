# Measure the group commit and the unplug test on more real devices under Windows

**Why parked**: came up in the final review of Plan 4 "power-loss tests", as points the reviewer
set aside as outside the plan. They need hardware that was not part of the plan (a USB hard disk
with a write cache) and the developer at the machine to plug and pull devices.
**Size**: medium/large (confirm with the developer first; it needs the developer's time and
devices)
**Opened**: 2026-12-04, by a native Windows session (Desktop app)
**Context**: DESIGN-DURABILITY-003 and DESIGN-DURABILITY-007 level 3 in
[`../docs/design/durable-group-commit.md`](../docs/design/durable-group-commit.md);
[`../performance/scripts/unplug/README.md`](../performance/scripts/unplug/README.md);
[`../performance/notes/2026-12-04-julius-unplug-test.md`](../performance/notes/2026-12-04-julius-unplug-test.md)

Two gaps are documented, but no task closes them:

1. **The stall at a group commit on Windows.** A group commit syncs the write-ahead log under the
   connection lock (DESIGN-DURABILITY-003). On the emulated Linux device, a metadata operation of
   a mount waits about 250 ms for it, once per group. The design document states that the
   background writeback of the operating system can still write store data during a commit, and
   that Windows was not measured. A measurement on Windows with a slow device that has a write
   cache, for example a USB hard disk, would show whether the stall stays below the revisit
   condition of the deferred options (more than 500 ms, or frequent).
2. **Level 3 on further devices.** The unplug test covers a USB stick with the removal policy
   "quick removal". A USB hard disk, and the policy "better performance", were not tested. The
   same scripts can test such a device, after the device check with `flush-test.ps1`.

Both are optional for the release of the crash-safety feature. The developer decides whether and
when they are worth the effort.
