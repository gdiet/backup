# The write-ahead log sync of a group commit runs under the connection lock

**Why parked**: an out-of-scope finding of the mount latency measurement (plan 4, task 3, of the
crash-safety work on branch `crash-recovery-requirements`). Deciding what to do needs a measurement
under load first, and the developer decides afterwards. A measurement on the emulated slow device
in WSL2 follows right away; a real USB hard disk with a write cache would give better numbers.
**Size**: medium/large (confirm with the user first)
**Opened**: 2026-12-04, by the Windows session with the WSL2 clone on `julius`
**Context**: DESIGN-DURABILITY-001 and DESIGN-DURABILITY-003 in
[`../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md);
[`../performance/notes/2026-12-03-julius-mount-latency-during-sync.md`](../../performance/notes/2026-12-03-julius-mount-latency-during-sync.md)

A group ends in two phases (DESIGN-DURABILITY-003). The long store sync runs without the lock of
the database connection, and the measurement confirmed that no mount operation waits for it. The
`COMMIT` of phase 2 runs under the lock. With `synchronous = FULL` (DESIGN-DURABILITY-001), SQLite
syncs the write-ahead log inside that `COMMIT`. Every mount operation that needs the connection,
including a lookup or a directory listing, waits for that sync. On the emulated device (50 ms per
write request, 20 MB/s), that was about 200 ms once per group, measured with no other writes
queued.

On a device with a write cache, the log sync also flushes the device cache. During phase 1, settle
jobs may keep writing chunk bytes. If those writes are queued at the device when the commit runs,
the flush waits for them, and the mount stalls for that long. That is the concern behind the
rejected alternative "a second, short sync under the lock" in DESIGN-DURABILITY-003.

`synchronous = FULL` itself stays: without it, a commit is durable only at the next checkpoint,
and a power loss can lose far more than the open group. The question is only where its sync runs.

Options, as discussed with the developer:

- **A, keep it and document it.** First measure the bad case: a mount with writes still queued
  when a group commits, with `blktrace` to see the flush and what is queued before it. If the
  stall stays at a few hundred milliseconds, a sentence in DESIGN-DURABILITY-003 and in the manual
  is enough. The manual can then say that a device write cache speeds up writes, but can make a
  mount feel slower for a moment at the end of a group while a large copy runs.
- **B, `synchronous = NORMAL` plus an own log sync outside the lock.** `COMMIT` without a sync,
  release the lock, then `fdatasync` the `-wal` file through an own handle, and only then report
  the group as committed. The runtime cost of the sync stays, only the stall goes away. It relies
  on SQLite details: the name and the lifetime of the `-wal` file, and that an own handle flushes
  the same data. On Windows, whether `FlushFileBuffers` on an own handle does that needs checking.
- **C, a separate read-only connection.** Lookups and listings run on a second connection. In WAL
  mode, a reader never waits for a commit, so only changing operations such as `mkdir` would wait
  for the log sync. This is the largest change, and it also brings parallel reads.

The developer's plan: measure A first, then decide between "keep it", B and C with real numbers.

## Measurement, 2026-12-04

[`../performance/notes/2026-12-04-julius-log-sync-at-group-commit-under-load.md`](../../performance/notes/2026-12-04-julius-log-sync-at-group-commit-under-load.md),
on the emulated device in WSL2, with a copy of 1500 MiB and strace and blktrace:

- 19 group commits right after a store sync: log sync 229 to 303 ms each, no store data written
  during any of them. A probe that arrived then waited 210 to 261 ms, once per group.
- The concern above does not materialize there. The commit follows directly on the store sync,
  which has drained the device and its cache. Bytes that settle jobs write while the group closes
  stay in the page cache until the next store sync.
- Slow probes of up to 850 ms during the copy and the settling of the file come from the load of
  the machine. The `NORMAL` build shows them as well, without any log sync.
- Not measured: a real hard disk with a write cache, and Windows, whose background writeback may
  put store data at the device during a commit.

## Decision and closing, 2026-12-04

The developer chose A: keep the log sync under the lock. As long as no stalls over 500 ms show up,
and as long as stalls stay rare, the manual does not mention it. The result and the options B and
C are recorded in DESIGN-DURABILITY-003, in
[`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md) ("Alternatives
considered and deferred: moving the log sync out of the lock"), so that they are found again if
longer stalls appear. Closed by the Windows session on `julius`.
