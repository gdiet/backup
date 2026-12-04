# The power-loss loop on julius - test record

**Not a `performance/measurements/` protocol.** This records one run of the power-loss loop of
DESIGN-DURABILITY-007 level 2 in
[`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md), with
[`../scripts/power-loss/`](../scripts/power-loss/). It is a correctness test, not a measurement of
speed. All runs were on machine `julius` (see [`../machines.md`](../machines.md)), in its WSL2
Debian.

## Setup

- Kernel `6.18.33.2-microsoft-standard-WSL2`, 4 CPUs, 3 GB RAM for WSL2.
- A 2 GB ext4 image on a loop device, under a `dm-flakey` target. ext4 is mounted with
  `data=writeback,noauto_da_alloc`, so that it does not hide a missing `fsync`.
- The template repository holds /a (300 MiB source, every second file deleted and reclaimed). Each
  iteration writes /b (300 MiB source) into a copy of it.
- Release build of commit `97573c5d` (branch `crash-recovery-requirements`), scripts of commit
  `dc845968`.
- `run.sh --iterations 200 --workload both --seed 1`: 100 iterations each of `ingest` and `mount`,
  alternating.

The moment of the power loss is uniform between 0 and the duration of the calibration run of the
workload: 6456 ms for `ingest`, 25043 ms for `mount`. The drawn delays ranged from 15 ms to
24993 ms.

## Result

All 200 iterations pass. The run took 43 minutes.

In 71 of the 100 `ingest` iterations and 8 of the 100 `mount` iterations, the workload had already
finished when the power loss came. Those iterations test the state after a regular end. The other
121 iterations cut a running workload. The `ingest` workload ran faster in the loop than in its
calibration run, so its delays cover the running workload less evenly than intended. With uniform
delays up to 6456 ms, 29 unfinished iterations mean that an `ingest` in the loop took about 1.9 s.
Only 29 power losses therefore cut a running `ingest`, across four sessions of about 0.5 s each.

The loop does not record which phase of a session a power loss cut. This run therefore gives no
evidence that a power loss hit the WAL checkpoint at the start of a session, a change of the
overwrite record, or the moment between a store sync and its commit. With so few cuts in a
running `ingest`, such a hit is unlikely.

## An earlier run, and the harness fault it found

A first run of 200 iterations on the same code had one failure, in a `mount` iteration. ext4
reported "Structure needs cleaning" when the check created the write lock file. The kernel log
showed the cause in the harness, not in DedupFS:

1. After the power loss, a killed process of the workload still held the ext4 file system, and
   `umount` reported "target is busy" (5 of 200 iterations).
2. `run.sh` fell back to a lazy unmount and allowed writes again.
3. The old file system was torn down only after that. Its final writes reached the device on top
   of a state that missed the dropped writes, and marked it clean.
4. The next mount ran without a journal recovery and found deleted inodes still referenced and a
   corrupt block bitmap.

`run.sh` now waits until the device has no opener before it allows writes again (commit
`19f86138`). The order of the teardown and `allow_writes` was checked with a process that held the
mount across the power loss: with the lazy unmount, the teardown came 2.5 s after `allow_writes`;
with the wait, it came before. The corruption itself was not reproduced outside the loop. The run
above uses the fixed harness.

## Negative control

With [`no-store-sync.patch`](../scripts/power-loss/no-store-sync.patch), 39 of 50 `ingest`
iterations fail, and the recovery check finds damage in 16 of them. The power-loss
[`README.md`](../scripts/power-loss/README.md) explains the numbers. The loop therefore detects a
missing store sync.

A second control comes from the loop itself. With `synchronous = NORMAL`, SQLite syncs the log
only at a checkpoint, so a commit returns before it is durable. 3 of 6 `mount` iterations then
fail: files of a committed group are missing after the power loss (check 6). With
`synchronous = FULL` (DESIGN-DURABILITY-001), a run of 6 iterations of both workloads passes. The
loop therefore also detects a commit that is not durable.
