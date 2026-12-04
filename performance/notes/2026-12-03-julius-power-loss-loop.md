# The power-loss loop on julius - test record

**Not a `performance/measurements/` protocol.** This records the runs of the power-loss loop of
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

This run did not record which phase of a session a power loss cut. It therefore gives no evidence
that a power loss hit the WAL checkpoint at the start of a session, a change of the overwrite
record, or the moment between a store sync and its commit. With so few cuts in a running `ingest`,
such a hit is unlikely. The phase runs below give that evidence.

## Phase runs

Three runs of 100 `ingest` iterations on 2026-12-04 record which phase each power loss cut. The
[`README.md`](../scripts/power-loss/README.md) defines the phases ("Which phase a power loss cut").

- Release build of commit `407daff0`, scripts of commit `2e1b96c1`.
- Each iteration syncs its copy of the template before the workload starts. The delays are drawn
  up to the median duration of three warm calibration runs.
- Run A: `--trace --seed 1`, delays up to 3572 ms (calibration runs of 2930, 3572 and 3751 ms).
- Runs B and B2: `--sync-delay 50`, seeds 2 and 3, delays up to 9155 ms and 9528 ms. Every sync
  of `dfs ingest` is held for 50 ms before it starts and after it returns.

All 300 iterations pass. The power losses hit these phases:

| Phase | A | B | B2 | Total |
|---|---:|---:|---:|---:|
| `startup` | 2 | 0 | 0 | 2 |
| `session-start` | 0 | 20 | 13 | 33 |
| `checkpoint` | 1 | 2 | 4 | 7 |
| `writing` | 40 | 23 | 31 | 94 |
| `record` | 1 | 3 | 0 | 4 |
| `store-sync` | 26 | 18 | 19 | 63 |
| `high-water` | 3 | 2 | 3 | 8 |
| `sync-to-commit` | 3 | 14 | 10 | 27 |
| `after-commit` | 1 | 16 | 12 | 29 |
| `between-sessions` | 1 | 2 | 1 | 4 |
| `finished` | 22 | 0 | 7 | 29 |

The three phases that the first run left without evidence are covered:

1. **Between a store sync and its commit**: 35 power losses, 27 in `sync-to-commit` and 8 while
   the high-water mark of the overwrite record was synced.
2. **A change of the overwrite record**: 12 power losses during the sync of a record line, 4 of
   them in an announcement and 8 in a high-water mark. None of them hit a rewrite of the whole
   record, which this workload does not cause.
3. **The WAL checkpoint at the start of a session**: 7 power losses.

Store syncs take most of a session without the delay. Run A therefore hits the short phases only
a few times each. The delay of runs B and B2 makes each of them last between about 60 ms and
200 ms per session.

In run A, 22 iterations cut a finished workload. In the loop, an `ingest` usually ended after
about 2.5 s, while the calibration runs took 2.9 s to 3.8 s. The calibration runs of B and B2
varied less, and only 7 of their 200 iterations cut a finished workload.

Two runs on earlier states of the scripts also passed every iteration. One run of 100 drew its
delays from a single warm calibration run of 3957 ms, and 33 of its iterations cut a finished
workload. The median of three runs replaced it. Another run stopped after 71 iterations, because
a power loss after 23 ms came before the workload had written its first event, and `run.sh` could
not derive a phase. `run.sh` now records `startup` then.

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

The same patch with `--workload mount --iterations 50 --seed 1`, on the build of commit `407daff0`
and the scripts of commit `2e1b96c1`, makes 17 of 50 iterations fail. The delays went up to
22838 ms. 7 power losses hit a burst and all pass. 43 hit a pause, and 17 of them fail. The
failures lie between 6.3 s and 9.9 s and between 17.1 s and 21.5 s: in the first and the second
pause, after the idle bound had ended the group of the burst before. In each failure, the recovery
check finds damage (checks 2 and 3), in 1 to 37 files. The list of committed files catches none of
them, because the workload adds the files of a burst to it only at the end of the pause. The loop
therefore detects a missing store sync in a mount, too, through the recovery check.

A second control comes from the loop itself. With `synchronous = NORMAL`, SQLite syncs the log
only at a checkpoint, so a commit returns before it is durable. 3 of 6 `mount` iterations then
fail: files of a committed group are missing after the power loss (check 6). With
`synchronous = FULL` (DESIGN-DURABILITY-001), a run of 6 iterations of both workloads passes. The
loop therefore also detects a commit that is not durable.
