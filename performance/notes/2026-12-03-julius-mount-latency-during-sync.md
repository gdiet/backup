# Mount latency during a store sync, and the cost of `synchronous = FULL` - informal experiment

**Not a `performance/measurements/` protocol.** These are short runs on an emulated slow device.
They check the acceptance criterion of DESIGN-DURABILITY-003 in
[`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md), and they
estimate what `synchronous = FULL` (DESIGN-DURABILITY-001) costs. All runs were on machine `julius`
(see [`../machines.md`](../machines.md)), in its WSL2 Debian, with release builds of branch
`crash-recovery-requirements`.

## Setup

- [`../scripts/slow-disk/setup.sh`](../scripts/slow-disk/setup.sh) `--write-ms 50 --wbps 20000000`:
  ext4 over `dm-delay` with 50 ms per write request, and a write bandwidth cap of 20 MB/s through
  the cgroup io controller. The cap applies to the processes of the `dfs-slow` cgroup, so to the
  mount, but not to the ingests of the A/B comparison below.
- [`../scripts/power-loss/measure-mount-latency.sh`](../scripts/power-loss/measure-mount-latency.sh):
  a read-write mount on that device. A prober runs a lookup of a missing name, a `mkdir` and an
  `ls` every 50 ms. A writer copies one 200 MiB file into the mount. A second counts as busy when
  the device wrote at least 5 MiB in it.
- Builds: the current code (commit `97573c5d`, `synchronous = FULL`); the same code with
  `synchronous = NORMAL`; and commit `9ce5b2e6` as a control, from before the change that keeps
  the connection lock free while an announcement syncs (and with `NORMAL`).

The prober changes the mount every 50 ms, so the group never reaches its idle bound. It ends by
its age bound, about 30 s after the first probe, or later if its store sync has to wait for the
copy's writes.

## Results

**Copy 3 s after the start, 3 runs per build.** The device writes the copy from about 8 s to
19 s at the cap rate. During these busy seconds, the slowest probe of the current build takes
116 ms (one `mkdir`), and all others stay under 40 ms. The control build stays under 15 ms. Each
of the 6 runs has one slower probe at second 30, when the group ends: 219 to 298 ms for the
current build, 218 to 330 ms for the control build.

**Copy 22 s after the start, 2 runs per build.** The copy's writes run from about 24 s to 35 s,
over the age bound. The group's store sync waits for them, and no probe waits for the store sync:
the slowest probe during the busy seconds takes 31 ms. Right after the busy seconds, when the
group commits, one probe takes 195 to 201 ms with `FULL`. With `NORMAL`, no probe of these runs
takes longer than 37 ms.

**What the slow probe at the group end is.** The commit of a group runs under the connection lock
(DESIGN-DURABILITY-003, phase 2). With `FULL`, it includes the sync of the write-ahead log, which
costs a few write requests on this device: about 200 ms at 50 ms each. A probe that arrives during
the commit waits for it. The control build has no log sync, and its store sync also runs without
the lock. Why one of its probes is slow at the group end was not determined.

**A/B of an ingest, `NORMAL` against `FULL`.** [`../scripts/slow-disk/measure.sh`](../scripts/slow-disk/measure.sh),
3 interleaved runs each, mean wall time including the final sync:

| Workload | `NORMAL` | `FULL` | Difference |
|---|---|---|---|
| 2000 files of 30 kB | 4.27 s | 4.73 s | +0.46 s |
| 20 files of 10 MB | 4.98 s | 5.40 s | +0.41 s |

These runs came right after a fresh format, while ext4 lazy init still wrote in the background.
The interleaving spreads that over both variants, but it adds noise.

The difference is a fixed cost per commit, not per byte: a session of a few seconds has a few
commits, each with one more log sync of a few write requests. Longer sessions commit at most
every 30 s, so the share shrinks with their length.

## Conclusions

- The acceptance criterion of DESIGN-DURABILITY-003 holds on this device: no metadata operation
  waits for a running store sync. This was measured on an emulated device, without a contended
  settle job.
- The measurement covers only the case without contention. The control build syncs an
  announcement of the overwrite record under the connection lock, so a probe could wait for it
  there. During the busy seconds, no probe of the control build took longer than 15 ms. The measurement therefore does not show that it
  detects a metadata operation that waits for a sync.
- With `synchronous = FULL`, a metadata operation can wait for the log sync of a group commit.
  On this device, that is about 200 ms once per group.
- The steady writes of a freshly formatted ext4 (lazy init) distorted the first runs of this
  experiment. The setup scripts now format without lazy init.
