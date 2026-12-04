# The log sync of a group commit while the device writes - informal experiment

**Not a `performance/measurements/` protocol.** These are short runs on an emulated slow device.
They check whether the sync of the write-ahead log in a group commit gets longer when the device
still writes store data. That sync runs under the connection lock (DESIGN-DURABILITY-003 in
[`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md)), so a
metadata operation of a mount waits for it. All runs were on machine `julius` (see
[`../machines.md`](../machines.md)), in its WSL2 Debian, with release builds of branch
`crash-recovery-requirements` at commit `25e8742c`.

## Setup

- [`../scripts/slow-disk/setup.sh`](../scripts/slow-disk/setup.sh) `--write-ms 50 --wbps 20000000`,
  as in [`2026-12-03-julius-mount-latency-during-sync.md`](2026-12-03-julius-mount-latency-during-sync.md).
- [`../scripts/power-loss/measure-mount-latency.sh`](../scripts/power-loss/measure-mount-latency.sh)
  `--mb 1500 --copy-after 10 --trace`: the copy is twice the kernel's dirty limit in this machine
  (about 700 MB). `--trace` logs every `fsync` of the mount with its file and duration (strace),
  and every request of the slow device (blktrace).
- Builds: the current code (`synchronous = FULL`), and the same code with `synchronous = NORMAL`.
- Runs: three with `FULL` and trace, two with `NORMAL` and trace, one with `FULL` without trace as
  a control for the cost of strace.

The mount keeps the data of an open file in its write cache, in memory and in a spill file in the
temporary directory of the operating system. The store receives the data only when the file is
settled after its `close`. The device therefore writes nothing during the copy itself. It writes
during the store syncs that follow, at the cap rate, until the end of the session.

## Results

**The log sync does not wait for store writes.** The three `FULL` runs have 19 group commits that
follow a store sync. Their log sync takes 229 to 303 ms each, the same as on an idle device. In
the second before each of them, the device wrote 5 to 23 MiB of store data: the end of the store
sync. During the log sync, it wrote no store data in any of them (blktrace, requests of 256 KiB
and more).

The reason is the order of the two phases. The commit runs right after the store sync, which has
written all store data of the group and has flushed the device cache. Settle jobs that write
chunk bytes while the group closes write into the page cache of the kernel. The kernel writes
those back only with the next store sync, or by its own background writeback once the data is
older than 30 s or exceeds a share of the memory. In these runs, that background writeback never
ran during a commit.

**What a mount client notices.** A probe that arrives during such a commit waits for it once:
210 to 261 ms in the four cases where a probe ran then. With `NORMAL`, no commit of these runs
syncs the log.

**Other slow probes come from the load of the machine.** In all runs, single probes take 100 to
850 ms during the copy and while the mount settles the copied file: it hashes 1500 MiB, reads the
spill file, and the memory fills with dirty pages. The device mostly writes nothing then. The
`NORMAL` runs show the same probes, up to 778 ms, without any log sync. Some commits in this
phase took longer: up to 710 ms for the log sync, with no store writes at the device. The first
commit of each run, at about 30 s, took 291 to 413 ms. Its group held only the metadata of the
probes.

**strace.** The control run without trace shows the same picture: one probe of 222 ms and one of
350 ms, each while the device wrote nothing, and single `mkdir` probes up to 124 ms. strace stops
the mount at every system call, because its `--seccomp-bpf` option does not work for a mount that
needs the setuid helper `fusermount3`.

## Limits

- The emulated device has a volatile cache that drains fast: the loop device writes into the page
  cache of the guest, and its flush syncs the image file on the host's SSD. The slow part, the
  bandwidth cap, sits above it. A real hard disk with a write cache drains its cache at the speed
  of the disk. Because the store sync flushes that cache right before the commit, the same order
  of phases applies there, but it is not measured.
- Only Linux was measured. Windows writes cached data back on its own schedule, so there, store
  data may be at the device when a commit runs.

## Conclusions

- On this device, the log sync of a group commit stays at about 250 ms also during a large copy.
  Writes that settle jobs queue while a group closes do not reach the device before the commit.
- A device write cache does not make the commit slower here, because the store sync drains it
  right before.
