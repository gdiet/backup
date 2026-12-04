# Power-Loss Loop

Level 2 of DESIGN-DURABILITY-007 in
[`../../../docs/design/durable-group-commit.md`](../../../docs/design/durable-group-commit.md): a
power loss at a random moment of a write session, many times in a row, each followed by a check of
the repository that the power loss left on the device.

## Requirements

- Linux with the device-mapper target `dm-flakey`, `losetup`, `dmsetup`, `mkfs.ext4`,
  `fusermount3`, `setpriv`, `setsid`, `findmnt` and `openssl`. WSL2 qualifies.
- `strace` for the options `--trace` and `--sync-delay` of `run.sh`.
- Root for the device setup. Every `dfs` call, the workload and the checks run as a normal user,
  given with `--user`. That user owns the checkout and has the Rust toolchain in
  `~/.cargo/bin`.

## Usage

From a WSL2 shell, or with `sudo` on Linux instead of `wsl.exe -d Debian -u root --`:

```
wsl.exe -d Debian -u root -- performance/scripts/power-loss/prepare.sh --user <name>
wsl.exe -d Debian -u root -- performance/scripts/power-loss/run.sh --user <name> --iterations 200
```

- `prepare.sh --user <name> [--source-mb N]` builds the release `dfs` and generates the sources
  `src/a` and `src/b` (N MiB each, default 300) and `src/small` (1 MiB). Sizes and contents are
  deterministic. It then builds `template.img`: a 2 GiB ext4 image with a repository that holds
  `/a`, of which every second file is deleted and reclaimed. The free space of the template
  therefore has many gaps, and every workload reuses freed space. A second run keeps the sources
  and rebuilds the template.
- `run.sh --user <name> --iterations N [--workload ingest|mount|both] [--seed S] [--trace]
  [--sync-delay MS]` runs the loop. `both` (the default) alternates the two workloads. The seed
  fixes the sequence of power-loss moments. `--trace` records the syncs of every `dfs ingest`, so
  that the phase of a session that a power loss cut is known (see below). `--sync-delay MS`
  implies `--trace` and holds every sync of `dfs ingest` for MS milliseconds before it starts and
  after it returns.
- `DFS_REPO_ROOT=<checkout>` makes the scripts of one checkout use the build and the state of
  another, for example the scripts of a Windows checkout under `/mnt/c` with a WSL clone.

State lives in the git-excluded `.local/power-loss` of the checkout, about 3 GB:
`results.tsv` with one line per iteration of every run, `logs/` with the output of each iteration of
the last run, and the image of a failed iteration as `failed-<n>.img`, at most 3. The image holds
the state after the check, which can have changed it, for example by marking damage. The metadata
as the power loss left it lies next to it as `failed-<n>.meta-before`, together with the events and
the trace of the workload.

## How an iteration works

The file system is ext4 on a loop device behind a `dm-flakey` target. ext4 is mounted with
`data=writeback,noauto_da_alloc`. Both options make ext4 stricter: `data=writeback` drops the
ordering of file data before metadata, and `noauto_da_alloc` drops the implicit flush on rename
and truncate. Together they keep ext4 from hiding a missing `fsync`.

Each iteration copies the template, syncs the copy, and starts a workload that writes `src/b` as
`/b`. Without the sync, the first flush of the workload would also write the copy back, and the
duration of a workload would vary by seconds. The workloads:

- `ingest` runs one `dfs ingest` per top-level directory of `src/b`, four sessions in a row. Power
  losses can therefore also hit the start and the end of a session.
- `mount` mounts the repository read-write and copies the files in three bursts with pauses of
  10 s, longer than the idle bound of a group (DESIGN-DURABILITY-002). Then it unmounts.

The workload appends every file of `/b` to `committed.txt` as soon as the file is in a committed
group. That file lies outside the device under test.

After a random delay between 0 and the duration of an undisturbed run, the power fails. The
workload stops, `committed.txt` is taken as it is at that moment, and the `dm-flakey` table
switches to `drop_writes`: every later write is reported as done but never reaches the device.
Then the workload is killed, the file system is unmounted, writes are allowed again, and the file
system is mounted again, which replays its journal. What the device holds then is what a power
loss at that moment leaves behind.

Four calibration runs per workload come first. Each checks that `check.sh` passes without a power
loss. The duration of an `ingest` varies by a second or more from run to run. The delays are
therefore drawn up to the median duration of the last three runs, which run with warm caches.

## Which phase a power loss cut

The workload writes `events.txt` next to `committed.txt`: the start and the end of each session,
burst and pause, and of the unmount. With `--trace`, each `dfs ingest` runs under `strace`, which
records every `fsync` and `fdatasync` of dfs with its file and its duration. `strace` runs in a
process group of its own, so the power loss does not stop it. It still records the end of a sync
that was running at that moment. [`phase.awk`](phase.awk) derives from both the phase of the
power loss, and `run.sh` writes it into the column `phase` of `results.tsv`.

The phases of a traced `ingest` session follow the order of its syncs:

| Phase | From | To |
|---|---|---|
| `session-start` | the start of the session | the WAL checkpoint |
| `checkpoint` | the WAL sync before the first sync of the database file | the end of that sync |
| `writing` | the end of the checkpoint | the store sync of the group |
| `record` | a sync of an announcement in the overwrite record, while the session writes | its end |
| `store-sync` | a sync of a store file | its end |
| `high-water` | a sync of the overwrite record's high-water mark, after the store sync | its end |
| `sync-to-commit` | the end of the store sync, apart from `high-water` | the end of the commit |
| `after-commit` | the end of the commit | the end of the session |

Outside a session, the phases are `startup`, `between-sessions` and `finished`. Without `--trace`,
a power loss within a session shows as `session`. The phases of `mount` are `mount-start`,
`burst`, `pause`, `unmount` and `finished`.

Store syncs take most of the time of a session. The phases around the other syncs last only about
10 ms each, so random moments rarely hit them. `--sync-delay MS` holds each sync for MS
milliseconds before it starts, with its data written but not yet durable, and after it returns,
with its data durable but the next step not yet begun. These phases then last long enough for
random moments to hit them often. The delay changes only the timing of dfs, not the order of its
writes and syncs.

On julius, three runs of 100 `ingest` iterations, one with `--trace` and two with
`--sync-delay 50`, all pass. Of their 300 power losses, 35 hit the time between a store sync and
its commit, 12 the sync of a line of the overwrite record, and 7 the WAL checkpoint at the start
of a session. The
[test record](../../notes/2026-12-03-julius-power-loss-loop.md) lists every phase.

## Mount latency

`measure-mount-latency.sh` does not belong to the loop. It measures how long metadata operations
of a read-write mount take while the store syncs and while a group commits (DESIGN-DURABILITY-003).
It needs the slow device of [`../slow-disk/setup.sh`](../slow-disk/setup.sh). Its header lists the
options.

## What `check.sh` checks

1. A write lock that the killed process left behind is removed with `dfs unlock`.
2. `dfs recovery-check` finds no damage.
3. `dfs damage-events` lists no damage.
4. `dfs restore --verify` of `/a` and `/b` succeeds: every live file matches its stored hash.
5. Every file that the template kept in `/a` equals its source, and `/a` holds no other file. Every
   file in `/b` equals its source. After a mount, a file can also be empty: a mount commits a new
   file before its content, and the content can be lost with the open group. An ingest commits a
   file only with its content.
6. Every file in `committed.txt` exists in `/b` and equals its source: a power loss loses at most
   the open group (DESIGN-DURABILITY-001).
7. A follow-up `dfs ingest` succeeds and does not replace the overwrite record.
8. The template's metadata backup is still `valid` for `dfs db-check-backup`.

## Negative control

`no-store-sync.patch` turns `ByteStore::sync()` into a no-op. The loop must then fail: a group is
committed while its bytes are still only in the page cache, and the power loss drops them.

```
git apply performance/scripts/power-loss/no-store-sync.patch
cargo build --release -p cli
wsl.exe -d Debian -u root -- performance/scripts/power-loss/run.sh --user <name> \
  --iterations 50 --workload ingest
git checkout -- crates/store/src/lib.rs
```

On julius, 39 of 50 iterations fail. The 11 that pass lose power within about 1.1 s, before the
first session commits. Every failure shows up in `restore --verify` (check 4) or in the committed
files (check 6).

The recovery check (check 2) finds the damage in 16 of the 39 failures: in every one where the
power loss interrupted an open write session. It also finds damage in the sessions that ended
regularly before it. In the other 23, the power loss came after a session had ended regularly,
while no later session had set the "write session open" flag yet. In 17 of them, all four sessions
of the workload had ended. No check is due then. This is the gap that DESIGN-DURABILITY-005
describes for a device that is unplugged right after a regular end. With the sync removed, that gap
is as wide as the time until the page cache is written back, so it is far wider than on a real
device.

With `--workload mount`, 17 of 50 iterations fail. Every failure lies in a pause, after the idle
bound had ended the group of the burst before. The recovery check finds the damage in all 17: a
mount keeps its write session open across its groups, so the flag is set at every power loss.
The list of committed files catches none of them, because the workload adds the files of a burst
to it only at the end of the pause.

## What the loop shows, and what it does not

It shows that the order of store sync, commit and reuse of freed space holds under the `fsync`
contract of Linux, on a file system that is configured not to hide a missing `fsync`.

It does not show:

- **Windows and NTFS.** `dm-flakey` needs Linux, and no NTFS driver with write support is part of
  the WSL2 kernel. The unplug tests of DESIGN-DURABILITY-007 cover Windows.
- **Devices that ignore flushes.** `dm-flakey` keeps every write that reached it before the power
  loss, flushed or not. A real device can lose writes from its own cache. The recovery check
  covers that case. After a power loss right after a regular end, it runs only when started with
  `dfs recovery-check --force` (DESIGN-DURABILITY-005).
- **The phases of a mount.** Only `dfs ingest` runs under `strace`. The phase of a power loss in
  a mount is known only by burst and pause, not by sync.
- **Every possible moment.** The moments are random, not exhaustive. An alternative that replays
  every write and every flush of a run (`dm-log-writes`) was considered and rejected; see
  DESIGN-DURABILITY-007.
