# Unplug Test

Level 3 of DESIGN-DURABILITY-007 in
[`../../../docs/design/durable-group-commit.md`](../../../docs/design/durable-group-commit.md): a
USB stick is pulled during a write session on Windows, and the repository on it is checked
afterwards. It covers what the power-loss loop of [`../power-loss/`](../power-loss/README.md)
cannot: Windows, NTFS or exFAT, and a real device with its own cache.

## Requirements

- Windows with Git Bash and `cargo`. Git Bash brings `openssl` and the other tools.
- WinFSP for the mount workload.
- About 5 GB free on the internal disk: 2.1 GB of sources, and up to 2.2 GB of restored files
  while a check runs.
- A USB stick with at least 3 GB free.

## Usage

All commands run in Git Bash, from the root of the checkout. `E:` stands for the drive of the
stick.

```
performance/scripts/unplug/prepare.sh
performance/scripts/unplug/start.sh E: ingest
performance/scripts/unplug/check.sh E:
```

- `prepare.sh` builds the release `dfs` and generates the sources in `.local/unplug/src`, with
  `make_set` of the power-loss scripts: `a` (100 MiB), `b` (2000 MiB) and `small` (1 MiB).
- `start.sh <drive or directory> ingest|mount` builds the template repository
  `dfs-unplug-repo` on the stick, then runs the workload. The template is the same as in the
  power-loss loop: `/a` ingested, every second file deleted and reclaimed. The workload writes
  `b` as `/b` and logs every step with the seconds since it started.
  - `ingest` runs one `dfs ingest` per top-level directory, four sessions in a row.
  - `mount` mounts the repository read-write with WinFSP and copies `d0` in. It waits until
    `dfs stats` shows the full size of `/b/d0`, so until that group is committed, and then copies
    `d1` in.
- `check.sh <drive or directory>` runs the checks of the power-loss loop on the repository. They
  are listed in the [power-loss README](../power-loss/README.md#what-checksh-checks).

The workload appends every file of `/b` to `.local/unplug/committed.txt` once its group is
committed. That list lies on the internal disk. The check requires every listed file to be
complete after the pull.

A directory on the internal disk instead of a drive runs the same workload without a device to
pull. That shows that the scripts and the checks pass without an interruption.

## Procedure

Four pulls, with the removal policy "quick removal", the default of Windows for a USB stick:

1. `ingest`, pulled early in the first session.
2. `ingest`, pulled in the middle of the workload.
3. `ingest`, pulled right after a session ended.
4. `mount`, pulled during the second burst.

After each pull: plug the stick in again, then run `check.sh`. If the write lock of the
interrupted process is still there, the check removes it with `dfs unlock`.

A recovery check that finds damage can mean that the stick does not honour flushes. It does not
necessarily mean a fault in `dfs`. Such a pull is repeated once, to tell the two apart.
