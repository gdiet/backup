# Unplug Test

Level 3 of DESIGN-DURABILITY-007 in
[`../../../docs/design/durable-group-commit.md`](../../../docs/design/durable-group-commit.md): a
USB stick is pulled during a write session on Windows, and the repository on it is checked
afterwards. It covers what the power-loss loop of [`../power-loss/`](../power-loss/README.md)
cannot: Windows, NTFS, and a real device with its own cache. exFAT was not tested.

## Requirements

- Windows with Git Bash and `cargo`. Git Bash brings `openssl` and the other tools.
- WinFSP for the mount workload.
- About 5 GB free on the internal disk: 2.1 GB of sources, and up to 2.2 GB of restored files
  while a check runs.
- A device to pull with at least 3 GB free, for example a USB stick. The pulls can damage other
  data on it, so it should hold nothing that exists only there.

## Usage

All commands run in Git Bash, from the root of the checkout, except for the device check below.
`E:` stands for the drive of the device.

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
  - `--pull-at <moment>` shows a window "PULL THE DEVICE NOW", with a sound, at that moment. A
    moment is `start:<dir>` or `end:<dir>`, optionally followed by `+<seconds>`, for example
    `start:d1+20` or `end:d0`. A window "Get ready" comes before it: when the workload starts, or
    at the moment of `--ready-at <moment>`. On a slow device, `--ready-at` spares a long wait.
- `check.sh <drive or directory>` runs the checks of the power-loss loop on the repository. They
  are listed in the [power-loss README](../power-loss/README.md#what-checksh-checks). The metadata
  as the pull left it is copied to `.local/unplug/work/meta-before` first.

The workload appends every file of `/b` to `.local/unplug/committed.txt` once its group is
committed. That list lies on the internal disk. The check requires every listed file to be
complete after the pull.

A directory on the internal disk instead of a drive runs the same workload without a device to
pull. That shows that the scripts and the checks pass without an interruption.

## The device check

A device that loses data it has confirmed as written can damage the repository even when `dfs`
works correctly. A failed check on it says nothing about `dfs`. `flush-test.ps1` therefore checks
the device first, without `dfs`. It runs in Windows PowerShell:

```
powershell -ExecutionPolicy Bypass -File performance\scripts\unplug\flush-test.ps1 -Drive E:
powershell -ExecutionPolicy Bypass -File performance\scripts\unplug\flush-test.ps1 -Drive E: -Check
```

The first command appends 4 KiB blocks to `E:\dfs-flush-test.bin` and calls `FlushFileBuffers`
after each. It records every confirmed block in `.local/unplug/flush-ack.txt` on the internal disk,
and shows the pull window after 10 s. The second command, after the device is back, checks that
every confirmed block is on the device and intact. `-NoPull -Seconds 5` writes for 5 s without a
pull window, as a dry run.

A device is suitable if, over a few pulls, it loses at most the very last confirmed block. Losing
that block means that the device confirms a write before it is durable. Everything before it still
arrives in order. The consistency of a repository relies on no more than that. The lost write can
be the commit of the last group, as after a power loss a moment earlier. A device that damages
blocks it confirmed earlier is not suitable.

## Procedure

Check the device with `flush-test.ps1` first. Then a calibration run without `--pull-at` shows how
long the sessions take on it. Then four pulls:

1. `ingest`, pulled early in the first session.
2. `ingest`, pulled in the middle of a later session.
3. `ingest`, pulled right after a session ended: `--pull-at end:d0`.
4. `mount`, pulled during the second burst, while its group is written.

After each pull: plug the device in again, then run `check.sh`. If the write lock of the
interrupted process is still there, the check removes it with `dfs unlock`.

A pull that leaves damage on a device that passed the device check points to a fault in `dfs`.
Repeat it, and keep `.local/unplug/work/meta-before` for the analysis.
