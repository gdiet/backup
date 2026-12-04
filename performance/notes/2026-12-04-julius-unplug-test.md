# The unplug test on julius - test record

**Not a `performance/measurements/` protocol.** This records the unplug test of
DESIGN-DURABILITY-007 level 3 in
[`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md), with
[`../scripts/unplug/`](../scripts/unplug/README.md). It is a correctness test, not a measurement of
speed. All runs were on machine `julius` (see [`../machines.md`](../machines.md)), under Windows
10, on 2026-12-04.

## Setup

- Release build of commit `25e8742c` (branch `crash-recovery-requirements`). The scripts are those
  of the commit that adds this note.
- The template repository holds /a (100 MiB source, every second file deleted and reclaimed). The
  workload writes /b (2000 MiB source in the four directories `d0` to `d3`).
- Two devices, both formatted with NTFS:
  - a 32 GB SDHC card in the built-in Realtek RTS5208 card reader, which is attached over PCIe;
  - a 4 GB USB stick ("General USB Flash Disk").
- The removal policy "quick removal" is the default for both. For the card, "better performance"
  was also tested. Windows does not let the device cache of the card be switched.

## The device check

`flush-test.ps1` checks whether a device keeps what `FlushFileBuffers` has confirmed. It appends
4 KiB blocks to a file, flushes after each block, and records each confirmed block on the internal
disk. The device is pulled after 10 s. The check then expects every confirmed block, intact.

| Device | Removal policy | Confirmed blocks | Result |
|---|---|---|---|
| SD card | better performance | 1936 | the last confirmed block is missing |
| SD card | better performance | 1759 | 487 blocks damaged, from block 281 on |
| SD card | quick removal | 2026 | the last confirmed block is missing |
| SD card | quick removal | 1704 | 488 blocks damaged, from block 281 on |
| USB stick | quick removal | 1485 | all blocks intact |
| USB stick | quick removal | 1469 | the last confirmed block is missing |
| USB stick | quick removal | 1434 | the last confirmed block is missing |

Both devices lose the last confirmed write in some runs. Everything confirmed before it stays
intact on the stick.

The card also destroys data that it confirmed about 10 s before the pull. In both such runs, the
damage starts at block 281 and covers about 2 MiB of the file. Some blocks there hold zeros or
foreign data, and some hold the first sector of the next block in their last sector. The same file
region was intact in the runs without such damage and in a run without a pull. The card therefore
has no defect at that place. The damage comes from the pull, most likely from the card's own
management of its flash memory. No program can protect against that.

## The dfs runs

`start.sh` builds the template and runs the workload. A window tells the developer when to pull.
`check.sh` then runs the checks of the power-loss loop: the recovery check finds no damage, every
live file matches its hash, and every file of a committed group is complete.

| Device | Policy | Workload | Pulled | Result |
|---|---|---|---|---|
| SD card | quick removal | ingest | 5 s into the first session | pass |
| SD card | quick removal | ingest | 10 s into the third session | pass |
| SD card | quick removal | ingest | right after the second session ended | pass |
| SD card | quick removal | mount | 12 s into the second burst | pass |
| SD card | better performance | ingest | 5 s into the first session | pass |
| SD card | better performance | ingest | 10 s into the third session | pass |
| SD card | better performance | ingest | right after the second session ended | fail |
| USB stick | quick removal | ingest | 30 s into the first session | pass |
| USB stick | quick removal | ingest | 60 s into the second session | pass |
| USB stick | quick removal | ingest | right after the first session ended | pass |
| USB stick | quick removal | mount | 60 s into the second burst | pass |

On the stick, a session takes about 2 minutes, so the moments are later than on the card. The
third stick run hits the same moment as the failed card run: the ingest of the next session had
just opened the repository. On the stick, even the session committed right before the pull is
complete.

In the failed run, the metadata database is damaged, and no command can open it. 36 of its 87 pages
hold only zeros. The pull came about one second after the ingest of the second session closed the
database. At that point, SQLite copies the log into the database file, flushes the file, and only
then deletes the log. The zeroed pages fit the card's behaviour in the device check, and do not
point to a fault in dfs. The metadata as the pull left it is not preserved: the first command of
the check had already opened the database. `check.sh` now copies the metadata before it runs any
command.

The run of the mount workload with "better performance" on the card was not done, because the
device check had shown by then that the card is not suitable.

## Result

On the USB stick, every pull leaves a repository without damage, with every committed group
complete. That holds for a pull during a session, during the commit of a mount, and right at the
start of the next session. The stick loses at most the last confirmed write, and it keeps the order
of everything before it. The consistency of a repository relies on no more than that.

The SD card in this card reader does not keep confirmed data, with either removal policy. A
repository on such a medium can be destroyed by a pull, also when dfs works correctly. A metadata
backup on another device is then the only way back.

A USB hard disk and the stick with "better performance" are not part of level 3, and were not
tested.

## Findings about the error output

The runs showed four weaknesses of the error output. None of them affects the data. They are
recorded in
[`../../agent-todos/error-output-after-a-lost-device.md`](../../agent-todos/error-output-after-a-lost-device.md).
