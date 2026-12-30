# Plan: speed of `dfs` compared with the predecessor on Windows

**Status: approved by the developer and carried out on 2026-12-30.** The results, and the changes
against this plan, are in
[`2026-12-30-julius-comparison-with-predecessor.md`](2026-12-30-julius-comparison-with-predecessor.md).

This plan covers point 13 of [`../../docs/first-release.md`](../../docs/first-release.md) for
Windows. The question is whether `dfs` is at least as fast as the predecessor in five everyday
workflows.

## What is compared

- `dfs`: branch `rust` at `3144abaf`, release build.
- Predecessor: 6.2.0-RC1 (`2025.04.21-8ddaea5b`), as released, with its bundled Java 21.0.7, H2
  2.3.232 and the memory limits of its own scripts (256 MB, mount 512 MB). A program copy in the
  temp folder is used.
- Machine: `julius`, native Windows, on AC power. Details are in [`../machines.md`](../machines.md).

## Data

All data is generated, unique and random. The sizes are those of the workload catalog in
[`../methodology.md`](../methodology.md).

| Repository on | Many small files | Few large files | Rounds |
|---|---|---|---|
| internal SSD (C:) | 10,000 x 30 KB (300 MB) | 100 x 10 MB (1 GB) | 5 |
| slow USB drive (E:, 257 MB, FAT) | 1,000 x 30 KB (30 MB) | 10 x 10 MB (100 MB) | 3 |

- The source and the restore target are always on C:.
- Only one repository exists on E: at a time. At most about 150 MB of it are used.
- About 5 GB are needed on C:, where 59 GB are free.
- The SD card (S:) is not used. The card reader of this machine lost confirmed data in the
  [unplug test](2026-12-04-julius-unplug-test.md), and the card holds data of the developer.

## Workflows

| Workflow | `dfs` | Predecessor |
|---|---|---|
| 1. First import | `ingest` into a new repository | `fsc backup` |
| 2. Repeated import | `ingest --reference` | `fsc backup reference=` |
| 3a. Write through the mount | copy the source into a read-write mount | the same copy |
| 3b. Read through the mount | read every file from a read-only mount | the same reads |
| 4. Browse | list the whole tree of small files with sizes, through the mount | the same listing |
| 5. Restore | `restore` | `fsc restore` |

One script drives both programs with the same copy, read and listing code. It checks the exit
codes, the number of files, and the content of the restored files.

## Procedure

1. Both programs run in turn within every round. The order changes from round to round.
2. Every round starts with a new repository.
3. The source is read once before each import, so it comes from memory for both programs.
4. Before reading from a repository, its files are removed from the Windows cache. Opening them
   unbuffered should do this without administrator rights. The trial run checks that it works.
5. For every write, two times are recorded: until the program is done, and until the repository
   files are also flushed to the device.
6. The result is the mean and the range. Run 1 is discarded by the rule of the methodology only.
7. `dfs` counts as slower if its mean is more than 10% worse and the ranges do not overlap.
   Anything in between is reported as "no clear difference".

A trial run of about five minutes comes first, with small amounts. It checks the script and
corrects the sizes if a run is far from the intended 5 to 30 s.

## Duration

About 1 to 1.5 hours of machine time: 45 to 60 minutes for C:, 15 to 25 minutes for E:. The
estimate uses earlier measurements of `dfs` on this machine. The predecessor and this USB drive
have not been measured, so the trial run gives a better number. The machine should not be used for
other work during that time.

## Where the comparison is not quite fair

- **Protection against a power loss.** `dfs` flushes the stored bytes before it commits their
  metadata. The predecessor never flushes its data files. This was checked, not assumed: a
  recording of all flush calls of Java during two `fsc backup` runs shows two flushes of the
  database when it closes, and none of the data files. The second time in step 5 makes this
  visible.
- **Program start.** The Java start is part of every command of the predecessor. This is what a
  user experiences, but it weighs more in short runs.
- **Deduplication.** `dfs` finds equal parts within files, the predecessor only equal files. The
  test data has no duplicates, so `dfs` pays for this without a benefit.
- **Log output.** The predecessor prints and logs a line for every file. This is its default and
  stays on. The output goes to a file.
- **Database backup.** By default, the mount of the predecessor starts with a backup of its
  database. It is switched off here, because `dfs` has none.
- **Version.** 6.2.0 itself is not available as a build here. Its source differs from RC1 in small
  changes to logging, checks and libraries. That they do not matter for the speed is an assumption.
- **The slow drive** is very small and uses FAT. It shows the behavior on a slow device, but not
  with large amounts of data.
- **Virus scanner.** Windows Defender stays on for both.

## Known open point

The mount of the predecessor starts, writes and reads under control of a script. After Ctrl+C the
file system stops, but the process did not end within 12 s. The trial run settled this: a second
Ctrl+C ends Java, which then stores what is still waiting and closes the database.
