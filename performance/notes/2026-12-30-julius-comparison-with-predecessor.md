# Speed of `dfs` compared with the predecessor on Windows

**Not a `performance/measurements/` protocol.** It answers one question of
[`../../docs/first-release.md`](../../docs/first-release.md), point 13: is `dfs` at least as fast as
the predecessor? The procedure, the versions and the limits of the comparison are in the
[plan](2026-12-30-julius-comparison-with-predecessor-plan.md).

## Answer

- **Internal SSD:** `dfs` is not slower in any workflow, and clearly faster in most of them.
- **Slow USB drive, FAT:** the result for **writing many small files** is not settled. In a first
  session, `dfs` was clearly slower: 52 s instead of 32 s for an import, and 51 s instead of 31 s
  through the mount. A repetition a few hours later with the same script and the same version of
  `dfs` gave the opposite: 17 s instead of 33 s, and 27 s instead of 31 s. The cause of the
  difference is unknown, and the drive itself turned out to be unreliable. In the other workflows,
  `dfs` was as fast or faster.

## Setup

- `dfs` at `3144abaf`, release build, against 6.2.0-RC1 with Java 21.0.7 and H2 2.3.232.
- Machine `julius`, Windows 10, Balanced power scheme without an overlay, on AC power. Other
  programs were open but not used. Windows Defender was on.
- USB drive: "ChipsBnk Flash Disk", 257 MB, FAT, 4 KB clusters. A probe wrote 0.96 MB/s and read
  1.08 MB/s.
- Tool: [`compare.py`](../scripts/compare-predecessor/compare.py), below normal priority. Both
  programs ran in turn. The content of every restored file was compared with its source.

Changes against the plan: 4,000 small files on the SSD instead of 10,000, and 500 small and 4 large
files on the USB drive instead of 1,000 and 10. The trial run showed that the planned amounts would
have taken much longer than the planned 1.5 hours.

## Results

Mean and range in seconds. The times of writing steps include flushing the written files to the
device. "Clear" follows the rule of the plan: more than 10% difference, and ranges that do not
overlap. `*` marks a mean without run 1, which was discarded by the rule of the methodology.

### Internal SSD, 5 rounds

4,000 small files of 30 KB (120 MB), 100 large files of 10 MB (1 GB).

| Workflow | `dfs` | Predecessor | `dfs` is |
|---|---|---|---|
| small: mount start, read-only | 0.11 (0.11-0.11) | 2.36 (2.32-2.40) | **faster** |
| small: first import | 3.62 (3.41-4.06) | 10.45 (10.04-10.81) | **faster** |
| small: repeated import | 1.22 (1.18-1.26) | 6.99 (6.39-7.80) | **faster** |
| small: write through the mount, with unmount | 17.77 (16.56-22.27) | 47.88 (47.25-48.29) | **faster** |
| small: read through the mount | 42.24 (38.72-55.81) | 43.03 (42.78-43.41) | no clear difference |
| small: browse, first time | 0.59 (0.51-0.72) | 2.25 (2.20-2.36) | **faster** |
| small: restore | 11.69 (10.99-12.70) | 13.61 (12.70-14.25) | no clear difference |
| large: mount start, read-only | 0.13 (0.11-0.16) | 2.76 (2.30-3.57) | **faster** |
| large: first import | 6.37 (5.02-8.90) * | 9.64 (9.12-10.66) | **faster** |
| large: repeated import | 1.23 (1.20-1.25) | 2.92 (2.85-3.02) | **faster** |
| large: write through the mount, with unmount | 7.25 (5.69-8.85) * | 8.40 (7.82-8.84) | no clear difference |
| large: read through the mount | 7.47 (7.10-8.24) | 17.48 (16.34-19.12) | **faster** |
| large: browse, first time | 0.03 (0.02-0.04) | 0.32 (0.31-0.32) | **faster** |
| large: restore | 11.71 (8.37-15.74) | 13.99 (11.15-16.98) | no clear difference |

### Slow USB drive, 3 rounds, first session

500 small files of 30 KB (15 MB), 4 large files of 10 MB (40 MB).

| Workflow | `dfs` | Predecessor | `dfs` is |
|---|---|---|---|
| small: mount start, read-only | 0.63 (0.63-0.63) | 2.59 (2.51-2.66) | **faster** |
| small: first import | 52.13 (51.86-52.33) | 31.98 (31.16-33.54) | **slower** |
| small: repeated import | 2.09 (2.06-2.11) | 5.88 (5.67-6.17) | **faster** |
| small: write through the mount, with unmount | 50.51 (50.47-50.54) | 31.32 (31.30-31.34) | **slower** |
| small: read through the mount | 21.46 (20.30-22.51) | 23.79 (22.53-24.53) | **faster** |
| small: browse, first time | 0.08 (0.07-0.09) | 0.67 (0.65-0.68) | **faster** |
| small: restore | 16.83 (16.60-17.13) | 16.01 (15.85-16.10) | no clear difference |
| large: mount start, read-only | 0.47 (0.47-0.47) | 2.33 (2.30-2.39) | **faster** |
| large: first import | 46.49 (45.88-47.17) | 45.16 (44.86-45.49) | no clear difference |
| large: repeated import | 1.56 (1.54-1.58) | 3.81 (3.77-3.86) | **faster** |
| large: write through the mount, with unmount | 44.03 (43.94-44.19) | 43.32 (43.25-43.37) | no clear difference |
| large: read through the mount | 37.52 (37.48-37.59) | 37.61 (37.61-37.62) | no clear difference |
| large: browse, first time | 0.00 (0.00-0.00) | 0.05 (0.04-0.05) | **faster** |
| large: restore | 37.77 (37.77-37.78) | 39.20 (39.15-39.26) | no clear difference |

The start of Java is part of the times of the predecessor. It needs 1.9 s to list an empty
repository, and `dfs` 0.03 to 0.4 s. Without this share, both are about equal on the SSD for a
first import of large files and for a restore of small ones.

Reading small files through the mount takes both programs about 10 ms per file on the SSD. This was
not investigated.

## Writing small files to the USB drive: two sessions, two results

### First session

Measured with the disk counters of Windows, 300 files of 30 KB into the same USB drive, one run
each:

| Writer | Time | Writes at the device | Average size |
|---|---|---|---|
| `dfs ingest` | 31.8 s | 707 | 16 KB |
| Predecessor | 20.2 s | 346 | 29 KB |
| Test script, one file that stays open | 15.7 s | 313 | 31 KB |
| Test script, the file is opened again for every block | 46.2 s | 1,269 | 9 KB |

The drive needed about 35 to 60 ms per write, however small it was. The last two rows write the same
bytes. This suggested that `dfs` was slow because it opened and closed the data file for every
chunk.

### Second session

The USB drive had been disconnected and connected again in between. The following runs repeat the
comparison with the same script and the same commit `3144abaf`, one round, 500 files:

| Workflow | `dfs` | Predecessor |
|---|---|---|
| small: first import | 17.1 s | 33.3 s |
| small: write through the mount, with unmount | 27.2 s | 31.2 s |

The time of the predecessor and of a raw write test did not change (15 s with the file kept open,
44 s with reopening). Only `dfs` was faster. For comparison, a changed `dfs` kept the data file open
until its flush (DESIGN-STORE-010 in
[`../../docs/design/byte-store.md`](../../docs/design/byte-store.md)). Imports with otherwise equal
conditions:

| Import | File reopened for every chunk | File kept open |
|---|---|---|
| 300 files | 25 runs of 11.1 to 11.5 s, 2 runs of 18.0 s | 15 runs of 11.2 to 11.5 s |
| 500 files | 17.2 s, 28.2 s, 28.1 s | 17.0 s, 17.1 s |
| 150 files, one or two processor cores | 7.0 s, 7.0 s, 7.0 s, 10.3 s | 6.9 s, 11.1 s, 6.9 s, 6.9 s |
| 150 files, all cores | 10.3 s, 6.9 s | 7.0 s, 7.1 s |

- **Measured:** an import is either fast or slow, with little in between. Fast imports of 300 files
  cause about 110 writes of 85 KB at the device, slow ones about 400. In the fast case, Windows
  combines the data of several files into one write.
- **Measured:** both variants can be slow. Reopening the file is therefore not the only cause, and
  the first conclusion was wrong. The slow case was rarer with the file kept open, but the number
  of runs is too small to prove a difference.
- **Measured:** the drive itself has slow phases. Four consecutive imports of 150 files took 31 to
  64 s, with both variants, for only 114 to 260 writes. That is up to 0.4 s per write. A load on the
  processor ran only during the first 60 s of them.
- **Recorded by Windows:** a controller error of this drive at 16:49, shortly before the first
  session. The drive had also reported "no medium" twice on that day.
- **Ruled out as the trigger:** the process priority, a `dfs list` before the import, a source that
  is not in the cache, and the changes of `dfs` between the two sessions.
- **Unknown:** why every import of the first session was slow, and even slower than the slow case of
  the second session. The state of the drive is a possible explanation, but it is not proven. This
  drive is not reliable enough to compare two programs. The comparison needs another slow drive.

The flush before every group commit is not the cause. With large files on the same drive, both
programs take the same time.
