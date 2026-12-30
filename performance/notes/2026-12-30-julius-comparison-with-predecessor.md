# Speed of `dfs` compared with the predecessor on Windows

**Not a `performance/measurements/` protocol.** It answers one question of
[`../../docs/first-release.md`](../../docs/first-release.md), point 13: is `dfs` at least as fast as
the predecessor? The procedure, the versions and the limits of the comparison are in the
[plan](2026-12-30-julius-comparison-with-predecessor-plan.md).

## Answer

- **Internal SSD:** `dfs` is not slower in any workflow, and clearly faster in most of them.
- **Slow USB drive, FAT:** `dfs` is clearly slower in one case, **writing many small files**. An
  import takes 52 s instead of 32 s, and writing through the mount 51 s instead of 31 s. In all
  other workflows it is as fast or faster.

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

### Slow USB drive, 3 rounds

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

## Why `dfs` is slower with small files on the USB drive

Measured with the disk counters of Windows, 300 files of 30 KB into the same USB drive, one run
each:

| Writer | Time | Writes at the device | Average size |
|---|---|---|---|
| `dfs ingest` | 31.8 s | 707 | 16 KB |
| Predecessor | 20.2 s | 346 | 29 KB |
| Test script, one file that stays open | 15.7 s | 313 | 31 KB |
| Test script, the file is opened again for every block | 46.2 s | 1,269 | 9 KB |

- **Measured:** the drive needs about 35 to 60 ms per write, however small it is. `dfs` causes about
  one additional write of 4 KB per file. The last two rows write the same bytes. Only opening and
  closing the file for every block makes the difference.
- **Read in the code:** `ByteStore::write` opens and closes the data file for every chunk. The
  predecessor keeps up to five data files open.
- **Conclusion, not proven:** closing a file that has grown makes FAT write its directory entry.
  This causes most of the additional writes of `dfs`. The proof would be a `dfs` that keeps the
  file open.
- **Not measured:** the same with NTFS or exFAT on a slow drive. An earlier
  [measurement on an NTFS stick](2026-12-02-julius-ingest-group-commit-with-store-sync.md) took
  about 5 ms per small file, so the effect may be limited to FAT.

DESIGN-STORE-004 in [`../../docs/design/byte-store.md`](../../docs/design/byte-store.md) rejects a
cache of write handles for lack of evidence, and asks to revisit that once a bottleneck shows up.
This measurement is such evidence.

The flush before every group commit is not the cause. With large files on the same drive, both
programs take the same time.
