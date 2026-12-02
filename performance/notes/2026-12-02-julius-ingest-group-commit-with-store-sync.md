# Does a store sync before every group commit fit the performance budget? - informal experiment

**Not a `performance/measurements/` protocol.** These are short, exploratory runs with three
repetitions each. They answer whether the cost of the sync is small enough to pursue the design.
They do not give final throughput figures. All runs were on machine `julius` (Windows), with a
release build of branch `spike/group-commit-sync` (commits `7e8e3cd` for the USB stick, `6373fea`
for the USB hard disk). The spike code is throwaway and is not merged.

## Question

The crash-recovery design in [`../../docs/design/crash-recovery-durability-watermark.md`](../../docs/design/crash-recovery-durability-watermark.md)
has a candidate that makes the bytes of every chunk durable before its row is committed. Ingest
then commits in groups and calls `ByteStore::sync()` before each group commit. REQ-RELIABILITY-002
in [`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md)
allows about 10% of the maximum attainable performance for such a guarantee. How much does the sync
cost compared with the same group commit without it?

## Method

The spike adds a group commit to `dfs ingest`, selected by environment variables:

- **baseline:** no group commit, one commit per operation.
- **nosync:** group commit without a store sync. This is the reference for the maximum attainable
  performance.
- **sync:** `store.sync()` before every group commit.
- **nosync-secs1** and **sync-secs1:** as above, with groups of at most one second.

A group ends after 256 MiB of ingested file content or 30 s, checked after each file. The final
store sync at the end of the session runs in every mode, so the measured wall time always includes
flushing everything.

`../scripts/spike-group-commit.ps1` on the spike branch runs `../scripts/ingest.ps1` once per mode
and interleaves the modes within every run. The source tree is on the internal SSD. Every run
ingests into a fresh repository on the device under test.

The spike inserts a chunk row before its bytes are written, and a worker that is in the middle of a
file keeps inserting rows while another worker syncs. A complete implementation has to keep rows
written during a sync out of the group that the sync covers. This does not change the measured cost
much. During a sync, every other worker blocks at the end of its current file, which is roughly what
a complete implementation would do.

## Results

Mean wall time of three runs per mode. The percentages compare with **nosync**.

### USB stick, quick removal

"General USB Flash Disk", 3.7 GB, NTFS, removal policy Quick removal (Windows default).

| Mode | 4000 files of 100 B | 40 files of 10 MB |
|---|---|---|
| baseline | 89.2 s | 112.7 s |
| nosync | 20.3 s | 63.7 s |
| sync | 19.9 s (-2%) | 66.6 s (+5%) |
| sync-secs1 | 23.7 s (+17%) | 76.1 s (+19%) |

The stick round ran before the nosync-secs1 mode existed. In sync-secs1, the measured sync time
was only 0.1 to 0.4 s in total for about 20 syncs, once 3.3 s. The extra time of sync-secs1 is
therefore mostly the cost of about 20 commits on this device, not the cost of the syncs.

### USB hard disk, write cache

Seagate FreeAgent GoFlex, USB2, 232.9 GB, NTFS, removal policy Better performance.

| Mode | 4000 files of 100 B | 100 files of 10 MB |
|---|---|---|
| baseline | 27.1 s | 52.2 s |
| nosync | 2.75 s | 47.9 s |
| sync | 2.74 s (0%) | 42.1 s (-12%) |
| nosync-secs1 | 2.90 s (+5%) | 48.5 s (+1%) |
| sync-secs1 | 2.82 s (+3%) | 41.1 s (-14%) |

The syncs took 23 to 30 s of the 40 to 43 s of a 10 MB run, yet the sync modes finished faster than
nosync. Without intermediate syncs, the whole gigabyte waits in the write cache and is flushed by
the final sync, after all other work is done. With intermediate syncs, the disk writes while the
ingest still reads and chunks. The measured sync time overlaps with work that has to happen anyway,
so the wall time is the measure, not the sync time.

### USB hard disk, quick removal

The same Seagate disk, switched to the removal policy Quick removal. Windows re-enumerated the
device after the change, so the policy was in effect.

| Mode | 4000 files of 100 B | 100 files of 10 MB |
|---|---|---|
| baseline | 29.2 s | 53.2 s |
| nosync | 5.93 s | 49.2 s |
| sync | 6.15 s (+4%) | 49.0 s (0%) |
| nosync-secs1 | 6.15 s (+4%) | 48.7 s (-1%) |
| sync-secs1 | 5.79 s (-2%) | 48.8 s (-1%) |

The syncs took 0.05 to 0.3 s in total per run, because Windows already writes through. The sync
costs nothing measurable here. The write cache matters for the group commit itself: with the cache,
the small files took 2.75 s instead of 5.93 s, and the large files with sync took 42.1 s instead of
49.0 s. The fastest configuration measured is the write cache together with a sync before every
group commit.

### Internal SSD

A first round on the internal SSD of `julius` ran the modes back to back instead of interleaved. It
showed no cost of the sync either, but its spread was too large to read a figure from.

## Conclusions

- **The sync fits the budget.** With 30 s or 256 MiB groups, the sync costs between -12% and +5%
  compared with the same group commit without it, on both USB devices and with both removal
  policies of the hard disk.
- **The group commit itself is the large gain.** Compared with one commit per operation, the
  ingest of small files is 4.5 times faster on the stick and 5 to 10 times faster on the hard disk,
  depending on its write cache. Large files are 1.1 to 1.8 times faster.
- **Groups should not be short.** One-second groups cost about 18% on the stick, mostly through the
  number of commits. On the hard disk, short groups cost little, and a sync of several seconds
  limits how often a group can end anyway.
- **Not covered:** the read-write mount, other USB sticks, and Linux.
