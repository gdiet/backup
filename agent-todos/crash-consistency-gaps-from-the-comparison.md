# Crash-consistency gaps found by the comparison with other systems

**Why parked**: found by a research task that was to deliver a checklist, not code. Each item
changes behavior or needs a decision.
**Size**: medium/large as a whole (confirm with the user first).
**Opened**: 2026-12-30, by the Windows desktop-app session that did the comparison
**Context**:
[`../developer-todos/done/compare-with-crash-consistent-storage-designs.md`](../developer-todos/done/compare-with-crash-consistent-storage-designs.md)
holds the full checklist with its sources. The order below is the suggested order of work.

"Simulated" means: the system calls whose effect a power loss can undo were replaced by calls that
report success and do nothing (`strace -e inject=unlink:retval=0`). No real power loss was
involved.

## G1, G3, G4: fixed on 2026-12-30

A finished metadata backup could be unusable after a power loss, `dfs db-restore` did not order and
sync its last steps, and `dfs create-repo` did not sync its last rename. The developer asked for the
fix. DESIGN-DURABILITY-008 in
[`../docs/design/durable-group-commit.md`](../docs/design/durable-group-commit.md) describes it. On
the way, a further defect was found and fixed: a journal left behind by an interrupted restore
damaged the metadata in the next restore.

## G2. `fsync` through a mount reports success without making anything durable

`fsync` is not implemented in `crates/mountfs`, neither on Linux nor on Windows. On Linux, the
kernel then reports success to the application. The data becomes durable with the next group commit,
so after up to 5 s without further changes, or up to 30 s otherwise (DESIGN-DURABILITY-002).

Tested on Linux with a real mount: a file that was written, synced with `fsync` and closed was gone
when the mount process was killed 1 s later. It was present when the process was killed 8 s later.
What `FlushFileBuffers` returns to an application on Windows is not checked.

A database, an editor or a copy tool that deletes its source after an `fsync` relies on that answer.
Neither the manual nor `docs/design/` mentions it.

Two steps are possible. The first is small: document the behavior in `docs/manual.md`. The second
needs a design document: let `fsync` settle the file and end the current group. Open questions for
it are the cost of many small `fsync` calls (REQ-RELIABILITY-002), how calls that arrive together
share one group end, and what `fsync` does while a file is still open for writing. ZFS and btrfs
keep a separate log for this case. That is only worth considering if ending the group turns out to
be too slow.

## G5. `dfs restore` does not sync the restored files

A restored file is written under a temporary name and renamed, without any sync. After a power loss
shortly after the success message, restored files can be empty or missing. The repository still has
them, so nothing is lost for good, but the message promised more. A sync per file can be slow for
many small files on a hard disk. That cost has to be measured first. The alternative is a sentence
in the manual.

## G6. A failed background write can go unnoticed on Linux in a rare case

`ByteStore` closes a data file after every write and opens it again to flush it
(DESIGN-STORE-008). According to the PostgreSQL wiki, Linux 4.14 and 4.16 or later report an earlier
background write error to a file that is opened afterwards, but only once, and not if the inode has
left the cache in between. Linux 4.13 and 4.15 report only errors that occurred after the open. In
these cases `sync()` would succeed although data is lost, and the group would be committed.

Not tested. Suggested remedy: keep the handle of the first write open until the file is flushed, at
most 5 files. This touches the rejected alternative "flushing through cached write handles" in
[`../docs/design/byte-store.md`](../docs/design/byte-store.md), which did not consider this case.

## G7. After a failed flush, the page cache can hide what is on the device

After a failed `fsync`, ext4 and XFS keep the new content in memory and mark it as written. A
restart of dfs alone therefore reads a state that the device may not have. The ATC 2020 study shows
for SQLite in WAL mode that a commit reported as failed can reappear this way. For DedupFS that is
harmless in itself, because the store was synced before the commit. The remaining risk is a power
loss during the checkpoint that follows.

The message after a failed flush advises to unmount and mount again, which means the dfs mount.
Suggested remedy: also advise to unmount the file system that holds the repository, or to reconnect
the device, before the next write session. That discards the cached pages.

## G8. No command checks the metadata database itself

No command runs `PRAGMA quick_check` or `PRAGMA integrity_check`. A damaged page is noticed only
when a query happens to read it. `restic check`, `borg check` and `kopia snapshot verify` check
their structures, and btrfs and ZFS keep checksums and by default more than one copy of their
metadata.

Suggested remedy: make the check part of the verification command of REQ-INTEGRITY-001, which does
not exist yet, and measure whether it is fast enough to run before every `dfs db-backup`. A backup
of damaged metadata is discovered at the worst possible moment.

## G9: fixed on 2026-12-30

Found while testing the fix for G1. A repository on a Windows network share could not be written to,
because Windows refuses to flush a directory there. The developer decided that dfs works there and
prints a warning. DESIGN-STORE-007 in
[`../docs/design/byte-store.md`](../docs/design/byte-store.md) describes it. Tested over SMB with
`\\localhost\c$` and on a WebDAV drive, which refuses the flush with the same error.
