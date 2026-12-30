# Integrity Check

Design of `dfs check`, the verification of REQ-INTEGRITY-001 in
[`../../requirements/functional/integrity.md`](../../requirements/functional/integrity.md), with the
cost bound of REQ-PERFORMANCE-001 in
[`../../requirements/non-functional/performance.md`](../../requirements/non-functional/performance.md).

The command answers one question: is the stored data still what it was when it was stored? It names
the files for which the answer is no. It also makes sure that damaged data is not reused
(REQ-INTEGRITY-004), and it tells when earlier damage no longer exists.

It does not repair anything, and it does not change or remove files. Replacing affected files by
placeholders in bulk is a separate feature (REQ-INTEGRITY-002).

```
$ dfs check --repository repo /backups/2026
checking: 41.2 GiB of 380.5 GiB, about 55 min left
checked 380.5 GiB in 402113 chunk(s)
2 damaged file(s), 1 of them found now:
missing data   /backups/2026/12-01/photos/a.jpg
wrong data     /backups/2026/12-01/photos/b.jpg (known before)
1 file(s) no longer damaged:
/backups/2026/11-01/photos/c.jpg
```

## DESIGN-INTEGRITY-005: One command with a scope and two depths
Status: implemented

**Scope.** `dfs check` checks the whole repository. `dfs check PATH` checks one file, or all files
below a directory. A path names files that are not deleted.

The whole repository means every stored chunk. That includes the data of deleted files, which can
still be restored. It also includes chunks that no file uses, because deduplication can link new
files to them.

**Depth.** By default, the command reads all data in scope and compares it with its hashes.
`--quick` reads no data. It only looks at the data files, and finds data that is missing or cut off.

**Metadata first.** A check of the whole repository begins with the metadata database. By default it
runs SQLite's `PRAGMA integrity_check`, which checks the structure of the database and compares
every index with its table. It then runs `PRAGMA foreign_key_check`, which finds references to
missing rows, such as a file entry whose content is gone. With `--quick` it only runs
`PRAGMA quick_check`, which leaves out the comparison and the references. If the check finds an
error, the command stops and points to `dfs db-restore`. It does not write into a damaged database.
A check of a path leaves this step out, because it would dominate the time for a single file.

Both read the database in single pages and in an order that jumps around. The command therefore
reads the file once from beginning to end before it opens the repository. Measured with 2 million
files, a database of 635 MB, on an SSD with an empty cache:

| | without reading ahead | with reading ahead |
|---|---|---|
| requests to the device | 142,000 | 158 |
| `quick_check` | 19.5 s | 1.1 to 1.7 s |
| `integrity_check` | 33 s | 9 to 14 s |

With the database in memory, `foreign_key_check` adds 0.3 s to this.

On a hard disk, with several milliseconds per request, the difference is much larger. Reading ahead
does not help as far as the database does not fit into memory.

A database file that is missing or empty counts as damaged. The command does not create a new one.

**Metadata only.** `dfs check --metadata-only` does this first step and nothing else. It is useful
after trouble with the storage device. It only reads, takes no lock and records nothing, so it also
runs next to an ingest or a mount. It cannot be combined with a path. Its report says that the
stored data was not checked.

A write session that starts during this check is refused if something was written since the check
began. The checkpoint at the start of the session (DESIGN-DURABILITY-004 in
[`durable-group-commit.md`](durable-group-commit.md)) cannot be completed in this case.

**Every chunk once.** The command collects the distinct chunks in scope and reads each of them once,
in the order of their position in the store. The reads are then mostly sequential, which matters on
a hard disk. The memory it needs does not grow with the size of the repository.

One reader is enough. With 2.9 GiB of stored data and an empty cache, the check took 2.1 s where
only reading the files took 1.0 to 1.3 s. It thus keeps up with a hard disk, an SSD at a USB port,
and most networks. It used 10 MB of memory, also with 2 million chunks.

**Kinds of damage.** A file can have more than one of them, and the report names each:

| Kind | Meaning |
|---|---|
| missing data | a data file does not exist or is too short |
| unreadable data | the storage device reports an error for the data |
| wrong length | the recorded lengths contradict each other |
| wrong data | the data does not match its hash |

**Exit codes.** They let a script tell the results apart:

| Exit code | Meaning |
|---|---|
| 0 | no damage in what was checked |
| 1 | the check could not be done |
| 2 | wrong command line |
| 3 | the check ended regularly, and there is damage in what was checked, found now or before |
| 130 | Ctrl+C stopped the check |

**Progress.** About every 10 seconds, the command prints the amount that is done, the total, and an
estimate of the remaining time to the standard error output. The report goes to the standard output.

## DESIGN-INTEGRITY-006: The check holds the write lock and records what it finds
Status: implemented

The command holds the write lock from beginning to end, except with `--metadata-only`. No ingest, no
read-write mount and no reclaim run at the same time, so data in scope cannot change or be
overwritten during the check.

**Recording.** Damaged chunks and the contents that use them are marked (DESIGN-INTEGRITY-001 in
[`damaged-data.md`](damaged-data.md)), and each finding is added to the damage events
(DESIGN-INTEGRITY-002). The files stay in the tree. The command records its findings every few
seconds while it runs, so an abrupt end loses little. Files outside the given path can use the same
damaged data. They are marked as well, and the report says how many there are.

**Ctrl+C.** The first Ctrl+C ends the check after the current chunk. The command then records its
findings and prints the report for the part that is done. The second one ends it at once. While the
command still checks the metadata, the first Ctrl+C already ends it at once. SQLite does this check
in one step that can take a while, and there is nothing yet to report or to record.

**A recovery check that is due runs first.** After an abrupt end of a write session, the recovery
check replaces files with damaged recent data by placeholders (DESIGN-DURABILITY-005 in
[`durable-group-commit.md`](durable-group-commit.md)). It skips data that is already marked. If
`dfs check` marked such data first, these files would never be replaced. The command therefore runs
a due recovery check before its own, and prints its report too.

**A store that is not there is not damage.** If the directory `data/` does not exist, cannot be
listed, or is empty although data was stored, the command fails and records nothing. An empty
`data/` can be the mount point of a device that is not mounted. After missing data and after a read
error, the command looks at `data/` again before it goes on. A device that was unplugged therefore
ends the check, and does not turn everything that is left into damage.

**Data that may not be read is not damage.** If the operating system refuses to open a data file
for lack of permission, or because another process on Windows has locked it, the command names the
file and fails. The data can be intact, so a mark would be wrong.

### Read-only media

If the command has no write access to the repository, it checks it all the same, but records
nothing. It takes no lock. The report is the same, and begins with a line that says that findings
are not recorded. A recovery check that is due does not run, and the command prints a warning
instead.

A lock that another process holds is a different case. The command then refuses to run, like every
other command that needs the lock.

SQLite usually cannot open the database on a read-only medium without the option
`--assume-read-only-medium` (DESIGN-METADATA-013 in [`metadata-storage.md`](metadata-storage.md)).
The option works as in the other reading commands: it is needed in the same case, the error message
names it, and it is refused where it is unnecessary.

A missing permission leads to the same mode as a read-only medium. Another process with more rights
can then write during the check and purge a chunk that is about to be read. The report can name
damage in this case that does not exist. Nothing wrong is recorded, and a second run settles it.

### Possible extension: checking without the lock

A check of 1 TB at 100 MB/s takes almost three hours, during which no backup can run. The command
could read without the lock, and take it only for moments to record findings. Then:

- It works on the chunks that exist when it begins. Chunks that are added later are not checked.
- A chunk can be purged and its space reused while the check runs, which looks like damage. Every
  finding therefore has to be confirmed under the lock: the chunk still exists with the same
  extents, and its data is still damaged when read again.
- If another process holds the lock, the findings have to wait, or are reported without being
  recorded.
- Reading next to a write session slows both down on a hard disk.

This changes nothing in the scope, the depths, the report or the exit codes. It can be added later
without breaking scripts. The first version uses the lock, because that is simpler and easier to
get right.

## DESIGN-INTEGRITY-007: Damage that no longer exists is reported and its mark is removed
Status: implemented

A mark can become wrong. A data file was missing because a copy was incomplete, and it has been
added since. Or a cable caused read errors. Without a way back, such data would stay marked forever.

A check that reads the data therefore reads marked chunks as well, and compares them with their
original hash, which the mark keeps. If a chunk is intact, its mark is removed. If all chunks of a
content are intact, the mark of the content is removed too. The files that use it are reported as
"no longer damaged", and the damage events get an entry that says so. `--quick` never removes a
mark, because it does not see whether the data is right. It lists files that are already marked as
damaged.

A chunk outside the scope is not read. A content that uses it keeps its mark until a check covers
all of its chunks.

**The same data was stored again in the meantime.** Deduplication ignores marked data, so a later
ingest of the same file stored an intact second copy. Only one unmarked row can exist for the same
length and hash. The mark then stays. It only keeps the data from being reused, and the other copy
takes that role. The file counts as intact, also for `dfs reclaim` (DESIGN-INTEGRITY-004 in
[`damaged-data.md`](damaged-data.md)). "No longer damaged" is reported and recorded once, which the
damage events show.

**Damaged data that no file uses.** It has no damage events, so only its mark tells that it is
damaged. A check that does not read it, because of `--quick` or a Ctrl+C, reports it as damaged. If
an intact copy keeps such a mark in place, `--quick` goes on to report it, although a full check
finds the data intact. `dfs reclaim` deletes data that no file uses, and the mark with it.

**Placeholders stay.** If the recovery check had replaced a file by a placeholder, the original is a
deleted entry. The report names it as no longer damaged, and the user can restore it. The command
does not do that by itself, because the placeholder may have been replaced by a newer version.

## DESIGN-INTEGRITY-008: A metadata backup checks the database first
Status: implemented

`dfs db-backup` checks the metadata database before it writes the backup. If the database is
damaged, the command writes nothing, points to `dfs db-restore`, and ends with exit code 1. The
damage is then noticed while an earlier, intact backup still exists. Otherwise it would come up
when the backup is needed, and by then a rotation could have deleted the older backups.

The backup itself does not reveal the damage. SQLite's `VACUUM INTO` copied many damaged databases
without an error. The table shows a test with 700 databases, each damaged in one place outside of
the schema:

| Damage | tested | backup without an error | of these, found by `quick_check` | of these, found by the thorough check |
|---|---|---|---|---|
| one changed bit | 234 | 219 | 36 | 116 |
| 64 random bytes | 233 | 113 | 28 | 28 |
| a page of zeros | 233 | 0 | | |

**The thorough check.** The command runs the same check as `dfs check --metadata-only`, without
`--quick`. A changed bit in a name or a hash contradicts an index, which only the thorough check
compares. With 2 million files (645 MB) on an SSD, the thorough check took 7 s, `quick_check` 1 to
4 s, and the backup 2 s.

**What it does not find.** A changed value that no index holds and that breaks no rule of the
schema, such as the time of a file, looks like any other value. The same applies to unused space
in the database file, where a change does no harm.

A write session that starts during the check can be refused, as with `dfs check --metadata-only`
(DESIGN-INTEGRITY-005).

Writing the backup of a damaged database all the same, with a warning, was considered and rejected.
A script that keeps the newest backups would replace intact backups by damaged ones.

## Alternatives considered and rejected

- **Two commands for the two depths.** Both answer the same question, and the difference would need
  an explanation (REQ-INTEGRITY-001).
- **`--quick` as the default.** It does not notice changed data. A user who runs a check without
  options and reads "no damage" relies on more than that.
- **Marking only after a second confirming run.** The damage could spread through deduplication in
  the meantime. A wrong mark costs some storage space at most, and DESIGN-INTEGRITY-007 removes it.
- **Not marking unreadable data.** New files could then be linked to data that cannot be read.
- **A separate command for the metadata.** "Is my repository in order" stays one question with one
  command, and the option narrows it down.
