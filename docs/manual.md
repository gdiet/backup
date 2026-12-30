# DedupFS Manual

<!-- release-version-line -->
**Version:** development version. This manual describes the `dfs` built from the same commit.

`dfs --help` and `dfs <command> --help` list every command and option. This manual adds the
workflows that connect them.

## Getting started

The examples use `repo` as the repository path. Every command takes it as `--repository <path>`.
Where no path is given, the repository is the `dedupfs-repository` directory next to the `dfs`
executable.

### Create a repository

```
dfs create-repo --repository repo
```

The chunking granularity is fixed when the repository is created. `--cdc-target-size-bits` sets it
(6 to 23, default 20). It cannot be changed later.

### Import files

```
dfs ingest --repository repo ~/documents '+backups/[yyyy-MM-dd]'
```

The last argument is the target path inside the repository. Every segment must already exist,
unless it is prefixed with `+` (create on demand) or `!` (must be created freshly). A segment may
contain date and time placeholders in square brackets. The example creates `/backups/<today>` and
places `documents` below it.

Importing the same content again costs almost no additional space. `--reference` points at an
earlier ingest of the same sources. Files with the same name, size and modification time are then
linked to the existing content without being read again.

The path after `--reference` can contain the wildcards `*` and `?` in every segment. The command
then uses the alphabetically last matching directory that is not empty, and reports which one that
was. If the names of your backups begin with the date, that is the latest one. After a first backup
without `--reference`, this command can therefore run every day without a change:

```
dfs ingest --repository repo --reference '/backups/????-??-??' ~/documents '+backups/![yyyy-MM-dd]'
```

Put the path in quotes, so that the shell does not resolve the wildcards itself. In the Windows
command prompt, use double quotes. If the latest backup is not a good reference, for example because
it was interrupted early, the command can refuse it. Name an older one instead.

A source file that cannot be read is skipped with a warning, and the import continues. The exit
code tells a script how the import ended:

| Exit code | Meaning |
|---|---|
| 0 | everything was imported |
| 1 | the import failed, and the error message tells why |
| 2 | the command line is wrong, and nothing was imported |
| 3 | the import ended regularly, but skipped at least one entry with a warning |
| 130 | Ctrl+C stopped the import |

#### Links and junctions

An import follows symbolic links and Windows junctions. A linked directory or file is stored under
the name of the link, like an ordinary one. If you moved `Documents\Photos` to another disk and left
a junction in its place, the photos are in the backup. A restore creates an ordinary directory
there, not a junction. Content that can be reached on several ways appears in each place, but
deduplication stores its data only once. To leave out a link, exclude it with a `.backupignore` file
like a file or directory of that name.

If a link leads to nothing, for example because the other disk is not connected, it counts as
skipped. The warning names the target, and the exit code is 3.

Two kinds of links inside a source are not followed. The command lists them as "not followed", and
they do not change the exit code:

- **Loops**: a link to a directory that contains the link itself.
- **On Windows, links with both the "hidden" and the "system" attribute**: Windows creates such
  junctions for old programs, for example `My Music`, `My Pictures` and `My Videos` in `Documents`,
  or `Application Data` and `Local Settings` in the user profile. They lead to the present location
  of the directory, such as `Music` in the user profile, and Windows denies listing their content.

If you import the whole user profile, nothing is missing because of these junctions, since the
directories they lead to are in the profile as well. If you import only `Documents`, your music,
pictures and videos are not included. Name their directories as further sources.

`mklink` does not set these attributes, so junctions you create yourself are followed. If you set
both attributes on one of them, for example with `attrib +s +h Photos /L`, it is no longer followed.
Name it as a source to import it nevertheless. `dir /AL` lists the links of a directory, and
`attrib /L` shows the attributes of a link.

#### Wildcards

On Windows, the last segment of a source path can contain the wildcards `*` and `?`, for example
`dfs ingest --repository repo C:\photos\*.jpg /photos`. They match files and directories, and
upper and lower case do not matter. `*.*` matches only names that contain a dot. On Linux, the shell
resolves wildcards.

#### When an import stops early

If data cannot be written to the repository, the import stops. If the storage device fails to
confirm that written data is stored, the import stops as well, and the command lists the files
whose import was not yet confirmed as not imported. Files imported before that stay in the
repository.

Ctrl+C stops an import cleanly. A file whose import has not finished is not imported. Every file
imported before stays, and the command ends with exit code 130, on Windows as well. The command
reports how many files it imported, but it does not list the skipped files one by one. A Ctrl+C after
the last file was imported changes nothing, and the command ends as a success. A Ctrl+C during the
recovery check before an import stops the check, which then runs again before the next write
session, and nothing is imported. A second Ctrl+C stops at once. It releases the write lock, so
`dfs unlock` is not needed afterwards. The repository then counts as possibly damaged until the
recovery check has run (see "After an abrupt end" below). On Linux and macOS, the termination
signals `SIGTERM` and `SIGHUP` act like Ctrl+C, and on Windows, Ctrl+Break does.

### Browse without mounting

```
dfs list --repository repo /backups
dfs find --repository repo 'report*'
dfs stats --repository repo
```

`find` matches names case-insensitively. `*` matches any run of characters, `?` exactly one.
`stats` reports the logical size, the physical size, and the deduplication ratio, for example `2.70x
(63.0 % saved)`. A ratio is never below 1.00x. The physical size counts the chunks that live files
use. It does not include content that only soft-deleted entries still hold, or gaps in `data/` that
were freed but not yet reused.

Without a path, `stats` reports on the whole repository. It then also gives the repository age, the
chunking target size, the number of stored chunks and chunk extents, the end of the stored data and
the unused space below it, the size of the metadata database, the number of soft-deleted entries,
and whether a write session is open (see "After an abrupt end" below). With a path, it reports
only on that directory's subtree. Content that the subtree shares with files outside of it counts
as physical storage of the subtree as well, so the ratio of a path describes the path alone.

### Mount the repository

```
dfs mount --repository repo /mnt/dedup
```

The mount is read-only by default. `--read-write` allows changes through the mount. On Linux, the
mount point must already exist, and the mount ends with Ctrl+C or `fusermount3 -u /mnt/dedup`. On
Windows, the mount point does not need to exist.

Mounting needs libfuse3 on Linux and WinFSP on Windows. All other commands need neither.

Files written through a mount are stored permanently with a delay. After a crash or a power loss,
the files written last can be missing. Usually this concerns the last 5 seconds, and up to 30
seconds or somewhat more while a lot is being written. Older files are not affected.

- Everything is stored permanently once the mount has ended regularly and without an error message.
  Delete the originals of moved files only after that.
- A program cannot shorten the delay. A request to store a file permanently (`fsync` on Linux,
  `FlushFileBuffers` on Windows) reports success, but has no effect.
- Do not run databases or virtual machines from files in a read-write mount. They rely on such
  requests.

### Restore files

```
dfs restore --repository repo /backups/2026-10-05/documents ~/restored
```

The last argument is a directory on disk, which must already exist. A file that already exists at
the destination is not touched unless `--overwrite` is given. `--verify` checks every restored file
against its recorded hash.

### Delete and recover

```
dfs del --repository repo /backups/2026-10-05/documents/old.txt
```

A delete is soft. The entry stays recoverable, and the command prints where. Soft-deleted entries
appear below `[show-deleted]` at the repository root and in a `[deleted]` directory next to where
they were deleted. Through a read-write mount, an entry is recovered by moving it out of there.

### Reclaim space

```
dfs reclaim --repository repo --min-age-days 30
```

Space held by deleted files is freed only when their soft-deleted entries are purged. `reclaim`
purges every entry that has been soft-deleted for at least `--min-age-days`. The default is 0,
which purges **every** soft-deleted entry immediately. A purged entry cannot be recovered.

`reclaim` also frees stored data that no file refers to. Such data is left behind by a file whose
import did not finish, for example after a read error or a Ctrl+C. Until `reclaim` frees it, a
later import of the same file uses that data again.

`reclaim` keeps soft-deleted entries whose content a check found damaged, and every soft-deleted
directory that contains one. Such an entry can hold the only remaining copy of a file's intact
parts. `--include-damaged` purges them as well. To purge one of them on its own, run
`dfs del --purge` on its `[deleted]` path. `dfs damage-events` lists the findings.

## Repository maintenance

- `dfs db-backup <target-directory>` writes a timestamped backup of the repository metadata. A file
  whose name ends in `.dfs-backup-tmp` belongs to an interrupted backup and can be deleted. The
  command first checks the metadata database, like `dfs check --metadata-only`. If the database is
  damaged, it writes no backup and ends with exit code 1. Keep your earlier backups in this case,
  and restore the newest intact one with `dfs db-restore`.
- `dfs db-check-backup <backup-file>` tells whether such a backup still matches the stored data.
  See "Backup validity" below.
- `dfs db-restore <backup-file>` replaces the metadata with such a backup. It first runs the same
  check, and refuses a backup that is not valid unless only deleted files are affected or the user
  allows it. See "Backup validity" below.
- `dfs db-compact` shrinks the metadata store after many deletions. Take a new backup afterwards.
- `dfs unlock` clears a write lock that a crashed process left behind. It never removes a
  lock that is still held. Ctrl+C leaves no write lock behind: `dfs db-restore`, `dfs db-compact`,
  `dfs reclaim`, `dfs recovery-check` and `dfs del` release it and stop at once with exit code
  130. What they finished before stays done.
- `dfs damage-events` lists every finding of damaged data: the time, the check that found it, what
  was done to the file, and the file's path at that time (`-` if no file used the data). `--utc`
  shows the times in UTC. A file listed as replaced by a placeholder at `/d/a.txt` is kept as
  `/d/[deleted]/a.txt`. If that name was deleted again later, `dfs list /d/[deleted]/[all]` shows
  every deleted version with its deletion time.

### Check the stored data

`dfs check` tells whether the stored data is still what it was when it was stored, and lists the
files that are damaged:

```
$ dfs check --repository /mnt/backup/repo
the metadata database is intact
checked 380.5 GiB in 402113 chunk(s)
2 damaged file(s), 1 of them found now:
missing data   /backups/2026/12-01/photos/a.jpg
wrong data     /backups/2026/12-01/photos/b.jpg (known before)
```

- Without a path, it checks the whole repository: the metadata database and all stored data, also
  that of deleted files. With a path, it checks one file, or all files below a directory that are
  not deleted.
- By default, it reads all this data once. For a large repository this takes hours, and the command
  shows the remaining time. `--quick` does not read the data and takes seconds to minutes, but finds
  only missing or cut off data.
- `--metadata-only` checks only the metadata database. This is useful after trouble with the storage
  device. If the database is damaged, restore it with `dfs db-restore`.

| Exit code | Meaning |
|---|---|
| 0 | no damage in what was checked |
| 1 | the check could not be done |
| 2 | wrong command line |
| 3 | there is damage, found now or by an earlier check |
| 130 | Ctrl+C stopped the check |

`dfs check` does not repair, change or remove files. It records the damage, so that later imports do
not use damaged data again. A damaged file stays where it is, and its intact parts can still be
restored with `dfs restore --best-effort`. If you still have the original file, import it again:
dfs then stores its data anew.

As long as a damaged file exists in the repository, every check reports it and ends with exit code
3. This includes deleted files. If you no longer need the damaged file, delete it, and then remove
deleted damaged files for good with `dfs reclaim --include-damaged`. Note that this also purges all
other deleted files, unless you limit it with `--min-age-days`.

If the data directory is missing or empty, or if a data file cannot be opened for lack of
permission, the check ends with exit code 1 and records nothing. Mount the device or correct the
permission, and start the check again.

Damage can also end, for example after a missing data file was copied back, or after a faulty cable
was replaced. The next `dfs check` then lists the file as no longer damaged. Only a check that
reads the data can find this, not one with `--quick`.

While the check runs, no import, no read-write mount and no `dfs reclaim` can run. The first Ctrl+C
ends the check with a report for the part that is done. While the metadata database is still being
checked, it ends the check at once and without a report. An import can run next to
`--metadata-only`. If something was already written since that check began, a further import may
refuse to start until the check is done.

A repository on a read-only medium can be checked with `--assume-read-only-medium`. The damage is
then reported, but not recorded.

### After an abrupt end

A write session (`dfs ingest`, a read-write `dfs mount`) that ends abruptly, for example through a
power loss or an unplugged disk, leaves the repository possibly damaged. Some storage devices
report data as written while it is still only in their own cache. The repository records that the
session did not end regularly. If the session also left its write lock behind, `dfs unlock` clears
it first.

The next `dfs ingest` or read-write `dfs mount` then runs the recovery check before it writes
anything. `dfs recovery-check` runs it on its own. The check reads the data that was written last,
also by earlier sessions, because the device's cache can still have held it. A file whose data
turns out damaged is replaced by an empty placeholder with the same name and modification time,
and the original is kept as a deleted entry. `dfs damage-events` lists every such finding. The
check usually reads at most 256 MiB, and reads further back only while it still finds damage.

Every other command that opens the repository prints a warning while the record is set. The record
is also set while another process runs a write session, so the warning names both cases.

A device can still hold data in its cache after a write session ended regularly. Unplug it only
after the operating system has removed it safely, or after `umount` on Linux. If a device lost
power or was unplugged right after a regular end anyway, `dfs recovery-check --force` runs the
check even though no record says that it is due.

`dfs db-restore` notes when the replaced metadata recorded an open write session. Its recovery check
then no longer runs. If the replaced metadata cannot be read, it notes that as well, because such a
check may have been dropped. It also notes when the restored metadata records an open write
session. The recovery check then runs before the next write session.

### Storage devices that lose confirmed data

All of the above assumes a storage device that keeps what it has reported as written. Such a
device loses at most its newest writes when it loses power. The repository then reflects an
earlier point in time, and the recovery check deals with the rest.

Some devices do not keep that promise, in particular memory cards and some USB sticks. When they
lose power or are unplugged during writing, they can damage data that they reported as written
long before, or data that was not being written at all. In a test, an SD card in a card reader
built into a laptop did this with both removal policies of Windows. The repository's metadata can
then be damaged so badly that no command can open the repository. No program can prevent this,
and a device does not show from outside whether it behaves like this.

So a repository is safe from such damage if:

- its device is unplugged only after the operating system has removed it safely, or after `umount`
  on Linux, and
- the device keeps power while a write session runs.

On a memory card or a USB stick, keep a recent metadata backup (`dfs db-backup`) on another device.
`dfs db-restore` brings the repository back from it if its metadata is ever lost.

### Repositories on a network drive

Many network drives, for example Windows network shares, do not let a program make sure that a new
file is stored permanently. `dfs ingest` and `dfs mount --read-write` work there, but they print a
warning when they start. If the power fails at the device that holds the repository, data that was
already stored can be missing afterwards. Prefer a local disk where this matters.

### Backup validity

Write sessions reuse the space of deleted data. A metadata backup taken before such a reuse can
then point to data that is no longer there. The repository therefore keeps the file
`overwrite-record` next to `data/` and `meta/`. It lists which parts of the stored data were
overwritten, and when. Do not edit it, and keep it together with the repository when copying or
moving it.

`dfs db-check-backup <backup-file>` compares a backup with that record. The answer is one of:

- `valid`: every file of the backup still resolves to its stored data.
- `invalid`: some stored data that the backup references may have been overwritten. The command
  prints how many files of the backup are affected, not counting deleted ones, and lists up to 20
  of their paths. The number can be 0 when only deleted files are affected.
- `unknown`: the record cannot tell. This happens when the repository has no record, when the
  record is unreadable, when the record does not belong to the current metadata or is an older
  copy of itself, when the backup was taken before the current record was created, or when the
  backup is older than what the record still covers. The record covers the last six months, unless
  it reached its size limit (see below). The command then names how much data
  `dfs db-restore --verify` would read. If the current metadata still holds all data that the
  backup needs, unchanged, nothing needs to be read, and the answer is `valid`.

A further line notes whether the backup records an open write session. The command exits with 0
for a valid backup and with 1 otherwise.

The answer concerns stored data that later write sessions overwrote. It does not detect stored
bytes that changed silently, for example on a failing storage medium. `dfs restore --verify`
compares restored files with their hashes.

`dfs db-restore` runs the same check before it replaces anything:

- A valid backup is restored.
- An invalid backup in which only deleted files are affected is restored. The overwritten data is
  marked as damaged and is never reused.
- Any other invalid backup is refused by default. The error message lists up to 20 of the affected
  files. With `--max-affected-files N`, a backup that affects at most N files is restored. Each
  affected file is replaced by an empty placeholder with the same name and modification time, and
  the original is kept as a deleted entry. `dfs damage-events` lists them as findings of the
  restore check.
- A backup with the answer `unknown` is refused. With `--verify`, the restore reads the data that
  the backup needs and compares it with its hashes. This turns the answer into `valid` or `invalid`,
  and an invalid backup is handled as above. Data that cannot be read counts as affected. If the
  data directory is missing or empty, the restore fails and changes nothing. While reading, the
  restore prints its progress to the error output every five seconds. Afterwards it prints how many
  chunks it read, how many did not match, and how many could not be read.

The result of a verification is not kept. A restore that is refused after a verification, because
more files are affected than `--max-affected-files` allows, reads the data again when it is run
again. Give the acceptable maximum together with `--verify`. A read error can be temporary: a
restore that is run again reads these chunks again.

The restore prints the answer of the check. If the record does not belong to the replaced metadata
or is an older copy of itself, the restore says so, and the next write session replaces the
record.

A write session prints a warning when it has to replace the record, because the file is missing,
damaged, belongs to another repository state, or is an older copy of itself. The replaced file is
kept as `overwrite-record.broken-<time>`. The validity of every earlier backup is then unknown. A
write session also warns when the record reached its size limit and dropped entries younger than
six months.

## Potentially dangerous options

Each of these options can damage or remove data unnoticed or irreversibly, beyond what the name of
the command or of the option already says. When one of them is given, the command prints a
one-line warning at start that names the consequence and points back to this section. The command
then runs as asked. `--help` lists every option.

### `--best-effort` (`dfs mount`, `dfs restore`)

Stored data can be missing, for example after a data file was lost, or unreadable, for example
because of a storage error. By default, reading content that touches such data fails with an error.
With `--best-effort`, the affected part is replaced by zero-value bytes (0x00), and the read
succeeds. This helps when a file is mostly intact and the
remaining data is wanted, for example an image.

- `dfs mount --best-effort` applies to every read through the mount. With `--read-write`, it also
  applies when a modified file is saved. The saved content then contains zero-value bytes in place
  of the missing data. It is complete and valid in the repository, but it no longer matches the
  original, and restoring the missing data later does not repair it.
- `dfs restore --best-effort` writes zero-value bytes for missing data. It also keeps content that
  fails `--verify` instead of stopping at it.
- A storage error is treated like missing data. A short or unstable connection to the storage can
  therefore also produce zero-value bytes. With `--read-write`, these can be saved permanently.
- The command warns once for each data file that turns out to be missing or short, and once for each
  kind of read error. A mount prints a summary when it ends.


### `--assume-read-only-medium` (`dfs mount`, `dfs restore`, `dfs list`, `dfs find`, `dfs stats`, `dfs check`, `dfs damage-events`, `dfs db-backup`)

A repository on a medium that cannot be written to, for example a write-protected disk or a
read-only network share, cannot be opened the normal way. With `--assume-read-only-medium`, the
command opens it anyway, under the assumption that nothing changes it while the command runs.

- If another process modifies the repository during that time, the result is undefined and can
  include data corruption.
- The option is refused where it has no effect: on a medium that can be written to, and together
  with `dfs mount --read-write`. It warns only when it actually took effect.

### `--purge` (`dfs mount`)

With `--read-write --purge`, the mount root also shows `[purge-deleted]`, next to `[show-deleted]`.
It holds the same soft-deleted entries. Deleting an entry inside `[purge-deleted]` removes it
permanently. What a file manager or `rm -r` deletes there cannot be undone, and a purged entry
cannot be recovered. Inside `[show-deleted]`, a delete is refused even with `--purge`.

### `--force-reference` (`dfs ingest`)

`--reference` is checked against the sources before it is used: it has to look like an earlier
ingest of the same sources. `--force-reference` skips that check. A source file that matches a file
under the reference by name, size and modification time is then stored with that file's content,
without being read. If the reference belongs to other sources, such a file is silently stored with
the wrong content.

### `dfs reclaim` without `--min-age-days`

Not an option, but worth knowing: the default `--min-age-days 0` purges every soft-deleted entry
at once, permanently (see "Reclaim space" above). A default never prints the warning, so pass
`--min-age-days` explicitly when soft-deleted entries should stay recoverable for a while.
