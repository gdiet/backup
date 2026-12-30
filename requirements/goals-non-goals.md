# Goals And Non-Goals

## Purpose

DedupFS keeps backups of many files and large volumes of data in a repository that can be used like
an ordinary filesystem. It is built primarily for one person who backs up their own files to their
own storage devices, often external ones, on Linux and Windows. Others may benefit from it as well,
but their needs do not drive its priorities.

The typical content is a large number of files that change little between backups, not a few very
large individual files.

## Core

These characteristics define DedupFS, regardless of how it is designed or implemented. Without any
one of them, it would be a different product.

- **Deduplication** — storing the same content multiple times costs almost no additional space. See
  REQ-STORAGE-001 in [`functional/storage.md`](functional/storage.md).
- **A directory tree** — backed-up files keep their names and their place in a hierarchy. See
  REQ-TREE-001 in [`functional/tree.md`](functional/tree.md).
- **Filesystem-style access** — the repository can be mounted, and ordinary programs can browse,
  read and organize its content. See REQ-MOUNT-001 in [`functional/mount.md`](functional/mount.md).
- **Faithful return of content** — reading or restoring a file hands back exactly what was stored,
  or fails visibly. See REQ-RESTORE-001 and REQ-RESTORE-003 in
  [`functional/restore.md`](functional/restore.md).
- **Knowable integrity** — the user can check whether stored data still matches what was stored. See
  REQ-INTEGRITY-001 in [`functional/integrity.md`](functional/integrity.md).
- **Recoverable deletion** — a deleted file stays recoverable until the user purges it. See
  REQ-TREE-002 and REQ-TREE-003 in [`functional/tree.md`](functional/tree.md).

## Goals

The goals describe how well DedupFS does its job. They are listed in order of importance. The order
is a weighting, not a strict precedence: a small gain for a more important goal does not justify a
large loss for a less important one.

The weighting applies above a minimum. The core and every requirement of importance `must` hold in
any case and are not traded against a goal.

1. **Do not lose data.** An abrupt termination does not make the repository unusable
   (REQ-RELIABILITY-001 in [`non-functional/reliability.md`](non-functional/reliability.md)).
2. **Make damage visible.** Damage that does occur is found and reported, and it does not spread to
   new content (REQ-INTEGRITY-001 and REQ-INTEGRITY-004 in
   [`functional/integrity.md`](functional/integrity.md)).
3. **Be easy to mirror.** A second copy of a repository can be maintained with ordinary file-sync
   tools (REQ-OPERABILITY-002 in [`non-functional/operability.md`](non-functional/operability.md)).
4. **Be easy to use.** Installation takes minimal effort, defaults fit the typical case, and modest
   hardware is enough (REQ-OPERABILITY-001 and REQ-OPERABILITY-003 in
   [`non-functional/operability.md`](non-functional/operability.md)).
5. **Be fast on slow storage.** Backing up to an external or otherwise slow device is as fast as
   possible (REQ-PERFORMANCE-004 in
   [`non-functional/performance.md`](non-functional/performance.md)).

## Non-Goals

- **Replacing a general-purpose filesystem.** Fine-grained permissions, hard links, access times and
  file locking are not supported. DedupFS is an archive that can be used like a filesystem, not a
  drop-in replacement for one.
- **Replacing a storage stack.** DedupFS does not manage disks, volumes or snapshots of a live
  system. Other filesystems do that, at the price of a complexity that DedupFS avoids.
- **Efficient random writes.** A read-write mount supports writes at any position of a file
  (REQ-MOUNT-003 in [`functional/mount.md`](functional/mount.md)). DedupFS does not promise good
  performance or efficient use of space for programs that constantly rewrite parts of large files,
  such as databases or virtual machines.
- **Redundancy and self-repair.** DedupFS detects damaged data but does not store extra data to
  repair it. Protection against a failing device comes from a second copy of the repository.
- **Several writing processes at once.** Only one mount or command changes a repository at a time
  (REQ-MAINTENANCE-004 in [`functional/maintenance.md`](functional/maintenance.md)). Within a
  read-write mount, programs can write any number of files in parallel.
- **Scheduling.** DedupFS does not start backups on its own.
- **Compression.** Many large files, such as photos, videos and archives, are already compressed.
  Compression would also give up the plain storage format of REQ-STORAGE-006 in
  [`functional/storage.md`](functional/storage.md). This changes only if solid evidence shows a
  substantial benefit for typical content.
- **Encryption, for now.** An encrypted volume below the repository can provide it today. Built-in
  encryption may become a goal later.
