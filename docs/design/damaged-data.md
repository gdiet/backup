# Damaged Data

Design for REQ-INTEGRITY-004 in
[`../../requirements/functional/integrity.md`](../../requirements/functional/integrity.md) and
REQ-RELIABILITY-005 in
[`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md),
and for the part of REQ-STORAGE-004 in
[`../../requirements/functional/storage.md`](../../requirements/functional/storage.md) that
concerns damaged content.

Stored data is damaged when its bytes do not match its recorded hash. Three checks can find such
data: the recovery check after an abrupt termination (DESIGN-DURABILITY-005 in
[`durable-group-commit.md`](durable-group-commit.md)), the verification of REQ-INTEGRITY-001, and
the validity check of a metadata backup during a partial restore (DESIGN-MAINTENANCE-006 in
[`stale-backup-detection.md`](stale-backup-detection.md)). The decisions below define what the
repository records about damaged data and what it does with the files that use it.

## DESIGN-INTEGRITY-001: Damaged rows carry an extended hash
Status: implemented

A damaged chunk or content keeps its row. Its `hash` becomes 28 bytes long: the original 20 bytes,
followed by the row's own id as 8 bytes, big-endian. The schema allows both widths:
`CHECK (length(hash) IN (20, 28))` on `chunks` and on `contents`. Before the first release, this is
a change to the `v1` migration in place.

The properties this gives:

- **Deduplication cannot find damaged data.** `find_chunk` and `find_content` always look up a
  20-byte hash, so they never match a 28-byte one. No lookup needs an extra condition, so no future
  lookup can forget one.
- **An intact copy can be stored again.** The damaged row no longer holds the `(length, hash)` slot
  of the original. New content with the same bytes gets a new, intact row under the original hash.
- **Nothing is lost.** The original hash stays in the first 20 bytes, for diagnosis and for a later
  verification.
- **Uniqueness holds by construction.** The id of a row is unique, so no two extended hashes are
  equal. This also holds when the same bytes are damaged more than once: a damaged chunk is
  marked, an intact copy is stored again under the original hash, and that copy is damaged later.
  Both damaged rows then carry the same original 20 bytes, but different ids.
- **Reading is unchanged.** Extents, reference counts and the reclaim cascade of a purge do not
  look at the hash. A file that uses damaged data stays readable as far as its data is intact. Only
  the choice of which soft-deleted entries a bulk purge removes looks at it (DESIGN-INTEGRITY-004).

A content that uses a damaged chunk is marked damaged as well. Its hash describes the original
file, which its chunks no longer reproduce, so whole-file deduplication must not link to it either.

The marking lives in `crates/db/src/damage.rs`. A restore with `--verify` compares the bytes of a
marked chunk against the original 20 bytes, so intact bytes pass.

A possible later refinement, not part of this decision: once an intact copy of a damaged chunk has
been stored again, the references to the damaged chunk could be moved to the intact one, which
would repair the files that use it.

### Alternative considered and rejected: a damage flag and a partial unique index

A separate column would mark damaged rows, and the uniqueness of `(length, hash)` would only apply
to rows without the mark. Every deduplication lookup would then need a condition on the flag. A
lookup that forgets it would silently link new content to damaged data. The extended hash makes that
mistake impossible and needs no extra column.

### Alternative considered and rejected: re-hashing a damaged chunk to its current bytes

The damaged row would describe the bytes that are actually stored. A transient read error would
then be written into the metadata for good. The new hash can also collide with an existing chunk,
for example when the damage zeroed the bytes. The only gain, reusing exactly the damaged bytes for
new content, has no practical value.

### Alternative considered and rejected: a fixed marker byte

A 21st byte with a fixed value would also never match a lookup. It is not unique, though. When the
same bytes are damaged a second time, after an intact copy was stored again, both damaged rows
would get the same extended hash, and the second marking would violate `UNIQUE (length, hash)`.

### Alternative considered and rejected: a shorter hash

A 19-byte hash would also never match a lookup. It loses part of the original hash, and it is not
unique either.

## DESIGN-INTEGRITY-002: Files with damaged recent data become placeholders, and every finding is recorded
Status: implemented

When the recovery check finds damaged chunks, it marks them and the contents that use them as in
DESIGN-INTEGRITY-001. For every live file whose content is marked:

1. The file's tree entry is soft-deleted (REQ-TREE-002 in
   [`../../requirements/functional/tree.md`](../../requirements/functional/tree.md)). The
   soft-deleted original keeps its content and stays readable as far as its data is intact.
2. A new entry with the same name and modification time takes its place, with the empty content.

The placeholder has a different size than the original. An ingest that uses an earlier ingest as a
reference (REQ-INGEST-003) therefore reads the source file again, and a regular backup run repairs
the file.

Every finding is written to a table of damage events: time, repository path, which check found it,
and what was done. A command lists the table. The table is part of the metadata, so a restore
replaces it together with the tree it describes.

The verification of REQ-INTEGRITY-001 marks damaged data in the same way, but leaves the files in
the tree as they are (REQ-INTEGRITY-004). It records its findings in the same table. If it finds
the data intact again, it removes the mark and records that as well (DESIGN-INTEGRITY-007 in
[`integrity-check.md`](integrity-check.md)). It is handled by `crates/db/src/verification.rs`.

The findings are handled by `damage::record_damage` in `crates/db/src/damage.rs`, reached through
`Repository::record_damage`. The placeholder itself is `tree::replace_with_placeholder` in
`crates/db/src/tree.rs`.

### Alternative considered and rejected: a setting that keeps such files unchanged

A repository setting would keep a file with damaged recent data in the tree instead of replacing it
by a placeholder. The file would then look intact, and reading or restoring it would return damaged
bytes without any notice. The intact parts stay available without the setting: the soft-deleted
original keeps them, and the damage events name it. The setting would also have to be chosen before
the damage it is about has happened, when nothing helps the user to choose.

## DESIGN-INTEGRITY-003: A reference ingest skips damaged content
Status: implemented

An ingest with a reference takes the content of a matching reference entry directly, without
reading the source file and without a deduplication lookup. It therefore checks whether that
content is marked damaged. If it is, the ingest reads the source file as if no reference matched.
Without this check, a damaged file would be copied into every later backup that uses the earlier
one as its reference.

## DESIGN-INTEGRITY-004: A bulk purge keeps soft-deleted entries with damaged content
Status: implemented

`dfs reclaim` (REQ-STORAGE-004 in
[`../../requirements/functional/storage.md`](../../requirements/functional/storage.md)) skips every
soft-deleted entry whose content is known to be damaged. A soft-deleted directory is skipped as well
if any of its descendants is such an entry. A directory cannot be purged while one of its
descendants stays, so keeping the entry means keeping the directory. Content is known to be damaged
if it has the mark of DESIGN-INTEGRITY-001 and its latest damage event does not say that the damage
no longer exists. A mark can stay after the damage is gone (DESIGN-INTEGRITY-007 in
[`integrity-check.md`](integrity-check.md)). The option `--include-damaged` purges these entries
too. The command prints how many entries it kept for this reason and names that option. It lives in
`Repository::reclaim` in `crates/db/src/lib.rs`.

A specific entry is purged with `dfs del --purge` on its `[deleted]` path, or through
`[purge-deleted]` in a mount. Neither looks at the mark, since the caller already chose that entry.

### Alternative considered and rejected: a deletion time in the far future

A soft-deleted original whose `deleted_at` lies far in the future would never reach the minimum age
of a bulk purge either. The deletion time also orders the soft-deleted versions of one name and is
shown to the user, so both would become wrong. The protection would also be invisible: nothing
would tell the user why an entry is never purged.
