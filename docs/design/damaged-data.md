# Damaged Data

Design for REQ-INTEGRITY-004 in
[`../../requirements/functional/integrity.md`](../../requirements/functional/integrity.md) and
REQ-RELIABILITY-005 in
[`../../requirements/non-functional/reliability.md`](../../requirements/non-functional/reliability.md).

Stored data is damaged when its bytes do not match its recorded hash. Three checks can find such
data: the recovery check after an abrupt termination (DESIGN-DURABILITY-005 in
[`durable-group-commit.md`](durable-group-commit.md)), the verification of REQ-INTEGRITY-001, and
the validity check of a metadata backup during a partial restore (DESIGN-MAINTENANCE-006 in
[`stale-backup-detection.md`](stale-backup-detection.md)). The decisions below define what the
repository records about damaged data and what it does with the files that use it.

## DESIGN-INTEGRITY-001: Damaged rows carry a 21-byte hash
Status: draft

A damaged chunk or content keeps its row. Its `hash` becomes 21 bytes long: the original 20 bytes,
followed by one marker byte with the value 1. The schema allows both widths:
`CHECK (length(hash) IN (20, 21))` on `chunks` and on `contents`. Before the first release, this is
a change to the `v1` migration in place.

The properties this gives:

- **Deduplication cannot find damaged data.** `find_chunk` and `find_content` always look up a
  20-byte hash, so they never match a 21-byte one. No lookup needs an extra condition, so no future
  lookup can forget one.
- **An intact copy can be stored again.** The damaged row no longer holds the `(length, hash)` slot
  of the original. New content with the same bytes gets a new, intact row under the original hash.
- **Nothing is lost.** The original hash stays in the first 20 bytes, for diagnosis and for a later
  verification.
- **Uniqueness holds by construction.** The original `(length, hash)` pairs were unique, so the
  extended pairs are unique too.
- **Reading is unchanged.** Extents, reference counts and reclaim do not look at the hash. A file
  that uses damaged data stays readable as far as its data is intact.

A content that uses a damaged chunk is marked damaged as well. Its hash describes the original
file, which its chunks no longer reproduce, so whole-file deduplication must not link to it either.

A possible later refinement, not part of this decision: once an intact copy of a damaged chunk has
been stored again, the references to the damaged chunk could be moved to the intact one, which
would repair the files that use it.

### Alternative considered and rejected: a damage flag and a partial unique index

A separate column would mark damaged rows, and the uniqueness of `(length, hash)` would only apply
to rows without the mark. Every deduplication lookup would then need a condition on the flag. A
lookup that forgets it would silently link new content to damaged data. The 21-byte hash makes that
mistake impossible and needs no extra column.

### Alternative considered and rejected: re-hashing a damaged chunk to its current bytes

The damaged row would describe the bytes that are actually stored. A transient read error would
then be written into the metadata for good. The new hash can also collide with an existing chunk,
for example when the damage zeroed the bytes. The only gain, reusing exactly the damaged bytes for
new content, has no practical value.

### Alternative considered and rejected: a shorter hash

A 19-byte hash would also never match a lookup. It loses part of the original hash, and two damaged
chunks could in theory end up with the same shortened value.

## DESIGN-INTEGRITY-002: Files with damaged recent data become placeholders, and every finding is recorded
Status: draft

When the recovery check finds damaged chunks, it marks them and the contents that use them as in
DESIGN-INTEGRITY-001. For every live file whose content is marked, by default:

1. The file's tree entry is soft-deleted (REQ-TREE-002 in
   [`../../requirements/functional/tree.md`](../../requirements/functional/tree.md)). The
   soft-deleted original keeps its content and stays readable as far as its data is intact.
2. A new entry with the same name and modification time takes its place, with the empty content.

A repository setting can keep such files in the tree unchanged instead.

The placeholder has a different size than the original. An ingest that uses an earlier ingest as a
reference (REQ-INGEST-003) therefore reads the source file again, and a regular backup run repairs
the file.

Every finding is written to a table of damage events: time, repository path, which check found it,
and what was done. A command lists the table. The table is part of the metadata, so a restore
replaces it together with the tree it describes.

The verification of REQ-INTEGRITY-001 marks damaged data in the same way, but leaves the files in
the tree as they are (REQ-INTEGRITY-004). It records its findings in the same table.

## DESIGN-INTEGRITY-003: A reference ingest skips damaged content
Status: draft

An ingest with a reference takes the content of a matching reference entry directly, without
reading the source file and without a deduplication lookup. It therefore checks whether that
content is marked damaged. If it is, the ingest reads the source file as if no reference matched.
Without this check, a damaged file would be copied into every later backup that uses the earlier
one as its reference.
