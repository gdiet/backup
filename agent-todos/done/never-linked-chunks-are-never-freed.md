# Chunks that no content ever linked are never freed

**Why parked**: out-of-scope finding. It came up while answering the developer's question about the
Plan 2b ruling "chunk rows of an interrupted file stay unreferenced". It needs a design decision and
its own tests, so it does not belong in that answer.
**Size**: medium (confirm with the developer first)
**Opened**: 2026-12-02, by a native Windows session (Desktop app)
**Context**: `crates/db/src/content.rs` (`reclaim_content`), `crates/db/src/lib.rs`
(`Repository::reclaim`), REQ-STORAGE-004

An ingest inserts a chunk row as soon as the chunk's bytes are written, with `ref_count` 0. The
row is linked to a content only when the whole file is settled. If the file is never settled, the
chunk row stays with `ref_count` 0, and its `chunk_extents` keep the byte range occupied. This
happens when:

- a read error stops a file in the middle,
- Ctrl+C stops an ingest while files are in progress,
- a failed chunk write aborts an ingest while other files are in progress.

`dfs reclaim` does not reach such a chunk. It walks soft-deleted tree entries to their contents and
from there to the chunks. A chunk that no content ever referenced is not on that path.

The space is not always lost. The deduplication lookup (`SELECT id FROM chunks WHERE length = ?1
AND hash = ?2`) ignores `ref_count`, so a later import of the same file links the existing chunks.
After a Ctrl+C, the next run of the same ingest usually does exactly that. The space stays
occupied only if no later write produces the same chunks, for example when the source file was
deleted before the next backup. Nothing reports the amount, and nothing frees it.

A possible fix, to be decided: `dfs reclaim` also deletes chunks with `ref_count = 0`. This is
safe only while no write session runs, because a running session holds chunks of files in progress
at `ref_count` 0. `dfs reclaim` holds the write lock, so no session runs at the same time.
Questions to settle first:

- Are there chunk rows with `ref_count = 0` that must be kept, for example rows of damaged data
  (DESIGN-INTEGRITY-001) or the rows of a placeholder?
- Should `dfs stats` show the amount of such space?
- The freed space is reused only by the next session (DESIGN-STORE-006), and only after the
  checkpoint of DESIGN-DURABILITY-004. That needs no change, but the test should cover it.

## Done

2026-12-02, by the same native Windows session, with the developer's agreement. `dfs reclaim` now
ends with deleting every chunk that has `ref_count = 0`, reported as "freed N bytes of stored data
that no file referred to". The decision and its reasoning are DESIGN-STORE-009 in
`docs/design/byte-store.md`. On the open questions:

- No chunk row with `ref_count = 0` has to be kept outside a running write session. A placeholder
  has no chunks. A damaged chunk that no content links belongs to no file, and its damage event
  does not refer to the chunk row. Rows that an interrupted Scala migration left behind are
  registered again by a resumed migration.
- `dfs stats` does not show the amount. Not needed for the fix, left out.
- `Repository::reclaim` refuses to run while its own repository commits in groups.
