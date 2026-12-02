# Deferred findings from the review of the reclaim chunk sweep

**Why parked**: deferred review findings. A fresh reviewer (subagent on claude-opus-5-5) reviewed
commit `b3f14fdf` "feat(reclaim): free chunks that no content links" on 2026-12-02. The authoring
agent (claude-opus-5-5, Desktop app session) fixed findings 1 to 5, 8, the first point of 6, and
the comment part of 7. It classified the remaining parts of findings 6 and 7 below as deferred. The
developer decides what happens with them.
**Size**: small
**Opened**: 2026-12-03, by a native Windows session (Desktop app)
**Context**: `crates/db/src/lib.rs` (`Repository::reclaim`, `Repository::delete_unlinked_chunks`),
`crates/db/src/content.rs` (`delete_unlinked_chunks` and its tests), DESIGN-STORE-009 in
`docs/design/byte-store.md`

## Finding 6 (Minor): tests are missing for several points

Reviewer text, without the first point, which is fixed by the test
`the_next_session_reuses_the_range_of_a_chunk_that_reclaim_freed`:

> - The group-mode check that runs under the lock in `Repository::delete_unlinked_chunks`
>   (lib.rs:1018) is not exercised. `reclaim_is_refused_while_a_write_session_commits_in_groups`
>   is stopped by `refuse_in_group_mode` at the start, so deleting the second check would fail no
>   test. This is acceptable because the race is hard to test, but it is worth knowing.
> - Nothing covers:
>   - the byte count of a chunk with several extents (it is correct by reading the code),
>   - deleting a damaged chunk without a content,
>   - a reclaim while the "write session open" flag is set, followed by the recovery check.

## Finding 7 (Minor): if the final step fails, the report of the purges is lost

Reviewer text. A comment in `content::delete_unlinked_chunks` and the test
`freeing_unlinked_chunks_keeps_a_linked_chunk_whose_count_drifted` now guard the non-cascading
foreign key. The error context is deferred:

> **What is wrong:** the per-entry purges are already committed when the step runs. If
> `delete_unlinked_chunks` fails, for example with a FOREIGN KEY error after a `ref_count` drift,
> the CLI prints only "error: FOREIGN KEY constraint failed". The count of the purges that did
> succeed is not shown.
>
> **Suggested fix:** optionally add an error context such as "freeing unreferenced data failed
> after purging N entries".

## Decision

2026-12-03, by the developer: fix both.

## Done

2026-12-03, by a native Windows session (Desktop app). Finding 6: commit `89946664` adds the tests
`freeing_unlinked_chunks_checks_for_groups_under_its_own_lock_hold`,
`reclaim_counts_every_extent_of_an_unlinked_chunk`,
`reclaim_frees_a_damaged_chunk_that_no_content_links` and
`a_reclaim_before_the_check_keeps_the_check_working`. Each failed when its part of the code was
broken on purpose. Finding 7: `Repository::reclaim` returns `Error::ReclaimStopped` for an error
after the first purge. It names the purged entries and bytes, tested by
`a_reclaim_that_fails_after_purges_reports_them`.
