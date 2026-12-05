# Deferred minor findings of the verifying-restore review

**Why parked**: classified as deferred by the executing agent (Claude Opus 5.5, native execution
of Plan 5) in the final whole-branch review of the verifying restore (commits
7c1448d0..1bb09c39, reviewer: a fresh Opus agent); waiting for the developer's decision. The
review's two Important findings (I1, I2) were fixed in 113a5d82.
**Size**: small to medium - each item is small, but none is acted on before the developer decides
**Opened**: 2026-12-05, by the Windows desktop-app session that executed Plan 5
**Context**: DESIGN-MAINTENANCE-008 in
[`../docs/design/stale-backup-detection.md`](../docs/design/stale-backup-detection.md);
`crates/db/src/backup_verification.rs`, `crates/db/src/validity.rs`, `crates/db/src/lib.rs`,
`crates/cli/src/db_restore.rs`

The reviewer's text, item by item (line numbers as of 1bb09c39):

- **M1.** lib.rs:2007: a doc-comment line of 134 columns. rustfmt does not wrap it, so rewrap at
  100.
- **M2.** Wrong warning text after a restore over a foreign record. `settle_record_reference`
  makes the copy name the foreign record's id with counter `highest + 1`. The next `Space::build`
  then takes the "same id, counter > highest" arm and warns "the overwrite record is older than
  the metadata". Later checks also answer `OlderRecord`, not `ForeignRecord`. The behaviour is
  correct, only the text is misleading. Either accept this and say so in DESIGN-MAINTENANCE-008,
  or name the case neutrally.
- **M3.** db_restore.rs:166-170 has two wording issues:
  - The note "does not belong to the replaced metadata" is also printed for `OlderRecord`, where
    the record is an older copy of itself. The manual distinguishes the two.
  - "other backups then have the answer unknown" is already true right after the restore, because
    the live counter is above the record's highest sequence number. "Then" suggests it happens only
    after the next session.
- **M4.** validity.rs:257-264: the `ForeignRecord`/`OlderRecord` step is skipped when the live
  metadata names no record (`record_id` NULL), not only when it is unreadable. The design step 2
  says only "If the current metadata cannot be read, this step is left out". Add the NULL case to
  the doc.
- **M5.** backup_verification.rs:50-53: if `skip_held_chunks` fails and the `COMMIT` fails too,
  the `?` on `COMMIT` hides the first error. Run `COMMIT` best effort when `kept` is `Err`, or
  return `kept` first.
- **M6.** backup_verification.rs:105-110: candidates are read in chunk id order, not store
  position. For a whole-backup verification after lost metadata (the usual case per the design),
  sorting by the first extent's `start` turns random reads into mostly sequential ones. The whole
  candidate list is also held in memory. That is acceptable, but worth a sentence in the design.
- **M7.** stale-backup-detection.md, the -008 paragraph "Every other restore adopts the current
  record as before": "as before" reads as change narrative. Use "as DESIGN-MAINTENANCE-006
  describes".

## Decision

2026-12-05: the developer decided to fix all seven items now.

## Done

2026-12-05, by the same Windows desktop-app session:

- M1: the doc comment of `restore_metadata` is wrapped at 100 columns.
- M2: the behaviour stays. A restore over a foreign record makes the restored metadata count the
  record as older than itself, and DESIGN-MAINTENANCE-008 and the restore's note now say so.
- M3: the note after such a restore names its case, foreign record or older copy, and says that
  every other backup has the answer unknown already. Test
  `the_note_on_a_replaced_record_names_its_case` (red before the fix).
- M4: step 2 of DESIGN-MAINTENANCE-005 also names the case of live metadata without a record.
- M5: the error of the lookups comes before the error of the `COMMIT` of the read transaction. No
  test: no test setup makes both fail at once, and the change only reorders two `?`.
- M6: candidates are sorted by the position of their first extent. Test
  `candidates_come_in_store_order` (red before the fix). DESIGN-MAINTENANCE-008 names the read
  order and that the list is held in memory.
- M7: "as before" is replaced by "as DESIGN-MAINTENANCE-006 describes".

DESIGN-MAINTENANCE-008 also says now that an unlinked live chunk does not count for the shortcut,
which the fix of the review's finding I1 (113a5d82) put into the code.
