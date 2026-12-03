# Deferred findings of the backup-validity final review

**Why parked**: deferred review findings. The executing agent (Claude Opus 5.5, Native execution)
classified them as deferred in the final whole-branch review of Plan 3 "backup validity"
(DESIGN-MAINTENANCE-004 to -006). The reviewer was a fresh Opus subagent. The findings are waiting
for the developer's decision.
**Size**: small to medium (each item), but no agent acts on this file before the developer has
decided
**Opened**: 2026-12-03, by a native Windows session (Desktop app)
**Context**: commits `9a9ad84a..c7be1784` on `crash-recovery-requirements`;
[`../../docs/design/stale-backup-detection.md`](../../docs/design/stale-backup-detection.md)

The reviewer's verdict was "Ready to merge: with fixes". Its Important findings 1 (the connection
lock waits for an announcement sync under concurrent reservations) and 3 (compaction counts lines,
not ranges) are fixed in `51a5147f` and `32c0fb80`, each with a test that failed first. Its Minor
finding 6 (manual wording) is fixed in `c7be1784`, because it corrected text written in the same
plan. The remaining findings are listed here unfixed, in the reviewer's full text. The numbering is
the reviewer's.

## Important finding 2: needs a decision (reviewer's text)

**A backup restored with `--restore-unknown-validity` passes as "valid" after the next group
commit.** That breaks REQ-MAINTENANCE-009, which says a backup is "never reported as valid while
referenced data may have been overwritten".

- **BeforeHorizon case:** the restored copy keeps id X and counter 5, below H = 10. The next
  session accepts the record (space.rs:74). The first group commit writes counter = highest (say
  30). Any later backup of this lineage then answers `valid`, although it references ranges
  overwritten by seq 6 to 10, whose entries were dropped.
- **Other reasons:** the same happens through `(Ok(Some), None)` (used as is) and through
  replacement (new id).
- **Side effect:** for an OtherRecord restore, the next session renames a healthy record to
  `overwrite-record.broken-<t>`. It warns that the record "belongs to another repository state",
  which reads as damage after a deliberate action.
- **Fix:** this needs a developer decision.
  - Option (a): `restore_metadata` sets a settings flag when it restores an unknown backup. Group
    commits never clear it, and `check_connection` answers `Unknown(RestoredUnknown)` while it is
    set. This is clean and small.
  - Option (b), at minimum: the manual's `--restore-unknown-validity` section says that later
    backups of the restored state are checked as if the restore were sound.

The executing agent did option (b) in `c7be1784`, including the side effect on the record. Whether
option (a) should follow is the developer's decision. Note on the requirement: REQ-MAINTENANCE-009
defines "valid" as "no stored data that the backup references has been overwritten since the backup
was taken". By that definition, a later backup of the restored state is answered correctly. Its
sentence "never reported as valid while referenced data may have been overwritten" reads stricter.

**Decision (developer, 2026-12-03):** option (b), plus a fix of the side effect. A restore of
unknown validity now lets the restored metadata name the current record, with its highest
sequence number as the counter. The next write session therefore keeps the record, and every other
backup stays checkable. Test `a_restore_of_unknown_validity_keeps_the_current_record`, which
failed first. The lasting mark of option (a) is not built. The rejected alternative is recorded in
DESIGN-MAINTENANCE-006. This finding is settled. The Minor findings below still wait for a
decision.

## Minor findings (reviewer's text)

1. **A post-restore backup reports a false "invalid".** After restoring an invalid backup, the copy
   keeps its old counter. The damaged chunks stay linked through the soft-deleted originals.
   - A `db-backup` plus `db-check-backup` before the next group commit prints "invalid: 0 file(s)
     affected" and exits with 1.
   - Restoring that backup prints "invalid; 0 file(s) replaced by empty placeholders:" with a
     dangling colon.
   - **Fix:** `prepare_restore_copy` (lib.rs:2052) sets the copy's `overwrite_counter` to
     `record.highest_seq()` for Valid and Invalid outcomes, never for Unknown. This is sound: a
     Valid result means no linked extent overlaps any kept entry, and an Invalid result's overlaps
     are all marked now. It is exactly what the next group commit would do anyway.
2. **Contents already marked damaged are skipped.** A file whose content was already marked damaged
   (Verification, `KeptInTree`) is skipped by `mark_chunks`/`record_damage`. It counts in
   `live_paths` and against `--max-affected-files`, but it does not become a placeholder.
   `report.placeholders` is then shorter than the count, and DESIGN-MAINTENANCE-006 says every
   affected file is replaced.
3. **No defense against a record rolled back with the same id.** If `overwrite-record` is replaced
   by an older copy with the same id, the database counter can exceed `record.highest_seq()`. New
   sequence numbers would then repeat values already stored as counters, which gives false "valid"
   answers.
   - **Fix:** in `Space::build`, treat a counter above `highest_seq` with a matching id like
     another state.
   - In `check_connection`, answer unknown for such a backup.
4. **The torn-tail rule accepts more than one crash can produce** (overwrite.rs:385-410). A bad
   last full line followed by a torn tail is accepted, so two lines are dropped. One crashed append
   cannot produce that, because the previous line was synced before the append began. A torn
   sector write can, however, damage the previous line, and then a handed-out announcement is lost
   silently. Suggest: when a tail without a newline exists, the last full line must be intact,
   otherwise the record is unreadable.
5. **The Review Focus 1 test does not pin the `sequence` line.** In
   `the_highest_sequence_number_survives_when_every_range_is_dropped` (overwrite.rs:704), deleting
   `sequence` from `rewrite()` keeps the test green. The surviving announce line and the horizon
   line carry the number. The invariant holds structurally through `drop_up_to`, but the test's
   comment overstates what it proves.
7. **Record syncs can still run under the connection lock.** When `ensure_space` is first reached
   lazily from `reserve_chunk_space`, the record create, raise, maintain and rewrite syncs run
   under the connection lock. Production calls `load_free_space` first, so this is harmless today.
   It is worth a comment.

   (The fix of Important 1 added that comment to `ensure_space`.)

## Ledger rulings the reviewer commented on (reviewer's text)

- **Task 2 #12 (no counter or high-water write outside group mode):** I agree. A missing counter
  only causes false "invalid" answers, and production reserves only in group mode. I would add a
  `debug_assert!` that `reserve_chunk_space` runs in group mode, so a future non-group writer is
  caught.
- **Task 2 #11 (record with NULL id used as is):** I agree for the first-session crash. It is also
  the path through which Important 2 launders a restored NULL-id backup, so revisit it together
  with that fix.

## Outcome

**Decision (developer, 2026-12-03):** fix every Minor finding now. Done by the same native Windows
session, each with a test that failed first or, for finding 5, that fails when the code it pins is
removed:

1. `7c864ebf`: every restore writes the current record's identity and highest sequence number into
   the copy. A backup taken right after a restore is valid. The restore report no longer ends in an
   empty list when only deleted entries were affected.
2. `635ce025`: the restore also replaces the live files of contents that an earlier check marked
   but kept in the tree, and records them as findings of the restore check.
3. `bcb15eea`: a backup whose counter exceeds the record's highest sequence number answers
   "unknown" (the record is older than the backup), and a write session replaces such a record.
4. `358da4ab`: a damaged complete line followed by a torn one makes the record unreadable.
5. `432ebf19`: a new test pins the `sequence` line through a rewrite. The old test's comment now
   says that the horizon line carries the number there.
7. The comment in `ensure_space` explains why the first build and its syncs may run under the
   connection lock: a write session builds the space when it starts, before it serves anyone.
