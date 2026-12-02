# Deferred findings of the damaged-data final review

**Why parked**: deferred review findings. The executing agent (Claude Opus 5.5, Native execution)
classified them as deferred in the final whole-branch review of Plan 2a "damaged data". The
reviewer was a fresh Opus subagent. The findings are waiting for the developer's decision.
**Size**: small (each item), but no agent acts on this file before the developer has decided
**Opened**: 2026-12-02, by a native Windows session (Desktop app)
**Context**: commits `ad9ec764..7199a1b2` on `crash-recovery-requirements`;
[`../../docs/design/damaged-data.md`](../../docs/design/damaged-data.md) (DESIGN-INTEGRITY-001 to -004)

The reviewer's verdict was "Ready to merge: Yes", with no Critical and no Important findings. The
executing agent kept every one of the nine Minor findings at Minor after re-grading them by their
effect on a user. They are therefore listed here unfixed, in the reviewer's full text.

## Minor findings (reviewer's text)

1. **`crates/db/src/damage.rs` `record_damage` and `crates/db/src/lib.rs` `Repository::record_damage`: `empty_content_id` is trusted without any check.**
   - **What:** with `RecoveryCheck`, any content id becomes the "placeholder", including a non-empty or damaged one. With `Verification` the value is ignored, but the caller must still pass something (the tests pass the damaged content itself).
   - **Why it matters:** Plan 2b is the first real caller. A wrong id would quietly produce a non-zero-byte "placeholder", and nothing would notice.
   - **Fix:** a cheap guard in `replace_with_placeholder` or once at the top of `record_damage`: require `contents.length = 0` and `length(hash) = 20`, otherwise return an error. Alternatively, put the id on the variant, e.g. `DamageCheck::RecoveryCheck { empty_content_id }` or an `Option<i64>`, so `Verification` needs no dummy.

2. **`docs/design/damaged-data.md:39-40` (DESIGN-INTEGRITY-001, "Reading is unchanged"): the bullet is now partly wrong.**
   - **What:** it says "Extents, reference counts and reclaim do not look at the hash." But DESIGN-INTEGRITY-004 makes `dfs reclaim` look at the hash width.
   - **Fix:** say "the storage reclaim cascade" or "purging", or add "except the bulk purge of DESIGN-INTEGRITY-004".

3. **`docs/design/metadata-storage.md:308-320` ("Missing sanity constraints" under DESIGN-METADATA-004): stale constraint.**
   - **What:** it still shows `CHECK (length(hash) = 20)` on `chunks` and `contents`. The schema now has `IN (20, 28)`. The "Hash width" section at line 280 also has no pointer to the 28-byte case.
   - **Fix:** update the snippet and add a reference to DESIGN-INTEGRITY-001, as was done in `metadata-schema-with-contents-table.md`.

4. **`docs/design/damaged-data.md:99`: the location sentence is imprecise.**
   - **What:** it says "The placeholders and the table live in `crates/db/src/damage.rs` (`Repository::record_damage`)". `Repository::record_damage` is in `lib.rs`. `damage.rs` holds `damage::record_damage`, and the placeholder itself is `tree::replace_with_placeholder` in `tree.rs`.
   - **Fix:** name `damage::record_damage` and `tree::replace_with_placeholder`.

5. **`crates/db/src/damage.rs:6` module doc: overstated visibility.**
   - **What:** it says "`pub(crate)` only, reached exclusively through `crate::Repository`". But `DamageCheck`, `DamageAction` and `DamageEvent` are `pub` and re-exported from `lib.rs`.
   - **Fix:** say the functions are crate-private and the three types are the public vocabulary.

6. **`crates/db/src/damage.rs` (`DamageEvent::content_id` doc) and `migrations.rs` (`damage_events` comment): `content_id` can come to name a different content.**
   - **What:** the docs say the content "may be reclaimed later". Because `contents.id` is not AUTOINCREMENT, a reclaimed id can also be reused, so the recorded id can later point to unrelated content. The CLI does not show it, so the impact is low.
   - **Fix:** extend the comment ("may be reclaimed and its id reused"). Also, `content_id` is always `Some` today, so it could be a plain `i64`. That is a nit.

7. **`crates/cli/src/main.rs` (`DamageEvents` help) and `docs/manual.md:114`: wording is slightly off.**
   - **What:** "Lists every file that a check found damaged". `NoEntry` rows ("no file") are listed too.
   - **Fix:** "Lists every finding of damaged data ...". Also: an `AlreadyDeleted` or `ReplacedByPlaceholder` row shows the plain path, not the `[deleted]` path that the manual then tells the user to pass to `dfs del --purge`. One sentence in the manual on how to get from the listed path to `[deleted]` would help.

8. **Test gaps (low risk):**
   - No `record_damage` test combines several contents in one call with an entry-less content. That would exercise "NoEntry sorts last" across contents and one event per entry across contents.
   - No `record_damage` test runs in group mode (`begin_groups`), even though the plan names group mode as a reason for using `with_transaction`.

9. **Process: weak test evidence in the ledger.**
   - **What:** in `progress.md`, the "tests:" evidence for Tasks 1, 2, 3 and 6 is the doc-test summary line ("0 passed; 0 failed ... 0 filtered out"). So the ledger does not show that the targeted tests ran.
   - **Covered by:** the final full runs (706 tests on Windows, 718 on WSL).
   - **Suggestion:** record the unit-test result line next time.

The reviewer recommended: add the `empty_content_id` guard (item 1) before Plan 2b wires in the
recovery check; fix the stale docs (items 2, 3 and 4) in one small `docs:` commit; optionally add
the two missing tests (item 8), the group-mode one being the more valuable.

## Behaviors the reviewer declined to judge, with the executing agent's rulings

- **Case-only name collisions on Windows (REQ-MOUNT-010).** A placeholder gets a new, higher id,
  so a case-insensitive lookup may now resolve to it instead of a case-colliding sibling. Ruling:
  stands. This is the same tiebreak as any overwrite through `settle_file`.
- **Reclaim cost.** One recursive subtree query per qualifying id. Ruling: stands. `dfs reclaim`
  is an explicit maintenance command, and the query is bounded by the subtree size.
- **"The first finding wins" for a chunk that is already marked.** A chunk first marked by the
  verification gets no placeholder from a later recovery-check finding. Ruling: stands for this
  plan (Review Focus 3). Plan 3 has to decide how `RestoreValidity` marking and a later recovery
  check interact.
- **No warning when reading or restoring content marked damaged.** Ruling: stands.
  REQ-INTEGRITY-004 keeps such data readable and asks for no notice.
- **No damage counters in `dfs stats`.** Ruling: stands. No requirement asks for them.
- **`ChunkLocation::original_hash` slices `[..20]`.** Ruling: stands. The schema `CHECK`
  guarantees 20 or 28 bytes.
- **An older build cannot read a newer `found_by` or `action` code.** Ruling: stands. `v1` is
  edited in place before the first release.
- **DESIGN-INTEGRITY-002 stays `Status: decided`.** Ruling: correct, since no check calls
  `record_damage` yet.

## Decision

2026-12-02: the developer decided to fix all nine findings now.

## Done

2026-12-02, native Windows session (Desktop app):

- Item 1: `record_damage` checks, for the recovery check, that `empty_content_id` names a content
  of length 0 with an intact hash, before anything changes. It fails with the new
  `Error::NotTheEmptyContent`, or with `NoSuchContent` for a missing id. Commit `a65de369`.
- Items 2 to 9: commit `a26d9bc6`.
  - Item 6: `DamageEvent::content_id` is a plain `i64`, and `damage_events.content_id` is
    `NOT NULL`. The comments say that a reclaimed id can be reused.
  - Item 8: tests `one_call_records_every_content_and_sorts_an_entryless_one_last` (checked red
    without the sort) and `record_damage_in_group_mode_becomes_visible_when_the_group_ends`.
  - Items 2, 3, 4, 5 and 7: the docs, the module doc and the help text are corrected. The manual
    says how a listed file is found under `[deleted]`.
  - Item 9: a bullet in AGENTS.md "Verification Of Changes" asks for `--lib` (or `--bin dfs`) in
    the `task-done` test command.
- Full suite green on Windows (710 tests) and in WSL (722 tests, including `real_mount`).
