# Deferred findings of the power-loss-tests final review

**Why parked**: deferred review findings. The executing agent (Claude Opus 5.5, Native execution)
classified them as deferred in the final whole-branch review of Plan 4 "power-loss tests"
(DESIGN-DURABILITY-007 levels 2 and 3, and the mount acceptance measurement). The reviewer was a
fresh Opus subagent. The findings are waiting for the developer's decision.
**Size**: small to medium (each item), but no agent acts on this file before the developer has
decided
**Opened**: 2026-12-04, by a native Windows session (Desktop app)
**Context**: commits `432ebf19..73453dc8` on `crash-recovery-requirements`;
[`../../docs/design/durable-group-commit.md`](../../docs/design/durable-group-commit.md)

The reviewer's verdict was "Ready to merge: with fixes", with no Critical finding. Its Important
finding 1 has two parts. The overclaim in the power-loss `README.md` and the missing statement in
the loop's note are fixed in the commit that adds this file. The rerun with a corrected calibration
and phase logging is listed here, because it needs a new run of the loop as root in WSL2. The Minor
findings are listed unfixed, in the reviewer's full text. The numbering is the reviewer's.

## Important finding 1, second part: a rerun of the ingest half (reviewer's text)

**Review focus items 1, 2 and 4 rest on random coverage, and there is no evidence any iteration hit
them. The ingest half of the 200-run mostly tested a finished workload.**

- **Where:** `performance/notes/2026-12-03-julius-power-loss-loop.md:30-33`,
  `performance/scripts/power-loss/README.md:177-179`, `run.sh:198-220`.
- **What is wrong:** 71 of the 100 ingest iterations lost power after the workload had finished.
  The calibration (6456 ms) is a cold first run, while the real ingest finishes in about 1.9 s.
  Only 29 ingest cuts fall in a running workload, across 4 sessions of about 0.5 s each. Hitting
  the session-start `wal_checkpoint(FULL)` (focus 4), a record rewrite or append (focus 2), or the
  store-sync→COMMIT boundary (focus 1) in 29 random cuts is unlikely. Nothing records which phase
  an iteration cut.
- **The README overclaims:** "It also covers the start and the end of a session, the WAL
  checkpoint and the overwrite record."
- **Why it matters:** the plan says items 1 to 4 are covered because "the run of Task 2 is what
  makes hitting them likely". That premise did not hold for ingest. I disagree with ruling Task 2
  #15 ("recorded in the note, not fixed now"): the fix is cheap and the evidence gap is the plan's
  main review focus.
- **Fix:**
  - (a) Calibrate on a warm second run, or redraw delays from the measured duration of finished
    iterations.
  - (b) Have `workload.sh` log timestamped session start/end, burst and unmount events next to
    `committed.txt`. Then each `results.tsv` line can say which phase was cut.
  - (c) Rerun at least the ingest half.
  - Otherwise, narrow the README and note claims to what was shown.

The review focus items, from the plan:

1. A crash between the store sync and `COMMIT`. Expected: the bytes are on the device, the rows are
   not; the recovery check finds no damage, and no file of an earlier session changes.
2. A crash while the overwrite record is rewritten or appended. Expected: the next write session
   loads the record without a replacement warning.
4. A crash during the WAL checkpoint at session start. Expected: the repository opens, and the
   recovery check runs if the flag says so.

## Minor findings (reviewer's text)

**2. DESIGN-DURABILITY-005 says the flag "is durable before the session writes any data", which is
not always true.**

- **Where:** `docs/design/durable-group-commit.md` (the session-state bullets); code at
  `crates/db/src/lib.rs` `run_in_group` and `reserve_chunk_space` (around line 1223).
- **What happens:** `reserve_chunk_space` does not go through `run_in_group`. In
  `settle.rs:157-168`, reserve and `write_ranges` run before `insert_chunk` begins the first group.
  So `dfs ingest file.bin /existing-dir` (no tree change first) writes chunk bytes, possibly into
  reused freed space, before the flag commit. Directory ingests and mounts do a tree change first,
  so the loop never sees this.
- **Effect:** the protection is the same as for a crash before any write. Nothing of the session
  is referenced, and the record announcement was synced. Only the stated invariant is wrong.
- **Fix:** reword to "before the session commits any change", or set the flag on the first
  reservation too.

**3. A kept failed image is the post-check state, and its pre-check metadata copy is overwritten.**

- **Where:** `power-loss/check.sh:23-27`, `run.sh:182-190`.
- **What happens:** `finish_image` keeps the image after `check.sh` has run on it. By then
  `recovery-check` may have marked damage and made placeholders, and a follow-up ingest has written
  `/check`. `meta-before` is in `$st/work`, which the next iteration's check deletes.
- **Fix:** on failure, move `$st/work/meta-before` to `logs/iteration-<n>.meta-before`, or check a
  copy of the image.

**4. The mount-latency measurement has no demonstrated positive control.**

- **Where:** `notes/2026-12-03-julius-mount-latency-during-sync.md:31-46`.
- **What happens:** the control build (`9ce5b2e6`) also stayed under 15 ms. Plan Task 3 Step 2
  asked the note to say explicitly that the measurement then covers only the uncontended case.
  Line 67 only hints at it ("without a contended settle job").
- **Questionable claim:** line 46 says the control build's "store sync still runs under the lock".
  At `9ce5b2e6`, `end_group` already documents that the lock is not held during `sync` (lib.rs:733
  at that commit). Only the announcement and high-water handling differed.
- **Fix:** correct or remove that sentence, and state the scope as the plan asked.

**5. The power-loss note does not record the loop's own `NORMAL` finding.**

- **Where:** `notes/2026-12-03-julius-power-loss-loop.md`.
- **What is missing:** the RED of 3/6 with `synchronous = NORMAL`. It is the only evidence that
  check 6 is sensitive, and today it lives only in the ledger.
- **Fix:** add it next to the negative control.

**6. The device-suitability rule says losing the last confirmed write is "all that dfs relies on",
which is stronger than DESIGN-DURABILITY-001.**

- **Where:** `unplug/README.md:71-74`, `notes/2026-12-04-julius-unplug-test.md:89`.
- **What is wrong:** DESIGN-DURABILITY-001 says a commit "is durable when it returns". Losing the
  last confirmed write keeps the repository consistent, like a power loss a moment earlier. But it
  can lose a group that was reported as committed.
- **Fix:** say "dfs's consistency relies on no more than that".

**7. `unplug/README.md:7` claims coverage of "NTFS or exFAT".** Both devices were NTFS. Drop exFAT
or mark it untested.

**8. `check.sh:55-57,73` accepts empty `/b` files for ingest too.** The justification ("a mount
commits a new file before its content") applies only to the mount. Check 6 still catches committed
files, so this is low impact. Consider passing the workload mode and allowing empty files only for
`mount`.

**9. `run.sh:14` is 123 columns wide.** It is the only new line over 100 outside links and tables.

## The developer's decision

2026-12-04: fix the Minor findings now, and park the rerun as a task of its own.

## What was done

- The rerun of Important finding 1 is parked in
  [`../power-loss-loop-phase-coverage.md`](../power-loss-loop-phase-coverage.md), together with a
  negative control for the mount workload.
- Minor 2: DESIGN-DURABILITY-005 and the code comments say that the flag is durable before the
  session commits any change, and that a session can write chunk bytes before that.
- Minor 3: `run.sh` keeps the metadata as the power loss left it as `failed-<n>.meta-before`, next
  to the kept image, and says that the image holds the state after the check. Not run: the change
  needs a failing iteration of the loop. shellcheck is clean.
- Minor 4: the mount-latency note drops the wrong sentence about the control build and states that
  the measurement covers only the case without contention.
- Minor 5: the power-loss note records the control with `synchronous = NORMAL`.
- Minor 6: the unplug `README.md`, the unplug note and DESIGN-DURABILITY-007 say that the
  consistency of a repository relies on no more than that, and that the last committed group can
  be lost.
- Minor 7: the unplug `README.md` says that exFAT was not tested.
- Minor 8: `check.sh` takes the workload as a third argument and accepts an empty file in `/b` only
  after a mount. The unplug `start.sh` records the workload for the unplug `check.sh`. A throwaway
  test with a repository that holds an empty `/b` file failed before the change (the ingest was
  accepted) and passed after it (rejected after an ingest, accepted after a mount).
- Minor 9: the overlong header line of `run.sh` is wrapped.

The points the reviewer set aside are recorded in the ledger rulings of the plan. Two of them are
parked as tasks: the mount negative control in the rerun above, and the measurements on further
real devices under Windows in
[`../real-device-gaps-on-windows.md`](../real-device-gaps-on-windows.md).
