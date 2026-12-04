# Show which phases the power-loss loop hits

**Why parked**: came up in the final review of Plan 4 "power-loss tests". It needs a new run of the
loop in WSL2 as root, which takes about an hour and about 3 GB in `.local/power-loss`. The
developer wants it done soon, as a task of its own.
**Size**: medium (confirm with the developer first). It needs no interaction during the run. The
developer allowed root through `wsl.exe -d Debian -u root` for the power-loss scripts.
**Opened**: 2026-12-04, by a native Windows session (Desktop app)
**Context**: [`../performance/scripts/power-loss/README.md`](../performance/scripts/power-loss/README.md),
[`../performance/notes/2026-12-03-julius-power-loss-loop.md`](../performance/notes/2026-12-03-julius-power-loss-loop.md),
DESIGN-DURABILITY-007 level 2 in
[`../docs/design/durable-group-commit.md`](../docs/design/durable-group-commit.md);
the review finding is in
[`done/power-loss-tests-review-deferred-findings.md`](done/power-loss-tests-review-deferred-findings.md)

## The problem

The recorded run of 200 iterations passed, but it gives no evidence for three phases that the plan
wanted covered:

1. a power loss between the store sync and the `COMMIT` of a group;
2. a power loss while the overwrite record is rewritten or appended;
3. a power loss during the WAL checkpoint at the start of a session.

The loop does not record which phase a power loss cut. In addition, the delays of the `ingest`
workload were drawn from a calibration run of 6456 ms, while an `ingest` in the loop took about
1.9 s. 71 of 100 `ingest` iterations therefore cut a finished workload.

## What to do

1. **Calibration.** Draw the delays from the duration of a warm run: run the calibration twice and
   use the second, or measure the duration of the finished iterations and use that.
2. **Phase logging.** `workload.sh` writes timestamped events next to `committed.txt`: the start
   and the end of each session, each burst and the unmount. `run.sh` writes the phase that a power
   loss cut into `results.tsv`, in a new column. Finer phases (the checkpoint, a record change, the
   sync-to-commit window) are only visible if dfs logs them. Check first whether `RUST_LOG` or a
   similar existing switch already gives them, before adding anything to dfs.
3. **Rerun** at least the `ingest` half, about 100 iterations, and record in the note how many
   power losses hit each phase, and that all of them pass.
4. **Negative control for the mount workload.** The review accepted that the plan asked only for
   `ingest`, but the mount uses the same group commit. Run `no-store-sync.patch` with
   `--workload mount` too, about 50 iterations, and record the result next to the `ingest` control.

Update the power-loss `README.md` ("Which phase a power loss cut") and the note once the run shows
the coverage.
