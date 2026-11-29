# `stack_size_wins_over_the_default_and_rust_min_stack` fails on Linux in a full test run

**Why parked**: found while verifying DESIGN-STORE-008 (store `sync()`) on WSL2. It also fails on
the unchanged baseline, so it is outside that task's scope.
**Size**: medium/large (confirm with the user first) - the fix needs a decision on what the test
should assert.
**Opened**: 2026-11-29, by the Windows desktop session on julius, verifying through WSL2 Debian.
**Context**: `crates/cli/src/ram_budget.rs`, test `stack_size_wins_over_the_default_and_rust_min_stack`
and its Linux `actual_stack_size_bytes` (`pthread_getattr_np`).

On WSL2 Debian, at commit `4cb4f789`, `cargo test -p cli` fails this test in 3 of 3 runs:
`left: 8388608, right: 3670016`. The thread requested 3.5 MiB and reports 8 MiB. Run alone
(`cargo test -p cli ram_budget::tests::stack_size`), it passes every time. On Windows it passes in
the full run.

Likely cause, not yet confirmed: glibc keeps the stacks of finished threads in a cache, and a new
thread reuses a cached stack that is larger than requested, as long as it is less than about four
times the requested size. Other tests in the same process spawn threads with 8 MiB stacks, so the
3.5 MiB request gets one of those. The requested size then is still a lower bound, but not the exact
size.

To decide: whether the test should assert `actual >= requested` on Linux, or run in a separate
process, or whether the stack-reservation accounting in `ram_budget` must account for reused
larger stacks.

## Decision (2026-11-29, the developer)

After a quick probe confirms the glibc stack-cache cause, the test measures in a separate child
process, where no cached stack exists, and keeps the exact assertion.

## Done (2026-11-29, Windows desktop session on julius, verified through WSL2 Debian)

A probe confirmed the cause: after a thread with an 8 MiB stack ended, a new thread that requested
3.5 MiB got that cached 8 MiB stack. The test now re-runs itself in a fresh child process that runs
only this test, and keeps the exact assertion. It passed in three full `cargo test -p cli` runs on
WSL2 that failed before, and on Windows. A deliberately wrong assertion in the child makes the test
fail, so the child's result does reach the parent. The `ram_budget` accounting needs no change: a
reused larger stack is memory that is already reserved, not additional memory.
