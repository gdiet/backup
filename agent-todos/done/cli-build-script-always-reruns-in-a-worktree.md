# `crates/cli/build.rs` re-runs on every build inside a git worktree

**Why parked**: found while running spike measurements from a worktree under `.local/` for another
session. Fixing it was outside that task.
**Size**: small (no confirmation needed, just do it)
**Opened**: 2026-12-02, by the Windows desktop session on julius
**Context**: `crates/cli/build.rs` (DESIGN-CLI-001 in `docs/design/cli-version.md`)

`build.rs` declares `cargo:rerun-if-changed=../../.git/HEAD` and `../../.git/index`. In a git
worktree, `.git` is a file that points to the real git directory, so these paths do not exist.
cargo treats a `rerun-if-changed` path that does not exist as changed, so the build script runs, and
`cli` is recompiled, on every `cargo build` in a worktree. Seen as "Compiling cli" before every
`ingest.ps1` call in `.local/spike-group-commit`.

A possible fix: ask git for the paths with `git rev-parse --git-path HEAD` and
`git rev-parse --git-path index`, and fall back to the current paths when git is not available.
Verify in a worktree that a second `cargo build` no longer recompiles `cli`, and that changing
HEAD still updates the version hash.

## Done (2026-12-02, Windows desktop session on julius)

`build.rs` now asks `git rev-parse --git-path HEAD` and `--git-path index` for the paths to watch.
In a normal checkout this yields the same `../../.git/HEAD` and `../../.git/index` as before. In a
worktree it yields the real files under `.git/worktrees/<name>/`. Without git, the script watches only
itself. Verified in a temporary worktree: before the fix, a second `cargo build -p cli` without any
change recompiled `cli`; after it, the second build did nothing. Moving HEAD still triggered a
rebuild, and `dfs --version` showed the new hash.
