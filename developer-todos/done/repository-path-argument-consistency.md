# Decide how commands take the repository path

**Noted**: 2026-10-05, while reading `docs/manual.md`.
**Size**: small to medium - the decision is the developer's, the change itself is mechanical.
**Context**: REQ-CLI-005 and REQ-CLI-006 in `requirements/functional/cli-commands.md`;
`crates/cli/src/main.rs`; `docker/samba-mount/entrypoint.sh` (calls `dfs create-repo "$REPO"`).

Found: `dfs create-repo` and `dfs unlock` take the repository path as a positional `[PATH]`. Every
other command takes `--repository <path>`. `dfs migrate-scala-repo` requires `--repository` and has
no default.

Options to decide between:

1. Keep it. A positional path suits `create-repo` (the thing being created) and `unlock`. Document
   the rule in the manual, which it already does.
2. Use `--repository` everywhere, including `create-repo` and `unlock`. One rule for every
   command. A breaking change of the command line, acceptable while the tool is alpha. Callers to
   update: the Docker entrypoint, scripts, documentation.
3. Accept both forms for `create-repo` and `unlock`. Compatible, but two ways to say the same thing
   (compare REQ-OPERABILITY-007).

Recommendation of the session that found it: option 2, because "every command takes
`--repository`" is the easiest rule to remember.

## Decision (2026-11-29, the developer)

Option 2: every command takes `--repository <path>`, including `create-repo` and `unlock`. The
positional `[PATH]` goes away.

## Done (2026-11-29)

`create-repo` and `unlock` take `--repository <path>`, and a positional path is refused. Updated the
Docker entrypoint, the performance scripts, the integration test, the manual, `README.md`,
DESIGN-MAINTENANCE-003 and REQ-CLI-006. Historical measurement records under `performance/` keep
the command lines they were run with.
