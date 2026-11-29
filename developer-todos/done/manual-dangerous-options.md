# Document the other potentially dangerous options in the manual

**Noted**: 2026-10-05, while planning REQ-MOUNT-005 (`dfs mount --best-effort`) and the new
`docs/manual.md`.
**Size**: small to medium - one manual section, plus one-line consequence statements in the clap
help of each option.
**Context**: `docs/manual.md` (to be created with REQ-MOUNT-005's work, which documents
`--best-effort` first); `developer-todos/cli-quickstart-help-text.md`.

The developer's own request: the manual gets a "Potentially dangerous options" section. The first
entry is `--best-effort` (`dfs mount` and `dfs restore`). Document the other options that can
destroy or corrupt data in the same section:

- `--assume-read-only-medium` (`mount`, `restore`, others): undefined behavior and possible
  corruption if the repository is modified by another process.
- `--purge` (`mount`): permanently purges entries.
- `dfs reclaim` with its default `--min-age-days 0`: purges every soft-deleted entry at once, the
  manual's "Reclaim space" section already says so.
- `--force-reference` (`ingest`): skips the likeness check of the reference.
- Any further option found while going through `dfs <command> --help` for every command.

Each clap help text keeps a one-line statement of the consequence. The manual explains the details.

## Decisions (2026-11-29, the developer)

- **Criterion:** an option is potentially dangerous when it can damage or remove data unnoticed or
  irreversibly, beyond what the name of the command or the option already announces. The
  requirement states this criterion, so later options can be classified by it.
- **The set:** `--best-effort` (`mount`, `restore`), `--assume-read-only-medium` (every command that
  has it), `mount --purge`, and `ingest --force-reference`. Not dangerous by the criterion:
  `del --purge` (the removal is exactly what was asked for), `restore --overwrite` (the name states
  the consequence, and only destination files are affected), and `migrate-scala-repo
  --tolerate-missing-data` (it warns per affected file, and the marked chunks keep the gap
  visible). `reclaim`'s default `--min-age-days 0` is documented in the manual, without a warning,
  because a default never warns.
- **What the classification does:** a manual entry under "Potentially dangerous options", a
  one-line consequence in the option's `--help` text, and a one-line warning on stderr at start
  when the option is given explicitly. No confirmation prompt, no refusal, no switch to silence it.
- **Pointer:** the warning line ends with a pointer to the manual, which ships with every download
  (DESIGN-CLI-008), e.g. `(see "Potentially dangerous options" in the manual)`. The shared helper
  `crate::dangerous_option::warn` adds it, so the wording is the same everywhere.

## Done (2026-11-29)

The manual's "Potentially dangerous options" section now covers `--assume-read-only-medium`,
`dfs mount --purge`, `dfs ingest --force-reference`, and a note on `dfs reclaim`'s default. The
`--help` texts of `--force-reference` and `--purge` state their consequence. The `--purge` help text
said that purging works from either view, while only `[purge-deleted]` allows it; it is corrected.
