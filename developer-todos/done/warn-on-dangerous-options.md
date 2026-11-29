# Print a short warning at start when a potentially dangerous option is given

**Noted**: 2026-10-05, while planning REQ-MOUNT-005 (`dfs mount --best-effort`).
**Size**: medium - a cross-cutting behavior, so it needs a requirement first, then a design entry
if the mechanism is non-trivial. Confirm with the developer before starting.
**Context**: `developer-todos/manual-dangerous-options.md`; REQ-OPERABILITY-007 and
REQ-OPERABILITY-004 in `requirements/non-functional/operability.md` are the nearest existing
requirements.

The developer's own idea: when an option that is potentially dangerous is explicitly given, the
command prints one line to the console at start, along the lines of "option XY is potentially
dangerous", with a pointer to where it is explained. The point is that an explicit opt-in is a
deliberate decision, and the warning confirms that the consequence was understood.

Open points to settle:

- The set of options that count as dangerous (see `developer-todos/manual-dangerous-options.md`).
- One shared helper, so that the wording and the output stream (stderr) are the same everywhere.
- Only for an explicitly given option, never for a default.
- The pointer cannot say "read the manual" before the manual exists and ships with the download
  (the planned DESIGN-CLI-008, see `docs/manual.md` once created).
- Whether scripts need a way to silence it. Probably not, if it stays a single stderr line.

`--best-effort` is the first user, implemented with REQ-MOUNT-005. The shared helper is
`crate::dangerous_option::warn` in `crates/cli/src/dangerous_option.rs`. Each command builds its own
consequence text.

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

REQ-OPERABILITY-009 records the criterion, the set, and the behavior. The warning line ends with the
pointer to the manual. `--assume-read-only-medium` warns in `dangerous_option::open_read_only`, once
the repository opened with the option in effect, so an unnecessary option is refused without a
warning. `dfs mount` warns for `--purge` and `--best-effort` after its own checks of the option
combination. `dfs ingest` warns for `--force-reference`. Tested through the real binary in
`crates/cli/tests/dangerous_option_warnings.rs`, the read-only-medium case on Unix only.
