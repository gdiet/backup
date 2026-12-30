# Ingest

Ingest covers directed, one-shot import of external filesystem content into the repository —
explicit source paths copied to a target path, as a discrete operation. This is distinct from
writing into the repository through a mounted view (see REQ-MOUNT-003 in
[`mount.md`](mount.md)), where the repository behaves like an ordinary filesystem for ongoing,
ad-hoc reads and writes rather than a bulk copy step.

### REQ-INGEST-001: Store files and directories into the repository
Status: agreed
Importance: must

One or more files/directories from the real filesystem can be copied into the repository, with
their content deduplicated along the way.

Rationale: bringing content in from the real filesystem is what gives every other operation —
restoring, browsing, checking, mounting — something to work with.

### REQ-INGEST-002: Per-directory exclusion rules
Status: agreed
Importance: should

A source directory can declare files and subdirectories to exclude from being stored, via a
`.backupignore` rule file placed in that directory. Each non-empty, non-comment (`#`-prefixed) line
is one rule, matched against entries directly inside that directory.

A rule can span multiple `/`-separated segments (e.g. `log/*.log`). Each segment but the last names
a subdirectory to descend into first, so the remaining segments apply only inside it rather than
everywhere. A segment supports `*` (any run of characters) and `?` (exactly one character) as
wildcards, matched case-sensitively, the same as storage itself (REQ-MOUNT-010); a literal `.` is
not itself a wildcard. The last segment matches an entry by name: without a trailing `/`, a file or
a directory of that name; with a trailing `/`, a directory only. Matching a directory this way
excludes it and everything beneath it outright, without descending into it at all.

A completely empty `.backupignore` file excludes the directory that holds it, and everything
beneath it, in its entirety - without needing a rule inside it for that.

Rationale: not everything under a source tree is worth backing up (caches, temp files, logs), and
that decision is naturally scoped to the directory it applies to rather than a single
repository-wide configuration. Matching a bare name against both files and directories follows the
same convention `.gitignore` already uses, familiar to most callers who would write these rules. A
trailing `/` then narrows an existing match to directories only, rather than being the only way to
match a directory at all. An empty rule file as a whole-directory shorthand avoids writing an
otherwise-redundant single wildcard rule for the common case of excluding an entire subtree
outright.

### REQ-INGEST-003: Accelerated re-ingest via reference
Status: agreed
Importance: should

An earlier backup of largely-the-same source tree can be supplied as a reference; a source file
matching a same-named, same-size, same-modified-time file under the reference is linked to that
existing content without re-reading, chunking, or hashing it.

Rationale: even with perfect deduplication, an unchanged file still costs a full read on every
backup run just to discover that it deduplicates — for the common case of a mostly-unchanged tree
backed up repeatedly (e.g. nightly), skipping that discovery cost entirely is a large, practical
speed difference.

### REQ-INGEST-005: Preserved timestamps
Status: agreed
Importance: must

A stored file's or directory's modification time reflects the source's own modification time at
the moment it was read, not when the import ran.

Rationale: REQ-INGEST-003's unchanged-file detection depends on comparing against real source
modification times; and a directory populated by import would otherwise end up showing only "when
the import happened" (REQ-TREE-005 in [`tree.md`](tree.md)), silently losing the source's own
history the moment it is imported.

### REQ-INGEST-004: Resilience to per-item failures
Status: agreed
Importance: must

A source file or directory that cannot be read (a permission error, something that disappears
mid-run) is logged as a warning and skipped; the rest of the run completes rather than aborting. A
caller (script or tool) can tell the three possible outcomes of a run apart afterward - complete
success, success with some items skipped as warnings, or abort on an error - without having to
parse log output to do so.

A link that leads to nothing is such an item as well. A link that is left out on purpose is not
(REQ-INGEST-009).

The distinction is which side fails. A *source*-read failure - the file being backed up cannot be
read - is exactly the per-item, skip-and-continue case above. A *backend* failure - writing
already-read content into the repository fails (the store write itself, not the source read) - is
not: it triggers the third outcome instead, an immediate, controlled abort of the whole run, not a
per-item skip.

Rationale: a single unreadable file (a locked file, a permissions edge case) should not be able to
prevent backing up everything else that is readable, but a caller automating ingest still needs a
reliable way to notice that some items were silently skipped, not just a human reading the log. A
backend failure gets the opposite treatment because it is not expected to be specific to the one
item being processed when it was discovered - continuing to feed more items into a repository that
just failed to accept a write risks repeating, not containing, the same failure.

### REQ-INGEST-006: Reference validated against sources before use
Status: agreed
Importance: should

When a reference (REQ-INGEST-003) is supplied, its own contents are compared against the ingest
sources' own contents before the reference is trusted for accelerated matching. The comparison
covers each side's top-level entries, plus - for any directory present by name on both sides -
that directory's own immediate children one level deeper. A file and a directory sharing the same
name count as distinct entries, so one is never mistaken for the other. The run aborts instead of
silently proceeding if the larger of the two sides' entry counts exceeds the number of entries the
two sides actually share, times 1.6, plus 1 - roughly, fewer than about five in eight entries
corresponding. An explicit override lets a caller force the reference through regardless of this
check.

Rationale: REQ-INGEST-003's whole benefit disappears silently if the supplied reference does not
actually correspond to what is being backed up. Every source file then simply falls back to a full
read, one at a time, with no signal that anything is wrong until the run is noticed to have taken
far longer than expected. Catching a plainly mismatched reference immediately turns a silent
performance regression into an actionable error at the point a caller can still do something about
it. Comparing one level into a shared subdirectory, not just the top level, catches a reference
that only happens to share its top-level names but diverges immediately beneath them - a bare
top-level comparison alone would miss that case entirely.

### REQ-INGEST-007: Templated target paths for repeated runs
Status: agreed
Importance: could

A target path passed to ingest can contain a placeholder resolved against the current date/time at
run start (e.g. a `[yyyy-MM-dd]`-style segment), so a scheduled or repeated run writes into a fresh,
self-naming location each time without the caller precomputing and passing a fully-resolved path
itself.

Independently, each path segment can be marked with one of three existence requirements: required
to already exist (the default), created on demand if missing and otherwise reused as-is, or
required to be freshly created, failing if the segment already exists. Marking a segment with
either creatable form also makes every segment below it creatable by default, so a caller need not
mark each level of a multi-segment templated path (e.g. year/month/day) individually.

Rationale: a caller automating repeated ingest runs (a nightly backup script, in particular)
otherwise has to compute the same timestamped-path and existence-checking logic itself before every
call. Folding it into the target-path syntax removes a whole category of scripting boilerplate. The
default, required-to-exist behavior catches a typo'd or unexpectedly absent parent outright, instead
of silently growing a deep, unintended directory tree. Required-to-be-freshly-created catches the
opposite mistake: silently reusing an already-existing target directory when a run was actually
meant to land in a new one, e.g. after an unexpected re-run or a placeholder that resolved
unexpectedly. Letting a marked segment's creatability carry down to the segments below it avoids
having to mark every level of a multi-segment templated path individually.

### REQ-INGEST-008: Wildcards in source paths on Windows
Status: agreed
Importance: should

On Windows, the last segment of a source path can contain the wildcards `*` (any run of characters)
and `?` (exactly one character). The path then stands for every matching file and directory, as if
each had been named on its own. Upper and lower case do not matter, and a literal `.` is not itself
a wildcard. A path that matches nothing, or that has a wildcard in an earlier segment, is a skipped
item in the sense of REQ-INGEST-004. A link that was found through a wildcard counts as found inside
a source (REQ-INGEST-009).

On other systems, a source path is taken literally.

Rationale: the shells of Linux resolve wildcards before a program sees them, and `*` and `?` are
ordinary characters of a file name there. The shells of Windows leave this to the program, and no
file name on Windows can contain these characters. File names on Windows are not case-sensitive, so
a user expects `*.jpg` to match `PHOTO.JPG` as well.

### REQ-INGEST-009: Links in the sources are followed
Status: agreed
Importance: must

A symbolic link or a Windows junction is imported as the file or directory it leads to, under the
name of the link. This applies to a link inside a source as well as to one that is named as a
source. A restore creates an ordinary file or directory in its place. If the target does not exist
or cannot be read, the link is a skipped item in the sense of REQ-INGEST-004, and the warning names
the target.

Two kinds of links inside a source are not followed. The run lists them with the reason, and they
do not count as skipped items:

- A link to a directory that contains the link itself, also by way of other links.
- On Windows, a link that has both the "hidden" and the "system" attribute.

An exclusion rule that matches directories only (REQ-INGEST-002) also matches a link to a directory.
On systems other than Windows, this requires that the target exists.

Content that is reachable on several ways is stored under each of them.

Rationale: a user who moves a large directory to another disk and leaves a link in its place still
sees it as a part of the original directory. A backup without it would lack data that the user
believes to be safe. A missing target usually means that the other disk is not connected, so the
backup is incomplete, and a script has to notice that.

Following a link to a directory that contains it would never end.

Windows creates hidden system junctions in user profiles, such as `Documents\My Music`, to
redirect old programs to the present location of a directory. Windows denies listing their content.
If they were followed, every backup of such a profile would report skipped items, and the caller could no
longer notice a file that was really unreadable. A backup of the whole profile contains the
directories they lead to. A link that a user creates does not have these attributes.

### REQ-INGEST-010: Wildcards in the reference path
Status: agreed
Importance: should

Each segment of the reference path (REQ-INGEST-003) can contain the wildcards `*` (any run of
characters) and `?` (exactly one character). They match directories, by the same rules for upper and
lower case as any other repository path. Of all directories that match the whole path, the last one
in alphabetical order is the reference, compared segment by segment. Directories without any content
do not count. A segment that is the exact name of a directory stands for that directory only.

The run reports which directory it used. A path that matches nothing ends the run with an error. The
reference is determined before the run creates any part of the target path, so it is never the new
target itself.

Rationale: a repeated backup writes to a new directory each time (REQ-INGEST-007). The latest
earlier one is the best reference, and its name changes with every run. With names that begin with
the date, such as `2026-12-30`, the last one in alphabetical order is the latest one. Without
wildcards, every script would have to find that name itself. A run that failed at once can leave an
empty directory behind. If it counted, it would be the reference of the next run, and that run would
fail as well.
