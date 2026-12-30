# Links In The Sources Of An Ingest

How `dfs ingest` decides which symbolic links and Windows junctions it follows (REQ-INGEST-009 in
[`../../requirements/functional/ingest.md`](../../requirements/functional/ingest.md)).

## DESIGN-INGEST-002: Links are followed, except for loops and hidden system links
Status: implemented

"Link" means a symbolic link on every system, and also a junction or a mounted volume on Windows.
A hard link is an ordinary file.

**Following is the default, without an option.** The harm of the two possible mistakes differs. A
link that is followed needlessly costs reading time, and deduplication keeps the additional space
small. A link that is left out needlessly means missing data, which is noticed only at a restore.

**Loops.** A loop enters a directory again that is already being imported. While the import is
inside a linked directory, it therefore remembers the real path of each directory that holds one of
the links followed so far. A link is not followed if its real target is one of these directories, or
the one that holds the link itself, or a directory above any of them. This needs file system calls
only for links, so a source without links costs nothing. It depends on real paths, because the same
directory has several names as soon as links are involved.

A link that is named as a source is always followed. If it leads to a directory above itself, the
loop ends when the import arrives at the link again.

**Hidden system links on Windows.** Windows creates junctions for old programs, such as
`Documents\My Music`, `Application Data` and `Local Settings`. They have both the "hidden" and the
"system" attribute, and they deny listing their content to everyone. `dfs ingest` recognizes them by
the two attributes. `mklink` sets neither. Such a link is followed only if it is named as a source,
because that is a clear intention. The likeness check of a reference (REQ-INGEST-006) leaves these
links out too, because a reference cannot contain them.

**Missing targets.** They are skipped items. On Windows, a link itself tells whether it leads to a
directory. An exclusion rule for directories therefore also works while the target is missing. Other
systems do not record this.

## Alternatives considered and rejected

- **Never following links, and only listing them.** The import of a directory whose large
  subdirectories were moved to another disk would end successfully without them.
- **Following links only with an option.** The user has to know the option before the data is
  missing.
- **Storing links as links.** This restores the tree faithfully, but the data behind a link outside
  the source is still missing. It is a separate feature (REQ-TREE-007 in
  [`../../requirements/functional/tree.md`](../../requirements/functional/tree.md)).
- **A list of the names Windows uses.** Windows may use other names in other versions, and a
  directory link of a user can have one of these names.
- **Following every link and ignoring a denied access.** A junction of Windows could then not be
  told apart from a directory of the user that cannot be read.
- **A limit for the depth.** A loop would be imported many times before it ends, and a deep
  directory without a loop would be cut off.
- **Remembering every directory that was imported, and importing it only once.** The content would
  then be missing in one of its places, depending on the order of the import.
