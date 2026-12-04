# Make the error output after a lost storage device clearer

**Why parked**: found during the unplug test of DESIGN-DURABILITY-007 level 3, see
[`../performance/notes/2026-12-04-julius-unplug-test.md`](../performance/notes/2026-12-04-julius-unplug-test.md).
None of the points affects the data, so they did not belong in that test.
**Size**: medium/large (confirm with the user first)
**Opened**: 2026-12-04, by the Windows desktop session on julius
**Context**: the outputs of every run are in `.local/unplug/results/` on julius, until they are
deleted.

When the storage device of a repository disappears during `dfs ingest` or a read-write
`dfs mount` on Windows, the output has four weaknesses:

1. **The device error is attributed to the source file.** An ingest reports, for example,
   `error: C:/.../src/b/d2/e1\f430: Das Gerät ist nicht bereit. (os error 21)`, or
   `Zugriff verweigert (os error 5)`. The path is the source file on the internal disk. The error
   came from writing its data to the repository's device. A user reads it as a problem of the
   source file. The message should name the repository's device, or say that writing to the
   repository failed.
2. **The list of files that were not imported shows internal entry ids.** After the device is
   gone, the list reads `<entry 64>/d2/e0/f102` instead of `/b/d2/e0/f102`. The path of `/b` was
   committed earlier, and reading its name needs the database on the lost device. The names of
   the committed ancestors could be known in memory before the failure, for example from the
   name cache of the session.
3. **An error without context.** An ingest prints `error: Das System kann den angegebenen Pfad
   nicht finden. (os error 3)` with neither the path nor the operation that failed.
4. **The mount points to a log on the lost device.** It reports `60 changed entries are lost, see
   I:/dfs-unplug-repo\meta\write-failures.log`. After the device is back, that file is empty,
   because it could not be written. The lost entries are then recorded nowhere. They could also go
   to the standard error output, or to a log on the internal disk.
