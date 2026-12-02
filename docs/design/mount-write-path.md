# Mount Write-Path Scheduling

How the mount write path (REQ-MOUNT-003's real content writes in
[`../../requirements/functional/mount.md`](../../requirements/functional/mount.md) -
`create`/`write`/`truncate`/`unlink`) schedules its work.

## DESIGN-MOUNT-006: Separate dispatch pool from chunking/storage-write pool; non-blocking `release()`
Status: implemented (crates/cli/src/settle_pool.rs, crates/cli/src/dedup_fs.rs)

Three areas have genuinely different scheduling needs: the FUSE/WinFSP dispatch callbacks
themselves (I/O-dispatch-latency-bound, thread count owned by libfuse/WinFSP, not this project);
CDC chunking and hashing (CPU-bound, ideally sized to CPU core count); and writing the result into
`store` (this project's own I/O, different characteristics again). The dispatch pool stays separate
from the other two, so slow chunking/hashing never ties up the limited pool libfuse/WinFSP manages
for every other concurrent mount request. Chunking/hashing and the storage write share one pool to
start; splitting them into two of their own is secondary, revisited only if a measured reason
emerges.

`release()` does not block until that pool finishes before returning. Backing up many
moderate-size files one after another is typically CPU-bound and sequential at the client (close
one file, then open the next) - a blocking `release()` would prevent files from ever actually
processing in parallel, however many workers the pool has, collapsing exactly the throughput a
separate pool exists to provide. A non-blocking `release()` (handing work off and returning
immediately, blocking only as ordinary backpressure once the pool's own queue is full) keeps that
overlap instead. This is the mechanism REQ-PERFORMANCE-006 in
[`../../requirements/non-functional/performance.md`](../../requirements/non-functional/performance.md)
describes: chunking and hashing happen once a file is closed, not while it is being written. So the
next file's data can already be arriving from the client while the previous file's chunking/hashing
is still running - sequential from the client's point of view, pipelined underneath. The same
non-blocking handoff is also what lets multiple concurrent write streams reach REQ-PERFORMANCE-002's
cross-stream parallelism, regardless of which write path (this mount, or a future directed import)
the streams arrive through.

Backpressure once the shared pool falls behind is not an abrupt block/no-block threshold: `write()`
(already a synchronous FUSE call, unlike the deliberately non-blocking `release()` above) adds a
small delay that scales smoothly with how far behind the pipeline already is, rather than admitting
work at full speed until some fixed limit is hit and then stopping outright. The concrete signal
this delay scales with - and why it does not need its own separate backlog metric - is
DESIGN-MOUNT-010 below.

### The delay formula (`crates/cli/src/backpressure.rs`)

The delay grows linearly with `bytesInPersistQueue` - the total bytes across every closed
(`release()`d), not-yet-persisted generation in the session, whether that content is
currently resident in memory or has spilled to disk (DESIGN-MOUNT-010 below) - and, deliberately,
with the size of the `write()` call it is being added to:

```
storeDelayMillis = max(0, bytesInPersistQueue - freeZoneBytes) * writeLength / SLOPE_DIVISOR
```

with defaults `freeZoneBytes = 1_000_000_000` (1 GB) and `SLOPE_DIVISOR = 180_000_000_000`, both
CLI-configurable. Two anchor points fix these constants: no delay at all while the backlog stays at
or below 1 GB (the `max(0, ...)` clamp is load-bearing, not merely defensive - without it, a
below-`freeZoneBytes` backlog makes the subtraction go negative and, carried into an unsigned
multiplication, either panics or wraps to a spurious large delay instead of correctly adding none);
500 ms added to a 10 kB write once the backlog reaches 10 GB. Solving `500ms = (10_000_000_000 -
1_000_000_000) * 10_000 / SLOPE_DIVISOR` for `SLOPE_DIVISOR` gives `180_000_000_000`. Scaling by
call size keeps the delay's effective throttle - bytes of `write()` payload allowed through per
second, above the free zone - independent of whatever write granularity the calling tool happens to
use, rather than punishing a tool that flushes in small chunks far harder than one moving the same
total bytes in large ones purely because it makes more, smaller calls. This was verified as a real
effect, not a theoretical one: a calibration mount session on WSL2/Linux driving a real libfuse3
mount observed ~8 KiB as a typical `write()` length from ordinary buffered client I/O
(`std::io::BufWriter`'s default capacity).

Unlike an earlier version of this formula, there is deliberately no upper cap: the tool's default
settings are sized for files up to roughly 5 GB - a single 5 GB file's initial persist of a 10 kB
chunk adds ~222 ms, growing only as more backlog accumulates - so an operator working within that
range experiences an increasingly graceful slowdown rather than a hard "persist pause", with no need
for the delay to plateau. Because chunking/hashing/persisting runs on a thread pool separate from
the FUSE/WinFSP dispatch threads `write()` delays (this section's own pool split, above), an
unbounded delay on a dispatch thread does not, by itself, stop that pool from continuing to drain
the backlog. Thread-starvation scenarios specific to this design remain worth watching for
empirically (see "Open question: FUSE/WinFSP dispatch-thread starvation" below) rather than ruled
out by construction.

`bytesInPersistQueue` is incremented when a generation is handed off to the pool at `release()` -
the same scoping DESIGN-MOUNT-010 already uses for its own backlog tracking, only closed generations
count, never a file still being actively written through an open handle (see "Alternative
considered and rejected: backpressure over all spilled bytes, including a still-open write" further
below) - and decremented as soon as each chunk within it finishes processing (persisted, or found
already deduplicated) inside `Settler::complete_chunk`, not only once the whole generation's last
chunk completes: a large file's contribution to the backlog shrinks incrementally as it is worked
through, rather than dropping to zero in one step at the very end.

### Open question: FUSE/WinFSP dispatch-thread starvation

Not yet investigated empirically: whether an unbounded `write()` delay under a severe, sustained
backlog can starve the FUSE/WinFSP dispatch pool badly enough to matter in practice - e.g. every
dispatch thread blocked in its own delay long enough that the pool cannot service unrelated,
unaffected requests promptly. Revisit with a targeted test - deliberately extreme settings, not the
defaults above - if this ever becomes a live concern; no such test exists yet.

How a failure discovered only during this background processing - after `release()` has already
returned success - gets surfaced is DESIGN-MOUNT-009 below; a queryable or mount-browsable form of
that same record beyond its first version's plain log file is left open, see
[`../../requirements/open-questions.md`](../../requirements/open-questions.md)'s "Queryable/
mount-browsable surfacing of background write failures". How REQ-MAINTENANCE-004's single-writer
scope relates to a background job outliving the FUSE call that started it turned out not to need an
answer at this level at all - see DESIGN-MOUNT-008 below.

## DESIGN-MOUNT-007: Same-session reads see a file's not-yet-persisted state
Status: implemented (crates/cli/src/pending_files.rs, crates/cli/src/dedup_fs.rs)

Within the same mount session, any read of a file whose content has been written but not yet
committed sees that content - not only a second read handle already open while the write
is happening, but also a handle opened fresh after `release()`, for as long as the corresponding
background chunking/hashing/storage-write/`chunk_extents`-commit job (DESIGN-MOUNT-006) has not yet
finished. This is ordinary POSIX same-process read-after-write behavior, the same immediacy
buffered I/O on a real filesystem already gives two file descriptors on the same host, extended to
cover the whole window a background persist job can still be in flight, not only the moment the
client is actively writing. REQ-TREE-006 in
[`../../requirements/functional/tree.md`](../../requirements/functional/tree.md) already leaves
the same-session case to the mount's own implementation ("either is acceptable"); this picks the
more permissive end of that range for the whole window, not just the actively-writing part of it.

Committed, in this document, means recorded through the session's database connection. Every
later call of the session sees such a change. It becomes durable when its group ends
(DESIGN-DURABILITY-002 in [`durable-group-commit.md`](durable-group-commit.md)).

Keeping this correct means the mount looks up a file's not-yet-persisted state by file identity,
not by open handle - a fresh `open()` on a file with a background job still running for it needs to
find the same pending state a handle that stayed open throughout would have seen, falling back to
the committed state (`chunk_extents` via `db`, bytes via `store`) only once nothing is
still pending for that file. DESIGN-MOUNT-010 below settles the concrete write cache this state
lives in - here, only its externally visible behavior matters, not how it is implemented.

Deliberately scoped to *this* mount session only - a completely separate process (a second `dfs
mount`, a `dfs query` run concurrently) does not get this same-process visibility; REQ-TREE-006's
cross-process guarantee (visible to a different process only once complete) applies there
unchanged. This scoping is also what avoids a crash-consistency problem the cross-process case
would otherwise have: the writer and any same-session reader share one process, so if that process
crashes, all of them go away together - no reader survives to have observed content that, once the
repository recovers, behaves as though it had never been written. A reader in a genuinely separate
process could outlive exactly that crash, which is why it does not get the same treatment here.

## DESIGN-MOUNT-008: A read-write mount holds the single-writer slot for its whole session
Status: implemented (crates/cli/src/mount.rs)

REQ-MAINTENANCE-004's "only one mutating operation runs against a repository at a time" is scoped,
for a read-write mount, to the mount's entire session - from the moment it starts with write access
until it unmounts and flushes - not to any individual FUSE call or any individual background
chunking/storage-write job. As long as a read-write mount process is running, no other
repository-mutating operation (another read-write mount, a directed import, reclaim, compaction,
...) can start; a second one is refused (or waits, per REQ-MAINTENANCE-006 in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md)),
same as REQ-MAINTENANCE-004 already says for any other pair of mutating operations.

This is simpler than tracking DESIGN-MOUNT-006's background job pool's own queue/in-flight state
for concurrency-control purposes: the read-write mount session itself already holds the single-writer
slot for as long as it exists, so a reclaim/compaction request cannot race a background chunking job
that outlived the FUSE call that spawned it (the concern DESIGN-MOUNT-006's non-blocking `release()`
raised) - it stays refused (or waiting) for the whole time the mount is up, regardless of whether
any specific write is actually active at that instant.

## DESIGN-MOUNT-009: Background write failures are logged to a file in `meta/`; a `crates/store` I/O failure degrades the mount to read-only
Status: implemented (crates/cli/src/failure_log.rs, crates/cli/src/dedup_fs.rs, crates/cli/src/settle_pool.rs)

A background chunking/hashing/storage-write job (DESIGN-MOUNT-006) can fail after `release()` has
already returned success, with no FUSE call left to report it through. The first version of this
mechanism is a plain, append-only log file inside `meta/` (alongside the metadata database, per
DESIGN-REPOSITORY-001 in [`repository-layout.md`](repository-layout.md)), not a queryable database
table and not a dedicated mount-browsable path -
those give a caller a structured way to notice and enumerate failures without reading a log file,
which is real value but not needed for a first version; both are natural later extensions of this
same mechanism, once real usage shows the plain log is not enough. Each entry records enough to act
on later without re-deriving it from surrounding context: which file the job was writing, an error
category, the underlying error message, and when it happened.

Failures are treated differently depending on whether they are systemic or isolated. A systemic
failure - the kind where the underlying cause dooms every other queued or future job just as
certainly as the one that just failed - is logged with that category; an isolated failure (this
project's own typed logic error, a bug tied to one file's content) only logs that one file's
outcome and otherwise does not affect the session - nothing else in flight is treated as suspect
just because one file's job failed.

A systemic failure's actual response then splits further, by what its underlying cause actually
means for the rest of the session - not every systemic failure is the same shape of problem:

- A `crates/store` I/O failure (storage full, the underlying volume gone) leaves the metadata
  connection - and therefore every read - unaffected; only a future write would repeat the same
  doomed cause. This immediately degrades the mount session to read-only: new write-intent opens
  fail with an actionable error instead of queuing more work behind a job that would only fail the
  same way, and any jobs already in flight run to completion or failure, landing in the same log
  either way. Recovering write access means unmounting, addressing the underlying cause, and
  mounting again - there is no automatic retry, and no attempt to tell a transient systemic blip
  (e.g. a network mount reconnecting on its own) apart from a permanent one; both are treated the
  same way and left to the operator to diagnose.
- A write session that stopped writing because a group could not be made durable
  (DESIGN-DURABILITY-006 in [`durable-group-commit.md`](durable-group-commit.md)) is the same shape
  of problem: every later change fails, and reads keep working. It degrades the session to
  read-only in the same way, with one log line and a matching stderr notice. This holds whichever
  part found the failure: the group commit thread, a background job, or a synchronous FUSE call.
- A database error not specific to one call is not that shape of problem. A poisoned connection
  mutex fails every future call through that one connection, reads included. An I/O or SQLite
  error may do the same. The read-only-degradation response above would be misleading here, since
  it implies the mount is still readable. Read-only degradation therefore does not apply to this
  case at all; instead, the first such occurrence in a session - from a
  background job or a synchronous FUSE call (`mkdir`/`rmdir`/`rename`/`unlink`/`utimens`/a path
  lookup) alike, both funnel through the same classification - gets one additional, explicit log
  line plus a matching stderr notice, so an operator with the console visible sees directly that
  the process needs restarting, without having to notice a string of otherwise-unremarkable `EIO`
  results and go looking for why. A synchronous call still returns its own ordinary `errno` for the
  one call that hit the failure - there is no better FUSE-layer response to a failure that already
  happened - and every further call, from either source, keeps returning its own `EIO`
  independently on its own merits if it fails, with nothing further logged: there is nothing to
  gate, since it is not known which further calls will fail.

`io::ErrorKind` (`StorageFull`, and I/O errors generally) from `crates/store`, and a `db::Error`
that says the write session stopped, mark a failure as one of the write-degrading kinds above. Any
other `db::Error` not specific to one call (an I/O, SQLite, or migration failure reported by
`crates/db`, or a poisoned connection mutex) marks it as the last, database-error kind. All of them
are logged with the same "systemic" category text, distinguished only by which response they
trigger.

### Alternative considered and rejected: attempting transient/permanent detection for systemic failures

Trying to tell a transient systemic condition (a brief disk-full spike, a network mount that
reconnects on its own moments later) apart from a permanent one, so that only a genuinely permanent
failure would degrade the mount, was considered and rejected for a first version: reliably
distinguishing the two needs either a retry-and-observe loop (which risks repeating the same
failure against every job still queued behind it, exactly what the read-only degradation exists to
avoid) or storage-specific heuristics that would not generalize across the range of things `store`
can be backed by. Degrading unconditionally on any systemic failure, with the operator deciding
when to remount, is simpler and fails safe; a smarter distinction is a later refinement, not a
prerequisite for a first version.

## DESIGN-MOUNT-010: Write cache buffers in memory up to a shared session budget, then spills to disk per file
Status: implemented (crates/cli/src/write_cache.rs)

DESIGN-MOUNT-007's not-yet-persisted state - a file's content from the moment it is written until
DESIGN-MOUNT-006's background job commits it - lives in memory first. Memory usage is
bounded by a single budget shared across the whole mount session, not one budget per file: it
covers every byte currently not committed anywhere in the session at once, both content
still arriving through an open handle and content already released but still waiting on its
background job. A session-wide budget is what actually bounds this mount's memory footprint - a
per-file budget would let enough concurrent writers multiply it without limit, defeating the point
of having one at all. The budget is the caching portion of DESIGN-MEMORY-001's session-wide RAM
budget (in [`ram-budget.md`](ram-budget.md)) - the gross, operator-configurable limit (256 MiB by
default) minus the SQLite and thread-stack reserves that budget already accounts for - rather than
its own free-standing constant. With that budget's own default and typical reserves, the common case
(an ordinary file, one or a few concurrent writers) still never spills at all, while even several
mount sessions running on the same machine stay within a modest, predictable memory footprint. How
much of the available budget any one open file handle may claim at a given write is
DESIGN-MOUNT-019 below.

Once the shared budget is exhausted, further content spills to a private temporary file, one per
file whose write cache has grown past its share of the budget - defaulting to the OS temp
directory, though DESIGN-MOUNT-018 below lets an operator point this at a specific directory
instead. This is transparent to
DESIGN-MOUNT-007's read-after-write behavior: a read against spilled content is served from that
temporary file instead of memory, with no visible difference to the caller between the two.

Each spillover file is created sparse, and written to only at the exact positions a client's own
writes land at - a client writing non-contiguously (a scattered write pattern, or a large
`truncate`-then-fill sequence) leaves the gaps between those positions as real holes, not zero
bytes actually committed to disk. A filesystem that supports sparse files then never allocates real
space for those gaps, whatever fraction of the file they end up being. On Linux this happens
automatically - an ordinary file written at scattered offsets is already sparse, with no separate
step needed. A Windows build needs to request this explicitly (`FSCTL_SET_SPARSE`) before writing
to a spillover file at all, since NTFS treats a plain file as fully allocated by default; without
that call, a scattered write pattern would needlessly consume real disk space for every gap in
between.

### Alternative considered and rejected: writing spillover files in full, without sparse support

Always writing a spillover file's full byte range - zero-filling gaps between a client's actual
write positions instead of leaving them as holes - was considered and rejected: it defeats the
purpose of bounding memory usage with a byte budget in the first place if the resulting disk usage
can still be much larger than the content actually written, for exactly the workloads (scattered
writes, a `truncate`-then-partial-fill pattern) most likely to spill in meaningful volume to begin
with.

DESIGN-MOUNT-006's backpressure delay keys off a related but distinct signal, `bytesInPersistQueue`:
not spillage specifically, but every byte belonging to a generation that has already been released
and is still waiting on DESIGN-MOUNT-006's background job, whether that content currently sits in
memory or has spilled to disk - not a file still being actively written through an open handle,
even once its own share of the budget has spilled. A file not yet released has no background job
running for it yet (chunking/hashing only start at `release()`), so delaying its `write()` calls
would not relieve anything - the backlog that delay exists to relieve is specifically the released,
not-yet-persisted work still waiting on the shared pool. Zero such bytes queued means zero added
delay; the delay grows smoothly as that total grows, with no fixed threshold where it turns on
abruptly, and - unlike an earlier formulation scoped to spilled bytes only - with no dependency on
whether the shared memory budget above has actually been exhausted: a released generation still
fully resident in memory contributes to the backlog exactly as much as one that has spilled. This
still reuses tracking the write cache and settle pipeline already need for their own bookkeeping,
rather than introducing a wholly separate backlog metric (e.g. a queue-depth count) alongside it,
and ties the delay to actual outstanding work rather than an indirect proxy for it.

### Alternative considered and rejected: a per-file memory budget

Giving each file's write cache its own fixed memory budget, rather than one budget shared across
the whole session, was considered and rejected: it does not actually bound the mount's memory
footprint, since REQ-PERFORMANCE-002's cross-stream parallelism means several files can genuinely
be written at once - a per-file budget only bounds how much any *one* of them can use, and the
total scales with however many are concurrently open. A shared budget bounds the total directly,
which is the property actually wanted.

## DESIGN-MOUNT-018: The write cache's spillover directory is configurable, defaulting to the OS temp directory
Status: implemented (crates/cli/src/main.rs, crates/cli/src/mount.rs, crates/cli/src/dedup_fs.rs)

`dfs mount --spill-directory <PATH>` overrides where DESIGN-MOUNT-010's write cache spills
not-yet-persisted content once its shared memory budget is exhausted. Without it, the spillover
directory is the OS temp directory (`std::env::temp_dir()`), the same behavior as before this
option existed.

The OS temp directory is not always local disk. A repository whose own path lives on a slow or
space-constrained network mount does not, by itself, say anything about where `%TEMP%`/`$TMPDIR`
happens to resolve on that machine - ordinarily still a local disk, but not guaranteed, and even
when it is, an operator mounting a network-hosted repository specifically to keep the repository
itself off local storage has a concrete reason to also want spillover kept on local storage
deliberately, not just by accident of the ambient environment. `--spill-directory` makes that an
explicit choice instead of an implicit one.

A given `--spill-directory` is validated once, eagerly, before the (blocking) mount call starts
(`crate::mount::try_run`) - it must already exist and be a directory, refused with an actionable
message otherwise (REQ-OPERABILITY-004), the same fail-fast treatment already given to a missing
Linux mountpoint. Catching this upfront avoids surfacing a raw I/O error only the first time some
write actually needs to spill, potentially long after the mount session started.

### Alternative considered and rejected: auto-detecting a "local" spillover location

Having `dfs mount` inspect the repository path's own filesystem/device and automatically redirect
spillover elsewhere when it looks non-local (e.g. a UNC path, a mapped network drive, a FUSE mount)
was considered and rejected: reliably distinguishing "local" from "network" storage from a path
alone is itself an unreliable, platform-specific problem (a mapped drive letter looks identical to
a local one; a network filesystem can be mounted at an ordinary-looking local path on Linux), and
getting it wrong silently would be worse than the status quo of simply defaulting to the OS temp
directory - an explicit, operator-provided override is a simpler, more predictable answer to the
same underlying need.

## DESIGN-MOUNT-019: A file handle's write-cache share grows via a halving formula toward equilibrium
Status: implemented (crates/cli/src/write_cache.rs)

DESIGN-MOUNT-010's shared budget needs a rule for how much of it any single open file handle may
claim at a given write, not just an overall ceiling. Each `write()` call may grow that handle's own
in-memory cache share by:

```
sizeToCacheInRAM = max(0, min(writeLength, (availableRAMCacheBudget - currentHandleRAMCacheSize) / 2))
```

computed and reserved atomically against DESIGN-MOUNT-010's shared `MemoryBudget` (a single CAS
loop, not a separate lock), so concurrent writers on different handles never race each other's
reservation. `availableRAMCacheBudget` is the portion of the shared budget not currently claimed by
any handle; `currentHandleRAMCacheSize` is this handle's own claim so far. A `write()` call that does
not fully fit this grant spills - see "Once spilling starts" below for exactly what that means.

### Why this converges, rather than needing a separate cap

Halving the gap between a handle's current share and the available budget, and adding that (up to
`writeLength`) to the handle's share, converges the handle's claim toward the point where its own
share equals the budget still available to it. Writing `A` for `availableRAMCacheBudget` and `H` for
`currentHandleRAMCacheSize`, the formula's steady state is `H' = H + (A - H)/2`, which equals `A`
exactly at `H = A` and only there - for `H < A`, `H' > H` but `H' < A`, and the *next* write
recomputes `A` against the now-larger `H` and repeats. For a single active handle, "available"
shrinks by the same amount its own share grows, so its claim converges to half the total shared
budget: 50% after enough writes, then a second concurrently open handle's own share converges to
half of what remains (25% of the total), a third to half of what remains after that, and so on -
reproducing the 50%/25%/... sequence a strict binary split across staggered opens would give,
without tracking handle count or open order explicitly anywhere. `min(writeLength, ...)` keeps a
single small write from claiming more than it actually needs; `max(0, ...)` is not merely
defensive - without it, a second handle opened after a first has already claimed most of the budget
computes a negative gap, which as an unsigned quantity would either panic or wrap to a large
positive reservation instead of correctly claiming nothing until the first handle's share shrinks
(which, per "Deliberately not rebalanced" below, never happens while that handle stays open).

### Deliberately not rebalanced once granted

A handle's cache share never shrinks for as long as the handle stays open, even if a later handle's
own growing claim leaves little "available" budget behind for it - DESIGN-MOUNT-010 already states
this design choice for the shared budget as a whole; this formula is the concrete mechanism that
choice is implemented through. A user with one or two large files open, editing small files
alongside them, keeps those large files' cache shares intact - shrinking them would need to actively
displace already-cached content back out to spillover mid-session, adding real complexity for
benefit that has not been shown to matter in practice.

### Once spilling starts, it never reconsiders memory - and never migrates what is already cached

A `write()` call that does not fully fit a handle's current share spills only that call's own data,
to a private, lazily-created spill file - never the handle's pre-existing memory-resident entries,
which stay exactly where they are for the rest of the handle's lifetime. From that first spill
onward, every later write for a not-yet-cached byte range goes straight to the spill file without
even attempting to grow the handle's memory share again, regardless of whether the shared budget has
since freed up elsewhere - symmetric with "Deliberately not rebalanced once granted" above, just in
the other direction: a handle's memory footprint, once fixed by however far it grew before its first
spill, neither shrinks nor grows again. A read composes across both kinds of entries transparently
(DESIGN-MOUNT-007), so this split is never visible to a caller. Because the memory-resident portion
survives for as long as the handle itself does, its reservation against the shared budget is only
returned when the handle closes - not at the moment it first starts spilling.

### Alternative considered and rejected: migrating already-cached content to the spill file too

An earlier implementation moved a handle's entire memory-resident content into its spill file at the
moment it first needed to spill, releasing the handle's whole prior reservation back to the shared
budget in that same step. Rejected: this trades a small implementation simplification (one code path
decides where *all* of a handle's content lives, rather than two) for writing already-resident bytes
to disk that had no need to move - the fact that some newer write does not fit is not itself a reason
to displace content that already fits comfortably in memory.

## DESIGN-MOUNT-011: Overwriting an existing file's content creates a new history entry
Status: implemented (crates/db/src/tree.rs)

Settling a background write job (DESIGN-MOUNT-006) for a file that already had a live
`tree_entries` row - as opposed to one just `create()`d - never updates that row's `content_id` in
place. DESIGN-METADATA-008 in
[`metadata-schema-with-contents-table.md`](metadata-schema-with-contents-table.md)'s "a
`tree_entries` row is inserted exactly once, already at its final `content_id`" applies uniformly to
every settling write, not only a brand new file: the previously-live entry is soft-deleted
(REQ-TREE-002 in [`../../requirements/functional/tree.md`](../../requirements/functional/tree.md))
and a new entry is inserted at the same path, holding the just-resolved `content_id`. The two
entries share no identity - the new one gets its own id, becoming a separate REQ-TREE-004 history
entry for that path, addressable and recoverable the same way any other deletion at that path
already is.

This is a direct consequence of DESIGN-METADATA-004's decision (in
[`metadata-storage.md`](metadata-storage.md)) not to build an `AFTER UPDATE OF content_id` trigger,
applied consistently rather than carving out an exception for the mount's overwrite case
specifically: introducing a real in-place `content_id` update for this one call site would reopen
exactly the ref-count-trigger complexity that decision rejected building at all, and would give a
mount-written overwrite a weaker survivability guarantee (recoverable only via a separate metadata
backup, REQ-MAINTENANCE-001 in
[`../../requirements/functional/maintenance.md`](../../requirements/functional/maintenance.md)) than
an ordinary delete-then-recreate already has.

REQ-TREE-005 is unaffected by this: soft-deleting and reinserting at the same path changes the
entry's own identity, not its parent's set of live entries as a whole, so the parent's own
modification time is not touched by this - same as any other pure content modification.

Rationale: an ordinary save through the mount (a text editor, a periodically rewritten log or VM
image) becomes a history entry every time, which does mean a frequent-save workload grows history
proportionally - but REQ-STORAGE-004 in
[`../../requirements/functional/storage.md`](../../requirements/functional/storage.md)'s bulk
purge (with its own caller-chosen minimum age before an entry becomes eligible) already exists to
bound that growth without losing recent recoverability, and chunk/content-level
deduplication (REQ-STORAGE-001/002, same file) means only genuinely new bytes cost real storage
regardless of how often the metadata row itself gets replaced.

### Alternative considered and rejected: backpressure over all spilled bytes, including a still-open write

Scaling the backpressure delay off every currently queued (not-yet-persisted) byte in the
session, including a file still being actively written and not yet released, was considered and
rejected: chunking/hashing for such a file has not started (DESIGN-MOUNT-006 starts it at
`release()`), so nothing is draining its backlog yet - delaying its own `write()` calls could not
relieve that backlog, only slow the one write responsible for it, with the delay climbing for the
rest of that single write's duration regardless of how the background pool is actually doing.
Scoping the signal to released, already-queued work ties the delay to a backlog `write()`'s
throttling can actually help drain.

## DESIGN-MOUNT-012: The write cache tracks only session-written byte ranges, not a full copy
Status: implemented (crates/cli/src/write_cache.rs)

Opening an already-existing file for writing does not copy its current content into the write
cache up front. The cache starts empty and records only the byte ranges this session actually
writes - a small set of (position, bytes) entries, each entry replacing or splitting whatever
existing entries it overlaps, the same way `write()` at a given offset always behaves. Reading a
range not covered by any entry - a byte a client has not touched this session - falls back to the
file's content as it stood when this write session began: read through `crates/db`'s existing
content-resolution path (the same lookup a read-only open already needs) and `crates/store`,
resolving that logical range against the pre-existing content's own `chunk_extents`. A range
beyond both the tracked entries and that original size (grown by `truncate`) reads as zero.

This scales with how much of a file a session actually changes, not with the file's total size - a
one-byte change to a multi-gigabyte file costs one small cache entry and, later, one small
settling read for that byte plus whatever untouched bytes the resulting chunk boundaries happen to
span, not a full copy of the file into the cache the moment it is opened. `crates/store` still
being read-only-safe to use concurrently with itself (DESIGN-STORE-002) is what makes reading the
original content on demand, interleaved with the session's own in-progress writes, unproblematic.

### Alternative considered and rejected: a separate cache layer for truncate-grown zero ranges

Tracking a truncate-grown region as its own explicit set of "allocated zero" ranges, in a cache
layer separate from the tracked write entries, was considered and rejected as unnecessary here. A
single scalar - `original_size`, capped down (never up) by `truncate` - already distinguishes "falls
back to the pre-existing content" from "reads as zero" for every gap, because it only ever shrinks:
once a byte position has been given up by a shrink, it stays in "zero" territory for the rest of the
cache's lifetime no matter how many times the file is grown and shrunk again afterward. A dedicated
range-tracking structure for zero regions would need its own merge/clear bookkeeping to answer a
question this one comparison already answers exactly, for the specific access pattern this cache
supports (one open write session, not a structure meant to persist zero-range knowledge beyond it).

Settling a write (DESIGN-MOUNT-011) still needs the file's complete resulting byte stream to chunk
and hash - the entries recorded here and the original-content fallback together are what a settling
job iterates over, in position order, to reconstruct it; neither on its own is the complete
picture.

### Alternative considered and rejected: copying the existing content into the cache on open

Reading a file's entire existing content into the write cache the moment it is opened for writing,
so every subsequent read is answered purely from the cache with no original-content fallback
needed, was considered and rejected: it makes the cost of opening any existing file for writing
proportional to that file's total size regardless of how much of it a session actually intends to
change, including immediately spilling most of it back out to disk under DESIGN-MOUNT-010's memory
budget for a large file - real, avoidable cost paid on every open, not just an implementation
inconvenience.

## DESIGN-MOUNT-013: Per-file write caches form a chain, so a fresh write-intent open never blocks on a still-settling one
Status: implemented (crates/cli/src/pending_files.rs)

DESIGN-MOUNT-007 requires looking up a file's not-yet-persisted state by file identity, but leaves
open what that lookup finds when a client releases every handle on a file, then opens it again for
writing before DESIGN-MOUNT-006's background job for the just-released write has finished settling.
Ordinary POSIX same-host coherence - the property DESIGN-MOUNT-007 extends across the whole
still-settling window - gives two guarantees at once that a real filesystem never has to reconcile
explicitly, because it has no comparable asynchronous-settling window at all: every reader sees one
single, up-to-date, coherent file, and a writer is never made to wait on outstanding I/O it did not
itself ask for. Both are asked for here directly: the fresh open must not block on the older job,
and it must still read exactly what that older job is in the middle of committing, for any byte
range it has not itself touched yet.

The file's not-yet-persisted state is therefore not one write cache but an ordered chain of them: at
most one active generation, currently receiving writes through an open handle, plus zero or more
settling generations behind it, each with its own DESIGN-MOUNT-006 job in flight, oldest job first.
Releasing the last handle on the active generation does not settle it inline - it moves to the back
of the settling chain, handed to DESIGN-MOUNT-006's pool, exactly as it already does today with a
single generation. A write-intent open that finds no active generation - the file's first write this
session, or every previous handle already released - creates a brand new one immediately, without
waiting for anything already in the settling chain to finish; this extends DESIGN-MOUNT-006's
non-blocking `release()` to opens as well, for the same reason: blocking here would tie a file's
write throughput to how far behind the shared pool happens to be for that one file, serializing a
workload that rewrites the same file repeatedly and quickly (an editor's save, a periodically
rewritten log) onto the pool's own backlog instead of just adding another lightweight link.

Correctness without blocking follows directly from DESIGN-MOUNT-012's fallback already being an
open-ended resolver, not necessarily the committed content: a new generation's fallback is
the chain's next-older generation, resolved against the live chain at the moment of the read, not a
copy taken when the new generation was created. Reading the newest generation therefore transparently
sees every older generation's writes for any range it has not itself touched, however many
generations are currently chained, terminating at the committed content
(`crates/db`/`crates/store`) once nothing older remains. A new generation's own `original_size`
(DESIGN-MOUNT-012) is likewise the next-older generation's size, not the committed size
directly, so the file's logical size stays correct while more than one generation is in flight.
Resolving against the live chain rather than a snapshot also means a generation's memory is freed the
moment its job settles and it is removed from the chain: a still-open hole that would have fallen
through it instead falls through to the committed content the job just produced, which is
exactly what removing that generation from the chain represents.

DESIGN-MOUNT-010's backpressure already scales `write()`'s delay off the released-but-unsettled
spilled bytes for a file, regardless of how many separate settling generations that total is spread
across - a client reopening and rewriting a file faster than the pool can drain it slows down through
that existing mechanism rather than needing a separate cap on chain depth.

### Alternative considered and rejected: blocking a fresh write-intent open until the file's settling job finishes

Waiting for a file's settling generation to finish before letting a new write-intent open proceed
was considered and rejected as the simpler-looking option: it reintroduces the coupling
DESIGN-MOUNT-006's non-blocking `release()` was built to avoid, one layer later - a file's write
throughput would depend on how far behind the shared pool happens to be, rather than on the client's
own pace.

### Alternative considered and rejected: copying a still-settling generation's tracked ranges into the new one eagerly

Copying the previous generation's own tracked byte ranges into a fresh generation at creation time,
rather than falling back to it live through the chain, was considered and rejected: it is
DESIGN-MOUNT-012's copy-on-open problem recurring one layer down, making creating a new generation
cost proportional to how much a still-in-flight previous generation had tracked, instead of the
constant-time operation it can otherwise stay.

## DESIGN-MOUNT-014: A newly created file gets a synthetic, session-local identity before it has a `tree_entries` row
Status: superseded-by DESIGN-MOUNT-015

## DESIGN-MOUNT-015: `create()` settles the canonical empty content immediately, giving a new file a real identity from the start
Status: implemented (crates/cli/src/dedup_fs.rs)

DESIGN-MOUNT-013's chain is keyed by file identity, which DESIGN-MOUNT-007 already requires -
straightforward for a file that already has a `tree_entries` row before this session ever touches
it, since that row's own id is exactly the identity to key on. A file this session `create()`s has
no such row yet under DESIGN-METADATA-008's "not-yet-settled files stay out of the database"
(`metadata-schema-with-contents-table.md`), which DESIGN-MOUNT-014 took as fixed and worked around
with a parallel, session-local identity space and a path index to resolve it from a bare path - real
complexity, duplicating machinery DESIGN-MOUNT-013 already built for the ordinary case of a
`tree_entries` row that already exists.

`create()` instead settles the file's content as the canonical empty content immediately - the same
zero-chunk, zero-length `contents` row [`crate::content::find_or_create_content`] already produces
for any file that happens to end up empty - via the ordinary [`crate::tree::settle_file`] call,
before returning a handle at all. This is not a placeholder or a sentinel: it is a real, valid,
already-meaningful state ("this file exists; its content is presently empty"), the exact same state
a client would see from `open(O_CREAT | O_TRUNC)` on an ordinary filesystem before writing anything.
A file this session later actually writes to and releases then settles exactly the way overwriting
any other existing file already does (DESIGN-MOUNT-011): a new `tree_entries` row, never an in-place
`content_id` update, so this creates no exception to that decision's own reasoning - a `create()`
immediately followed by real content simply produces two ordinary history entries instead of one, no
different in kind from an ordinary quick double-save.

The entire DESIGN-MOUNT-014 apparatus becomes unnecessary as a result: a newly created file has a
real `tree_entries.id` from the moment `create()` returns, so `getattr`/`readdir`/a second `open`
all resolve it exactly the way an existing file's overwrite-in-progress already needs to (the pending
generation's own current size, from DESIGN-MOUNT-013's chain, taking precedence over whatever size
is currently on the settled row) - one mechanism for both cases, not two. A collision between two
concurrent `create()` calls for the same new name is resolved by `settle_file`'s own existing
collision handling (the same uniqueness enforcement an ordinary overwrite's collision already relies
on), rather than a second, purpose-built check in a separate in-memory index.

This is also a closer match to genuine POSIX `creat()` semantics than DESIGN-MOUNT-014's approach
was: a real filesystem makes an empty file visible - to every process, not only the one that created
it - the instant `create()` returns, before any content has been written at all. Deliberately keeping
that same moment invisible outside the current session (as DESIGN-MOUNT-014's synthetic,
session-local identity would have) was not something REQ-TREE-006 actually required; REQ-TREE-006 is
about a *write's content* becoming visible to a different process only once complete, not about
whether the empty file's mere existence is visible immediately.

### Fixed: a lagging settle job could resurrect a file's name after a racing `unlink`

If a client released a written generation (queuing its DESIGN-MOUNT-006 settle job), then unlinked
the file before that job finished, the job's own `settle_file` call - not knowing the name was
removed in the meantime - found nothing live at that name any more and inserted a fresh entry there
regardless, effectively resurrecting the name with the settled content. Not specific to
`create()`-then-quickly-`unlink()` (the shape most likely to surface it in practice, e.g. a client
that creates a temporary file and removes it again while a slow settle job is still catching up):
the same race applied to an ordinary overwrite's settle job racing a concurrent `unlink`,
independent of how a new file's first content came to be, and, for a file with more than one
generation queued at once (DESIGN-MOUNT-013), independent of how many generations deep the settling
one's chain runs.

Fixed by re-verifying liveness *by id* at commit time, inside the same transaction as the
replacement, rather than trusting a `(parent_id, name)` snapshot taken back when the job was
submitted (`db::tree::settle_pending_write`, `crates/cli/src/settle_pool.rs::commit`). Every
generation, however deep its chain, resolves what its commit should target through
`GenerationSlot::resolve_or_defer` (`crates/cli/src/pending_files.rs`): a file's first generation
this session resolves immediately to its own row id; a chained generation resolves to its immediate
predecessor's own resulting `ChainTarget` instead, deferred - via a non-blocking registered
continuation, never a blocking wait - until that predecessor itself reaches a terminal state
(`GenerationSlot::mark_settled`/`mark_abandoned`), however many generations that takes. Whatever id
a generation resolves to, `tree_entries.id` is `AUTOINCREMENT`, so that id, still live, already
proves it is still the same row, unmodified. Still live: the new content replaces it at its
*current* `(parent_id, name)`, correct even if the file was renamed since the write began, not only
if it stayed put. No longer live (a real `unlink` won the race, or the chain's own predecessor was
itself already abandoned): nothing is written - the generation is marked abandoned
(`GenerationSlot::mark_abandoned`) rather than settled, and any content the job already wrote is
reclaimed immediately (`db::tree::SettleOutcome::Abandoned`, reusing the same reclaim cascade
`purge_deleted_entry` already performs for its own orphaned content) rather than left to leak.
Abandonment itself propagates the same way down a chain of any depth: a generation whose
predecessor resolves to `ChainTarget::Abandoned` marks itself abandoned in turn, which is what
notifies whatever waits on it next.

The non-blocking continuation is deliberate: a generation's settle job runs on
DESIGN-MOUNT-006's small, fixed worker pool, so a worker blocking on another generation's own job -
possibly still sitting unconsumed in the same shared queue - would risk deadlocking the pool once
enough same-file generation pairs queue up across different files at once. Registering a
continuation to run later, from whichever thread actually drives the predecessor to a terminal
state, avoids that: no worker thread ever waits on another job to progress.

### Alternative considered and rejected: DESIGN-MOUNT-014's synthetic, session-local identity plus a path index

Assigning a newly created file its own identity space, disjoint from real `tree_entries.id` values,
with a separate in-memory `(parent, name) -> identity` index to resolve it from a bare path, was the
first decision reached here and is superseded by this one: it worked, but at the cost of a second,
parallel bookkeeping structure alongside DESIGN-MOUNT-013's chain, entirely to work around treating a
newly created file's initial state as "nothing yet" rather than "a real, empty file" - a distinction
that, once examined, was not actually load-bearing for anything DESIGN-METADATA-008 or
DESIGN-METADATA-004 require.

### Alternative considered and rejected: a placeholder `tree_entries` row with a sentinel standing in for "content not resolved yet"

Giving a newly created file a real database row right away, but with some sentinel (e.g. a null or
otherwise out-of-band `content_id`) standing in for "content not resolved yet" until settling
replaces it, was considered and rejected - this is what distinguishes it from the chosen approach
above, which uses a real, valid, already-meaningful `content_id` rather than a sentinel. A sentinel
would directly conflict with DESIGN-METADATA-004's decision (in
[`metadata-storage.md`](metadata-storage.md)) against building `content_id` update-in-place
machinery, and with DESIGN-METADATA-008's schema-level `CHECK` that a live file entry always has a
non-null `content_id` - relaxing either specifically to accommodate this one case would reintroduce
exactly the in-place-mutation and partial-state complexity those decisions were written to avoid,
for every reader of the schema, not only the mount's own write path.

## DESIGN-MOUNT-016: A `create()`-only empty placeholder, still untouched at its first real settle, is hard-deleted instead of historized
Status: implemented (crates/db/src/tree.rs, crates/cli/src/pending_files.rs, crates/cli/src/settle_pool.rs)

DESIGN-MOUNT-015's empty-content row exists purely so a newly created file has a real identity from
the moment `create()` returns - it is never independently meaningful the way an ordinary file's
content is. Left to DESIGN-MOUNT-011's ordinary rule, the file's first real write still soft-deletes
it as its own history entry: a permanent, empty, otherwise-content-free row for every file this mount
ever creates and then actually writes to - by far the common case, not an edge case, so this cost is
paid on essentially every file a client saves through the mount.

When the entry a settling job is about to replace is still exactly the row `create()` itself
inserted for this same file, unmodified since, that row is hard-deleted (`DELETE`, not the ordinary
soft-deleting `UPDATE ... SET deleted_at`) before the new, real-content row is inserted - it carries
nothing worth recovering (an empty file, that specific empty state never actually asked for by a
client, only ever a byproduct of how a new file's identity gets established) and correctly leaves
DESIGN-MOUNT-011's ordinary history-preserving replacement as the rule for every other case,
including a file that already existed with genuinely empty content before this session touched it.
This still needs no `content_id` update-in-place: the replacement is `DELETE` then `INSERT`, the same
shape DESIGN-MOUNT-011 already uses, just choosing `DELETE` instead of the soft-deleting `UPDATE` for
this one specific, narrow case - `tree_entries_ref_count_ins`/`_del`
(`metadata-schema-with-contents-table.md`) already correctly maintain `contents.ref_count` across a
plain `DELETE`, so no new trigger is needed either.

### Eligibility: only the file's own first generation, only when `create()` itself is what put it there

Two conditions together, both necessary:

- **Structural**: the settling generation must be the first one this session ever created for this
  file identity - DESIGN-MOUNT-013's chain never applies this to a second or later write, which
  always replaces a generation that itself holds real, already-meaningful content (even if that
  content happens to be empty - a deliberate `truncate` to zero on a file with prior content is a
  real, user-initiated state, not a byproduct, and REQ-TREE-004 in
  [`../../requirements/functional/tree.md`](../../requirements/functional/tree.md) already commits to
  every deletion staying its own independently recoverable history entry regardless of the deleted
  content's size - collapsing it would quietly carve out an undocumented exception to that guarantee).
- **Provenance, not just current content**: the row must be one `create()` itself inserted this
  session, not merely a row that happens to currently hold the canonical empty content - a file that
  was already empty before this session ever opened it is not this mechanism's concern, for the same
  REQ-TREE-004 reason above. This is recorded at `create()` time (`crates/cli/src/pending_files.rs`),
  not inferred later from the content itself.

### Safety: re-verified live, by id, inside the same transaction as the replacement

Since a settling job can run an arbitrary amount of time after it was queued (DESIGN-MOUNT-006's
non-blocking `release()`), what was eligible when queued is re-verified live at the moment of the
actual replacement, not trusted from when the generation was created: the row `create()` inserted
must still be exactly what is live at that `(parent_id, name)` right now. Skipping this check would
let a job that has become stale hard-delete whatever now actually occupies that name - not merely
the write simply never landing (the correct outcome once a racing `unlink` marks that generation
abandoned, per DESIGN-MOUNT-015's own "Fixed" section above) but active loss of an unrelated,
possibly already-real-content entry: a second generation already chained and settled ahead of this one leaves
a real-content row at that id or name; an `unlink()` followed by a fresh, unrelated `create()` at the
same name leaves a different file's id there entirely.

Checking the row's own id already proves this, with no separate check of its content needed:
`tree_entries.id` is `AUTOINCREMENT` specifically so an id, once used, is never reused by a later row
(`metadata-schema-with-contents-table.md`'s "Why `tree_entries.id` is `AUTOINCREMENT`") - so a row
still live under the exact id `create()` returned is, by construction, still that exact row, holding
whatever content it was inserted with (never mutated in place, per DESIGN-MOUNT-011's own reasoning) -
still the canonical empty content, unconditionally.

### Alternative considered and rejected: collapsing whenever the entry being replaced currently holds empty content, regardless of provenance

Checking only "is the content about to be replaced empty" - without also requiring it to be a row
`create()` itself inserted this session - was considered and rejected: it reads as a strictly more
useful generalization (why not also collapse an already-empty file's first real write, not just a
brand new one?), but it quietly narrows REQ-TREE-004's "every deletion stays its own recoverable
history entry" guarantee for every already-empty file, not just this mechanism's own byproduct rows -
a real product guarantee to weaken, not an implementation detail to optimize, and not this design
decision's place to make unilaterally.

## DESIGN-MOUNT-027: `--best-effort` replaces missing or unreadable stored data by zero-value bytes in every read of a mount session

Status: implemented

REQ-MOUNT-005 asks for an explicit opt-in that makes a read of missing or incomplete stored data
return zero-value bytes instead of an I/O error. `dfs mount --best-effort` is that opt-in. It means
the same as `dfs restore --best-effort` does for stored data: the operator wants whatever can be
read, so any failure to read stored data counts as missing data.

One setting governs every read of the session. This includes the reads that compose the content of
a modified file when it is saved. Such a save stores the zero-value bytes as part of the new
content. The saved content is then complete and consistent, but it no longer matches the original.
Stored data that is restored later does not heal it. The operator chose this by passing the option,
and the session says so (see below).

Every failure to read stored data is replaced, whether the store reports the data as missing or too
short, or the read fails with an I/O error. A failure to resolve a content's layout in the metadata
is not a failure to read stored data. It still fails the read.

The price is that a transient I/O error, or an unreadable data directory, is treated like lost data.
With `--read-write`, a save can store the zero-value bytes permanently. The warnings below exist for
this reason. An I/O error gets its own warning, which names the error.

The session is not silent about it:

- At start, one line names the option and its consequence. With `--read-write`, the line adds that
  modified files are saved with the zero-value bytes.
- The first time a stored data file turns out to be missing or short, a warning names that file.
  Later reads touching the same file do not warn again. The same holds for each distinct read error,
  which is reported with the error text. Both sets are bounded, by the number of stored data files
  and by the number of distinct errors, so they need no eviction.
- The first time a read for saving a modified file is affected, one more warning says that the saved
  content contains zero-value bytes.
- At the end of the session, one line gives the number of affected reads and stored data files, and
  the number of kinds of read error treated as missing data.

The warnings name stored data files, not repository paths. A read of content has no path at this
layer. The `--debug-log` records calls of the mount interface and their results. It cannot carry a
per-read note from this layer, and a zero-filled read appears in it as an ordinary successful read.

### Alternatives considered and rejected

#### Replacing only the store's explicit "missing or too short" result

An I/O error would still fail the read. This is the safer reading of "missing data". It makes
"best effort" mean less than the operator expects, and it differs from `dfs restore --best-effort`.
Treating every failure to read stored data as missing data is the simpler rule to explain.

#### Refusing the combination with `--read-write`

The save of a modified file would then have to fail whenever the original is incomplete. That save
runs in the background after the file was closed. The failure would show up only in the failure
log, and the operator's change would be lost. Allowing the save with the zero-value bytes loses
less, and the operator opted in.

#### Zero-filling for display only and failing the save

The operator would read a file as it will never be saved. A modified file could not be saved at
all while its original is incomplete. The same loss as above applies.

#### Warning once per content

The set of contents already warned about is not bounded by anything but the repository size. A scan
over a damaged repository could make it as large as the memory budget. A bounded cache with
eviction repeats the same warning during such a scan.
