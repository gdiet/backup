# Storage

### REQ-STORAGE-001: Content-addressable deduplication
Status: agreed
Importance: must

Identical content is stored exactly once, regardless of how many files or paths reference it;
storing the same content again costs a small, constant amount of metadata, not another copy of
the bytes.

Rationale: this is the core value proposition — keeping many full backups over time without
storage growing anywhere near as fast as a plain copy would.

### REQ-STORAGE-002: Sub-file (chunk-level) deduplication
Status: agreed
Importance: must

Content is deduplicated at a granularity smaller than a whole file (content-defined chunking), so
two files that mostly overlap but differ in a few places still share most of their storage, not
just files that are byte-for-byte identical.

Rationale: an alternative of deduplicating only byte-identical whole files was considered and
rejected — it misses the common case of large files that change slightly between backups (e.g. a
growing log or a lightly edited document), which then cost full additional storage on every run.

### REQ-STORAGE-003: Configurable chunking granularity
Status: agreed
Importance: should

Content is always chunked using content-defined chunking (REQ-STORAGE-002) - there is no separate
whole-file mode. The target chunk size is configurable at repository creation and fixed for the
repository's lifetime, within a fixed range (target size 6 to 23 bits) whose upper end keeps the
largest chunk any configuration can ever produce within REQ-OPERABILITY-006's memory budget, for a
repository sized to actually use it.

Rationale: smaller chunks find more overlap between similar files at the cost of more metadata
overhead per byte stored; the right trade-off depends on the data being stored, not on the
software. A separate, uncapped whole-file mode was considered and rejected: unlike a bounded target
chunk size, a single chunk covering an entire, arbitrarily large file cannot be processed within
any fixed memory budget, since a chunk cannot be hashed - or found to already be known - until
fully read. A large but bounded target size serves whole-file mode's own motivation (skipping most
of the metadata overhead sub-file matching costs, for content unlikely to benefit from it) through
the same content-defined mechanism instead, without reintroducing a code path whose memory cost is
unbounded in principle. Content-defined chunking's own per-byte scanning cost is expected to stay
small relative to the hashing every chunk needs regardless of chunking mode - not yet measured
directly, but not a reason on its own to keep an unbounded alternative available.

### REQ-STORAGE-004: Bulk purge of aged soft-deleted entries
Status: agreed
Importance: must

A caller can purge every soft-deleted entry (REQ-TREE-002 in [`tree.md`](tree.md)) that has stayed
soft-deleted for at least a caller-chosen minimum age, defaulting to zero (purged the next time the
command runs at all) when a caller does not specify one - ending its REQ-TREE-003 recoverability
for good, not only freeing the storage it held. This runs only when a caller explicitly invokes a
dedicated command - never automatically or silently as a side effect of ordinary use (a mount
session, an ingest run).

Any storage that becomes unreferenced as a result is reclaimed in the same step: tracked and
available for reuse by future writes from that point on, so repeated delete/write cycles do not
make storage grow without bound. A write session that is already running when a purge happens
(for example a read-write mount) does not reuse that storage itself. Every session started
afterward does. Reclaiming a range makes it eligible for reuse without itself
altering any byte still on disk. Once the range is reused, a metadata backup taken before can
resolve to overwritten bytes, which REQ-MAINTENANCE-009 in [`maintenance.md`](maintenance.md)
detects.

A caller who purges routinely or on a self-managed schedule (e.g. their own cron job calling the
command above) can use the minimum-age setting above to still preserve a recent-deletion recovery
window, without having to time those invocations around it manually.

Such a purge keeps every soft-deleted entry whose content a check found damaged (REQ-INTEGRITY-004
in [`integrity.md`](integrity.md)), unless the caller explicitly includes them. It also keeps every
soft-deleted directory that contains such an entry. The command reports how many entries it kept
for this reason. A specific soft-deleted entry can still be purged on its own (REQ-CLI-003 in
[`cli-commands.md`](cli-commands.md)).

Rationale: without reclaiming the storage a purge frees, a repository under continuous use (files
added and removed over years) would grow monotonically even though its live content stays roughly
constant. Making purge explicit rather than automatic keeps its timing - and therefore the point
from which an older metadata backup can become invalid (REQ-MAINTENANCE-009) - something the
operator always decides. The operator can
correlate that timing with a command they actually ran, not a background process acting invisibly.
REQ-MAINTENANCE-001/002's whole trust model already depends on the operator being able to reason
about exactly when the repository's physical layout could have changed. Without a caller-chosen
minimum age on top of that, an operator who wants both routine purging and a guaranteed recovery
window for a recent accidental deletion would have to choose one or the other, or build the timing
logic themselves outside the tool.

A soft-deleted entry with damaged content can hold the only remaining copy of a file's intact
parts. This happens, for example, when a file was moved into a mount shortly before an abrupt
termination: the source is gone, and the recovery check replaced the stored file by a placeholder
(REQ-RELIABILITY-005 in [`../non-functional/reliability.md`](../non-functional/reliability.md)). A
routine purge would remove that copy without anyone having looked at it. Such entries usually hold
little storage, because an abrupt termination damages only recently written data.

### REQ-STORAGE-005: On-demand store compaction
Status: agreed
Importance: should

Beyond reclaiming and reusing gaps internally, the store can be defragmented on demand — live
content relocated into a contiguous layout and the backing storage shrunk to match, actually
returning freed space to the underlying filesystem/OS. Unlike reclamation's gradual reuse, this
relocation itself immediately changes the physical position of content that is still live; see
REQ-MAINTENANCE-009 in [`maintenance.md`](maintenance.md) for the resulting risk to an
already-taken metadata backup.

Rationale: reclamation alone keeps growth bounded but never gives space back; an operator who
needs the disk space back (not just bounded future growth) needs an explicit, on-demand path to
get it, separate from routine operation.

### REQ-STORAGE-006: Durable, independently recoverable storage format
Status: agreed
Importance: should

Stored content bytes are kept in a plain, simple on-disk layout rather than a proprietary or
compressed opaque format, so that even in a worst-case metadata-loss scenario, there is still a
realistic chance of recovering stored data by inspecting the storage directly. This is bounded by
sub-file deduplication (REQ-STORAGE-002) itself: a file's chunks are not guaranteed to be stored
contiguously. So without metadata, the plain layout does not reveal a file's chunk boundaries or
order. It only reveals that bytes are stored unencrypted and uncompressed, not hidden behind an
opaque format.

Rationale: for a backup system specifically, resilience against metadata corruption matters more
than the storage-efficiency or convenience a more complex format might offer.

### REQ-STORAGE-007: Bounded, append-mostly data layout
Status: agreed
Importance: must

Stored byte content lives in fixed-maximum-size files, each filled sequentially; once a file is
full, it is not modified further except by an explicit space-reclamation or compaction step. At
any time, only a small, bounded number of the most recently created files can still be receiving
new data — every other data file is effectively immutable.

Rationale: bounding how much already-written data can still change, and never rewriting a file
once it is sealed, is what makes it possible for generic, repository-unaware tools to tell "this
file has not changed" cheaply and correctly (see REQ-OPERABILITY-002 in
[`../non-functional/operability.md`](../non-functional/operability.md)) — an unbounded or
frequently-rewritten layout would defeat that.

### REQ-STORAGE-008: Repository creation date
Status: agreed
Importance: should

A repository records its own creation date, set once when the repository is created and never
changed afterward — independent of any individual file's modification time, and not derived from
the tree's root entry's own `time` field (deliberately superseded by ordinary modification-time
semantics — see "Root entry's seed `time`" in
[`../../docs/design/metadata-storage.md`](../../docs/design/metadata-storage.md)). Exposed as part
of repository statistics (REQ-QUERY-003 in [`query.md`](query.md)). For a repository migrated from
a Scala predecessor (REQ-MIGRATION-001 in
[`repository-migration.md`](repository-migration.md)), this is the source repository's own root
entry's `time` — confirmed against a real production Scala database that its schema never updates
that value after creation, so it reliably reflects that repository's own true creation date.

Rationale: knowing how long a repository has existed is basic operational context, the same kind
of fact REQ-QUERY-003 already gathers.
