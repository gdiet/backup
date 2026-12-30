//! Per-file registry of not-yet-persisted write state (DESIGN-MOUNT-007/013 in
//! `docs/design/mount-write-path.md`): tracks, per file identity, how many write-intent handles
//! are currently open and the chain of [`WriteCache`] generations a read still needs to see
//! through - at most one *writable* generation currently receiving writes, plus older generations
//! still settling in the background, each reachable from the next-newer one so a read composes
//! through however many are in flight without ever blocking a fresh open on them. Used by
//! `crate::dedup_fs::DedupFs`.

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::write_cache::{MemoryBudget, WriteCache};

/// What a [`GenerationSlot`] falls back to for a byte range it does not itself track.
enum Base {
    /// The file's committed content at the moment its very first generation this session
    /// was created - `None` for a brand new file with nothing committed yet.
    Content(Option<i64>),
    /// The generation that came immediately before this one in the same file's chain, resolved
    /// live at read time rather than copied when this generation was created (DESIGN-MOUNT-013) -
    /// so once that generation settles and its own [`WriteCache`] is dropped, a read here starts
    /// resolving directly against the committed content it produced instead.
    Chain(Arc<GenerationSlot>),
}

/// Either still being written/settled in memory (or spilled to disk), already committed
/// under a `content_id`, or abandoned - DESIGN-MOUNT-013's per-generation state, transitioning out
/// of `Cache` exactly once, when the background job (DESIGN-MOUNT-006) finishes one way or the
/// other.
enum SlotState {
    Cache(WriteCache),
    Settled {
        content_id: i64,
        size: u64,
        /// The `tree_entries.id` this content actually landed under - what a generation chained
        /// on top of this one must itself re-verify still live before replacing it in turn
        /// (DESIGN-MOUNT-015's fix, [`GenerationSlot::resolve_or_defer`]).
        row_id: i64,
    },
    /// This generation's content was found, at settle-commit time, to no longer be wanted - the
    /// file it belongs to was deleted out from under it (DESIGN-MOUNT-015's fix for its own
    /// "Known limitation": a real `unlink` won a race against this generation's own settle job).
    /// Its own [`WriteCache`] is dropped, same as a `Settled` transition; a read still falls
    /// through to whatever this generation was itself based on ([`GenerationSlot::base`]), as if
    /// it had never written anything at all - correct for a still-open, later generation chained
    /// on top of it (DESIGN-MOUNT-013), which never itself asked to be deleted.
    Abandoned,
}

/// What committing a generation's own content should target, resolved from its immediate
/// predecessor in the chain (DESIGN-MOUNT-013) - [`GenerationSlot::resolve_or_defer`]'s own
/// result, delivered to a [`Continuation`] either immediately or once that predecessor reaches a
/// terminal state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainTarget {
    /// The id to re-verify live and replace - either a first generation's own base row, or (for a
    /// chained one) whatever row its immediate predecessor's own settling actually produced.
    /// Re-verified again regardless of which: it may have been renamed, or even deleted, in the
    /// time since.
    RowId(i64),
    /// The predecessor was itself abandoned (transitively, all the way down the chain, however
    /// deep) - there is nothing this generation's own content could ever replace either.
    Abandoned,
}

/// Runs once a generation's [`ChainTarget`] becomes known - see
/// [`GenerationSlot::resolve_or_defer`]. `Send` because it may run on a different thread than the
/// one that registered it (whichever settle job happens to drive the predecessor to a terminal
/// state); never blocks the thread that registers it, so a chain of any depth can never deadlock a
/// job pool with only a few worker threads.
type Continuation = Box<dyn FnOnce(ChainTarget) + Send>;

/// [`GenerationSlot`]'s mutex-guarded state. `waiters` lives alongside `state`, under the same
/// lock, so registering one (while still `Cache`) and transitioning out of `Cache` can never race
/// each other into a lost wakeup - both always happen atomically together.
struct Inner {
    state: SlotState,
    waiters: Vec<Continuation>,
}

/// One generation in a file's write-cache chain (DESIGN-MOUNT-013). Shared via [`Arc`]: a newer
/// generation's [`Base::Chain`] keeps an older, still-settling generation alive only for as long
/// as something still needs it; once settled or abandoned, `state` drops the [`WriteCache`] and
/// keeps only what a later generation's own fallback still needs.
pub struct GenerationSlot {
    inner: Mutex<Inner>,
    base: Base,
    /// `Some(file_id)` when this is the very first generation for a file this session's own
    /// `create()` call inserted with the canonical empty content, still untouched - DESIGN-MOUNT-016's
    /// eligibility for a settle job to hard-delete that row instead of historizing it. `file_id`
    /// doubles as the exact row id a settle job must find still live before doing so:
    /// `tree_entries.id` is `AUTOINCREMENT`, so no later row can ever reuse it, meaning "still
    /// live" already proves "still holds its original content, untouched".
    collapsible_placeholder_id: Option<i64>,
    /// `Some(file_id)` whenever this is a file's very first generation this session
    /// (`Base::Content`, whether or not it is also `collapsible_placeholder_id`) - the id
    /// [`Self::resolve_or_defer`] resolves to immediately, with nothing to wait on. `None` for a
    /// chained (second-or-later) generation, whose own target is only known once its immediate
    /// predecessor resolves its own.
    base_row_id: Option<i64>,
}

impl GenerationSlot {
    fn new(
        cache: WriteCache,
        base: Base,
        collapsible_placeholder_id: Option<i64>,
        base_row_id: Option<i64>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                state: SlotState::Cache(cache),
                waiters: Vec::new(),
            }),
            base,
            collapsible_placeholder_id,
            base_row_id,
        })
    }

    /// See the field doc comment - DESIGN-MOUNT-016.
    pub fn collapsible_placeholder_id(&self) -> Option<i64> {
        self.collapsible_placeholder_id
    }

    /// Resolves what committing this generation's own content should target, or arranges for
    /// `continuation` to run later with that target once it becomes known - DESIGN-MOUNT-015's
    /// fix, generalized to a chain of any depth rather than only a file's first generation.
    ///
    /// Runs `continuation` immediately, inline, in two cases: a first generation (`Base::Content`)
    /// always resolves to its own `base_row_id` right away, with nothing to wait on; a chained
    /// generation resolves immediately too, if its immediate predecessor has already reached a
    /// terminal state by the time this is called. Otherwise (a chained generation whose
    /// predecessor is still being written or settled) queues `continuation` to run later,
    /// synchronously, from whichever thread eventually drives that predecessor to a terminal state
    /// ([`Self::mark_settled`]/[`Self::mark_abandoned`]) - never by blocking the calling thread, so
    /// one generation's settle job waiting on another's can never deadlock a pool backed by only a
    /// few worker threads.
    pub fn resolve_or_defer(&self, continuation: Continuation) {
        match &self.base {
            Base::Content(_) => {
                let base_row_id = self
                    .base_row_id
                    .expect("Base::Content always carries a base_row_id");
                continuation(ChainTarget::RowId(base_row_id));
            }
            Base::Chain(previous) => previous.on_terminal(continuation),
        }
    }

    /// Runs `continuation` with this generation's own resulting [`ChainTarget`] once it reaches a
    /// terminal state - immediately, inline, if it already has by the time this is called; queued
    /// otherwise, to run later from [`Self::mark_settled`]/[`Self::mark_abandoned`]. Private: only
    /// ever reached through a *successor's* [`Self::resolve_or_defer`] call, on `previous`.
    fn on_terminal(&self, continuation: Continuation) {
        let mut inner = self.inner.lock().expect("not poisoned");
        match &inner.state {
            SlotState::Settled { row_id, .. } => {
                let target = ChainTarget::RowId(*row_id);
                drop(inner);
                continuation(target);
            }
            SlotState::Abandoned => {
                drop(inner);
                continuation(ChainTarget::Abandoned);
            }
            SlotState::Cache(_) => inner.waiters.push(continuation),
        }
    }

    /// Marks this generation settled under `row_id` - the actual `tree_entries.id` its content
    /// landed under - dropping its [`WriteCache`] (and whatever memory/spill file it was still
    /// holding) and switching subsequent reads over to `content_id` instead. `size` is the
    /// settled content's logical size, needed so a newer generation still chained to this one can
    /// resolve its own base size without this module depending on `crates/db`. Runs every
    /// [`Continuation`] a chained successor may already have registered via
    /// [`Self::resolve_or_defer`], now that `row_id` is known - synchronously, on this same call.
    pub fn mark_settled(&self, content_id: i64, size: u64, row_id: i64) {
        let waiters = {
            let mut inner = self.inner.lock().expect("not poisoned");
            inner.state = SlotState::Settled {
                content_id,
                size,
                row_id,
            };
            std::mem::take(&mut inner.waiters)
        };
        for waiter in waiters {
            waiter(ChainTarget::RowId(row_id));
        }
    }

    /// Marks this generation abandoned - see [`SlotState::Abandoned`]'s own doc comment. The
    /// background job pool calls this instead of [`Self::mark_settled`] when the file this
    /// generation belongs to turned out to have been deleted before it could be committed. Runs
    /// every [`Continuation`] a chained successor may already have registered via
    /// [`Self::resolve_or_defer`], propagating the same abandonment down the chain, synchronously,
    /// on this same call.
    pub fn mark_abandoned(&self) {
        let waiters = {
            let mut inner = self.inner.lock().expect("not poisoned");
            inner.state = SlotState::Abandoned;
            std::mem::take(&mut inner.waiters)
        };
        for waiter in waiters {
            waiter(ChainTarget::Abandoned);
        }
    }

    /// This generation's logical size - what a settle job (DESIGN-MOUNT-006) needs to know how
    /// many bytes [`Self::read`] can cover. `0` once abandoned - nothing left to settle.
    pub fn size(&self) -> u64 {
        match &self.inner.lock().expect("not poisoned").state {
            SlotState::Cache(cache) => cache.size(),
            SlotState::Settled { size, .. } => *size,
            SlotState::Abandoned => 0,
        }
    }

    /// The bytes currently spilled to disk for this generation specifically - `0` once settled or
    /// abandoned, since neither still holds a [`WriteCache`] at all. Test-only: production code
    /// tracks DESIGN-MOUNT-006's `bytesInPersistQueue` backpressure signal at the `JobPool`/
    /// `Settler` level instead (`crate::settle_pool`), not per generation.
    #[cfg(test)]
    pub fn spilled_bytes(&self) -> u64 {
        match &self.inner.lock().expect("not poisoned").state {
            SlotState::Cache(cache) => cache.spilled_bytes(),
            SlotState::Settled { .. } | SlotState::Abandoned => 0,
        }
    }

    /// Reads `len` bytes at `position`, composing through however many older generations this
    /// one's chain still has - see [`read_chain`]. The settle job pool uses this, in windowed
    /// calls covering `[0, self.size())`, to read the complete byte stream a generation needs
    /// chunking and hashing.
    pub fn read(
        &self,
        position: u64,
        len: u32,
        resolve_content: &impl Fn(i64, u64, u32) -> io::Result<Vec<u8>>,
    ) -> io::Result<Vec<u8>> {
        read_chain(self, position, len, resolve_content)
    }
}

/// Reads `len` bytes at `position` from `slot`, composing through however many older generations
/// its chain still has, and finally through `resolve_content` for whichever `content_id` the
/// chain bottoms out at (or an implicit empty file, for a brand new one with no committed content
/// at all).
fn read_chain(
    slot: &GenerationSlot,
    position: u64,
    len: u32,
    resolve_content: &impl Fn(i64, u64, u32) -> io::Result<Vec<u8>>,
) -> io::Result<Vec<u8>> {
    let mut inner = slot.inner.lock().expect("not poisoned");
    match &mut inner.state {
        SlotState::Cache(cache) => cache.read(position, len, |p, l| {
            resolve_base(&slot.base, p, l, resolve_content)
        }),
        SlotState::Settled { content_id, .. } => resolve_content(*content_id, position, len),
        // Nothing this generation itself wrote ever landed anywhere - falls through to whatever
        // it was based on, exactly as if it had never existed (see SlotState::Abandoned's own doc
        // comment).
        SlotState::Abandoned => resolve_base(&slot.base, position, len, resolve_content),
    }
}

fn resolve_base(
    base: &Base,
    position: u64,
    len: u32,
    resolve_content: &impl Fn(i64, u64, u32) -> io::Result<Vec<u8>>,
) -> io::Result<Vec<u8>> {
    match base {
        Base::Content(Some(content_id)) => resolve_content(*content_id, position, len),
        Base::Content(None) => Ok(Vec::new()),
        Base::Chain(previous) => read_chain(previous, position, len, resolve_content),
    }
}

/// One file's open-handle count and write-cache chain state (DESIGN-MOUNT-013).
struct PendingFile {
    handle_count: u32,
    /// The generation currently allowed to receive new writes - `None` once every write-intent
    /// handle that could write to it has been released, even though `latest` still points at it
    /// while it settles.
    writable: Option<Arc<GenerationSlot>>,
    /// The most recently created generation for this file, whether still `writable` or already
    /// handed off and settling - what the *next* generation, if one is ever created, chains
    /// against. Cleared once it is known to have settled and no handle is open, so the registry
    /// does not keep an entry around forever for a file nothing references anymore.
    latest: Option<Arc<GenerationSlot>>,
    /// Set only by [`PendingFiles::open_freshly_created`] - DESIGN-MOUNT-016's eligibility marker,
    /// consulted only while `latest` is still `None` (the file's very first generation this
    /// session). Left `true` afterward; harmless, since nothing consults it again once a first
    /// generation already exists.
    created_this_session_placeholder: bool,
}

/// Registry of every file with at least one write-intent handle open, or at least one background
/// settle job still in flight, this mount session - keyed by file identity (a `tree_entries.id`),
/// per DESIGN-MOUNT-007's "looked up by file identity, not by open handle".
#[derive(Default)]
pub struct PendingFiles {
    inner: Mutex<HashMap<i64, PendingFile>>,
}

/// What [`PendingFiles::write`]/[`PendingFiles::truncate`] need to create a file's very first
/// generation this session - grouped into one type since it is only ever consulted together, and
/// only that first time; every later generation reuses its predecessor's own size and needs none
/// of this.
pub struct NewGeneration<'a> {
    pub budget: &'a Arc<MemoryBudget>,
    pub temp_dir: &'a Path,
    /// The file's committed content at the moment this session's first generation for it
    /// is created - `None` for a brand new file with nothing committed yet.
    pub base_content_id: Option<i64>,
    pub base_size: u64,
}

/// Whether `slot` has reached a terminal state (settled or abandoned) - either way, nothing still
/// needs it kept alive in the registry once no handle references it any more.
fn is_terminal(slot: &GenerationSlot) -> bool {
    matches!(
        slot.inner.lock().expect("not poisoned").state,
        SlotState::Settled { .. } | SlotState::Abandoned
    )
}

impl PendingFiles {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a fresh write-intent open on `file_id`, bumping its handle count. Does not by
    /// itself create a write cache - one is only created lazily, on the first `write`/`truncate`
    /// call, so a handle opened for writing but never actually written to costs nothing beyond
    /// this count.
    pub fn open(&self, file_id: i64) {
        let mut inner = self.inner.lock().expect("not poisoned");
        inner
            .entry(file_id)
            .or_insert(PendingFile {
                handle_count: 0,
                writable: None,
                latest: None,
                created_this_session_placeholder: false,
            })
            .handle_count += 1;
    }

    /// Like [`Self::open`], but also marks `file_id` as this session's own freshly created
    /// placeholder (DESIGN-MOUNT-016) - only `create()` should call this, right after settling
    /// the file's canonical empty content and before returning a handle to any caller.
    pub fn open_freshly_created(&self, file_id: i64) {
        let mut inner = self.inner.lock().expect("not poisoned");
        let entry = inner.entry(file_id).or_insert(PendingFile {
            handle_count: 0,
            writable: None,
            latest: None,
            created_this_session_placeholder: false,
        });
        entry.handle_count += 1;
        entry.created_this_session_placeholder = true;
    }

    /// Releases one write-intent handle on `file_id`. If this was the last one and it leaves
    /// behind a generation that was still receiving writes, that generation is handed to the
    /// caller (destined for DESIGN-MOUNT-006's background job pool) - a later write-intent open
    /// on the same file starts a brand new generation immediately (DESIGN-MOUNT-013), chained to
    /// this one rather than blocking on it.
    pub fn release(&self, file_id: i64) -> Option<Arc<GenerationSlot>> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let entry = inner.get_mut(&file_id)?;
        entry.handle_count = entry
            .handle_count
            .checked_sub(1)
            .expect("release without a matching open");
        let handed_off = if entry.handle_count == 0 {
            entry.writable.take()
        } else {
            None
        };
        if entry.handle_count == 0 {
            if entry.latest.as_ref().is_some_and(|s| is_terminal(s)) {
                entry.latest = None;
            }
            if entry.writable.is_none() && entry.latest.is_none() {
                inner.remove(&file_id);
            }
        }
        handed_off
    }

    /// The current logical size of `file_id`'s pending write-cache chain, if it has one - `None`
    /// when nothing is pending, meaning the caller should use the committed size instead
    /// (DESIGN-MOUNT-007/013's same-session visibility, extended to `getattr`). Also `None` for an
    /// abandoned generation ([`SlotState::Abandoned`]) - it never had a logical size of its own
    /// worth reporting, and the committed size (whatever the file held before the
    /// abandoned write) is the correct answer instead.
    pub fn current_size(&self, file_id: i64) -> Option<u64> {
        let inner = self.inner.lock().expect("not poisoned");
        let slot = inner.get(&file_id)?.latest.as_ref()?;
        match &slot.inner.lock().expect("not poisoned").state {
            SlotState::Abandoned => None,
            SlotState::Cache(cache) => Some(cache.size()),
            SlotState::Settled { size, .. } => Some(*size),
        }
    }

    /// The bytes currently spilled to disk for `file_id`'s still-writable generation - `0` if it
    /// has none, or nothing has spilled. Test-only, mirroring
    /// [`GenerationSlot::spilled_bytes`]: lets a test confirm whether a write needed to spill
    /// without reaching into `DedupFs`'s own private fields.
    #[cfg(test)]
    pub fn spilled_bytes(&self, file_id: i64) -> u64 {
        let inner = self.inner.lock().expect("not poisoned");
        inner
            .get(&file_id)
            .and_then(|entry| entry.writable.as_ref())
            .map_or(0, |slot| slot.spilled_bytes())
    }

    /// Whether `file_id` currently has a generation still accepting writes. A caller about to
    /// call [`Self::write`]/[`Self::truncate`] can check this first to skip resolving the file's
    /// committed content when it will not actually be needed - `new_generation`'s
    /// `base_content_id`/`base_size` are consulted only the first time a generation is created.
    pub fn has_writable(&self, file_id: i64) -> bool {
        let inner = self.inner.lock().expect("not poisoned");
        inner
            .get(&file_id)
            .is_some_and(|entry| entry.writable.is_some())
    }

    /// Writes `data` at `position` for `file_id`, creating a new writable generation first if
    /// none exists yet - either the file's first write this session, or every previous
    /// write-intent handle already released. `new_generation` describes the file's
    /// committed content, consulted only the very first time this session creates a generation
    /// for this file; every later generation chains to the one before it instead.
    pub fn write(
        &self,
        file_id: i64,
        position: u64,
        data: &[u8],
        new_generation: NewGeneration<'_>,
    ) -> io::Result<()> {
        let slot = self.writable_generation(file_id, new_generation);
        let mut inner = slot.inner.lock().expect("not poisoned");
        match &mut inner.state {
            SlotState::Cache(cache) => cache.write(position, data),
            SlotState::Settled { .. } | SlotState::Abandoned => {
                unreachable!("a writable generation is always Cache until it is released")
            }
        }
    }

    /// Truncates `file_id`'s writable generation to `new_size`, creating one first if none exists
    /// yet - see [`Self::write`].
    pub fn truncate(&self, file_id: i64, new_size: u64, new_generation: NewGeneration<'_>) {
        let slot = self.writable_generation(file_id, new_generation);
        let mut inner = slot.inner.lock().expect("not poisoned");
        match &mut inner.state {
            SlotState::Cache(cache) => cache.truncate(new_size),
            SlotState::Settled { .. } | SlotState::Abandoned => {
                unreachable!("a writable generation is always Cache until it is released")
            }
        }
    }

    fn writable_generation(
        &self,
        file_id: i64,
        new_generation: NewGeneration<'_>,
    ) -> Arc<GenerationSlot> {
        let mut inner = self.inner.lock().expect("not poisoned");
        let entry = inner.entry(file_id).or_insert(PendingFile {
            handle_count: 0,
            writable: None,
            latest: None,
            created_this_session_placeholder: false,
        });
        if let Some(writable) = &entry.writable {
            return Arc::clone(writable);
        }
        let (base, size, collapsible_placeholder_id, base_row_id) = match &entry.latest {
            Some(previous) => (
                Base::Chain(Arc::clone(previous)),
                previous.size(),
                None,
                None,
            ),
            None => (
                Base::Content(new_generation.base_content_id),
                new_generation.base_size,
                entry.created_this_session_placeholder.then_some(file_id),
                Some(file_id),
            ),
        };
        let cache = WriteCache::new(
            new_generation.temp_dir,
            Arc::clone(new_generation.budget),
            size,
        );
        let slot = GenerationSlot::new(cache, base, collapsible_placeholder_id, base_row_id);
        entry.latest = Some(Arc::clone(&slot));
        entry.writable = Some(Arc::clone(&slot));
        slot
    }

    /// Reads `len` bytes at `position` for `file_id` through its write-cache chain, if it has
    /// one - `None` when nothing is pending for this file at all, meaning the caller should read
    /// the committed content directly instead. Sees every generation still in the chain,
    /// not only a currently-writable one, per DESIGN-MOUNT-007's whole-window same-session
    /// visibility.
    pub fn read(
        &self,
        file_id: i64,
        position: u64,
        len: u32,
        resolve_content: &impl Fn(i64, u64, u32) -> io::Result<Vec<u8>>,
    ) -> Option<io::Result<Vec<u8>>> {
        let slot = {
            let inner = self.inner.lock().expect("not poisoned");
            let latest = inner.get(&file_id)?.latest.as_ref()?;
            Arc::clone(latest)
        };
        Some(read_chain(&slot, position, len, resolve_content))
    }
}

#[cfg(test)]
impl PendingFiles {
    fn len(&self) -> usize {
        self.inner.lock().expect("not poisoned").len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn no_content(_content_id: i64, _pos: u64, _len: u32) -> io::Result<Vec<u8>> {
        panic!("resolve_content must not be called when nothing is committed yet")
    }

    fn budget_and_dir() -> (Arc<MemoryBudget>, tempfile::TempDir) {
        (
            Arc::new(MemoryBudget::new(1000)),
            tempfile::tempdir().unwrap(),
        )
    }

    /// None of these tests starts from a committed file, so `base_content_id` is always
    /// `None` here - only `base_size` (the size DESIGN-MOUNT-013's very first generation for a
    /// file needs, e.g. for a `truncate` up-front on an empty file) varies.
    fn params<'a>(
        budget: &'a Arc<MemoryBudget>,
        temp_dir: &'a std::path::Path,
        base_size: u64,
    ) -> NewGeneration<'a> {
        NewGeneration {
            budget,
            temp_dir,
            base_content_id: None,
            base_size,
        }
    }

    /// Registers `continuation` via `resolve_or_defer` and returns a channel receiver yielding
    /// its `ChainTarget` once run - lets a test observe whether/when it actually ran without
    /// hand-rolling a `Mutex<Option<_>>` each time.
    fn capture_target(slot: &GenerationSlot) -> mpsc::Receiver<ChainTarget> {
        let (tx, rx) = mpsc::channel();
        slot.resolve_or_defer(Box::new(move |target| tx.send(target).unwrap()));
        rx
    }

    #[test]
    fn a_write_creates_a_writable_generation_lazily_and_reads_it_back() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"hello", params(&budget, dir.path(), 0))
            .unwrap();
        let data = registry.read(1, 0, 5, &no_content).unwrap().unwrap();
        assert_eq!(data, b"hello");
    }

    #[test]
    fn reading_a_file_with_nothing_pending_returns_none() {
        let registry = PendingFiles::new();
        assert!(registry.read(42, 0, 1, &no_content).is_none());
    }

    #[test]
    fn release_keeps_the_generation_readable_while_it_still_settles() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"hi", params(&budget, dir.path(), 0))
            .unwrap();
        let handed_off = registry.release(1);
        assert!(handed_off.is_some());
        // DESIGN-MOUNT-007: still visible this session even though every handle is closed and
        // the background job (not modeled in this test) has not run yet.
        let data = registry.read(1, 0, 2, &no_content).unwrap().unwrap();
        assert_eq!(data, b"hi");
    }

    #[test]
    fn an_abandoned_generation_of_a_new_file_reads_as_empty() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"hello", params(&budget, dir.path(), 0))
            .unwrap();
        registry.release(1).unwrap().mark_abandoned();
        let data = registry.read(1, 0, 5, &no_content).unwrap().unwrap();
        assert_eq!(data, b"");
    }

    #[test]
    fn a_settled_generation_is_forgotten_once_released_again() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"hi", params(&budget, dir.path(), 0))
            .unwrap();
        let settling = registry.release(1).unwrap();
        assert_eq!(
            registry.len(),
            1,
            "kept while the generation is still settling"
        );

        settling.mark_settled(7, 2, 99);
        // Cleanup happens lazily, on the registry's next touch for this file - here, a read-only
        // open/release cycle that creates no new generation of its own - not the instant
        // `mark_settled` runs, which does not go through the registry at all.
        registry.open(1);
        registry.release(1);
        assert_eq!(
            registry.len(),
            0,
            "forgotten once nothing needs the settled generation anymore"
        );
    }

    #[test]
    fn an_abandoned_generation_is_forgotten_the_same_way_a_settled_one_is() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"hi", params(&budget, dir.path(), 0))
            .unwrap();
        let abandoned = registry.release(1).unwrap();
        abandoned.mark_abandoned();

        registry.open(1);
        registry.release(1);
        assert_eq!(
            registry.len(),
            0,
            "an abandoned generation must not linger in the registry forever - otherwise a later \
             open of the same (now soft-deleted) id could see its stale, never-committed content"
        );
    }

    #[test]
    fn open_freshly_created_marks_the_first_generation_as_collapsible() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open_freshly_created(1);
        registry
            .write(1, 0, b"hello", params(&budget, dir.path(), 0))
            .unwrap();
        let generation = registry.release(1).unwrap();
        assert_eq!(generation.collapsible_placeholder_id(), Some(1));
    }

    #[test]
    fn an_ordinary_open_never_marks_a_generation_as_collapsible() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"hello", params(&budget, dir.path(), 0))
            .unwrap();
        let generation = registry.release(1).unwrap();
        assert_eq!(generation.collapsible_placeholder_id(), None);
    }

    #[test]
    fn a_chained_second_generation_is_never_collapsible_even_after_open_freshly_created() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open_freshly_created(1);
        registry
            .write(1, 0, b"one", params(&budget, dir.path(), 0))
            .unwrap();
        let first = registry.release(1).unwrap();
        assert_eq!(first.collapsible_placeholder_id(), Some(1));

        // A second write-intent open (even after the same freshly-created file) always chains -
        // DESIGN-MOUNT-016 only ever applies to a file's very first generation.
        registry.open(1);
        registry
            .write(1, 0, b"two", params(&budget, dir.path(), 3))
            .unwrap();
        let second = registry.release(1).unwrap();
        assert_eq!(second.collapsible_placeholder_id(), None);
    }

    #[test]
    fn an_abandoned_generation_reports_no_pending_size_and_falls_through_to_its_base_on_read() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(
                1,
                0,
                b"hello",
                NewGeneration {
                    budget: &budget,
                    temp_dir: dir.path(),
                    base_content_id: Some(42),
                    base_size: 3,
                },
            )
            .unwrap();
        let generation = registry.release(1).unwrap();
        assert_eq!(registry.current_size(1), Some(5));

        generation.mark_abandoned();

        assert_eq!(
            registry.current_size(1),
            None,
            "an abandoned generation must not report a stale in-memory size - callers should fall \
             back to whatever the file actually still holds"
        );
        let resolve_original_content = |content_id: i64, _pos: u64, len: u32| {
            assert_eq!(
                content_id, 42,
                "must fall through to this generation's own base"
            );
            Ok(vec![b'X'; len as usize])
        };
        let data = registry
            .read(1, 0, 3, &resolve_original_content)
            .unwrap()
            .unwrap();
        assert_eq!(data, b"XXX");
    }

    #[test]
    fn a_later_generation_chained_to_an_abandoned_one_still_reads_through_its_own_base() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(
                1,
                0,
                b"0123456789",
                NewGeneration {
                    budget: &budget,
                    temp_dir: dir.path(),
                    base_content_id: Some(42),
                    base_size: 10,
                },
            )
            .unwrap();
        let first = registry.release(1).unwrap();

        // Chains to `first` - still not settled, so this write does not know yet that `first` is
        // about to be abandoned.
        registry.open(1);
        registry
            .write(1, 2, b"XX", params(&budget, dir.path(), 10))
            .unwrap();

        first.mark_abandoned();

        // Bytes the second generation never itself touched fall through past the abandoned first
        // generation to what it was based on - not to its (discarded) written content.
        let resolve_original_content = |content_id: i64, pos: u64, len: u32| {
            assert_eq!(content_id, 42);
            Ok((pos..pos + u64::from(len))
                .map(|p| b'A' + p as u8)
                .collect())
        };
        let data = registry
            .read(1, 0, 10, &resolve_original_content)
            .unwrap()
            .unwrap();
        let mut expected: Vec<u8> = vec![b'A', b'A' + 1];
        expected.extend(b"XX");
        expected.extend((4u8..10).map(|p| b'A' + p));
        assert_eq!(data, expected);
    }

    #[test]
    fn release_with_more_than_one_handle_open_keeps_the_generation_writable() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry.open(1);
        registry
            .write(1, 0, b"hi", params(&budget, dir.path(), 0))
            .unwrap();
        assert!(registry.release(1).is_none());
        // Still pending - the second handle is still open, and a further write must still land
        // on the same generation, not create a new one chained to itself.
        registry
            .write(1, 2, b"!!", params(&budget, dir.path(), 0))
            .unwrap();
        let data = registry.read(1, 0, 4, &no_content).unwrap().unwrap();
        assert_eq!(data, b"hi!!");
    }

    #[test]
    fn current_size_and_has_writable_reflect_the_generation_lifecycle() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        assert_eq!(registry.current_size(1), None);
        assert!(!registry.has_writable(1));

        registry.open(1);
        registry
            .write(1, 0, b"hello", params(&budget, dir.path(), 0))
            .unwrap();
        assert_eq!(registry.current_size(1), Some(5));
        assert!(registry.has_writable(1));

        let settling = registry.release(1).unwrap();
        // Released - still readable/sized (DESIGN-MOUNT-007), but no longer writable.
        assert_eq!(registry.current_size(1), Some(5));
        assert!(!registry.has_writable(1));
        settling.mark_settled(1, 5, 99);
    }

    #[test]
    fn a_fresh_write_after_release_creates_a_new_generation_chained_to_the_settling_one() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();

        registry.open(1);
        registry
            .write(1, 0, b"0123456789", params(&budget, dir.path(), 0))
            .unwrap();
        let settling = registry.release(1).unwrap();

        // A fresh write-intent open does not block on `settling` at all - it can write
        // immediately, even though the previous generation's background job has not run yet.
        registry.open(1);
        registry
            .write(1, 2, b"XX", params(&budget, dir.path(), 10))
            .unwrap();

        // Reading a byte the new generation never touched falls through live to the still-
        // settling previous generation.
        let data = registry.read(1, 0, 10, &no_content).unwrap().unwrap();
        assert_eq!(data, b"01XX456789");

        // Once the old generation settles, the same read now resolves via the committed
        // content instead - proving the fallback is live, not a snapshot taken at creation time.
        settling.mark_settled(99, 10, 999);
        let resolve_from_content = |content_id: i64, pos: u64, len: u32| {
            assert_eq!(content_id, 99);
            Ok((pos..pos + u64::from(len))
                .map(|p| b'A' + p as u8)
                .collect())
        };
        let data = registry
            .read(1, 0, 10, &resolve_from_content)
            .unwrap()
            .unwrap();
        let mut expected = vec![b'A', b'A' + 1, b'X', b'X'];
        expected.extend((4u8..10).map(|p| b'A' + p));
        assert_eq!(data, expected);
    }

    #[test]
    fn a_chain_three_generations_deep_still_composes_correctly() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();

        registry.open(1);
        registry
            .write(1, 0, b"0123456789", params(&budget, dir.path(), 0))
            .unwrap();
        let gen1 = registry.release(1).unwrap();

        registry.open(1);
        registry
            .write(1, 0, b"AA", params(&budget, dir.path(), 10))
            .unwrap();
        let gen2 = registry.release(1).unwrap();

        registry.open(1);
        registry
            .write(1, 4, b"BB", params(&budget, dir.path(), 10))
            .unwrap();

        // Nothing settled yet - reads compose all the way through gen2 and gen1.
        let data = registry.read(1, 0, 10, &no_content).unwrap().unwrap();
        assert_eq!(data, b"AA23BB6789");

        // Settling oldest-first, as a real background pool would - gen2 remains reachable for
        // the third (still open) generation's own fallback.
        gen1.mark_settled(1, 10, 101);
        gen2.mark_settled(2, 10, 102);
        let resolve_settled = |content_id: i64, _pos: u64, len: u32| match content_id {
            2 => Ok(vec![b'2'; len as usize]),
            other => panic!("only gen2 (content_id 2) should ever be asked here: got {other}"),
        };
        // gen2, once settled, fully represents [0,10) on its own (its settling already folded
        // gen1's content in) - so gen1 (content_id 1) is never consulted for this read at all.
        let data = registry.read(1, 0, 10, &resolve_settled).unwrap().unwrap();
        assert_eq!(data, b"2222BB2222");
    }

    #[test]
    fn resolve_or_defer_resolves_a_first_generation_immediately() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(5);
        registry
            .write(5, 0, b"x", params(&budget, dir.path(), 0))
            .unwrap();
        let generation = registry.release(5).unwrap();

        let rx = capture_target(&generation);
        assert_eq!(
            rx.try_recv().unwrap(),
            ChainTarget::RowId(5),
            "a first generation's own base_row_id, with nothing to wait on"
        );
    }

    #[test]
    fn resolve_or_defer_resolves_immediately_once_the_predecessor_is_already_terminal() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"one", params(&budget, dir.path(), 0))
            .unwrap();
        let first = registry.release(1).unwrap();
        first.mark_settled(10, 3, 100);

        registry.open(1);
        registry
            .write(1, 0, b"two", params(&budget, dir.path(), 3))
            .unwrap();
        let second = registry.release(1).unwrap();

        let rx = capture_target(&second);
        assert_eq!(rx.try_recv().unwrap(), ChainTarget::RowId(100));
    }

    #[test]
    fn resolve_or_defer_defers_until_the_predecessor_settles_then_runs_synchronously() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"one", params(&budget, dir.path(), 0))
            .unwrap();
        let first = registry.release(1).unwrap();

        registry.open(1);
        registry
            .write(1, 0, b"two", params(&budget, dir.path(), 3))
            .unwrap();
        let second = registry.release(1).unwrap();

        let rx = capture_target(&second);
        assert!(
            rx.try_recv().is_err(),
            "must not resolve before the predecessor does - nothing to target yet"
        );

        first.mark_settled(10, 3, 100);
        assert_eq!(
            rx.try_recv().unwrap(),
            ChainTarget::RowId(100),
            "resolves synchronously, as part of the predecessor's own mark_settled call"
        );
    }

    #[test]
    fn resolve_or_defer_defers_until_the_predecessor_is_abandoned_then_propagates_that() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"one", params(&budget, dir.path(), 0))
            .unwrap();
        let first = registry.release(1).unwrap();

        registry.open(1);
        registry
            .write(1, 0, b"two", params(&budget, dir.path(), 3))
            .unwrap();
        let second = registry.release(1).unwrap();

        let rx = capture_target(&second);
        first.mark_abandoned();
        assert_eq!(
            rx.try_recv().unwrap(),
            ChainTarget::Abandoned,
            "the whole chain has nothing left to target once its own base is gone"
        );
    }

    #[test]
    fn resolve_or_defer_propagates_abandonment_two_levels_down_a_chain() {
        let (budget, dir) = budget_and_dir();
        let registry = PendingFiles::new();
        registry.open(1);
        registry
            .write(1, 0, b"one", params(&budget, dir.path(), 0))
            .unwrap();
        let first = registry.release(1).unwrap();

        registry.open(1);
        registry
            .write(1, 0, b"two", params(&budget, dir.path(), 3))
            .unwrap();
        let second = registry.release(1).unwrap();

        registry.open(1);
        registry
            .write(1, 0, b"three", params(&budget, dir.path(), 3))
            .unwrap();
        let third = registry.release(1).unwrap();

        // `third`'s own settle job registers against `second` up front, the same way a real one
        // would as soon as its own content finishes settling - well before `second` or `first`
        // has resolved anything.
        let rx = capture_target(&third);

        // `second`'s own settle job resolves its own target too, registering against `first` in
        // turn since `first` is not yet terminal either. Mirrors what `crate::settle_pool::commit`
        // really does once a target resolves: marks `second` abandoned itself, in response - which
        // is what actually drains and notifies `third`'s own waiter, registered above.
        let second_for_continuation = Arc::clone(&second);
        second.resolve_or_defer(Box::new(move |target| {
            assert_eq!(target, ChainTarget::Abandoned);
            second_for_continuation.mark_abandoned();
        }));
        assert!(
            rx.try_recv().is_err(),
            "nothing resolves before first, the chain's own root, does"
        );

        first.mark_abandoned();
        assert_eq!(
            rx.try_recv().unwrap(),
            ChainTarget::Abandoned,
            "first abandoning cascades through second's own continuation to third's"
        );
    }
}
