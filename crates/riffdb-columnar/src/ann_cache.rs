//! Disposable post-admission graph reuse (ADR-0229).
use crate::{
    PrimaryKeyBytes,
    hnsw::{MAX_PARTITIONED_HNSW_ROWS, PartitionedHnswIndex},
};
use riffdb_types::{CanonicalVector, DistanceMetric, EntityVersion, FieldId};
use std::collections::VecDeque;
#[cfg(any(test, feature = "test-fixtures"))]
use std::sync::Mutex;
use std::sync::{
    Arc, RwLock, Weak,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

const MAX_ROWS: usize = MAX_PARTITIONED_HNSW_ROWS;
const MAX_CONTEXT_BYTES: usize = 64 * 1024;
const MEMORY_LIMIT: usize = 512 * 1024 * 1024;
const MAX_READY_GRAPHS: usize = 16;
const MAX_PENDING_GRAPHS: usize = 4;
/// Stack of the one builder thread a population may occupy.
const BUILDER_STACK_BYTES: usize = 256 * 1024;
/// The population and graph owners with their `Arc` counters.
const RETAINED_HEADER_BYTES: usize =
    size_of::<Population>() + size_of::<CachedGraph>() + 4 * size_of::<usize>();
/// Per-row headers beside the owned key and component bytes: the cloned
/// `(key, version)` and vector headers, and the builder's borrowed vector
/// slice entry.
const ROW_HEADER_BYTES: usize = size_of::<(PrimaryKeyBytes, EntityVersion)>()
    + size_of::<CanonicalVector>()
    + size_of::<&CanonicalVector>();
static MEMORY_USED: AtomicUsize = AtomicUsize::new(0);

struct Reservation(usize);
impl Reservation {
    fn acquire(bytes: usize) -> Option<Self> {
        MEMORY_USED
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= MEMORY_LIMIT)
            })
            .ok()?;
        Some(Self(bytes))
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        MEMORY_USED.fetch_sub(self.0, Ordering::Relaxed);
    }
}

pub(crate) struct Population {
    context: Vec<u8>,
    org: Vec<u8>,
    field: FieldId,
    metric: DistanceMetric,
    rows: Vec<(PrimaryKeyBytes, EntityVersion)>,
    vectors: Vec<CanonicalVector>,
    snapshot_pin: Option<Weak<crate::ColumnarSnapshot>>,
    admission_pin: Option<Weak<dyn std::any::Any + Send + Sync>>,
    scanned_rows: u64,
    predicates_empty: bool,
    cancelled: AtomicBool,
    // The graph and all clones share this custody through in-flight searches.
    _reservation: Reservation,
}
#[derive(Clone, Copy)]
pub(crate) struct PopulationView<'a> {
    pub context: &'a [u8],
    pub org: &'a [u8],
    pub field: FieldId,
    pub metric: DistanceMetric,
    pub rows: &'a [(&'a PrimaryKeyBytes, EntityVersion)],
    pub vectors: &'a [&'a CanonicalVector],
    pub snapshot_arc: Option<&'a Arc<crate::ColumnarSnapshot>>,
    pub admission_pin: Option<&'a Arc<dyn std::any::Any + Send + Sync>>,
    pub scanned_rows: u64,
    pub predicates_empty: bool,
}

#[inline]
fn canonical_vectors_equal_bits(lhs: &[f32], rhs: &[f32]) -> bool {
    if lhs.len() != rhs.len() {
        return false;
    }
    let l_chunks = lhs.chunks_exact(8);
    let r_chunks = rhs.chunks_exact(8);
    let l_rem = l_chunks.remainder();
    let r_rem = r_chunks.remainder();
    for (lc, rc) in l_chunks.zip(r_chunks) {
        if lc[0].to_bits() != rc[0].to_bits()
            || lc[1].to_bits() != rc[1].to_bits()
            || lc[2].to_bits() != rc[2].to_bits()
            || lc[3].to_bits() != rc[3].to_bits()
            || lc[4].to_bits() != rc[4].to_bits()
            || lc[5].to_bits() != rc[5].to_bits()
            || lc[6].to_bits() != rc[6].to_bits()
            || lc[7].to_bits() != rc[7].to_bits()
        {
            return false;
        }
    }
    l_rem
        .iter()
        .zip(r_rem.iter())
        .all(|(a, b)| a.to_bits() == b.to_bits())
}

impl Population {
    fn same_scope(&self, view: &PopulationView<'_>) -> bool {
        self.org == view.org && self.field == view.field && self.metric == view.metric
    }

    /// Exact population verification (ADR-0229 decision 2): every binding
    /// byte, admitted key, version and canonical vector.
    fn matches(&self, view: &PopulationView<'_>) -> bool {
        if self.context != view.context
            || self.org != view.org
            || self.field != view.field
            || self.metric != view.metric
            || self.rows.len() != view.rows.len()
            || self.vectors.len() != view.vectors.len()
        {
            return false;
        }
        if !self.rows.iter().zip(view.rows.iter()).all(
            |((lhs_key, lhs_ver), (rhs_key, rhs_ver))| lhs_key == *rhs_key && lhs_ver == rhs_ver,
        ) {
            return false;
        }
        // When both populations were extracted from the exact same live,
        // immutable `Arc<ColumnarSnapshot>` for the same org, field, and
        // ordered `(key, version)` sequence, every canonical vector cell is
        // provably identical in memory without scanning megabytes of floats.
        if let (Some(pinned), Some(view_arc)) = (self.snapshot_pin.as_ref(), view.snapshot_arc)
            && let Some(upgraded) = pinned.upgrade()
            && Arc::ptr_eq(&upgraded, view_arc)
        {
            return true;
        }
        self.vectors
            .iter()
            .zip(view.vectors.iter())
            .all(|(lhs, rhs)| canonical_vectors_equal_bits(lhs.components(), rhs.components()))
    }

    fn retain(view: &PopulationView<'_>) -> Option<Arc<Self>> {
        if view.vectors.is_empty()
            || view.vectors.len() > MAX_ROWS
            || view.rows.len() != view.vectors.len()
            || view.context.len() > MAX_CONTEXT_BYTES
            || view.org.len() > MAX_CONTEXT_BYTES
        {
            return None;
        }
        // P-13: reserve a true upper bound of what this population and its
        // graph allocate, derived from the types rather than a per-node guess.
        // The graph keeps at most 16 neighbours per node on every layer
        // (layer 0 included) with list capacity bounded at 17, and a node
        // occupies one to nine layers as a pure function of its index, so the
        // graph term is exact in the layer count and strictly increasing in
        // the row count. Every other term is a sum of per-row sizes, so the
        // reservation never drops as a population grows.
        let rows = view.vectors.len();
        let mut bytes = BUILDER_STACK_BYTES
            .checked_add(RETAINED_HEADER_BYTES)?
            .checked_add(view.context.len())?
            .checked_add(view.org.len())?
            .checked_add(PartitionedHnswIndex::retained_bytes_upper_bound(rows)?)?
            .checked_add(PartitionedHnswIndex::build_scratch_bytes_upper_bound(rows)?)?
            .checked_add(rows.checked_mul(ROW_HEADER_BYTES)?)?;
        for ((key, _), vector) in view.rows.iter().zip(view.vectors) {
            bytes = bytes
                .checked_add(key.as_bytes().len())?
                .checked_add(vector.components().len().checked_mul(size_of::<f32>())?)?;
        }
        let reservation = Reservation::acquire(bytes)?;
        Some(Arc::new(Self {
            context: view.context.to_vec(),
            org: view.org.to_vec(),
            field: view.field,
            metric: view.metric,
            rows: view
                .rows
                .iter()
                .map(|(key, version)| ((*key).clone(), *version))
                .collect(),
            vectors: view
                .vectors
                .iter()
                .map(|vec_val| (*vec_val).clone())
                .collect(),
            snapshot_pin: view.snapshot_arc.map(Arc::downgrade),
            admission_pin: view.admission_pin.map(Arc::downgrade),
            scanned_rows: view.scanned_rows,
            predicates_empty: view.predicates_empty,
            cancelled: AtomicBool::new(false),
            _reservation: reservation,
        }))
    }
}

/// The same-scope cache entries one lookup observed under the mutex.
struct ScopeObservation {
    ready: Option<Arc<CachedGraph>>,
    active: Option<Arc<Population>>,
    pending: Option<Arc<Population>>,
}
impl ScopeObservation {
    /// Selects the newest same-scope entries under a shared read lock so
    /// concurrent warm queries never contend on an exclusive lock.
    fn observe(state: &State, view: &PopulationView<'_>) -> Self {
        Self {
            ready: Self::ready_in_scope(state, view).cloned(),
            active: Self::active_in_scope(state, view).cloned(),
            pending: Self::pending_in_scope(state, view).cloned(),
        }
    }

    fn ready_in_scope<'s>(
        state: &'s State,
        view: &PopulationView<'_>,
    ) -> Option<&'s Arc<CachedGraph>> {
        state
            .ready
            .iter()
            .rev()
            .find(|graph| graph.population.same_scope(view))
    }

    fn active_in_scope<'s>(
        state: &'s State,
        view: &PopulationView<'_>,
    ) -> Option<&'s Arc<Population>> {
        state
            .active
            .as_ref()
            .filter(|active| active.same_scope(view))
    }

    fn pending_in_scope<'s>(
        state: &'s State,
        view: &PopulationView<'_>,
    ) -> Option<&'s Arc<Population>> {
        state
            .pending
            .iter()
            .rev()
            .find(|queued| queued.same_scope(view))
    }

    /// Populations whose graph may still be installed. A cancelled build
    /// installs nothing, so it does not stand in for this population.
    fn building(&self) -> impl Iterator<Item = &Arc<Population>> {
        self.active
            .iter()
            .filter(|active| !active.cancelled.load(Ordering::Acquire))
            .chain(self.pending.iter())
    }

    /// Whether the same-scope entries are still exactly those observed.
    fn is_current(&self, state: &State, view: &PopulationView<'_>) -> bool {
        fn same<T>(current: Option<&Arc<T>>, observed: Option<&Arc<T>>) -> bool {
            match (current, observed) {
                (None, None) => true,
                (Some(current), Some(observed)) => Arc::ptr_eq(current, observed),
                _ => false,
            }
        }
        same(Self::ready_in_scope(state, view), self.ready.as_ref())
            && same(Self::active_in_scope(state, view), self.active.as_ref())
            && same(Self::pending_in_scope(state, view), self.pending.as_ref())
    }
}

pub(crate) struct CachedGraph {
    pub index: PartitionedHnswIndex,
    population: Arc<Population>,
    #[cfg(test)]
    pub(crate) build_distances: usize,
}

impl CachedGraph {
    #[inline]
    pub(crate) fn rows(&self) -> &[(PrimaryKeyBytes, EntityVersion)] {
        &self.population.rows
    }

    #[inline]
    pub(crate) fn vectors(&self) -> &[CanonicalVector] {
        &self.population.vectors
    }

    #[inline]
    pub(crate) fn scanned_rows(&self) -> u64 {
        self.population.scanned_rows
    }
}
#[derive(Default)]
struct State {
    active: Option<Arc<Population>>,
    pending: VecDeque<Arc<Population>>,
    ready: VecDeque<Arc<CachedGraph>>,
}
struct Shared {
    state: RwLock<State>,
    #[cfg(any(test, feature = "test-fixtures"))]
    idle_mutex: Mutex<()>,
    #[cfg(any(test, feature = "test-fixtures"))]
    idle: std::sync::Condvar,
    #[cfg(test)]
    hooks: Mutex<Option<Arc<TestHooks>>>,
    #[cfg(test)]
    builds: AtomicUsize,
    #[cfg(test)]
    refuse: std::sync::atomic::AtomicBool,
}
#[cfg(test)]
struct TestHooks {
    started: std::sync::mpsc::Sender<()>,
    resume: Mutex<std::sync::mpsc::Receiver<()>>,
    finished: std::sync::mpsc::Sender<()>,
}

/// Bounded memory-only graph owner for one immutable provider generation.
///
/// Callers still perform admission on every query. A provider must drop this
/// owner when its generation is invalidated; builders hold only a weak owner.
/// No application can supply topology or turn a cache hit into admission proof.
pub struct NearestGraphCache {
    shared: Arc<Shared>,
}
impl Default for NearestGraphCache {
    fn default() -> Self {
        Self {
            shared: Arc::new(Shared {
                state: RwLock::new(State::default()),
                #[cfg(any(test, feature = "test-fixtures"))]
                idle_mutex: Mutex::new(()),
                #[cfg(any(test, feature = "test-fixtures"))]
                idle: std::sync::Condvar::new(),
                #[cfg(test)]
                hooks: Mutex::new(None),
                #[cfg(test)]
                builds: AtomicUsize::new(0),
                #[cfg(test)]
                refuse: std::sync::atomic::AtomicBool::new(false),
            }),
        }
    }
}
impl NearestGraphCache {
    /// Constructs an empty generation-local cache. Reopening always starts cold.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Constant-time lookup for an already-ready graph over the exact same
    /// pinned immutable snapshot and unprotected admission set, avoiding a
    /// full org-partition scan and 2,000-row vector/key re-collection on warm
    /// queries while preserving exact ADR-0229 population identity.
    pub(crate) fn lookup_ready_pinned(
        &self,
        context: &[u8],
        org: &[u8],
        field: FieldId,
        metric: DistanceMetric,
        snapshot_arc: &Arc<crate::ColumnarSnapshot>,
        admission_pin: &Arc<dyn std::any::Any + Send + Sync>,
    ) -> Option<Arc<CachedGraph>> {
        let state = self.shared.state.try_read().ok()?;
        let graph = state.ready.iter().rev().find(|graph| {
            let pop = &graph.population;
            pop.predicates_empty
                && pop.field == field
                && pop.metric == metric
                && pop.org.as_slice() == org
                && pop.context.as_slice() == context
                && pop
                    .snapshot_pin
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .is_some_and(|pinned| Arc::ptr_eq(&pinned, snapshot_arc))
                && pop
                    .admission_pin
                    .as_ref()
                    .and_then(Weak::upgrade)
                    .is_some_and(|pinned| Arc::ptr_eq(&pinned, admission_pin))
        })?;
        Some(Arc::clone(graph))
    }

    pub(crate) fn lookup_or_offer(&self, view: PopulationView<'_>) -> Option<Arc<CachedGraph>> {
        // Offering supersedes every same-scope (org, field, metric) graph and
        // population, so the cache holds at most one ready graph, one build
        // and one queued population per scope. Warm lookup takes a shared read
        // lock so concurrent readers never contend or fall back to exact scans,
        // then verifies the population outside the lock (ADR-0229 decision 2).
        let observed = {
            // Busy or poisoned optimization state never delays the exact path.
            let Ok(state) = self.shared.state.try_read() else {
                return None;
            };
            ScopeObservation::observe(&state, &view)
        };
        if let Some(graph) = &observed.ready
            && graph.population.matches(&view)
        {
            return observed.ready;
        }
        if observed
            .building()
            .any(|population| population.matches(&view))
        {
            return None;
        }
        #[cfg(test)]
        if self.shared.refuse.load(Ordering::Relaxed) {
            return None;
        }
        // Retain (and clone vectors/keys) completely outside the cache lock (P-13).
        let population = Population::retain(&view)?;
        let Ok(mut state) = self.shared.state.try_write() else {
            return None;
        };
        // The same-scope entries were compared with this population outside
        // the mutex. If any changed meanwhile, a concurrent query offered or a
        // build finished; skip this offer rather than supersede work it never
        // compared. `observed` keeps every compared entry alive, so no other
        // entry can reuse its address.
        if !observed.is_current(&state, &view) {
            return None;
        }
        // Supersede any stale ready/pending/active work for the SAME (org, field, metric)
        // scope while keeping unrelated tenants warm in the bounded LRU (P-13).
        state
            .ready
            .retain(|graph| !graph.population.same_scope(&view));
        state.pending.retain(|queued| !queued.same_scope(&view));
        if let Some(active) = state.active.as_ref()
            && active.same_scope(&view)
        {
            active.cancelled.store(true, Ordering::Release);
        }
        if state.active.is_some() {
            if state.pending.len() >= MAX_PENDING_GRAPHS {
                state.pending.pop_front();
            }
            state.pending.push_back(population);
            return None;
        }
        state.active = Some(Arc::clone(&population));
        let owner = Arc::downgrade(&self.shared);
        let spawned = std::thread::Builder::new()
            .name("riffdb-ann-build".into())
            .stack_size(BUILDER_STACK_BYTES)
            .spawn(move || build_loop(owner, population));
        if spawned.is_err() {
            state.active = None;
        }
        None
    }

    #[cfg(test)]
    pub(crate) fn refuse_memory(&self) {
        self.shared.refuse.store(true, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn retained_allocation_ledger(&self) -> usize {
        let state = self.shared.state.read().unwrap();
        state
            .ready
            .iter()
            .map(|graph| {
                // Graph/population Arcs, context/org/row/vector buffers, and each
                // owned key/vector buffer. This excludes allocator metadata and
                // transient query/build allocations; it is not an allocator hook.
                6 + graph.population.rows.len() * 2 + graph.index.retained_buffer_allocations()
            })
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn test_stats(&self) -> (usize, usize, usize) {
        let state = self.shared.state.read().unwrap();
        (
            self.shared.builds.load(Ordering::Relaxed),
            state.ready.back().map_or(0, |g| g.build_distances),
            state
                .ready
                .iter()
                .map(|g| g.population._reservation.0)
                .sum(),
        )
    }

    /// Blocks until no graph build is active or queued (fixtures only).
    ///
    /// # Panics
    ///
    /// Panics when the builder does not go idle within the fixture bound.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn wait_for_idle(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        let mut guard = self.shared.idle_mutex.lock().unwrap();
        while self.shared.state.read().unwrap().active.is_some() {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            assert!(!remaining.is_zero(), "graph builder did not go idle");
            let (next_guard, timeout) = self.shared.idle.wait_timeout(guard, remaining).unwrap();
            guard = next_guard;
            if timeout.timed_out() {
                assert!(self.shared.state.read().unwrap().active.is_none());
            }
        }
    }

    /// The memory accounting of every ready graph, oldest first (fixtures only).
    ///
    /// # Panics
    ///
    /// Panics when the cache state is poisoned.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub fn ready_graph_memory(&self) -> Vec<ReadyGraphMemory> {
        let state = self.shared.state.read().unwrap();
        state
            .ready
            .iter()
            .map(|graph| ReadyGraphMemory {
                rows: graph.population.rows.len(),
                shards: graph.index.shard_count(),
                reserved_bytes: graph.population._reservation.0,
                measured_bytes: measured_graph_bytes(&graph.population, &graph.index),
            })
            .collect()
    }
}

/// What one ready graph reserved against the cache memory limit and what it
/// measurably allocates (fixtures only).
#[cfg(any(test, feature = "test-fixtures"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadyGraphMemory {
    /// Rows of the retained population.
    pub rows: usize,
    /// Shards of its graph.
    pub shards: usize,
    /// Bytes reserved when the population was retained.
    pub reserved_bytes: usize,
    /// Heap bytes measured from buffer capacities: the graph, the retained
    /// population with its owned keys and components, the graph owner, and
    /// the vector slice its builder held while the graph was built.
    pub measured_bytes: usize,
}

#[cfg(any(test, feature = "test-fixtures"))]
fn measured_population_bytes(population: &Population) -> usize {
    // Owned key and component buffers are exact clones, so their length is
    // their capacity.
    size_of::<Population>()
        + population.context.capacity()
        + population.org.capacity()
        + population.rows.capacity() * size_of::<(PrimaryKeyBytes, EntityVersion)>()
        + population
            .rows
            .iter()
            .map(|(key, _)| key.0.capacity())
            .sum::<usize>()
        + population.vectors.capacity() * size_of::<CanonicalVector>()
        + population
            .vectors
            .iter()
            .map(|vector| size_of_val(vector.components()))
            .sum::<usize>()
}

/// The builder collects exactly one reference per retained vector, as in
/// `build_loop_inner`, so that slice's capacity is the row count.
#[cfg(any(test, feature = "test-fixtures"))]
fn measured_graph_bytes(population: &Population, index: &PartitionedHnswIndex) -> usize {
    index.retained_bytes()
        + measured_population_bytes(population)
        + population.vectors.len() * size_of::<&CanonicalVector>()
        + size_of::<CachedGraph>()
}
fn build_loop(owner: Weak<Shared>, population: Arc<Population>) {
    #[cfg(test)]
    let hooks = owner
        .upgrade()
        .and_then(|shared| shared.hooks.lock().ok()?.clone());
    build_loop_inner(owner, population);
    #[cfg(test)]
    if let Some(hooks) = hooks {
        let _ = hooks.finished.send(());
    }
}
fn build_loop_inner(owner: Weak<Shared>, mut population: Arc<Population>) {
    loop {
        #[cfg(test)]
        {
            let hooks = owner.upgrade().and_then(|shared| {
                shared.builds.fetch_add(1, Ordering::Relaxed);
                shared.hooks.lock().ok()?.clone()
            });
            if let Some(hooks) = hooks {
                let _ = hooks.started.send(());
                let _ = hooks.resume.lock().unwrap().recv();
            }
            crate::nearest::DISTANCE_COUNT.set(0);
        }
        let refs = population.vectors.iter().collect::<Vec<_>>();
        let graph = PartitionedHnswIndex::build_while(&refs, population.metric, || {
            !population.cancelled.load(Ordering::Acquire) && owner.strong_count() > 0
        })
        .ok()
        .flatten();
        let Some(shared) = owner.upgrade() else {
            return;
        };
        let Ok(mut state) = shared.state.write() else {
            return;
        };
        if !population.cancelled.load(Ordering::Acquire)
            && let Some(index) = graph
        {
            if state.ready.len() >= MAX_READY_GRAPHS {
                state.ready.pop_front();
            }
            state.ready.push_back(Arc::new(CachedGraph {
                index,
                population: Arc::clone(&population),
                #[cfg(test)]
                build_distances: crate::nearest::DISTANCE_COUNT.get(),
            }));
        }
        state.active = None;
        let Some(next) = state.pending.pop_front() else {
            drop(state);
            #[cfg(any(test, feature = "test-fixtures"))]
            {
                let _guard = shared.idle_mutex.lock();
                shared.idle.notify_all();
            }
            return;
        };
        state.active = Some(Arc::clone(&next));
        drop(state);
        drop(shared);
        population = next;
    }
}

#[cfg(test)]
mod tests {
    // req: VEC-007, VEC-008, VEC-009, VEC-011
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn paused_build_supersession_drop_and_search_keep_bounded_custody() {
        let cache = NearestGraphCache::new();
        let (started, start_rx) = mpsc::channel();
        let (resume_tx, resume) = mpsc::channel();
        let (finished, finish_rx) = mpsc::channel();
        *cache.shared.hooks.lock().unwrap() = Some(Arc::new(TestHooks {
            started,
            resume: Mutex::new(resume),
            finished,
        }));
        let key = PrimaryKeyBytes::from_entity_key_bytes(vec![1]);
        let vec0 = CanonicalVector::new(vec![1.0, 2.0]).unwrap();
        let rows = vec![(&key, EntityVersion::first())];
        let vectors = vec![&vec0];
        let view = |context| PopulationView {
            context,
            org: b"org",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows,
            vectors: &vectors,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        };
        assert!(cache.lookup_or_offer(view(b"first")).is_none());
        start_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let first = Arc::downgrade(cache.shared.state.read().unwrap().active.as_ref().unwrap());
        // A hundred offers of the same population must not create queued jobs.
        for _ in 0..100 {
            assert!(cache.lookup_or_offer(view(b"first")).is_none());
        }
        assert!(cache.shared.state.read().unwrap().pending.is_empty());
        assert!(cache.lookup_or_offer(view(b"second")).is_none());
        let second = Arc::downgrade(cache.shared.state.read().unwrap().pending.back().unwrap());
        assert!(cache.lookup_or_offer(view(b"third")).is_none());
        assert_eq!(
            second.strong_count(),
            0,
            "superseded queued data releases its reservation"
        );
        resume_tx.send(()).unwrap();
        start_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(
            first.strong_count(),
            0,
            "cancelled first build cannot install itself"
        );
        assert!(cache.shared.state.read().unwrap().ready.is_empty());
        resume_tx.send(()).unwrap();
        finish_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let graph = cache.lookup_or_offer(view(b"third")).unwrap();
        let retained = Arc::downgrade(&graph.population);
        // An outstanding search retains budget after eviction/provider drop.
        drop(cache);
        assert_eq!(retained.strong_count(), 1);
        drop(graph);
        assert_eq!(retained.strong_count(), 0);
        assert!(Reservation::acquire(MEMORY_LIMIT + 1).is_none());
    }

    #[test]
    fn invalidated_provider_cancels_paused_builder_without_installation() {
        let cache = NearestGraphCache::new();
        let (started, start_rx) = mpsc::channel();
        let (resume_tx, resume) = mpsc::channel();
        let (finished, finish_rx) = mpsc::channel();
        *cache.shared.hooks.lock().unwrap() = Some(Arc::new(TestHooks {
            started,
            resume: Mutex::new(resume),
            finished,
        }));
        let key = PrimaryKeyBytes::from_entity_key_bytes(vec![1]);
        let vec0 = CanonicalVector::new(vec![1.0]).unwrap();
        let rows = vec![(&key, EntityVersion::first())];
        let vectors = vec![&vec0];
        cache.lookup_or_offer(PopulationView {
            context: b"old-generation",
            org: b"org",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows,
            vectors: &vectors,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        });
        start_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let population =
            Arc::downgrade(cache.shared.state.read().unwrap().active.as_ref().unwrap());
        let owner = Arc::downgrade(&cache.shared);
        drop(cache);
        assert!(owner.upgrade().is_none());
        assert_eq!(
            population.strong_count(),
            1,
            "builder still owns its reservation"
        );
        resume_tx.send(()).unwrap();
        finish_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(
            population.strong_count(),
            0,
            "cancelled builder releases all state"
        );
    }

    #[test]
    fn a_ready_graph_serves_only_its_exact_population() {
        let cache = NearestGraphCache::new();
        let key = PrimaryKeyBytes::from_entity_key_bytes(vec![1]);
        let built = CanonicalVector::new(vec![1.0, 0.5]).unwrap();
        // Same scope, context, key and version; one component's last bit differs.
        let changed =
            CanonicalVector::new(vec![1.0, f32::from_bits(0.5_f32.to_bits() + 1)]).unwrap();
        let rows = vec![(&key, EntityVersion::first())];
        let built_vectors = vec![&built];
        let changed_vectors = vec![&changed];
        let view = |vectors| PopulationView {
            context: b"ctx",
            org: b"org",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows,
            vectors,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        };
        assert!(cache.lookup_or_offer(view(&built_vectors)).is_none());
        cache.wait_for_idle();
        assert!(cache.lookup_or_offer(view(&built_vectors)).is_some());
        assert!(
            cache.lookup_or_offer(view(&changed_vectors)).is_none(),
            "a population differing in one vector bit is not served the graph"
        );
        cache.wait_for_idle();
        assert!(cache.lookup_or_offer(view(&changed_vectors)).is_some());
        assert!(
            cache.lookup_or_offer(view(&built_vectors)).is_none(),
            "the superseded population's graph was released"
        );
        cache.wait_for_idle();
        assert_eq!(cache.shared.builds.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn a_cancelled_build_does_not_stand_in_for_its_population() {
        let cache = NearestGraphCache::new();
        let (started, start_rx) = mpsc::channel();
        let (resume_tx, resume) = mpsc::channel();
        let (finished, finish_rx) = mpsc::channel();
        *cache.shared.hooks.lock().unwrap() = Some(Arc::new(TestHooks {
            started,
            resume: Mutex::new(resume),
            finished,
        }));
        let key = PrimaryKeyBytes::from_entity_key_bytes(vec![1]);
        let vec0 = CanonicalVector::new(vec![1.0, 2.0]).unwrap();
        let rows = vec![(&key, EntityVersion::first())];
        let vectors = vec![&vec0];
        let view = |context| PopulationView {
            context,
            org: b"org",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows,
            vectors: &vectors,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        };
        assert!(cache.lookup_or_offer(view(b"first")).is_none());
        start_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        // The second population cancels the paused first build and queues.
        assert!(cache.lookup_or_offer(view(b"second")).is_none());
        // The first population returns. Its build is cancelled and will
        // install nothing, so it is queued again in place of the second.
        assert!(cache.lookup_or_offer(view(b"first")).is_none());
        {
            let state = cache.shared.state.read().unwrap();
            assert_eq!(state.pending.len(), 1);
            assert_eq!(state.pending[0].context, b"first");
        }
        resume_tx.send(()).unwrap();
        start_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        resume_tx.send(()).unwrap();
        finish_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(cache.lookup_or_offer(view(b"first")).is_some());
    }

    #[test]
    fn multi_org_lru_keeps_distinct_orgs_warm_without_thrashing() {
        let cache = NearestGraphCache::new();
        let key = PrimaryKeyBytes::from_entity_key_bytes(vec![1]);
        let vec_a = CanonicalVector::new(vec![1.0, 0.0]).unwrap();
        let vec_b = CanonicalVector::new(vec![0.0, 1.0]).unwrap();
        let rows = vec![(&key, EntityVersion::first())];
        let vectors_a = vec![&vec_a];
        let vectors_b = vec![&vec_b];
        let view_a = PopulationView {
            context: b"ctx",
            org: b"org-a",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows,
            vectors: &vectors_a,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        };
        let view_b = PopulationView {
            context: b"ctx",
            org: b"org-b",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows,
            vectors: &vectors_b,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        };
        assert!(cache.lookup_or_offer(view_a).is_none());
        cache.wait_for_idle();
        assert!(cache.lookup_or_offer(view_b).is_none());
        cache.wait_for_idle();

        // Both orgs remain warm concurrently with zero rebuilds.
        assert!(cache.lookup_or_offer(view_a).is_some());
        assert!(cache.lookup_or_offer(view_b).is_some());
        assert_eq!(cache.shared.builds.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn p13_memory_reservation_is_monotonic_across_500_to_501_nodes() {
        let key = PrimaryKeyBytes::from_entity_key_bytes(vec![1]);
        let vec = CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).unwrap();
        let rows_500: Vec<_> = (0..500).map(|_| (&key, EntityVersion::first())).collect();
        let vecs_500: Vec<_> = (0..500).map(|_| &vec).collect();
        let rows_501: Vec<_> = (0..501).map(|_| (&key, EntityVersion::first())).collect();
        let vecs_501: Vec<_> = (0..501).map(|_| &vec).collect();

        let pop_500 = Population::retain(&PopulationView {
            context: b"ctx",
            org: b"org",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows_500,
            vectors: &vecs_500,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        })
        .expect("retain 500");
        let pop_501 = Population::retain(&PopulationView {
            context: b"ctx",
            org: b"org",
            field: FieldId::new(1).unwrap(),
            metric: DistanceMetric::Cosine,
            rows: &rows_501,
            vectors: &vecs_501,
            snapshot_arc: None,
            admission_pin: None,
            scanned_rows: 0,
            predicates_empty: false,
        })
        .expect("retain 501");

        assert!(
            pop_501._reservation.0 > pop_500._reservation.0,
            "memory reservation must increase monotonically from 500 ({}) to 501 ({}) nodes",
            pop_500._reservation.0,
            pop_501._reservation.0
        );
    }

    #[test]
    fn p13_reservation_bounds_measured_graph_and_row_header_bytes() {
        // Sizes straddle the first saturated neighbour lists, the large-shard
        // construction threshold, and the shard split.
        // The split-shard population is measured through the public query path
        // in `tests/ann_reservation.rs`; building it twice is slow in debug.
        for rows in [1_usize, 2, 17, 18, 500, 501, 2_049, 6_000] {
            let mut seed = 0x2545_f491_4f6c_dd1d_u64 ^ rows as u64;
            let mut next = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                (seed >> 40) as f32 / 16_777_216.0 + 0.001
            };
            let keys: Vec<_> = (0..rows)
                .map(|row| PrimaryKeyBytes::from_entity_key_bytes((row as u64).to_be_bytes()))
                .collect();
            let vectors: Vec<_> = (0..rows)
                .map(|_| CanonicalVector::new(vec![next(), next(), next()]).unwrap())
                .collect();
            let row_refs: Vec<_> = keys
                .iter()
                .map(|key| (key, EntityVersion::first()))
                .collect();
            let vector_refs: Vec<_> = vectors.iter().collect();
            let population = Population::retain(&PopulationView {
                context: b"ctx",
                org: b"org",
                field: FieldId::new(1).unwrap(),
                metric: DistanceMetric::Euclidean,
                rows: &row_refs,
                vectors: &vector_refs,
                snapshot_arc: None,
                admission_pin: None,
                scanned_rows: 0,
                predicates_empty: false,
            })
            .expect("retain");
            // The builder's own view of the retained vectors, as in `build_loop_inner`.
            let build_refs = population.vectors.iter().collect::<Vec<_>>();
            let index = PartitionedHnswIndex::build(&build_refs, population.metric).unwrap();
            let graph_bytes = index.retained_bytes();
            assert_eq!(build_refs.capacity(), population.vectors.len());
            let measured = measured_graph_bytes(&population, &index);
            let reserved = population._reservation.0;
            assert!(
                measured <= reserved,
                "{rows} rows: measured {measured} B (graph {graph_bytes} B) exceeds the {reserved} B reservation"
            );
        }
    }
}
