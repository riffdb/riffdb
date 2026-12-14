#![expect(
    clippy::expect_used,
    reason = "the fixed default cursor page size is nonzero"
)]

//! Bounded process-local cursor primitives and registry.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::num::{NonZeroU16, NonZeroU64};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use riffdb_catalog::EventReplayPosition;
use riffdb_contract_ir::{IndexScanPrefix, MAX_DECLARATIONS_PER_KIND};
use riffdb_policy::{FixedToolCandidate, PartitionConstraint};
use riffdb_query_executor::QueryContinuation;
use riffdb_types::{
    ActorId, ApplicationRoleHash, CanonicalValue, CapabilityId, CommitSequence, ContractBundleHash,
    ContractLineage, ContractVersion, EmbeddingMetadata, EntityKey, EntityTypeId,
    EventConsumerIdentityHash, EventConsumerRevision, EventId, FieldId, IndexEntryKey,
    IndexEpochPosition, IndexId, MAX_CAPABILITY_FIELD_VISIBILITY, PartitionKey,
    ProjectionGeneration, ProjectionIdentity, ProtectedEventDeliveryProgressV1, QueryParameterHash,
    QueryPlanHash, TenantScope,
};

use crate::EventSelection;
use crate::dto::{
    DiscoveryCatalogFence, DiscoveryRepresentation, FieldSelection, MAX_PROJECTION_COMPONENTS,
    MAX_PROJECTION_WAIT, ProjectionContinuation, ProjectionPageFence, ResourceDiscoveryKind,
    VectorStateInspectionKind,
};

const MAX_APPLICATION_CATALOG_AUTHORITIES: usize =
    riffdb_catalog::MAX_APPLICATION_CATALOG_CANDIDATES;

/// Maximum number of items in one service page.
pub const MAX_PAGE_ITEMS: u16 = 500;
/// Default page size for protocols whose schema permits omission.
pub const DEFAULT_PAGE_ITEMS: u16 = 50;
/// Exact number of opaque bytes in a cursor token.
pub const CURSOR_TOKEN_BYTES: usize = 16;
/// Maximum live cursors in one process-local registry.
pub const MAX_LIVE_CURSORS: usize = 4_096;
/// Maximum live cursors owned by one stable principal.
pub const MAX_LIVE_CURSORS_PER_PRINCIPAL: usize = 64;
/// Maximum total estimated retained snapshot bytes across live cursors (`P-12`).
pub const MAX_LIVE_CURSOR_BYTES: usize = 64 * 1024 * 1024;
/// Maximum estimated retained snapshot bytes owned by one stable principal (`P-12`).
pub const MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL: usize = 16 * 1024 * 1024;
/// Maximum attempts to generate an insertable cursor token.
pub const MAX_CURSOR_TOKEN_GENERATION_ATTEMPTS: usize = 3;
/// Fixed process-local cursor lifetime.
pub const CURSOR_LIFETIME: Duration = Duration::from_secs(300);

/// A caller-selected page limit in `1..=500`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PageLimit(NonZeroU16);

impl PageLimit {
    /// Checks the fixed service page bound.
    pub const fn new(value: u16) -> Result<Self, PageLimitError> {
        if value == 0 || value > MAX_PAGE_ITEMS {
            return Err(PageLimitError);
        }
        match NonZeroU16::new(value) {
            Some(value) => Ok(Self(value)),
            None => Err(PageLimitError),
        }
    }

    /// Returns the checked nonzero limit.
    #[must_use]
    pub const fn get(self) -> NonZeroU16 {
        self.0
    }
}

impl Default for PageLimit {
    fn default() -> Self {
        Self(NonZeroU16::new(DEFAULT_PAGE_ITEMS).expect("the fixed default is nonzero"))
    }
}

/// A page limit was zero or exceeded the fixed service bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageLimitError;

impl fmt::Display for PageLimitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("page limit must be between 1 and 500")
    }
}

impl Error for PageLimitError {}

/// An opaque, process-local cursor handle.
///
/// This value is neither a signed claim nor an authorization proof. Protocol
/// adapters may carry its exact bytes but own every public text mapping.
#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CursorToken([u8; CURSOR_TOKEN_BYTES]);

impl CursorToken {
    /// Retains one exact fixed-size token produced by a trusted adapter or source.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; CURSOR_TOKEN_BYTES]) -> Self {
        Self(bytes)
    }

    /// Borrows the exact opaque bytes for lossless protocol conversion.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; CURSOR_TOKEN_BYTES] {
        &self.0
    }
}

impl fmt::Debug for CursorToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CursorToken([REDACTED])")
    }
}

impl fmt::Display for CursorToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cursor token [REDACTED]")
    }
}

/// A cursor token source could not fill one complete token.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorTokenGenerationError;

impl fmt::Display for CursorTokenGenerationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cursor token generation unavailable")
    }
}

impl Error for CursorTokenGenerationError {}

/// Injected source for one exact 16-byte cursor-token attempt.
pub trait CursorTokenGenerator: Send + Sync {
    /// Fills the complete destination or reports failure without exposing a token.
    fn fill_cursor_token(
        &self,
        destination: &mut [u8; CURSOR_TOKEN_BYTES],
    ) -> Result<(), CursorTokenGenerationError>;
}

impl<T> CursorTokenGenerator for Arc<T>
where
    T: CursorTokenGenerator + ?Sized,
{
    fn fill_cursor_token(
        &self,
        destination: &mut [u8; CURSOR_TOKEN_BYTES],
    ) -> Result<(), CursorTokenGenerationError> {
        self.as_ref().fill_cursor_token(destination)
    }
}

/// An opaque checked tick relative to one process-local monotonic origin.
///
/// The scalar representation is private and has no serialization API. A new
/// registry on restart therefore has no way to accept an earlier process's
/// cursors.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub struct CursorTick(u64);

impl CursorTick {
    /// Checks and converts elapsed process time into the private nanosecond tick.
    pub fn from_process_elapsed(elapsed: Duration) -> Result<Self, CursorTickRangeError> {
        let nanos = u64::try_from(elapsed.as_nanos()).map_err(|_| CursorTickRangeError)?;
        Ok(Self(nanos))
    }

    /// Checked lease deadline using this same process-local clock origin.
    #[doc(hidden)]
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.0.checked_add(nanos).map(Self)
    }

    fn checked_elapsed_since(self, earlier: Self) -> Option<Duration> {
        self.0.checked_sub(earlier.0).map(Duration::from_nanos)
    }
}

impl fmt::Debug for CursorTick {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CursorTick([PROCESS_RELATIVE])")
    }
}

/// A process-relative duration could not fit the opaque cursor tick.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorTickRangeError;

impl fmt::Display for CursorTickRangeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cursor tick is out of range")
    }
}

impl Error for CursorTickRangeError {}

/// The process-local cursor clock could not provide a checked tick.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorClockError;

impl fmt::Display for CursorClockError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cursor clock unavailable")
    }
}

impl Error for CursorClockError {}

/// Injected synchronous monotonic clock for cursor expiry and provider retention.
pub trait CursorMonotonicClock: Send + Sync {
    /// Returns a tick relative to this process's private origin.
    fn now(&self) -> Result<CursorTick, CursorClockError>;
}

impl<T> CursorMonotonicClock for Arc<T>
where
    T: CursorMonotonicClock + ?Sized,
{
    fn now(&self) -> Result<CursorTick, CursorClockError> {
        self.as_ref().now()
    }
}

/// Exact stable-principal and caller-reconstructible binding for one cursor.
///
/// `Lookup` contains only values independently available before registry access:
/// the operation, normalized query, target, and resolved immutable contract
/// identity. Policy decisions, consistency fences, and lower continuations live
/// only in the stored state and are returned atomically after this binding
/// matches. A raw credential or capability token is never a binding component.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CursorBinding<Principal, Lookup> {
    principal: Principal,
    lookup: Lookup,
}

impl<Principal, Lookup> CursorBinding<Principal, Lookup> {
    /// Binds a stable principal to the complete caller-known lookup identity.
    #[must_use]
    pub(crate) const fn new(principal: Principal, lookup: Lookup) -> Self {
        Self { principal, lookup }
    }
}

/// Cursor creation failed without exposing a candidate token or registry state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CursorUnavailable;

/// A cursor registration that did not happen.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CursorRegistrationError {
    /// The token source, the clock or the registry itself failed; retryable.
    Unavailable,
    /// The cursor's retained bytes cannot fit the live-cursor budgets even in
    /// an otherwise empty registry. Deterministic: retrying cannot help, so it
    /// answers as a resource limit, never as unavailable storage.
    ExceedsBudget,
}

impl From<CursorUnavailable> for CursorRegistrationError {
    fn from(_: CursorUnavailable) -> Self {
        Self::Unavailable
    }
}

impl fmt::Display for CursorUnavailable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("cursor service unavailable; retry the request")
    }
}

impl Error for CursorUnavailable {}

/// Closed result of attempting to resolve an existing cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CursorAccessError {
    /// The token was absent, expired, or did not match the complete binding.
    InvalidCursor,
    /// Clock arithmetic, the clock source, or registry synchronization failed.
    Unavailable,
}

impl fmt::Display for CursorAccessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCursor => formatter.write_str("invalid cursor"),
            Self::Unavailable => formatter.write_str("cursor service unavailable"),
        }
    }
}

impl Error for CursorAccessError {}

struct CursorEntry<Principal, Lookup, State> {
    binding: CursorBinding<Principal, Lookup>,
    state: Arc<State>,
    retained_bytes: usize,
    /// Memory the state keeps alive that other cursors may share, charged once
    /// per part against the global budget.
    shared: SharedRetention,
    created_at: CursorTick,
    expires_at: CursorTick,
    /// Whether the page that registered this cursor has published it. A
    /// publication replaces only published cursors of its binding, never a
    /// concurrent registration still awaiting its own publication.
    published: bool,
}

/// Separately allocated parts a cursor's state keeps alive and may share with
/// other cursors, such as the segments and delta of a pinned columnar
/// snapshot. The registry charges each distinct part once against the global
/// byte budget, however many cursors hold it (`P-12`).
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedRetention(Option<Arc<[riffdb_columnar::RetainedPart]>>);

impl SharedRetention {
    pub(crate) fn new(parts: Arc<[riffdb_columnar::RetainedPart]>) -> Self {
        Self(Some(parts))
    }

    fn parts(&self) -> &[riffdb_columnar::RetainedPart] {
        self.0.as_deref().unwrap_or_default()
    }

    /// Bytes of every part, counted once each.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        charged_bytes(std::iter::once((0, self)))
    }
}

/// Total charge of `(private bytes, shared parts)` pairs: every private byte,
/// plus each distinct shared part once.
fn charged_bytes<'a>(entries: impl Iterator<Item = (usize, &'a SharedRetention)>) -> usize {
    let mut parts = BTreeMap::new();
    let mut total = 0_usize;
    for (private, shared) in entries {
        total = total.saturating_add(private);
        for part in shared.parts() {
            parts.entry(part.identity()).or_insert(part.bytes());
        }
    }
    parts
        .into_values()
        .fold(total, |total, bytes| total.saturating_add(bytes))
}

struct CursorRegistryInner<Principal, Lookup, State> {
    entries: BTreeMap<CursorToken, CursorEntry<Principal, Lookup, State>>,
    last_tick: Option<CursorTick>,
    /// Conservative lower bound on `entry.expires_at` across live entries.
    earliest_expiry: Option<CursorTick>,
    /// Conservative upper bound on entries holding non-zero private or shared retention.
    retained_entries: usize,
}

type CursorRegistryGuard<'a, Principal, Lookup, State> =
    MutexGuard<'a, CursorRegistryInner<Principal, Lookup, State>>;

impl<Principal, Lookup, State> CursorRegistryInner<Principal, Lookup, State> {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            last_tick: None,
            earliest_expiry: None,
            retained_entries: 0,
        }
    }

    fn entry_has_retention(retained_bytes: usize, shared: &SharedRetention) -> bool {
        retained_bytes > 0 || !shared.parts().is_empty()
    }

    fn note_inserted_expiry(&mut self, expires_at: CursorTick) {
        self.earliest_expiry = Some(
            self.earliest_expiry
                .map_or(expires_at, |earliest| earliest.min(expires_at)),
        );
    }

    fn recompute_bounds(&mut self) {
        let mut earliest: Option<CursorTick> = None;
        let mut retained = 0_usize;
        for entry in self.entries.values() {
            earliest = Some(earliest.map_or(entry.expires_at, |cur| cur.min(entry.expires_at)));
            if Self::entry_has_retention(entry.retained_bytes, &entry.shared) {
                retained += 1;
            }
        }
        self.earliest_expiry = earliest;
        self.retained_entries = retained;
    }

    fn observe_and_purge(&mut self, now: CursorTick) -> Result<(), CursorUnavailable> {
        if self
            .last_tick
            .is_some_and(|previous| now.checked_elapsed_since(previous).is_none())
        {
            return Err(CursorUnavailable);
        }
        self.last_tick = Some(now);
        if self.earliest_expiry.is_none_or(|earliest| earliest > now) {
            return Ok(());
        }
        self.entries.retain(|_, entry| entry.expires_at > now);
        self.recompute_bounds();
        Ok(())
    }
}

/// Fixed-capacity, process-local, insert-if-absent cursor registry.
///
/// `State` is an already bounded checked continuation or scan position. The
/// registry takes ownership and returns only an `Arc` to that same stored value;
/// it never stores or emits page rows. Exact binding is an access precondition,
/// not authorization: callers must still perform every required current-policy
/// check before using the returned state for a lower read.
pub(crate) struct CursorRegistry<Principal, Lookup, State, Generator, Clock> {
    generator: Generator,
    clock: Clock,
    inner: Mutex<CursorRegistryInner<Principal, Lookup, State>>,
}

impl<Principal, Lookup, State, Generator, Clock>
    CursorRegistry<Principal, Lookup, State, Generator, Clock>
where
    Principal: Eq,
    Lookup: Eq,
    Generator: CursorTokenGenerator,
    Clock: CursorMonotonicClock,
{
    /// Creates one empty process-local registry with the fixed POC limits.
    #[must_use]
    pub(crate) fn new(generator: Generator, clock: Clock) -> Self {
        Self {
            generator,
            clock,
            inner: Mutex::new(CursorRegistryInner::new()),
        }
    }

    /// Atomically registers checked state under a new opaque token.
    ///
    /// Capacity is enforced by eviction of the oldest entry (per principal, then
    /// globally). Token-source, clock, and poison failures return
    /// [`CursorUnavailable`]. The state and binding are not consumed on a failed
    /// candidate attempt and no candidate token is returned.
    pub(crate) fn register(
        &self,
        binding: CursorBinding<Principal, Lookup>,
        state: State,
    ) -> Result<CursorRegistration<Principal, Lookup, State>, CursorUnavailable>
    where
        Principal: Clone,
        Lookup: Clone,
    {
        self.register_inner(binding, state, 0, SharedRetention::default(), false)
            .map_err(|_| CursorUnavailable)
    }

    /// Registers checked state and records any prior live token for the same
    /// exact binding so replacement can run at publication.
    ///
    /// The prior token remains resolvable until the returned guard is
    /// published. Dropping an unpublished guard removes only the new token.
    pub(crate) fn register_replacing(
        &self,
        binding: CursorBinding<Principal, Lookup>,
        state: State,
    ) -> Result<CursorRegistration<Principal, Lookup, State>, CursorUnavailable>
    where
        Principal: Clone,
        Lookup: Clone,
    {
        self.register_inner(binding, state, 0, SharedRetention::default(), true)
            .map_err(|_| CursorUnavailable)
    }

    /// Registers checked state whose private bytes count against its
    /// principal's and the global budget, and whose shared parts count once
    /// each against the global budget alone.
    ///
    /// A cursor that cannot fit even an otherwise empty registry is refused
    /// with [`CursorRegistrationError::ExceedsBudget`] before anything is
    /// evicted.
    pub(crate) fn register_replacing_with_retention(
        &self,
        binding: CursorBinding<Principal, Lookup>,
        state: State,
        retained_bytes: usize,
        shared: SharedRetention,
    ) -> Result<CursorRegistration<Principal, Lookup, State>, CursorRegistrationError>
    where
        Principal: Clone,
        Lookup: Clone,
    {
        self.register_inner(binding, state, retained_bytes, shared, true)
    }

    fn register_inner(
        &self,
        binding: CursorBinding<Principal, Lookup>,
        state: State,
        retained_bytes: usize,
        shared: SharedRetention,
        replace: bool,
    ) -> Result<CursorRegistration<Principal, Lookup, State>, CursorRegistrationError>
    where
        Principal: Clone,
        Lookup: Clone,
    {
        // Checked before any eviction: a cursor that cannot fit an empty
        // registry must not cost anyone else theirs.
        if retained_bytes > MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL
            || charged_bytes(std::iter::once((retained_bytes, &shared))) > MAX_LIVE_CURSOR_BYTES
        {
            return Err(CursorRegistrationError::ExceedsBudget);
        }
        for _ in 0..MAX_CURSOR_TOKEN_GENERATION_ATTEMPTS {
            let mut bytes = [0_u8; CURSOR_TOKEN_BYTES];
            self.generator
                .fill_cursor_token(&mut bytes)
                .map_err(|_| CursorRegistrationError::Unavailable)?;
            let token = CursorToken::from_bytes(bytes);

            let (mut inner, now) = self.lock_at_current_tick()?;
            if inner.entries.contains_key(&token) {
                continue;
            }
            // A replacement supersedes the binding's published cursor, the one
            // the client holds, never a concurrent registration still awaiting
            // its own publication: if that one fails, the published cursor must
            // still be the one a later publication replaces.
            let supersedes = if replace {
                inner
                    .entries
                    .iter()
                    .filter(|(_, entry)| entry.published && entry.binding == binding)
                    .max_by_key(|(_, entry)| entry.created_at)
                    .map(|(existing, _)| *existing)
            } else {
                None
            };
            let evicted = self.make_room(
                &mut inner,
                &binding.principal,
                replace.then_some(&binding),
                retained_bytes,
                &shared,
            )?;
            let expires_at = now
                .checked_add(CURSOR_LIFETIME)
                .ok_or(CursorRegistrationError::Unavailable)?;
            let state = Arc::new(state);
            let has_retention =
                CursorRegistryInner::<Principal, Lookup, State>::entry_has_retention(
                    retained_bytes,
                    &shared,
                );
            inner.entries.insert(
                token,
                CursorEntry {
                    binding: binding.clone(),
                    state: Arc::clone(&state),
                    retained_bytes,
                    shared: shared.clone(),
                    created_at: now,
                    expires_at,
                    published: false,
                },
            );
            inner.note_inserted_expiry(expires_at);
            if has_retention {
                inner.retained_entries = inner.retained_entries.saturating_add(1);
            }
            return Ok(CursorRegistration {
                token,
                supersedes,
                evicted,
                binding,
                state,
            });
        }

        Err(CursorRegistrationError::Unavailable)
    }

    /// Resolves reusable stored state only after an exact complete binding match.
    ///
    /// Absence, expiry, and every binding mismatch share `InvalidCursor` and
    /// reveal no stored value. Resolution does not consume or extend the cursor.
    /// Fresh policy authorization remains the caller's responsibility.
    pub(crate) fn resolve(
        &self,
        token: CursorToken,
        expected: &CursorBinding<Principal, Lookup>,
    ) -> Result<Arc<State>, CursorAccessError> {
        let (inner, now) = self
            .lock_at_current_tick()
            .map_err(|_| CursorAccessError::Unavailable)?;
        let entry = inner
            .entries
            .get(&token)
            .ok_or(CursorAccessError::InvalidCursor)?;
        if &entry.binding != expected {
            return Err(CursorAccessError::InvalidCursor);
        }
        now.checked_elapsed_since(entry.created_at)
            .ok_or(CursorAccessError::Unavailable)?;
        Ok(Arc::clone(&entry.state))
    }

    /// Returns the number of non-expired cursors after one checked clock sample.
    pub(crate) fn active_count(&self) -> Result<u32, CursorUnavailable> {
        let (inner, _) = self.lock_at_current_tick()?;
        u32::try_from(inner.entries.len()).map_err(|_| CursorUnavailable)
    }

    /// Marks `token`, if still live, as published.
    fn mark_published(&self, token: CursorToken) {
        if let Some(entry) = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .get_mut(&token)
        {
            entry.published = true;
        }
    }

    fn remove(&self, token: CursorToken) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = inner.entries.remove(&token)
            && CursorRegistryInner::<Principal, Lookup, State>::entry_has_retention(
                entry.retained_bytes,
                &entry.shared,
            )
        {
            inner.retained_entries = inner.retained_entries.saturating_sub(1);
        }
        if inner.entries.is_empty() {
            inner.earliest_expiry = None;
            inner.retained_entries = 0;
        }
    }

    /// Makes `token` the sole live entry for its binding (last-publish wins).
    ///
    /// Refreshes `token` and removes every other published same-binding
    /// entry, so concurrent publication interleavings cannot leave two live
    /// continuations for one principal/query identity: whichever publishes
    /// last replaces the other. A concurrent registration still awaiting its
    /// own publication is left alone; its guard publishes or removes it. A
    /// token capacity evicted before publication stays evicted: its
    /// continuation answers `CursorInvalid`, exactly as an eviction just after
    /// publication would, and no entry ever lives uncharged.
    fn publish_exclusive(
        &self,
        token: CursorToken,
        binding: CursorBinding<Principal, Lookup>,
        state: Arc<State>,
    ) where
        Principal: Clone + Eq,
        Lookup: Clone + Eq,
    {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = self.clock.now().unwrap_or(CursorTick(0));
        let _ = inner.observe_and_purge(now);
        inner.entries.retain(|existing, entry| {
            *existing == token || entry.binding != binding || !entry.published
        });
        let expires_at = now
            .checked_add(CURSOR_LIFETIME)
            .unwrap_or(CursorTick(u64::MAX));
        if let Some(entry) = inner.entries.get_mut(&token) {
            entry.binding = binding;
            entry.state = state;
            entry.created_at = now;
            entry.expires_at = expires_at;
            entry.published = true;
        }
        inner.recompute_bounds();
    }

    fn lock_at_current_tick(
        &self,
    ) -> Result<
        (
            CursorRegistryGuard<'_, Principal, Lookup, State>,
            CursorTick,
        ),
        CursorUnavailable,
    > {
        let mut inner = self.inner.lock().map_err(|_| CursorUnavailable)?;
        let now = self.clock.now().map_err(|_| CursorUnavailable)?;
        inner.observe_and_purge(now)?;
        Ok((inner, now))
    }

    /// Evicts oldest entries so one new registration for `principal` fits both
    /// count limits and global/per-principal retained byte budgets (`P-12`).
    ///
    /// Entries bound to `spared`, the replacing registration's own binding,
    /// are never evicted for it. Its published cursor is not charged either:
    /// it stays resolvable until a replacement publishes (so a failed
    /// invocation cannot destroy a client's valid cursor) and is then
    /// replaced, so counting it would evict other cursors for bytes
    /// publication is about to release. A concurrent registration for the
    /// binding still awaiting publication is charged like any other cursor,
    /// so retries of one query stay within the budget: when the incoming
    /// cursor cannot fit even after every other binding's cursor is gone, it
    /// is refused before anything is evicted. Shared parts count once each
    /// against the global budget, whichever cursors hold them; a principal's
    /// budget counts only its private bytes.
    ///
    /// When the incoming cursor fits, this is one pass over the entries plus
    /// one map of distinct shared parts; nothing is sorted. Otherwise the
    /// entries are sorted once, each entry's parts are mapped once, and each
    /// eviction costs only the evicted entry's parts. Under byte pressure
    /// alone, a cursor whose every shared part the incoming cursor also holds
    /// frees almost nothing, so it is passed over while any other candidate
    /// remains.
    fn make_room(
        &self,
        inner: &mut CursorRegistryInner<Principal, Lookup, State>,
        principal: &Principal,
        spared: Option<&CursorBinding<Principal, Lookup>>,
        incoming_bytes: usize,
        incoming_shared: &SharedRetention,
    ) -> Result<bool, CursorRegistrationError> {
        let zero_retention_fast_path = inner.retained_entries == 0
            && incoming_bytes == 0
            && incoming_shared.parts().is_empty();
        if zero_retention_fast_path
            && inner.entries.len() < MAX_LIVE_CURSORS_PER_PRINCIPAL
            && inner.entries.len() < MAX_LIVE_CURSORS
        {
            return Ok(false);
        }
        let evictable = |entry: &CursorEntry<Principal, Lookup, State>| {
            spared.is_none_or(|binding| &entry.binding != binding)
        };
        let counted =
            |entry: &CursorEntry<Principal, Lookup, State>| !entry.published || evictable(entry);
        let principal_fits = |count: usize, bytes: usize| {
            count < MAX_LIVE_CURSORS_PER_PRINCIPAL
                && bytes.saturating_add(incoming_bytes) <= MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL
        };
        let (mut principal_count, mut principal_bytes, live) =
            inner.entries.values().filter(|entry| counted(entry)).fold(
                (0_usize, 0_usize, 0_usize),
                |(count, bytes, live), entry| {
                    if &entry.binding.principal == principal {
                        (
                            count + 1,
                            bytes.saturating_add(entry.retained_bytes),
                            live + 1,
                        )
                    } else {
                        (count, bytes, live + 1)
                    }
                },
            );
        if principal_fits(principal_count, principal_bytes)
            && live < MAX_LIVE_CURSORS
            && (zero_retention_fast_path
                || charged_bytes(
                    std::iter::once((incoming_bytes, incoming_shared)).chain(
                        inner
                            .entries
                            .values()
                            .filter(|entry| counted(entry))
                            .map(|entry| (entry.retained_bytes, &entry.shared)),
                    ),
                ) <= MAX_LIVE_CURSOR_BYTES)
        {
            return Ok(false);
        }

        // What no eviction can release: the incoming cursor and the binding's
        // own charged registrations. If that alone exceeds a limit, refuse
        // before evicting anyone.
        let (floor_count, floor_bytes) = inner
            .entries
            .values()
            .filter(|entry| counted(entry) && !evictable(entry))
            .fold((0_usize, 0_usize), |(count, bytes), entry| {
                (count + 1, bytes.saturating_add(entry.retained_bytes))
            });
        if !principal_fits(floor_count, floor_bytes)
            || floor_count >= MAX_LIVE_CURSORS
            || charged_bytes(
                std::iter::once((incoming_bytes, incoming_shared)).chain(
                    inner
                        .entries
                        .values()
                        .filter(|entry| counted(entry) && !evictable(entry))
                        .map(|entry| (entry.retained_bytes, &entry.shared)),
                ),
            ) > MAX_LIVE_CURSOR_BYTES
        {
            return Err(CursorRegistrationError::ExceedsBudget);
        }

        // Oldest first; on equal ticks, the first token in token order.
        let mut ordered = inner
            .entries
            .iter()
            .filter(|(_, entry)| evictable(entry))
            .map(|(token, entry)| (entry.created_at, *token))
            .collect::<Vec<_>>();
        ordered.sort_unstable();
        let (callers, others): (Vec<_>, Vec<_>) = ordered
            .into_iter()
            .map(|(_, token)| token)
            .partition(|token| {
                inner
                    .entries
                    .get(token)
                    .is_some_and(|entry| &entry.binding.principal == principal)
            });

        let mut evicted = false;
        let mut caller_victims = callers.iter();
        while !principal_fits(principal_count, principal_bytes) {
            let token = caller_victims
                .next()
                .ok_or(CursorRegistrationError::ExceedsBudget)?;
            if let Some(entry) = inner.entries.remove(token) {
                principal_count -= 1;
                principal_bytes = principal_bytes.saturating_sub(entry.retained_bytes);
                evicted = true;
            }
        }

        // Global charge: every private byte plus each distinct shared part once,
        // with the number of holders of each part.
        let mut holders = BTreeMap::<usize, (usize, usize)>::new();
        let mut charged = incoming_bytes;
        let mut hold = |shared: &SharedRetention, charged: &mut usize| {
            let distinct = shared
                .parts()
                .iter()
                .map(|part| (part.identity(), part.bytes()))
                .collect::<BTreeMap<_, _>>();
            for (identity, bytes) in distinct {
                let holder = holders.entry(identity).or_insert((bytes, 0));
                if holder.1 == 0 {
                    *charged = charged.saturating_add(bytes);
                }
                holder.1 += 1;
            }
        };
        hold(incoming_shared, &mut charged);
        let incoming = incoming_shared
            .parts()
            .iter()
            .map(|part| part.identity())
            .collect::<std::collections::BTreeSet<_>>();
        let mut live = 0_usize;
        for entry in inner.entries.values().filter(|entry| counted(entry)) {
            live += 1;
            charged = charged.saturating_add(entry.retained_bytes);
            hold(&entry.shared, &mut charged);
        }
        // The calling principal's own cursors go first, then everyone else's.
        // Count pressure takes the next in that order; byte pressure alone
        // takes the next that frees a part the incoming cursor does not hold,
        // decided once per candidate, and only then the rest in order.
        let victims = callers
            .into_iter()
            .chain(others)
            .filter(|token| inner.entries.contains_key(token))
            .collect::<Vec<_>>();
        let (freeing, holding): (Vec<_>, Vec<_>) = (0..victims.len()).partition(|&index| {
            inner.entries.get(&victims[index]).is_some_and(|entry| {
                let parts = entry.shared.parts();
                parts.is_empty()
                    || parts
                        .iter()
                        .any(|part| !incoming.contains(&part.identity()))
            })
        });
        let preferred = freeing.into_iter().chain(holding).collect::<Vec<_>>();
        let mut taken = vec![false; victims.len()];
        let (mut next_in_order, mut next_preferred) = (0_usize, 0_usize);
        loop {
            let count_exceeded = live >= MAX_LIVE_CURSORS;
            if !count_exceeded && charged <= MAX_LIVE_CURSOR_BYTES {
                break;
            }
            let index = if count_exceeded {
                while taken.get(next_in_order).copied().unwrap_or(false) {
                    next_in_order += 1;
                }
                next_in_order
            } else {
                while preferred
                    .get(next_preferred)
                    .is_some_and(|&index| taken[index])
                {
                    next_preferred += 1;
                }
                preferred
                    .get(next_preferred)
                    .copied()
                    .unwrap_or(victims.len())
            };
            let token = victims
                .get(index)
                .ok_or(CursorRegistrationError::ExceedsBudget)?;
            taken[index] = true;
            let Some(entry) = inner.entries.remove(token) else {
                continue;
            };
            live -= 1;
            charged = charged.saturating_sub(entry.retained_bytes);
            let distinct = entry
                .shared
                .parts()
                .iter()
                .map(|part| part.identity())
                .collect::<std::collections::BTreeSet<_>>();
            for identity in distinct {
                if let Some(holder) = holders.get_mut(&identity) {
                    holder.1 -= 1;
                    if holder.1 == 0 {
                        charged = charged.saturating_sub(holder.0);
                    }
                }
            }
            evicted = true;
        }
        if evicted {
            inner.recompute_bounds();
        }
        Ok(evicted)
    }
}

/// Result of one successful cursor registration before publication.
pub(crate) struct CursorRegistration<Principal, Lookup, State> {
    token: CursorToken,
    supersedes: Option<CursorToken>,
    evicted: bool,
    binding: CursorBinding<Principal, Lookup>,
    state: Arc<State>,
}

impl<Principal, Lookup, State> CursorRegistration<Principal, Lookup, State> {
    #[must_use]
    pub(crate) const fn token(&self) -> CursorToken {
        self.token
    }

    #[must_use]
    pub(crate) const fn supersedes(&self) -> Option<CursorToken> {
        self.supersedes
    }

    #[must_use]
    pub(crate) const fn evicted(&self) -> bool {
        self.evicted
    }
}

/// Immutable catalog identity bound to a contract-dependent cursor.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CursorContractIdentity {
    lineage: ContractLineage,
    version: ContractVersion,
    bundle_hash: ContractBundleHash,
}

/// Caller-reconstructible identity for one symbolic event replay.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct EventReplayCursorLookup {
    contract: CursorContractIdentity,
    selection: EventSelection,
    requested_limit: PageLimit,
    protected: Option<EventReplayPolicyBinding>,
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct EventReplayPolicyBinding {
    capability_id: CapabilityId,
    capability_revision: NonZeroU64,
    application_role_hash: ApplicationRoleHash,
}

impl EventReplayPolicyBinding {
    #[must_use]
    pub(crate) const fn new(
        capability_id: CapabilityId,
        capability_revision: NonZeroU64,
        application_role_hash: ApplicationRoleHash,
    ) -> Self {
        Self {
            capability_id,
            capability_revision,
            application_role_hash,
        }
    }
}

impl EventReplayCursorLookup {
    #[must_use]
    pub(crate) fn new(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
        selection: EventSelection,
        requested_limit: PageLimit,
        protected: Option<EventReplayPolicyBinding>,
    ) -> Self {
        Self {
            contract: CursorContractIdentity::new(lineage, version, bundle_hash),
            selection,
            requested_limit,
            protected,
        }
    }

    #[must_use]
    pub(crate) const fn requested_limit(&self) -> PageLimit {
        self.requested_limit
    }
}

/// Registry-only event route continuation and prior effective limit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EventReplayCursorState {
    position: EventReplayPosition,
    effective_limit: PageLimit,
    reported_upper: Option<EventId>,
}

impl EventReplayCursorState {
    #[must_use]
    pub(crate) const fn new(position: EventReplayPosition, effective_limit: PageLimit) -> Self {
        Self {
            position,
            effective_limit,
            reported_upper: None,
        }
    }

    /// Records the `observed_upper` the page that issued this cursor
    /// reported, so a protected page resumed from it that releases nothing
    /// reports that same position (ADR-0116, last released position).
    #[must_use]
    pub(crate) const fn reporting(mut self, reported_upper: Option<EventId>) -> Self {
        self.reported_upper = reported_upper;
        self
    }

    /// The `observed_upper` of the page that issued this cursor.
    #[must_use]
    pub(crate) const fn reported_upper(&self) -> Option<EventId> {
        self.reported_upper
    }

    #[must_use]
    pub(crate) const fn position(&self) -> EventReplayPosition {
        self.position
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

impl CursorContractIdentity {
    #[must_use]
    pub(crate) const fn new(
        lineage: ContractLineage,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    ) -> Self {
        Self {
            lineage,
            version,
            bundle_hash,
        }
    }

    #[must_use]
    pub(crate) const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }
}

/// Caller-reconstructible identity for one commit-log scan.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct CommitScanCursorLookup {
    requested_limit: PageLimit,
}

impl CommitScanCursorLookup {
    #[must_use]
    pub(crate) const fn new(requested_limit: PageLimit) -> Self {
        Self { requested_limit }
    }

    #[must_use]
    pub(crate) const fn requested_limit(self) -> PageLimit {
        self.requested_limit
    }
}

/// Original effective policy facts retained by a commit-scan cursor.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CommitScanCursorPolicy {
    effective_tenant_scope: TenantScope,
    partition_constraint: PartitionConstraint,
    effective_limit: PageLimit,
}

impl CommitScanCursorPolicy {
    #[must_use]
    pub(crate) const fn new(
        effective_tenant_scope: TenantScope,
        partition_constraint: PartitionConstraint,
        effective_limit: PageLimit,
    ) -> Self {
        Self {
            effective_tenant_scope,
            partition_constraint,
            effective_limit,
        }
    }

    #[must_use]
    pub(crate) const fn effective_tenant_scope(&self) -> &TenantScope {
        &self.effective_tenant_scope
    }

    #[must_use]
    pub(crate) const fn partition_constraint(&self) -> &PartitionConstraint {
        &self.partition_constraint
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

/// Registry-only commit continuation, frozen upper fence, and prior policy facts.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CommitScanCursorState {
    after: CommitSequence,
    inclusive_upper: CommitSequence,
    policy: CommitScanCursorPolicy,
}

impl CommitScanCursorState {
    pub(crate) fn new(
        after: CommitSequence,
        inclusive_upper: CommitSequence,
        policy: CommitScanCursorPolicy,
    ) -> Result<Self, CursorBindingError> {
        if after > inclusive_upper {
            return Err(CursorBindingError);
        }
        Ok(Self {
            after,
            inclusive_upper,
            policy,
        })
    }

    #[must_use]
    pub(crate) const fn after(&self) -> CommitSequence {
        self.after
    }

    #[must_use]
    pub(crate) const fn inclusive_upper(&self) -> CommitSequence {
        self.inclusive_upper
    }

    #[must_use]
    pub(crate) const fn policy(&self) -> &CommitScanCursorPolicy {
        &self.policy
    }
}

/// Caller-reconstructible normalized identity for one authoritative index scan.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct IndexScanCursorLookup {
    contract: CursorContractIdentity,
    index_id: IndexId,
    result_entity_type_id: EntityTypeId,
    leading_components: Vec<CanonicalValue>,
    prefix: IndexScanPrefix,
    requested_fields: FieldSelection,
    requested_limit: PageLimit,
}

impl IndexScanCursorLookup {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        contract: CursorContractIdentity,
        index_id: IndexId,
        result_entity_type_id: EntityTypeId,
        leading_components: Vec<CanonicalValue>,
        prefix: IndexScanPrefix,
        requested_fields: FieldSelection,
        requested_limit: PageLimit,
    ) -> Result<Self, CursorBindingError> {
        if leading_components.len() > MAX_PROJECTION_COMPONENTS
            || prefix.index_id() != index_id
            || prefix.component_count() != leading_components.len()
        {
            return Err(CursorBindingError);
        }
        Ok(Self {
            contract,
            index_id,
            result_entity_type_id,
            leading_components,
            prefix,
            requested_fields,
            requested_limit,
        })
    }

    #[must_use]
    pub(crate) const fn index_id(&self) -> IndexId {
        self.index_id
    }

    #[must_use]
    pub(crate) const fn prefix(&self) -> &IndexScanPrefix {
        &self.prefix
    }

    #[must_use]
    pub(crate) const fn requested_fields(&self) -> &FieldSelection {
        &self.requested_fields
    }

    #[must_use]
    pub(crate) const fn requested_limit(&self) -> PageLimit {
        self.requested_limit
    }
}

/// Original effective policy facts retained by an index-scan cursor.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct IndexScanCursorPolicy {
    effective_tenant_scope: TenantScope,
    partition_constraint: PartitionConstraint,
    visible_fields: FieldSelection,
    effective_limit: PageLimit,
}

impl IndexScanCursorPolicy {
    #[must_use]
    pub(crate) const fn new(
        effective_tenant_scope: TenantScope,
        partition_constraint: PartitionConstraint,
        visible_fields: FieldSelection,
        effective_limit: PageLimit,
    ) -> Self {
        Self {
            effective_tenant_scope,
            partition_constraint,
            visible_fields,
            effective_limit,
        }
    }

    #[must_use]
    pub(crate) const fn effective_tenant_scope(&self) -> &TenantScope {
        &self.effective_tenant_scope
    }

    #[must_use]
    pub(crate) const fn partition_constraint(&self) -> &PartitionConstraint {
        &self.partition_constraint
    }

    #[must_use]
    pub(crate) const fn visible_fields(&self) -> &FieldSelection {
        &self.visible_fields
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

/// Registry-only authoritative index continuation and epoch fence.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct IndexScanCursorState {
    after: IndexEntryKey,
    epoch: IndexEpochPosition,
    policy: IndexScanCursorPolicy,
}

/// Caller-reconstructible identity for one symbolic vector inspection.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct VectorInspectionCursorLookup {
    contract: CursorContractIdentity,
    entity: EntityTypeId,
    field: FieldId,
    partition: PartitionKey,
    kind: VectorStateInspectionKind,
    current_model: EmbeddingMetadata,
    requested_limit: PageLimit,
}

impl VectorInspectionCursorLookup {
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub(crate) const fn new(
        contract: CursorContractIdentity,
        entity: EntityTypeId,
        field: FieldId,
        partition: PartitionKey,
        kind: VectorStateInspectionKind,
        current_model: EmbeddingMetadata,
        requested_limit: PageLimit,
    ) -> Self {
        Self {
            contract,
            entity,
            field,
            partition,
            kind,
            current_model,
            requested_limit,
        }
    }

    #[must_use]
    pub(crate) const fn entity(&self) -> EntityTypeId {
        self.entity
    }
    #[must_use]
    pub(crate) const fn requested_limit(&self) -> PageLimit {
        self.requested_limit
    }
}

/// Registry-only vector evidence continuation and safe-point bindings.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct VectorInspectionCursorState {
    after: EntityKey,
    observation_revision: Option<CommitSequence>,
    snapshot_frontier: Option<CommitSequence>,
    capability_id: CapabilityId,
    capability_revision: NonZeroU64,
    role_hash: ApplicationRoleHash,
    history_incarnation: u64,
    effective_limit: PageLimit,
}

impl VectorInspectionCursorState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        after: EntityKey,
        observation_revision: Option<CommitSequence>,
        snapshot_frontier: Option<CommitSequence>,
        capability_id: CapabilityId,
        capability_revision: NonZeroU64,
        role_hash: ApplicationRoleHash,
        history_incarnation: u64,
        effective_limit: PageLimit,
    ) -> Result<Self, CursorBindingError> {
        if history_incarnation == 0 {
            return Err(CursorBindingError);
        }
        Ok(Self {
            after,
            observation_revision,
            snapshot_frontier,
            capability_id,
            capability_revision,
            role_hash,
            history_incarnation,
            effective_limit,
        })
    }
    #[must_use]
    pub(crate) const fn after(&self) -> &EntityKey {
        &self.after
    }
    #[must_use]
    pub(crate) const fn observation_revision(&self) -> Option<CommitSequence> {
        self.observation_revision
    }
    #[must_use]
    pub(crate) const fn snapshot_frontier(&self) -> Option<CommitSequence> {
        self.snapshot_frontier
    }
    #[must_use]
    pub(crate) const fn capability_identity(&self) -> (CapabilityId, NonZeroU64) {
        (self.capability_id, self.capability_revision)
    }
    #[must_use]
    pub(crate) const fn role_hash(&self) -> ApplicationRoleHash {
        self.role_hash
    }
    #[must_use]
    pub(crate) const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

impl IndexScanCursorState {
    #[must_use]
    pub(crate) const fn new(
        after: IndexEntryKey,
        epoch: IndexEpochPosition,
        policy: IndexScanCursorPolicy,
    ) -> Self {
        Self {
            after,
            epoch,
            policy,
        }
    }

    #[must_use]
    pub(crate) const fn after(&self) -> &IndexEntryKey {
        &self.after
    }

    #[must_use]
    pub(crate) const fn epoch(&self) -> IndexEpochPosition {
        self.epoch
    }

    #[must_use]
    pub(crate) const fn policy(&self) -> &IndexScanCursorPolicy {
        &self.policy
    }
}

/// Caller-reconstructible normalized identity for one projection query.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ProjectionCursorLookup {
    contract: CursorContractIdentity,
    identity: ProjectionIdentity,
    leading_components: Vec<CanonicalValue>,
    required_sequence: Option<CommitSequence>,
    wait: Duration,
    requested_limit: PageLimit,
}

impl ProjectionCursorLookup {
    pub(crate) fn new(
        contract: CursorContractIdentity,
        identity: ProjectionIdentity,
        leading_components: Vec<CanonicalValue>,
        required_sequence: Option<CommitSequence>,
        wait: Duration,
        requested_limit: PageLimit,
    ) -> Result<Self, CursorBindingError> {
        if contract.lineage() != identity.contract_lineage()
            || leading_components.len() > MAX_PROJECTION_COMPONENTS
            || wait > MAX_PROJECTION_WAIT
            || (required_sequence.is_none() && !wait.is_zero())
        {
            return Err(CursorBindingError);
        }
        Ok(Self {
            contract,
            identity,
            leading_components,
            required_sequence,
            wait,
            requested_limit,
        })
    }

    #[must_use]
    pub(crate) const fn identity(&self) -> &ProjectionIdentity {
        &self.identity
    }

    #[must_use]
    pub(crate) fn leading_components(&self) -> &[CanonicalValue] {
        &self.leading_components
    }

    #[must_use]
    pub(crate) const fn requested_limit(&self) -> PageLimit {
        self.requested_limit
    }
}

/// Original effective policy facts retained by a projection cursor.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ProjectionCursorPolicy {
    effective_tenant_scope: TenantScope,
    partition_constraint: PartitionConstraint,
    effective_limit: PageLimit,
}

impl ProjectionCursorPolicy {
    #[must_use]
    pub(crate) const fn new(
        effective_tenant_scope: TenantScope,
        partition_constraint: PartitionConstraint,
        effective_limit: PageLimit,
    ) -> Self {
        Self {
            effective_tenant_scope,
            partition_constraint,
            effective_limit,
        }
    }

    #[must_use]
    pub(crate) const fn effective_tenant_scope(&self) -> &TenantScope {
        &self.effective_tenant_scope
    }

    #[must_use]
    pub(crate) const fn partition_constraint(&self) -> &PartitionConstraint {
        &self.partition_constraint
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

/// Registry-only projection continuation, generation/frontier fence, and policy facts.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ProjectionCursorState {
    continuation: ProjectionContinuation,
    policy: ProjectionCursorPolicy,
}

impl ProjectionCursorState {
    #[must_use]
    pub(crate) const fn new(
        continuation: ProjectionContinuation,
        policy: ProjectionCursorPolicy,
    ) -> Self {
        Self {
            continuation,
            policy,
        }
    }

    #[must_use]
    pub(crate) const fn continuation(&self) -> &ProjectionContinuation {
        &self.continuation
    }

    #[must_use]
    pub(crate) fn page_fence(&self) -> ProjectionPageFence {
        ProjectionPageFence::new(
            self.continuation.identity().clone(),
            self.continuation.generation(),
            self.continuation.observed_frontier(),
        )
    }

    #[must_use]
    pub(crate) const fn policy(&self) -> &ProjectionCursorPolicy {
        &self.policy
    }
}

/// Caller-reconstructible identity for one payload-free outbox scan.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct OutboxCursorLookup {
    requested_limit: PageLimit,
}

impl OutboxCursorLookup {
    #[must_use]
    pub(crate) const fn new(requested_limit: PageLimit) -> Self {
        Self { requested_limit }
    }

    #[must_use]
    pub(crate) const fn requested_limit(self) -> PageLimit {
        self.requested_limit
    }
}

/// Original effective policy facts retained by an outbox-status cursor.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct OutboxCursorPolicy {
    effective_tenant_scope: TenantScope,
    partition_constraint: PartitionConstraint,
    effective_limit: PageLimit,
}

impl OutboxCursorPolicy {
    #[must_use]
    pub(crate) const fn new(
        effective_tenant_scope: TenantScope,
        partition_constraint: PartitionConstraint,
        effective_limit: PageLimit,
    ) -> Self {
        Self {
            effective_tenant_scope,
            partition_constraint,
            effective_limit,
        }
    }

    #[must_use]
    pub(crate) const fn effective_tenant_scope(&self) -> &TenantScope {
        &self.effective_tenant_scope
    }

    #[must_use]
    pub(crate) const fn partition_constraint(&self) -> &PartitionConstraint {
        &self.partition_constraint
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

/// Registry-only outbox continuation and prior policy facts.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct OutboxCursorState {
    after: EventId,
    policy: OutboxCursorPolicy,
}

impl OutboxCursorState {
    #[must_use]
    pub(crate) const fn new(after: EventId, policy: OutboxCursorPolicy) -> Self {
        Self { after, policy }
    }

    #[must_use]
    pub(crate) const fn after(&self) -> EventId {
        self.after
    }

    #[must_use]
    pub(crate) const fn policy(&self) -> &OutboxCursorPolicy {
        &self.policy
    }
}

// The complete command catalog is the closed fixed-tool inventory followed by
// at most one tool for each command declaration in the active bundle.
const MAX_COMMAND_DISCOVERY_CURSOR_CANDIDATES: usize =
    FixedToolCandidate::ALL.len() + MAX_DECLARATIONS_PER_KIND;
// Resource discovery contributes four process-wide resources plus, for an
// active bundle, one contract version, one schema per entity, three artifacts
// per command, and one status resource per projection.
const FIXED_RESOURCE_DISCOVERY_CANDIDATES: usize = 4;
const CONTRACT_VERSION_RESOURCE_CANDIDATES: usize = 1;
const RESOURCE_CANDIDATES_PER_COMMAND: usize = 3;
const MAX_RESOURCE_DISCOVERY_CURSOR_CANDIDATES: usize = FIXED_RESOURCE_DISCOVERY_CANDIDATES
    + CONTRACT_VERSION_RESOURCE_CANDIDATES
    + MAX_DECLARATIONS_PER_KIND
    + (RESOURCE_CANDIDATES_PER_COMMAND * MAX_DECLARATIONS_PER_KIND)
    + MAX_DECLARATIONS_PER_KIND;

/// Caller-reconstructible identity for one command-tool discovery page.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct CommandDiscoveryCursorLookup {
    requested_limit: PageLimit,
    representation: DiscoveryRepresentation,
}

impl CommandDiscoveryCursorLookup {
    #[must_use]
    pub(crate) const fn new(
        requested_limit: PageLimit,
        representation: DiscoveryRepresentation,
    ) -> Self {
        Self {
            requested_limit,
            representation,
        }
    }

    #[must_use]
    pub(crate) const fn requested_limit(self) -> PageLimit {
        self.requested_limit
    }
}

/// Registry-only command discovery continuation, fence, and visibility policy.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct CommandDiscoveryCursorState {
    after_candidate: usize,
    fence: DiscoveryCatalogFence,
    visibility: Vec<bool>,
    effective_limit: PageLimit,
}

impl CommandDiscoveryCursorState {
    pub(crate) fn new(
        after_candidate: usize,
        fence: DiscoveryCatalogFence,
        visibility: Vec<bool>,
        effective_limit: PageLimit,
    ) -> Result<Self, CursorBindingError> {
        if visibility.len() > MAX_COMMAND_DISCOVERY_CURSOR_CANDIDATES
            || after_candidate >= visibility.len()
        {
            return Err(CursorBindingError);
        }
        Ok(Self {
            after_candidate,
            fence,
            visibility,
            effective_limit,
        })
    }

    #[must_use]
    pub(crate) const fn after_candidate(&self) -> usize {
        self.after_candidate
    }

    #[must_use]
    pub(crate) const fn fence(&self) -> &DiscoveryCatalogFence {
        &self.fence
    }

    #[must_use]
    pub(crate) fn visibility(&self) -> &[bool] {
        &self.visibility
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

/// Caller-reconstructible identity for one resource discovery page.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ResourceDiscoveryCursorLookup {
    requested_limit: PageLimit,
    representation: DiscoveryRepresentation,
    kind: ResourceDiscoveryKind,
}

impl ResourceDiscoveryCursorLookup {
    #[must_use]
    pub(crate) const fn new(
        requested_limit: PageLimit,
        representation: DiscoveryRepresentation,
        kind: ResourceDiscoveryKind,
    ) -> Self {
        Self {
            requested_limit,
            representation,
            kind,
        }
    }

    #[must_use]
    pub(crate) const fn requested_limit(self) -> PageLimit {
        self.requested_limit
    }
}

/// Prior resource visibility retained so continuation policy can only narrow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ResourceDiscoveryCursorVisibility {
    Hidden,
    Visible,
    VisibleEntityFields(Vec<FieldId>),
}

/// Registry-only resource discovery continuation, fence, and visibility policy.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ResourceDiscoveryCursorState {
    after_candidate: usize,
    fence: DiscoveryCatalogFence,
    visibility: Vec<ResourceDiscoveryCursorVisibility>,
    effective_limit: PageLimit,
}

/// Caller-reconstructible identity for one symbolic application-catalog page.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct ApplicationCatalogCursorLookup {
    requested_limit: NonZeroU16,
}

impl ApplicationCatalogCursorLookup {
    #[must_use]
    pub(crate) const fn new(requested_limit: NonZeroU16) -> Self {
        Self { requested_limit }
    }

    #[must_use]
    pub(crate) const fn requested_limit(self) -> NonZeroU16 {
        self.requested_limit
    }
}

/// Registry-only application-catalog continuation and narrowing state.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct ApplicationCatalogCursorState {
    after_candidate: usize,
    contract_lineage: ContractLineage,
    contract_version: ContractVersion,
    contract_hash: ContractBundleHash,
    module_hash: Option<riffdb_types::QueryModuleHash>,
    authority_visibility: Vec<bool>,
    effective_limit: NonZeroU16,
}

impl ApplicationCatalogCursorState {
    pub(crate) fn new(
        after_candidate: usize,
        contract_lineage: ContractLineage,
        contract_version: ContractVersion,
        contract_hash: ContractBundleHash,
        module_hash: Option<riffdb_types::QueryModuleHash>,
        authority_visibility: Vec<bool>,
        effective_limit: NonZeroU16,
    ) -> Result<Self, CursorBindingError> {
        if authority_visibility.is_empty()
            || authority_visibility.len() > MAX_APPLICATION_CATALOG_AUTHORITIES
        {
            return Err(CursorBindingError);
        }
        Ok(Self {
            after_candidate,
            contract_lineage,
            contract_version,
            contract_hash,
            module_hash,
            authority_visibility,
            effective_limit,
        })
    }

    #[must_use]
    pub(crate) const fn after_candidate(&self) -> usize {
        self.after_candidate
    }

    #[must_use]
    pub(crate) const fn contract_lineage(&self) -> &ContractLineage {
        &self.contract_lineage
    }

    #[must_use]
    pub(crate) const fn contract_version(&self) -> ContractVersion {
        self.contract_version
    }

    #[must_use]
    pub(crate) const fn contract_hash(&self) -> ContractBundleHash {
        self.contract_hash
    }

    #[must_use]
    pub(crate) const fn module_hash(&self) -> Option<riffdb_types::QueryModuleHash> {
        self.module_hash
    }

    #[must_use]
    pub(crate) fn authority_visibility(&self) -> &[bool] {
        &self.authority_visibility
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> NonZeroU16 {
        self.effective_limit
    }
}

impl ResourceDiscoveryCursorState {
    pub(crate) fn new(
        after_candidate: usize,
        fence: DiscoveryCatalogFence,
        visibility: Vec<ResourceDiscoveryCursorVisibility>,
        effective_limit: PageLimit,
    ) -> Result<Self, CursorBindingError> {
        let fields = visibility.iter().try_fold(0usize, |total, visibility| {
            let count = match visibility {
                ResourceDiscoveryCursorVisibility::VisibleEntityFields(fields) => fields.len(),
                ResourceDiscoveryCursorVisibility::Hidden
                | ResourceDiscoveryCursorVisibility::Visible => 0,
            };
            total.checked_add(count)
        });
        if visibility.len() > MAX_RESOURCE_DISCOVERY_CURSOR_CANDIDATES
            || after_candidate >= visibility.len()
            || fields.is_none_or(|fields| fields > MAX_CAPABILITY_FIELD_VISIBILITY)
        {
            return Err(CursorBindingError);
        }
        Ok(Self {
            after_candidate,
            fence,
            visibility,
            effective_limit,
        })
    }

    #[must_use]
    pub(crate) const fn after_candidate(&self) -> usize {
        self.after_candidate
    }

    #[must_use]
    pub(crate) const fn fence(&self) -> &DiscoveryCatalogFence {
        &self.fence
    }

    #[must_use]
    pub(crate) fn visibility(&self) -> &[ResourceDiscoveryCursorVisibility] {
        &self.visibility
    }

    #[must_use]
    pub(crate) const fn effective_limit(&self) -> PageLimit {
        self.effective_limit
    }
}

/// A checked operation-specific cursor binding could not be joined.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CursorBindingError;

/// Complete caller-reconstructible binding for one RiffQL continuation.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct QueryCursorLookup {
    contract: CursorContractIdentity,
    module_hash: Option<riffdb_types::QueryModuleHash>,
    plan_hash: QueryPlanHash,
    parameter_hash: QueryParameterHash,
    capability_id: CapabilityId,
    capability_revision: NonZeroU64,
}

impl QueryCursorLookup {
    #[must_use]
    pub(crate) const fn new(
        contract: CursorContractIdentity,
        module_hash: Option<riffdb_types::QueryModuleHash>,
        plan_hash: QueryPlanHash,
        parameter_hash: QueryParameterHash,
        capability_id: CapabilityId,
        capability_revision: NonZeroU64,
    ) -> Self {
        Self {
            contract,
            module_hash,
            plan_hash,
            parameter_hash,
            capability_id,
            capability_revision,
        }
    }
}

/// One native participant retained by an authorized opaque continuation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProviderEpochLeaseEntry {
    pub(crate) step_index: usize,
    pub(crate) partition: riffdb_types::PartitionKeyHash,
    pub(crate) lease: crate::ProviderEpochLeaseV1,
}

type AdmittedEpochLeaseCollection =
    riffdb_types::exact_provider_budget_v1::ProviderAllocation<Vec<ProviderEpochLeaseEntry>>;

/// Immutable participant collection; its charge drops after the complete vector.
#[derive(Clone, Default)]
pub(crate) struct QueryProviderEpochLeases(
    Option<
        riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
            Vec<ProviderEpochLeaseEntry>,
        >,
    >,
);

impl PartialEq for QueryProviderEpochLeases {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_deref() == other.0.as_deref()
    }
}
impl Eq for QueryProviderEpochLeases {}

impl QueryProviderEpochLeases {
    pub(crate) fn get(
        &self,
        step_index: usize,
        partition: riffdb_types::PartitionKeyHash,
    ) -> Option<&crate::ProviderEpochLeaseV1> {
        self.0
            .as_ref()?
            .iter()
            .find(|entry| entry.step_index == step_index && entry.partition == partition)
            .map(|entry| &entry.lease)
    }
}

/// Construction retains admitted collection work through every partial Drop.
#[derive(Default)]
pub(crate) struct QueryProviderEpochLeaseBuilder {
    entries: Vec<ProviderEpochLeaseEntry>,
    // Last: cancellation destroys the entire vector before releasing work.
    work: Option<riffdb_types::exact_provider_budget_v1::Reservation>,
}
impl QueryProviderEpochLeaseBuilder {
    pub(crate) fn push(
        &mut self,
        entry: ProviderEpochLeaseEntry,
        work: riffdb_types::exact_provider_budget_v1::Reservation,
    ) -> Result<(), riffdb_types::exact_provider_budget_v1::BudgetUnavailable> {
        match self.work.as_mut() {
            Some(existing) => existing.absorb(work)?,
            None => self.work = Some(work),
        }
        self.entries.push(entry);
        Ok(())
    }

    pub(crate) fn finish(
        self,
    ) -> Result<QueryProviderEpochLeases, riffdb_types::exact_provider_budget_v1::BudgetUnavailable>
    {
        let Self { entries, work } = self;
        match work {
            Some(work) => work
                .commit_value(entries)
                .map(|entries| QueryProviderEpochLeases(Some(entries))),
            None if entries.is_empty() => Ok(QueryProviderEpochLeases::default()),
            None => Err(riffdb_types::exact_provider_budget_v1::BudgetUnavailable),
        }
    }
}

impl fmt::Debug for QueryProviderEpochLeases {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("QueryProviderEpochLeases([REDACTED])")
    }
}

// Each native provider response admits one element's conservative contribution
// before service collection growth. At most four slots per element cover both
// small-vector minimum rounding and geometric growth. Include the capacity
// inspector's doubled allocation allowance and both allocation/charge Arc headers. Cursor
// clones share the vector; a replacement receives newly admitted responses.
pub(crate) const fn provider_epoch_cursor_collection_allowance() -> u64 {
    const fn arc<T>() -> usize {
        2 * (std::mem::size_of::<T>() + 2 * std::mem::size_of::<usize>())
            + 2 * std::mem::align_of::<T>()
            + 256
    }
    (8 * std::mem::size_of::<ProviderEpochLeaseEntry>()
        + 2 * std::mem::align_of::<ProviderEpochLeaseEntry>()
        + 256
        + arc::<AdmittedEpochLeaseCollection>()
        + arc::<riffdb_types::exact_provider_budget_v1::OwnershipCharge>()) as u64
}

/// Registry-only engine continuation; never serialized into the public token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QueryCursorState {
    continuation: QueryContinuation,
    snapshot_head: u64,
    minimum_application_head: Option<u64>,
    admission_head_fenced: bool,
    provider_leases: QueryProviderEpochLeases,
}

/// Retained projected-table provider snapshot for multi-page cursor continuation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RetainedProjectedTableSnapshotV1 {
    pub(crate) candidate_rows: Vec<riffdb_query_executor::QueryRow>,
    pub(crate) application_head: u64,
    pub(crate) epoch_key: String,
    pub(crate) epoch: u64,
    /// A columnar source keeps its pinned snapshot instead of candidate rows.
    pub(crate) columnar: Option<RetainedColumnarPinV1>,
}

/// One org's view of the columnar snapshot a cursor's first page read, and the
/// cursor's position in it.
///
/// Each continuation page reads this exact snapshot again, so pages never
/// cross frontiers, and the cursor keeps a position rather than the matching
/// rows. The slice shares the org's immutable segments and owns only its delta.
#[derive(Clone, Debug)]
pub(crate) struct RetainedColumnarPinV1 {
    pub(crate) definition: riffdb_columnar::RegisteredDefinition,
    pub(crate) snapshot: Arc<riffdb_columnar::ColumnarSnapshot>,
    /// Last returned row's position when the provider resumes the page itself;
    /// absent when the executor orders and filters, and pages by offset.
    pub(crate) after: Option<riffdb_columnar::QueryRowPosition>,
    /// Row-policy admission over the slice's candidate keys, in key order, as
    /// the first page decided it. Every page must decide the same.
    pub(crate) admitted: Option<ProjectedAdmissionBitmapV1>,
}

impl PartialEq for RetainedColumnarPinV1 {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.snapshot, &other.snapshot)
            && self.definition == other.definition
            && self.after == other.after
            && self.admitted == other.admitted
    }
}
impl Eq for RetainedColumnarPinV1 {}

impl RetainedColumnarPinV1 {
    /// Definition overhead charged per pin.
    const DEFINITION_BYTES: usize = 4_096;

    /// Bytes this pin owns alone; the pinned snapshot's segments and delta
    /// are shared parts, charged through [`Self::retention`].
    fn estimated_bytes(&self) -> usize {
        Self::DEFINITION_BYTES
            .saturating_add(
                self.after
                    .as_ref()
                    .map_or(0, riffdb_columnar::QueryRowPosition::estimated_bytes),
            )
            .saturating_add(
                self.admitted
                    .as_ref()
                    .map_or(0, ProjectedAdmissionBitmapV1::estimated_bytes),
            )
    }
}

/// Which of an ordered candidate key list one row policy admits.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ProjectedAdmissionBitmapV1 {
    entity: riffdb_types::EntityTypeId,
    candidates: usize,
    words: Vec<u64>,
}

impl ProjectedAdmissionBitmapV1 {
    pub(crate) fn new(
        entity: riffdb_types::EntityTypeId,
        admitted: impl ExactSizeIterator<Item = bool>,
    ) -> Self {
        let candidates = admitted.len();
        let mut words = vec![0_u64; candidates.div_ceil(64)];
        for (index, admits) in admitted.enumerate() {
            if admits {
                words[index / 64] |= 1 << (index % 64);
            }
        }
        Self {
            entity,
            candidates,
            words,
        }
    }

    fn estimated_bytes(&self) -> usize {
        self.words.len().saturating_mul(8).saturating_add(32)
    }
}

impl RetainedProjectedTableSnapshotV1 {
    /// Memory this cursor keeps alive that other cursors may share: the
    /// pinned columnar snapshot's delta and each of its segments.
    #[must_use]
    pub(crate) fn retention(&self) -> SharedRetention {
        self.columnar
            .as_ref()
            .map(|pin| SharedRetention::new(pin.snapshot.retained_parts()))
            .unwrap_or_default()
    }

    /// Conservative estimate of the heap bytes this cursor owns alone, for
    /// global and per-principal cursor byte-budget enforcement (`P-12`).
    #[must_use]
    pub(crate) fn estimated_bytes(&self) -> usize {
        let mut total = self.epoch_key.len().saturating_add(128);
        if let Some(pin) = &self.columnar {
            total = total.saturating_add(pin.estimated_bytes());
        }
        for row in &self.candidate_rows {
            total = total.saturating_add(64);
            for (name, value) in row.fields() {
                let val_bytes = riffdb_types::canonical_value_encoded_len(value).unwrap_or(64);
                total = total
                    .saturating_add(name.len())
                    .saturating_add(val_bytes)
                    .saturating_add(32);
            }
        }
        total
    }
}

/// Registry-only ranked tokenized continuation bound to one retained provider snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TokenizedTextCursorState {
    next_offset: u32,
    epoch: CommitSequence,
    generation: ProjectionGeneration,
    minimum_application_head: u64,
    admission_head_fenced: bool,
    history_incarnation: u64,
    statistics_identity: [u8; 32],
    result_ceiling: u32,
    provider_lease: Option<crate::ProviderEpochLeaseV1>,
    projected_snapshot: Option<Arc<RetainedProjectedTableSnapshotV1>>,
}

impl TokenizedTextCursorState {
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub(crate) const fn new(
        next_offset: u32,
        epoch: CommitSequence,
        generation: ProjectionGeneration,
        minimum_application_head: u64,
        history_incarnation: u64,
        statistics_identity: [u8; 32],
        result_ceiling: u32,
    ) -> Self {
        Self {
            next_offset,
            epoch,
            generation,
            minimum_application_head,
            admission_head_fenced: false,
            history_incarnation,
            statistics_identity,
            result_ceiling,
            provider_lease: None,
            projected_snapshot: None,
        }
    }

    #[must_use]
    pub(crate) const fn with_admission_fence(mut self, fenced: bool) -> Self {
        self.admission_head_fenced = fenced;
        self
    }

    #[must_use]
    pub(crate) const fn admission_head_fenced(&self) -> bool {
        self.admission_head_fenced
    }

    #[must_use]
    pub(crate) fn with_provider_lease(
        mut self,
        lease: Option<crate::ProviderEpochLeaseV1>,
    ) -> Self {
        self.provider_lease = lease;
        self
    }

    #[must_use]
    pub(crate) const fn provider_lease(&self) -> Option<&crate::ProviderEpochLeaseV1> {
        self.provider_lease.as_ref()
    }

    #[must_use]
    pub(crate) fn with_projected_snapshot(
        mut self,
        snapshot: Option<Arc<RetainedProjectedTableSnapshotV1>>,
    ) -> Self {
        self.projected_snapshot = snapshot;
        self
    }

    #[must_use]
    pub(crate) const fn projected_snapshot(
        &self,
    ) -> Option<&Arc<RetainedProjectedTableSnapshotV1>> {
        self.projected_snapshot.as_ref()
    }

    #[must_use]
    pub(crate) const fn next_offset(&self) -> u32 {
        self.next_offset
    }
    #[must_use]
    pub(crate) const fn epoch(&self) -> CommitSequence {
        self.epoch
    }
    #[must_use]
    pub(crate) const fn generation(&self) -> ProjectionGeneration {
        self.generation
    }
    #[must_use]
    pub(crate) const fn minimum_application_head(&self) -> u64 {
        self.minimum_application_head
    }
    #[must_use]
    pub(crate) const fn history_incarnation(&self) -> u64 {
        self.history_incarnation
    }
    #[must_use]
    pub(crate) const fn statistics_identity(&self) -> [u8; 32] {
        self.statistics_identity
    }
    #[must_use]
    pub(crate) const fn result_ceiling(&self) -> u32 {
        self.result_ceiling
    }
}

/// Caller-reconstructible protected-consumer binding.
///
/// The durable checkpoint is deliberately absent. It remains registry-only so
/// neither a token nor a binding mismatch can disclose hidden event progress.
#[derive(Clone, Eq, PartialEq)]
pub(crate) struct EventConsumerProgressCursorLookup {
    consumer: EventConsumerIdentityHash,
    history_incarnation: u64,
    capability_id: CapabilityId,
    capability_revision: std::num::NonZeroU64,
    application_role_hash: ApplicationRoleHash,
}

impl EventConsumerProgressCursorLookup {
    #[must_use]
    pub(crate) const fn new(
        consumer: EventConsumerIdentityHash,
        history_incarnation: u64,
        capability_id: CapabilityId,
        capability_revision: std::num::NonZeroU64,
        application_role_hash: ApplicationRoleHash,
    ) -> Self {
        Self {
            consumer,
            history_incarnation,
            capability_id,
            capability_revision,
            application_role_hash,
        }
    }
}

/// Registry-only protected-consumer progress.
///
/// This exact state is checked against storage before a supplied token may
/// continue an invocation. It is never serialized into the public token.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EventConsumerProgressCursorState {
    revision: EventConsumerRevision,
    checkpoint: Option<EventId>,
    scan: ProtectedEventDeliveryProgressV1,
}

impl EventConsumerProgressCursorState {
    #[must_use]
    pub(crate) const fn new(revision: EventConsumerRevision, checkpoint: Option<EventId>) -> Self {
        Self {
            revision,
            checkpoint,
            scan: ProtectedEventDeliveryProgressV1 {
                delivery: None,
                cause: None,
            },
        }
    }

    #[must_use]
    pub(crate) const fn with_scan(mut self, scan: ProtectedEventDeliveryProgressV1) -> Self {
        self.scan = scan;
        self
    }

    #[must_use]
    pub(crate) const fn scan(&self) -> ProtectedEventDeliveryProgressV1 {
        self.scan
    }

    #[must_use]
    pub(crate) const fn revision(&self) -> EventConsumerRevision {
        self.revision
    }

    #[must_use]
    pub(crate) const fn checkpoint(&self) -> Option<EventId> {
        self.checkpoint
    }
}

impl QueryCursorState {
    #[must_use]
    pub(crate) const fn new(
        continuation: QueryContinuation,
        snapshot_head: u64,
        minimum_application_head: Option<u64>,
        admission_head_fenced: bool,
    ) -> Self {
        Self {
            continuation,
            snapshot_head,
            minimum_application_head,
            admission_head_fenced,
            provider_leases: QueryProviderEpochLeases(None),
        }
    }

    #[must_use]
    pub(crate) fn with_provider_leases(mut self, leases: QueryProviderEpochLeases) -> Self {
        self.provider_leases = leases;
        self
    }

    #[must_use]
    pub(crate) const fn provider_leases(&self) -> &QueryProviderEpochLeases {
        &self.provider_leases
    }

    #[must_use]
    pub(crate) const fn continuation(&self) -> &QueryContinuation {
        &self.continuation
    }

    #[must_use]
    pub(crate) const fn minimum_application_head(&self) -> Option<u64> {
        self.minimum_application_head
    }

    #[must_use]
    pub(crate) const fn snapshot_head(&self) -> u64 {
        self.snapshot_head
    }

    #[must_use]
    pub(crate) const fn admission_head_fenced(&self) -> bool {
        self.admission_head_fenced
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) enum ServiceCursorLookup {
    EventReplay(EventReplayCursorLookup),
    CommitScan(CommitScanCursorLookup),
    IndexScan(IndexScanCursorLookup),
    VectorInspection(VectorInspectionCursorLookup),
    Projection(ProjectionCursorLookup),
    Outbox(OutboxCursorLookup),
    CommandDiscovery(CommandDiscoveryCursorLookup),
    ResourceDiscovery(ResourceDiscoveryCursorLookup),
    ApplicationCatalog(ApplicationCatalogCursorLookup),
    Query(QueryCursorLookup),
    TokenizedText(QueryCursorLookup),
    EventConsumerProgress(EventConsumerProgressCursorLookup),
}

#[derive(Clone)]
pub(crate) enum ServiceCursorState {
    EventReplay(Arc<EventReplayCursorState>),
    CommitScan(Arc<CommitScanCursorState>),
    IndexScan(Arc<IndexScanCursorState>),
    VectorInspection(Arc<VectorInspectionCursorState>),
    Projection(Arc<ProjectionCursorState>),
    Outbox(Arc<OutboxCursorState>),
    CommandDiscovery(Arc<CommandDiscoveryCursorState>),
    ResourceDiscovery(Arc<ResourceDiscoveryCursorState>),
    ApplicationCatalog(Arc<ApplicationCatalogCursorState>),
    Query(Arc<QueryCursorState>),
    TokenizedText(Arc<TokenizedTextCursorState>),
    EventConsumerProgress(Arc<EventConsumerProgressCursorState>),
}

type SharedServiceCursorRegistry = CursorRegistry<
    ActorId,
    ServiceCursorLookup,
    ServiceCursorState,
    Arc<dyn CursorTokenGenerator>,
    Arc<dyn CursorMonotonicClock>,
>;

type ServiceCursorRegistration =
    CursorRegistration<ActorId, ServiceCursorLookup, ServiceCursorState>;

/// One globally bounded process-local namespace with typed operation-specific accessors.
pub(crate) struct ServiceCursorRegistries {
    registry: SharedServiceCursorRegistry,
}

/// One registered cursor that is removed unless its enclosing audited result is
/// durably terminal and ready for immediate release.
///
/// When a query continuation replaces a prior live token for the same principal
/// and exact query identity, the prior token is retained until [`Self::publish`]
/// so a failed invocation cannot destroy a client's valid cursor. Publication
/// enforces single-live for the binding regardless of concurrent interleaving.
pub(crate) struct CursorPublicationGuard<'a> {
    registries: &'a ServiceCursorRegistries,
    token: CursorToken,
    supersedes: Option<CursorToken>,
    capacity_evicted: bool,
    published: bool,
    /// When set, [`Self::publish`] makes this token the sole live entry for the
    /// exact binding (last-publish-wins under concurrency).
    exclusive: Option<(
        CursorBinding<ActorId, ServiceCursorLookup>,
        Arc<ServiceCursorState>,
    )>,
}

impl CursorPublicationGuard<'_> {
    #[must_use]
    pub(crate) const fn token(&self) -> CursorToken {
        self.token
    }

    /// Reports whether capacity eviction occurred while registering this token.
    #[must_use]
    pub(crate) const fn capacity_evicted(&self) -> bool {
        self.capacity_evicted
    }

    /// Publishes the new token as the sole live continuation for its binding.
    pub(crate) fn publish(mut self) -> CursorToken {
        self.published = true;
        if let Some((binding, state)) = self.exclusive.take() {
            self.registries
                .registry
                .publish_exclusive(self.token, binding, state);
        } else {
            self.registries.registry.mark_published(self.token);
            if let Some(superseded) = self.supersedes.take() {
                self.registries.registry.remove(superseded);
            }
        }
        self.token
    }
}

impl Drop for CursorPublicationGuard<'_> {
    fn drop(&mut self) {
        if !self.published {
            // Only the unpublished new token is removed; a retained prior stays.
            self.registries.registry.remove(self.token);
        }
    }
}

impl ServiceCursorRegistries {
    #[must_use]
    pub(crate) fn new(
        generator: Arc<dyn CursorTokenGenerator>,
        clock: Arc<dyn CursorMonotonicClock>,
    ) -> Self {
        Self {
            registry: CursorRegistry::new(generator, clock),
        }
    }

    pub(crate) fn register_commit_scan(
        &self,
        principal: &ActorId,
        lookup: CommitScanCursorLookup,
        state: CommitScanCursorState,
    ) -> Result<ServiceCursorRegistration, CursorUnavailable> {
        if state.policy().effective_limit() > lookup.requested_limit() {
            return Err(CursorUnavailable);
        }
        self.registry.register(
            CursorBinding::new(principal.clone(), ServiceCursorLookup::CommitScan(lookup)),
            ServiceCursorState::CommitScan(Arc::new(state)),
        )
    }

    pub(crate) fn register_event_replay_unpublished(
        &self,
        principal: &ActorId,
        lookup: EventReplayCursorLookup,
        state: EventReplayCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        if state.effective_limit() > lookup.requested_limit() {
            return Err(CursorUnavailable);
        }
        let registration = self.registry.register(
            CursorBinding::new(principal.clone(), ServiceCursorLookup::EventReplay(lookup)),
            ServiceCursorState::EventReplay(Arc::new(state)),
        )?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_event_replay(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &EventReplayCursorLookup,
    ) -> Result<Arc<EventReplayCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::EventReplay(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::EventReplay(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_commit_scan_unpublished(
        &self,
        principal: &ActorId,
        lookup: CommitScanCursorLookup,
        state: CommitScanCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        let registration = self.register_commit_scan(principal, lookup, state)?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_commit_scan(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &CommitScanCursorLookup,
    ) -> Result<Arc<CommitScanCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(principal.clone(), ServiceCursorLookup::CommitScan(*lookup)),
        )?;
        match state.as_ref() {
            ServiceCursorState::CommitScan(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_index_scan(
        &self,
        principal: &ActorId,
        lookup: IndexScanCursorLookup,
        state: IndexScanCursorState,
    ) -> Result<ServiceCursorRegistration, CursorUnavailable> {
        if state.after().index_id() != lookup.index_id()
            || !state
                .after()
                .as_bytes()
                .starts_with(lookup.prefix().as_bytes())
            || state.policy().effective_limit() > lookup.requested_limit()
            || !fields_are_subset(
                state.policy().visible_fields().as_slice(),
                lookup.requested_fields().as_slice(),
            )
        {
            return Err(CursorUnavailable);
        }
        self.registry.register(
            CursorBinding::new(principal.clone(), ServiceCursorLookup::IndexScan(lookup)),
            ServiceCursorState::IndexScan(Arc::new(state)),
        )
    }

    pub(crate) fn register_index_scan_unpublished(
        &self,
        principal: &ActorId,
        lookup: IndexScanCursorLookup,
        state: IndexScanCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        let registration = self.register_index_scan(principal, lookup, state)?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_index_scan(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &IndexScanCursorLookup,
    ) -> Result<Arc<IndexScanCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::IndexScan(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::IndexScan(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_vector_inspection_unpublished(
        &self,
        principal: &ActorId,
        lookup: VectorInspectionCursorLookup,
        state: VectorInspectionCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        if state.after().entity_type_id() != lookup.entity()
            || state.effective_limit() > lookup.requested_limit()
        {
            return Err(CursorUnavailable);
        }
        let registration = self.registry.register(
            CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::VectorInspection(lookup),
            ),
            ServiceCursorState::VectorInspection(Arc::new(state)),
        )?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_vector_inspection(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &VectorInspectionCursorLookup,
    ) -> Result<Arc<VectorInspectionCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::VectorInspection(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::VectorInspection(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_projection(
        &self,
        principal: &ActorId,
        lookup: ProjectionCursorLookup,
        state: ProjectionCursorState,
    ) -> Result<ServiceCursorRegistration, CursorUnavailable> {
        let continuation = state.continuation();
        if continuation.identity() != lookup.identity()
            || continuation.prefix().components() != lookup.leading_components()
            || state.policy().effective_limit() > lookup.requested_limit()
        {
            return Err(CursorUnavailable);
        }
        self.registry.register(
            CursorBinding::new(principal.clone(), ServiceCursorLookup::Projection(lookup)),
            ServiceCursorState::Projection(Arc::new(state)),
        )
    }

    pub(crate) fn register_projection_unpublished(
        &self,
        principal: &ActorId,
        lookup: ProjectionCursorLookup,
        state: ProjectionCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        let registration = self.register_projection(principal, lookup, state)?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_projection(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &ProjectionCursorLookup,
    ) -> Result<Arc<ProjectionCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::Projection(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::Projection(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_outbox(
        &self,
        principal: &ActorId,
        lookup: OutboxCursorLookup,
        state: OutboxCursorState,
    ) -> Result<ServiceCursorRegistration, CursorUnavailable> {
        if state.policy().effective_limit() > lookup.requested_limit() {
            return Err(CursorUnavailable);
        }
        self.registry.register(
            CursorBinding::new(principal.clone(), ServiceCursorLookup::Outbox(lookup)),
            ServiceCursorState::Outbox(Arc::new(state)),
        )
    }

    pub(crate) fn register_outbox_unpublished(
        &self,
        principal: &ActorId,
        lookup: OutboxCursorLookup,
        state: OutboxCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        let registration = self.register_outbox(principal, lookup, state)?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_outbox(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &OutboxCursorLookup,
    ) -> Result<Arc<OutboxCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(principal.clone(), ServiceCursorLookup::Outbox(*lookup)),
        )?;
        match state.as_ref() {
            ServiceCursorState::Outbox(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_command_discovery_unpublished(
        &self,
        principal: &ActorId,
        lookup: CommandDiscoveryCursorLookup,
        state: CommandDiscoveryCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        if state.effective_limit() > lookup.requested_limit() {
            return Err(CursorUnavailable);
        }
        let registration = self.registry.register(
            CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::CommandDiscovery(lookup),
            ),
            ServiceCursorState::CommandDiscovery(Arc::new(state)),
        )?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_command_discovery(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &CommandDiscoveryCursorLookup,
    ) -> Result<Arc<CommandDiscoveryCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::CommandDiscovery(*lookup),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::CommandDiscovery(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_resource_discovery_unpublished(
        &self,
        principal: &ActorId,
        lookup: ResourceDiscoveryCursorLookup,
        state: ResourceDiscoveryCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        if state.effective_limit() > lookup.requested_limit() {
            return Err(CursorUnavailable);
        }
        let registration = self.registry.register(
            CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::ResourceDiscovery(lookup),
            ),
            ServiceCursorState::ResourceDiscovery(Arc::new(state)),
        )?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_resource_discovery(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &ResourceDiscoveryCursorLookup,
    ) -> Result<Arc<ResourceDiscoveryCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::ResourceDiscovery(*lookup),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::ResourceDiscovery(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_application_catalog_unpublished(
        &self,
        principal: &ActorId,
        lookup: ApplicationCatalogCursorLookup,
        state: ApplicationCatalogCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        if state.effective_limit() > lookup.requested_limit() {
            return Err(CursorUnavailable);
        }
        let registration = self.registry.register_replacing(
            CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::ApplicationCatalog(lookup),
            ),
            ServiceCursorState::ApplicationCatalog(Arc::new(state)),
        )?;
        Ok(self.publication_guard_exclusive(registration))
    }

    pub(crate) fn resolve_application_catalog(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &ApplicationCatalogCursorLookup,
    ) -> Result<Arc<ApplicationCatalogCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::ApplicationCatalog(*lookup),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::ApplicationCatalog(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_query_unpublished(
        &self,
        principal: &ActorId,
        lookup: QueryCursorLookup,
        state: QueryCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        // Query cursors are single-live per principal and exact query identity:
        // replacement executes at publish, never at registration.
        let registration = self.registry.register_replacing(
            CursorBinding::new(principal.clone(), ServiceCursorLookup::Query(lookup)),
            ServiceCursorState::Query(Arc::new(state)),
        )?;
        Ok(self.publication_guard_exclusive(registration))
    }

    pub(crate) fn resolve_query(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &QueryCursorLookup,
    ) -> Result<Arc<QueryCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::Query(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::Query(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_tokenized_text_unpublished(
        &self,
        principal: &ActorId,
        lookup: QueryCursorLookup,
        state: TokenizedTextCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorRegistrationError> {
        let (retained_bytes, shared) = state
            .projected_snapshot()
            .map_or((0, SharedRetention::default()), |snapshot| {
                (snapshot.estimated_bytes(), snapshot.retention())
            });
        let registration = self.registry.register_replacing_with_retention(
            CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::TokenizedText(lookup),
            ),
            ServiceCursorState::TokenizedText(Arc::new(state)),
            retained_bytes,
            shared,
        )?;
        Ok(self.publication_guard_exclusive(registration))
    }

    pub(crate) fn resolve_tokenized_text(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &QueryCursorLookup,
    ) -> Result<Arc<TokenizedTextCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::TokenizedText(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::TokenizedText(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn register_event_consumer_progress_unpublished(
        &self,
        principal: &ActorId,
        lookup: EventConsumerProgressCursorLookup,
        state: EventConsumerProgressCursorState,
    ) -> Result<CursorPublicationGuard<'_>, CursorUnavailable> {
        // Protected progress cursors are immutable retained seek/replay
        // positions, not a single forward-only query continuation. Keeping
        // earlier bounded tokens live until ordinary expiry lets an authorized
        // consumer deliberately replay under current policy without exposing
        // the raw event checkpoint.
        let registration = self.registry.register(
            CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::EventConsumerProgress(lookup),
            ),
            ServiceCursorState::EventConsumerProgress(Arc::new(state)),
        )?;
        Ok(self.publication_guard(registration))
    }

    pub(crate) fn resolve_event_consumer_progress(
        &self,
        token: CursorToken,
        principal: &ActorId,
        lookup: &EventConsumerProgressCursorLookup,
    ) -> Result<Arc<EventConsumerProgressCursorState>, CursorAccessError> {
        let state = self.registry.resolve(
            token,
            &CursorBinding::new(
                principal.clone(),
                ServiceCursorLookup::EventConsumerProgress(lookup.clone()),
            ),
        )?;
        match state.as_ref() {
            ServiceCursorState::EventConsumerProgress(state) => Ok(Arc::clone(state)),
            _ => Err(CursorAccessError::Unavailable),
        }
    }

    pub(crate) fn active_count(&self) -> Result<u32, CursorUnavailable> {
        self.registry.active_count()
    }

    fn publication_guard(
        &self,
        registration: ServiceCursorRegistration,
    ) -> CursorPublicationGuard<'_> {
        CursorPublicationGuard {
            registries: self,
            token: registration.token(),
            supersedes: registration.supersedes(),
            capacity_evicted: registration.evicted(),
            published: false,
            exclusive: None,
        }
    }

    fn publication_guard_exclusive(
        &self,
        registration: ServiceCursorRegistration,
    ) -> CursorPublicationGuard<'_> {
        CursorPublicationGuard {
            registries: self,
            token: registration.token(),
            supersedes: registration.supersedes(),
            capacity_evicted: registration.evicted(),
            published: false,
            exclusive: Some((registration.binding, registration.state)),
        }
    }
}

fn fields_are_subset(candidate: &[FieldId], requested: &[FieldId]) -> bool {
    let mut requested = requested.iter().peekable();
    for candidate in candidate {
        while requested.peek().is_some_and(|field| *field < candidate) {
            requested.next();
        }
        if requested.next() != Some(candidate) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Barrier, Mutex};
    use std::thread;

    use super::*;

    type Lookup = (u8, u8, u8, u8, u8);

    struct CheckedContinuation {
        continuation: u16,
        policy: u8,
        fence: u8,
    }

    struct FixedClock(Mutex<Result<CursorTick, CursorClockError>>);

    impl FixedClock {
        fn at(seconds: u64) -> Self {
            Self(Mutex::new(Ok(tick(seconds))))
        }

        fn set(&self, seconds: u64) {
            *self.0.lock().expect("clock lock") = Ok(tick(seconds));
        }

        fn set_tick(&self, tick: CursorTick) {
            *self.0.lock().expect("clock lock") = Ok(tick);
        }
    }

    impl CursorMonotonicClock for FixedClock {
        fn now(&self) -> Result<CursorTick, CursorClockError> {
            *self.0.lock().map_err(|_| CursorClockError)?
        }
    }

    struct SequentialGenerator(Mutex<u128>);

    impl SequentialGenerator {
        fn new() -> Self {
            Self(Mutex::new(0))
        }
    }

    impl CursorTokenGenerator for SequentialGenerator {
        fn fill_cursor_token(
            &self,
            destination: &mut [u8; CURSOR_TOKEN_BYTES],
        ) -> Result<(), CursorTokenGenerationError> {
            let mut next = self.0.lock().map_err(|_| CursorTokenGenerationError)?;
            *destination = next.to_be_bytes();
            *next = next.checked_add(1).ok_or(CursorTokenGenerationError)?;
            Ok(())
        }
    }

    struct ScriptedGenerator(Mutex<VecDeque<[u8; CURSOR_TOKEN_BYTES]>>);

    impl ScriptedGenerator {
        fn new(tokens: impl IntoIterator<Item = [u8; CURSOR_TOKEN_BYTES]>) -> Self {
            Self(Mutex::new(tokens.into_iter().collect()))
        }
    }

    impl CursorTokenGenerator for ScriptedGenerator {
        fn fill_cursor_token(
            &self,
            destination: &mut [u8; CURSOR_TOKEN_BYTES],
        ) -> Result<(), CursorTokenGenerationError> {
            *destination = self
                .0
                .lock()
                .map_err(|_| CursorTokenGenerationError)?
                .pop_front()
                .ok_or(CursorTokenGenerationError)?;
            Ok(())
        }
    }

    struct CoordinatedCollisionGenerator {
        first_attempts: Barrier,
        calls: AtomicUsize,
    }

    impl CoordinatedCollisionGenerator {
        fn new() -> Self {
            Self {
                first_attempts: Barrier::new(2),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl CursorTokenGenerator for CoordinatedCollisionGenerator {
        fn fill_cursor_token(
            &self,
            destination: &mut [u8; CURSOR_TOKEN_BYTES],
        ) -> Result<(), CursorTokenGenerationError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call < 2 {
                *destination = [0x77; CURSOR_TOKEN_BYTES];
                self.first_attempts.wait();
            } else {
                *destination = (call as u128).to_be_bytes();
            }
            Ok(())
        }
    }

    fn tick(seconds: u64) -> CursorTick {
        CursorTick::from_process_elapsed(Duration::from_secs(seconds)).expect("bounded test tick")
    }

    fn lookup(seed: u8) -> Lookup {
        (seed, seed, seed, seed, seed)
    }

    fn binding(principal: u16, seed: u8) -> CursorBinding<u16, Lookup> {
        CursorBinding::new(principal, lookup(seed))
    }

    fn state(value: u16) -> CheckedContinuation {
        CheckedContinuation {
            continuation: value,
            policy: u8::try_from(value % 251).expect("bounded policy marker"),
            fence: u8::try_from(value % 253).expect("bounded fence marker"),
        }
    }

    #[test]
    fn page_limit_freezes_bounds_and_omission_default() {
        assert_eq!(PageLimit::default().get().get(), DEFAULT_PAGE_ITEMS);
        assert_eq!(PageLimit::new(1).expect("minimum").get().get(), 1);
        assert_eq!(PageLimit::new(500).expect("maximum").get().get(), 500);
        assert_eq!(PageLimit::new(0), Err(PageLimitError));
        assert_eq!(PageLimit::new(501), Err(PageLimitError));
    }

    #[test]
    fn token_is_exact_size_and_redacted() {
        let token = CursorToken::from_bytes([0xab; CURSOR_TOKEN_BYTES]);
        assert_eq!(std::mem::size_of::<CursorToken>(), CURSOR_TOKEN_BYTES);
        assert_eq!(token.as_bytes(), &[0xab; CURSOR_TOKEN_BYTES]);
        assert_eq!(format!("{token:?}"), "CursorToken([REDACTED])");
        assert_eq!(token.to_string(), "cursor token [REDACTED]");
        assert!(!format!("{token:?}").contains("ab"));
    }

    #[test]
    fn tick_checks_conversion_addition_and_regression() {
        assert_eq!(
            CursorTick::from_process_elapsed(Duration::MAX),
            Err(CursorTickRangeError)
        );
        assert!(
            CursorTick(u64::MAX - 1)
                .checked_add(Duration::from_nanos(2))
                .is_none()
        );
        assert!(tick(9).checked_elapsed_since(tick(10)).is_none());
        assert_eq!(
            tick(10).checked_elapsed_since(tick(9)),
            Some(Duration::from_secs(1))
        );
    }

    #[test]
    fn exact_binding_is_required_and_state_is_reusable() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let expected = binding(7, 1);
        let token = registry
            .register(expected, state(42))
            .expect("cursor registers")
            .token();

        let first = registry
            .resolve(token, &binding(7, 1))
            .expect("exact binding resolves");
        let replay = registry
            .resolve(token, &binding(7, 1))
            .expect("lost response can retry");
        assert!(Arc::ptr_eq(&first, &replay));
        assert_eq!(first.continuation, 42);
        assert_eq!(first.policy, 42);
        assert_eq!(first.fence, 42);

        for mismatched in [binding(8, 1), binding(7, 2)] {
            assert!(matches!(
                registry.resolve(token, &mismatched),
                Err(CursorAccessError::InvalidCursor)
            ));
        }
    }

    #[test]
    fn every_caller_known_lookup_component_participates_in_exact_binding() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let token = registry
            .register(binding(1, 1), state(9))
            .expect("cursor registers")
            .token();
        let mismatches = [
            (2, 1, 1, 1, 1),
            (1, 2, 1, 1, 1),
            (1, 1, 2, 1, 1),
            (1, 1, 1, 2, 1),
            (1, 1, 1, 1, 2),
        ];
        for mismatch in mismatches {
            assert!(matches!(
                registry.resolve(token, &CursorBinding::new(1, mismatch)),
                Err(CursorAccessError::InvalidCursor)
            ));
        }
    }

    #[test]
    fn exact_expiry_invalidates_without_sleeping_and_releases_capacity() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let token = registry
            .register(binding(1, 1), state(1))
            .expect("cursor registers")
            .token();
        assert!(registry.resolve(token, &binding(1, 1)).is_ok());

        registry.clock.set(300);
        assert!(matches!(
            registry.resolve(token, &binding(1, 1)),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(registry.register(binding(1, 1), state(2)).is_ok());
    }

    #[test]
    fn regression_and_expiry_add_overflow_fail_closed() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(10));
        let token = registry
            .register(binding(1, 1), state(1))
            .expect("cursor registers")
            .token();
        registry.clock.set(9);
        assert!(matches!(
            registry.resolve(token, &binding(1, 1)),
            Err(CursorAccessError::Unavailable)
        ));

        let overflowing = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        overflowing.clock.set_tick(CursorTick(u64::MAX));
        assert!(
            overflowing.register(binding(2, 2), state(2)).is_err(),
            "overflowing lifetime fails closed"
        );
    }

    #[test]
    fn three_collisions_match_token_source_unavailability() {
        let a = [1; CURSOR_TOKEN_BYTES];
        let b = [2; CURSOR_TOKEN_BYTES];
        let c = [3; CURSOR_TOKEN_BYTES];
        let registry = CursorRegistry::new(
            ScriptedGenerator::new([a, b, c, a, b, c]),
            FixedClock::at(0),
        );
        for principal in 1..=3 {
            registry
                .register(binding(principal, 1), state(principal))
                .expect("seed token registers");
        }
        assert!(
            registry.register(binding(4, 1), state(4)).is_err(),
            "three collisions yield CursorUnavailable"
        );
    }

    #[test]
    fn capacity_evicts_oldest_instead_of_rejecting() {
        let per_principal = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let mut principal_tokens = Vec::new();
        for item in 0..MAX_LIVE_CURSORS_PER_PRINCIPAL {
            let registration = per_principal
                .register(binding(1, item as u8), state(item as u16))
                .expect("within principal capacity");
            principal_tokens.push(registration.token());
        }
        let sixty_fifth = per_principal
            .register(binding(1, 64), state(65))
            .expect("65th distinct lookup evicts oldest");
        assert!(sixty_fifth.evicted());
        assert_eq!(
            per_principal.active_count().expect("count"),
            u32::try_from(MAX_LIVE_CURSORS_PER_PRINCIPAL).expect("bound fits u32")
        );
        assert!(matches!(
            per_principal.resolve(principal_tokens[0], &binding(1, 0)),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(
            per_principal
                .resolve(sixty_fifth.token(), &binding(1, 64))
                .is_ok()
        );
    }

    // req: OQ-020
    #[test]
    fn global_eviction_preserves_retained_token_and_first_token_tie_break() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let mut inner = CursorRegistryInner::new();
        let token = |ordinal: usize| {
            let mut bytes = [0; CURSOR_TOKEN_BYTES];
            bytes[..8].copy_from_slice(&(ordinal as u64).to_be_bytes());
            CursorToken::from_bytes(bytes)
        };
        for ordinal in 0..=MAX_LIVE_CURSORS {
            inner.entries.insert(
                token(ordinal),
                CursorEntry {
                    binding: binding(ordinal as u16, 0),
                    state: Arc::new(state(0)),
                    retained_bytes: 0,
                    shared: SharedRetention::default(),
                    created_at: CursorTick(0),
                    expires_at: CursorTick(u64::MAX),
                    published: true,
                },
            );
        }
        assert!(
            registry
                .make_room(
                    &mut inner,
                    &u16::MAX,
                    Some(&binding(0, 0)),
                    0,
                    &SharedRetention::default(),
                )
                .unwrap()
        );
        assert!(inner.entries.contains_key(&token(0)));
        assert!(!inner.entries.contains_key(&token(1)));
        assert!(inner.entries.contains_key(&token(2)));
        assert_eq!(inner.entries.len(), MAX_LIVE_CURSORS);
    }

    #[test]
    fn query_replace_or_insert_is_single_live_at_publish() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let first = registry
            .register_replacing(binding(1, 1), state(1))
            .expect("first page");
        registry.publish_exclusive(
            first.token(),
            first.binding.clone(),
            Arc::clone(&first.state),
        );
        assert_eq!(registry.active_count().expect("count"), 1);
        let second = registry
            .register_replacing(binding(1, 1), state(2))
            .expect("replacement registers without removing prior");
        assert_eq!(registry.active_count().expect("count"), 2);
        assert_eq!(second.supersedes(), Some(first.token()));
        assert!(
            registry.resolve(first.token(), &binding(1, 1)).is_ok(),
            "prior remains resolvable until publish"
        );
        registry.publish_exclusive(
            second.token(),
            second.binding.clone(),
            Arc::clone(&second.state),
        );
        assert!(matches!(
            registry.resolve(first.token(), &binding(1, 1)),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(registry.resolve(second.token(), &binding(1, 1)).is_ok());
        assert_eq!(registry.active_count().expect("count"), 1);
    }

    #[test]
    fn concurrent_publish_interleavings_leave_exactly_one_live_last_published() {
        // reg A, reg B, then both publish orders.
        for publish_a_first in [true, false] {
            let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
            let a = registry
                .register_replacing(binding(1, 1), state(10))
                .expect("A");
            let b = registry
                .register_replacing(binding(1, 1), state(20))
                .expect("B");
            assert_eq!(registry.active_count().expect("count"), 2);
            if publish_a_first {
                registry.publish_exclusive(a.token(), a.binding.clone(), Arc::clone(&a.state));
                registry.publish_exclusive(b.token(), b.binding.clone(), Arc::clone(&b.state));
                // Last published is B.
                assert!(registry.resolve(b.token(), &binding(1, 1)).is_ok());
                assert!(matches!(
                    registry.resolve(a.token(), &binding(1, 1)),
                    Err(CursorAccessError::InvalidCursor)
                ));
                assert_eq!(
                    registry
                        .resolve(b.token(), &binding(1, 1))
                        .expect("B")
                        .continuation,
                    20
                );
            } else {
                registry.publish_exclusive(b.token(), b.binding.clone(), Arc::clone(&b.state));
                registry.publish_exclusive(a.token(), a.binding.clone(), Arc::clone(&a.state));
                // Last published is A.
                assert!(registry.resolve(a.token(), &binding(1, 1)).is_ok());
                assert!(matches!(
                    registry.resolve(b.token(), &binding(1, 1)),
                    Err(CursorAccessError::InvalidCursor)
                ));
                assert_eq!(
                    registry
                        .resolve(a.token(), &binding(1, 1))
                        .expect("A")
                        .continuation,
                    10
                );
            }
            assert_eq!(registry.active_count().expect("count"), 1);
        }
    }

    #[test]
    fn unpublished_replacement_drop_leaves_prior_resolvable() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let first = registry
            .register_replacing(binding(1, 1), state(1))
            .expect("first");
        let second = registry
            .register_replacing(binding(1, 1), state(2))
            .expect("second");
        // Drop new without publish: only remove new token.
        registry.remove(second.token());
        assert!(registry.resolve(first.token(), &binding(1, 1)).is_ok());
    }

    #[test]
    fn sequential_query_first_pages_keep_single_live_continuation() {
        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let mut live = None;
        for page in 0..200 {
            let registration = registry
                .register_replacing(binding(1, 1), state(page))
                .expect("page registers");
            registry.publish_exclusive(
                registration.token(),
                registration.binding.clone(),
                Arc::clone(&registration.state),
            );
            live = Some(registration.token());
        }
        assert_eq!(registry.active_count().expect("count"), 1);
        let live = live.expect("pages registered");
        assert_eq!(
            registry
                .resolve(live, &binding(1, 1))
                .expect("live resolves")
                .continuation,
            199
        );
    }

    #[test]
    fn concurrent_collision_is_insert_if_absent_and_retried() {
        let registry = Arc::new(CursorRegistry::new(
            CoordinatedCollisionGenerator::new(),
            FixedClock::at(0),
        ));
        let first_registry = Arc::clone(&registry);
        let first = thread::spawn(move || first_registry.register(binding(1, 1), state(1)));
        let second_registry = Arc::clone(&registry);
        let second = thread::spawn(move || second_registry.register(binding(2, 2), state(2)));

        let first = first.join().expect("first thread").expect("first cursor");
        let second = second
            .join()
            .expect("second thread")
            .expect("second cursor");
        assert_ne!(first.token(), second.token());
        assert_eq!(
            registry.inner.lock().expect("registry lock").entries.len(),
            2
        );
    }

    #[test]
    fn service_registry_returns_stored_commit_fence_and_policy_without_caller_input() {
        let generator: Arc<dyn CursorTokenGenerator> = Arc::new(SequentialGenerator::new());
        let clock: Arc<dyn CursorMonotonicClock> = Arc::new(FixedClock::at(0));
        let registry = ServiceCursorRegistries::new(Arc::clone(&generator), Arc::clone(&clock));
        let principal = ActorId::new("operator-1").expect("bounded principal");
        let requested_limit = PageLimit::new(50).expect("bounded requested limit");
        let effective_limit = PageLimit::new(20).expect("bounded policy limit");
        let lookup = CommitScanCursorLookup::new(requested_limit);
        let after = CommitSequence::first();
        let inclusive_upper = after.checked_next().expect("next sequence");
        let state = CommitScanCursorState::new(
            after,
            inclusive_upper,
            CommitScanCursorPolicy::new(
                TenantScope::Global,
                PartitionConstraint::Filter(riffdb_types::PartitionScopeV1::All),
                effective_limit,
            ),
        )
        .expect("ordered commit fence");

        let token = registry
            .register_commit_scan(&principal, lookup, state)
            .expect("cursor registers")
            .token();
        let resolved = registry
            .resolve_commit_scan(token, &principal, &lookup)
            .expect("exact binding resolves");

        assert_eq!(resolved.after(), after);
        assert_eq!(resolved.inclusive_upper(), inclusive_upper);
        assert_eq!(
            resolved.policy().effective_tenant_scope(),
            &TenantScope::Global
        );
        assert_eq!(
            resolved.policy().partition_constraint(),
            &PartitionConstraint::Filter(riffdb_types::PartitionScopeV1::All)
        );
        assert_eq!(resolved.policy().effective_limit(), effective_limit);
        assert_eq!(registry.active_count().expect("registry available"), 1);

        let other_principal = ActorId::new("operator-2").expect("bounded principal");
        assert!(matches!(
            registry.resolve_commit_scan(token, &other_principal, &lookup),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(matches!(
            registry.resolve_commit_scan(
                token,
                &principal,
                &CommitScanCursorLookup::new(PageLimit::new(49).expect("bounded limit")),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(matches!(
            registry.resolve_outbox(token, &principal, &OutboxCursorLookup::new(requested_limit)),
            Err(CursorAccessError::InvalidCursor)
        ));

        let restarted = ServiceCursorRegistries::new(generator, clock);
        assert!(matches!(
            restarted.resolve_commit_scan(token, &principal, &lookup),
            Err(CursorAccessError::InvalidCursor)
        ));
    }

    #[test]
    fn query_cursor_binds_operational_family_and_parameter_presence() {
        fn uuid_bytes(seed: u8) -> [u8; 16] {
            let mut bytes = [seed; 16];
            bytes[6] = 0x70 | (seed & 0x0f);
            bytes[8] = 0x80 | (seed & 0x3f);
            bytes
        }

        fn lookup(family: u8, parameters: u8) -> QueryCursorLookup {
            QueryCursorLookup::new(
                CursorContractIdentity::new(
                    ContractLineage::new("operational").expect("bounded lineage"),
                    ContractVersion::new(1).expect("nonzero contract version"),
                    ContractBundleHash::from_bytes([0x11; 32]),
                ),
                Some(riffdb_types::QueryModuleHash::from_bytes([0x22; 32])),
                QueryPlanHash::from_bytes([family; 32]),
                QueryParameterHash::from_bytes([parameters; 32]),
                CapabilityId::from_bytes(uuid_bytes(0x33)).expect("valid capability UUIDv7"),
                NonZeroU64::new(1).expect("nonzero capability revision"),
            )
        }

        let registry = CursorRegistry::new(SequentialGenerator::new(), FixedClock::at(0));
        let principal = ActorId::new("operational-reader").expect("bounded principal");
        let exact_lookup = lookup(0x44, 0x55);
        let token = registry
            .register(
                CursorBinding::new(
                    principal.clone(),
                    ServiceCursorLookup::Query(exact_lookup.clone()),
                ),
                7_u8,
            )
            .expect("query cursor registers")
            .token();

        assert_eq!(
            *registry
                .resolve(
                    token,
                    &CursorBinding::new(
                        principal.clone(),
                        ServiceCursorLookup::Query(exact_lookup.clone()),
                    ),
                )
                .expect("exact operational cursor resolves"),
            7
        );

        for mismatch in [
            lookup(0x45, 0x55), // changed deployed family identity
            lookup(0x44, 0x56), // changed values or optional-parameter presence
        ] {
            assert!(matches!(
                registry.resolve(
                    token,
                    &CursorBinding::new(principal.clone(), ServiceCursorLookup::Query(mismatch),),
                ),
                Err(CursorAccessError::InvalidCursor)
            ));
        }

        let ranked = registry
            .register(
                CursorBinding::new(
                    principal.clone(),
                    ServiceCursorLookup::TokenizedText(exact_lookup.clone()),
                ),
                9_u8,
            )
            .expect("ranked tokenized cursor registers")
            .token();
        assert_eq!(
            *registry
                .resolve(
                    ranked,
                    &CursorBinding::new(
                        principal.clone(),
                        ServiceCursorLookup::TokenizedText(exact_lookup.clone()),
                    ),
                )
                .expect("exact ranked binding resolves"),
            9
        );
        assert!(matches!(
            registry.resolve(
                ranked,
                &CursorBinding::new(principal, ServiceCursorLookup::Query(exact_lookup)),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));
    }

    // A real test payload destructor replaces semantic Weak upgrade probes.
    // The marker is independent test observation, never provider authority.
    struct TestEpochLifetime {
        _value: String,
        destroyed: Arc<std::sync::atomic::AtomicBool>,
    }
    impl Drop for TestEpochLifetime {
        fn drop(&mut self) {
            self.destroyed
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
    fn closed_test_epoch(
        value: &str,
    ) -> (
        riffdb_types::OwnedCapacitySharedV1<TestEpochLifetime>,
        Arc<std::sync::atomic::AtomicBool>,
    ) {
        let destroyed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        (
            riffdb_types::OwnedCapacitySharedV1::new(TestEpochLifetime {
                _value: value.to_owned(),
                destroyed: destroyed.clone(),
            }),
            destroyed,
        )
    }

    fn test_epoch_leases(entries: Vec<ProviderEpochLeaseEntry>) -> QueryProviderEpochLeases {
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let mut builder = QueryProviderEpochLeaseBuilder::default();
        for entry in entries {
            builder
                .push(
                    entry,
                    budget
                        .reserve(provider_epoch_cursor_collection_allowance())
                        .unwrap(),
                )
                .unwrap();
        }
        builder.finish().unwrap()
    }

    // req: OQ-040
    #[test]
    fn query_cursor_expiry_preserves_resolved_native_participants() {
        let clock = Arc::new(FixedClock::at(0));
        let registry = CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let (physical, weak) = closed_test_epoch("immutable long-pattern epoch");
        let leases = test_epoch_leases(vec![ProviderEpochLeaseEntry {
            step_index: 2,
            partition: riffdb_types::PartitionKeyHash::from_bytes([1; 32]),
            lease: crate::ProviderEpochLeaseV1::from_shared(physical),
        }]);
        let continuation = QueryContinuation::checked(
            "source".to_owned(),
            vec![1],
            BTreeMap::from([("source".to_owned(), 1)]),
        )
        .unwrap();
        let registered = registry
            .register(
                binding(1, 1),
                QueryCursorState::new(continuation, 1, None, false).with_provider_leases(leases),
            )
            .unwrap();
        let token = registered.token();
        drop(registered);
        let captured = registry.resolve(token, &binding(1, 1)).unwrap();
        clock.set(300);
        assert!(registry.resolve(token, &binding(1, 1)).is_err());
        assert!(!weak.load(std::sync::atomic::Ordering::Acquire));
        drop(captured);
        assert!(weak.load(std::sync::atomic::Ordering::Acquire));
    }

    // req: OQ-040
    #[test]
    fn query_cursor_lease_collection_admission_covers_native_growth_and_arc() {
        use riffdb_types::{OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1, OwnedCapacityInspectionV1};
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let scratch = budget
            .reserve(OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
            .unwrap();
        for count in [1, 2, 3, 4, 5, 8, 16, 256] {
            let mut entries = Vec::new();
            for step_index in 0..count {
                entries.push(ProviderEpochLeaseEntry {
                    step_index,
                    partition: riffdb_types::PartitionKeyHash::from_bytes([1; 32]),
                    lease: crate::ProviderEpochLeaseV1::from_shared(
                        riffdb_types::OwnedCapacitySharedV1::new(()),
                    ),
                });
            }
            let collection = test_epoch_leases(entries);
            let shared = collection.0.as_ref().unwrap();
            // Test-only numerical census: admit its complete scratch before traversal.
            let capacity_test_budget_0 =
                riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
            let mut capacity_test_work_0 = capacity_test_budget_0
                .reserve(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
                .unwrap();
            let report = OwnedCapacityInspectionV1::preview_with(
                capacity_test_work_0.inspection_scope().unwrap(),
                |inspection| {
                    // Existing native owner allocations are independently charged;
                    // this proof measures only the newly allocated collection.
                    inspection.allocation(
                        shared.capacity() * std::mem::size_of::<ProviderEpochLeaseEntry>(),
                        std::mem::align_of::<ProviderEpochLeaseEntry>(),
                    )?;
                    inspection.allocation(
                        std::mem::size_of::<AdmittedEpochLeaseCollection>()
                            + 2 * std::mem::size_of::<usize>(),
                        std::mem::align_of::<AdmittedEpochLeaseCollection>(),
                    )?;
                    inspection.allocation(
                    std::mem::size_of::<riffdb_types::exact_provider_budget_v1::OwnershipCharge>()
                        + 2 * std::mem::size_of::<usize>(),
                    std::mem::align_of::<riffdb_types::exact_provider_budget_v1::OwnershipCharge>(),
                )
                },
            )
            .unwrap();
            assert!(
                provider_epoch_cursor_collection_allowance() * count as u64
                    >= report.unshared_bytes()
            );
            let captured = collection.clone();
            assert!(shared.same_allocation(captured.0.as_ref().unwrap()));
        }
        drop(scratch);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        assert!(test_epoch_leases(Vec::new()).0.is_none());
    }

    // req: OQ-040
    #[test]
    fn query_cursor_collection_charge_survives_every_participant_destructor() {
        use riffdb_types::exact_provider_budget_v1::{BudgetObservation, ProviderBudget};
        struct ObserveDrop {
            budget: ProviderBudget,
            observations: Arc<std::sync::Mutex<Vec<BudgetObservation>>>,
        }
        impl Drop for ObserveDrop {
            fn drop(&mut self) {
                self.observations
                    .lock()
                    .unwrap()
                    .push(self.budget.observation().unwrap());
            }
        }
        for publish in [false, true] {
            let budget = ProviderBudget::new();
            let observations = Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut builder = QueryProviderEpochLeaseBuilder::default();
            for step_index in 0..5 {
                let work = budget
                    .reserve(provider_epoch_cursor_collection_allowance())
                    .unwrap();
                let entry = ProviderEpochLeaseEntry {
                    step_index,
                    partition: riffdb_types::PartitionKeyHash::from_bytes([1; 32]),
                    lease: crate::ProviderEpochLeaseV1::from_shared(
                        riffdb_types::OwnedCapacitySharedV1::new(ObserveDrop {
                            budget: budget.clone(),
                            observations: Arc::clone(&observations),
                        }),
                    ),
                };
                builder.push(entry, work).unwrap();
            }
            let admitted = 5 * provider_epoch_cursor_collection_allowance();
            if publish {
                let collection = builder.finish().unwrap();
                let captured = collection.clone();
                drop(collection);
                assert!(observations.lock().unwrap().is_empty());
                drop(captured);
            } else {
                drop(builder);
            }
            let seen = observations.lock().unwrap();
            assert_eq!(seen.len(), 5);
            for observation in seen.iter() {
                assert_eq!(observation.owned_bytes, if publish { admitted } else { 0 });
                assert_eq!(
                    observation.reserved_bytes,
                    if publish { 0 } else { admitted }
                );
            }
            let final_observation = budget.observation().unwrap();
            assert_eq!(final_observation.owned_bytes, 0);
            assert_eq!(final_observation.reserved_bytes, 0);
        }
    }

    // req: OQ-040
    #[test]
    fn query_cursor_collection_rejects_foreign_budget_without_losing_prior_owner() {
        use riffdb_types::exact_provider_budget_v1::ProviderBudget;
        let budget = ProviderBudget::new();
        let foreign = ProviderBudget::new();
        let (first, weak) = closed_test_epoch("prior owner");
        let mut builder = QueryProviderEpochLeaseBuilder::default();
        let entry = |step_index, physical| ProviderEpochLeaseEntry {
            step_index,
            partition: riffdb_types::PartitionKeyHash::from_bytes([1; 32]),
            lease: crate::ProviderEpochLeaseV1::from_shared(physical),
        };
        builder
            .push(
                entry(0, first),
                budget
                    .reserve(provider_epoch_cursor_collection_allowance())
                    .unwrap(),
            )
            .unwrap();
        assert!(
            builder
                .push(
                    entry(1, closed_test_epoch("foreign owner").0),
                    foreign
                        .reserve(provider_epoch_cursor_collection_allowance())
                        .unwrap()
                )
                .is_err()
        );
        assert_eq!(foreign.observation().unwrap().reserved_bytes, 0);
        assert!(!weak.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(
            budget.observation().unwrap().reserved_bytes,
            provider_epoch_cursor_collection_allowance()
        );
        let collection = builder.finish().unwrap();
        assert!(
            collection
                .get(0, riffdb_types::PartitionKeyHash::from_bytes([1; 32]))
                .is_some()
        );
        assert!(
            collection
                .get(1, riffdb_types::PartitionKeyHash::from_bytes([1; 32]))
                .is_none()
        );
        drop(collection);
        assert!(weak.load(std::sync::atomic::Ordering::Acquire));
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    // req: OQ-040
    #[test]
    fn query_cursor_epoch_set_retains_exact_step_partition_owners() {
        let (physical, weak) = closed_test_epoch("immutable long-pattern epoch");
        let partition = riffdb_types::PartitionKeyHash::from_bytes([0x11; 32]);
        let leases = test_epoch_leases(vec![ProviderEpochLeaseEntry {
            step_index: 2,
            partition,
            lease: crate::ProviderEpochLeaseV1::from_shared(physical),
        }]);
        assert!(leases.get(2, partition).is_some());
        assert!(leases.get(1, partition).is_none());
        assert!(
            leases
                .get(2, riffdb_types::PartitionKeyHash::from_bytes([0x22; 32]))
                .is_none()
        );
        let continuation = QueryContinuation::checked(
            "source".to_owned(),
            vec![1],
            BTreeMap::from([("source".to_owned(), 1)]),
        )
        .expect("continuation");
        let state =
            QueryCursorState::new(continuation, 1, None, false).with_provider_leases(leases);
        let captured = state.clone();
        assert!(state.provider_leases().get(2, partition).is_some());
        drop(state);
        assert!(!weak.load(std::sync::atomic::Ordering::Acquire));
        drop(captured);
        assert!(weak.load(std::sync::atomic::Ordering::Acquire));
    }

    // req: OQ-040
    #[test]
    fn ranked_cursor_retains_provider_until_expiry_and_last_resolved_release() {
        let clock = Arc::new(FixedClock::at(0));
        let registry = CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let (physical, weak) = closed_test_epoch("immutable epoch");
        let state = TokenizedTextCursorState::new(
            20,
            CommitSequence::new(41).expect("epoch"),
            ProjectionGeneration::first(),
            37,
            3,
            [0x5a; 32],
            1_000,
        )
        .with_provider_lease(Some(crate::ProviderEpochLeaseV1::from_shared(physical)));
        let registration = registry.register(binding(1, 1), state).expect("register");
        let token = registration.token();
        drop(registration);
        let captured = registry.resolve(token, &binding(1, 1)).expect("resolve");
        assert!(!weak.load(std::sync::atomic::Ordering::Acquire));
        clock.set(300);
        assert!(registry.resolve(token, &binding(1, 1)).is_err());
        assert!(
            !weak.load(std::sync::atomic::Ordering::Acquire),
            "captured requests retain the epoch"
        );
        drop(captured);
        assert!(
            weak.load(std::sync::atomic::Ordering::Acquire),
            "last reference releases the epoch"
        );
    }

    // req: OQ-040
    #[test]
    fn ranked_cursor_refresh_replacement_and_cancellation_preserve_native_leases() {
        let clock = Arc::new(FixedClock::at(0));
        let registry = CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let make_state = || {
            let (physical, weak) = closed_test_epoch("immutable epoch");
            (
                TokenizedTextCursorState::new(
                    20,
                    CommitSequence::new(41).expect("epoch"),
                    ProjectionGeneration::first(),
                    37,
                    3,
                    [0x5a; 32],
                    1_000,
                )
                .with_provider_lease(Some(crate::ProviderEpochLeaseV1::from_shared(physical))),
                weak,
            )
        };
        let (state, first_epoch) = make_state();
        let first = registry
            .register_replacing(binding(1, 1), state)
            .expect("register");
        let first_token = first.token();
        clock.set(299);
        registry.publish_exclusive(first_token, first.binding.clone(), Arc::clone(&first.state));
        drop(first);
        clock.set(300);
        assert!(
            registry.resolve(first_token, &binding(1, 1)).is_ok(),
            "publish refreshes expiry"
        );
        let (state, canceled_epoch) = make_state();
        let canceled = registry
            .register_replacing(binding(1, 1), state)
            .expect("replacement");
        registry.remove(canceled.token());
        assert!(
            !first_epoch.load(std::sync::atomic::Ordering::Acquire),
            "cancellation retains published cursor"
        );
        drop(canceled);
        assert!(canceled_epoch.load(std::sync::atomic::Ordering::Acquire));
        let (state, replacement_epoch) = make_state();
        let next = registry
            .register_replacing(binding(1, 1), state)
            .expect("replacement");
        registry.publish_exclusive(next.token(), next.binding.clone(), Arc::clone(&next.state));
        assert!(
            first_epoch.load(std::sync::atomic::Ordering::Acquire),
            "replacement releases superseded epoch"
        );
        drop(next);
        clock.set(600);
        assert_eq!(registry.active_count().expect("purge"), 0);
        assert!(replacement_epoch.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn ranked_tokenized_cursor_state_freezes_snapshot_and_result_ceiling() {
        let epoch = CommitSequence::new(41).expect("epoch");
        let generation = ProjectionGeneration::first();
        let state = TokenizedTextCursorState::new(20, epoch, generation, 37, 3, [0x5a; 32], 1_000);

        assert_eq!(state.next_offset(), 20);
        assert_eq!(state.epoch(), epoch);
        assert_eq!(state.generation(), generation);
        assert_eq!(state.minimum_application_head(), 37);
        assert_eq!(state.history_incarnation(), 3);
        assert_eq!(state.statistics_identity(), [0x5a; 32]);
        assert_eq!(state.result_ceiling(), 1_000);
    }

    #[test]
    fn protected_event_replay_cursor_binds_current_authority() {
        fn uuid_bytes(seed: u8) -> [u8; 16] {
            let mut bytes = [seed; 16];
            bytes[6] = 0x70 | (seed & 0x0f);
            bytes[8] = 0x80 | (seed & 0x3f);
            bytes
        }

        fn selection() -> EventSelection {
            EventSelection::new(
                "TicketCreated".to_owned(),
                vec![
                    crate::EventPartitionComponent::new(
                        "organization_id".to_owned(),
                        CanonicalValue::Uuid([0x44; 16]),
                    )
                    .expect("valid partition component"),
                ],
                vec!["ticket_id".to_owned()],
            )
            .expect("valid event selection")
        }

        fn policy_binding(capability: u8, revision: u64, role: u8) -> EventReplayPolicyBinding {
            EventReplayPolicyBinding::new(
                CapabilityId::from_bytes(uuid_bytes(capability)).expect("valid capability UUIDv7"),
                NonZeroU64::new(revision).expect("nonzero capability revision"),
                ApplicationRoleHash::from_bytes([role; 32]),
            )
        }

        fn lookup(protected: Option<EventReplayPolicyBinding>) -> EventReplayCursorLookup {
            EventReplayCursorLookup::new(
                ContractLineage::new("ticketdesk").expect("bounded lineage"),
                ContractVersion::new(7).expect("nonzero contract version"),
                ContractBundleHash::from_bytes([0x11; 32]),
                selection(),
                PageLimit::new(25).expect("bounded limit"),
                protected,
            )
        }

        let registry = ServiceCursorRegistries::new(
            Arc::new(SequentialGenerator::new()),
            Arc::new(FixedClock::at(0)),
        );
        let principal = ActorId::new("event-reader").expect("bounded principal");
        let exact = lookup(Some(policy_binding(1, 2, 3)));
        let token = registry
            .register_event_replay_unpublished(
                &principal,
                exact.clone(),
                EventReplayCursorState::new(
                    EventReplayPosition::Initial { after: None },
                    PageLimit::new(25).expect("bounded limit"),
                ),
            )
            .expect("cursor registers")
            .publish();

        registry
            .resolve_event_replay(token, &principal, &exact)
            .expect("exact protected authority resolves");
        for mismatch in [
            lookup(None),
            lookup(Some(policy_binding(9, 2, 3))),
            lookup(Some(policy_binding(1, 9, 3))),
            lookup(Some(policy_binding(1, 2, 9))),
        ] {
            assert!(matches!(
                registry.resolve_event_replay(token, &principal, &mismatch),
                Err(CursorAccessError::InvalidCursor)
            ));
        }
        assert_eq!(token.as_bytes().len(), CURSOR_TOKEN_BYTES);
    }

    #[test]
    fn protected_consumer_cursor_binds_authority_without_serializing_progress() {
        fn uuid_bytes(seed: u8) -> [u8; 16] {
            let mut bytes = [seed; 16];
            bytes[6] = 0x70 | (seed & 0x0f);
            bytes[8] = 0x80 | (seed & 0x3f);
            bytes
        }

        fn lookup(
            consumer: u8,
            incarnation: u64,
            capability: u8,
            revision: u64,
            role: u8,
        ) -> EventConsumerProgressCursorLookup {
            EventConsumerProgressCursorLookup::new(
                EventConsumerIdentityHash::from_bytes([consumer; 32]),
                incarnation,
                CapabilityId::from_bytes(uuid_bytes(capability)).expect("valid capability UUIDv7"),
                NonZeroU64::new(revision).expect("nonzero capability revision"),
                ApplicationRoleHash::from_bytes([role; 32]),
            )
        }

        let generator: Arc<dyn CursorTokenGenerator> = Arc::new(SequentialGenerator::new());
        let clock: Arc<dyn CursorMonotonicClock> = Arc::new(FixedClock::at(0));
        let registry = ServiceCursorRegistries::new(generator, clock);
        let principal = ActorId::new("protected-consumer").expect("bounded principal");
        let exact = lookup(1, 2, 3, 4, 5);
        let checkpoint = EventId::new(CommitSequence::first(), 7);
        let token = registry
            .register_event_consumer_progress_unpublished(
                &principal,
                exact.clone(),
                EventConsumerProgressCursorState::new(
                    EventConsumerRevision::first(),
                    Some(checkpoint),
                ),
            )
            .expect("cursor registers")
            .publish();
        let resolved = registry
            .resolve_event_consumer_progress(token, &principal, &exact)
            .expect("exact authority resolves");
        assert_eq!(resolved.revision(), EventConsumerRevision::first());
        assert_eq!(resolved.checkpoint(), Some(checkpoint));

        let other_principal = ActorId::new("other-consumer").expect("bounded principal");
        assert!(matches!(
            registry.resolve_event_consumer_progress(token, &other_principal, &exact),
            Err(CursorAccessError::InvalidCursor)
        ));
        for mismatch in [
            lookup(9, 2, 3, 4, 5),
            lookup(1, 9, 3, 4, 5),
            lookup(1, 2, 9, 4, 5),
            lookup(1, 2, 3, 9, 5),
            lookup(1, 2, 3, 4, 9),
        ] {
            assert!(matches!(
                registry.resolve_event_consumer_progress(token, &principal, &mismatch),
                Err(CursorAccessError::InvalidCursor)
            ));
        }
        assert_eq!(token.as_bytes().len(), CURSOR_TOKEN_BYTES);
        assert_ne!(
            &token.as_bytes()[..8],
            &checkpoint.commit_sequence().get().to_be_bytes()
        );
    }

    #[test]
    fn protected_consumer_retains_older_authorized_seek_positions() {
        let registry = ServiceCursorRegistries::new(
            Arc::new(SequentialGenerator::new()),
            Arc::new(FixedClock::at(0)),
        );
        let principal = ActorId::new("protected-consumer").expect("bounded principal");
        let lookup = EventConsumerProgressCursorLookup::new(
            EventConsumerIdentityHash::from_bytes([1; 32]),
            2,
            CapabilityId::from_bytes({
                let mut bytes = [3; 16];
                bytes[6] = 0x73;
                bytes[8] = 0x83;
                bytes
            })
            .expect("valid capability UUIDv7"),
            NonZeroU64::new(4).expect("nonzero revision"),
            ApplicationRoleHash::from_bytes([5; 32]),
        );
        let first_checkpoint = EventId::new(CommitSequence::first(), 0);
        let second_checkpoint = EventId::new(
            CommitSequence::first()
                .checked_next()
                .expect("next sequence"),
            0,
        );
        let first = registry
            .register_event_consumer_progress_unpublished(
                &principal,
                lookup.clone(),
                EventConsumerProgressCursorState::new(
                    EventConsumerRevision::first(),
                    Some(first_checkpoint),
                ),
            )
            .expect("first cursor")
            .publish();
        let second = registry
            .register_event_consumer_progress_unpublished(
                &principal,
                lookup.clone(),
                EventConsumerProgressCursorState::new(
                    EventConsumerRevision::first()
                        .checked_next()
                        .expect("next revision"),
                    Some(second_checkpoint),
                ),
            )
            .expect("second cursor")
            .publish();

        assert_eq!(
            registry
                .resolve_event_consumer_progress(first, &principal, &lookup)
                .expect("older position remains authorized")
                .checkpoint(),
            Some(first_checkpoint)
        );
        assert_eq!(
            registry
                .resolve_event_consumer_progress(second, &principal, &lookup)
                .expect("newer position resolves")
                .checkpoint(),
            Some(second_checkpoint)
        );
    }

    #[test]
    fn unpublished_cursor_is_removed_and_published_cursor_is_retained() {
        let registry = ServiceCursorRegistries::new(
            Arc::new(SequentialGenerator::new()),
            Arc::new(FixedClock::at(0)),
        );
        let principal = ActorId::new("operator-1").expect("bounded principal");
        let limit = PageLimit::new(10).expect("bounded limit");
        let lookup = CommitScanCursorLookup::new(limit);
        let after = CommitSequence::first();
        let inclusive_upper = after.checked_next().expect("next sequence");
        let make_state = || {
            CommitScanCursorState::new(
                after,
                inclusive_upper,
                CommitScanCursorPolicy::new(
                    TenantScope::Global,
                    PartitionConstraint::Filter(riffdb_types::PartitionScopeV1::All),
                    limit,
                ),
            )
            .expect("ordered cursor state")
        };

        let unpublished = registry
            .register_commit_scan_unpublished(&principal, lookup, make_state())
            .expect("cursor reservation");
        let unpublished_token = unpublished.token();
        assert_eq!(registry.active_count().expect("registry available"), 1);
        drop(unpublished);
        assert_eq!(registry.active_count().expect("registry available"), 0);
        assert!(matches!(
            registry.resolve_commit_scan(unpublished_token, &principal, &lookup),
            Err(CursorAccessError::InvalidCursor)
        ));

        let published = registry
            .register_commit_scan_unpublished(&principal, lookup, make_state())
            .expect("cursor reservation");
        let published_token = published.publish();
        assert_eq!(registry.active_count().expect("registry available"), 1);
        assert!(
            registry
                .resolve_commit_scan(published_token, &principal, &lookup)
                .is_ok()
        );
    }

    #[test]
    fn discovery_cursor_binds_operation_limit_fence_and_prior_visibility() {
        let registry = ServiceCursorRegistries::new(
            Arc::new(SequentialGenerator::new()),
            Arc::new(FixedClock::at(0)),
        );
        let principal = ActorId::new("operator-1").expect("bounded principal");
        let limit = PageLimit::new(2).expect("bounded limit");
        let lookup = CommandDiscoveryCursorLookup::new(limit, DiscoveryRepresentation::Full);
        let operation_schemas = crate::OperationSchemaCatalog::accepted()
            .expect("accepted operation schemas")
            .identity();
        let fence = DiscoveryCatalogFence::no_active_contract(operation_schemas);
        let state =
            CommandDiscoveryCursorState::new(1, fence.clone(), vec![true, false, true], limit)
                .expect("bounded discovery state");
        let guard = registry
            .register_command_discovery_unpublished(&principal, lookup, state)
            .expect("cursor reservation");
        let token = guard.publish();
        let resolved = registry
            .resolve_command_discovery(token, &principal, &lookup)
            .expect("exact discovery binding");
        assert_eq!(resolved.after_candidate(), 1);
        assert_eq!(resolved.fence(), &fence);
        assert_eq!(resolved.visibility(), &[true, false, true]);
        assert!(matches!(
            registry.resolve_resource_discovery(
                token,
                &principal,
                &ResourceDiscoveryCursorLookup::new(
                    limit,
                    DiscoveryRepresentation::Full,
                    ResourceDiscoveryKind::All,
                ),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(matches!(
            registry.resolve_command_discovery(
                token,
                &principal,
                &CommandDiscoveryCursorLookup::new(
                    PageLimit::new(3).expect("different bounded limit"),
                    DiscoveryRepresentation::Full,
                ),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(matches!(
            registry.resolve_command_discovery(
                token,
                &principal,
                &CommandDiscoveryCursorLookup::new(
                    limit,
                    DiscoveryRepresentation::CompactObservation,
                ),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));

        let resource_lookup = ResourceDiscoveryCursorLookup::new(
            limit,
            DiscoveryRepresentation::Full,
            ResourceDiscoveryKind::All,
        );
        let resource_state = ResourceDiscoveryCursorState::new(
            1,
            fence,
            vec![
                ResourceDiscoveryCursorVisibility::Visible,
                ResourceDiscoveryCursorVisibility::Hidden,
                ResourceDiscoveryCursorVisibility::Visible,
            ],
            limit,
        )
        .expect("bounded resource discovery state");
        let resource_token = registry
            .register_resource_discovery_unpublished(&principal, resource_lookup, resource_state)
            .expect("resource cursor reservation")
            .publish();
        assert!(
            registry
                .resolve_resource_discovery(resource_token, &principal, &resource_lookup)
                .is_ok()
        );
        assert!(matches!(
            registry.resolve_resource_discovery(
                resource_token,
                &principal,
                &ResourceDiscoveryCursorLookup::new(
                    limit,
                    DiscoveryRepresentation::CompactObservation,
                    ResourceDiscoveryKind::All,
                ),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert!(matches!(
            registry.resolve_resource_discovery(
                resource_token,
                &principal,
                &ResourceDiscoveryCursorLookup::new(
                    limit,
                    DiscoveryRepresentation::Full,
                    ResourceDiscoveryKind::Concrete,
                ),
            ),
            Err(CursorAccessError::InvalidCursor)
        ));
    }

    #[test]
    fn command_discovery_cursor_accepts_only_the_structural_candidate_bound() {
        assert_eq!(MAX_COMMAND_DISCOVERY_CURSOR_CANDIDATES, 4_127);
        let operation_schemas = crate::OperationSchemaCatalog::accepted()
            .expect("accepted operation schemas")
            .identity();
        let fence = DiscoveryCatalogFence::no_active_contract(operation_schemas);
        let limit = PageLimit::new(MAX_PAGE_ITEMS).expect("maximum page limit");

        let state = CommandDiscoveryCursorState::new(
            1_024,
            fence.clone(),
            vec![true; MAX_COMMAND_DISCOVERY_CURSOR_CANDIDATES],
            limit,
        )
        .expect("item 1025 remains a legal continuation within the structural maximum");
        assert_eq!(
            state.visibility().len(),
            MAX_COMMAND_DISCOVERY_CURSOR_CANDIDATES
        );
        assert!(matches!(
            CommandDiscoveryCursorState::new(
                1_024,
                fence,
                vec![true; MAX_COMMAND_DISCOVERY_CURSOR_CANDIDATES + 1],
                limit,
            ),
            Err(CursorBindingError)
        ));
    }

    #[test]
    fn resource_discovery_cursor_accepts_only_the_structural_candidate_bound() {
        assert_eq!(MAX_RESOURCE_DISCOVERY_CURSOR_CANDIDATES, 20_485);
        let operation_schemas = crate::OperationSchemaCatalog::accepted()
            .expect("accepted operation schemas")
            .identity();
        let fence = DiscoveryCatalogFence::no_active_contract(operation_schemas);
        let limit = PageLimit::new(MAX_PAGE_ITEMS).expect("maximum page limit");

        let state = ResourceDiscoveryCursorState::new(
            1_024,
            fence.clone(),
            vec![
                ResourceDiscoveryCursorVisibility::Visible;
                MAX_RESOURCE_DISCOVERY_CURSOR_CANDIDATES
            ],
            limit,
        )
        .expect("item 1025 remains a legal continuation within the structural maximum");
        assert_eq!(
            state.visibility().len(),
            MAX_RESOURCE_DISCOVERY_CURSOR_CANDIDATES
        );
        assert!(matches!(
            ResourceDiscoveryCursorState::new(
                1_024,
                fence,
                vec![
                    ResourceDiscoveryCursorVisibility::Visible;
                    MAX_RESOURCE_DISCOVERY_CURSOR_CANDIDATES + 1
                ],
                limit,
            ),
            Err(CursorBindingError)
        ));
    }

    #[test]
    fn cursor_registry_evicts_oldest_entries_when_byte_budget_is_exceeded() {
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let half_limit = MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL / 2;

        let first = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 10),
                1,
                half_limit,
                SharedRetention::default(),
            )
            .expect("first cursor fits");
        assert!(!first.evicted());
        clock.set_tick(CursorTick(1_000));

        let second = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 20),
                2,
                half_limit,
                SharedRetention::default(),
            )
            .expect("second cursor fits exactly");
        assert!(!second.evicted());
        clock.set_tick(CursorTick(2_000));

        // Third cursor for same principal exceeds per-principal byte budget and evicts oldest.
        let third = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 30),
                3,
                1_024,
                SharedRetention::default(),
            )
            .expect("third cursor evicts oldest to fit byte budget");
        assert!(third.evicted());
        assert!(matches!(
            registry.resolve(first.token(), &CursorBinding::new(1, 10)),
            Err(CursorAccessError::InvalidCursor)
        ));
        assert_eq!(
            *registry
                .resolve(second.token(), &CursorBinding::new(1, 20))
                .expect("second stays live"),
            2
        );
        assert_eq!(
            *registry
                .resolve(third.token(), &CursorBinding::new(1, 30))
                .expect("third is live"),
            3
        );
        // Oversized single cursor fails closed.
        assert!(matches!(
            registry.register_replacing_with_retention(
                CursorBinding::new(1, 40),
                4,
                MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL + 1,
                SharedRetention::default()
            ),
            Err(CursorRegistrationError::ExceedsBudget)
        ));
    }

    #[test]
    fn cursor_registry_prefers_evicting_callers_own_cursors_under_global_byte_pressure() {
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let per_principal = MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL;
        // Fill global byte budget (64 MiB): p1=16M, p2=16M, p3=16M, p5=12M, p4=2M+2M.
        let victim_other = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                101,
                per_principal,
                SharedRetention::default(),
            )
            .expect("p1 fits");
        clock.set_tick(CursorTick(1_000));
        let _p2 = registry
            .register_replacing_with_retention(
                CursorBinding::new(2, 1),
                201,
                per_principal,
                SharedRetention::default(),
            )
            .expect("p2 fits");
        clock.set_tick(CursorTick(2_000));
        let _p3 = registry
            .register_replacing_with_retention(
                CursorBinding::new(3, 1),
                301,
                per_principal,
                SharedRetention::default(),
            )
            .expect("p3 fits");
        clock.set_tick(CursorTick(3_000));
        let _p5 = registry
            .register_replacing_with_retention(
                CursorBinding::new(5, 1),
                501,
                12 * 1024 * 1024,
                SharedRetention::default(),
            )
            .expect("p5 fits");
        clock.set_tick(CursorTick(4_000));
        let p4_old = registry
            .register_replacing_with_retention(
                CursorBinding::new(4, 1),
                401,
                2 * 1024 * 1024,
                SharedRetention::default(),
            )
            .expect("p4 first fits");
        clock.set_tick(CursorTick(5_000));
        let _p4_mid = registry
            .register_replacing_with_retention(
                CursorBinding::new(4, 2),
                402,
                2 * 1024 * 1024,
                SharedRetention::default(),
            )
            .expect("p4 second fits");
        clock.set_tick(CursorTick(6_000));

        // Principal 4 registers another 4096-byte cursor: well under its 16 MiB
        // per-principal cap, but exceeds the 64 MiB global cap. Even though
        // principal 1's cursor is older globally, principal 4 must evict its own
        // oldest cursor first rather than principal 1's cursor.
        let p4_new = registry
            .register_replacing_with_retention(
                CursorBinding::new(4, 3),
                403,
                4096,
                SharedRetention::default(),
            )
            .expect("p4 third succeeds by evicting p4's own cursor");
        assert!(p4_new.evicted());
        assert_eq!(
            *registry
                .resolve(victim_other.token(), &CursorBinding::new(1, 1))
                .expect("principal 1's older cursor must not be evicted before principal 4's own"),
            101
        );
        assert!(matches!(
            registry.resolve(p4_old.token(), &CursorBinding::new(4, 1)),
            Err(CursorAccessError::InvalidCursor)
        ));
    }

    /// Shared parts count once each against the global budget however many
    /// cursors hold them, never against a principal's budget, and a new
    /// distinct part evicts the oldest cursors until the global charge fits.
    // req: QRY-002
    #[test]
    fn cursor_registry_charges_each_shared_part_once_against_the_global_budget() {
        let parts = retention_of;
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let snapshot = delta_snapshot;
        // Each part charges a little over a third of the global budget.
        let third = snapshot(80_000);
        let bytes = parts(std::slice::from_ref(&third)).bytes();
        assert!(bytes > MAX_LIVE_CURSOR_BYTES / 3 && bytes < MAX_LIVE_CURSOR_BYTES / 2);
        assert!(bytes > MAX_LIVE_CURSOR_BYTES_PER_PRINCIPAL);

        // Ten cursors of one principal share one part: one charge, no eviction,
        // and the shared bytes never count against the principal.
        let mut shared = Vec::new();
        for lookup in 0..10 {
            let registration = registry
                .register_replacing_with_retention(
                    CursorBinding::new(1, lookup),
                    lookup,
                    1_024,
                    parts(std::slice::from_ref(&third)),
                )
                .expect("a shared part is charged once");
            assert!(!registration.evicted());
            shared.push(registration);
            clock.set_tick(CursorTick(u64::from(lookup + 1) * 1_000));
        }

        // Two distinct parts more exceed the global budget: the oldest cursors
        // holding the first part are evicted until the charge fits.
        let second = snapshot(80_000);
        let fits = registry
            .register_replacing_with_retention(
                CursorBinding::new(2, 0),
                100,
                1_024,
                parts(std::slice::from_ref(&second)),
            )
            .expect("two parts fit");
        assert!(!fits.evicted());
        clock.set_tick(CursorTick(20_000));
        let third_part = snapshot(80_000);
        let evicting = registry
            .register_replacing_with_retention(
                CursorBinding::new(3, 0),
                200,
                1_024,
                parts(std::slice::from_ref(&third_part)),
            )
            .expect("a third part evicts the oldest holders");
        assert!(evicting.evicted());
        for registration in &shared {
            assert!(matches!(
                registry.resolve(
                    registration.token(),
                    &CursorBinding::new(1, *registration.state)
                ),
                Err(CursorAccessError::InvalidCursor)
            ));
        }
        assert_eq!(
            *registry
                .resolve(fits.token(), &CursorBinding::new(2, 0))
                .expect("the second part's cursor stays"),
            100
        );
        let inner = registry.inner.lock().expect("registry");
        assert!(
            charged_bytes(
                inner
                    .entries
                    .values()
                    .map(|entry| (entry.retained_bytes, &entry.shared))
            ) <= MAX_LIVE_CURSOR_BYTES
        );
        drop(inner);

        // A part larger than the global budget alone is refused.
        let oversized = snapshot(250_000);
        assert!(matches!(
            registry.register_replacing_with_retention(
                CursorBinding::new(4, 0),
                300,
                1_024,
                parts(std::slice::from_ref(&oversized)),
            ),
            Err(CursorRegistrationError::ExceedsBudget)
        ));
    }

    /// The retention of every part of `snapshots`.
    fn retention_of(snapshots: &[Arc<riffdb_columnar::ColumnarSnapshot>]) -> SharedRetention {
        SharedRetention::new(
            snapshots
                .iter()
                .flat_map(|snapshot| {
                    snapshot
                        .retained_parts()
                        .iter()
                        .copied()
                        .collect::<Vec<_>>()
                })
                .collect(),
        )
    }

    /// A snapshot whose one org delta holds `rows` rows of about 330
    /// estimated bytes each.
    fn delta_snapshot(rows: usize) -> Arc<riffdb_columnar::ColumnarSnapshot> {
        let mut snapshot = riffdb_columnar::ColumnarSnapshot::empty();
        let org = riffdb_columnar::OrgKey::from_encoded_bytes(vec![1]);
        let delta = snapshot.delta.entry(org).or_default();
        for row in 0..rows {
            delta.insert(
                riffdb_columnar::PrimaryKeyBytes::from_entity_key_bytes(
                    (row as u64).to_be_bytes().to_vec(),
                ),
                riffdb_columnar::LiveRow {
                    entity_version: riffdb_types::EntityVersion::new(1).expect("version"),
                    cells: vec![
                        riffdb_types::CanonicalValue::string("x".repeat(200)).expect("cell"),
                    ],
                },
            );
        }
        Arc::new(snapshot)
    }

    /// The registry's global charge over its live entries.
    fn live_charge<G, C>(registry: &CursorRegistry<u32, u32, u32, G, C>) -> usize {
        let inner = registry.inner.lock().expect("registry");
        charged_bytes(
            inner
                .entries
                .values()
                .map(|entry| (entry.retained_bytes, &entry.shared)),
        )
    }

    /// Refreshing a cursor's first page across a frontier change replaces the
    /// superseded cursor's charge instead of counting it against the incoming
    /// one: the refresh fits and no other cursor is evicted. A view that cannot
    /// fit even an empty registry is refused before any eviction.
    // req: QRY-002
    #[test]
    fn a_refresh_across_frontiers_replaces_its_superseded_charge_and_evicts_no_one() {
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        // Two frontiers of one large view: each fits, both together do not.
        let before = delta_snapshot(110_000);
        let after = delta_snapshot(110_000);
        let large = retention_of(std::slice::from_ref(&before)).bytes();
        assert!(large > MAX_LIVE_CURSOR_BYTES / 2 && large < MAX_LIVE_CURSOR_BYTES);
        let small = delta_snapshot(1_000);

        let stale = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                10,
                1_024,
                retention_of(std::slice::from_ref(&before)),
            )
            .expect("the first page fits");
        registry.publish_exclusive(
            stale.token(),
            stale.binding.clone(),
            Arc::clone(&stale.state),
        );
        clock.set_tick(CursorTick(1_000));
        let other = registry
            .register_replacing_with_retention(
                CursorBinding::new(2, 2),
                20,
                1_024,
                retention_of(std::slice::from_ref(&small)),
            )
            .expect("another principal's small cursor fits");
        registry.publish_exclusive(
            other.token(),
            other.binding.clone(),
            Arc::clone(&other.state),
        );
        clock.set_tick(CursorTick(2_000));

        let refresh = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                11,
                1_024,
                retention_of(std::slice::from_ref(&after)),
            )
            .unwrap_or_else(|_| panic!("the refresh fits once its superseded cursor is replaced"));
        assert!(!refresh.evicted(), "the refresh evicts no one");
        assert_eq!(refresh.supersedes(), Some(stale.token()));
        assert_eq!(
            *registry
                .resolve(other.token(), &CursorBinding::new(2, 2))
                .expect("the other principal's cursor survives"),
            20
        );
        assert!(
            registry
                .resolve(stale.token(), &CursorBinding::new(1, 1))
                .is_ok(),
            "the superseded cursor stays resolvable until publication"
        );
        registry.publish_exclusive(
            refresh.token(),
            refresh.binding.clone(),
            Arc::clone(&refresh.state),
        );
        assert!(
            registry
                .resolve(stale.token(), &CursorBinding::new(1, 1))
                .is_err()
        );
        assert!(live_charge(&registry) <= MAX_LIVE_CURSOR_BYTES);

        // A view larger than the whole budget is refused and evicts no one.
        let oversized = delta_snapshot(250_000);
        assert!(
            registry
                .register_replacing_with_retention(
                    CursorBinding::new(3, 3),
                    30,
                    1_024,
                    retention_of(std::slice::from_ref(&oversized)),
                )
                .is_err()
        );
        assert_eq!(registry.active_count().expect("count"), 2);
        assert!(
            registry
                .resolve(other.token(), &CursorBinding::new(2, 2))
                .is_ok()
        );
        assert!(
            registry
                .resolve(refresh.token(), &CursorBinding::new(1, 1))
                .is_ok()
        );
    }

    /// Publishing a cursor that capacity evicted before publication leaves it
    /// absent: publication never re-inserts a token, so the live charge stays
    /// exactly the pinned bytes of the cursors that remain.
    // req: QRY-002
    #[test]
    fn publishing_an_evicted_cursor_never_resurrects_it() {
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let first_view = delta_snapshot(110_000);
        let second_view = delta_snapshot(110_000);
        let a = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                10,
                1_024,
                retention_of(std::slice::from_ref(&first_view)),
            )
            .expect("A registers");
        clock.set_tick(CursorTick(1_000));
        let b = registry
            .register_replacing_with_retention(
                CursorBinding::new(2, 2),
                20,
                1_024,
                retention_of(std::slice::from_ref(&second_view)),
            )
            .expect("B registers by evicting unpublished A");
        assert!(b.evicted());
        registry.publish_exclusive(a.token(), a.binding.clone(), Arc::clone(&a.state));
        assert!(
            registry
                .resolve(a.token(), &CursorBinding::new(1, 1))
                .is_err(),
            "an evicted cursor stays evicted after publication"
        );
        assert_eq!(registry.active_count().expect("count"), 1);
        assert_eq!(
            live_charge(&registry),
            1_024 + retention_of(std::slice::from_ref(&second_view)).bytes(),
            "the charge is exactly the pinned bytes of the live cursor"
        );
    }

    /// Two concurrent retries of one published cursor's query both supersede
    /// the published cursor, never each other, and neither charges nor evicts
    /// it: when both fail, the client's published cursor still resolves.
    // req: QRY-002
    #[test]
    fn failed_concurrent_retries_keep_the_published_cursor() {
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        // Two retries fit together; the published view and either retry don't.
        let published_view = delta_snapshot(170_000);
        let first_retry_view = delta_snapshot(60_000);
        let second_retry_view = delta_snapshot(60_000);
        let bytes_of = |view: &Arc<riffdb_columnar::ColumnarSnapshot>| {
            1_024 + retention_of(std::slice::from_ref(view)).bytes()
        };
        assert!(bytes_of(&published_view) + bytes_of(&second_retry_view) > MAX_LIVE_CURSOR_BYTES);
        assert!(
            bytes_of(&first_retry_view) + bytes_of(&second_retry_view) <= MAX_LIVE_CURSOR_BYTES
        );

        let published = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                10,
                1_024,
                retention_of(std::slice::from_ref(&published_view)),
            )
            .expect("the published cursor fits");
        registry.publish_exclusive(
            published.token(),
            published.binding.clone(),
            Arc::clone(&published.state),
        );
        clock.set_tick(CursorTick(1_000));
        let first_retry = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                11,
                1_024,
                retention_of(std::slice::from_ref(&first_retry_view)),
            )
            .expect("the first retry fits");
        clock.set_tick(CursorTick(2_000));
        let second_retry = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                12,
                1_024,
                retention_of(std::slice::from_ref(&second_retry_view)),
            )
            .unwrap_or_else(|_| panic!("the second retry fits"));
        // Both retries fail: their guards remove only their own tokens.
        registry.remove(first_retry.token());
        registry.remove(second_retry.token());
        assert_eq!(
            *registry
                .resolve(published.token(), &CursorBinding::new(1, 1))
                .expect("the client's published cursor survives failed retries"),
            10
        );
        assert_eq!(registry.active_count().expect("count"), 1);

        assert_eq!(first_retry.supersedes(), Some(published.token()));
        assert_eq!(
            second_retry.supersedes(),
            Some(published.token()),
            "a retry supersedes the published cursor, not a concurrent retry"
        );
        assert!(
            !second_retry.evicted(),
            "a retry evicts no same-binding cursor"
        );
    }

    /// Concurrent retries of one query are charged against the budget though
    /// none is evicted for another: they fill the budget around the published
    /// cursor they replace, evicting other bindings' cursors, and the retry
    /// that cannot fit even with every other cursor gone is refused before
    /// evicting anyone. The registry's charge never exceeds the budget.
    // req: QRY-002
    #[test]
    fn concurrent_same_binding_retries_stop_at_the_budget() {
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let published_view = delta_snapshot(110_000);
        let other_view = delta_snapshot(25_000);
        // A little under a quarter of the budget each.
        let retry_views = (0..5).map(|_| delta_snapshot(50_000)).collect::<Vec<_>>();
        let retry_bytes = 1_024 + retention_of(std::slice::from_ref(&retry_views[0])).bytes();
        let other_bytes = 1_024 + retention_of(std::slice::from_ref(&other_view)).bytes();
        assert!(4 * retry_bytes <= MAX_LIVE_CURSOR_BYTES);
        assert!(4 * retry_bytes + other_bytes > MAX_LIVE_CURSOR_BYTES);
        assert!(5 * retry_bytes > MAX_LIVE_CURSOR_BYTES);
        let budgeted_charge = |published: CursorToken| {
            let inner = registry.inner.lock().expect("registry");
            charged_bytes(
                inner
                    .entries
                    .iter()
                    .filter(|(token, _)| **token != published)
                    .map(|(_, entry)| (entry.retained_bytes, &entry.shared)),
            )
        };

        let published = registry
            .register_replacing_with_retention(
                CursorBinding::new(1, 1),
                10,
                1_024,
                retention_of(std::slice::from_ref(&published_view)),
            )
            .expect("the published cursor fits");
        registry.publish_exclusive(
            published.token(),
            published.binding.clone(),
            Arc::clone(&published.state),
        );
        clock.set_tick(CursorTick(1_000));
        let other = registry
            .register_replacing_with_retention(
                CursorBinding::new(2, 2),
                20,
                1_024,
                retention_of(std::slice::from_ref(&other_view)),
            )
            .expect("another binding's cursor fits");

        let mut retries = Vec::new();
        for (attempt, view) in retry_views.iter().take(4).enumerate() {
            clock.set_tick(CursorTick(2_000 + attempt as u64));
            let retry = registry
                .register_replacing_with_retention(
                    CursorBinding::new(1, 1),
                    11 + u32::try_from(attempt).expect("attempt"),
                    1_024,
                    retention_of(std::slice::from_ref(view)),
                )
                .unwrap_or_else(|_| panic!("retry {attempt} fits"));
            assert_eq!(retry.supersedes(), Some(published.token()));
            retries.push(retry);
            assert!(budgeted_charge(published.token()) <= MAX_LIVE_CURSOR_BYTES);
        }
        assert!(
            registry
                .resolve(other.token(), &CursorBinding::new(2, 2))
                .is_err(),
            "the fourth retry evicts another binding's cursor to fit"
        );

        clock.set_tick(CursorTick(3_000));
        assert!(matches!(
            registry.register_replacing_with_retention(
                CursorBinding::new(1, 1),
                15,
                1_024,
                retention_of(std::slice::from_ref(&retry_views[4])),
            ),
            Err(CursorRegistrationError::ExceedsBudget)
        ));
        assert_eq!(
            registry.active_count().expect("count"),
            5,
            "the refused retry evicts no one"
        );
        for retry in &retries {
            assert!(
                registry
                    .resolve(retry.token(), &CursorBinding::new(1, 1))
                    .is_ok()
            );
        }
        assert!(
            registry
                .resolve(published.token(), &CursorBinding::new(1, 1))
                .is_ok()
        );
        assert!(budgeted_charge(published.token()) <= MAX_LIVE_CURSOR_BYTES);

        // Once one retry fails, the next fits again.
        registry.remove(retries[0].token());
        assert!(
            registry
                .register_replacing_with_retention(
                    CursorBinding::new(1, 1),
                    16,
                    1_024,
                    retention_of(std::slice::from_ref(&retry_views[4])),
                )
                .is_ok()
        );
        assert!(budgeted_charge(published.token()) <= MAX_LIVE_CURSOR_BYTES);
    }

    #[derive(Clone, Copy, Debug)]
    enum ScheduleStep {
        Register(usize),
        Publish(usize),
        Drop(usize),
        Evict(usize),
    }

    /// Every interleaving of `first` and `second`, each kept in its own order.
    fn interleavings(first: &[ScheduleStep], second: &[ScheduleStep]) -> Vec<Vec<ScheduleStep>> {
        match (first.split_first(), second.split_first()) {
            (None, _) => vec![second.to_vec()],
            (_, None) => vec![first.to_vec()],
            (Some((head, rest)), Some((other_head, other_rest))) => {
                let mut schedules = Vec::new();
                for mut tail in interleavings(rest, second) {
                    tail.insert(0, *head);
                    schedules.push(tail);
                }
                for mut tail in interleavings(first, other_rest) {
                    tail.insert(0, *other_head);
                    schedules.push(tail);
                }
                schedules
            }
        }
    }

    /// Two registrations for one binding, each registering and then publishing
    /// or being dropped, optionally evicted by capacity in between, in every
    /// interleaving, with and without a published cursor already live. After
    /// every step the live set matches the model: publishing one leaves a
    /// concurrent unpublished registration live, dropping that one leaves the
    /// published one, at most one published cursor survives for the binding,
    /// an evicted cursor never returns, a registration supersedes only the
    /// published cursor, and the charge is the sum over the live cursors.
    /// With views so large that two pending registrations cannot fit, the
    /// second is refused, and the charge without the published cursor a
    /// pending registration replaces never exceeds the budget.
    // req: QRY-002, OQ-020
    #[test]
    fn every_register_publish_drop_evict_schedule_of_two_same_binding_registrations() {
        use ScheduleStep::{Drop, Evict, Publish, Register};
        // Index 0 is the already-published cursor; 1 and 2 the registrations.
        let small = (0..3).map(|_| delta_snapshot(16)).collect::<Vec<_>>();
        let capped = (0..3).map(|_| delta_snapshot(130_000)).collect::<Vec<_>>();
        let capped_bytes = 1_024 + retention_of(std::slice::from_ref(&capped[0])).bytes();
        assert!(capped_bytes <= MAX_LIVE_CURSOR_BYTES && 2 * capped_bytes > MAX_LIVE_CURSOR_BYTES);
        let lifecycles = |index: usize| {
            [
                vec![Register(index), Publish(index)],
                vec![Register(index), Drop(index)],
                vec![Register(index), Evict(index), Publish(index)],
                vec![Register(index), Evict(index), Drop(index)],
            ]
        };
        let mut schedules_run = 0_usize;
        for views in [&small, &capped] {
            let charge_of =
                |index: usize| 1_024 + retention_of(std::slice::from_ref(&views[index])).bytes();
            for already_published in [false, true] {
                for first in lifecycles(1) {
                    for second in lifecycles(2) {
                        for schedule in interleavings(&first, &second) {
                            run_same_binding_schedule(
                                already_published,
                                &schedule,
                                views,
                                &charge_of,
                            );
                            schedules_run += 1;
                        }
                    }
                }
            }
        }
        assert!(
            schedules_run > 600,
            "every interleaving runs: {schedules_run}"
        );
    }

    fn run_same_binding_schedule(
        already_published: bool,
        schedule: &[ScheduleStep],
        views: &[Arc<riffdb_columnar::ColumnarSnapshot>],
        charge_of: &dyn Fn(usize) -> usize,
    ) {
        use ScheduleStep::{Drop, Evict, Publish, Register};
        let clock = Arc::new(FixedClock::at(0));
        let registry: CursorRegistry<u32, u32, u32, _, _> =
            CursorRegistry::new(SequentialGenerator::new(), Arc::clone(&clock));
        let binding = CursorBinding::new(1, 1);
        // Model: per index, its token, and whether it is live and published.
        let mut tokens = [None::<CursorToken>; 3];
        let mut live = [false; 3];
        let mut published = [false; 3];
        let register = |index: usize| {
            registry.register_replacing_with_retention(
                binding.clone(),
                u32::try_from(index).expect("index"),
                1_024,
                retention_of(std::slice::from_ref(&views[index])),
            )
        };
        if already_published {
            let registration = register(0).expect("the first cursor fits");
            registry.publish_exclusive(
                registration.token(),
                binding.clone(),
                Arc::clone(&registration.state),
            );
            tokens[0] = Some(registration.token());
            (live[0], published[0]) = (true, true);
        }
        let mut states = [None::<Arc<u32>>, None, None];
        for (tick, step) in schedule.iter().enumerate() {
            clock.set_tick(CursorTick(1_000 * (tick as u64 + 1)));
            match *step {
                Register(index) => {
                    let expected_supersedes = (0..3).find(|&other| live[other] && published[other]);
                    // Pending registrations are charged; the published
                    // cursor they replace is not, and nothing is evictable.
                    let pending = (0..3)
                        .filter(|&other| live[other] && !published[other])
                        .map(charge_of)
                        .sum::<usize>();
                    if pending + charge_of(index) > MAX_LIVE_CURSOR_BYTES {
                        assert!(
                            matches!(register(index), Err(CursorRegistrationError::ExceedsBudget)),
                            "{schedule:?}: a retry past the budget is refused"
                        );
                    } else {
                        let registration = register(index).expect("the model admits it");
                        assert_eq!(
                            registration.supersedes(),
                            expected_supersedes.and_then(|other| tokens[other]),
                            "{schedule:?}: a registration supersedes only the published cursor"
                        );
                        assert!(!registration.evicted(), "{schedule:?}");
                        tokens[index] = Some(registration.token());
                        states[index] = Some(Arc::clone(&registration.state));
                        live[index] = true;
                    }
                }
                Publish(index) => {
                    let Some(token) = tokens[index] else {
                        continue;
                    };
                    registry.publish_exclusive(
                        token,
                        binding.clone(),
                        Arc::clone(states[index].as_ref().expect("registered")),
                    );
                    // Publication replaces the binding's other published
                    // cursor even when capacity already evicted this one, as
                    // an eviction just after publication would.
                    for other in 0..3 {
                        if other != index && published[other] {
                            live[other] = false;
                            published[other] = false;
                        }
                    }
                    published[index] = live[index];
                }
                Drop(index) => {
                    // A guard removes only its own unpublished token.
                    let Some(token) = tokens[index] else {
                        continue;
                    };
                    registry.remove(token);
                    live[index] = false;
                }
                Evict(index) => {
                    // Capacity eviction removes the entry under the lock.
                    let Some(token) = tokens[index] else {
                        continue;
                    };
                    registry
                        .inner
                        .lock()
                        .expect("registry")
                        .entries
                        .remove(&token);
                    live[index] = false;
                }
            }
            for index in 0..3 {
                let Some(token) = tokens[index] else {
                    continue;
                };
                assert_eq!(
                    registry.resolve(token, &binding).is_ok(),
                    live[index],
                    "{schedule:?} after {step:?}: cursor {index} liveness"
                );
            }
            let inner = registry.inner.lock().expect("registry");
            let published_live = inner
                .entries
                .values()
                .filter(|entry| entry.binding == binding && entry.published)
                .count();
            drop(inner);
            assert!(
                published_live <= 1,
                "{schedule:?} after {step:?}: at most one published cursor per binding"
            );
            assert_eq!(
                registry.active_count().expect("count") as usize,
                live.iter().filter(|live| **live).count(),
                "{schedule:?} after {step:?}"
            );
            assert_eq!(
                live_charge(&registry),
                (0..3)
                    .filter(|&index| live[index])
                    .map(charge_of)
                    .sum::<usize>(),
                "{schedule:?} after {step:?}: the charge is the sum over the live cursors"
            );
            let replacing = (0..3).any(|index| live[index] && !published[index]);
            assert!(
                (0..3)
                    .filter(|&index| live[index] && !(replacing && published[index]))
                    .map(charge_of)
                    .sum::<usize>()
                    <= MAX_LIVE_CURSOR_BYTES,
                "{schedule:?} after {step:?}: the budgeted charge stays within the budget"
            );
        }
    }
}
