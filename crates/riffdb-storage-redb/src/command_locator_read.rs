//! ADR-0420 decisions 4 and 6: every command locator read resolves through
//! the reader's own composite view.
//!
//! A lookup reads the `COMMAND_LOCATORS` row in the view, then the `COMMITS`
//! row of the segment it names in the same view, decodes it and checks that
//! the named command really produces the requested exact key. Absence of the
//! row is authoritative absence for that view: no partial directory exists.
//! A row naming a missing segment, command or key is typed corruption.
//!
//! Two process-wide caches only shortcut work and never answer on their own.
//! The positive locator cache supplies a candidate row value, which answers
//! only after the reader resolves the named segment in its own view and the
//! reciprocal check matches; anything else discards the entry and falls
//! through to the point read. A miss is never absence. The payload cache
//! holds decoded segments, and a hit requires the view's own `COMMITS` bytes
//! to be the cached bytes, or a history stub naming the cached segment's first
//! sequence and digest.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use riffdb_storage_api::{
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, CompositeRow, StorageError,
    StorageErrorKind, StoredCommandCapsuleV2, StoredCommandSegmentV1, StoredServiceAuditRecordV1,
};
use riffdb_types::{AdministrationSequence, CommitSequence, RequestId};

use crate::command_locators::{decode_value, encode_key};
use crate::journal::JournalTable;
use crate::keys::encode_application_sequence_key;
use crate::transient::CommandDerivedLocator;

/// Compiled positive locator cache size (ADR-0420 decision 6).
pub(crate) const LOCATOR_CACHE_BYTES: usize = 16 * 1024 * 1024;
const LOCATOR_CACHE_SHARDS: usize = 16;
/// Per-entry bookkeeping charged beside the key and value bytes.
const LOCATOR_ENTRY_OVERHEAD: usize = 96;
const MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
const MAX_PAYLOAD_ENTRIES: usize = 64;
/// One seeded segment in this many is decoded from its canonical bytes and
/// compared with the writer's segment before it is retained.
pub(crate) const PAYLOAD_SEED_VERIFY_EVERY: u64 = 64;
// Normalize through the canonical decoder before retention. Charge non-value
// DTOs, shared scalar/key/string views and allocation headers conservatively at
// 64 times their wire footprint, plus the complete fixed command layouts.
const WIRE_OWNERSHIP_MULTIPLIER: usize = 64;

#[cfg(test)]
thread_local! {
    pub(crate) static PAYLOAD_COLD_DECODES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(crate) static LOCATOR_POINT_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

/// A fresh process-unique cache scope for one opened store. It is finer than
/// the database and history incarnation: one open names one of each.
pub(crate) fn next_cache_scope() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// One immutable view a locator read resolves through.
pub(crate) trait LocatorView {
    /// A point read of the view: its overlay entry, else its redb root.
    fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError>;
    /// A bounded forward range of the view.
    fn range(
        &self,
        table: JournalTable,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<CompositeRow>, StorageError>;
    /// Canonical segment bytes for stored `COMMITS` bytes, resolving a history
    /// stub through this view's own custody.
    fn resolve_segment<'a>(&self, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>, StorageError>;
    /// Whether this view holds only durable rows: redb or published frames.
    /// Only such rows enter the positive cache.
    fn durable(&self) -> bool;
}

impl LocatorView for crate::store::RedbReadAccess {
    fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.read_value(table, key)
    }
    fn range(
        &self,
        table: JournalTable,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<CompositeRow>, StorageError> {
        self.read_range(table, start_inclusive, end_exclusive, max_rows)
    }
    fn resolve_segment<'a>(&self, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>, StorageError> {
        self.resolve_command_segment_value(bytes)
    }
    fn durable(&self) -> bool {
        true
    }
}

impl LocatorView for crate::store::RedbWriteAccess {
    fn point(&self, table: JournalTable, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        self.read_command_value(table, key)
    }
    fn range(
        &self,
        table: JournalTable,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        max_rows: usize,
    ) -> Result<Vec<CompositeRow>, StorageError> {
        self.read_command_range(table, start_inclusive, end_exclusive, max_rows)
    }
    fn resolve_segment<'a>(&self, bytes: &'a [u8]) -> Result<Cow<'a, [u8]>, StorageError> {
        crate::history_stub::resolve_commits_value(bytes)
    }
    fn durable(&self) -> bool {
        // A writer's view includes its own unpublished staged commands.
        false
    }
}

/// Resolves one exact locator in `view` (ADR-0420 decision 4), using the
/// positive cache of `scope` only as a candidate.
pub(crate) fn command_member<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    kind: CommandDerivedIndexKindV1,
    exact_key: &[u8],
) -> Result<Option<(Arc<StoredCommandSegmentV1>, CommandDerivedLocator)>, StorageError> {
    let row_key = encode_key(kind, exact_key);
    if let Some(scope) = scope
        && let Some(locator) = locator_cache().get(scope, &row_key)
    {
        match resolve_named(view, Some(scope), kind, exact_key, locator) {
            Ok(Some(segment)) => return Ok(Some((segment, locator))),
            // A segment absent from this view, a mismatch or any failure
            // discards the candidate; the point read decides.
            Ok(None) | Err(_) => locator_cache().discard(scope, &row_key),
        }
    }
    #[cfg(test)]
    LOCATOR_POINT_READS.with(|reads| reads.set(reads.get() + 1));
    let Some(value) = view.point(JournalTable::CommandLocators, &row_key)? else {
        return Ok(None);
    };
    let locator = decode_value(kind, &value)?;
    let segment = resolve_named(view, scope, kind, exact_key, locator)?.ok_or_else(corrupt)?;
    if let Some(scope) = scope
        && view.durable()
    {
        locator_cache().insert(scope, row_key, locator);
    }
    Ok(Some((segment, locator)))
}

/// The segment a range-read locator row names in `view`. A row naming a
/// segment the view lacks is corruption, never absence.
pub(crate) fn named_segment<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    kind: CommandDerivedIndexKindV1,
    exact_key: &[u8],
    locator: CommandDerivedLocator,
) -> Result<Arc<StoredCommandSegmentV1>, StorageError> {
    resolve_named(view, scope, kind, exact_key, locator)?.ok_or_else(corrupt)
}

/// The segment `locator` names in `view`, when it holds the command that
/// produces `exact_key` at that member. `None` when the view has no row at the
/// segment's first sequence; a present but different segment is corruption.
fn resolve_named<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    kind: CommandDerivedIndexKindV1,
    exact_key: &[u8],
    locator: CommandDerivedLocator,
) -> Result<Option<Arc<StoredCommandSegmentV1>>, StorageError> {
    let Some(bytes) = view.point(
        JournalTable::Commits,
        &encode_application_sequence_key(locator.segment_first),
    )?
    else {
        return Ok(None);
    };
    let segment = resolve_segment(view, scope, locator.segment_first, bytes)?;
    let command = segment
        .commands()
        .get(usize::from(locator.command_ordinal))
        .ok_or_else(corrupt)?;
    if crate::transient::expected_manifest_key(
        command,
        kind,
        locator.member,
        locator.member_ordinal,
    )?
    .as_slice()
        != exact_key
    {
        return Err(corrupt());
    }
    Ok(Some(segment))
}

/// One command-owned administration audit record by its sequence.
pub(crate) fn command_audit<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    sequence: AdministrationSequence,
) -> Result<Option<StoredServiceAuditRecordV1>, StorageError> {
    let key = crate::keys::encode_audit_key(sequence);
    let Some((segment, locator)) =
        command_member(view, scope, CommandDerivedIndexKindV1::AuditSequence, &key)?
    else {
        return Ok(None);
    };
    crate::transient::command_audit_from_locator(&segment, locator, sequence)
        .map(Some)
        .ok_or_else(corrupt)
}

/// The command-owned audit sequences of each request: one bounded range of
/// the audit-request kind and request prefix per request (ADR-0420 decision 1).
pub(crate) fn audit_request_sequences<V: LocatorView>(
    view: &V,
    request_ids: &BTreeSet<RequestId>,
) -> Result<BTreeMap<RequestId, Vec<AdministrationSequence>>, StorageError> {
    const MAX_COMMAND_AUDITS_PER_REQUEST: usize = 2;
    let mut output = BTreeMap::new();
    for &request_id in request_ids {
        let prefix = encode_key(
            CommandDerivedIndexKindV1::AuditRequest,
            &crate::keys::encode_audit_by_request_prefix(request_id),
        );
        let end = exclusive_prefix_end(&prefix).ok_or_else(corrupt)?;
        let rows = view.range(
            JournalTable::CommandLocators,
            &prefix,
            &end,
            MAX_COMMAND_AUDITS_PER_REQUEST + 1,
        )?;
        if rows.len() > MAX_COMMAND_AUDITS_PER_REQUEST {
            return Err(corrupt());
        }
        for (key, value) in rows {
            let exact = key.get(1..).ok_or_else(corrupt)?;
            let (decoded, sequence) =
                crate::keys::decode_audit_by_request_key(exact).map_err(|_| corrupt())?;
            decode_value(CommandDerivedIndexKindV1::AuditRequest, &value)?;
            if decoded != request_id {
                return Err(corrupt());
            }
            output
                .entry(request_id)
                .or_insert_with(Vec::new)
                .push(sequence);
        }
    }
    Ok(output)
}

/// The retained command at `sequence` in `access`: the greatest `COMMITS` row
/// at or below it, when that row is a segment covering it.
pub(crate) fn command_at(
    access: &crate::store::RedbReadAccess,
    scope: Option<u64>,
    sequence: CommitSequence,
) -> Result<Option<StoredCommandCapsuleV2>, StorageError> {
    let start = encode_application_sequence_key(CommitSequence::first());
    let mut end = encode_application_sequence_key(sequence).to_vec();
    end.push(0);
    let Some((key, bytes)) = access
        .read_range_reverse(JournalTable::Commits, &start, &end, 1)?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    let first = crate::keys::decode_application_sequence_key(&key).map_err(|_| corrupt())?;
    if !is_segment_row(&bytes)? {
        return Ok(None);
    }
    let segment = resolve_segment(access, scope, first, bytes.into_vec())?;
    if sequence > segment.last_commit_sequence() {
        return Ok(None);
    }
    let ordinal = usize::try_from(sequence.get() - first.get()).map_err(|_| corrupt())?;
    segment
        .commands()
        .get(ordinal)
        .cloned()
        .map(Some)
        .ok_or_else(corrupt)
}

fn is_segment_row(bytes: &[u8]) -> Result<bool, StorageError> {
    if let Some(stub) = crate::history_stub::HistoryStub::decode(bytes)? {
        return Ok(stub.kind == crate::history_stub::StubKind::Segment);
    }
    Ok(
        riffdb_storage_api::locator_segment_decode_work_bound_v1(bytes)
            .map_err(|_| corrupt())?
            .is_some(),
    )
}

/// The segment a `COMMITS` row of `view` holds, or `None` for a row that is
/// not a segment.
pub(crate) fn segment_from_row<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    key: &[u8],
    bytes: Vec<u8>,
) -> Result<Option<Arc<StoredCommandSegmentV1>>, StorageError> {
    let first = crate::keys::decode_application_sequence_key(key).map_err(|_| corrupt())?;
    if !is_segment_row(&bytes)? {
        return Ok(None);
    }
    resolve_segment(view, scope, first, bytes).map(Some)
}

/// Decodes the segment the view stores at `first`, from the payload cache when
/// its bytes still name the cached segment.
fn resolve_segment<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    first: CommitSequence,
    bytes: Vec<u8>,
) -> Result<Arc<StoredCommandSegmentV1>, StorageError> {
    let stub = crate::history_stub::HistoryStub::decode(&bytes)?;
    if let Some(stub) = &stub
        && (stub.kind != crate::history_stub::StubKind::Segment
            || stub.summary.first_commit_sequence != Some(first))
    {
        return Err(corrupt());
    }
    let summary = stub.as_ref().map(|stub| stub.summary);
    if let Some(scope) = scope
        && let Some(cached) = payload_cache().candidate(scope, first)
        && cached_payload_matches(
            &cached.stored,
            cached.decoded.segment_digest().as_bytes(),
            first,
            &bytes,
            summary.as_ref(),
        )
    {
        return Ok(cached.decoded);
    }
    #[cfg(test)]
    PAYLOAD_COLD_DECODES.with(|count| count.set(count.get() + 1));
    let resolved = view.resolve_segment(&bytes)?;
    let wire_bytes = bytes.len().max(resolved.len());
    let segment = Arc::new(
        crate::command_prefix::decode_segment(&resolved)
            .map_err(|_| corrupt())?
            .into_parts()
            .0,
    );
    drop(resolved);
    if segment.first_commit_sequence() != first {
        return Err(corrupt());
    }
    if let Some(stub) = &stub
        && (stub.database_id != segment.database_id()
            || stub.summary.last_commit_sequence != Some(segment.last_commit_sequence())
            || stub.summary.segment_digest != *segment.segment_digest().as_bytes()
            || u64::from(stub.summary.command_count)
                != u64::try_from(segment.commands().len()).map_err(|_| corrupt())?)
    {
        return Err(corrupt());
    }
    if let Some(scope) = scope {
        payload_cache().retain(
            scope,
            first,
            Arc::from(bytes),
            Arc::clone(&segment),
            wire_bytes,
        );
    }
    Ok(segment)
}

/// Seeds the payload cache with a segment the writer just encoded, so the next
/// lookup of its own tail does not re-decode it. A hit still needs the view's
/// bytes to equal `canonical`.
pub(crate) fn seed_payload(
    scope: u64,
    segment: Arc<StoredCommandSegmentV1>,
    canonical: Arc<[u8]>,
) -> Result<(), StorageError> {
    let first = segment.first_commit_sequence();
    if first.get().is_multiple_of(PAYLOAD_SEED_VERIFY_EVERY) {
        let decoded = crate::command_prefix::decode_segment(&canonical)
            .map_err(|_| corrupt())?
            .into_parts()
            .0;
        if decoded != *segment {
            return Err(corrupt());
        }
    }
    let wire_bytes = canonical.len();
    payload_cache().retain(scope, first, canonical, segment, wire_bytes);
    Ok(())
}

/// Whether stored `bytes` still name a cached segment: its exact stored
/// bytes, or a history stub carrying its first sequence and digest.
pub(crate) fn cached_payload_matches(
    stored: &[u8],
    digest: &[u8; 32],
    first: CommitSequence,
    bytes: &[u8],
    stub: Option<&crate::history_stub::SegmentSummary>,
) -> bool {
    match stub {
        None => stored == bytes,
        Some(summary) => {
            summary.first_commit_sequence == Some(first) && summary.segment_digest == *digest
        }
    }
}

fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    let position = end.iter().rposition(|byte| *byte != u8::MAX)?;
    end[position] = end[position].checked_add(1)?;
    end.truncate(position + 1);
    Some(end)
}

// ---------------------------------------------------------------------------
// The positive locator cache (decision 6).

type CacheKey = (u64, Arc<[u8]>);

#[derive(Default)]
struct LocatorShard {
    entries: HashMap<CacheKey, (CommandDerivedLocator, u64)>,
    recency: BTreeMap<u64, CacheKey>,
    bytes: usize,
    tick: u64,
}

impl LocatorShard {
    fn charge(key: &[u8]) -> usize {
        key.len() + crate::command_locators::LOCATOR_VALUE_BYTES + LOCATOR_ENTRY_OVERHEAD
    }

    fn remove(&mut self, key: &CacheKey) {
        if let Some((_, tick)) = self.entries.remove(key) {
            self.recency.remove(&tick);
            self.bytes = self.bytes.saturating_sub(Self::charge(&key.1));
        }
    }
}

/// A process-wide positive cache of locator rows. It never refuses and is
/// charged to no bound that can refuse a write.
pub(crate) struct LocatorCache {
    shards: Vec<Mutex<LocatorShard>>,
    shard_bytes: usize,
}

impl LocatorCache {
    fn new(total_bytes: usize) -> Self {
        Self {
            shards: (0..LOCATOR_CACHE_SHARDS)
                .map(|_| Mutex::new(LocatorShard::default()))
                .collect(),
            shard_bytes: total_bytes / LOCATOR_CACHE_SHARDS,
        }
    }

    /// The compiled bound actually enforced: whole shards.
    pub(crate) fn bound_bytes(&self) -> usize {
        self.shard_bytes.saturating_mul(self.shards.len())
    }

    fn shard(&self, scope: u64, key: &[u8]) -> Option<std::sync::MutexGuard<'_, LocatorShard>> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        scope.hash(&mut hasher);
        key.hash(&mut hasher);
        let index = usize::try_from(hasher.finish() % LOCATOR_CACHE_SHARDS as u64).ok()?;
        // A poisoned shard is skipped: the cache never answers on its own.
        self.shards.get(index)?.lock().ok()
    }

    fn get(&self, scope: u64, key: &[u8]) -> Option<CommandDerivedLocator> {
        let mut shard = self.shard(scope, key)?;
        let lookup: CacheKey = (scope, Arc::from(key));
        let (locator, old_tick) = *shard.entries.get(&lookup)?;
        shard.tick += 1;
        let tick = shard.tick;
        let owned = shard.recency.remove(&old_tick)?;
        shard.recency.insert(tick, owned);
        if let Some(entry) = shard.entries.get_mut(&lookup) {
            entry.1 = tick;
        }
        Some(locator)
    }

    fn insert(&self, scope: u64, key: Vec<u8>, locator: CommandDerivedLocator) {
        let charge = LocatorShard::charge(&key);
        if charge > self.shard_bytes {
            return;
        }
        let Some(mut shard) = self.shard(scope, &key) else {
            return;
        };
        let key: CacheKey = (scope, Arc::from(key));
        shard.remove(&key);
        while shard.bytes + charge > self.shard_bytes {
            let Some((_, oldest)) = shard.recency.pop_first() else {
                break;
            };
            if shard.entries.remove(&oldest).is_some() {
                shard.bytes = shard.bytes.saturating_sub(LocatorShard::charge(&oldest.1));
            }
        }
        shard.tick += 1;
        let tick = shard.tick;
        shard.recency.insert(tick, key.clone());
        shard.entries.insert(key, (locator, tick));
        shard.bytes += charge;
    }

    /// Drops every entry of one database incarnation.
    #[cfg(feature = "test-fixtures")]
    fn clear_scope(&self, scope: u64) {
        for shard in &self.shards {
            if let Ok(mut shard) = shard.lock() {
                let keys = shard
                    .entries
                    .keys()
                    .filter(|key| key.0 == scope)
                    .cloned()
                    .collect::<Vec<_>>();
                for key in keys {
                    shard.remove(&key);
                }
            }
        }
    }

    fn discard(&self, scope: u64, key: &[u8]) {
        if let Some(mut shard) = self.shard(scope, key) {
            shard.remove(&(scope, Arc::from(key)));
        }
    }

    /// Entry bytes currently held, never above the compiled bound.
    pub(crate) fn charged_bytes(&self) -> usize {
        self.shards
            .iter()
            .filter_map(|shard| shard.lock().ok().map(|shard| shard.bytes))
            .sum()
    }
}

pub(crate) fn locator_cache() -> &'static LocatorCache {
    static CACHE: OnceLock<LocatorCache> = OnceLock::new();
    CACHE.get_or_init(|| LocatorCache::new(cache_bytes()))
}

/// The compiled 16 MiB bound (ADR-0420 decision 6). A `test-fixtures` build
/// may lower it through `RIFFDB_TEST_LOCATOR_CACHE_BYTES` so a short proof
/// run evicts; it can never raise it.
fn cache_bytes() -> usize {
    #[cfg(feature = "test-fixtures")]
    if let Some(lowered) = std::env::var("RIFFDB_TEST_LOCATOR_CACHE_BYTES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
    {
        return lowered.clamp(LOCATOR_CACHE_SHARDS, LOCATOR_CACHE_BYTES);
    }
    LOCATOR_CACHE_BYTES
}

/// The positive cache's enforced bound and its charged entry bytes, process
/// wide. Counts only; no key or value.
pub(crate) fn locator_cache_census() -> [u64; 2] {
    let cache = locator_cache();
    [
        u64::try_from(cache.bound_bytes()).unwrap_or(u64::MAX),
        u64::try_from(cache.charged_bytes()).unwrap_or(u64::MAX),
    ]
}

// ---------------------------------------------------------------------------
// The disposable payload cache.

#[derive(Clone)]
struct CachedPayload {
    stored: Arc<[u8]>,
    decoded: Arc<StoredCommandSegmentV1>,
    charge: usize,
}

#[derive(Default)]
struct PayloadEntries {
    entries: HashMap<(u64, CommitSequence), CachedPayload>,
    recency: VecDeque<(u64, CommitSequence)>,
    bytes: usize,
}

impl PayloadEntries {
    fn remove(&mut self, key: (u64, CommitSequence)) {
        if let Some(entry) = self.entries.remove(&key) {
            self.recency.retain(|value| *value != key);
            self.bytes = self.bytes.saturating_sub(entry.charge);
        }
    }
}

struct PayloadCache {
    state: Mutex<PayloadEntries>,
}

impl PayloadCache {
    fn candidate(&self, scope: u64, first: CommitSequence) -> Option<CachedPayload> {
        self.state
            .lock()
            .ok()?
            .entries
            .get(&(scope, first))
            .cloned()
    }

    fn retain(
        &self,
        scope: u64,
        first: CommitSequence,
        stored: Arc<[u8]>,
        decoded: Arc<StoredCommandSegmentV1>,
        wire_bytes: usize,
    ) {
        let Some(charge) = decoded_charge(&decoded, wire_bytes) else {
            return;
        };
        if charge > MAX_PAYLOAD_BYTES {
            return;
        }
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let key = (scope, first);
        state.remove(key);
        while state.entries.len() >= MAX_PAYLOAD_ENTRIES || state.bytes > MAX_PAYLOAD_BYTES - charge
        {
            let Some(oldest) = state.recency.front().copied() else {
                break;
            };
            state.remove(oldest);
        }
        state.entries.insert(
            key,
            CachedPayload {
                stored,
                decoded,
                charge,
            },
        );
        state.recency.push_back(key);
        state.bytes += charge;
    }
}

fn payload_cache() -> &'static PayloadCache {
    static CACHE: OnceLock<PayloadCache> = OnceLock::new();
    CACHE.get_or_init(|| PayloadCache {
        state: Mutex::new(PayloadEntries::default()),
    })
}

fn allocation_charge<T>(count: usize) -> Option<usize> {
    count
        .checked_mul(std::mem::size_of::<T>())?
        .checked_mul(4)?
        .checked_add(64)
}

fn record_charge(record: &riffdb_types::CanonicalRecord) -> Option<usize> {
    record.fields().iter().try_fold(
        allocation_charge::<(riffdb_types::FieldId, riffdb_types::CanonicalValue)>(record.len())?,
        |bytes, (_, value)| bytes.checked_add(value_charge(value)?),
    )
}

fn value_charge(value: &riffdb_types::CanonicalValue) -> Option<usize> {
    use riffdb_types::CanonicalValue as V;
    match value {
        V::String(value) => allocation_charge::<u8>(value.as_str().len()),
        V::Bytes(value) => allocation_charge::<u8>(value.as_bytes().len()),
        V::Vector(value) => allocation_charge::<f32>(value.components().len()),
        V::Record(value) => record_charge(value),
        V::List(value) => value.values().iter().try_fold(
            allocation_charge::<V>(value.values().len())?,
            |bytes, value| bytes.checked_add(value_charge(value)?),
        ),
        V::Null
        | V::Bool(_)
        | V::I64(_)
        | V::U64(_)
        | V::Decimal(_)
        | V::Money(_)
        | V::Timestamp(_)
        | V::Date(_)
        | V::Uuid(_)
        | V::Enum { .. } => Some(0),
    }
}

fn decoded_charge(segment: &StoredCommandSegmentV1, wire_bytes: usize) -> Option<usize> {
    let initial = wire_bytes
        .checked_mul(WIRE_OWNERSHIP_MULTIPLIER)?
        .checked_add(std::mem::size_of::<CachedPayload>())?
        .checked_add(allocation_charge::<StoredCommandCapsuleV2>(
            segment.commands().len(),
        )?)?;
    segment
        .commands()
        .iter()
        .try_fold(initial, |bytes, command| {
            let base = command.base();
            let bytes = bytes
                .checked_add(record_charge(base.outcome().declared_outcome().value())?)?
                .checked_add(record_charge(base.commit().declared_outcome().value())?)?
                .checked_add(record_charge(base.outcome().service_values())?)?;
            command.events().iter().try_fold(bytes, |bytes, event| {
                bytes.checked_add(record_charge(event.payload())?)
            })
        })
}

/// The member a locator row names must be a command member for the two
/// command-scoped kinds (idempotency, provenance).
pub(crate) fn require_command_member(locator: &CommandDerivedLocator) -> Result<(), StorageError> {
    if locator.member != CommandDerivedMemberV1::Command || locator.member_ordinal != 0 {
        return Err(corrupt());
    }
    Ok(())
}

/// `test-fixtures` hooks for OBL-0420-7: the cache is an accelerator, so a
/// proof may empty it or plant any candidate in it; neither can change an
/// answer, because every hit is verified against the reader's own view.
#[cfg(feature = "test-fixtures")]
impl crate::RedbOperationalPorts {
    /// Empties this store's entries of the positive locator cache.
    #[doc(hidden)]
    pub fn clear_command_locator_cache_for_test(&self) {
        locator_cache().clear_scope(self.locator_cache_scope());
    }

    /// Plants an idempotency locator candidate naming command
    /// `command_ordinal` of the segment at `segment_first`, true or not.
    #[doc(hidden)]
    pub fn plant_idempotency_locator_for_test(
        &self,
        identity: &riffdb_storage_api::IdempotencyIdentity,
        segment_first: CommitSequence,
        command_ordinal: u16,
    ) -> Result<(), StorageError> {
        let key = identity.storage_key().map_err(|_| corrupt())?;
        locator_cache().insert(
            self.locator_cache_scope(),
            encode_key(
                CommandDerivedIndexKindV1::Idempotency,
                crate::keys::encode_idempotency_key(&key),
            ),
            CommandDerivedLocator {
                segment_first,
                command_ordinal,
                member_ordinal: 0,
                member: CommandDerivedMemberV1::Command,
            },
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "command_locator_read_tests.rs"]
mod tests;
