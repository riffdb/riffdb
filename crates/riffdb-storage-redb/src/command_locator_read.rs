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
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use riffdb_storage_api::{
    CommandDerivedIndexKindV1, CommandDerivedMemberV1, CommandSegmentMemberLookupV1,
    CommandSegmentMemberV1, CompositeRow, StorageError, StorageErrorKind, StoredCommandCapsuleV2,
    StoredCommandSegmentV1, StoredServiceAuditRecordV1,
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
// DTOs, shared scalar/key/string views and allocation headers at 16 times
// their wire footprint, plus the complete fixed command layouts and every
// canonical value. Measured with a counting allocator on 2026-12-04, a decoded
// segment's whole live heap is 4.3 to 6.3 times its wire bytes for 38 KB
// 18-command BudgetAllocation segments and 8.7 to 9.2 times for the frozen
// one- and two-command V6 and V7 vectors, so 16 times wire alone, before the
// layout and value terms, stays above every measured footprint.
const WIRE_OWNERSHIP_MULTIPLIER: usize = 16;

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

/// Allocates a cache scope and binds any stricter per-scope locator ceiling
/// required by `cache_profile` (`ADR-0446` Decision 1).
pub(crate) fn next_cache_scope_with_profile(cache_profile: crate::RedbCacheProfile) -> u64 {
    let scope = next_cache_scope();
    if cache_profile == crate::RedbCacheProfile::Compact {
        locator_cache().set_scope_ceiling(scope, cache_profile.locator_cache_ceiling_bytes());
    }
    scope
}

/// Evicts retained positive locator entries for a closed store scope and
/// removes its per-scope ceiling metadata.
pub(crate) fn release_cache_scope(scope: u64) {
    locator_cache().clear_scope(scope);
    locator_cache().remove_scope_ceiling(scope);
}

/// Bytes currently charged in the positive locator cache for `scope`.
pub(crate) fn locator_cache_scope_charged_bytes(scope: u64) -> usize {
    locator_cache().scope_charged_bytes(scope)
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

/// One command a locator names, as its reader's view holds it: inside a
/// decoded segment, or decoded alone with the segment identity binding it.
#[derive(Clone)]
pub(crate) struct LocatedCommand(Located);

#[derive(Clone)]
enum Located {
    /// A whole decoded segment and a member ordinal proven in range.
    InSegment(Arc<StoredCommandSegmentV1>, usize),
    Alone(Arc<CommandSegmentMemberV1>),
}

impl LocatedCommand {
    fn in_segment(segment: Arc<StoredCommandSegmentV1>, ordinal: usize) -> Option<Self> {
        (ordinal < segment.commands().len()).then_some(Self(Located::InSegment(segment, ordinal)))
    }

    /// The located command.
    pub(crate) fn command(&self) -> &StoredCommandCapsuleV2 {
        match &self.0 {
            // The constructor proved the ordinal in range.
            Located::InSegment(segment, ordinal) => &segment.commands()[*ordinal],
            Located::Alone(member) => member.command(),
        }
    }

    /// The first command sequence of the segment holding the command.
    pub(crate) fn segment_first(&self) -> CommitSequence {
        match &self.0 {
            Located::InSegment(segment, _) => segment.first_commit_sequence(),
            Located::Alone(member) => member.identity().first_commit_sequence(),
        }
    }

    /// The last command sequence of the segment holding the command.
    pub(crate) fn segment_last(&self) -> CommitSequence {
        match &self.0 {
            Located::InSegment(segment, _) => segment.last_commit_sequence(),
            Located::Alone(member) => member.identity().last_commit_sequence(),
        }
    }

    /// The digest of the segment holding the command.
    #[cfg(test)]
    pub(crate) fn segment_digest(&self) -> riffdb_storage_api::CommandSegmentDigestV1 {
        match &self.0 {
            Located::InSegment(segment, _) => segment.segment_digest(),
            Located::Alone(member) => member.identity().segment_digest(),
        }
    }
}

/// Resolves one exact locator in `view` (ADR-0420 decision 4), using the
/// positive cache of `scope` only as a candidate.
pub(crate) fn command_member<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    kind: CommandDerivedIndexKindV1,
    exact_key: &[u8],
) -> Result<Option<(LocatedCommand, CommandDerivedLocator)>, StorageError> {
    let row_key = encode_key(kind, exact_key);
    if let Some(scope) = scope
        && let Some(locator) = locator_cache().get(scope, &row_key)
    {
        match resolve_named(view, Some(scope), kind, exact_key, locator) {
            Ok(Some(command)) => return Ok(Some((command, locator))),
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
    let command = resolve_named(view, scope, kind, exact_key, locator)?.ok_or_else(corrupt)?;
    if let Some(scope) = scope
        && view.durable()
    {
        locator_cache().insert(scope, row_key, locator);
    }
    Ok(Some((command, locator)))
}

/// The command a range-read locator row names in `view`. A row naming a
/// segment the view lacks is corruption, never absence.
pub(crate) fn named_command<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    kind: CommandDerivedIndexKindV1,
    exact_key: &[u8],
    locator: CommandDerivedLocator,
) -> Result<LocatedCommand, StorageError> {
    resolve_named(view, scope, kind, exact_key, locator)?.ok_or_else(corrupt)
}

/// The command `locator` names in `view`, when it produces `exact_key` at
/// that member. `None` when the view has no row at the segment's first
/// sequence; a present but different segment is corruption.
fn resolve_named<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    kind: CommandDerivedIndexKindV1,
    exact_key: &[u8],
    locator: CommandDerivedLocator,
) -> Result<Option<LocatedCommand>, StorageError> {
    let Some(bytes) = view.point(
        JournalTable::Commits,
        &encode_application_sequence_key(locator.segment_first),
    )?
    else {
        return Ok(None);
    };
    // A locator names only a member that exists.
    let command = resolve_member(
        view,
        scope,
        locator.segment_first,
        bytes,
        usize::from(locator.command_ordinal),
    )?
    .ok_or_else(corrupt)?;
    if crate::transient::expected_manifest_key(
        command.command(),
        kind,
        locator.member,
        locator.member_ordinal,
    )?
    .as_slice()
        != exact_key
    {
        return Err(corrupt());
    }
    Ok(Some(command))
}

/// One command-owned administration audit record by its sequence.
pub(crate) fn command_audit<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    sequence: AdministrationSequence,
) -> Result<Option<StoredServiceAuditRecordV1>, StorageError> {
    let key = crate::keys::encode_audit_key(sequence);
    let Some((command, locator)) =
        command_member(view, scope, CommandDerivedIndexKindV1::AuditSequence, &key)?
    else {
        return Ok(None);
    };
    crate::transient::command_audit_from_locator(command.command(), locator, sequence)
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
    let ordinal = usize::try_from(sequence.get() - first.get()).map_err(|_| corrupt())?;
    // A sequence past the greatest segment at or below it is not retained.
    Ok(
        resolve_member(access, scope, first, bytes.into_vec(), ordinal)?
            .map(|command| command.command().clone()),
    )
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
    // Row bytes equal to a cached segment's exact stored bytes are that
    // segment: the equality proves it, so the row's shape needs no scan (the
    // writer's tail lookup of the segment it just seeded).
    if let Some(scope) = scope
        && let Some(cached) = payload_cache().candidate(scope, first)
        && let CachedBody::Segment(segment) = &cached.body
        && cached.stored[..] == bytes[..]
    {
        return Ok(Some(Arc::clone(segment)));
    }
    if !is_segment_row(&bytes)? {
        return Ok(None);
    }
    resolve_segment(view, scope, first, bytes).map(Some)
}

/// The history stub a `COMMITS` row is, checked to name a segment at `first`.
fn segment_stub(
    first: CommitSequence,
    bytes: &[u8],
) -> Result<Option<crate::history_stub::HistoryStub>, StorageError> {
    let stub = crate::history_stub::HistoryStub::decode(bytes)?;
    if let Some(stub) = &stub
        && (stub.kind != crate::history_stub::StubKind::Segment
            || stub.summary.first_commit_sequence != Some(first))
    {
        return Err(corrupt());
    }
    Ok(stub)
}

/// A stub's summary must name exactly the segment its custody resolved.
fn check_stub(
    stub: Option<&crate::history_stub::HistoryStub>,
    database_id: riffdb_types::DatabaseId,
    last: CommitSequence,
    digest: &[u8; 32],
    count: usize,
) -> Result<(), StorageError> {
    if let Some(stub) = stub
        && (stub.database_id != database_id
            || stub.summary.last_commit_sequence != Some(last)
            || stub.summary.segment_digest != *digest
            || u64::from(stub.summary.command_count)
                != u64::try_from(count).map_err(|_| corrupt())?)
    {
        return Err(corrupt());
    }
    Ok(())
}

/// Command `ordinal` of the segment the view stores at `first`, decoding only
/// that member on a miss (ADR-0420 decision 4: every reciprocal check is the
/// caller's and stays); `None` past the segment's last command. A cached
/// segment or member answers only when the view's bytes still name it.
fn resolve_member<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    first: CommitSequence,
    bytes: Vec<u8>,
    ordinal: usize,
) -> Result<Option<LocatedCommand>, StorageError> {
    let stub = segment_stub(first, &bytes)?;
    let summary = stub.as_ref().map(|stub| stub.summary);
    let mut canonical = None;
    if let Some(scope) = scope
        && let Some(cached) = payload_cache().candidate(scope, first)
        && cached_payload_matches(
            &cached.stored,
            &cached.digest,
            first,
            &bytes,
            summary.as_ref(),
        )
    {
        match &cached.body {
            CachedBody::Segment(segment) => {
                return Ok(LocatedCommand::in_segment(Arc::clone(segment), ordinal));
            }
            CachedBody::Members {
                canonical: held,
                members,
            } => {
                if let Some(member) = members.get(&ordinal) {
                    return Ok(Some(LocatedCommand(Located::Alone(Arc::clone(member)))));
                }
                canonical = Some(Arc::clone(held));
            }
        }
    }
    let stored: Arc<[u8]> = Arc::from(bytes);
    let canonical = match canonical {
        Some(canonical) => canonical,
        None => {
            #[cfg(test)]
            PAYLOAD_COLD_DECODES.with(|count| count.set(count.get() + 1));
            match view.resolve_segment(&stored)? {
                // An inline row is its own canonical segment: one allocation.
                Cow::Borrowed(_) => Arc::clone(&stored),
                Cow::Owned(resolved) => Arc::from(resolved),
            }
        }
    };
    let lookup =
        crate::command_prefix::decode_segment_member(&canonical, ordinal).map_err(|_| corrupt())?;
    let identity = lookup.identity();
    if identity.first_commit_sequence() != first {
        return Err(corrupt());
    }
    check_stub(
        stub.as_ref(),
        identity.database_id(),
        identity.last_commit_sequence(),
        identity.segment_digest().as_bytes(),
        identity.command_count(),
    )?;
    let CommandSegmentMemberLookupV1::Found(member) = lookup else {
        return Ok(None);
    };
    let member: Arc<CommandSegmentMemberV1> = Arc::from(member);
    if let Some(scope) = scope {
        payload_cache().retain_member(scope, first, stored, canonical, Arc::clone(&member));
    }
    Ok(Some(LocatedCommand(Located::Alone(member))))
}

/// Decodes the whole segment the view stores at `first`, from the payload
/// cache when its bytes still name the cached segment.
fn resolve_segment<V: LocatorView>(
    view: &V,
    scope: Option<u64>,
    first: CommitSequence,
    bytes: Vec<u8>,
) -> Result<Arc<StoredCommandSegmentV1>, StorageError> {
    let stub = segment_stub(first, &bytes)?;
    let summary = stub.as_ref().map(|stub| stub.summary);
    let mut canonical = None;
    if let Some(scope) = scope
        && let Some(cached) = payload_cache().candidate(scope, first)
        && cached_payload_matches(
            &cached.stored,
            &cached.digest,
            first,
            &bytes,
            summary.as_ref(),
        )
    {
        match &cached.body {
            CachedBody::Segment(segment) => return Ok(Arc::clone(segment)),
            // Verified canonical bytes spare the custody read, not the decode.
            CachedBody::Members {
                canonical: held, ..
            } => canonical = Some(Arc::clone(held)),
        }
    }
    #[cfg(test)]
    PAYLOAD_COLD_DECODES.with(|count| count.set(count.get() + 1));
    let resolved = match &canonical {
        Some(held) => Cow::Borrowed(&held[..]),
        None => view.resolve_segment(&bytes)?,
    };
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
    check_stub(
        stub.as_ref(),
        segment.database_id(),
        segment.last_commit_sequence(),
        segment.segment_digest().as_bytes(),
        segment.commands().len(),
    )?;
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
    scope_bytes: HashMap<u64, usize>,
    tick: u64,
}

impl LocatorShard {
    fn charge(key: &[u8]) -> usize {
        key.len() + crate::command_locators::LOCATOR_VALUE_BYTES + LOCATOR_ENTRY_OVERHEAD
    }

    fn scope_charged(&self, scope: u64) -> usize {
        self.scope_bytes.get(&scope).copied().unwrap_or(0)
    }

    fn subtract_scope_bytes(&mut self, scope: u64, amount: usize) {
        if let Some(current) = self.scope_bytes.get_mut(&scope) {
            let next = current.saturating_sub(amount);
            if next == 0 {
                self.scope_bytes.remove(&scope);
            } else {
                *current = next;
            }
        }
    }

    fn remove(&mut self, key: &CacheKey) {
        if let Some((_, tick)) = self.entries.remove(key) {
            self.recency.remove(&tick);
            let charge = Self::charge(&key.1);
            self.bytes = self.bytes.saturating_sub(charge);
            self.subtract_scope_bytes(key.0, charge);
        }
    }

    fn evict_oldest_for_scope(&mut self, scope: u64) -> bool {
        let oldest_key = self
            .recency
            .iter()
            .find(|(_, key)| key.0 == scope)
            .map(|(_, key)| key.clone());
        if let Some(key) = oldest_key {
            self.remove(&key);
            true
        } else {
            false
        }
    }
}

/// A process-wide positive cache of locator rows. It never refuses and is
/// charged to no bound that can refuse a write.
pub(crate) struct LocatorCache {
    shards: Vec<Mutex<LocatorShard>>,
    shard_bytes: usize,
    scope_shard_ceilings: RwLock<HashMap<u64, usize>>,
}

impl LocatorCache {
    fn new(total_bytes: usize) -> Self {
        Self {
            shards: (0..LOCATOR_CACHE_SHARDS)
                .map(|_| Mutex::new(LocatorShard::default()))
                .collect(),
            shard_bytes: total_bytes / LOCATOR_CACHE_SHARDS,
            scope_shard_ceilings: RwLock::new(HashMap::new()),
        }
    }

    fn set_scope_ceiling(&self, scope: u64, total_scope_bytes: usize) {
        let per_shard = (total_scope_bytes / LOCATOR_CACHE_SHARDS).max(1);
        if let Ok(mut guard) = self.scope_shard_ceilings.write() {
            guard.insert(scope, per_shard);
        }
    }

    fn remove_scope_ceiling(&self, scope: u64) {
        if let Ok(mut guard) = self.scope_shard_ceilings.write() {
            guard.remove(&scope);
        }
    }

    fn scope_shard_limit(&self, scope: u64) -> Option<usize> {
        self.scope_shard_ceilings
            .read()
            .ok()
            .and_then(|guard| guard.get(&scope).copied())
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
        let scope_limit = self.scope_shard_limit(scope);
        if charge > self.shard_bytes || scope_limit.is_some_and(|limit| charge > limit) {
            return;
        }
        let Some(mut shard) = self.shard(scope, &key) else {
            return;
        };
        let key: CacheKey = (scope, Arc::from(key));
        shard.remove(&key);
        if let Some(limit) = scope_limit {
            while shard.scope_charged(scope) + charge > limit {
                if !shard.evict_oldest_for_scope(scope) {
                    break;
                }
            }
        }
        while shard.bytes + charge > self.shard_bytes {
            let Some((_, oldest)) = shard.recency.pop_first() else {
                break;
            };
            if shard.entries.remove(&oldest).is_some() {
                let evicted_charge = LocatorShard::charge(&oldest.1);
                shard.bytes = shard.bytes.saturating_sub(evicted_charge);
                shard.subtract_scope_bytes(oldest.0, evicted_charge);
            }
        }
        shard.tick += 1;
        let tick = shard.tick;
        shard.recency.insert(tick, key.clone());
        shard.entries.insert(key, (locator, tick));
        shard.bytes += charge;
        *shard.scope_bytes.entry(scope).or_insert(0) += charge;
    }

    /// Drops every entry of one database incarnation.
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

    fn scope_charged_bytes(&self, scope: u64) -> usize {
        self.shards
            .iter()
            .filter_map(|shard| shard.lock().ok().map(|s| s.scope_charged(scope)))
            .sum()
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

/// What one payload-cache entry holds for a segment.
#[derive(Clone)]
enum CachedBody {
    /// The whole decoded segment.
    Segment(Arc<StoredCommandSegmentV1>),
    /// The segment's verified canonical bytes and the members decoded from
    /// them so far, by ordinal.
    Members {
        canonical: Arc<[u8]>,
        members: BTreeMap<usize, Arc<CommandSegmentMemberV1>>,
    },
}

#[derive(Clone)]
struct CachedPayload {
    /// The view's own `COMMITS` bytes: the inline segment or its stub.
    stored: Arc<[u8]>,
    digest: [u8; 32],
    body: CachedBody,
    charge: usize,
}

/// The retained segments, evicted in a fixed pseudo-random order.
///
/// Random replacement, not least recently used: an acknowledgement resolves
/// every route of its prefix window, one segment each, and the window is wider
/// than the 64-entry ceiling. Least-recently-used eviction removes each entry
/// just before the sweep reuses it, so every lookup misses; random replacement
/// keeps most of the window (about four in five lookups hit at 66 segments).
/// The order is a fixed sequence, so eviction depends on no clock or entropy.
#[derive(Default)]
struct PayloadEntries {
    entries: HashMap<(u64, CommitSequence), CachedPayload>,
    /// The keys of `entries`, in no meaningful order.
    keys: Vec<(u64, CommitSequence)>,
    bytes: usize,
    evictions: u64,
}

impl PayloadEntries {
    fn remove(&mut self, key: (u64, CommitSequence)) {
        if let Some(entry) = self.entries.remove(&key) {
            if let Some(position) = self.keys.iter().position(|value| *value == key) {
                self.keys.swap_remove(position);
            }
            self.bytes = self.bytes.saturating_sub(entry.charge);
        }
    }

    /// Removes the next entry of the fixed eviction sequence.
    fn evict_one(&mut self) -> bool {
        let Ok(len) = u64::try_from(self.keys.len()) else {
            return false;
        };
        if len == 0 {
            return false;
        }
        self.evictions = self.evictions.wrapping_add(1);
        let Ok(index) = usize::try_from(splitmix64(self.evictions) % len) else {
            return false;
        };
        let key = self.keys[index];
        self.remove(key);
        true
    }

    /// Replaces the entry at `key`, evicting until it fits under both
    /// ceilings.
    fn insert(&mut self, key: (u64, CommitSequence), entry: CachedPayload) {
        self.remove(key);
        if entry.charge > MAX_PAYLOAD_BYTES {
            return;
        }
        while self.entries.len() >= MAX_PAYLOAD_ENTRIES
            || self.bytes > MAX_PAYLOAD_BYTES - entry.charge
        {
            if !self.evict_one() {
                break;
            }
        }
        self.bytes += entry.charge;
        self.entries.insert(key, entry);
        self.keys.push(key);
    }
}

/// One step of the SplitMix64 sequence: a fixed, well-mixed index source.
const fn splitmix64(state: u64) -> u64 {
    let mut z = state.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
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
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        state.insert(
            (scope, first),
            CachedPayload {
                stored,
                digest: *decoded.segment_digest().as_bytes(),
                body: CachedBody::Segment(decoded),
                charge,
            },
        );
    }

    /// Adds one decoded member to the entry holding `canonical`, or starts
    /// one. A whole decoded segment already cached is kept as it is.
    fn retain_member(
        &self,
        scope: u64,
        first: CommitSequence,
        stored: Arc<[u8]>,
        canonical: Arc<[u8]>,
        member: Arc<CommandSegmentMemberV1>,
    ) {
        let Some(member_charge) = member_charge(&member) else {
            return;
        };
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let key = (scope, first);
        let digest = *member.identity().segment_digest().as_bytes();
        let ordinal = usize::try_from(member.command().commit_sequence().get() - first.get()).ok();
        let Some(ordinal) = ordinal else {
            return;
        };
        let mut entry = match state.entries.get(&key) {
            Some(existing) if existing.digest == digest => match &existing.body {
                CachedBody::Segment(_) => return,
                CachedBody::Members {
                    canonical: held,
                    members,
                } if Arc::ptr_eq(held, &canonical) => CachedPayload {
                    stored: Arc::clone(&existing.stored),
                    digest,
                    body: CachedBody::Members {
                        canonical: Arc::clone(held),
                        members: members.clone(),
                    },
                    charge: existing.charge,
                },
                CachedBody::Members { .. } => fresh_members(stored, canonical, digest),
            },
            _ => fresh_members(stored, canonical, digest),
        };
        let CachedBody::Members { members, .. } = &mut entry.body else {
            return;
        };
        if members.insert(ordinal, member).is_none() {
            entry.charge = entry.charge.saturating_add(member_charge);
        }
        state.insert(key, entry);
    }
}

/// A members entry holding no member yet, charged its retained bytes.
fn fresh_members(stored: Arc<[u8]>, canonical: Arc<[u8]>, digest: [u8; 32]) -> CachedPayload {
    // An inline row and its canonical bytes are one allocation.
    let stored_bytes = if Arc::ptr_eq(&stored, &canonical) {
        0
    } else {
        stored.len()
    };
    CachedPayload {
        charge: std::mem::size_of::<CachedPayload>()
            .saturating_add(stored_bytes)
            .saturating_add(canonical.len()),
        stored,
        digest,
        body: CachedBody::Members {
            canonical,
            members: BTreeMap::new(),
        },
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

#[cfg(test)]
mod compact_cache_tests {
    use super::*;

    #[test]
    fn compact_locator_cache_scope_enforces_one_mib_ceiling_and_releases_on_close() {
        let compact_scope = next_cache_scope_with_profile(crate::RedbCacheProfile::Compact);
        let standard_scope = next_cache_scope_with_profile(crate::RedbCacheProfile::Standard);
        let dummy = CommandDerivedLocator {
            segment_first: CommitSequence::new(1).unwrap(),
            command_ordinal: 0,
            member: riffdb_storage_api::CommandDerivedMemberV1::Command,
            member_ordinal: 0,
        };
        let ceiling = crate::RedbCacheProfile::Compact.locator_cache_ceiling_bytes();
        // Insert ~2 MiB of keys into both scopes.
        for i in 0..8_000u32 {
            let mut key = vec![0u8; 160];
            key[..4].copy_from_slice(&i.to_be_bytes());
            locator_cache().insert(compact_scope, key.clone(), dummy);
            locator_cache().insert(standard_scope, key, dummy);
        }
        let compact_charged = locator_cache_scope_charged_bytes(compact_scope);
        let standard_charged = locator_cache_scope_charged_bytes(standard_scope);
        assert!(
            compact_charged > 0 && compact_charged <= ceiling,
            "compact scope charged {compact_charged} bytes must stay within 1 MiB ({ceiling}) ceiling"
        );
        assert!(
            standard_charged > ceiling,
            "standard scope charged {standard_charged} bytes must exceed compact ceiling ({ceiling})"
        );

        release_cache_scope(compact_scope);
        assert_eq!(locator_cache_scope_charged_bytes(compact_scope), 0);
        // Releasing compact_scope must not evict sibling standard_scope entries.
        assert_eq!(
            locator_cache_scope_charged_bytes(standard_scope),
            standard_charged
        );
        release_cache_scope(standard_scope);
        assert_eq!(locator_cache_scope_charged_bytes(standard_scope), 0);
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
            bytes.checked_add(command_value_charge(command)?)
        })
}

/// One member decoded alone, charged as `decoded_charge` charges a member
/// of a whole segment, from its own wire bytes.
fn member_charge(member: &CommandSegmentMemberV1) -> Option<usize> {
    member
        .encoded_member_bytes()
        .checked_mul(WIRE_OWNERSHIP_MULTIPLIER)?
        .checked_add(std::mem::size_of::<CommandSegmentMemberV1>())?
        .checked_add(allocation_charge::<StoredCommandCapsuleV2>(1)?)?
        .checked_add(command_value_charge(member.command())?)
}

/// The canonical values one command owns.
fn command_value_charge(command: &StoredCommandCapsuleV2) -> Option<usize> {
    let base = command.base();
    let bytes = record_charge(base.outcome().declared_outcome().value())?
        .checked_add(record_charge(base.commit().declared_outcome().value())?)?
        .checked_add(record_charge(base.outcome().service_values())?)?;
    command.events().iter().try_fold(bytes, |bytes, event| {
        // The cache can retain these values after release materializes them.
        // Keep the full capacity covered without constructing a hidden payload.
        let capacity = riffdb_types::inspect_canonical_decode_capacity_v1(event.payload_encoded())
            .ok()?
            .owned_heap_bytes();
        let capacity = usize::try_from(capacity).ok()?.checked_add(64)?;
        bytes.checked_add(capacity)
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
