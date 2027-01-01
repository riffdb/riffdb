//! The single composite-query implementation over API-neutral storage readers.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use riffdb_policy::{
    AuthorizedIndexedRelationshipLookupV1, AuthorizedProjectedRowAdmissionV1,
    EventPolicyCandidateV1, MAX_PROJECTED_POLICY_OBSERVATIONS_V1, PolicyScopedView,
    ProjectedCandidateObservationErrorV1, ProjectedPolicyCandidateObservationV1, RowAuthorityV1,
    RowDecisionErrorV1, RowPolicyVerdictV1, decide_row_read_v1,
};
use riffdb_query_ir::{
    AccessDirection, CoveredResultSourceV1, OperationalAggregateV1, QueryAccessKind,
    QueryAccessProgramV1, QueryAccessStep, QueryEntityLineageRuleV1, QueryIndexLineageRuleV1,
    QueryLineageMaterializationV1, QueryPlanIdentity, QueryPredicateOperator,
};
use riffdb_storage_api::{
    AuthoritativePointReader, CapabilityLifecycleV1, CapabilityReader, DurableIndexSchemaBindingV1,
    EntityTarget, EventConsumerSnapshotV1, EventPolicyAdmissionFenceV1,
    EventPolicyAdmissionObservationV1, EventPolicyRelationshipObservationV1, IndexLayoutEpoch,
    OwnedSnapshotHandle, OwnedSnapshotReader, PartitionIndexTarget, ProtectedEventReplayCutoffV1,
    ProtectedEventReplayWork, SnapshotFenceReader, SnapshotIndexDirectionV1,
    SnapshotIndexRangeRequestV1, StorageError, StorageErrorKind, StorageScanLimit,
    StoredCapabilityRecordV1, StoredDurableEventV1, VectorEvidenceIndexEntryV1,
    VectorEvidenceIndexScanRequestV1, VectorObservationRepository, VectorObservationTargetV1,
};
use riffdb_types::{
    ApplicationRoleHash, CanonicalValue, ContractBundleHash, ContractLineage,
    EVENT_HIDDEN_WORK_CEILING, EntityKey, EntityTypeId, EventId, EventRankPrefixV1, FieldId,
    PartitionKeyHash, ProtectedEventDeliveryProgressV1, Timestamp,
};

use crate::{
    BoundPredicate, CoveredResultBatch, LongPatternCandidateBatch, MAX_QUERY_SCANNED_ROWS,
    QueryBackendFault, QueryContinuation, QueryExecutionError, QueryExecutionPort,
    QueryExecutionRequest, QueryNearestPage, QueryOwnedSnapshot, QueryParameters, QueryReadView,
    QueryRow, QueryScanPage, VectorInspectionCandidateV1, VectorInspectionSnapshotV1,
    VectorInspectionTargetV1, covered_row_matches_predicates_at_positions_v1,
    execute_operational_page_in_snapshot, execute_page_in_snapshot,
    execute_provider_page_in_snapshot, validate_query_execution_group,
};

static NEXT_STORAGE_EXECUTOR_ID: AtomicU64 = AtomicU64::new(1);

const MAX_CACHED_UNPROTECTED_VECTOR_EVIDENCE: usize = 64;

#[derive(Clone, Eq, Hash, PartialEq)]
struct UnprotectedVectorEvidenceKey {
    lineage: ContractLineage,
    partition: riffdb_types::PartitionKey,
    entity: EntityTypeId,
    field: FieldId,
    limit: u16,
    max_candidates: usize,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct VectorObservationStamp {
    revision: riffdb_types::CommitSequence,
    total_entities: u64,
    source_stale_entities: u64,
}

struct UnprotectedVectorEvidenceEntry {
    stamp: VectorObservationStamp,
    pages: Vec<VectorInspectionSnapshotV1>,
}

/// Composite-query executor assembled around one API-neutral snapshot source.
#[derive(Clone)]
pub struct StorageQueryExecutor<S> {
    storage: S,
    executor_id: u64,
    vector_evidence_cache:
        Arc<RwLock<HashMap<UnprotectedVectorEvidenceKey, UnprotectedVectorEvidenceEntry>>>,
}

/// Closed result of current capability validation before event-row admission.
pub enum EventCandidateAuthorizationV1 {
    /// The checked observations for the candidate window.
    Authorized(Box<EventPolicyAdmissionFenceV1>),
    /// Capability identity, revision, lifecycle, grant, or validity changed.
    AuthorizationChanged,
    /// The shared rank and selected-prefix budget was consumed.
    HiddenWorkCeiling,
}

/// Checked prefix for a durable consumer's selection and public ranks.
pub struct RankedEventConsumerAdmissionV1 {
    /// Complete policy observations, including the ordinal prefixes used for ranks.
    pub fence: EventPolicyAdmissionFenceV1,
    /// Length of the selected stream prefix that was actually inspected.
    pub selected: usize,
    /// Hidden candidates charged by this pass.
    pub hidden_work: u16,
    /// Exact protected continuation for delivery and causal rank mapping.
    pub progress: ProtectedEventDeliveryProgressV1,
    /// Caller-visible cause for each new lease, keyed by stored delivery identity.
    pub released_causes: BTreeMap<EventId, Option<EventId>>,
}

/// Protected replay release evidence and per-request rank projection.
pub struct RankedEventReplayAdmissionV1 {
    /// Complete neutral observations, including causal rank evidence.
    pub fence: Box<EventPolicyAdmissionFenceV1>,
    /// Last raw route and any causal progress retained for the next page.
    pub cutoff: ProtectedEventReplayCutoffV1,
    /// Caller-visible causes keyed by the raw event selected for release.
    pub released_causes: BTreeMap<EventId, Option<EventId>>,
}

/// Selects the input coordinate used for one protected event rank mapping.
#[derive(Clone, Copy)]
pub enum EventPositionInputV1 {
    /// A durable event ordinal to be released as a caller-visible rank.
    StoredOrdinal,
    /// An application-supplied visible rank to be mapped to its durable ordinal.
    VisibleRank,
}

/// Result of mapping protected event positions under one pinned policy view.
pub enum EventPositionMappingV1 {
    /// One optional position per requested event. An absent position had no match.
    Mapped {
        /// Positions in the target coordinate system.
        positions: Vec<Option<EventId>>,
        /// Hidden observations already charged by the rank lookup.
        hidden_observations: EventRankHiddenObservations,
    },
    /// The capability no longer matched the invocation proof.
    AuthorizationChanged,
    /// The caller's remaining hidden-work allowance was consumed.
    HiddenWorkCeiling,
}

/// Opaque hidden-work evidence from resolving caller-visible event ranks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventRankHiddenObservations(Box<EventPolicyAdmissionFenceV1>);

impl<S> StorageQueryExecutor<S> {
    /// Assembles execution without granting the backend any query vocabulary.
    #[must_use]
    pub fn new(storage: S) -> Self {
        Self {
            storage,
            executor_id: NEXT_STORAGE_EXECUTOR_ID.fetch_add(1, Ordering::Relaxed),
            vector_evidence_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Borrows the lower storage source for non-query composition.
    #[must_use]
    pub const fn storage(&self) -> &S {
        &self.storage
    }
}

impl<S> StorageQueryExecutor<S>
where
    S: OwnedSnapshotReader + CapabilityReader,
{
    /// Evaluates protected event candidates and freezes every neutral
    /// observation needed for the backend's final safe-point recheck.
    pub fn authorize_event_candidates(
        &self,
        event_ids: &[EventId],
        observed_at: Timestamp,
        policy: &PolicyScopedView,
    ) -> Result<EventCandidateAuthorizationV1, QueryExecutionError> {
        let Some(capability) = self.checked_event_capability(observed_at, policy)? else {
            return Ok(EventCandidateAuthorizationV1::AuthorizationChanged);
        };
        let snapshot = self
            .storage
            .open_event_admission_snapshot()
            .map_err(map_storage_error)?;
        let mut relationship_cache = BTreeMap::new();
        let observations = crate::event_candidate_prefix::collect_candidate_prefix(
            event_ids,
            |_, _| false,
            |event_id| {
                let event = snapshot
                    .read_durable_event(*event_id)
                    .map_err(map_storage_error)?
                    .ok_or(QueryExecutionError::BackendIntegrity)?;
                observe_event_release(&snapshot, &mut relationship_cache, policy, event, false)
            },
        )?;
        EventPolicyAdmissionFenceV1::new(capability, observed_at, observations)
            .map(Box::new)
            .map(EventCandidateAuthorizationV1::Authorized)
            .map_err(|_| QueryExecutionError::BackendIntegrity)
    }

    /// Authorizes one reaction trigger and its exact commit-local rank prefix.
    #[doc(hidden)]
    pub fn authorize_contextual_trigger(
        &self,
        event_id: EventId,
        partition: PartitionKeyHash,
        observed_at: Timestamp,
        policy: &PolicyScopedView,
    ) -> Result<EventCandidateAuthorizationV1, QueryExecutionError> {
        let Some(capability) = self.checked_event_capability(observed_at, policy)? else {
            return Ok(EventCandidateAuthorizationV1::AuthorizationChanged);
        };
        let snapshot = self
            .storage
            .open_event_admission_snapshot()
            .map_err(map_storage_error)?;
        let commit = snapshot
            .read_commit(event_id.commit_sequence())
            .map_err(map_storage_error)?
            .filter(|commit| commit.partition_hash() == partition)
            .ok_or(QueryExecutionError::BackendIntegrity)?;
        let ordinal = usize::try_from(event_id.event_ordinal())
            .map_err(|_| QueryExecutionError::BackendIntegrity)?;
        let prefix = commit
            .events()
            .get(..=ordinal)
            .filter(|events| {
                events
                    .last()
                    .is_some_and(|event| event.event_id() == event_id)
            })
            .ok_or(QueryExecutionError::BackendIntegrity)?;
        let mut relationships = BTreeMap::new();
        let observations = prefix
            .iter()
            .map(|event| {
                observe_event_release(&snapshot, &mut relationships, policy, event.clone(), true)
                    .map(|(observation, _)| observation)
            })
            .collect::<Result<Vec<_>, _>>()?;
        EventPolicyAdmissionFenceV1::new(capability, observed_at, observations)
            .map(Box::new)
            .map(EventCandidateAuthorizationV1::Authorized)
            .map_err(|_| QueryExecutionError::BackendIntegrity)
    }

    /// Evaluates a protected replay prefix and its causal ranks in one pinned view.
    #[doc(hidden)]
    pub fn authorize_event_replay(
        &self,
        event_ids: &[EventId],
        partition: PartitionKeyHash,
        observed_at: Timestamp,
        policy: &PolicyScopedView,
        mut work: ProtectedEventReplayWork,
        mut prior_cause: Option<EventRankPrefixV1>,
    ) -> Result<Option<RankedEventReplayAdmissionV1>, QueryExecutionError> {
        if event_ids.len() > riffdb_storage_api::MAX_EVENT_POLICY_ADMISSION_OBSERVATIONS_V1
            || event_ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(QueryExecutionError::BackendIntegrity);
        }
        let Some(capability) = self.checked_event_capability(observed_at, policy)? else {
            return Ok(None);
        };
        let snapshot = self
            .storage
            .open_event_admission_snapshot()
            .map_err(map_storage_error)?;
        let mut scan = EventRankPolicyScan {
            snapshot: &snapshot,
            policy,
            observations: BTreeMap::new(),
            relationships: BTreeMap::new(),
            mapped_causes: BTreeMap::new(),
            hidden: 0,
            hidden_limit: work.hidden_limit(),
        };
        let mut scanned_through = None;
        let mut paused = None;
        let mut released_causes = BTreeMap::new();
        let mut commit_cause = None;
        for &id in event_ids {
            let event = scan
                .snapshot
                .read_durable_event(id)
                .map_err(map_storage_error)?
                .ok_or(QueryExecutionError::BackendIntegrity)?;
            if scan.observe(&event)?.is_none() {
                break;
            }
            let observation = scan
                .observations
                .get(&id)
                .ok_or(QueryExecutionError::BackendIntegrity)?;
            let (complete, released) = work.charge(observation);
            if released.is_some() {
                let sequence = id.commit_sequence();
                let cause = if let Some((cached_sequence, cause)) = commit_cause
                    && cached_sequence == sequence
                {
                    cause
                } else {
                    let commit = scan
                        .snapshot
                        .read_commit(sequence)
                        .map_err(map_storage_error)?
                        .filter(|commit| commit.partition_hash() == partition)
                        .ok_or(QueryExecutionError::BackendIntegrity)?;
                    let cause = scan
                        .snapshot
                        .read_provenance(commit.provenance_id())
                        .map_err(map_storage_error)?
                        .filter(|provenance| provenance.commit_sequence() == sequence)
                        .ok_or(QueryExecutionError::BackendIntegrity)?
                        .causation()
                        .map(|causation| causation.causing_event_id());
                    commit_cause = Some((sequence, cause));
                    cause
                };
                let released_cause = if let Some(cause) = cause {
                    if cause.commit_sequence() >= sequence {
                        return Err(QueryExecutionError::BackendIntegrity);
                    }
                    match scan.release_cause(cause, partition, prior_cause.take())? {
                        EventCauseRelease::Mapped(position) => position,
                        EventCauseRelease::Paused(prefix) => {
                            paused = Some((id, prefix));
                            break;
                        }
                        EventCauseRelease::VisibleLimit => break,
                    }
                } else {
                    None
                };
                released_causes.insert(id, released_cause);
            }
            scanned_through = Some(id);
            if complete || scan.hidden == scan.hidden_limit {
                break;
            }
        }
        let cutoff = ProtectedEventReplayCutoffV1 {
            scanned_through,
            pending_cause: paused.map(|(_, prefix)| prefix),
            paused_before: paused.map(|(id, _)| id),
            hidden_work: scan.hidden,
            bounded: scan.hidden == scan.hidden_limit,
        };
        let fence = EventPolicyAdmissionFenceV1::new(
            capability,
            observed_at,
            scan.observations.into_values().collect(),
        )
        .map_err(|_| QueryExecutionError::BackendIntegrity)?;
        Ok(Some(RankedEventReplayAdmissionV1 {
            fence: Box::new(fence),
            cutoff,
            released_causes,
        }))
    }

    /// Evaluates a selected consumer window until either work ceiling is reached.
    #[doc(hidden)]
    pub fn authorize_event_consumer_candidates(
        &self,
        event_ids: &[EventId],
        observed_at: Timestamp,
        policy: &PolicyScopedView,
        rank_observations: EventRankHiddenObservations,
    ) -> Result<EventCandidateAuthorizationV1, QueryExecutionError> {
        let EventRankHiddenObservations(rank_observations) = rank_observations;
        let hidden_ceiling = usize::from(EVENT_HIDDEN_WORK_CEILING);
        if rank_observations.observations().len() >= hidden_ceiling
            || rank_observations
                .observations()
                .iter()
                .any(EventPolicyAdmissionObservationV1::admitted)
            || event_ids.len() > riffdb_storage_api::MAX_PROTECTED_CONSUMER_WINDOW_ITEMS
            || event_ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(QueryExecutionError::BackendIntegrity);
        }
        let Some(capability) = self.checked_event_capability(observed_at, policy)? else {
            return Ok(EventCandidateAuthorizationV1::AuthorizationChanged);
        };
        if &capability != rank_observations.capability() {
            return Ok(EventCandidateAuthorizationV1::AuthorizationChanged);
        }
        let snapshot = self
            .storage
            .open_event_admission_snapshot()
            .map_err(map_storage_error)?;
        let mut relationship_cache = BTreeMap::new();
        let mut observations = (*rank_observations)
            .into_observations()
            .into_iter()
            .map(|entry| (entry.event().event_id(), entry))
            .collect::<BTreeMap<_, _>>();
        let mut hidden = observations.len();
        let mut visible = 0;
        for &id in event_ids {
            let std::collections::btree_map::Entry::Vacant(slot) = observations.entry(id) else {
                continue;
            };
            let event = snapshot
                .read_durable_event(id)
                .map_err(map_storage_error)?
                .ok_or(QueryExecutionError::BackendIntegrity)?;
            let (observation, admitted) =
                observe_event_release(&snapshot, &mut relationship_cache, policy, event, false)?;
            hidden += usize::from(!admitted);
            visible += usize::from(admitted);
            if hidden == hidden_ceiling {
                return Ok(EventCandidateAuthorizationV1::HiddenWorkCeiling);
            }
            slot.insert(observation);
            if visible == riffdb_storage_api::MAX_CONSUMER_SPARSE_RESOLUTIONS + 1 {
                break;
            }
        }
        EventPolicyAdmissionFenceV1::new(
            capability,
            observed_at,
            observations.into_values().collect(),
        )
        .map(Box::new)
        .map(EventCandidateAuthorizationV1::Authorized)
        .map_err(|_| QueryExecutionError::BackendIntegrity)
    }

    /// Authorizes selected consumer events and the exact preceding ordinal
    /// prefixes needed for their release IDs, in one pinned view and work budget.
    #[allow(clippy::too_many_arguments)]
    pub fn authorize_ranked_event_consumer_candidates(
        &self,
        selected: &[(EventId, Option<EventId>)],
        partition: PartitionKeyHash,
        prior_progress: ProtectedEventDeliveryProgressV1,
        observed_at: Timestamp,
        policy: &PolicyScopedView,
        remaining_hidden: u16,
        consumer: Option<&EventConsumerSnapshotV1>,
        available_leases: usize,
    ) -> Result<Option<RankedEventConsumerAdmissionV1>, QueryExecutionError> {
        if remaining_hidden == 0
            || remaining_hidden > EVENT_HIDDEN_WORK_CEILING
            || available_leases > riffdb_storage_api::MAX_CONSUMER_BATCH_ITEMS
            || selected.len() > riffdb_storage_api::MAX_PROTECTED_CONSUMER_WINDOW_ITEMS
            || selected.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(QueryExecutionError::BackendIntegrity);
        }
        let Some(capability) = self.checked_event_capability(observed_at, policy)? else {
            return Ok(None);
        };
        let snapshot = self
            .storage
            .open_event_admission_snapshot()
            .map_err(map_storage_error)?;
        let mut scan = EventRankPolicyScan {
            snapshot: &snapshot,
            policy,
            observations: BTreeMap::new(),
            relationships: BTreeMap::new(),
            mapped_causes: BTreeMap::new(),
            hidden: 0,
            hidden_limit: remaining_hidden,
        };
        let mut visible = 0;
        let mut eligible = 0;
        let mut selected_count = 0;
        let mut progress = prior_progress;
        let mut released_causes = BTreeMap::new();
        'scan: for group in selected.chunk_by(|a, b| a.0.commit_sequence() == b.0.commit_sequence())
        {
            let sequence = group[0].0.commit_sequence();
            let commit = snapshot
                .read_commit(sequence)
                .map_err(map_storage_error)?
                .filter(|commit| commit.partition_hash() == partition)
                .ok_or(QueryExecutionError::BackendIntegrity)?;
            let mut targets = group.iter().peekable();
            let prior = prior_progress
                .delivery
                .filter(|prefix| prefix.after().commit_sequence() == sequence);
            let mut next_rank = prior.map_or(0, EventRankPrefixV1::next_rank);
            for event in commit.events() {
                let Some(&(target, cause)) = targets.peek().copied() else {
                    break;
                };
                let id = event.event_id();
                if prior.is_some_and(|prefix| id <= prefix.after()) {
                    continue;
                }
                if id > target {
                    return Err(QueryExecutionError::BackendIntegrity);
                }
                let Some(admitted) = scan.observe(event)? else {
                    break 'scan;
                };
                let selected = id == target;
                if selected && admitted && available_leases == 0 {
                    break 'scan;
                }
                if selected
                    && admitted
                    && consumer.is_none_or(|state| state.eligible_lease(id, observed_at).is_some())
                {
                    let released_cause = if let Some(cause) = cause {
                        if cause.commit_sequence() >= id.commit_sequence() {
                            return Err(QueryExecutionError::BackendIntegrity);
                        }
                        match scan.release_cause(cause, partition, progress.cause)? {
                            EventCauseRelease::Mapped(position) => position,
                            EventCauseRelease::Paused(prefix) => {
                                progress.cause = Some(prefix);
                                break 'scan;
                            }
                            EventCauseRelease::VisibleLimit => break 'scan,
                        }
                    } else {
                        None
                    };
                    progress.cause = None;
                    released_causes.insert(id, released_cause);
                    eligible += 1;
                }
                next_rank += u32::from(admitted);
                progress.delivery = Some(
                    EventRankPrefixV1::new(id, next_rank)
                        .ok_or(QueryExecutionError::BackendIntegrity)?,
                );
                if selected {
                    selected_count += 1;
                    visible += usize::from(admitted);
                    targets.next();
                }
                if (available_leases != 0 && eligible == available_leases)
                    || scan.hidden == remaining_hidden
                    || visible == riffdb_storage_api::MAX_CONSUMER_SPARSE_RESOLUTIONS + 1
                {
                    break 'scan;
                }
            }
            if targets.next().is_some() {
                return Err(QueryExecutionError::BackendIntegrity);
            }
        }
        let hidden_work = scan.hidden;
        let fence = EventPolicyAdmissionFenceV1::new(
            capability,
            observed_at,
            scan.observations.into_values().collect(),
        )
        .map_err(|_| QueryExecutionError::BackendIntegrity)?;
        Ok(Some(RankedEventConsumerAdmissionV1 {
            fence,
            selected: selected_count,
            hidden_work,
            progress,
            released_causes,
        }))
    }

    /// Maps positions in the named partition using one current snapshot and
    /// one evaluation of each inspected event in the requested commits.
    pub fn map_event_positions(
        &self,
        requested: &[EventId],
        input: EventPositionInputV1,
        partition: PartitionKeyHash,
        observed_at: Timestamp,
        policy: &PolicyScopedView,
        remaining_hidden: u16,
    ) -> Result<EventPositionMappingV1, QueryExecutionError> {
        if requested.len() > riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES
            || requested.windows(2).any(|pair| pair[0] >= pair[1])
            || remaining_hidden == 0
            || remaining_hidden > EVENT_HIDDEN_WORK_CEILING
        {
            return Err(QueryExecutionError::BackendIntegrity);
        }
        let Some(capability) = self.checked_event_capability(observed_at, policy)? else {
            return Ok(EventPositionMappingV1::AuthorizationChanged);
        };
        let snapshot = self
            .storage
            .open_event_admission_snapshot()
            .map_err(map_storage_error)?;
        let mut mapped = Vec::with_capacity(requested.len());
        let mut relationship_cache = BTreeMap::new();
        let mut hidden_observations = Vec::new();
        for group in requested.chunk_by(|a, b| a.commit_sequence() == b.commit_sequence()) {
            let sequence = group[0].commit_sequence();
            let commit = snapshot.read_commit(sequence).map_err(map_storage_error)?;
            let Some(commit) = commit.filter(|commit| commit.partition_hash() == partition) else {
                mapped.extend(group.iter().map(|_| None));
                continue;
            };
            let mut targets = group.iter().peekable();
            let mut rank = 0;
            for event in commit.events() {
                let Some(target) = targets.peek() else { break };
                let ordinal = event.event_id().event_ordinal();
                if matches!(input, EventPositionInputV1::StoredOrdinal)
                    && ordinal > target.event_ordinal()
                {
                    return Err(QueryExecutionError::BackendIntegrity);
                }
                let (observation, admitted) = observe_event_release(
                    &snapshot,
                    &mut relationship_cache,
                    policy,
                    event.clone(),
                    true,
                )?;
                if !admitted {
                    hidden_observations.push(observation);
                    if hidden_observations.len() == usize::from(remaining_hidden) {
                        return Ok(EventPositionMappingV1::HiddenWorkCeiling);
                    }
                }
                match input {
                    EventPositionInputV1::StoredOrdinal if ordinal == target.event_ordinal() => {
                        mapped.push(admitted.then(|| EventId::new(sequence, rank)));
                        targets.next();
                    }
                    EventPositionInputV1::VisibleRank
                        if admitted && rank == target.event_ordinal() =>
                    {
                        mapped.push(Some(event.event_id()));
                        targets.next();
                    }
                    _ => {}
                }
                rank += u32::from(admitted);
            }
            mapped.extend(targets.map(|_| None));
        }
        Ok(EventPositionMappingV1::Mapped {
            positions: mapped,
            hidden_observations: EventRankHiddenObservations(Box::new(
                EventPolicyAdmissionFenceV1::new(capability, observed_at, hidden_observations)
                    .map_err(|_| QueryExecutionError::BackendIntegrity)?,
            )),
        })
    }

    fn checked_event_capability(
        &self,
        observed_at: Timestamp,
        policy: &PolicyScopedView,
    ) -> Result<Option<StoredCapabilityRecordV1>, QueryExecutionError> {
        let Some((capability_id, revision)) = policy.internal_capability_identity() else {
            return Err(QueryExecutionError::BackendIntegrity);
        };
        let expected_grant = policy
            .internal_row_policy_grant()
            .ok_or(QueryExecutionError::BackendIntegrity)?;
        let Some(capability) = self
            .storage
            .read_capability(capability_id)
            .map_err(map_storage_error)?
        else {
            return Ok(None);
        };
        if capability.revision() != revision
            || !matches!(capability.lifecycle(), CapabilityLifecycleV1::Active)
            || capability.issued_at() > observed_at
            || observed_at >= capability.expires_at()
            || capability.grant().internal_row_policy() != Some(expected_grant)
        {
            return Ok(None);
        }
        Ok(Some(capability))
    }
}

enum EventCauseRelease {
    Mapped(Option<EventId>),
    Paused(EventRankPrefixV1),
    VisibleLimit,
}

struct EventRankPolicyScan<'a, H> {
    snapshot: &'a H,
    policy: &'a PolicyScopedView,
    observations: BTreeMap<EventId, EventPolicyAdmissionObservationV1>,
    relationships: BTreeMap<RelationshipLookupCacheKey, bool>,
    mapped_causes: BTreeMap<EventId, Option<EventId>>,
    hidden: u16,
    hidden_limit: u16,
}

impl<H: OwnedSnapshotHandle> EventRankPolicyScan<'_, H> {
    fn observe(
        &mut self,
        event: &StoredDurableEventV1,
    ) -> Result<Option<bool>, QueryExecutionError> {
        if let Some(observed) = self.observations.get(&event.event_id()) {
            return Ok(Some(observed.admitted()));
        }
        let visible_limit = riffdb_storage_api::MAX_EVENT_POLICY_ADMISSION_OBSERVATIONS_V1
            - usize::from(EVENT_HIDDEN_WORK_CEILING);
        if self.observations.len() - usize::from(self.hidden) == visible_limit {
            return Ok(None);
        }
        let (observation, admitted) = observe_event_release(
            self.snapshot,
            &mut self.relationships,
            self.policy,
            event.clone(),
            true,
        )?;
        self.observations.insert(event.event_id(), observation);
        self.hidden += u16::from(!admitted);
        Ok(Some(admitted))
    }

    fn release_cause(
        &mut self,
        cause: EventId,
        partition: PartitionKeyHash,
        prior: Option<EventRankPrefixV1>,
    ) -> Result<EventCauseRelease, QueryExecutionError> {
        if let Some(position) = self.mapped_causes.get(&cause) {
            return Ok(EventCauseRelease::Mapped(*position));
        }
        let sequence = cause.commit_sequence();
        let prior = prior.filter(|prefix| {
            prefix.after().commit_sequence() == sequence && prefix.after() <= cause
        });
        if prior.is_some_and(|prefix| prefix.after() == cause) {
            // The prior page stopped on this denied causal event.
            self.mapped_causes.insert(cause, None);
            return Ok(EventCauseRelease::Mapped(None));
        }
        let Some(commit) = self
            .snapshot
            .read_commit(sequence)
            .map_err(map_storage_error)?
            .filter(|commit| commit.partition_hash() == partition)
        else {
            self.mapped_causes.insert(cause, None);
            return Ok(EventCauseRelease::Mapped(None));
        };
        let mut rank = prior.map_or(0, EventRankPrefixV1::next_rank);
        for event in commit.events() {
            let id = event.event_id();
            if prior.is_some_and(|prefix| id <= prefix.after()) {
                continue;
            }
            let Some(admitted) = self.observe(event)? else {
                return Ok(EventCauseRelease::VisibleLimit);
            };
            let released = admitted.then(|| EventId::new(sequence, rank));
            rank += u32::from(admitted);
            if self.hidden == self.hidden_limit {
                let prefix = EventRankPrefixV1::new(id, rank)
                    .ok_or(QueryExecutionError::BackendIntegrity)?;
                return Ok(EventCauseRelease::Paused(prefix));
            }
            if id == cause {
                self.mapped_causes.insert(cause, released);
                return Ok(EventCauseRelease::Mapped(released));
            }
            if id > cause {
                break;
            }
        }
        Err(QueryExecutionError::BackendIntegrity)
    }
}

fn observe_event_release<H: OwnedSnapshotHandle>(
    snapshot: &H,
    relationship_cache: &mut BTreeMap<RelationshipLookupCacheKey, bool>,
    policy: &PolicyScopedView,
    event: StoredDurableEventV1,
    allow_hidden_unbound: bool,
) -> Result<(EventPolicyAdmissionObservationV1, bool), QueryExecutionError> {
    let event_id = event.event_id();
    let Some(anchor) = event.policy_anchor() else {
        return EventPolicyAdmissionObservationV1::new(event, None, Vec::new(), false)
            .map(|observation| (observation, false))
            .map_err(|_| QueryExecutionError::BackendIntegrity);
    };
    let current = snapshot
        .read_entity(anchor.source())
        .map_err(map_storage_error)?;
    let Some(record) = current else {
        return EventPolicyAdmissionObservationV1::new(event, None, Vec::new(), false)
            .map(|observation| (observation, false))
            .map_err(|_| QueryExecutionError::BackendIntegrity);
    };
    let entity = anchor.source().entity_type_id();
    if !policy.protects(entity) {
        return if allow_hidden_unbound {
            EventPolicyAdmissionObservationV1::new(event, Some(record), Vec::new(), false)
                .map(|observation| (observation, false))
                .map_err(|_| QueryExecutionError::BackendIntegrity)
        } else {
            Err(QueryExecutionError::BackendIntegrity)
        };
    }
    let null_fill = policy.null_fill_for_writer(
        entity,
        record.written_by_contract(),
        record.schema_binding().bundle_hash(),
    );
    let row = record
        .project_fields_with_null_fill(&policy.event_anchor_field_ids(entity), null_fill)
        .map_err(|_| QueryExecutionError::BackendIntegrity)?;
    let candidate = EventPolicyCandidateV1::new(
        event_id,
        anchor.source().key().clone(),
        anchor.read_policy().clone(),
    );
    let mut relationships = Vec::new();
    let decision = match policy.decide_event_release(&candidate, &row, |lookup| {
        let partition = lookup.partition().clone();
        let index_prefix = lookup.index_prefix().to_vec();
        let exists =
            cached_indexed_relationship_exists(snapshot, relationship_cache, lookup.clone())
                .map_err(map_storage_error)?;
        relationships.push(
            EventPolicyRelationshipObservationV1::new(partition, index_prefix, exists)
                .map_err(|_| QueryExecutionError::BackendIntegrity)?,
        );
        Ok(exists)
    }) {
        Ok(decision) => decision,
        Err(RowDecisionErrorV1::PlanDefect) => return Err(QueryExecutionError::BackendIntegrity),
        Err(RowDecisionErrorV1::EvidenceLookup(error)) => return Err(error),
    };
    if decision.is_integrity_fault() {
        return Err(QueryExecutionError::BackendIntegrity);
    }
    let admitted = decision.is_allowed();
    EventPolicyAdmissionObservationV1::new(event, Some(record), relationships, admitted)
        .map(|observation| (observation, admitted))
        .map_err(|_| QueryExecutionError::BackendIntegrity)
}

impl<S> QueryExecutionPort for StorageQueryExecutor<S>
where
    S: OwnedSnapshotReader + Send + Sync,
{
    fn execute_query_page(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy: &PolicyScopedView,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        #[cfg(feature = "test-fixtures")]
        if riffdb_policy::defect_fixture::fire_request_defect_for_view(policy) {
            return Err(QueryExecutionError::InvalidProgram);
        }
        let snapshot = self
            .storage
            .open_authoritative_query_snapshot()
            .map_err(map_storage_error)?;
        let mut view = StorageQueryView::new(
            &snapshot,
            program,
            parameters,
            policy.token(),
            self.executor_id,
        )?;
        execute_page_in_snapshot(program, parameters, prior, &mut view, policy)
    }

    fn execute_query_group(
        &self,
        requests: &[QueryExecutionRequest<'_>],
        policy: &PolicyScopedView,
    ) -> Result<Vec<QueryOwnedSnapshot>, QueryExecutionError> {
        #[cfg(feature = "test-fixtures")]
        if riffdb_policy::defect_fixture::fire_request_defect_for_view(policy) {
            return Err(QueryExecutionError::InvalidProgram);
        }
        validate_query_execution_group(requests)?;
        let snapshot = self
            .storage
            .open_authoritative_query_snapshot()
            .map_err(map_storage_error)?;
        let mut hidden_candidates = 0;
        let mut snapshots = Vec::with_capacity(requests.len());
        let enforce_complete = policy.has_protected_entity();
        for request in requests {
            let mut view = StorageQueryView::new(
                &snapshot,
                request.program(),
                request.parameters(),
                policy.token(),
                self.executor_id,
            )?;
            view.hidden_candidates = hidden_candidates;
            view.complete_page_required = enforce_complete;
            let result = execute_page_in_snapshot(
                request.program(),
                request.parameters(),
                None,
                &mut view,
                policy,
            )?;
            if enforce_complete && result.is_bounded_progress() {
                // A contextual response cannot resume partway through hydration.
                return Err(QueryExecutionError::HiddenWorkCeiling);
            }
            hidden_candidates = view.hidden_candidates;
            snapshots.push(result);
        }
        Ok(snapshots)
    }

    fn execute_operational_query_page(
        &self,
        program: &QueryAccessProgramV1,
        aggregates: &[OperationalAggregateV1],
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy: &PolicyScopedView,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let snapshot = self
            .storage
            .open_authoritative_query_snapshot()
            .map_err(map_storage_error)?;
        let mut view = StorageQueryView::new(
            &snapshot,
            program,
            parameters,
            policy.token(),
            self.executor_id,
        )?;
        if let Some(result) = crate::streaming_covered_aggregate::try_execute(
            program, aggregates, parameters, prior, &mut view, policy,
        )? {
            return Ok(result);
        }
        execute_operational_page_in_snapshot(
            program, aggregates, parameters, prior, &mut view, policy,
        )
    }

    fn execute_vector_join(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        policy: &PolicyScopedView,
        epoch: riffdb_types::CommitSequence,
        ranked: QueryNearestPage,
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let Some((root, joins)) = program.steps().split_first() else {
            return Err(QueryExecutionError::InvalidProgram);
        };
        if program.projected_source().is_none() || joins.is_empty()
            || !matches!(root.access(), QueryAccessKind::Nearest { .. })
            || joins.iter().any(|step| !matches!(step.access(),
                QueryAccessKind::ExpansionIndex { driver_binding, .. } if driver_binding == root.binding()))
        {
            return Err(QueryExecutionError::InvalidProgram);
        }
        let snapshot = self
            .storage
            .open_authoritative_query_snapshot()
            .map_err(map_storage_error)?;
        let mut view = StorageQueryView::new(
            &snapshot,
            program,
            parameters,
            policy.token(),
            self.executor_id,
        )?;
        if view.application_head() != epoch.get() {
            let head = riffdb_types::CommitSequence::new(view.application_head())
                .ok_or(QueryExecutionError::StaleCursor)?;
            if head < epoch {
                return Err(QueryExecutionError::StaleCursor);
            }
            let partition_value = parameters
                .get(program.partition_parameter())
                .ok_or(QueryExecutionError::StaleCursor)?;
            let mut all_unchanged = true;
            for step in program.steps() {
                let entity_id = step.internal_entity_id();
                let Ok(partition_key) = step
                    .internal_partition_key_schema()
                    .encode_partition(std::slice::from_ref(partition_value))
                else {
                    all_unchanged = false;
                    break;
                };
                let partition_hash = riffdb_types::hash_partition_key(partition_key.as_bytes());
                let deps: Vec<EntityTypeId> =
                    policy.internal_relationship_entities(entity_id).collect();
                if !snapshot.partition_unchanged_in_range(
                    epoch,
                    head,
                    entity_id,
                    partition_hash,
                    &deps,
                ) {
                    all_unchanged = false;
                    break;
                }
            }
            if !all_unchanged {
                return Err(QueryExecutionError::StaleCursor);
            }
            // Every participating entity (root, joined steps, and policy
            // dependencies) is proven unchanged in `(epoch, head]`, so the
            // storage view is bit-for-bit equivalent to unified epoch `epoch`.
            view.head = epoch.get();
        }
        view.ranked = Some(ranked);
        execute_page_in_snapshot(program, parameters, None, &mut view, policy)
    }

    fn execute_provider_query_page(
        &self,
        program: &QueryAccessProgramV1,
        parameters: &QueryParameters,
        prior: Option<&QueryContinuation>,
        policy: &PolicyScopedView,
        policy_shape: ApplicationRoleHash,
        proof: &riffdb_projection::ResultSetEpochProofV1,
        batches: &[LongPatternCandidateBatch],
    ) -> Result<QueryOwnedSnapshot, QueryExecutionError> {
        let snapshot = self
            .storage
            .open_authoritative_query_snapshot()
            .map_err(map_storage_error)?;
        let mut view = StorageQueryView::new(
            &snapshot,
            program,
            parameters,
            policy.token(),
            self.executor_id,
        )?;
        execute_provider_page_in_snapshot(
            program,
            parameters,
            prior,
            &mut view,
            policy,
            policy_shape,
            proof,
            batches,
        )
    }

    fn authorize_projected_candidates(
        &self,
        entity: EntityTypeId,
        candidates: &[EntityKey],
        policy: &PolicyScopedView,
    ) -> Result<AuthorizedProjectedRowAdmissionV1, QueryExecutionError> {
        #[cfg(feature = "test-fixtures")]
        if riffdb_policy::defect_fixture::fire_request_defect_for_view(policy) {
            return Err(QueryExecutionError::InvalidProgram);
        }
        if !policy.protects(entity) {
            return policy
                .authorize_unprotected_projected_admission(entity)
                .map_err(|error| map_storage_error(map_projected_admission_error(error)));
        }
        if candidates.len() > MAX_PROJECTED_POLICY_OBSERVATIONS_V1 {
            return Err(QueryExecutionError::BoundExceeded);
        }
        let snapshot = self
            .storage
            .open_owned_snapshot()
            .map_err(map_storage_error)?;
        authorize_candidates(&snapshot, entity, candidates, policy).map_err(map_storage_error)
    }

    fn inspect_vector_evidence(
        &self,
        target: &VectorInspectionTargetV1,
        policy: &PolicyScopedView,
    ) -> Result<VectorInspectionSnapshotV1, QueryExecutionError> {
        let snapshot = self
            .storage
            .open_owned_snapshot()
            .map_err(map_storage_error)?;
        inspect_vector(&snapshot, target, policy)
    }

    fn inspect_vector_evidence_bounded(
        &self,
        target: &VectorInspectionTargetV1,
        max_candidates: usize,
        policy: &PolicyScopedView,
    ) -> Result<Vec<VectorInspectionSnapshotV1>, QueryExecutionError> {
        let snapshot = self
            .storage
            .open_owned_snapshot()
            .map_err(map_storage_error)?;
        let unprotected_cacheable = target.after().is_none()
            && matches!(
                policy.authority_for(target.entity()),
                Some(RowAuthorityV1::Unprotected(_))
            );
        let cache_probe = if unprotected_cacheable {
            let lower = VectorObservationTargetV1::new(
                target.lineage().clone(),
                target.partition().clone(),
                target.entity(),
                target.field(),
            );
            let frontier = snapshot.application_frontier().map_err(map_storage_error)?;
            let observation = snapshot
                .read_vector_observation(&lower)
                .map_err(map_storage_error)?;
            frontier.zip(observation).map(|(frontier, obs)| {
                let key = UnprotectedVectorEvidenceKey {
                    lineage: target.lineage().clone(),
                    partition: target.partition().clone(),
                    entity: target.entity(),
                    field: target.field(),
                    limit: target.limit().get(),
                    max_candidates,
                };
                let stamp = VectorObservationStamp {
                    revision: obs.revision(),
                    total_entities: obs.total_entities(),
                    source_stale_entities: obs.source_stale_entities(),
                };
                (key, frontier, stamp)
            })
        } else {
            None
        };
        if let Some((ref key, live_frontier, stamp)) = cache_probe
            && let Ok(guard) = self.vector_evidence_cache.read()
            && let Some(entry) = guard.get(key)
            && entry.stamp == stamp
        {
            let cloned: Option<Vec<VectorInspectionSnapshotV1>> = entry
                .pages
                .iter()
                .map(|page| page.clone_unprotected_with_frontier(Some(live_frontier)))
                .collect();
            if let Some(pages) = cloned {
                return Ok(pages);
            }
        }
        let page_limit = usize::from(target.limit().get());
        let max_pages = max_candidates.div_ceil(page_limit.max(1)).max(1);
        let mut after = target.after().cloned();
        let mut pages = Vec::with_capacity(max_pages.min(16));
        let mut total_candidates = 0usize;
        for _ in 0..max_pages {
            let page_target = VectorInspectionTargetV1::new(
                target.lineage().clone(),
                target.partition().clone(),
                target.entity(),
                target.field(),
                after.take(),
                target.limit(),
            );
            let page = inspect_vector(&snapshot, &page_target, policy)?;
            let exact_end = page.exact_end();
            let next = page.continuation().cloned();
            total_candidates = total_candidates.saturating_add(page.candidates().len());
            pages.push(page);
            if exact_end || total_candidates > max_candidates {
                break;
            }
            let Some(next) = next else {
                return Err(QueryExecutionError::BackendIntegrity);
            };
            after = Some(next);
        }
        if let Some((key, _live_frontier, stamp)) = cache_probe
            && let Some(cached_pages) = pages
                .iter()
                .map(VectorInspectionSnapshotV1::clone_unprotected)
                .collect::<Option<Vec<_>>>()
            && let Ok(mut guard) = self.vector_evidence_cache.write()
        {
            if guard.len() >= MAX_CACHED_UNPROTECTED_VECTOR_EVIDENCE {
                guard.clear();
            }
            guard.insert(
                key,
                UnprotectedVectorEvidenceEntry {
                    stamp,
                    pages: cached_pages,
                },
            );
        }
        Ok(pages)
    }
}

/// Coerces an unsigned integer query literal (`CanonicalValue::U64`) to
/// `CanonicalValue::I64` when the target entity key component has `i64` type
/// (F-152). Returns `None` if an `i64` key component receives a `u64` value
/// above `i64::MAX` (which can never match any stored `i64` key).
#[must_use]
pub fn coerce_point_key_component_value(
    key_schema: &riffdb_contract_ir::KeySchema,
    position: usize,
    value: CanonicalValue,
) -> Option<CanonicalValue> {
    match (
        key_schema
            .components()
            .get(position)
            .map(|component| component.value_type().tag()),
        value,
    ) {
        (Some(riffdb_contract_ir::ValueTypeTag::I64), CanonicalValue::U64(raw)) => {
            i64::try_from(raw).ok().map(CanonicalValue::I64)
        }
        (_, other) => Some(other),
    }
}

pub(crate) fn partition_set_term_has_non_native_null_placement(
    step: &QueryAccessStep,
    fields: &[String],
    term: &riffdb_query_ir::QueryRootOrderTermV1,
    direction: AccessDirection,
) -> bool {
    let Some(descriptor) = step.internal_operational_index_descriptor() else {
        return direction == AccessDirection::Reverse && term.nulls_first();
    };
    let Some(position) = fields
        .iter()
        .position(|candidate| candidate == term.field())
    else {
        return false;
    };
    let Some(component) = descriptor.component(position, term.field()) else {
        return false;
    };
    matches!(
        component.encoding(),
        riffdb_contract_ir::IndexFieldEncodingV1::Presence
    ) && term.nulls_first() != (direction == AccessDirection::Forward)
}

pub(crate) fn partition_set_stream_flags(
    step: &QueryAccessStep,
    fields: &[String],
    order: &[riffdb_query_ir::QueryRootOrderTermV1],
    direction: AccessDirection,
) -> (bool, bool) {
    let first_non_native_nulls = order.first().is_some_and(|term| {
        partition_set_term_has_non_native_null_placement(step, fields, term, direction)
    });
    let mixed = order.iter().any(|term| {
        term.direction() != direction
            || partition_set_term_has_non_native_null_placement(step, fields, term, direction)
    });
    (first_non_native_nulls, mixed)
}

pub(crate) fn decode_partition_set_marker(
    marker: &[u8],
    expected: usize,
) -> Result<Vec<CanonicalValue>, QueryExecutionError> {
    let CanonicalValue::List(values) = riffdb_types::decode_canonical_value(marker)
        .map_err(|_| QueryExecutionError::InvalidContinuation)?
    else {
        return Err(QueryExecutionError::InvalidContinuation);
    };
    (values.values().len() == expected)
        .then(|| values.values().to_vec())
        .ok_or(QueryExecutionError::InvalidContinuation)
}

pub(crate) fn inspect_vector_evidence_bounded_default<P: QueryExecutionPort + ?Sized>(
    port: &P,
    target: &VectorInspectionTargetV1,
    max_candidates: usize,
    policy: &PolicyScopedView,
) -> Result<Vec<VectorInspectionSnapshotV1>, QueryExecutionError> {
    let page_limit = usize::from(target.limit().get());
    let max_pages = max_candidates.div_ceil(page_limit.max(1)).max(1);
    let mut after = target.after().cloned();
    let mut pages = Vec::with_capacity(max_pages.min(16));
    let mut total_candidates = 0usize;
    for _ in 0..max_pages {
        let page_target = VectorInspectionTargetV1::new(
            target.lineage().clone(),
            target.partition().clone(),
            target.entity(),
            target.field(),
            after.take(),
            target.limit(),
        );
        let page = port.inspect_vector_evidence(&page_target, policy)?;
        let exact_end = page.exact_end();
        let next = page.continuation().cloned();
        total_candidates = total_candidates.saturating_add(page.candidates().len());
        pages.push(page);
        if exact_end || total_candidates > max_candidates {
            break;
        }
        let Some(next) = next else {
            return Err(QueryExecutionError::BackendIntegrity);
        };
        after = Some(next);
    }
    Ok(pages)
}

pub(crate) enum StorageQueryViewError {
    Storage(StorageError),
    HiddenWorkCeiling,
}

impl From<StorageError> for StorageQueryViewError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

pub(crate) struct StorageQueryView<'a, H> {
    ranked: Option<QueryNearestPage>,
    pub(crate) snapshot: &'a H,
    program: &'a QueryAccessProgramV1,
    pub(crate) head: u64,
    pub(crate) executor_id: u64,
    hidden_candidates: usize,
    complete_page_required: bool,
    relationship_cache: BTreeMap<RelationshipLookupCacheKey, bool>,
    prepared: Arc<PreparedStorageProgramPlans>,
    materialize_plans: BTreeMap<String, Arc<RowMaterializePlan>>,
    last_index_epoch: Option<(
        riffdb_types::IndexId,
        CanonicalValue,
        PartitionIndexTarget,
        u64,
    )>,
    point_key_values_scratch: Vec<CanonicalValue>,
}

impl<'a, H> StorageQueryView<'a, H>
where
    H: OwnedSnapshotHandle,
{
    fn new(
        snapshot: &'a H,
        program: &'a QueryAccessProgramV1,
        _parameters: &'a QueryParameters,
        _token: &riffdb_policy::ViewConstructionToken,
        executor_id: u64,
    ) -> Result<Self, QueryExecutionError> {
        let head = snapshot
            .application_frontier()
            .map_err(map_storage_error)?
            .map_or(0, riffdb_types::CommitSequence::get);
        Ok(Self {
            snapshot,
            program,
            head,
            executor_id,
            ranked: None,
            hidden_candidates: 0,
            complete_page_required: false,
            relationship_cache: BTreeMap::new(),
            prepared: prepared_storage_program_plans(program),
            materialize_plans: BTreeMap::new(),
            last_index_epoch: None,
            point_key_values_scratch: Vec::with_capacity(4),
        })
    }

    fn materialize_plan(
        &mut self,
        step: &QueryAccessStep,
    ) -> Result<Arc<RowMaterializePlan>, StorageError> {
        if let Some(plan) = self
            .prepared
            .steps
            .iter()
            .find(|candidate| {
                candidate.binding == step.binding() && candidate.entity == step.entity()
            })
            .and_then(|candidate| candidate.materialize_plan.as_ref())
        {
            return Ok((plan).clone());
        }
        if let Some(plan) = self.materialize_plans.get(step.entity()) {
            return Ok((plan).clone());
        }
        let plan = Arc::new(RowMaterializePlan::for_step(self.program, step)?);
        self.materialize_plans
            .insert(step.entity().to_owned(), plan.clone());
        Ok(plan)
    }

    pub(crate) fn covered_plan(
        &self,
        step: &QueryAccessStep,
    ) -> Result<Option<Arc<CoveredScanPlan>>, StorageError> {
        if let Some(plan) = self
            .prepared
            .steps
            .iter()
            .find(|candidate| {
                candidate.binding == step.binding() && candidate.entity == step.entity()
            })
            .and_then(|candidate| candidate.covered_plan.as_ref())
        {
            return Ok(Some((plan).clone()));
        }
        CoveredScanPlan::for_step(self.program, step).map(|plan| plan.map(Arc::new))
    }

    /// A protected read with no hidden-work allowance left cannot tell a
    /// visible row from a hidden one without exceeding the ceiling.
    fn refuse_exhausted_hidden_work(
        &self,
        step: &QueryAccessStep,
        policy: &PolicyScopedView,
    ) -> Result<(), StorageQueryViewError> {
        if policy.protects(step.internal_entity_id())
            && self.hidden_candidates >= effective_query_hidden_ceiling()
        {
            return Err(StorageQueryViewError::HiddenWorkCeiling);
        }
        Ok(())
    }

    fn point_with_plan(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        plan: &RowMaterializePlan,
        policy: &PolicyScopedView,
    ) -> Result<Option<QueryRow>, StorageQueryViewError> {
        // A protected point read with no hidden-work allowance left cannot
        // tell a hidden row from an absent one (ADR-0427 decision 7).
        self.refuse_exhausted_hidden_work(step, policy)?;
        let key_fields = match step.access() {
            QueryAccessKind::Point { key_fields }
            | QueryAccessKind::DependentPointBatch { key_fields, .. }
            | QueryAccessKind::CandidateRootHydration { key_fields, .. } => key_fields,
            _ => return Err(invariant().into()),
        };
        self.point_key_values_scratch.clear();
        let key_schema = step.internal_entity_key_schema();
        if let Some(indices) = &plan.point_key_predicate_indices
            && indices.len() == key_fields.len()
            && indices.iter().all(|&idx| {
                predicates
                    .get(idx)
                    .is_some_and(|p| p.operator() == QueryPredicateOperator::Equal)
            })
        {
            for (pos, &idx) in indices.iter().enumerate() {
                let value = predicates[idx].value();
                if matches!(value, CanonicalValue::Null) {
                    return Ok(None);
                }
                let Some(coerced) =
                    crate::coerce_point_key_component_value(key_schema, pos, value.clone())
                else {
                    return Ok(None);
                };
                self.point_key_values_scratch.push(coerced);
            }
        } else {
            for (pos, field) in key_fields.iter().enumerate() {
                let value = exact_value(predicates, field)?;
                if matches!(value, CanonicalValue::Null) {
                    return Ok(None);
                }
                let Some(coerced) = crate::coerce_point_key_component_value(key_schema, pos, value)
                else {
                    return Ok(None);
                };
                self.point_key_values_scratch.push(coerced);
            }
        }
        let key = key_schema
            .encode_entity(&self.point_key_values_scratch)
            .map_err(|_| invariant())?;
        let target = EntityTarget::new(step.internal_entity_id(), key).map_err(|_| invariant())?;
        let admitted_binding = match admit_policy_target(
            self.snapshot,
            &mut self.relationship_cache,
            policy,
            plan,
            &target,
        )? {
            PolicyTargetAdmission::Missing => return Ok(None),
            PolicyTargetAdmission::Deny => {
                self.hidden_candidates += 1;
                if self.hidden_candidates >= effective_query_hidden_ceiling() {
                    return Err(StorageQueryViewError::HiddenWorkCeiling);
                }
                return Ok(None);
            }
            PolicyTargetAdmission::Unprotected => None,
            PolicyTargetAdmission::Allow(binding) => Some(binding),
        };
        let Some(record) = self.snapshot.read_entity(&target)? else {
            // The pinned snapshot proved the row exists before admission.
            return match admitted_binding {
                Some(_) => Err(corrupt().into()),
                None => Ok(None),
            };
        };
        let null_fill = plan.resolve_admitted_null_fill(&record, admitted_binding.as_ref())?;
        plan.materialize_with_null_fill(&record, null_fill)
            .map(Some)
            .map_err(Into::into)
    }

    #[allow(clippy::too_many_arguments)]
    fn read_range_rows(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        after_inclusive: bool,
        policy: &PolicyScopedView,
        without_lookahead: bool,
    ) -> Result<(QueryScanPage, bool), StorageError> {
        if matches!(step.access(), QueryAccessKind::PrimaryKeyRange { .. }) {
            return self.read_primary_key_range_rows(
                step,
                predicates,
                limit,
                after,
                after_inclusive,
                policy,
                without_lookahead,
            );
        }
        let plan = self.materialize_plan(step)?;
        let page_limit = usize::try_from(limit).map_err(|_| limit_exceeded())?;
        let plan_ptr = Arc::as_ptr(&plan) as usize;
        let probe_hash = hash_scan_probe(plan_ptr, page_limit, predicates);
        let mut prefetched_first_page: Option<riffdb_storage_api::SnapshotIndexRangePageV1> = None;
        let unprotected_for_cache = matches!(
            policy.authority_for(step.internal_entity_id()),
            Some(RowAuthorityV1::Unprotected(_))
        ) && !policy.has_row_policy_grant();
        if unprotected_for_cache
            && !crate::has_materialized_sibling_mcp_bytes_v1()
            && after.is_none()
            && !after_inclusive
            && !plan.has_lossy_index_predicate
        {
            if self.head > 0
                && let Some(hit) = LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                    let guard = cache.try_borrow().ok()?;
                    let cached =
                        guard.find_by_probe(probe_hash, plan_ptr, page_limit, predicates)?;
                    (cached.executor_id == self.executor_id && cached.head == self.head).then(
                        || {
                            QueryScanPage::shared_verified(
                                Arc::clone(&cached.rows),
                                cached.epoch,
                                cached.scanned_rows,
                                cached.point_reads,
                                cached.continuation.clone(),
                            )
                        },
                    )?
                })
            {
                return Ok((hit, false));
            }
            let mut cached_probe = LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                let guard = cache.try_borrow().ok()?;
                guard
                    .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
                    .map(|cached| {
                        (
                            cached.request.clone(),
                            cached.entries_ptr,
                            cached.entries_len,
                            cached.head,
                            cached.epoch,
                            cached.index_id,
                            cached.partition_value.clone(),
                            cached.target.clone(),
                            Arc::clone(&cached.rows),
                            cached.scanned_rows,
                            cached.point_reads,
                            cached.continuation.clone(),
                        )
                    })
            });
            if cached_probe.is_none()
                && let Some(shared_entry) = lookup_shared_range_scan_rows_by_probe(
                    probe_hash, plan_ptr, page_limit, predicates,
                )
            {
                if self.head > 0
                    && shared_entry.executor_id == self.executor_id
                    && shared_entry.head == self.head
                    && let Some(hit) = QueryScanPage::shared_verified(
                        Arc::clone(&shared_entry.rows),
                        shared_entry.epoch,
                        shared_entry.scanned_rows,
                        shared_entry.point_reads,
                        shared_entry.continuation.clone(),
                    )
                {
                    LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                        if let Ok(mut guard) = cache.try_borrow_mut() {
                            guard.insert(shared_entry);
                        }
                    });
                    return Ok((hit, false));
                }
                cached_probe = Some((
                    shared_entry.request.clone(),
                    shared_entry.entries_ptr,
                    shared_entry.entries_len,
                    shared_entry.head,
                    shared_entry.epoch,
                    shared_entry.index_id,
                    shared_entry.partition_value.clone(),
                    shared_entry.target.clone(),
                    Arc::clone(&shared_entry.rows),
                    shared_entry.scanned_rows,
                    shared_entry.point_reads,
                    shared_entry.continuation.clone(),
                ));
                LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                    if let Ok(mut guard) = cache.try_borrow_mut() {
                        guard.insert(shared_entry);
                    }
                });
            }
            if let Some((
                cached_req,
                expected_ptr,
                expected_len,
                cached_head,
                cached_epoch,
                cached_index_id,
                cached_partition_val,
                cached_target,
                cached_rows,
                cached_scanned,
                cached_point_reads,
                cached_cont,
            )) = cached_probe
            {
                let page = self.snapshot.scan_snapshot_index_range(cached_req)?;
                if cached_head == self.head
                    && !page.entries().is_empty()
                    && page.entries().as_ptr() as usize == expected_ptr
                    && page.entries().len() == expected_len
                    && let Some(hit) = QueryScanPage::shared_verified(
                        cached_rows,
                        cached_epoch,
                        cached_scanned,
                        cached_point_reads,
                        cached_cont,
                    )
                {
                    self.last_index_epoch = Some((
                        cached_index_id,
                        cached_partition_val,
                        cached_target,
                        cached_epoch,
                    ));
                    return Ok((hit, false));
                }
                prefetched_first_page = Some(page);
            }
        }
        let direction = access_direction(step)?;
        let schema = step.internal_index_key_schema().ok_or_else(invariant)?;
        let schedule =
            crate::bound_index_range_schedule_v1(step, predicates).map_err(|_| invariant())?;
        let partition_value = partition_value_at(
            self.program,
            step,
            predicates,
            plan.partition_predicate_index,
        )?;
        let index_id = step.internal_index_id().ok_or_else(invariant)?;
        let expected_index_binding =
            expected_index_schema_binding_v1(self.program, step, index_id)?;
        let index_lineage_rule =
            lookup_index_lineage_rule_v1(self.program, step.internal_entity_id(), index_id);
        let (target, epoch) = if let Some((cached_idx, cached_val, cached_target, cached_epoch)) =
            &self.last_index_epoch
            && *cached_idx == index_id
            && cached_val == partition_value
        {
            (cached_target.clone(), *cached_epoch)
        } else {
            let coerced_partition = coerce_point_key_component_value(
                step.internal_partition_key_schema(),
                0,
                partition_value.clone(),
            )
            .ok_or_else(invariant)?;
            let partition = step
                .internal_partition_key_schema()
                .encode_partition(std::slice::from_ref(&coerced_partition))
                .map_err(|_| invariant())?;
            let target = PartitionIndexTarget::new(partition, index_id);
            let epoch = self.snapshot.index_epoch(&target)?;
            self.last_index_epoch =
                Some((index_id, partition_value.clone(), target.clone(), epoch));
            (target, epoch)
        };
        let fetch_limit = page_limit.saturating_add(1);
        let byte_budget = crate::step_page_byte_budget_v1(step);
        let mut page_bytes = 0usize;
        let mut effective_page_limit = page_limit;
        let scan_ceiling = usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| limit_exceeded())?;
        let protected = policy.protects(step.internal_entity_id());
        let can_cache_single_page = unprotected_for_cache
            && !crate::has_materialized_sibling_mcp_bytes_v1()
            && schedule.ranges().len() == 1
            && after.is_none()
            && !after_inclusive
            && !plan.has_lossy_index_predicate;
        let mut single_page_pin: Option<(
            SnapshotIndexRangeRequestV1,
            riffdb_storage_api::SnapshotIndexRangePageV1,
            usize,
            usize,
        )> = None;
        let mut rows = Vec::<QueryRow>::new();
        let mut last_page_key: Option<Vec<u8>> = None;
        let mut hidden_progress = None;
        // ADR-0427 Amendment 3: a re-evaluated page ends at its last kept row.
        let mut stopped_at_limit = false;
        let mut last_hidden_before_rows = None;
        let mut physical = 0usize;
        let mut eligible = 0usize;
        let mut pages_fetched = 0usize;

        let mut all_predicates_verified = !plan.has_lossy_index_predicate;
        'ranges: for range in schedule.ranges() {
            let Some(window) = range.resume_window(direction, after, after_inclusive) else {
                continue;
            };
            // `resume_window` has already folded the public cursor into this
            // range. Storage pagination starts at that exact window boundary;
            // only lower pages minted below become `after` values.
            let mut lower_after = None;
            loop {
                let remaining = if protected {
                    scan_ceiling
                        .saturating_sub(eligible)
                        .min(scan_ceiling.saturating_sub(self.hidden_candidates))
                } else {
                    scan_ceiling.saturating_sub(physical)
                };
                if remaining == 0 {
                    return Err(limit_exceeded());
                }
                let request_limit = u16::try_from(
                    remaining
                        .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES)
                        .min(fetch_limit.saturating_sub(rows.len()).max(1)),
                )
                .ok()
                .and_then(StorageScanLimit::new)
                .ok_or_else(limit_exceeded)?;
                let request = SnapshotIndexRangeRequestV1::new(
                    window.start_inclusive().to_vec(),
                    !window.skip_start_equal(),
                    window.end_exclusive().to_vec(),
                    window.include_end_equal(),
                    storage_direction(direction),
                    lower_after.take(),
                    request_limit,
                )
                .map_err(|_| invariant())?;
                let page = match prefetched_first_page.take() {
                    Some(prefetched) => prefetched,
                    None => self.snapshot.scan_snapshot_index_range(request.clone())?,
                };
                pages_fetched = pages_fetched.saturating_add(1);
                if pages_fetched > 1 {
                    single_page_pin = None;
                } else if can_cache_single_page && !page.entries().is_empty() {
                    let entries_ptr = page.entries().as_ptr() as usize;
                    let entries_len = page.entries().len();
                    if let Some(hit) = LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                        let guard = cache.try_borrow().ok()?;
                        guard
                            .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
                            .filter(|cached| {
                                cached.entries_ptr == entries_ptr
                                    && cached.entries_len == entries_len
                                    && cached.head == self.head
                                    && cached.epoch == epoch
                                    && &cached.partition_key == target.partition_key()
                            })
                            .and_then(|cached| {
                                QueryScanPage::shared_verified(
                                    Arc::clone(&cached.rows),
                                    epoch,
                                    cached.scanned_rows,
                                    cached.point_reads,
                                    cached.continuation.clone(),
                                )
                            })
                    }) {
                        return Ok((hit, false));
                    }
                    if let Some(shared_entry) = lookup_shared_range_scan_rows(
                        probe_hash,
                        entries_ptr,
                        entries_len,
                        plan_ptr,
                        self.head,
                        epoch,
                        page_limit,
                        target.partition_key(),
                        predicates,
                    ) && let Some(hit) = QueryScanPage::shared_verified(
                        Arc::clone(&shared_entry.rows),
                        epoch,
                        shared_entry.scanned_rows,
                        shared_entry.point_reads,
                        shared_entry.continuation.clone(),
                    ) {
                        LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                            if let Ok(mut guard) = cache.try_borrow_mut() {
                                guard.insert(shared_entry);
                            }
                        });
                        return Ok((hit, false));
                    }
                    single_page_pin = Some((request, page.clone(), entries_ptr, entries_len));
                }
                if rows.capacity() == 0 {
                    rows.reserve(page.entries().len().min(fetch_limit).min(scan_ceiling));
                }
                physical = physical
                    .checked_add(page.entries().len())
                    .ok_or_else(limit_exceeded)?;
                for charged in page.entries() {
                    let entry = charged.value();
                    if entry.partition_key() != target.partition_key() {
                        continue;
                    }
                    let _ = validate_index_entry_binding_v1(
                        entry,
                        self.program.contract().lineage(),
                        step.internal_entity_id(),
                        index_id,
                        expected_index_binding.as_ref(),
                        index_lineage_rule,
                        false,
                    )?;
                    let entity_key = schema
                        .decode_index_entity_key(entry.key())
                        .map_err(|_| corrupt())?;
                    let entity_target = EntityTarget::new(step.internal_entity_id(), entity_key)
                        .map_err(|_| corrupt())?;
                    let admitted_binding = match admit_policy_target(
                        self.snapshot,
                        &mut self.relationship_cache,
                        policy,
                        &plan,
                        &entity_target,
                    )? {
                        // An index entry naming no row is corruption, never a hidden row.
                        PolicyTargetAdmission::Missing => return Err(corrupt()),
                        PolicyTargetAdmission::Deny => {
                            self.hidden_candidates += 1;
                            if self.hidden_candidates >= effective_query_hidden_ceiling() {
                                hidden_progress = Some(entry.key().as_bytes().to_vec());
                                break 'ranges;
                            }
                            if rows.is_empty() {
                                last_hidden_before_rows = Some(entry.key().as_bytes().to_vec());
                            }
                            continue;
                        }
                        PolicyTargetAdmission::Unprotected => None,
                        PolicyTargetAdmission::Allow(binding) => Some(binding),
                    };
                    let fetched = self
                        .snapshot
                        .read_entity(&entity_target)?
                        .ok_or_else(corrupt)?;
                    let null_fill =
                        plan.resolve_admitted_null_fill(&fetched, admitted_binding.as_ref())?;
                    eligible = eligible.checked_add(1).ok_or_else(limit_exceeded)?;
                    let row = plan.materialize_with_null_fill(&fetched, null_fill)?;
                    let row_verified = !plan.has_lossy_index_predicate
                        && row.entity() == step.entity()
                        && crate::predicates_match_at_positions(
                            &row,
                            predicates,
                            plan.predicate_positions.as_deref(),
                        ) == Ok(true);
                    if !row_verified {
                        all_predicates_verified = false;
                    }
                    if let Some(budget) = byte_budget {
                        let row_bytes = crate::estimated_query_row_result_bytes_v1(step, &row);
                        if !rows.is_empty()
                            && rows.len() < effective_page_limit
                            && page_bytes.saturating_add(row_bytes) > budget
                        {
                            effective_page_limit = rows.len();
                        }
                        page_bytes = page_bytes.saturating_add(row_bytes);
                    }
                    if without_lookahead && rows.len() >= effective_page_limit {
                        stopped_at_limit = true;
                        break 'ranges;
                    }
                    rows.push(row);
                    if rows.len() <= effective_page_limit {
                        last_page_key = Some(entry.key().as_bytes().to_vec());
                    }
                    // End at the last kept row: hidden candidates after it
                    // belong to the next page's count.
                    if without_lookahead && rows.len() >= effective_page_limit {
                        stopped_at_limit = true;
                        break 'ranges;
                    }
                    if rows.len() > effective_page_limit {
                        break 'ranges;
                    }
                }
                let Some(next) = page.next_after() else {
                    break;
                };
                lower_after = Some(next.as_bytes().to_vec());
            }
        }
        let has_more = rows.len() > effective_page_limit;
        if has_more {
            rows.truncate(effective_page_limit);
        }
        if effective_page_limit < page_limit {
            single_page_pin = None;
        }
        let scanned_rows = u64::try_from(eligible).map_err(|_| limit_exceeded())?;
        if let Some(continuation) = hidden_progress {
            let mut page = QueryScanPage::bounded_progress(rows, epoch, scanned_rows, continuation)
                .ok_or_else(invariant)?;
            page.predicates_verified = all_predicates_verified;
            return Ok((page, false));
        }
        if stopped_at_limit {
            // Resume at the first row not kept: after the last kept row, or
            // after the hidden candidates before it when none is kept.
            let resume = if rows.is_empty() {
                last_hidden_before_rows
            } else {
                last_page_key
            };
            let Some(resume) = resume else {
                let mut page = QueryScanPage::policy_exact_end(rows, epoch, scanned_rows)
                    .ok_or_else(invariant)?;
                page.predicates_verified = all_predicates_verified;
                return Ok((page, true));
            };
            let mut page = QueryScanPage::bounded_progress(rows, epoch, scanned_rows, resume)
                .ok_or_else(invariant)?;
            page.predicates_verified = all_predicates_verified;
            return Ok((page, false));
        }
        let continuation = if has_more { last_page_key } else { None };
        if all_predicates_verified
            && let Some((request, page_pin, entries_ptr, entries_len)) = single_page_pin
        {
            let reported_scanned = if continuation.is_some() {
                scanned_rows.max(1)
            } else {
                scanned_rows
            };
            let point_reads = rows.len() as u64;
            let shared_rows: Arc<[QueryRow]> = rows.into();
            let scan_page = QueryScanPage::shared_verified(
                Arc::clone(&shared_rows),
                epoch,
                reported_scanned,
                point_reads,
                continuation.clone(),
            )
            .ok_or_else(invariant)?;
            let entry = CachedRangeScanRows {
                _page_pin: page_pin,
                _plan_pin: Arc::clone(&plan),
                executor_id: self.executor_id,
                probe_hash,
                request,
                index_id,
                partition_value: partition_value.clone(),
                target: target.clone(),
                entries_ptr,
                entries_len,
                plan_ptr,
                head: self.head,
                epoch,
                page_limit,
                partition_key: target.partition_key().clone(),
                predicates: predicates.to_vec(),
                rows: shared_rows,
                scanned_rows: reported_scanned,
                point_reads,
                continuation,
            };
            insert_shared_range_scan_rows(entry.clone());
            LOCAL_RANGE_SCAN_ROWS_CACHE.with(|cache| {
                if let Ok(mut guard) = cache.try_borrow_mut() {
                    guard.insert(entry);
                }
            });
            return Ok((scan_page, false));
        }
        let mut scan_page = match continuation {
            Some(continuation) => {
                QueryScanPage::continued(rows, epoch, scanned_rows.max(1), continuation)
                    .ok_or_else(invariant)?
            }
            None => {
                QueryScanPage::policy_exact_end(rows, epoch, scanned_rows).ok_or_else(invariant)?
            }
        };
        scan_page.predicates_verified = all_predicates_verified;
        Ok((scan_page, false))
    }

    #[allow(clippy::too_many_arguments)]
    fn read_primary_key_range_rows(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        after_inclusive: bool,
        policy: &PolicyScopedView,
        without_lookahead: bool,
    ) -> Result<(QueryScanPage, bool), StorageError> {
        let plan = self.materialize_plan(step)?;
        let page_limit = usize::try_from(limit).map_err(|_| limit_exceeded())?;
        let direction = access_direction(step)?;
        let schedule = crate::bound_primary_key_range_schedule_v1(step, predicates)
            .map_err(|_| invariant())?;
        let partition_value = partition_value_at(
            self.program,
            step,
            predicates,
            plan.partition_predicate_index,
        )?;
        let coerced_partition = coerce_point_key_component_value(
            step.internal_partition_key_schema(),
            0,
            partition_value.clone(),
        )
        .ok_or_else(invariant)?;
        let _expected_partition = step
            .internal_partition_key_schema()
            .encode_partition(std::slice::from_ref(&coerced_partition))
            .map_err(|_| invariant())?;
        let epoch = self.head;
        let fetch_limit = page_limit.saturating_add(1);
        let byte_budget = crate::step_page_byte_budget_v1(step);
        let mut page_bytes = 0usize;
        let mut effective_page_limit = page_limit;
        let scan_ceiling = usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| limit_exceeded())?;
        let protected = policy.protects(step.internal_entity_id());
        let mut rows = Vec::<QueryRow>::new();
        let mut last_page_key: Option<Vec<u8>> = None;
        let mut hidden_progress = None;
        let mut stopped_at_limit = false;
        let mut last_hidden_before_rows = None;
        let mut physical = 0usize;
        let mut eligible = 0usize;

        'ranges: for range in schedule.ranges() {
            let Some(window) = range.resume_window(direction, after, after_inclusive) else {
                continue;
            };
            let mut lower_after = None;
            loop {
                let remaining = if protected {
                    scan_ceiling
                        .saturating_sub(physical)
                        .min(scan_ceiling.saturating_sub(self.hidden_candidates))
                } else {
                    scan_ceiling.saturating_sub(physical)
                };
                if remaining == 0 {
                    return Err(limit_exceeded());
                }
                let request_limit = u16::try_from(
                    remaining
                        .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES)
                        .min(fetch_limit.saturating_sub(rows.len()).max(1)),
                )
                .ok()
                .and_then(StorageScanLimit::new)
                .ok_or_else(limit_exceeded)?;
                let request = SnapshotIndexRangeRequestV1::new(
                    window.start_inclusive().to_vec(),
                    !window.skip_start_equal(),
                    window.end_exclusive().to_vec(),
                    window.include_end_equal(),
                    storage_direction(direction),
                    lower_after.take(),
                    request_limit,
                )
                .map_err(|_| invariant())?;
                let page = self.snapshot.scan_snapshot_entity_range(request)?;
                if rows.capacity() == 0 {
                    rows.reserve(page.entries().len().min(fetch_limit).min(scan_ceiling));
                }
                for charged in page.entries() {
                    physical = physical.checked_add(1).ok_or_else(limit_exceeded)?;
                    if physical > scan_ceiling {
                        return Err(limit_exceeded());
                    }
                    let record = charged.value();
                    if record.target().entity_type_id() != step.internal_entity_id() {
                        return Err(corrupt());
                    }
                    let admitted_binding = if protected {
                        match admit_policy_target(
                            self.snapshot,
                            &mut self.relationship_cache,
                            policy,
                            &plan,
                            record.target(),
                        )? {
                            PolicyTargetAdmission::Missing => return Err(corrupt()),
                            PolicyTargetAdmission::Deny => {
                                self.hidden_candidates += 1;
                                if self.hidden_candidates >= effective_query_hidden_ceiling() {
                                    hidden_progress =
                                        Some(record.target().key().as_bytes().to_vec());
                                    break 'ranges;
                                }
                                if rows.is_empty() {
                                    last_hidden_before_rows =
                                        Some(record.target().key().as_bytes().to_vec());
                                }
                                continue;
                            }
                            PolicyTargetAdmission::Unprotected => None,
                            PolicyTargetAdmission::Allow(binding) => Some(binding),
                        }
                    } else {
                        None
                    };
                    let null_fill =
                        plan.resolve_admitted_null_fill(record, admitted_binding.as_ref())?;
                    let row = plan.materialize_with_null_fill(record, null_fill)?;
                    let matches = row.entity() == step.entity()
                        && crate::predicates_match_at_positions(
                            &row,
                            predicates,
                            plan.predicate_positions.as_deref(),
                        ) == Ok(true);
                    if !matches {
                        continue;
                    }
                    eligible = eligible.checked_add(1).ok_or_else(limit_exceeded)?;
                    if let Some(budget) = byte_budget {
                        let row_bytes = crate::estimated_query_row_result_bytes_v1(step, &row);
                        if !rows.is_empty()
                            && rows.len() < effective_page_limit
                            && page_bytes.saturating_add(row_bytes) > budget
                        {
                            effective_page_limit = rows.len();
                        }
                        page_bytes = page_bytes.saturating_add(row_bytes);
                    }
                    if without_lookahead && rows.len() >= effective_page_limit {
                        stopped_at_limit = true;
                        break 'ranges;
                    }
                    rows.push(row);
                    if rows.len() <= effective_page_limit {
                        last_page_key = Some(record.target().key().as_bytes().to_vec());
                    }
                    if without_lookahead && rows.len() >= effective_page_limit {
                        stopped_at_limit = true;
                        break 'ranges;
                    }
                    if rows.len() > effective_page_limit {
                        break 'ranges;
                    }
                }
                let Some(next) = page.next_after() else {
                    break;
                };
                lower_after = Some(next.as_bytes().to_vec());
            }
        }
        let has_more = rows.len() > effective_page_limit;
        if has_more {
            rows.truncate(effective_page_limit);
        }
        let scanned_rows = u64::try_from(eligible).map_err(|_| limit_exceeded())?;
        if let Some(continuation) = hidden_progress {
            let mut page = QueryScanPage::bounded_progress(rows, epoch, scanned_rows, continuation)
                .ok_or_else(invariant)?;
            page.point_reads = 0;
            page.predicates_verified = true;
            return Ok((page, false));
        }
        if stopped_at_limit {
            let resume = if rows.is_empty() {
                last_hidden_before_rows
            } else {
                last_page_key
            };
            let Some(resume) = resume else {
                let mut page = QueryScanPage::policy_exact_end(rows, epoch, scanned_rows)
                    .ok_or_else(invariant)?;
                page.point_reads = 0;
                page.predicates_verified = true;
                return Ok((page, true));
            };
            let mut page = QueryScanPage::bounded_progress(rows, epoch, scanned_rows, resume)
                .ok_or_else(invariant)?;
            page.point_reads = 0;
            page.predicates_verified = true;
            return Ok((page, false));
        }
        let continuation = if has_more { last_page_key } else { None };
        let mut scan_page = match continuation {
            Some(continuation) => {
                QueryScanPage::continued(rows, epoch, scanned_rows.max(1), continuation)
                    .ok_or_else(invariant)?
            }
            None => {
                QueryScanPage::policy_exact_end(rows, epoch, scanned_rows).ok_or_else(invariant)?
            }
        };
        scan_page.point_reads = 0;
        scan_page.predicates_verified = true;
        Ok((scan_page, false))
    }

    fn read_covered_rows(
        &self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        policy: &PolicyScopedView,
    ) -> Result<Option<CoveredResultBatch>, StorageError> {
        let Some(layout) = step.covered_result_layout() else {
            return Ok(None);
        };
        if !matches!(
            policy.authority_for(step.internal_entity_id()),
            Some(RowAuthorityV1::Unprotected(_))
        ) || policy.has_row_policy_grant()
        {
            return Err(invariant());
        }
        let direction = access_direction(step)?;
        let schema = step.internal_index_key_schema().ok_or_else(invariant)?;
        let schedule =
            crate::bound_index_range_schedule_v1(step, predicates).map_err(|_| invariant())?;
        let covered_plan = self.covered_plan(step)?.ok_or_else(invariant)?;
        let partition_value = partition_value_at(
            self.program,
            step,
            predicates,
            covered_plan.partition_predicate_index,
        )?;
        let coerced_partition = coerce_point_key_component_value(
            step.internal_partition_key_schema(),
            0,
            partition_value.clone(),
        )
        .ok_or_else(invariant)?;
        let partition = step
            .internal_partition_key_schema()
            .encode_partition(std::slice::from_ref(&coerced_partition))
            .map_err(|_| invariant())?;
        let index_id = step.internal_index_id().ok_or_else(invariant)?;
        let expected_index_binding =
            expected_index_schema_binding_v1(self.program, step, index_id)?;
        let index_lineage_rule =
            lookup_index_lineage_rule_v1(self.program, step.internal_entity_id(), index_id);
        let target = PartitionIndexTarget::new(partition, index_id);
        let epoch = self.snapshot.index_epoch(&target)?;
        let page_limit = usize::try_from(limit).map_err(|_| limit_exceeded())?;
        let fetch_limit = page_limit.saturating_add(1);
        let byte_budget = crate::step_page_byte_budget_v1(step);
        let mut page_bytes = 0usize;
        let mut effective_page_limit = page_limit;
        let scan_ceiling = usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| limit_exceeded())?;
        let expected_cover_ids = &covered_plan.expected_cover_ids;
        let needs_entity_key = covered_plan.needs_entity_key;
        let cover_positions = &covered_plan.cover_positions;
        let predicate_positions = covered_plan.predicate_positions.as_deref();
        let expected_binding_bytes = covered_plan.expected_binding_bytes.as_deref();
        let mut rows = Vec::<Vec<CanonicalValue>>::with_capacity(fetch_limit.min(scan_ceiling));
        let mut last_page_key = Vec::<u8>::new();
        let mut has_last_page_key = false;
        let mut physical = 0usize;
        let mut eligible = 0usize;
        'ranges: for range in schedule.ranges() {
            let Some(window) = range.resume_window(direction, after, false) else {
                continue;
            };
            // The resumed window owns the public continuation adjustment.
            // Reusing that cursor as a storage-page continuation would reject
            // a later disjoint range whose lower bound sorts after it.
            let mut lower_after = None;
            loop {
                let remaining = scan_ceiling.saturating_sub(physical);
                if remaining == 0 {
                    return Err(limit_exceeded());
                }
                let request_limit = u16::try_from(
                    remaining
                        .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES)
                        .min(fetch_limit.saturating_sub(rows.len()).max(1)),
                )
                .ok()
                .and_then(StorageScanLimit::new)
                .ok_or_else(limit_exceeded)?;
                let request = SnapshotIndexRangeRequestV1::new(
                    window.start_inclusive().to_vec(),
                    !window.skip_start_equal(),
                    window.end_exclusive().to_vec(),
                    window.include_end_equal(),
                    storage_direction(direction),
                    lower_after.take(),
                    request_limit,
                )
                .map_err(|_| invariant())?;

                if let Some(expected_binding_bytes) = expected_binding_bytes {
                    let rows_before = rows.len();
                    let physical_before = physical;
                    let eligible_before = eligible;
                    let page_bytes_before = page_bytes;
                    let effective_before = effective_page_limit;
                    let last_key_before = has_last_page_key.then(|| last_page_key.clone());
                    let mut last_visited_key = Vec::<u8>::new();
                    let mut stream_stopped_full = false;
                    let expected_part_bytes = target.partition_key().as_bytes();
                    let field_count = layout.fields().len();
                    let retain_index = &covered_plan.all_retain_index_components;
                    let cover_to_layout = &covered_plan.all_cover_field_to_layout_pos;
                    let index_to_layout = &covered_plan.all_index_field_to_layout_pos;
                    let entity_to_layout = &covered_plan.all_entity_field_to_layout_pos;
                    let mut index_values_buf = Vec::<CanonicalValue>::new();
                    let mut entity_values_buf = Vec::<CanonicalValue>::new();

                    let streamed = self.snapshot.stream_snapshot_index_range_raw(
                        &request,
                        &mut |physical_key, encoded| {
                            use riffdb_storage_api::BorrowedIndexScanControlV1 as Ctrl;
                            let Some(borrowed) =
                                riffdb_storage_api::proto_codec::inspect_compact_index_entry_v2(
                                    encoded,
                                )
                                .map_err(|_| corrupt())?
                            else {
                                return Ok(Ctrl::Fallback);
                            };
                            if borrowed.index_entry_key != physical_key {
                                return Err(corrupt());
                            }
                            if borrowed.index_schema_binding_bytes != expected_binding_bytes {
                                return Ok(Ctrl::Fallback);
                            }
                            physical = physical.checked_add(1).ok_or_else(limit_exceeded)?;
                            last_visited_key.clear();
                            last_visited_key.extend_from_slice(physical_key);
                            if borrowed.partition_key != expected_part_bytes {
                                return Ok(Ctrl::Continue);
                            }
                            eligible = eligible.checked_add(1).ok_or_else(limit_exceeded)?;
                            schema
                                .decode_index_bytes_selective_into(
                                    physical_key,
                                    retain_index,
                                    needs_entity_key,
                                    &mut index_values_buf,
                                    &mut entity_values_buf,
                                )
                                .map_err(|_| corrupt())?;
                            let mut values = vec![CanonicalValue::Null; field_count];
                            for &(idx_pos, layout_pos) in index_to_layout {
                                let slot = index_values_buf.get_mut(idx_pos).ok_or_else(corrupt)?;
                                values[layout_pos] = std::mem::replace(slot, CanonicalValue::Null);
                            }
                            if needs_entity_key {
                                for &(ent_pos, layout_pos) in entity_to_layout {
                                    let slot =
                                        entity_values_buf.get_mut(ent_pos).ok_or_else(corrupt)?;
                                    values[layout_pos] =
                                        std::mem::replace(slot, CanonicalValue::Null);
                                }
                            }
                            let mut cover_idx = 0usize;
                            let visit_result = riffdb_types::visit_canonical_record_fields_v1(
                                borrowed.canonical_covered_values,
                                |field_id, borrowed_val| -> Result<(), StorageError> {
                                    if expected_cover_ids.get(cover_idx) != Some(&field_id) {
                                        return Err(invariant());
                                    }
                                    if let Some(layout_pos) = cover_to_layout[cover_idx] {
                                        values[layout_pos] =
                                            borrowed_val.into_owned().map_err(|_| corrupt())?;
                                    }
                                    cover_idx += 1;
                                    Ok(())
                                },
                            );
                            match visit_result {
                                Ok(()) => {}
                                Err(Ok(_)) => return Err(corrupt()),
                                Err(Err(err)) => return Err(err),
                            }
                            if cover_idx != expected_cover_ids.len() {
                                return Err(invariant());
                            }
                            let matches = covered_row_matches_predicates_at_positions_v1(
                                layout,
                                &values,
                                predicates,
                                predicate_positions,
                            )
                            .map_err(|_| invariant())?;
                            if !matches {
                                return Ok(Ctrl::Continue);
                            }
                            if let Some(budget) = byte_budget {
                                let row_bytes =
                                    crate::estimated_covered_row_result_bytes_v1(step, &values);
                                if !rows.is_empty()
                                    && rows.len() < effective_page_limit
                                    && page_bytes.saturating_add(row_bytes) > budget
                                {
                                    effective_page_limit = rows.len();
                                }
                                page_bytes = page_bytes.saturating_add(row_bytes);
                            }
                            rows.push(values);
                            if rows.len() <= effective_page_limit {
                                last_page_key.clear();
                                last_page_key.extend_from_slice(physical_key);
                                has_last_page_key = true;
                            }
                            if rows.len() > effective_page_limit {
                                stream_stopped_full = true;
                                return Ok(Ctrl::Stop);
                            }
                            Ok(Ctrl::Continue)
                        },
                    )?;
                    if let Some(has_more_in_range) = streamed {
                        if stream_stopped_full {
                            break 'ranges;
                        }
                        if !has_more_in_range || last_visited_key.is_empty() {
                            break;
                        }
                        lower_after = Some(last_visited_key);
                        continue;
                    }
                    // Fallback requested: roll back partial state for this page.
                    rows.truncate(rows_before);
                    physical = physical_before;
                    eligible = eligible_before;
                    page_bytes = page_bytes_before;
                    effective_page_limit = effective_before;
                    match last_key_before {
                        Some(prev) => {
                            last_page_key = prev;
                            has_last_page_key = true;
                        }
                        None => {
                            last_page_key.clear();
                            has_last_page_key = false;
                        }
                    }
                }

                let page = self.snapshot.scan_snapshot_index_range(request)?;
                physical = physical
                    .checked_add(page.entries().len())
                    .ok_or_else(limit_exceeded)?;
                for charged in page.entries() {
                    let entry = charged.value();
                    if entry.partition_key() != target.partition_key() {
                        continue;
                    }
                    eligible = eligible.checked_add(1).ok_or_else(limit_exceeded)?;
                    let exact_cover = validate_index_entry_binding_v1(
                        entry,
                        self.program.contract().lineage(),
                        step.internal_entity_id(),
                        index_id,
                        expected_index_binding.as_ref(),
                        index_lineage_rule,
                        true,
                    )?;
                    let covered = entry.covered_values().fields();
                    validate_covered_fields_v1(covered, expected_cover_ids, exact_cover)?;
                    let decoded = schema.decode_index(entry.key()).map_err(|_| corrupt())?;
                    let entity_values = if needs_entity_key {
                        step.internal_entity_key_schema()
                            .decode_entity(decoded.entity_key())
                            .map_err(|_| corrupt())?
                    } else {
                        Vec::new()
                    };
                    let values = layout
                        .fields()
                        .iter()
                        .zip(cover_positions)
                        .map(|(field, position)| match field.internal_source() {
                            CoveredResultSourceV1::IndexKey(index) => decoded
                                .values()
                                .get(usize::from(index))
                                .cloned()
                                .ok_or_else(corrupt),
                            CoveredResultSourceV1::EntityKey(index) => entity_values
                                .get(usize::from(index))
                                .cloned()
                                .ok_or_else(corrupt),
                            CoveredResultSourceV1::Cover => extract_covered_field_v1(
                                covered,
                                *position,
                                field.internal_field_id(),
                                exact_cover,
                            ),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    let matches = covered_row_matches_predicates_at_positions_v1(
                        layout,
                        &values,
                        predicates,
                        predicate_positions,
                    )
                    .map_err(|_| invariant())?;
                    if !matches {
                        continue;
                    }
                    if let Some(budget) = byte_budget {
                        let row_bytes = crate::estimated_covered_row_result_bytes_v1(step, &values);
                        if !rows.is_empty()
                            && rows.len() < effective_page_limit
                            && page_bytes.saturating_add(row_bytes) > budget
                        {
                            effective_page_limit = rows.len();
                        }
                        page_bytes = page_bytes.saturating_add(row_bytes);
                    }
                    rows.push(values);
                    if rows.len() <= effective_page_limit {
                        last_page_key.clear();
                        last_page_key.extend_from_slice(entry.key().as_bytes());
                        has_last_page_key = true;
                    }
                    if rows.len() > effective_page_limit {
                        break 'ranges;
                    }
                }
                let Some(next) = page.next_after() else {
                    break;
                };
                lower_after = Some(next.as_bytes().to_vec());
            }
        }
        let has_more = rows.len() > effective_page_limit;
        if has_more {
            rows.truncate(effective_page_limit);
        }
        let continuation = (has_more && has_last_page_key).then_some(last_page_key);
        CoveredResultBatch::checked(
            layout.clone(),
            rows,
            epoch,
            u64::try_from(eligible).map_err(|_| limit_exceeded())?,
            0,
            continuation,
        )
        .map(Some)
        .ok_or_else(invariant)
    }

    fn read_covered_scan_page(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        policy: &PolicyScopedView,
    ) -> Result<Option<QueryScanPage>, StorageError> {
        let Some(layout) = step.covered_result_layout() else {
            return Ok(None);
        };
        if !matches!(
            policy.authority_for(step.internal_entity_id()),
            Some(RowAuthorityV1::Unprotected(_))
        ) || policy.has_row_policy_grant()
        {
            return Err(invariant());
        }
        let covered_plan = self.covered_plan(step)?.ok_or_else(invariant)?;
        if !covered_plan.rows_valid {
            return Err(invariant());
        }
        let page_limit = usize::try_from(limit).map_err(|_| limit_exceeded())?;
        let plan_ptr = Arc::as_ptr(&covered_plan) as usize;
        let probe_hash = hash_scan_probe(plan_ptr, page_limit, predicates);
        let has_lossy_predicate = covered_plan.has_lossy_index_predicate;
        let mut prefetched_first_page: Option<riffdb_storage_api::SnapshotIndexRangePageV1> = None;
        if after.is_none()
            && !has_lossy_predicate
            && !crate::has_materialized_sibling_mcp_bytes_v1()
        {
            if self.head > 0
                && let Some(hit) = LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                    let guard = cache.try_borrow().ok()?;
                    let cached =
                        guard.find_by_probe(probe_hash, plan_ptr, page_limit, predicates)?;
                    if cached.executor_id != self.executor_id {
                        return None;
                    }
                    let same_partition_epoch = cached.head == self.head
                        || (cached.epoch > 0
                            && self.snapshot.index_epoch(&cached.target).ok()
                                == Some(cached.epoch));
                    same_partition_epoch.then(|| {
                        QueryScanPage::shared_verified(
                            Arc::clone(&cached.rows),
                            cached.epoch,
                            cached.scanned_rows,
                            0,
                            cached.continuation.clone(),
                        )
                    })?
                })
            {
                return Ok(Some(hit));
            }
            let mut cached_probe = LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                let guard = cache.try_borrow().ok()?;
                guard
                    .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
                    .map(|cached| {
                        (
                            cached.request.clone(),
                            cached.entries_ptr,
                            cached.entries_len,
                            cached.head,
                            cached.epoch,
                            cached.index_id,
                            cached.partition_value.clone(),
                            cached.target.clone(),
                            Arc::clone(&cached.rows),
                            cached.scanned_rows,
                            cached.continuation.clone(),
                        )
                    })
            });
            if cached_probe.is_none()
                && let Some(shared_entry) = lookup_shared_covered_scan_rows_by_probe(
                    probe_hash, plan_ptr, page_limit, predicates,
                )
            {
                let same_partition_epoch = self.head > 0
                    && shared_entry.executor_id == self.executor_id
                    && (shared_entry.head == self.head
                        || (shared_entry.epoch > 0
                            && self.snapshot.index_epoch(&shared_entry.target).ok()
                                == Some(shared_entry.epoch)));
                if same_partition_epoch
                    && let Some(hit) = QueryScanPage::shared_verified(
                        Arc::clone(&shared_entry.rows),
                        shared_entry.epoch,
                        shared_entry.scanned_rows,
                        0,
                        shared_entry.continuation.clone(),
                    )
                {
                    LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                        if let Ok(mut guard) = cache.try_borrow_mut() {
                            guard.insert(shared_entry);
                        }
                    });
                    return Ok(Some(hit));
                }
                cached_probe = Some((
                    shared_entry.request.clone(),
                    shared_entry.entries_ptr,
                    shared_entry.entries_len,
                    shared_entry.head,
                    shared_entry.epoch,
                    shared_entry.index_id,
                    shared_entry.partition_value.clone(),
                    shared_entry.target.clone(),
                    Arc::clone(&shared_entry.rows),
                    shared_entry.scanned_rows,
                    shared_entry.continuation.clone(),
                ));
                LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                    if let Ok(mut guard) = cache.try_borrow_mut() {
                        guard.insert(shared_entry);
                    }
                });
            }
            if let Some((
                cached_req,
                expected_ptr,
                expected_len,
                cached_head,
                cached_epoch,
                cached_index_id,
                cached_partition_val,
                cached_target,
                cached_rows,
                cached_scanned,
                cached_cont,
            )) = cached_probe
                && expected_ptr != 0
            {
                let page = self.snapshot.scan_snapshot_index_range(cached_req)?;
                if cached_head == self.head
                    && !page.entries().is_empty()
                    && page.entries().as_ptr() as usize == expected_ptr
                    && page.entries().len() == expected_len
                    && let Some(hit) = QueryScanPage::shared_verified(
                        cached_rows,
                        cached_epoch,
                        cached_scanned,
                        0,
                        cached_cont,
                    )
                {
                    self.last_index_epoch = Some((
                        cached_index_id,
                        cached_partition_val,
                        cached_target,
                        cached_epoch,
                    ));
                    return Ok(Some(hit));
                }
                prefetched_first_page = Some(page);
            }
        }
        let direction = access_direction(step)?;
        let schema = step.internal_index_key_schema().ok_or_else(invariant)?;
        let schedule =
            crate::bound_index_range_schedule_v1(step, predicates).map_err(|_| invariant())?;
        let partition_value = partition_value_at(
            self.program,
            step,
            predicates,
            covered_plan.partition_predicate_index,
        )?;
        let index_id = step.internal_index_id().ok_or_else(invariant)?;
        let expected_index_binding =
            expected_index_schema_binding_v1(self.program, step, index_id)?;
        let index_lineage_rule =
            lookup_index_lineage_rule_v1(self.program, step.internal_entity_id(), index_id);
        let (target, epoch) = if let Some((cached_idx, cached_val, cached_target, cached_epoch)) =
            &self.last_index_epoch
            && *cached_idx == index_id
            && cached_val == partition_value
        {
            (cached_target.clone(), *cached_epoch)
        } else {
            let coerced_partition = coerce_point_key_component_value(
                step.internal_partition_key_schema(),
                0,
                partition_value.clone(),
            )
            .ok_or_else(invariant)?;
            let partition = step
                .internal_partition_key_schema()
                .encode_partition(std::slice::from_ref(&coerced_partition))
                .map_err(|_| invariant())?;
            let target = PartitionIndexTarget::new(partition, index_id);
            let epoch = self.snapshot.index_epoch(&target)?;
            self.last_index_epoch =
                Some((index_id, partition_value.clone(), target.clone(), epoch));
            (target, epoch)
        };
        let fetch_limit = page_limit.saturating_add(1);
        let byte_budget = crate::step_page_byte_budget_v1(step);
        let mut page_bytes = 0usize;
        let mut effective_page_limit = page_limit;
        let scan_ceiling = usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| limit_exceeded())?;
        let expected_cover_ids = &covered_plan.expected_cover_ids;
        let entity = &covered_plan.entity;
        let field_names = &covered_plan.field_names;
        let selected_prevalidated = covered_plan.selected_prevalidated;
        let needs_entity_key = covered_plan.page_needs_entity_key;
        let needed_positions = &covered_plan.page_needed_positions;
        let cover_positions = &covered_plan.cover_positions;
        let predicate_positions = covered_plan.predicate_positions.as_deref();
        let can_cache_single_page = !crate::has_materialized_sibling_mcp_bytes_v1()
            && schedule.ranges().len() == 1
            && after.is_none()
            && !has_lossy_predicate;
        let mut single_page_pin: Option<(
            SnapshotIndexRangeRequestV1,
            Option<riffdb_storage_api::SnapshotIndexRangePageV1>,
            usize,
            usize,
        )> = None;
        let mut rows = Vec::<QueryRow>::new();
        let mut last_page_key = Vec::<u8>::new();
        let mut has_last_page_key = false;
        let mut physical = 0usize;
        let mut eligible = 0usize;
        let mut pages_fetched = 0usize;
        let expected_binding_bytes = covered_plan.expected_binding_bytes.as_deref();
        'ranges: for range in schedule.ranges() {
            let Some(window) = range.resume_window(direction, after, false) else {
                continue;
            };
            let mut lower_after = None;
            loop {
                let remaining = scan_ceiling.saturating_sub(physical);
                if remaining == 0 {
                    return Err(limit_exceeded());
                }
                let request_limit = u16::try_from(
                    remaining
                        .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES)
                        .min(fetch_limit.saturating_sub(rows.len()).max(1)),
                )
                .ok()
                .and_then(StorageScanLimit::new)
                .ok_or_else(limit_exceeded)?;
                let request = SnapshotIndexRangeRequestV1::new(
                    window.start_inclusive().to_vec(),
                    !window.skip_start_equal(),
                    window.end_exclusive().to_vec(),
                    window.include_end_equal(),
                    storage_direction(direction),
                    lower_after.take(),
                    request_limit,
                )
                .map_err(|_| invariant())?;

                // Fast zero-copy streaming path: borrow directly from storage
                // without allocating `Box<[u8]>`, `StoredIndexEntryV2`, or
                // `OnceLock` buffers. Falls back seamlessly on legacy/migration rows.
                if prefetched_first_page.is_none()
                    && let Some(expected_binding_bytes) = expected_binding_bytes
                {
                    let rows_before = rows.len();
                    let physical_before = physical;
                    let eligible_before = eligible;
                    let page_bytes_before = page_bytes;
                    let effective_before = effective_page_limit;
                    let last_key_before = has_last_page_key.then(|| last_page_key.clone());
                    let mut last_visited_key = Vec::<u8>::new();
                    let mut stream_stopped_full = false;
                    let expected_part_bytes = target.partition_key().as_bytes();
                    let field_count = layout.fields().len();
                    let retain_index = &covered_plan.retain_index_components;
                    let cover_to_layout = &covered_plan.cover_field_to_layout_pos;
                    let index_to_layout = &covered_plan.index_field_to_layout_pos;
                    let entity_to_layout = &covered_plan.entity_field_to_layout_pos;
                    let mut index_values_buf = Vec::<CanonicalValue>::new();
                    let mut entity_values_buf = Vec::<CanonicalValue>::new();

                    let streamed = self.snapshot.stream_snapshot_index_range_raw(
                        &request,
                        &mut |physical_key, encoded| {
                            use riffdb_storage_api::BorrowedIndexScanControlV1 as Ctrl;
                            let Some(borrowed) =
                                riffdb_storage_api::proto_codec::inspect_compact_index_entry_v2(
                                    encoded,
                                )
                                .map_err(|_| corrupt())?
                            else {
                                return Ok(Ctrl::Fallback);
                            };
                            if borrowed.index_entry_key != physical_key {
                                return Err(corrupt());
                            }
                            if borrowed.index_schema_binding_bytes != expected_binding_bytes {
                                return Ok(Ctrl::Fallback);
                            }
                            physical = physical.checked_add(1).ok_or_else(limit_exceeded)?;
                            last_visited_key.clear();
                            last_visited_key.extend_from_slice(physical_key);
                            if borrowed.partition_key != expected_part_bytes {
                                return Ok(Ctrl::Continue);
                            }
                            eligible = eligible.checked_add(1).ok_or_else(limit_exceeded)?;
                            schema
                                .decode_index_bytes_selective_into(
                                    physical_key,
                                    retain_index,
                                    needs_entity_key,
                                    &mut index_values_buf,
                                    &mut entity_values_buf,
                                )
                                .map_err(|_| corrupt())?;
                            let mut values = vec![CanonicalValue::Null; field_count];
                            for &(idx_pos, layout_pos) in index_to_layout {
                                let slot = index_values_buf.get_mut(idx_pos).ok_or_else(corrupt)?;
                                values[layout_pos] = std::mem::replace(slot, CanonicalValue::Null);
                            }
                            if needs_entity_key {
                                for &(ent_pos, layout_pos) in entity_to_layout {
                                    let slot =
                                        entity_values_buf.get_mut(ent_pos).ok_or_else(corrupt)?;
                                    values[layout_pos] =
                                        std::mem::replace(slot, CanonicalValue::Null);
                                }
                            }
                            let mut cover_idx = 0usize;
                            let visit_result = riffdb_types::visit_canonical_record_fields_v1(
                                borrowed.canonical_covered_values,
                                |field_id, borrowed_val| -> Result<(), StorageError> {
                                    if expected_cover_ids.get(cover_idx) != Some(&field_id) {
                                        return Err(invariant());
                                    }
                                    if let Some(layout_pos) = cover_to_layout[cover_idx] {
                                        values[layout_pos] =
                                            borrowed_val.into_owned().map_err(|_| corrupt())?;
                                    }
                                    cover_idx += 1;
                                    Ok(())
                                },
                            );
                            match visit_result {
                                Ok(()) => {}
                                Err(Ok(_)) => return Err(corrupt()),
                                Err(Err(err)) => return Err(err),
                            }
                            if cover_idx != expected_cover_ids.len() {
                                return Err(invariant());
                            }
                            let matches = covered_row_matches_predicates_at_positions_v1(
                                layout,
                                &values,
                                predicates,
                                predicate_positions,
                            )
                            .map_err(|_| invariant())?;
                            if !matches {
                                return Ok(Ctrl::Continue);
                            }
                            let values_arc: Arc<[CanonicalValue]> = values.into();
                            let row = QueryRow::from_lazy_values(
                                (entity).clone(),
                                (covered_plan.empty_fields).clone(),
                                (field_names).clone(),
                                values_arc,
                                selected_prevalidated,
                            )
                            .ok_or_else(invariant)?;
                            if let Some(budget) = byte_budget {
                                let row_bytes =
                                    crate::estimated_query_row_result_bytes_v1(step, &row);
                                if !rows.is_empty()
                                    && rows.len() < effective_page_limit
                                    && page_bytes.saturating_add(row_bytes) > budget
                                {
                                    effective_page_limit = rows.len();
                                }
                                page_bytes = page_bytes.saturating_add(row_bytes);
                            }
                            if rows.capacity() == 0 {
                                rows.reserve(fetch_limit.min(scan_ceiling));
                            }
                            rows.push(row);
                            if rows.len() <= effective_page_limit {
                                last_page_key.clear();
                                last_page_key.extend_from_slice(physical_key);
                                has_last_page_key = true;
                            }
                            if rows.len() > effective_page_limit {
                                stream_stopped_full = true;
                                return Ok(Ctrl::Stop);
                            }
                            Ok(Ctrl::Continue)
                        },
                    )?;
                    if let Some(has_more_in_range) = streamed {
                        pages_fetched = pages_fetched.saturating_add(1);
                        if pages_fetched > 1 {
                            single_page_pin = None;
                        } else if can_cache_single_page && !rows.is_empty() {
                            single_page_pin = Some((request, None, 0, 0));
                        }
                        if stream_stopped_full {
                            break 'ranges;
                        }
                        if !has_more_in_range || last_visited_key.is_empty() {
                            break;
                        }
                        lower_after = Some(last_visited_key);
                        continue;
                    }
                    // Fallback requested: roll back partial state for this page.
                    rows.truncate(rows_before);
                    physical = physical_before;
                    eligible = eligible_before;
                    page_bytes = page_bytes_before;
                    effective_page_limit = effective_before;
                    match last_key_before {
                        Some(prev) => {
                            last_page_key = prev;
                            has_last_page_key = true;
                        }
                        None => {
                            last_page_key.clear();
                            has_last_page_key = false;
                        }
                    }
                }

                let page = match prefetched_first_page.take() {
                    Some(prefetched) => prefetched,
                    None => self.snapshot.scan_snapshot_index_range(request.clone())?,
                };
                pages_fetched = pages_fetched.saturating_add(1);
                if pages_fetched > 1 {
                    single_page_pin = None;
                } else if can_cache_single_page && !page.entries().is_empty() {
                    let entries_ptr = page.entries().as_ptr() as usize;
                    let entries_len = page.entries().len();
                    if let Some(hit) = LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                        let guard = cache.try_borrow().ok()?;
                        guard
                            .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
                            .filter(|cached| {
                                cached.entries_ptr == entries_ptr
                                    && cached.entries_len == entries_len
                                    && cached.head == self.head
                                    && cached.epoch == epoch
                                    && &cached.partition_key == target.partition_key()
                            })
                            .and_then(|cached| {
                                QueryScanPage::shared_verified(
                                    Arc::clone(&cached.rows),
                                    epoch,
                                    cached.scanned_rows,
                                    0,
                                    cached.continuation.clone(),
                                )
                            })
                    }) {
                        return Ok(Some(hit));
                    }
                    if let Some(shared_entry) = lookup_shared_covered_scan_rows(
                        probe_hash,
                        entries_ptr,
                        entries_len,
                        plan_ptr,
                        self.head,
                        epoch,
                        page_limit,
                        target.partition_key(),
                        predicates,
                    ) && let Some(hit) = QueryScanPage::shared_verified(
                        Arc::clone(&shared_entry.rows),
                        epoch,
                        shared_entry.scanned_rows,
                        0,
                        shared_entry.continuation.clone(),
                    ) {
                        LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                            if let Ok(mut guard) = cache.try_borrow_mut() {
                                guard.insert(shared_entry);
                            }
                        });
                        return Ok(Some(hit));
                    }
                    single_page_pin = Some((request, Some(page.clone()), entries_ptr, entries_len));
                }
                if rows.capacity() == 0 {
                    rows.reserve(page.entries().len().min(fetch_limit).min(scan_ceiling));
                }
                physical = physical
                    .checked_add(page.entries().len())
                    .ok_or_else(limit_exceeded)?;
                for charged in page.entries() {
                    let entry = charged.value();
                    if entry.partition_key() != target.partition_key() {
                        continue;
                    }
                    eligible = eligible.checked_add(1).ok_or_else(limit_exceeded)?;
                    let values_arc = {
                        let exact_cover = validate_index_entry_binding_v1(
                            entry,
                            self.program.contract().lineage(),
                            step.internal_entity_id(),
                            index_id,
                            expected_index_binding.as_ref(),
                            index_lineage_rule,
                            true,
                        )?;
                        let covered = entry.covered_values().fields();
                        validate_covered_fields_v1(covered, expected_cover_ids, exact_cover)?;
                        let decoded = schema.decode_index(entry.key()).map_err(|_| corrupt())?;
                        let entity_values = if needs_entity_key {
                            step.internal_entity_key_schema()
                                .decode_entity(decoded.entity_key())
                                .map_err(|_| corrupt())?
                        } else {
                            Vec::new()
                        };
                        let values = layout
                            .fields()
                            .iter()
                            .zip(cover_positions)
                            .enumerate()
                            .map(|(idx, (field, position))| {
                                let needed = needed_positions.get(idx).copied().unwrap_or(true);
                                match field.internal_source() {
                                    CoveredResultSourceV1::IndexKey(index) => {
                                        let val = decoded
                                            .values()
                                            .get(usize::from(index))
                                            .ok_or_else(corrupt)?;
                                        Ok(if needed {
                                            val.clone()
                                        } else {
                                            CanonicalValue::Null
                                        })
                                    }
                                    CoveredResultSourceV1::EntityKey(index) => {
                                        if needed {
                                            entity_values
                                                .get(usize::from(index))
                                                .cloned()
                                                .ok_or_else(corrupt)
                                        } else {
                                            Ok(CanonicalValue::Null)
                                        }
                                    }
                                    CoveredResultSourceV1::Cover => {
                                        if needed {
                                            extract_covered_field_v1(
                                                covered,
                                                *position,
                                                field.internal_field_id(),
                                                exact_cover,
                                            )
                                        } else {
                                            Ok(CanonicalValue::Null)
                                        }
                                    }
                                }
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        let matches = covered_row_matches_predicates_at_positions_v1(
                            layout,
                            &values,
                            predicates,
                            predicate_positions,
                        )
                        .map_err(|_| invariant())?;
                        if !matches {
                            continue;
                        }
                        let values_arc: Arc<[CanonicalValue]> = values.into();
                        values_arc
                    };
                    let row = QueryRow::from_lazy_values(
                        (entity).clone(),
                        (covered_plan.empty_fields).clone(),
                        (field_names).clone(),
                        values_arc,
                        selected_prevalidated,
                    )
                    .ok_or_else(invariant)?;
                    if let Some(budget) = byte_budget {
                        let row_bytes = crate::estimated_query_row_result_bytes_v1(step, &row);
                        if !rows.is_empty()
                            && rows.len() < effective_page_limit
                            && page_bytes.saturating_add(row_bytes) > budget
                        {
                            effective_page_limit = rows.len();
                        }
                        page_bytes = page_bytes.saturating_add(row_bytes);
                    }
                    rows.push(row);
                    if rows.len() <= effective_page_limit {
                        last_page_key.clear();
                        last_page_key.extend_from_slice(entry.key().as_bytes());
                        has_last_page_key = true;
                    }
                    if rows.len() > effective_page_limit {
                        break 'ranges;
                    }
                }
                let Some(next) = page.next_after() else {
                    break;
                };
                lower_after = Some(next.as_bytes().to_vec());
            }
        }
        let has_more = rows.len() > effective_page_limit;
        if has_more {
            rows.truncate(effective_page_limit);
        }
        if effective_page_limit < page_limit {
            single_page_pin = None;
        }
        let continuation = if has_more && has_last_page_key {
            Some(last_page_key)
        } else {
            None
        };
        let scanned_rows = u64::try_from(eligible).map_err(|_| limit_exceeded())?;
        if (rows.len() as u64) > scanned_rows {
            return Err(invariant());
        }
        let reported_scanned = if continuation.is_some() {
            scanned_rows.max(1)
        } else {
            scanned_rows
        };
        if let Some((request, page_pin, entries_ptr, entries_len)) = single_page_pin {
            let shared_rows: Arc<[QueryRow]> = rows.into();
            let page = QueryScanPage::shared_verified(
                Arc::clone(&shared_rows),
                epoch,
                reported_scanned,
                0,
                continuation.clone(),
            )
            .ok_or_else(invariant)?;
            let entry = CachedCoveredScanRows {
                _page_pin: page_pin,
                _plan_pin: Arc::clone(&covered_plan),
                executor_id: self.executor_id,
                probe_hash,
                request,
                index_id,
                partition_value: partition_value.clone(),
                target: target.clone(),
                entries_ptr,
                entries_len,
                plan_ptr,
                head: self.head,
                epoch,
                page_limit,
                partition_key: target.partition_key().clone(),
                predicates: predicates.to_vec(),
                rows: shared_rows,
                scanned_rows: reported_scanned,
                continuation,
            };
            insert_shared_covered_scan_rows(entry.clone());
            LOCAL_COVERED_SCAN_ROWS_CACHE.with(|cache| {
                if let Ok(mut guard) = cache.try_borrow_mut() {
                    guard.insert(entry);
                }
            });
            return Ok(Some(page));
        }
        let mut page = QueryScanPage::reported(rows, epoch, reported_scanned, 0, continuation)
            .ok_or_else(invariant)?;
        page.predicates_verified = true;
        Ok(Some(page))
    }
}

#[cfg(not(any(test, feature = "test-fixtures")))]
impl<H> crate::sealed_query_read_view::Sealed for StorageQueryView<'_, H> {}

impl<H> QueryReadView for StorageQueryView<'_, H>
where
    H: OwnedSnapshotHandle,
{
    type Error = StorageQueryViewError;

    fn fault(&self, error: &Self::Error) -> QueryBackendFault {
        match error {
            StorageQueryViewError::Storage(error) => storage_fault(error),
            StorageQueryViewError::HiddenWorkCeiling => QueryBackendFault::HiddenWorkCeiling,
        }
    }
    fn application_head(&self) -> u64 {
        self.head
    }
    fn point(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        policy: &PolicyScopedView,
    ) -> Result<Option<QueryRow>, Self::Error> {
        let plan = self.materialize_plan(step)?;
        self.point_with_plan(step, predicates, &plan, policy)
    }
    fn dependent_point_batch(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[Vec<BoundPredicate>],
        policy: &PolicyScopedView,
    ) -> Result<Vec<Option<QueryRow>>, Self::Error> {
        if !matches!(
            step.access(),
            QueryAccessKind::DependentPointBatch { .. }
                | QueryAccessKind::CandidateRootHydration { .. }
        ) {
            return Err(invariant().into());
        }
        let plan = self.materialize_plan(step)?;
        predicates
            .iter()
            .map(|predicates| self.point_with_plan(step, predicates, &plan, policy))
            .collect()
    }
    fn scan(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        after_inclusive: bool,
        policy: &PolicyScopedView,
    ) -> Result<QueryScanPage, Self::Error> {
        self.refuse_exhausted_hidden_work(step, policy)?;
        let (page, _) = self.read_range_rows(
            step,
            predicates,
            limit,
            after,
            after_inclusive,
            policy,
            false,
        )?;
        if self.complete_page_required && page.bounded_progress {
            return Err(StorageQueryViewError::HiddenWorkCeiling);
        }
        Ok(page)
    }
    fn scan_page_without_lookahead(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        after_inclusive: bool,
        policy: &PolicyScopedView,
    ) -> Result<QueryScanPage, Self::Error> {
        self.refuse_exhausted_hidden_work(step, policy)?;
        let (page, no_progress) = self.read_range_rows(
            step,
            predicates,
            limit,
            after,
            after_inclusive,
            policy,
            true,
        )?;
        // The page keeps no row and passed no hidden candidate: its first
        // row's reads alone reach the ceiling (ADR-0427 Amendment 3).
        if no_progress || (self.complete_page_required && page.bounded_progress) {
            return Err(StorageQueryViewError::HiddenWorkCeiling);
        }
        Ok(page)
    }
    fn observe_index_epoch(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
    ) -> Result<Option<u64>, Self::Error> {
        if matches!(step.access(), QueryAccessKind::PrimaryKeyRange { .. }) {
            return Ok(Some(self.head));
        }
        let plan = self.materialize_plan(step)?;
        let partition_value = partition_value_at(
            self.program,
            step,
            predicates,
            plan.partition_predicate_index,
        )?;
        let index_id = step.internal_index_id().ok_or_else(invariant)?;
        let coerced = coerce_point_key_component_value(
            step.internal_partition_key_schema(),
            0,
            partition_value.clone(),
        )
        .ok_or_else(invariant)?;
        let partition = step
            .internal_partition_key_schema()
            .encode_partition(std::slice::from_ref(&coerced))
            .map_err(|_| invariant())?;
        Ok(Some(self.snapshot.index_epoch(
            &PartitionIndexTarget::new(partition, index_id),
        )?))
    }
    fn hidden_work_mark(&self) -> usize {
        self.hidden_candidates
    }
    fn restore_hidden_work(&mut self, mark: usize) {
        self.hidden_candidates = mark;
    }
    fn dependent_point_batch_until_hidden_ceiling(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[Vec<BoundPredicate>],
        policy: &PolicyScopedView,
    ) -> Result<(Vec<Option<QueryRow>>, bool), Self::Error> {
        if !matches!(
            step.access(),
            QueryAccessKind::DependentPointBatch { .. }
                | QueryAccessKind::CandidateRootHydration { .. }
        ) {
            return Err(invariant().into());
        }
        let plan = self.materialize_plan(step)?;
        let mut observations = Vec::with_capacity(predicates.len());
        for predicates in predicates {
            match self.point_with_plan(step, predicates, &plan, policy) {
                Ok(observation) => observations.push(observation),
                Err(StorageQueryViewError::HiddenWorkCeiling) => return Ok((observations, true)),
                Err(error) => return Err(error),
            }
        }
        Ok((observations, false))
    }
    fn scan_covered(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        policy: &PolicyScopedView,
    ) -> Result<Option<CoveredResultBatch>, Self::Error> {
        self.read_covered_rows(step, predicates, limit, after, policy)
            .map_err(Into::into)
    }
    fn scan_covered_rows(
        &mut self,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        after: Option<&[u8]>,
        policy: &PolicyScopedView,
    ) -> Result<Option<Option<QueryScanPage>>, Self::Error> {
        self.read_covered_scan_page(step, predicates, limit, after, policy)
            .map(Some)
            .map_err(Into::into)
    }
    fn nearest(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _k: u32,
        _policy: &PolicyScopedView,
    ) -> Result<QueryNearestPage, Self::Error> {
        self.ranked.take().ok_or_else(|| invariant().into())
    }
}

#[derive(Clone, Eq, PartialEq)]
struct RelationshipLookupCacheKey(AuthorizedIndexedRelationshipLookupV1);

impl Ord for RelationshipLookupCacheKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (
            self.0.target_entity(),
            self.0.index_id(),
            self.0.partition(),
            self.0.index_prefix(),
        )
            .cmp(&(
                other.0.target_entity(),
                other.0.index_id(),
                other.0.partition(),
                other.0.index_prefix(),
            ))
    }
}

impl PartialOrd for RelationshipLookupCacheKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

fn authorize_candidates<H: OwnedSnapshotHandle>(
    snapshot: &H,
    entity: EntityTypeId,
    candidates: &[EntityKey],
    policy: &PolicyScopedView,
) -> Result<AuthorizedProjectedRowAdmissionV1, StorageError> {
    let mut relationship_cache = BTreeMap::new();
    let mut admission = policy
        .begin_projected_candidate_admission(entity, candidates.len())
        .map_err(map_projected_admission_error)?;
    let requested = policy.read_field_ids(entity);
    for key in candidates {
        let target = EntityTarget::new(entity, key.clone()).map_err(|_| invariant())?;
        let row = snapshot
            .read_entity(&target)?
            .map(|record| {
                let null_fill = policy.null_fill_for_writer(
                    entity,
                    record.written_by_contract(),
                    record.schema_binding().bundle_hash(),
                );
                record
                    .project_fields_with_null_fill(&requested, null_fill)
                    .map_err(|_| invariant())
            })
            .transpose()?;
        admission
            .observe_row(key.clone(), row.as_ref(), |lookup| {
                cached_indexed_relationship_exists(
                    snapshot,
                    &mut relationship_cache,
                    lookup.clone(),
                )
            })
            .map_err(map_projected_observation_error)?;
    }
    Ok(admission.finish())
}

fn map_projected_admission_error(
    error: riffdb_policy::QueryRowPolicyContextErrorV1,
) -> StorageError {
    match error {
        riffdb_policy::QueryRowPolicyContextErrorV1::ProjectedAdmissionLimit => limit_exceeded(),
        _ => invariant(),
    }
}

fn map_projected_observation_error(
    error: ProjectedCandidateObservationErrorV1<StorageError>,
) -> StorageError {
    match error {
        ProjectedCandidateObservationErrorV1::Policy(policy) => {
            map_projected_admission_error(policy)
        }
        ProjectedCandidateObservationErrorV1::EvidenceLookup(storage) => storage,
    }
}

fn inspect_vector<H: OwnedSnapshotHandle>(
    snapshot: &H,
    target: &VectorInspectionTargetV1,
    policy: &PolicyScopedView,
) -> Result<VectorInspectionSnapshotV1, QueryExecutionError> {
    if target
        .after()
        .is_some_and(|after| after.entity_type_id() != target.entity())
    {
        return Err(QueryExecutionError::InvalidProgram);
    }
    let Some(authority) = policy.authority_for(target.entity()) else {
        return Err(QueryExecutionError::BackendIntegrity);
    };
    let protected = authority.is_policy();
    let lower = VectorObservationTargetV1::new(
        target.lineage().clone(),
        target.partition().clone(),
        target.entity(),
        target.field(),
    );
    let observation = snapshot
        .read_vector_observation(&lower)
        .map_err(map_storage_error)?;
    let limit = StorageScanLimit::new(target.limit().get())
        .ok_or(QueryExecutionError::BackendLimitExceeded)?;
    let mut after = target.after().cloned();
    let mut candidates = Vec::new();
    let mut admission = if protected {
        Some(
            policy
                .begin_projected_candidate_admission(
                    target.entity(),
                    MAX_PROJECTED_POLICY_OBSERVATIONS_V1,
                )
                .map_err(|_| QueryExecutionError::BackendIntegrity)?,
        )
    } else {
        None
    };
    let requested = if protected {
        policy.read_field_ids(target.entity())
    } else {
        Vec::new()
    };
    let mut relationship_cache = BTreeMap::new();
    let mut visible = 0usize;
    let mut hidden = 0usize;
    let visible_limit = usize::from(target.limit().get());
    let continuation = 'scan: loop {
        let request = VectorEvidenceIndexScanRequestV1::new(lower.clone(), after, limit)
            .map_err(|_| QueryExecutionError::BackendIntegrity)?;
        let page = snapshot
            .scan_vector_evidence_index(&request)
            .map_err(map_storage_error)?;
        for (index, entry) in page.entries().iter().enumerate() {
            if let Some(admission) = admission.as_mut() {
                let entity_target = EntityTarget::new(target.entity(), entry.entity_key().clone())
                    .map_err(|_| QueryExecutionError::BackendIntegrity)?;
                let row = snapshot
                    .read_entity(&entity_target)
                    .map_err(map_storage_error)?
                    .map(|record| {
                        let null_fill = policy.null_fill_for_writer(
                            target.entity(),
                            record.written_by_contract(),
                            record.schema_binding().bundle_hash(),
                        );
                        record
                            .project_fields_with_null_fill(&requested, null_fill)
                            .map_err(|_| QueryExecutionError::BackendIntegrity)
                    })
                    .transpose()?;
                let allowed = admission
                    .observe_row(entry.entity_key().clone(), row.as_ref(), |lookup| {
                        cached_indexed_relationship_exists(
                            snapshot,
                            &mut relationship_cache,
                            lookup.clone(),
                        )
                    })
                    .map_err(|error| match error {
                        ProjectedCandidateObservationErrorV1::Policy(_) => {
                            QueryExecutionError::BackendIntegrity
                        }
                        ProjectedCandidateObservationErrorV1::EvidenceLookup(storage) => {
                            map_storage_error(storage)
                        }
                    })?;
                visible += usize::from(allowed);
                hidden += usize::from(!allowed);
                #[cfg(feature = "test-fixtures")]
                if !allowed
                    && riffdb_policy::leak_fixture::is_armed_for_view(
                        policy,
                        riffdb_policy::leak_fixture::LeakClassFixtureV1::VectorEvidence,
                    )
                {
                    return Err(QueryExecutionError::BackendLimitExceeded);
                }
                if hidden == effective_vector_hidden_ceiling() {
                    return Err(QueryExecutionError::HiddenWorkCeiling);
                }
            }
            candidates.push(vector_candidate(entry));
            if visible == visible_limit {
                let has_more = index + 1 < page.entries().len() || !page.exact_end();
                break 'scan has_more.then(|| entry.entity_key().clone());
            }
        }
        after = page.continuation().cloned();
        if !protected || after.is_none() {
            break after;
        }
    };
    let exact_end = continuation.is_none();
    let admission = admission.map(|admission| admission.finish());
    let frontier = snapshot.application_frontier().map_err(map_storage_error)?;
    let (total, stale, models, revision) = observation.map_or_else(
        || (0, 0, BTreeMap::new(), None),
        |observation| {
            (
                observation.total_entities(),
                observation.source_stale_entities(),
                observation
                    .model_counts()
                    .map(|(metadata, count)| (metadata.clone(), count))
                    .collect(),
                Some(observation.revision()),
            )
        },
    );
    Ok(VectorInspectionSnapshotV1::new(
        total,
        stale,
        models,
        revision,
        frontier,
        candidates,
        continuation,
        exact_end,
        admission,
    ))
}

/// Fixed denied-candidate ceiling for a protected vector inspection (ADR-0427).
const MAX_VECTOR_INSPECTION_HIDDEN_CANDIDATES_V1: usize = 1_024;

#[cfg(feature = "test-fixtures")]
fn effective_query_hidden_ceiling() -> usize {
    usize::try_from(
        riffdb_policy::ceiling_fixture::effective_query_hidden_ceiling(MAX_QUERY_SCANNED_ROWS),
    )
    .unwrap_or(MAX_QUERY_SCANNED_ROWS as usize)
}

#[cfg(not(feature = "test-fixtures"))]
const fn effective_query_hidden_ceiling() -> usize {
    MAX_QUERY_SCANNED_ROWS as usize
}

#[cfg(feature = "test-fixtures")]
fn effective_vector_hidden_ceiling() -> usize {
    riffdb_policy::ceiling_fixture::effective_vector_hidden_ceiling(
        MAX_VECTOR_INSPECTION_HIDDEN_CANDIDATES_V1,
    )
}

#[cfg(not(feature = "test-fixtures"))]
const fn effective_vector_hidden_ceiling() -> usize {
    MAX_VECTOR_INSPECTION_HIDDEN_CANDIDATES_V1
}

fn vector_candidate(entry: &VectorEvidenceIndexEntryV1) -> VectorInspectionCandidateV1 {
    VectorInspectionCandidateV1::new(
        entry.entity_key().clone(),
        entry.newest_source_write(),
        entry
            .embedding_write()
            .map(|write| (write.sequence(), write.metadata().clone())),
    )
}

enum PolicyTargetAdmission {
    /// No policy protects the entity; the caller performs the ordinary read.
    Unprotected,
    /// The pinned snapshot has no row at the target.
    Missing,
    /// The policy denied the row from its projected policy fields alone.
    Deny,
    /// The policy admitted the row written under this binding.
    Allow(riffdb_storage_api::DurableKeySchemaBindingV1),
}

/// Decides row policy from a borrowed projection of the policy fields, so a
/// denied row is never materialized. Writer-lineage null fill applies before
/// the decision, exactly as for a complete record.
fn admit_policy_target<H: OwnedSnapshotHandle>(
    snapshot: &H,
    relationship_cache: &mut BTreeMap<RelationshipLookupCacheKey, bool>,
    policy: &PolicyScopedView,
    plan: &RowMaterializePlan,
    target: &EntityTarget,
) -> Result<PolicyTargetAdmission, StorageError> {
    let entity = target.entity_type_id();
    let Some(authority) = policy.authority_for(entity) else {
        return Err(invariant());
    };
    if authority.is_unprotected() {
        return Ok(PolicyTargetAdmission::Unprotected);
    }
    let requested = policy.read_field_ids(entity);
    let Some((binding, projected)) = snapshot.read_entity_policy_fields_v1(target, &requested)?
    else {
        return Ok(PolicyTargetAdmission::Missing);
    };
    let null_fill = plan.resolve_null_fill_for_binding(&binding)?;
    let row = riffdb_storage_api::fill_policy_projection_nulls_v1(projected, &requested, null_fill)
        .map_err(|_| invariant())?;
    match decide_row_read_v1(authority, &row, |lookup| {
        cached_indexed_relationship_exists(snapshot, relationship_cache, lookup.clone())
    }) {
        Ok(RowPolicyVerdictV1::Allow) => Ok(PolicyTargetAdmission::Allow(binding)),
        Ok(RowPolicyVerdictV1::Deny) => {
            #[cfg(feature = "test-fixtures")]
            {
                use riffdb_policy::leak_fixture::{
                    LeakClassFixtureV1, charge_denied_row_bytes, charge_denied_row_count,
                    is_armed_for_view,
                };
                if is_armed_for_view(policy, LeakClassFixtureV1::ReadStateBytes) {
                    // Reintroduce WP-1022 read_state_bytes: read full denied record
                    // payload and charge its bytes against a bounded read-state budget.
                    let payload_bytes = snapshot
                        .read_entity(target)?
                        .map_or(0_u64, |rec| rec.fields_encoded_len() as u64);
                    if charge_denied_row_bytes(policy, payload_bytes) >= 256 {
                        return Err(limit_exceeded());
                    }
                }
                if is_armed_for_view(policy, LeakClassFixtureV1::CountBounds)
                    && charge_denied_row_count(policy) >= 3
                {
                    // Reintroduce WP-1022 count_bounds: charge denied hidden rows
                    // against the visible target count bound.
                    return Err(limit_exceeded());
                }
                if is_armed_for_view(policy, LeakClassFixtureV1::MissingBindingOrFieldReadiness) {
                    let has_absent_optional_field = !null_fill.is_empty()
                        || row
                            .fields()
                            .iter()
                            .any(|(_, v)| matches!(v, CanonicalValue::Null))
                        || snapshot.read_entity(target)?.is_some_and(|rec| {
                            rec.fields()
                                .fields()
                                .iter()
                                .any(|(_, v)| matches!(v, CanonicalValue::Null))
                        });
                    if has_absent_optional_field {
                        // Reintroduce WP-1022 missing_binding_or_field_readiness: treat an
                        // absent optional field or null-fill migration on a hidden row as
                        // storage corruption (`InternalDefect`) instead of clean denial.
                        return Err(corrupt());
                    }
                }
            }
            Ok(PolicyTargetAdmission::Deny)
        }
        Ok(RowPolicyVerdictV1::Integrity) | Err(RowDecisionErrorV1::PlanDefect) => Err(invariant()),
        Err(RowDecisionErrorV1::EvidenceLookup(error)) => Err(error),
    }
}

fn cached_indexed_relationship_exists<H: OwnedSnapshotHandle>(
    snapshot: &H,
    cache: &mut BTreeMap<RelationshipLookupCacheKey, bool>,
    lookup: AuthorizedIndexedRelationshipLookupV1,
) -> Result<bool, StorageError> {
    let key = RelationshipLookupCacheKey(lookup);
    if let Some(exists) = cache.get(&key) {
        return Ok(*exists);
    }
    let exists = indexed_relationship_exists(snapshot, &key.0)?;
    cache.insert(key, exists);
    Ok(exists)
}

fn indexed_relationship_exists<H: OwnedSnapshotHandle>(
    snapshot: &H,
    lookup: &AuthorizedIndexedRelationshipLookupV1,
) -> Result<bool, StorageError> {
    let upper = exclusive_prefix_end(lookup.index_prefix()).ok_or_else(invariant)?;
    let limit = StorageScanLimit::new(
        u16::try_from(
            usize::try_from(MAX_QUERY_SCANNED_ROWS)
                .unwrap_or(usize::MAX)
                .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES),
        )
        .map_err(|_| limit_exceeded())?,
    )
    .ok_or_else(limit_exceeded)?;
    let mut after = None;
    let mut inspected = 0usize;
    loop {
        let request = SnapshotIndexRangeRequestV1::new(
            lookup.index_prefix().to_vec(),
            true,
            upper.clone(),
            false,
            SnapshotIndexDirectionV1::Forward,
            after.take(),
            limit,
        )
        .map_err(|_| invariant())?;
        let page = snapshot.scan_snapshot_index_range(request)?;
        for entry in page.entries() {
            if inspected == usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| limit_exceeded())? {
                return Err(limit_exceeded());
            }
            inspected = inspected.checked_add(1).ok_or_else(limit_exceeded)?;
            if entry.value().partition_key() == lookup.partition() {
                return Ok(true);
            }
        }
        let Some(next) = page.next_after() else {
            return Ok(false);
        };
        after = Some(next.as_bytes().to_vec());
    }
}

pub(crate) fn partition_value_at<'a>(
    program: &QueryAccessProgramV1,
    step: &QueryAccessStep,
    predicates: &'a [BoundPredicate],
    index: Option<usize>,
) -> Result<&'a CanonicalValue, StorageError> {
    if let Some(idx) = index
        && let Some(predicate) = predicates.get(idx)
        && predicate.operator() == QueryPredicateOperator::Equal
    {
        return Ok(predicate.value());
    }
    predicates
        .iter()
        .find(|predicate| {
            predicate.operator() == QueryPredicateOperator::Equal
                && step.predicates().iter().any(|source| {
                    source.field() == predicate.field()
                        && matches!(
                            source.value(),
                            riffdb_query_ir::QueryPredicateValue::Parameter(name)
                                if name == program.partition_parameter()
                        )
                })
        })
        .map(BoundPredicate::value)
        .ok_or_else(invariant)
}

pub(crate) fn access_direction(step: &QueryAccessStep) -> Result<AccessDirection, StorageError> {
    match step.access() {
        QueryAccessKind::Index { direction, .. }
        | QueryAccessKind::PrimaryKeyRange { direction, .. }
        | QueryAccessKind::ExpansionIndex { direction, .. }
        | QueryAccessKind::PartitionSetIndex { direction, .. } => Ok(*direction),
        _ => Err(invariant()),
    }
}

pub(crate) const fn storage_direction(direction: AccessDirection) -> SnapshotIndexDirectionV1 {
    match direction {
        AccessDirection::Forward => SnapshotIndexDirectionV1::Forward,
        AccessDirection::Reverse => SnapshotIndexDirectionV1::Reverse,
    }
}

fn exact_value(predicates: &[BoundPredicate], field: &str) -> Result<CanonicalValue, StorageError> {
    predicates
        .iter()
        .find(|predicate| {
            predicate.field() == field && predicate.operator() == QueryPredicateOperator::Equal
        })
        .map(|predicate| predicate.value().clone())
        .ok_or_else(invariant)
}

const LOCAL_SCAN_ROWS_CACHE_BUCKETS: usize = 512;
const LOCAL_SCAN_ROWS_CACHE_WAYS: usize = 8;
const SHARED_SCAN_ROWS_CACHE_SHARDS: usize = 64;
const SHARED_SCAN_ROWS_CACHE_BUCKETS: usize = 64;
const SHARED_SCAN_ROWS_CACHE_WAYS: usize = 4;

#[inline]
const fn mix_hash_u64(h: u64, v: u64) -> u64 {
    (h ^ v).wrapping_mul(0x517cc1b727220a95)
}

#[inline]
fn mix_hash_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    h = mix_hash_u64(h, bytes.len() as u64);
    let mut chunks = bytes.chunks_exact(8);
    for chunk in &mut chunks {
        let mut arr = [0u8; 8];
        arr.copy_from_slice(chunk);
        h = mix_hash_u64(h, u64::from_le_bytes(arr));
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut arr = [0u8; 8];
        arr[..rem.len()].copy_from_slice(rem);
        h = mix_hash_u64(h, u64::from_le_bytes(arr));
    }
    h
}

fn hash_canonical_value_fast(mut h: u64, value: &CanonicalValue) -> u64 {
    match value {
        CanonicalValue::Null => mix_hash_u64(h, 0),
        CanonicalValue::Bool(b) => mix_hash_u64(h, 1 ^ u64::from(*b)),
        CanonicalValue::I64(v) => mix_hash_u64(h, 2 ^ (*v as u64)),
        CanonicalValue::U64(v) => mix_hash_u64(h, 3 ^ *v),
        CanonicalValue::Decimal(d) => {
            let c = d.coefficient() as u128;
            h = mix_hash_u64(
                h,
                4 ^ u64::from(d.spec().precision()) ^ (u64::from(d.spec().scale()) << 8),
            );
            h = mix_hash_u64(h, c as u64);
            mix_hash_u64(h, (c >> 64) as u64)
        }
        CanonicalValue::Money(m) => {
            h = mix_hash_bytes(h, m.currency().as_bytes());
            let d = m.amount();
            let c = d.coefficient() as u128;
            h = mix_hash_u64(
                h,
                5 ^ u64::from(d.spec().precision()) ^ (u64::from(d.spec().scale()) << 8),
            );
            h = mix_hash_u64(h, c as u64);
            mix_hash_u64(h, (c >> 64) as u64)
        }
        CanonicalValue::String(s) => mix_hash_bytes(mix_hash_u64(h, 6), s.as_str().as_bytes()),
        CanonicalValue::Bytes(b) => mix_hash_bytes(mix_hash_u64(h, 7), b.as_bytes()),
        CanonicalValue::Timestamp(t) => {
            h = mix_hash_u64(h, 8 ^ (t.seconds() as u64));
            mix_hash_u64(h, u64::from(t.nanoseconds()))
        }
        CanonicalValue::Date(d) => mix_hash_u64(h, 9 ^ (d.days_since_unix_epoch() as u64)),
        CanonicalValue::Uuid(u) => mix_hash_bytes(mix_hash_u64(h, 10), u),
        CanonicalValue::Enum {
            type_id,
            variant_id,
        } => mix_hash_u64(
            h,
            11 ^ (u64::from(type_id.get()) << 32) ^ u64::from(variant_id.get()),
        ),
        CanonicalValue::List(list) => {
            h = mix_hash_u64(h, 12 ^ (list.len() as u64));
            for item in list.values() {
                h = hash_canonical_value_fast(h, item);
            }
            h
        }
        CanonicalValue::Record(rec) => {
            h = mix_hash_u64(h, 13 ^ (rec.len() as u64));
            for (fid, val) in rec.fields() {
                h = mix_hash_u64(h, u64::from(fid.get()));
                h = hash_canonical_value_fast(h, val);
            }
            h
        }
        CanonicalValue::Vector(vec) => {
            h = mix_hash_u64(h, 14 ^ u64::from(vec.dimension()));
            for comp in vec.components() {
                h = mix_hash_u64(h, u64::from(comp.to_bits()));
            }
            h
        }
    }
}

fn hash_scan_probe(plan_ptr: usize, page_limit: usize, predicates: &[BoundPredicate]) -> u64 {
    const K: u64 = 0x517cc1b727220a95;
    let mut h = ((plan_ptr >> 4) as u64).wrapping_mul(K);
    h = (h ^ (page_limit as u64)).wrapping_mul(K);
    h = (h ^ (predicates.len() as u64)).wrapping_mul(K);
    for pred in predicates {
        h = (h ^ (pred.operator() as u64) ^ ((pred.field().len() as u64) << 8)).wrapping_mul(K);
        h = hash_canonical_value_fast(h, pred.value());
    }
    h ^ (h >> 32)
}

trait ScanRowsCacheEntry {
    fn probe_hash(&self) -> u64;
    fn plan_ptr(&self) -> usize;
    fn page_limit(&self) -> usize;
    fn predicates(&self) -> &[BoundPredicate];

    fn matches_probe(
        &self,
        probe_hash: u64,
        plan_ptr: usize,
        page_limit: usize,
        predicates: &[BoundPredicate],
    ) -> bool {
        self.probe_hash() == probe_hash
            && self.plan_ptr() == plan_ptr
            && self.page_limit() == page_limit
            && self.predicates() == predicates
    }
}

#[derive(Clone)]
struct CachedRangeScanRows {
    _page_pin: riffdb_storage_api::SnapshotIndexRangePageV1,
    _plan_pin: Arc<RowMaterializePlan>,
    executor_id: u64,
    probe_hash: u64,
    request: SnapshotIndexRangeRequestV1,
    index_id: riffdb_types::IndexId,
    partition_value: CanonicalValue,
    target: PartitionIndexTarget,
    entries_ptr: usize,
    entries_len: usize,
    plan_ptr: usize,
    head: u64,
    epoch: u64,
    page_limit: usize,
    partition_key: riffdb_types::PartitionKey,
    predicates: Vec<BoundPredicate>,
    rows: Arc<[QueryRow]>,
    scanned_rows: u64,
    point_reads: u64,
    continuation: Option<Vec<u8>>,
}

impl ScanRowsCacheEntry for CachedRangeScanRows {
    fn probe_hash(&self) -> u64 {
        self.probe_hash
    }
    fn plan_ptr(&self) -> usize {
        self.plan_ptr
    }
    fn page_limit(&self) -> usize {
        self.page_limit
    }
    fn predicates(&self) -> &[BoundPredicate] {
        &self.predicates
    }
}

#[derive(Clone)]
struct CachedCoveredScanRows {
    _page_pin: Option<riffdb_storage_api::SnapshotIndexRangePageV1>,
    _plan_pin: Arc<CoveredScanPlan>,
    executor_id: u64,
    probe_hash: u64,
    request: SnapshotIndexRangeRequestV1,
    index_id: riffdb_types::IndexId,
    partition_value: CanonicalValue,
    target: PartitionIndexTarget,
    entries_ptr: usize,
    entries_len: usize,
    plan_ptr: usize,
    head: u64,
    epoch: u64,
    page_limit: usize,
    partition_key: riffdb_types::PartitionKey,
    predicates: Vec<BoundPredicate>,
    rows: Arc<[QueryRow]>,
    scanned_rows: u64,
    continuation: Option<Vec<u8>>,
}

impl ScanRowsCacheEntry for CachedCoveredScanRows {
    fn probe_hash(&self) -> u64 {
        self.probe_hash
    }
    fn plan_ptr(&self) -> usize {
        self.plan_ptr
    }
    fn page_limit(&self) -> usize {
        self.page_limit
    }
    fn predicates(&self) -> &[BoundPredicate] {
        &self.predicates
    }
}

struct BucketedScanRowsCache<T, const BUCKETS: usize, const WAYS: usize> {
    buckets: Vec<Vec<T>>,
}

impl<T, const BUCKETS: usize, const WAYS: usize> Default
    for BucketedScanRowsCache<T, BUCKETS, WAYS>
{
    fn default() -> Self {
        Self {
            buckets: Vec::new(),
        }
    }
}

impl<T: ScanRowsCacheEntry, const BUCKETS: usize, const WAYS: usize>
    BucketedScanRowsCache<T, BUCKETS, WAYS>
{
    fn bucket_index(probe_hash: u64) -> usize {
        ((probe_hash >> 6) as usize) & (BUCKETS - 1)
    }

    fn find_by_probe(
        &self,
        probe_hash: u64,
        plan_ptr: usize,
        page_limit: usize,
        predicates: &[BoundPredicate],
    ) -> Option<&T> {
        if self.buckets.is_empty() {
            return None;
        }
        let bucket = &self.buckets[Self::bucket_index(probe_hash)];
        bucket
            .iter()
            .rev()
            .find(|cached| cached.matches_probe(probe_hash, plan_ptr, page_limit, predicates))
    }

    fn insert(&mut self, entry: T) {
        if self.buckets.is_empty() {
            self.buckets.resize_with(BUCKETS, Vec::new);
        }
        let probe_hash = entry.probe_hash();
        let bucket = &mut self.buckets[Self::bucket_index(probe_hash)];
        if let Some(existing) = bucket.iter_mut().find(|cached| {
            cached.matches_probe(
                probe_hash,
                entry.plan_ptr(),
                entry.page_limit(),
                entry.predicates(),
            )
        }) {
            *existing = entry;
            return;
        }
        if bucket.len() < WAYS {
            bucket.push(entry);
        } else {
            bucket.remove(0);
            bucket.push(entry);
        }
    }
}

type LocalScanRowsCache<T> =
    BucketedScanRowsCache<T, LOCAL_SCAN_ROWS_CACHE_BUCKETS, LOCAL_SCAN_ROWS_CACHE_WAYS>;
type SharedScanRowsCacheShard<T> =
    BucketedScanRowsCache<T, SHARED_SCAN_ROWS_CACHE_BUCKETS, SHARED_SCAN_ROWS_CACHE_WAYS>;

static SHARED_RANGE_SCAN_ROWS_CACHE: std::sync::OnceLock<
    [std::sync::Mutex<SharedScanRowsCacheShard<CachedRangeScanRows>>;
        SHARED_SCAN_ROWS_CACHE_SHARDS],
> = std::sync::OnceLock::new();

static SHARED_COVERED_SCAN_ROWS_CACHE: std::sync::OnceLock<
    [std::sync::Mutex<SharedScanRowsCacheShard<CachedCoveredScanRows>>;
        SHARED_SCAN_ROWS_CACHE_SHARDS],
> = std::sync::OnceLock::new();

fn shared_range_scan_rows_cache()
-> &'static [std::sync::Mutex<SharedScanRowsCacheShard<CachedRangeScanRows>>;
             SHARED_SCAN_ROWS_CACHE_SHARDS] {
    SHARED_RANGE_SCAN_ROWS_CACHE.get_or_init(|| {
        std::array::from_fn(|_| std::sync::Mutex::new(SharedScanRowsCacheShard::default()))
    })
}

fn shared_covered_scan_rows_cache()
-> &'static [std::sync::Mutex<SharedScanRowsCacheShard<CachedCoveredScanRows>>;
             SHARED_SCAN_ROWS_CACHE_SHARDS] {
    SHARED_COVERED_SCAN_ROWS_CACHE.get_or_init(|| {
        std::array::from_fn(|_| std::sync::Mutex::new(SharedScanRowsCacheShard::default()))
    })
}

fn lookup_shared_range_scan_rows_by_probe(
    probe_hash: u64,
    plan_ptr: usize,
    page_limit: usize,
    predicates: &[BoundPredicate],
) -> Option<CachedRangeScanRows> {
    let shard = (probe_hash as usize) & (SHARED_SCAN_ROWS_CACHE_SHARDS - 1);
    let guard = shared_range_scan_rows_cache()[shard].lock().ok()?;
    guard
        .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
        .cloned()
}

#[allow(clippy::too_many_arguments)]
fn lookup_shared_range_scan_rows(
    probe_hash: u64,
    entries_ptr: usize,
    entries_len: usize,
    plan_ptr: usize,
    head: u64,
    epoch: u64,
    page_limit: usize,
    partition_key: &riffdb_types::PartitionKey,
    predicates: &[BoundPredicate],
) -> Option<CachedRangeScanRows> {
    let shard = (probe_hash as usize) & (SHARED_SCAN_ROWS_CACHE_SHARDS - 1);
    let guard = shared_range_scan_rows_cache()[shard].lock().ok()?;
    guard
        .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
        .filter(|cached| {
            cached.entries_ptr == entries_ptr
                && cached.entries_len == entries_len
                && cached.head == head
                && cached.epoch == epoch
                && &cached.partition_key == partition_key
        })
        .cloned()
}

fn insert_shared_range_scan_rows(entry: CachedRangeScanRows) {
    let shard = (entry.probe_hash as usize) & (SHARED_SCAN_ROWS_CACHE_SHARDS - 1);
    if let Ok(mut guard) = shared_range_scan_rows_cache()[shard].lock() {
        guard.insert(entry);
    }
}

fn lookup_shared_covered_scan_rows_by_probe(
    probe_hash: u64,
    plan_ptr: usize,
    page_limit: usize,
    predicates: &[BoundPredicate],
) -> Option<CachedCoveredScanRows> {
    let shard = (probe_hash as usize) & (SHARED_SCAN_ROWS_CACHE_SHARDS - 1);
    let guard = shared_covered_scan_rows_cache()[shard].lock().ok()?;
    guard
        .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
        .cloned()
}

#[allow(clippy::too_many_arguments)]
fn lookup_shared_covered_scan_rows(
    probe_hash: u64,
    entries_ptr: usize,
    entries_len: usize,
    plan_ptr: usize,
    head: u64,
    epoch: u64,
    page_limit: usize,
    partition_key: &riffdb_types::PartitionKey,
    predicates: &[BoundPredicate],
) -> Option<CachedCoveredScanRows> {
    let shard = (probe_hash as usize) & (SHARED_SCAN_ROWS_CACHE_SHARDS - 1);
    let guard = shared_covered_scan_rows_cache()[shard].lock().ok()?;
    guard
        .find_by_probe(probe_hash, plan_ptr, page_limit, predicates)
        .filter(|cached| {
            cached.entries_ptr == entries_ptr
                && cached.entries_len == entries_len
                && cached.head == head
                && cached.epoch == epoch
                && &cached.partition_key == partition_key
        })
        .cloned()
}

fn insert_shared_covered_scan_rows(entry: CachedCoveredScanRows) {
    let shard = (entry.probe_hash as usize) & (SHARED_SCAN_ROWS_CACHE_SHARDS - 1);
    if let Ok(mut guard) = shared_covered_scan_rows_cache()[shard].try_lock() {
        guard.insert(entry);
    }
}

std::thread_local! {
    static LOCAL_RANGE_SCAN_ROWS_CACHE: std::cell::RefCell<LocalScanRowsCache<CachedRangeScanRows>> =
        std::cell::RefCell::new(LocalScanRowsCache::default());
    static LOCAL_COVERED_SCAN_ROWS_CACHE: std::cell::RefCell<LocalScanRowsCache<CachedCoveredScanRows>> =
        std::cell::RefCell::new(LocalScanRowsCache::default());
}

fn step_has_lossy_index_predicate(step: &QueryAccessStep) -> bool {
    let Some(descriptor) = step.internal_operational_index_descriptor() else {
        return true;
    };
    let fields = match step.access() {
        QueryAccessKind::Index { fields, .. }
        | QueryAccessKind::PartitionSetIndex { fields, .. }
        | QueryAccessKind::ExpansionIndex { fields, .. } => fields,
        _ => return true,
    };
    step.predicates().iter().any(|pred| {
        pred.operator() == QueryPredicateOperator::NotEqual
            || !fields.iter().any(|field| field == pred.field())
    }) || fields.iter().enumerate().any(|(pos, field)| {
        descriptor.component(pos, field).is_none_or(|comp| {
            matches!(
                comp.encoding(),
                riffdb_contract_ir::IndexFieldEncodingV1::TextKey(
                    riffdb_contract_ir::TextKeyProfileV1::UnicodeFold
                )
            )
        })
    })
}

type NeededFieldsSlice = Arc<[(FieldId, Arc<str>)]>;
type EntityNeededSpec = (Arc<str>, NeededFieldsSlice);

struct RowMaterializePlan {
    entity: Arc<str>,
    lineage: ContractLineage,
    lineage_rule: Option<QueryEntityLineageRuleV1>,
    needed: NeededFieldsSlice,
    field_names: Arc<[Arc<str>]>,
    needed_to_name_pos: Vec<usize>,
    empty_fields: crate::SharedRowFieldMap,
    selected_prevalidated: bool,
    point_key_predicate_indices: Option<Vec<usize>>,
    partition_predicate_index: Option<usize>,
    predicate_positions: Option<Vec<usize>>,
    has_lossy_index_predicate: bool,
}

fn find_partition_predicate_index(
    program: &QueryAccessProgramV1,
    step: &QueryAccessStep,
) -> Option<usize> {
    step.predicates().iter().position(|source| {
        source.operator() == QueryPredicateOperator::Equal
            && matches!(
                source.value(),
                riffdb_query_ir::QueryPredicateValue::Parameter(name)
                    if name == program.partition_parameter()
            )
    })
}

impl RowMaterializePlan {
    fn build_entity_needed(
        program: &QueryAccessProgramV1,
        entity_name: &str,
    ) -> Result<EntityNeededSpec, StorageError> {
        let access = program
            .internal_entity_access(entity_name)
            .ok_or_else(invariant)?;
        let mut needed = access
            .internal_fields()
            .map(|(name, id)| (id, Arc::<str>::from(name)))
            .collect::<Vec<_>>();
        needed.sort_by_key(|(id, _)| id.get());
        Ok((Arc::<str>::from(entity_name), Arc::from(needed)))
    }

    fn for_step(
        program: &QueryAccessProgramV1,
        step: &QueryAccessStep,
    ) -> Result<Self, StorageError> {
        let (entity, needed) = Self::build_entity_needed(program, step.entity())?;
        Ok(Self::for_step_with_needed(program, step, entity, needed))
    }

    fn for_step_with_needed(
        program: &QueryAccessProgramV1,
        step: &QueryAccessStep,
        entity: Arc<str>,
        needed: Arc<[(FieldId, Arc<str>)]>,
    ) -> Self {
        let mut selected_pairs = Vec::with_capacity(step.selected_fields().len());
        let mut selected_valid = !entity.is_empty()
            && step.selected_fields().len() <= crate::MAX_QUERY_ROW_FIELDS
            && needed.len() <= crate::MAX_QUERY_ROW_FIELDS;
        if selected_valid {
            for name in step.selected_fields() {
                if name.is_empty() {
                    selected_valid = false;
                    break;
                }
                if let Some((id, arc_name)) = needed
                    .iter()
                    .find(|(_, candidate)| candidate.as_ref() == name.as_str())
                {
                    selected_pairs.push((*id, (arc_name).clone()));
                } else {
                    selected_valid = false;
                    break;
                }
            }
        }
        selected_pairs.sort_by_key(|(id, _)| id.get());
        selected_pairs.dedup_by_key(|(id, _)| id.get());
        let selected_prevalidated =
            selected_valid && selected_pairs.len() == step.selected_fields().len();
        let point_key_predicate_indices = match step.access() {
            QueryAccessKind::Point { key_fields }
            | QueryAccessKind::DependentPointBatch { key_fields, .. }
            | QueryAccessKind::CandidateRootHydration { key_fields, .. } => {
                let mut indices = Vec::with_capacity(key_fields.len());
                let mut all_found = true;
                for key_field in key_fields {
                    if let Some(pos) = step.predicates().iter().position(|pred| {
                        pred.field() == key_field
                            && matches!(
                                pred.operator(),
                                QueryPredicateOperator::Equal | QueryPredicateOperator::In
                            )
                    }) {
                        indices.push(pos);
                    } else {
                        all_found = false;
                        break;
                    }
                }
                all_found.then_some(indices)
            }
            _ => None,
        };
        let partition_predicate_index = find_partition_predicate_index(program, step);
        let mut sorted_arcs: Vec<Arc<str>> =
            needed.iter().map(|(_, name)| (name).clone()).collect();
        sorted_arcs.sort_unstable();
        let needed_to_name_pos = needed
            .iter()
            .map(|(_, name)| {
                sorted_arcs
                    .binary_search_by(|candidate| candidate.as_ref().cmp(name.as_ref()))
                    .unwrap_or(0)
            })
            .collect::<Vec<_>>();
        let predicate_positions = step
            .predicates()
            .iter()
            .map(|pred| {
                sorted_arcs
                    .binary_search_by(|candidate| candidate.as_ref().cmp(pred.field()))
                    .ok()
            })
            .collect::<Option<Vec<usize>>>();
        let field_names: Arc<[Arc<str>]> = sorted_arcs.into();
        let empty_fields = Arc::new(BTreeMap::new());
        let has_lossy_index_predicate = step_has_lossy_index_predicate(step);
        let lineage = program.contract().lineage().clone();
        let lineage_rule = program
            .internal_lineage_materialization()
            .and_then(|mat| mat.entity_rule(step.internal_entity_id()).cloned());
        Self {
            entity,
            lineage,
            lineage_rule,
            needed,
            field_names,
            needed_to_name_pos,
            empty_fields,
            selected_prevalidated,
            point_key_predicate_indices,
            partition_predicate_index,
            predicate_positions,
            has_lossy_index_predicate,
        }
    }

    /// Resolves null fill for a complete record. When policy admitted the row
    /// from a projection, the record must carry the same writer binding.
    fn resolve_admitted_null_fill<'a>(
        &'a self,
        record: &riffdb_storage_api::StoredEntityRecordV1,
        admitted: Option<&riffdb_storage_api::DurableKeySchemaBindingV1>,
    ) -> Result<&'a [FieldId], StorageError> {
        if admitted.is_some_and(|admitted| admitted != record.schema_binding()) {
            return Err(invariant());
        }
        self.resolve_null_fill_for_binding(record.schema_binding())
    }

    fn resolve_null_fill_for_binding<'a>(
        &'a self,
        binding: &riffdb_storage_api::DurableKeySchemaBindingV1,
    ) -> Result<&'a [FieldId], StorageError> {
        if binding.lineage() != &self.lineage {
            return Err(invariant());
        }
        match &self.lineage_rule {
            Some(rule) => rule
                .null_fill_for_writer(binding.contract_version(), binding.bundle_hash())
                .ok_or_else(invariant),
            None => Ok(&[]),
        }
    }

    fn materialize_with_null_fill(
        &self,
        record: &riffdb_storage_api::StoredEntityRecordV1,
        null_fill: &[FieldId],
    ) -> Result<QueryRow, StorageError> {
        let requested: Vec<FieldId> = self.needed.iter().map(|(field_id, _)| *field_id).collect();
        let normalized = riffdb_query_ir::normalize_absent_fields_v1(
            record.fields().fields(),
            &requested,
            null_fill,
        )
        .map_err(|_| invariant())?;
        let mut values = vec![CanonicalValue::Null; self.needed.len()];
        for (idx, (_, value)) in normalized.into_iter().enumerate() {
            values[self.needed_to_name_pos[idx]] = value;
        }
        QueryRow::from_lazy_values(
            (self.entity).clone(),
            (self.empty_fields).clone(),
            (self.field_names).clone(),
            values.into(),
            self.selected_prevalidated,
        )
        .ok_or_else(limit_exceeded)
    }
}

fn expected_index_schema_binding_v1(
    program: &QueryAccessProgramV1,
    step: &QueryAccessStep,
    index_id: riffdb_types::IndexId,
) -> Result<Option<DurableIndexSchemaBindingV1>, StorageError> {
    let descriptor = step
        .internal_operational_index_descriptor()
        .ok_or_else(invariant)?;
    Ok(descriptor.index_layout_epoch().map(|epoch| {
        DurableIndexSchemaBindingV1::new(
            program.contract().lineage().clone(),
            step.internal_entity_id(),
            index_id,
            IndexLayoutEpoch::new(epoch),
        )
    }))
}

fn lookup_index_lineage_rule_v1(
    program: &QueryAccessProgramV1,
    entity_id: EntityTypeId,
    index_id: riffdb_types::IndexId,
) -> Option<&QueryIndexLineageRuleV1> {
    program
        .internal_lineage_materialization()
        .and_then(|mat| mat.entity_rule(entity_id))
        .and_then(|rule| rule.index_rule(index_id))
}

fn validate_index_entry_binding_v1(
    entry: &riffdb_storage_api::StoredIndexEntryV2,
    expected_lineage: &ContractLineage,
    expected_entity: EntityTypeId,
    expected_index: riffdb_types::IndexId,
    expected_exact: Option<&DurableIndexSchemaBindingV1>,
    lineage_rule: Option<&QueryIndexLineageRuleV1>,
    require_cover: bool,
) -> Result<bool, StorageError> {
    if let Some(legacy) = entry.legacy_key_binding() {
        if legacy.lineage() != expected_lineage || entry.key().index_id() != expected_index {
            return Err(invariant());
        }
        return Ok(true);
    }
    let actual = entry.schema_binding();
    if let Some(expected) = expected_exact {
        if actual == expected {
            return Ok(true);
        }
        if actual.lineage() == expected_lineage
            && actual.entity_type_id() == expected_entity
            && actual.index_id() == expected_index
            && lineage_rule.is_some_and(|rule| {
                let epoch = actual.index_layout_epoch().as_non_zero();
                if require_cover {
                    rule.allows_cover_epoch(epoch)
                } else {
                    rule.allows_key_epoch(epoch)
                }
            })
        {
            return Ok(false);
        }
        return Err(invariant());
    }
    if actual.lineage() != expected_lineage
        || actual.entity_type_id() != expected_entity
        || actual.index_id() != expected_index
    {
        return Err(invariant());
    }
    Ok(true)
}

fn validate_covered_fields_v1(
    covered: &[(FieldId, CanonicalValue)],
    expected_cover_ids: &[FieldId],
    exact_cover: bool,
) -> Result<(), StorageError> {
    if exact_cover {
        if covered.len() != expected_cover_ids.len()
            || covered
                .iter()
                .zip(expected_cover_ids.iter())
                .any(|((actual, _), expected)| actual != expected)
        {
            return Err(invariant());
        }
        return Ok(());
    }
    if covered.len() < expected_cover_ids.len()
        || expected_cover_ids.iter().any(|expected| {
            covered
                .binary_search_by_key(expected, |(id, _)| *id)
                .is_err()
        })
    {
        return Err(invariant());
    }
    Ok(())
}

fn extract_covered_field_v1(
    covered: &[(FieldId, CanonicalValue)],
    exact_position: usize,
    field_id: FieldId,
    exact_cover: bool,
) -> Result<CanonicalValue, StorageError> {
    if exact_cover {
        covered
            .get(exact_position)
            .map(|(_, value)| value.clone())
            .ok_or_else(invariant)
    } else {
        covered
            .binary_search_by_key(&field_id, |(id, _)| *id)
            .ok()
            .and_then(|pos| covered.get(pos))
            .map(|(_, value)| value.clone())
            .ok_or_else(invariant)
    }
}

const MAX_CACHED_STORAGE_PROGRAM_PLANS: usize = 256;

pub(crate) struct CoveredScanPlan {
    pub(crate) expected_cover_ids: Arc<[FieldId]>,
    pub(crate) expected_binding_bytes: Option<Vec<u8>>,
    entity: Arc<str>,
    field_names: Arc<[Arc<str>]>,
    empty_fields: crate::SharedRowFieldMap,
    pub(crate) rows_valid: bool,
    pub(crate) selected_prevalidated: bool,
    pub(crate) predicate_positions: Option<Vec<usize>>,
    needs_entity_key: bool,
    pub(crate) page_needs_entity_key: bool,
    page_needed_positions: Vec<bool>,
    cover_positions: Vec<usize>,
    pub(crate) retain_index_components: Vec<bool>,
    pub(crate) cover_field_to_layout_pos: Vec<Option<usize>>,
    pub(crate) index_field_to_layout_pos: Vec<(usize, usize)>,
    pub(crate) entity_field_to_layout_pos: Vec<(usize, usize)>,
    all_retain_index_components: Vec<bool>,
    all_cover_field_to_layout_pos: Vec<Option<usize>>,
    all_index_field_to_layout_pos: Vec<(usize, usize)>,
    all_entity_field_to_layout_pos: Vec<(usize, usize)>,
    pub(crate) partition_predicate_index: Option<usize>,
    pub(crate) has_lossy_index_predicate: bool,
}

impl CoveredScanPlan {
    fn for_step(
        program: &QueryAccessProgramV1,
        step: &QueryAccessStep,
    ) -> Result<Option<Self>, StorageError> {
        let Some(layout) = step.covered_result_layout() else {
            return Ok(None);
        };
        let mut expected_cover_ids_vec = layout.internal_cover_field_ids().to_vec();
        expected_cover_ids_vec.sort_unstable();
        let expected_cover_ids: Arc<[FieldId]> = expected_cover_ids_vec.into();
        let entity = Arc::<str>::from(layout.entity());
        let field_names: Arc<[Arc<str>]> = layout
            .fields()
            .iter()
            .map(|field| Arc::<str>::from(field.name()))
            .collect::<Vec<_>>()
            .into();
        let rows_valid = !entity.is_empty()
            && field_names.len() <= crate::MAX_QUERY_ROW_FIELDS
            && !field_names.iter().any(|name| name.is_empty());
        let mut selected_pairs = Vec::with_capacity(step.selected_fields().len());
        let mut selected_valid =
            rows_valid && step.selected_fields().len() <= crate::MAX_QUERY_ROW_FIELDS;
        if selected_valid {
            for (idx, name) in step.selected_fields().iter().enumerate() {
                if name.is_empty() || step.selected_fields()[..idx].contains(name) {
                    selected_valid = false;
                    break;
                }
                if let Some((pos, arc_name)) = field_names
                    .iter()
                    .enumerate()
                    .find(|(_, f)| f.as_ref() == name.as_str())
                {
                    selected_pairs.push(((arc_name).clone(), pos));
                } else {
                    selected_valid = false;
                    break;
                }
            }
        }
        let selected_prevalidated =
            selected_valid && selected_pairs.len() == step.selected_fields().len();
        let predicate_positions = step
            .predicates()
            .iter()
            .map(|pred| {
                layout
                    .fields()
                    .binary_search_by(|field| field.name().cmp(pred.field()))
                    .ok()
            })
            .collect::<Option<Vec<usize>>>();
        let needs_entity_key = layout
            .fields()
            .iter()
            .any(|field| matches!(field.internal_source(), CoveredResultSourceV1::EntityKey(_)));
        let page_needed_positions = layout
            .fields()
            .iter()
            .map(|field| {
                let name = field.name();
                step.selected_fields()
                    .iter()
                    .any(|selected| selected == name)
                    || step.predicates().iter().any(|pred| pred.field() == name)
                    || program.steps().iter().any(|other| {
                        other.predicates().iter().any(|pred| match pred.value() {
                            riffdb_query_ir::QueryPredicateValue::BindingField {
                                binding,
                                field: ref_field,
                            }
                            | riffdb_query_ir::QueryPredicateValue::BindingFieldSet {
                                binding,
                                field: ref_field,
                            } => binding == step.binding() && ref_field == name,
                            _ => false,
                        }) || match other.access() {
                            QueryAccessKind::CandidateRootHydration {
                                key_fields, order, ..
                            } => order.iter().any(|term| {
                                term.field().split_once('.').is_some_and(
                                    |(binding, order_field)| {
                                        binding == step.binding()
                                            && (order_field == name
                                                || key_fields.last().is_some_and(|key| key == name))
                                    },
                                )
                            }),
                            _ => false,
                        }
                    })
            })
            .collect::<Vec<_>>();
        let page_needs_entity_key =
            layout
                .fields()
                .iter()
                .zip(&page_needed_positions)
                .any(|(field, &needed)| {
                    needed && matches!(field.internal_source(), CoveredResultSourceV1::EntityKey(_))
                });
        let cover_positions = layout
            .fields()
            .iter()
            .map(|field| match field.internal_source() {
                CoveredResultSourceV1::Cover => expected_cover_ids
                    .binary_search(&field.internal_field_id())
                    .map_err(|_| invariant()),
                CoveredResultSourceV1::IndexKey(_) | CoveredResultSourceV1::EntityKey(_) => {
                    Ok(usize::MAX)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        let index_component_count = step
            .internal_index_key_schema()
            .map_or(0, |schema| schema.components().len());
        let mut retain_index_components = vec![false; index_component_count];
        let mut cover_field_to_layout_pos = vec![None; expected_cover_ids.len()];
        let mut index_field_to_layout_pos = Vec::new();
        let mut entity_field_to_layout_pos = Vec::new();
        let mut all_retain_index_components = vec![false; index_component_count];
        let mut all_cover_field_to_layout_pos = vec![None; expected_cover_ids.len()];
        let mut all_index_field_to_layout_pos = Vec::new();
        let mut all_entity_field_to_layout_pos = Vec::new();
        for (layout_pos, (field, &cover_pos)) in
            layout.fields().iter().zip(&cover_positions).enumerate()
        {
            let page_needed = page_needed_positions
                .get(layout_pos)
                .copied()
                .unwrap_or(true);
            match field.internal_source() {
                CoveredResultSourceV1::IndexKey(idx) => {
                    let idx = usize::from(idx);
                    if let Some(slot) = all_retain_index_components.get_mut(idx) {
                        *slot = true;
                    }
                    all_index_field_to_layout_pos.push((idx, layout_pos));
                    if page_needed {
                        if let Some(slot) = retain_index_components.get_mut(idx) {
                            *slot = true;
                        }
                        index_field_to_layout_pos.push((idx, layout_pos));
                    }
                }
                CoveredResultSourceV1::EntityKey(idx) => {
                    all_entity_field_to_layout_pos.push((usize::from(idx), layout_pos));
                    if page_needed {
                        entity_field_to_layout_pos.push((usize::from(idx), layout_pos));
                    }
                }
                CoveredResultSourceV1::Cover => {
                    if let Some(slot) = all_cover_field_to_layout_pos.get_mut(cover_pos) {
                        *slot = Some(layout_pos);
                    }
                    if page_needed && let Some(slot) = cover_field_to_layout_pos.get_mut(cover_pos)
                    {
                        *slot = Some(layout_pos);
                    }
                }
            }
        }
        let expected_binding_bytes = step
            .internal_index_id()
            .and_then(|index_id| {
                expected_index_schema_binding_v1(program, step, index_id)
                    .ok()
                    .flatten()
            })
            .map(|binding| {
                riffdb_storage_api::proto_codec::encode_canonical_index_schema_binding_v1(&binding)
            });
        let partition_predicate_index = find_partition_predicate_index(program, step);
        let has_lossy_index_predicate = step_has_lossy_index_predicate(step);
        Ok(Some(Self {
            expected_cover_ids,
            expected_binding_bytes,
            entity,
            field_names,
            empty_fields: Arc::new(BTreeMap::new()),
            rows_valid,
            selected_prevalidated,
            predicate_positions,
            needs_entity_key,
            page_needs_entity_key,
            page_needed_positions,
            cover_positions,
            retain_index_components,
            cover_field_to_layout_pos,
            index_field_to_layout_pos,
            entity_field_to_layout_pos,
            all_retain_index_components,
            all_cover_field_to_layout_pos,
            all_index_field_to_layout_pos,
            all_entity_field_to_layout_pos,
            partition_predicate_index,
            has_lossy_index_predicate,
        }))
    }
}

struct PreparedStorageStepPlan {
    binding: String,
    entity: String,
    materialize_plan: Option<Arc<RowMaterializePlan>>,
    covered_plan: Option<Arc<CoveredScanPlan>>,
}

struct PreparedStorageProgramPlans {
    steps: Vec<PreparedStorageStepPlan>,
}

type PreparedProgramCacheKey = (QueryPlanIdentity, Option<ContractBundleHash>);

fn prepared_storage_program_plans(
    program: &QueryAccessProgramV1,
) -> Arc<PreparedStorageProgramPlans> {
    std::thread_local! {
        static CACHE: std::cell::RefCell<BTreeMap<PreparedProgramCacheKey, Arc<PreparedStorageProgramPlans>>> =
            const { std::cell::RefCell::new(BTreeMap::new()) };
    }
    static SHARED_CACHE: std::sync::OnceLock<
        std::sync::RwLock<BTreeMap<PreparedProgramCacheKey, Arc<PreparedStorageProgramPlans>>>,
    > = std::sync::OnceLock::new();
    let cache_key = (
        program.identity(),
        program
            .internal_lineage_materialization()
            .map(QueryLineageMaterializationV1::terminal_bundle_hash),
    );
    if let Some(plan) = CACHE.with(|cache| cache.try_borrow().ok()?.get(&cache_key).cloned()) {
        return plan;
    }
    let shared = SHARED_CACHE.get_or_init(|| std::sync::RwLock::new(BTreeMap::new()));
    if let Ok(guard) = shared.read()
        && let Some(plan) = guard.get(&cache_key).cloned()
    {
        drop(guard);
        CACHE.with(|cache| {
            if let Ok(mut local) = cache.try_borrow_mut() {
                if local.len() >= MAX_CACHED_STORAGE_PROGRAM_PLANS {
                    local.clear();
                }
                local.insert(cache_key, Arc::clone(&plan));
            }
        });
        return plan;
    }
    let mut entity_needed: BTreeMap<String, EntityNeededSpec> = BTreeMap::new();
    let steps = program
        .steps()
        .iter()
        .map(|step| {
            let materialize_plan = if let Some((entity, needed)) = entity_needed.get(step.entity())
            {
                Some(Arc::new(RowMaterializePlan::for_step_with_needed(
                    program,
                    step,
                    (entity).clone(),
                    (needed).clone(),
                )))
            } else if let Ok((entity, needed)) =
                RowMaterializePlan::build_entity_needed(program, step.entity())
            {
                entity_needed.insert(step.entity().to_owned(), (entity.clone(), needed.clone()));
                Some(Arc::new(RowMaterializePlan::for_step_with_needed(
                    program, step, entity, needed,
                )))
            } else {
                None
            };
            PreparedStorageStepPlan {
                binding: step.binding().to_owned(),
                entity: step.entity().to_owned(),
                materialize_plan,
                covered_plan: CoveredScanPlan::for_step(program, step)
                    .ok()
                    .flatten()
                    .map(Arc::new),
            }
        })
        .collect();
    let mut prepared = Arc::new(PreparedStorageProgramPlans { steps });
    if let Ok(mut guard) = shared.write() {
        if let Some(existing) = guard.get(&cache_key) {
            prepared = Arc::clone(existing);
        } else {
            if guard.len() >= MAX_CACHED_STORAGE_PROGRAM_PLANS {
                guard.clear();
            }
            guard.insert(cache_key, Arc::clone(&prepared));
        }
    }
    CACHE.with(|cache| {
        if let Ok(mut guard) = cache.try_borrow_mut() {
            if guard.len() >= MAX_CACHED_STORAGE_PROGRAM_PLANS {
                guard.clear();
            }
            guard.insert(cache_key, Arc::clone(&prepared));
        }
    });
    prepared
}

fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    let position = upper.iter().rposition(|byte| *byte != u8::MAX)?;
    upper[position] = upper[position].saturating_add(1);
    upper.truncate(position + 1);
    Some(upper)
}

pub(crate) fn map_storage_error(error: StorageError) -> QueryExecutionError {
    match storage_fault(&error) {
        QueryBackendFault::Unavailable => QueryExecutionError::BackendUnavailable,
        QueryBackendFault::StorageCorruption(cause) => {
            QueryExecutionError::StorageCorruption(cause)
        }
        QueryBackendFault::Integrity => QueryExecutionError::BackendIntegrity,
        QueryBackendFault::LimitExceeded => QueryExecutionError::BackendLimitExceeded,
        QueryBackendFault::HiddenWorkCeiling => QueryExecutionError::HiddenWorkCeiling,
    }
}

const fn storage_fault(error: &StorageError) -> QueryBackendFault {
    match error.kind() {
        StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown => {
            QueryBackendFault::Unavailable
        }
        StorageErrorKind::LimitExceeded => QueryBackendFault::LimitExceeded,
        StorageErrorKind::CorruptData => QueryBackendFault::StorageCorruption(
            riffdb_types::StorageCorruption::StoredRecordCorruption,
        ),
        StorageErrorKind::IncompatibleFormat
        | StorageErrorKind::InvariantViolation
        | StorageErrorKind::SequenceExhausted
        | StorageErrorKind::HistoryPruned
        | StorageErrorKind::SourceUnavailable
        | StorageErrorKind::RequestConflict => QueryBackendFault::Integrity,
    }
}

const fn invariant() -> StorageError {
    StorageError::new(StorageErrorKind::InvariantViolation, None)
}
const fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}
const fn limit_exceeded() -> StorageError {
    StorageError::new(StorageErrorKind::LimitExceeded, None)
}

/// Evaluate the ordinary policy kernel on admitted rows from one captured view.
/// Each row's scratch retires after its decision. The final owner holds only the proof.
#[doc(hidden)]
pub fn authorize_provider_projected_candidates_admitted_v1<
    R: riffdb_storage_api::ProviderPolicySourceReaderV1,
>(
    snapshot: &R,
    entity: EntityTypeId,
    candidates: &[EntityKey],
    policy: &PolicyScopedView,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<
    riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
        AuthorizedProjectedRowAdmissionV1,
    >,
    StorageError,
> {
    let unavailable = || StorageError::new(riffdb_storage_api::StorageErrorKind::Unavailable, None);
    if !policy.protects(entity) {
        let proof = policy
            .authorize_unprotected_projected_admission(entity)
            .map_err(map_projected_admission_error)?;
        let work = budget
            .reserve(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1 + 32 * 1024)
            .map_err(|_| unavailable())?;
        return work.settle_owned_value(proof).map_err(|_| unavailable());
    }
    if candidates.len() > MAX_PROJECTED_POLICY_OBSERVATIONS_V1 {
        return Err(limit_exceeded());
    }
    let mut maximum = riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1 + 32 * 1024;
    for key in candidates {
        let bytes = key
            .as_bytes()
            .len()
            .checked_mul(8)
            .and_then(|bytes| {
                bytes.checked_add(
                    8 * std::mem::size_of::<ProjectedPolicyCandidateObservationV1>() + 4096,
                )
            })
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(unavailable)?;
        maximum = maximum.checked_add(bytes).ok_or_else(unavailable)?;
    }
    // The bounded lookup cache lives until proof settlement. Per-candidate
    // scratch and projected business values are released after each decision.
    const MAX_CACHED_RELATIONSHIPS: usize = 256;
    let mut work = budget.reserve(maximum).map_err(|_| unavailable())?;
    let mut relationship_cache = BTreeMap::new();
    let mut admission = policy
        .begin_projected_candidate_admission(entity, candidates.len())
        .map_err(map_projected_admission_error)?;
    let requested = policy.read_field_ids(entity);
    for key in candidates {
        let target = EntityTarget::new(entity, key.clone()).map_err(|_| invariant())?;
        let Some(row) = snapshot.read_provider_policy_fields_v1(&target, &requested, budget)?
        else {
            admission
                .observe_row::<StorageError, _>(key.clone(), None, |_| Ok(false))
                .map_err(map_projected_observation_error)?;
            continue;
        };
        let additional = policy
            .provider_work_bound_v1(
                entity,
                &row,
                work.inspection_scope().map_err(|_| unavailable())?,
            )
            .map_err(|_| unavailable())?;
        let _policy_work = budget.reserve(additional).map_err(|_| unavailable())?;
        admission
            .observe_row(key.clone(), Some(&row), |lookup| {
                let cache_key = RelationshipLookupCacheKey(lookup.clone());
                if let Some(exists) = relationship_cache.get(&cache_key) {
                    return Ok(*exists);
                }
                let exists = admitted_indexed_relationship_exists(snapshot, &cache_key.0, budget)?;
                if relationship_cache.len() < MAX_CACHED_RELATIONSHIPS {
                    // Admit the retained probe buffers and an upper bound for
                    // its tree node before transferring it into the cache.
                    let bytes = (cache_key.0.partition().as_bytes().len()
                        + cache_key.0.index_prefix().len()) as u64
                        * 4
                        + 4 * 1024;
                    work.absorb(budget.reserve(bytes).map_err(|_| unavailable())?)
                        .map_err(|_| unavailable())?;
                    relationship_cache.insert(cache_key, exists);
                }
                Ok(exists)
            })
            .map_err(map_projected_observation_error)?;
    }
    let proof = admission.finish();
    // Release query-local lookup scratch while its construction reservation
    // still covers it. Settlement retains only the returned admission proof.
    drop(relationship_cache);
    work.settle_owned_value(proof).map_err(|_| unavailable())
}

fn admitted_indexed_relationship_exists<R: riffdb_storage_api::ProviderPolicySourceReaderV1>(
    snapshot: &R,
    lookup: &AuthorizedIndexedRelationshipLookupV1,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<bool, StorageError> {
    let upper = exclusive_prefix_end(lookup.index_prefix()).ok_or_else(invariant)?;
    let limit = StorageScanLimit::new(
        u16::try_from(
            usize::try_from(MAX_QUERY_SCANNED_ROWS)
                .unwrap_or(usize::MAX)
                .min(riffdb_storage_api::MAX_SCAN_PAGE_ENTRIES),
        )
        .map_err(|_| limit_exceeded())?,
    )
    .ok_or_else(limit_exceeded)?;
    let mut after = None;
    let mut inspected = 0usize;
    loop {
        let request = SnapshotIndexRangeRequestV1::new(
            lookup.index_prefix().to_vec(),
            true,
            upper.clone(),
            false,
            SnapshotIndexDirectionV1::Forward,
            after.take(),
            limit,
        )
        .map_err(|_| invariant())?;
        let page = snapshot.read_provider_policy_index_range_v1(&request, budget)?;
        for entry in page.entries() {
            if inspected == usize::try_from(MAX_QUERY_SCANNED_ROWS).map_err(|_| limit_exceeded())? {
                return Err(limit_exceeded());
            }
            inspected = inspected.checked_add(1).ok_or_else(limit_exceeded)?;
            if entry.value().partition_key() == lookup.partition() {
                return Ok(true);
            }
        }
        let Some(next) = page.next_after() else {
            return Ok(false);
        };
        after = Some(next.as_bytes().to_vec());
    }
}

#[cfg(all(test, feature = "test-fixtures"))]
mod provider_policy_admission_tests {
    use super::*;
    use riffdb_storage_api::{
        ProviderPolicyIndexRangePageV1, ProviderPolicySourceReaderV1, SnapshotIndexRangePageV1,
    };
    use riffdb_types::exact_provider_budget_v1::{
        EXACT_PROVIDER_BUDGET_BYTES, ProviderAllocationOwner, ProviderBudget,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Source {
        reads: AtomicUsize,
        encoded: Vec<u8>,
    }
    impl ProviderPolicySourceReaderV1 for Source {
        fn read_provider_policy_fields_v1(
            &self,
            target: &EntityTarget,
            requested: &[FieldId],
            budget: &ProviderBudget,
        ) -> Result<Option<riffdb_storage_api::AdmittedProviderPolicyFieldsV1>, StorageError>
        {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if target.key().as_bytes().last() == Some(&2) {
                return Ok(None);
            }
            riffdb_storage_api::decode_provider_policy_fields_admitted_v1(
                &self.encoded,
                target,
                requested,
                budget,
            )
            .map(Some)
            .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))
        }
        fn read_provider_policy_index_range_v1(
            &self,
            _: &SnapshotIndexRangeRequestV1,
            _: &ProviderBudget,
        ) -> Result<ProviderAllocationOwner<ProviderPolicyIndexRangePageV1>, StorageError> {
            panic!("unprotected policy cannot request relationship evidence")
        }
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn admitted_policy_observations_refuse_before_reads_and_retain_only_exact_proof() {
        use riffdb_types::{
            ActorId, ActorKind, Audience, CapabilityId, CapabilityPrincipalFactsV1,
            ContractBundleHash, ContractLineage, ContractVersion, DatabaseId, EntityKeyBuilder,
            EntityVersion, Environment, TenantScope,
        };
        let bundle = riffdb_contract_compiler::compile_contract_source(
            r#"
contract PolicyBudget version 1 {
  entity Item {
    key (item_id: u64)
    field payload: string<262144>
  }
  aggregate Items {
    root Item
    partition_by item_id
    conflict_key (item_id)
  }
  row policy ItemRead on Item {
    allow read when true
  }
}
"#,
        )
        .unwrap();
        let entity_schema = &bundle.schema().entities()[0];
        let entity = entity_schema.id();
        let keys = (1..=2)
            .map(|value| {
                let mut key = EntityKeyBuilder::new(entity);
                key.push_u64(value).unwrap();
                key.finish().unwrap()
            })
            .collect::<Vec<_>>();
        let payload_field = entity_schema
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "payload")
            .unwrap()
            .id();
        let row = riffdb_types::CanonicalRecord::new(vec![(
            payload_field,
            CanonicalValue::string("x".repeat(262144)).unwrap(),
        )])
        .unwrap();
        let record = riffdb_storage_api::StoredEntityRecordV1::new(
            EntityTarget::new(entity, keys[0].clone()).unwrap(),
            EntityVersion::new(1).unwrap(),
            ContractVersion::new(1).unwrap(),
            riffdb_storage_api::DurableKeySchemaBindingV1::new(
                ContractLineage::new("PolicyBudget").unwrap(),
                ContractVersion::new(1).unwrap(),
                ContractBundleHash::from_bytes([2; 32]),
            ),
            row,
        )
        .unwrap();
        let source = Source {
            reads: AtomicUsize::new(0),
            encoded: riffdb_storage_api::encode_entity_record_v1(&record)
                .unwrap()
                .as_bytes()
                .to_vec(),
        };
        let principal = riffdb_auth::PrincipalFactBindingV1::new(
            CapabilityId::from_unix_milliseconds_and_random(1, [5; 10]).unwrap(),
            std::num::NonZeroU64::MIN,
            DatabaseId::from_unix_milliseconds_and_random(1, [1; 10]).unwrap(),
            Environment::new("test").unwrap(),
            ActorId::new("reader").unwrap(),
            ActorKind::Human,
            vec![Audience::new("test").unwrap()],
            TenantScope::Global,
            Timestamp::new(1, 0).unwrap(),
            Timestamp::new(100, 0).unwrap(),
            CapabilityPrincipalFactsV1::empty(),
        )
        .unwrap();
        let policy = PolicyScopedView::test_fixture(
            principal,
            bundle.row_policies().policies().to_vec(),
            bundle.schema(),
        )
        .unwrap();
        let budget = ProviderBudget::new();
        let occupied = budget
            .reserve(EXACT_PROVIDER_BUDGET_BYTES - budget.observation().unwrap().fixed_owner_bytes)
            .unwrap();
        assert_eq!(
            authorize_provider_projected_candidates_admitted_v1(
                &source, entity, &keys, &policy, &budget
            )
            .err()
            .unwrap()
            .kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(source.reads.load(Ordering::Relaxed), 0);
        drop(occupied);
        let proof = authorize_provider_projected_candidates_admitted_v1(
            &source, entity, &keys, &policy, &budget,
        )
        .unwrap();
        assert!(proof.admits(&keys[0]));
        assert!(!proof.admits(&keys[1]));
        assert!(proof.covers(entity, &keys.iter().cloned().collect()));
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        assert!(budget.observation().unwrap().owned_bytes < 32 * 1024);
        let alias = proof.clone();
        drop(proof);
        assert!(budget.observation().unwrap().owned_bytes > 0);
        drop(alias);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn projected_candidate_admission_deduplicates_identical_relationship_lookups() {
        use riffdb_auth::{
            AuthenticationClock, AuthenticationClockError, AuthenticationContext,
            CapabilityAuthenticator, CapabilityDigestKeyProvider, CapabilityReaderCurrentResolver,
            CredentialAuthenticator, NoopAuthenticationTelemetry, OpaqueCredential,
            RawCapabilityToken,
        };
        use riffdb_contract_compiler::compile_contract_source;
        use riffdb_policy::{
            ApplicationExportAuthorizationRequestV1, ApplicationExportDecisionV1,
            ApplicationExportPolicyOperationV1, AuthorizationClock, AuthorizationClockError,
            CurrentAuthorizer, NoopAuthorizationTelemetry, resolve_application_export_authority,
        };
        use riffdb_storage_api::{
            CapabilityLifecycleV1, CapabilityLookupResult, CapabilityReader, EncodedContentCharge,
            EncodedPageItem, StoredCapabilityRecordV1, StoredIndexEntryV2,
        };
        use riffdb_types::{
            ActorId, ActorKind, AdministrationSequence, ApplicationExportOperationId,
            ApplicationExportSelectionV1, ApplicationRoleHash, Audience,
            CapabilityApplicationExportGrantV1, CapabilityApplicationExportScopeV1,
            CapabilityExportGrantV1, CapabilityGrantV1, CapabilityId, CapabilityPermissionV1,
            CapabilityPermissionsV1, CapabilityPrincipalFactsV1, CapabilityRowPolicyBindingV1,
            CapabilityRowPolicyGrantV1, CapabilityRowPolicyOperationV1, CapabilityTokenDigest,
            ContractBundleHash, ContractVersion, DatabaseId, EntityVersion, Environment,
            PartitionScopeV1, RequestId, RowPolicyName, TenantScope,
        };
        use std::num::{NonZeroU16, NonZeroU64};

        struct FixedClock(Timestamp);
        impl AuthenticationClock for FixedClock {
            fn now(&self) -> Result<Timestamp, AuthenticationClockError> {
                Ok(self.0)
            }
        }
        impl AuthorizationClock for FixedClock {
            fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
                Ok(self.0)
            }
        }
        struct SingleCapabilityReader(StoredCapabilityRecordV1);
        impl CapabilityReader for SingleCapabilityReader {
            fn read_capability(
                &self,
                capability_id: CapabilityId,
            ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
                Ok((self.0.capability_id() == capability_id).then(|| self.0.clone()))
            }
            fn resolve_capability_digests(
                &self,
                candidates: &[CapabilityTokenDigest],
            ) -> Result<CapabilityLookupResult, StorageError> {
                if candidates.contains(&self.0.token_digest()) {
                    Ok(CapabilityLookupResult::Found(Box::new(self.0.clone())))
                } else {
                    Ok(CapabilityLookupResult::NotFound)
                }
            }
        }

        let contract_source = r#"
contract TeamPolicy version 1 {
  entity Organization {
    key (organization_id: uuid)
  }

  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field team_id: uuid
  }

  entity TeamMember {
    key (organization_id: uuid, team_id: uuid, subject_id: uuid)
    index by_team_subject (organization_id, team_id, subject_id)
  }

  aggregate Organizations {
    root Organization
    child Document
    child TeamMember
    partition_by organization_id
    conflict_key (organization_id)
  }

  row policy DocumentAccess on Document {
    allow read when exists TeamMember.by_team_subject(
      organization_id,
      team_id,
      principal.id,
    )
  }
}
"#;
        let bundle = compile_contract_source(contract_source).unwrap();
        let doc_schema = bundle
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Document")
            .unwrap();
        let doc_entity = doc_schema.id();
        let field_id = |name: &str| {
            doc_schema
                .record()
                .fields()
                .iter()
                .find(|field| field.name() == name)
                .unwrap()
                .id()
        };
        let doc_org_field = field_id("organization_id");
        let doc_id_field = field_id("document_id");
        let doc_team_field = field_id("team_id");
        let make_doc_row = |org: [u8; 16], doc: [u8; 16], team: [u8; 16]| {
            let mut fields = vec![
                (doc_org_field, CanonicalValue::Uuid(org)),
                (doc_id_field, CanonicalValue::Uuid(doc)),
                (doc_team_field, CanonicalValue::Uuid(team)),
            ];
            fields.sort_by_key(|(id, _)| *id);
            riffdb_types::CanonicalRecord::new(fields).unwrap()
        };
        let member_schema = bundle
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "TeamMember")
            .unwrap();
        let lineage = bundle.lineage().clone();
        let role = ApplicationRoleHash::from_bytes([0x44; 32]);
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(vec![CapabilityPermissionV1::ApplicationRoleIdentity(
                role,
            )])
            .unwrap(),
            Vec::new(),
            NonZeroU16::new(64).unwrap(),
            Vec::new(),
        )
        .unwrap()
        .with_row_policy(
            CapabilityRowPolicyGrantV1::new(
                role,
                CapabilityPrincipalFactsV1::empty(),
                vec![
                    CapabilityRowPolicyBindingV1::new(
                        lineage.clone(),
                        RowPolicyName::new("DocumentAccess").unwrap(),
                        doc_entity,
                        vec![CapabilityRowPolicyOperationV1::Read],
                    )
                    .unwrap(),
                ],
            )
            .unwrap(),
        )
        .unwrap()
        .with_export(
            CapabilityExportGrantV1::new(vec![
                CapabilityApplicationExportGrantV1::new(
                    lineage.clone(),
                    CapabilityApplicationExportScopeV1::PrincipalFiltered,
                    true,
                    false,
                    false,
                    false,
                )
                .unwrap(),
            ])
            .unwrap(),
        )
        .unwrap();

        let raw_token = b"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
        let key_doc = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
        let keys = CapabilityDigestKeyProvider::parse_document(key_doc).unwrap();
        let token = RawCapabilityToken::parse_canonical(raw_token).unwrap();
        let database_id = DatabaseId::from_unix_milliseconds_and_random(1, [0x11; 10]).unwrap();
        let environment = Environment::new("test").unwrap();
        let audience = Audience::new("test").unwrap();
        let record = StoredCapabilityRecordV1::from_stored_parts(
            CapabilityId::from_unix_milliseconds_and_random(1, [0x22; 10]).unwrap(),
            NonZeroU64::MIN,
            keys.current_digest(&token),
            database_id,
            environment.clone(),
            ActorId::new("01010101-0101-0101-0101-010101010101").unwrap(),
            ActorKind::Human,
            vec![audience.clone()],
            Timestamp::new(10, 0).unwrap(),
            Timestamp::new(1_000, 0).unwrap(),
            AdministrationSequence::first(),
            RequestId::from_unix_milliseconds_and_random(1, [0x33; 10]).unwrap(),
            grant,
            CapabilityLifecycleV1::Active,
        )
        .unwrap();
        let cap_reader = SingleCapabilityReader(record);
        let clock = FixedClock(Timestamp::new(100, 0).unwrap());
        let auth_ctx =
            AuthenticationContext::new(database_id, environment.clone(), audience.clone());
        let principal =
            CapabilityAuthenticator::new(&cap_reader, &keys, &clock, &NoopAuthenticationTelemetry)
                .authenticate(OpaqueCredential::new(raw_token), &auth_ctx)
                .unwrap();
        let resolver = CapabilityReaderCurrentResolver::new(&cap_reader);
        let authorizer = CurrentAuthorizer::new(
            &resolver,
            &clock,
            &NoopAuthorizationTelemetry,
            database_id,
            environment,
        );
        let export_req = ApplicationExportAuthorizationRequestV1::new(
            ApplicationExportOperationId::from_unix_milliseconds_and_random(1, [0x55; 10]).unwrap(),
            ApplicationExportSelectionV1::new(
                lineage.clone(),
                CapabilityApplicationExportScopeV1::PrincipalFiltered,
                true,
                false,
                false,
                false,
            )
            .unwrap(),
            ApplicationExportPolicyOperationV1::Page,
        );
        let ApplicationExportDecisionV1::Allow(export_proof) = authorizer
            .authorize_application_export(&principal, export_req)
            .unwrap()
        else {
            panic!("expected allow");
        };
        let riffdb_policy::ApplicationExportReadAuthorityV1::PolicyScoped(policy) =
            resolve_application_export_authority(&export_proof, &bundle).unwrap()
        else {
            panic!("expected policy-scoped export authority");
        };

        let org_uuid = [0xaa; 16];
        let team_allowed = [0x10; 16];
        let team_denied = [0x20; 16];
        let schema_binding = riffdb_storage_api::DurableKeySchemaBindingV1::new(
            lineage.clone(),
            ContractVersion::new(1).unwrap(),
            ContractBundleHash::from_bytes([7; 32]),
        );
        let mut records = BTreeMap::new();
        let mut candidate_keys = Vec::new();
        for index in 0..20_u8 {
            let doc_uuid = [index + 1; 16];
            let team_uuid = if index < 10 {
                team_allowed
            } else {
                team_denied
            };
            let key = doc_schema
                .primary_key()
                .encode_entity(&[
                    CanonicalValue::Uuid(org_uuid),
                    CanonicalValue::Uuid(doc_uuid),
                ])
                .unwrap();
            let row = make_doc_row(org_uuid, doc_uuid, team_uuid);
            let stored = riffdb_storage_api::StoredEntityRecordV1::new(
                EntityTarget::new(doc_entity, key.clone()).unwrap(),
                EntityVersion::new(1).unwrap(),
                ContractVersion::new(1).unwrap(),
                schema_binding.clone(),
                row,
            )
            .unwrap();
            records.insert(
                key.clone(),
                riffdb_storage_api::encode_entity_record_v1(&stored)
                    .unwrap()
                    .as_bytes()
                    .to_vec(),
            );
            candidate_keys.push((key, index < 10));
        }
        candidate_keys.sort_by(|left, right| left.0.cmp(&right.0));
        let ordered_keys = candidate_keys
            .iter()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();

        // Compute the exact index prefix for team_allowed so our mock index reader can match it.
        let allowed_probe_row = make_doc_row(org_uuid, [1; 16], team_allowed);
        let mut allowed_lookup = None;
        policy
            .decide_row_read(doc_entity, &allowed_probe_row, |lookup| {
                allowed_lookup = Some(lookup.clone());
                Ok::<bool, ()>(true)
            })
            .unwrap();
        let allowed_lookup = allowed_lookup.unwrap();
        let allowed_prefix = allowed_lookup.index_prefix().to_vec();

        let member_values = [
            CanonicalValue::Uuid(org_uuid),
            CanonicalValue::Uuid(team_allowed),
            CanonicalValue::Uuid([0x01; 16]),
        ];
        let member_key = member_schema
            .primary_key()
            .encode_entity(&member_values)
            .unwrap();
        let index_entry_key = member_schema.indexes()[0]
            .key_schema()
            .encode_index(&member_values, member_key)
            .unwrap();
        let member_index = &member_schema.indexes()[0];
        let member_index_epoch = riffdb_contract_ir::compute_index_layout_epoch_v1(
            bundle.schema(),
            member_schema,
            member_index,
        )
        .unwrap();
        let allowed_index_entry = StoredIndexEntryV2::new(
            index_entry_key,
            DurableIndexSchemaBindingV1::new(
                lineage,
                member_schema.id(),
                member_index.id(),
                IndexLayoutEpoch::new(member_index_epoch),
            ),
            riffdb_types::CanonicalRecord::new(Vec::new()).unwrap(),
            allowed_lookup.partition().clone(),
        )
        .unwrap();

        struct RelationshipCountingSource {
            entity_reads: AtomicUsize,
            relationship_reads: AtomicUsize,
            records: BTreeMap<EntityKey, Vec<u8>>,
            stored_records: BTreeMap<EntityKey, riffdb_storage_api::StoredEntityRecordV1>,
            allowed_prefix: Vec<u8>,
            allowed_index_entry: StoredIndexEntryV2,
        }
        impl ProviderPolicySourceReaderV1 for RelationshipCountingSource {
            fn read_provider_policy_fields_v1(
                &self,
                target: &EntityTarget,
                requested: &[FieldId],
                budget: &ProviderBudget,
            ) -> Result<Option<riffdb_storage_api::AdmittedProviderPolicyFieldsV1>, StorageError>
            {
                self.entity_reads.fetch_add(1, Ordering::Relaxed);
                let Some(encoded) = self.records.get(target.key()) else {
                    return Ok(None);
                };
                riffdb_storage_api::decode_provider_policy_fields_admitted_v1(
                    encoded, target, requested, budget,
                )
                .map(Some)
                .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))
            }
            fn read_provider_policy_index_range_v1(
                &self,
                request: &SnapshotIndexRangeRequestV1,
                budget: &ProviderBudget,
            ) -> Result<ProviderAllocationOwner<ProviderPolicyIndexRangePageV1>, StorageError>
            {
                self.relationship_reads.fetch_add(1, Ordering::Relaxed);
                let entries = if request.lower() == self.allowed_prefix.as_slice() {
                    let encoded =
                        riffdb_storage_api::encode_index_entry_v2(&self.allowed_index_entry)
                            .unwrap();
                    let decoded =
                        riffdb_storage_api::decode_provider_policy_index_entry_admitted_v1(
                            encoded.as_bytes(),
                            budget,
                        )
                        .unwrap();
                    vec![EncodedPageItem::new(
                        (*decoded).clone(),
                        EncodedContentCharge::new(encoded.as_bytes().len()).unwrap(),
                    )]
                } else {
                    Vec::new()
                };
                let page =
                    ProviderPolicyIndexRangePageV1::new_policy(request, entries, false).unwrap();
                let reservation = budget
                    .reserve(1024)
                    .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
                reservation
                    .commit_value(page)
                    .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))
            }
        }
        impl riffdb_storage_api::AuthoritativePointReader for RelationshipCountingSource {
            fn read_entity(
                &self,
                target: &EntityTarget,
            ) -> Result<Option<riffdb_storage_api::StoredEntityRecordV1>, StorageError>
            {
                self.entity_reads.fetch_add(1, Ordering::Relaxed);
                Ok(self.stored_records.get(target.key()).cloned())
            }
            fn read_stored_outcome(
                &self,
                _: &riffdb_storage_api::IdempotencyIdentity,
            ) -> Result<Option<riffdb_storage_api::StoredOutcomeV1>, StorageError> {
                unreachable!()
            }
            fn read_commit(
                &self,
                _: riffdb_types::CommitSequence,
            ) -> Result<Option<riffdb_storage_api::StoredCommitRecordV1>, StorageError>
            {
                unreachable!()
            }
            fn read_provenance(
                &self,
                _: riffdb_types::ProvenanceId,
            ) -> Result<Option<riffdb_storage_api::StoredProvenanceRecordV1>, StorageError>
            {
                unreachable!()
            }
            fn read_durable_event(
                &self,
                _: riffdb_types::EventId,
            ) -> Result<Option<riffdb_storage_api::StoredDurableEventV1>, StorageError>
            {
                unreachable!()
            }
        }
        impl riffdb_storage_api::AuthoritativeScanReader for RelationshipCountingSource {
            fn scan_index(
                &self,
                _: riffdb_storage_api::AuthoritativeIndexScanRequest,
            ) -> Result<riffdb_storage_api::AuthoritativeIndexScanPage, StorageError> {
                unreachable!()
            }
            fn scan_commits(
                &self,
                _: riffdb_storage_api::CommitScanRequest,
            ) -> Result<riffdb_storage_api::CommitScanPageV1, StorageError> {
                unreachable!()
            }
        }
        impl riffdb_storage_api::FilteredAuthoritativeScanReader for RelationshipCountingSource {
            fn scan_index_filtered(
                &self,
                _: riffdb_storage_api::FilteredAuthoritativeIndexScanRequest,
            ) -> Result<riffdb_storage_api::FilteredAuthoritativeIndexScanPage, StorageError>
            {
                unreachable!()
            }
        }
        impl riffdb_storage_api::SnapshotReader for RelationshipCountingSource {
            fn read_snapshot(
                &self,
                _: riffdb_storage_api::SnapshotRequest,
            ) -> Result<riffdb_storage_api::ReadSnapshot, StorageError> {
                unreachable!()
            }
        }
        impl riffdb_storage_api::SnapshotFenceReader for RelationshipCountingSource {
            fn application_frontier(
                &self,
            ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
                Ok(Some(riffdb_types::CommitSequence::first()))
            }
            fn index_epoch(
                &self,
                _: &riffdb_storage_api::PartitionIndexTarget,
            ) -> Result<u64, StorageError> {
                Ok(1)
            }
            fn scan_snapshot_index_range(
                &self,
                request: SnapshotIndexRangeRequestV1,
            ) -> Result<SnapshotIndexRangePageV1, StorageError> {
                self.relationship_reads.fetch_add(1, Ordering::Relaxed);
                let entries = if request.lower() == self.allowed_prefix.as_slice() {
                    vec![EncodedPageItem::new(
                        self.allowed_index_entry.clone(),
                        EncodedContentCharge::new(64).unwrap(),
                    )]
                } else {
                    Vec::new()
                };
                Ok(SnapshotIndexRangePageV1::new(&request, entries, false).unwrap())
            }
        }
        impl riffdb_storage_api::VectorObservationRepository for RelationshipCountingSource {
            fn read_vector_observation(
                &self,
                _: &riffdb_storage_api::VectorObservationTargetV1,
            ) -> Result<Option<riffdb_storage_api::VectorObservationCountsV1>, StorageError>
            {
                unreachable!()
            }
            fn read_vector_health_observation(
                &self,
                _: &riffdb_types::ContractLineage,
            ) -> Result<Option<riffdb_storage_api::VectorHealthObservationV1>, StorageError>
            {
                unreachable!()
            }
        }
        impl riffdb_storage_api::VectorEvidenceIndexRepository for RelationshipCountingSource {
            fn scan_vector_evidence_index(
                &self,
                _: &riffdb_storage_api::VectorEvidenceIndexScanRequestV1,
            ) -> Result<riffdb_storage_api::VectorEvidenceIndexPageV1, StorageError> {
                unreachable!()
            }
        }

        let stored_records = records
            .iter()
            .map(|(key, encoded)| {
                (
                    key.clone(),
                    riffdb_storage_api::decode_entity_record_v1(encoded)
                        .unwrap()
                        .value()
                        .clone(),
                )
            })
            .collect();
        let source = RelationshipCountingSource {
            entity_reads: AtomicUsize::new(0),
            relationship_reads: AtomicUsize::new(0),
            records,
            stored_records,
            allowed_prefix,
            allowed_index_entry,
        };
        let budget = ProviderBudget::new();
        let proof = authorize_provider_projected_candidates_admitted_v1(
            &source,
            doc_entity,
            &ordered_keys,
            &policy,
            &budget,
        )
        .unwrap();

        assert_eq!(source.entity_reads.load(Ordering::Relaxed), 20);
        assert_eq!(
            source.relationship_reads.load(Ordering::Relaxed),
            2,
            "20 candidate rows sharing 2 team relationships must perform 2 index range reads, not 20"
        );
        for (key, expected_allowed) in &candidate_keys {
            assert_eq!(proof.admits(key), *expected_allowed);
        }

        source.entity_reads.store(0, Ordering::Relaxed);
        source.relationship_reads.store(0, Ordering::Relaxed);
        let direct_proof =
            authorize_candidates(&source, doc_entity, &ordered_keys, &policy).unwrap();
        assert_eq!(source.entity_reads.load(Ordering::Relaxed), 20);
        assert_eq!(
            source.relationship_reads.load(Ordering::Relaxed),
            2,
            "authorize_candidates over OwnedSnapshotHandle must also deduplicate identical relationship lookups"
        );
        for (key, expected_allowed) in &candidate_keys {
            assert_eq!(direct_proof.admits(key), *expected_allowed);
        }
    }

    #[test]
    fn per_partition_caches_survive_unrelated_head_advance_and_invalidate_on_partition_change() {
        use riffdb_contract_compiler::compile_contract_source;
        use riffdb_query_compiler::compile_operational_query_family;
        use riffdb_query_ir::SymbolicCatalog;
        use riffdb_riffql_syntax::parse_query;
        use riffdb_storage_api::{
            EncodedContentCharge, EncodedPageItem, OwnedSnapshotReader, SnapshotIndexRangePageV1,
            StoredIndexEntryV2, StoredVectorEmbeddingWriteV1, VectorEvidenceIndexPageV1,
            VectorObservationCountsV1,
        };
        use riffdb_types::{
            CanonicalRecord, CommitSequence, EmbeddingMetadata, EntityKeyBuilder,
            PartitionKeyBuilder,
        };
        use std::num::NonZeroU16;
        use std::sync::atomic::AtomicUsize;

        const CONTRACT: &str = r#"
contract CacheBench version 1 {
  entity Invoice {
    key (org_id: uuid, invoice_id: string<32>)
    field amount: i64
    index by_org_inv (org_id, invoice_id) cover (amount)
  }
  aggregate Invoices {
    root Invoice
    partition_by org_id
    conflict_key (org_id, invoice_id)
  }
}
"#;
        const QUERY: &str = r#"
query CoveredInvoices($org_id: Invoice.org_id) {
    many invoices from Invoice
        where org_id == $org_id
        order by invoice_id asc
        take 10
    aggregate summary from invoices {
        sum(amount) as total_amount
    }
    return Found { summary: summary { total_amount } }
    outcomes Found
}
"#;

        let bundle = compile_contract_source(CONTRACT).expect("compile contract");
        let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
        let family =
            compile_operational_query_family(&parse_query(QUERY).expect("parse query"), &catalog)
                .expect("family");
        let program = family.members()[0].program();
        let step = &program.steps()[0];
        assert!(
            step.covered_result_layout().is_some(),
            "CoveredInvoices must compile with CoveredResultLayoutV1"
        );

        let org_uuid = [0x22_u8; 16];
        let entity_id = step.internal_entity_id();
        let index_id = step.internal_index_id().expect("index_id");
        let invoice_schema = bundle
            .schema()
            .entities()
            .iter()
            .find(|e| e.name() == "Invoice")
            .unwrap();
        let amount_field_id = invoice_schema
            .record()
            .fields()
            .iter()
            .find(|f| f.name() == "amount")
            .unwrap()
            .id();
        let invoice_index = &invoice_schema.indexes()[0];
        let index_layout_epoch = riffdb_contract_ir::compute_index_layout_epoch_v1(
            bundle.schema(),
            invoice_schema,
            invoice_index,
        )
        .unwrap();

        let partition_key = step
            .internal_partition_key_schema()
            .encode_partition(&[CanonicalValue::Uuid(org_uuid)])
            .expect("partition key");
        let entity_key = step
            .internal_entity_key_schema()
            .encode_entity(&[
                CanonicalValue::Uuid(org_uuid),
                CanonicalValue::string("inv-01").unwrap(),
            ])
            .expect("entity key");
        let index_key = step
            .internal_index_key_schema()
            .unwrap()
            .encode_index(
                &[
                    CanonicalValue::Uuid(org_uuid),
                    CanonicalValue::string("inv-01").unwrap(),
                ],
                entity_key.clone(),
            )
            .expect("index key");

        let index_schema_binding = DurableIndexSchemaBindingV1::new(
            program.contract().lineage().clone(),
            entity_id,
            index_id,
            IndexLayoutEpoch::new(index_layout_epoch),
        );
        let make_index_entry = move |amount: i64| {
            StoredIndexEntryV2::new(
                index_key.clone(),
                index_schema_binding.clone(),
                CanonicalRecord::new(vec![(amount_field_id, CanonicalValue::I64(amount))]).unwrap(),
                partition_key.clone(),
            )
            .unwrap()
        };

        let vec_lineage = ContractLineage::new("CacheBench").unwrap();
        let mut vec_part_builder = PartitionKeyBuilder::new(riffdb_types::AggregateTypeId::first());
        vec_part_builder.push_uuid(&org_uuid).unwrap();
        let vec_partition = vec_part_builder.finish().unwrap();
        let vec_field = FieldId::new(1).unwrap();
        let vec_obs_target = VectorObservationTargetV1::new(
            vec_lineage.clone(),
            vec_partition.clone(),
            entity_id,
            vec_field,
        );
        let vec_model = EmbeddingMetadata::new("bench-model", "v1").unwrap();

        let make_vec_entry = |doc_byte: u8, seq: u64| {
            let mut kb = EntityKeyBuilder::new(entity_id);
            kb.push_uuid(&org_uuid).unwrap();
            kb.push_uuid(&[doc_byte; 16]).unwrap();
            let ek = kb.finish().unwrap();
            let cs = CommitSequence::new(seq).unwrap();
            VectorEvidenceIndexEntryV1::from_parts(
                vec_obs_target.clone(),
                ek,
                cs,
                Some(cs),
                Some(StoredVectorEmbeddingWriteV1::new(cs, vec_model.clone())),
            )
            .unwrap()
        };

        struct CrossTenantMockState {
            head: AtomicU64,
            index_epoch: AtomicU64,
            covered_amount: AtomicU64,
            index_scans: AtomicUsize,
            vec_revision: AtomicU64,
            vec_scans: AtomicUsize,
            vec_entries: RwLock<Vec<VectorEvidenceIndexEntryV1>>,
            make_entry_fn: Box<dyn Fn(i64) -> StoredIndexEntryV2 + Send + Sync>,
            vec_obs_target: VectorObservationTargetV1,
        }

        struct CrossTenantMockStorage(Arc<CrossTenantMockState>);
        struct CrossTenantMockSnapshot(Arc<CrossTenantMockState>);

        impl OwnedSnapshotReader for CrossTenantMockStorage {
            type Snapshot<'a>
                = CrossTenantMockSnapshot
            where
                Self: 'a;
            fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
                Ok(CrossTenantMockSnapshot(Arc::clone(&self.0)))
            }
        }

        impl riffdb_storage_api::AuthoritativePointReader for CrossTenantMockSnapshot {
            fn read_entity(
                &self,
                _: &EntityTarget,
            ) -> Result<Option<riffdb_storage_api::StoredEntityRecordV1>, StorageError>
            {
                unreachable!("covered scan must not perform entity point reads")
            }
            fn read_stored_outcome(
                &self,
                _: &riffdb_storage_api::IdempotencyIdentity,
            ) -> Result<Option<riffdb_storage_api::StoredOutcomeV1>, StorageError> {
                unreachable!()
            }
            fn read_commit(
                &self,
                _: CommitSequence,
            ) -> Result<Option<riffdb_storage_api::StoredCommitRecordV1>, StorageError>
            {
                unreachable!()
            }
            fn read_provenance(
                &self,
                _: riffdb_types::ProvenanceId,
            ) -> Result<Option<riffdb_storage_api::StoredProvenanceRecordV1>, StorageError>
            {
                unreachable!()
            }
            fn read_durable_event(
                &self,
                _: EventId,
            ) -> Result<Option<StoredDurableEventV1>, StorageError> {
                unreachable!()
            }
        }
        impl riffdb_storage_api::AuthoritativeScanReader for CrossTenantMockSnapshot {
            fn scan_index(
                &self,
                _: riffdb_storage_api::AuthoritativeIndexScanRequest,
            ) -> Result<riffdb_storage_api::AuthoritativeIndexScanPage, StorageError> {
                unreachable!()
            }
            fn scan_commits(
                &self,
                _: riffdb_storage_api::CommitScanRequest,
            ) -> Result<riffdb_storage_api::CommitScanPageV1, StorageError> {
                unreachable!()
            }
        }
        impl riffdb_storage_api::FilteredAuthoritativeScanReader for CrossTenantMockSnapshot {
            fn scan_index_filtered(
                &self,
                _: riffdb_storage_api::FilteredAuthoritativeIndexScanRequest,
            ) -> Result<riffdb_storage_api::FilteredAuthoritativeIndexScanPage, StorageError>
            {
                unreachable!()
            }
        }
        impl riffdb_storage_api::SnapshotReader for CrossTenantMockSnapshot {
            fn read_snapshot(
                &self,
                _: riffdb_storage_api::SnapshotRequest,
            ) -> Result<riffdb_storage_api::ReadSnapshot, StorageError> {
                unreachable!()
            }
        }
        impl riffdb_storage_api::SnapshotFenceReader for CrossTenantMockSnapshot {
            fn application_frontier(&self) -> Result<Option<CommitSequence>, StorageError> {
                Ok(CommitSequence::new(self.0.head.load(Ordering::Relaxed)))
            }
            fn index_epoch(&self, _: &PartitionIndexTarget) -> Result<u64, StorageError> {
                Ok(self.0.index_epoch.load(Ordering::Relaxed))
            }
            fn scan_snapshot_index_range(
                &self,
                request: SnapshotIndexRangeRequestV1,
            ) -> Result<SnapshotIndexRangePageV1, StorageError> {
                self.0.index_scans.fetch_add(1, Ordering::Relaxed);
                let amt = self.0.covered_amount.load(Ordering::Relaxed) as i64;
                let entry = (self.0.make_entry_fn)(amt);
                Ok(SnapshotIndexRangePageV1::new(
                    &request,
                    vec![EncodedPageItem::new(
                        entry,
                        EncodedContentCharge::new(64).unwrap(),
                    )],
                    false,
                )
                .unwrap())
            }
        }
        impl riffdb_storage_api::VectorObservationRepository for CrossTenantMockSnapshot {
            fn read_vector_observation(
                &self,
                target: &VectorObservationTargetV1,
            ) -> Result<Option<VectorObservationCountsV1>, StorageError> {
                let rev = CommitSequence::new(self.0.vec_revision.load(Ordering::Relaxed)).unwrap();
                let count = self.0.vec_entries.read().unwrap().len() as u64;
                Ok(Some(
                    VectorObservationCountsV1::from_parts(
                        target.clone(),
                        count,
                        0,
                        Vec::new(),
                        rev,
                    )
                    .unwrap(),
                ))
            }
            fn read_vector_health_observation(
                &self,
                _: &ContractLineage,
            ) -> Result<Option<riffdb_storage_api::VectorHealthObservationV1>, StorageError>
            {
                unreachable!()
            }
        }
        impl riffdb_storage_api::VectorEvidenceIndexRepository for CrossTenantMockSnapshot {
            fn scan_vector_evidence_index(
                &self,
                _: &VectorEvidenceIndexScanRequestV1,
            ) -> Result<VectorEvidenceIndexPageV1, StorageError> {
                self.0.vec_scans.fetch_add(1, Ordering::Relaxed);
                let entries = self.0.vec_entries.read().unwrap().clone();
                Ok(
                    VectorEvidenceIndexPageV1::new(
                        &self.0.vec_obs_target,
                        entries,
                        None,
                        true,
                        128,
                    )
                    .unwrap(),
                )
            }
        }

        let state = Arc::new(CrossTenantMockState {
            head: AtomicU64::new(5),
            index_epoch: AtomicU64::new(2),
            covered_amount: AtomicU64::new(100),
            index_scans: AtomicUsize::new(0),
            vec_revision: AtomicU64::new(3),
            vec_scans: AtomicUsize::new(0),
            vec_entries: RwLock::new(vec![make_vec_entry(1, 3)]),
            make_entry_fn: Box::new(make_index_entry),
            vec_obs_target: vec_obs_target.clone(),
        });
        let executor = StorageQueryExecutor::new(CrossTenantMockStorage(Arc::clone(&state)));
        let policy = PolicyScopedView::test_unprotected_fixture([entity_id]);

        // 1. Covered scan cache: warm at head=5, epoch=2.
        let params = QueryParameters::checked(BTreeMap::from([(
            "org_id".to_owned(),
            CanonicalValue::Uuid(org_uuid),
        )]))
        .unwrap();
        let snap1 = executor
            .execute_operational_query_page(program, family.aggregates(), &params, None, &policy)
            .expect("first covered query");
        assert_eq!(state.index_scans.load(Ordering::Relaxed), 1);
        let extract_amount = |snap: &QueryOwnedSnapshot| -> i128 {
            match snap.fields().get("summary").unwrap() {
                crate::QueryResultValue::AggregateOne(row) => {
                    match row.fields().get("total_amount").unwrap() {
                        crate::QueryAggregateCell::ExactDecimal { coefficient, .. } => *coefficient,
                        other => panic!("unexpected total_amount {other:?}"),
                    }
                }
                other => panic!("unexpected summary {other:?}"),
            }
        };
        assert_eq!(extract_amount(&snap1), 100);

        // Unrelated cross-tenant commit advances head=5 -> 12 while Org A's index_epoch stays 2.
        state.head.store(12, Ordering::Relaxed);
        let snap2 = executor
            .execute_operational_query_page(program, family.aggregates(), &params, None, &policy)
            .expect("second covered query after unrelated commit");
        assert_eq!(
            state.index_scans.load(Ordering::Relaxed),
            1,
            "covered scan cache must hit across unrelated cross-tenant commits when index_epoch is unchanged"
        );
        assert_eq!(extract_amount(&snap2), 100);

        // Same-partition mutation bumps index_epoch=2 -> 3 and updates covered amount=100 -> 250.
        state.covered_amount.store(250, Ordering::Relaxed);
        state.index_epoch.store(3, Ordering::Relaxed);
        state.head.store(13, Ordering::Relaxed);
        let snap3 = executor
            .execute_operational_query_page(program, family.aggregates(), &params, None, &policy)
            .expect("third covered query after partition mutation");
        assert_eq!(
            state.index_scans.load(Ordering::Relaxed),
            2,
            "covered scan cache must invalidate immediately when partition index_epoch advances"
        );
        assert_eq!(extract_amount(&snap3), 250);

        // 2. Vector evidence cache: warm at head=13, revision=3.
        let vec_target = VectorInspectionTargetV1::new(
            vec_lineage,
            vec_partition,
            entity_id,
            vec_field,
            None,
            NonZeroU16::new(100).unwrap(),
        );
        let pages1 = executor
            .inspect_vector_evidence_bounded(&vec_target, 500, &policy)
            .expect("first vector inspect");
        assert_eq!(state.vec_scans.load(Ordering::Relaxed), 1);
        assert_eq!(pages1[0].frontier(), CommitSequence::new(13));
        assert_eq!(pages1[0].candidates().len(), 1);

        // Unrelated cross-tenant commit advances head=13 -> 25 while vec_revision stays 3.
        state.head.store(25, Ordering::Relaxed);
        let pages2 = executor
            .inspect_vector_evidence_bounded(&vec_target, 500, &policy)
            .expect("second vector inspect after unrelated commit");
        assert_eq!(
            state.vec_scans.load(Ordering::Relaxed),
            1,
            "vector evidence cache must hit across unrelated commits when partition revision is unchanged"
        );
        assert!(
            Arc::ptr_eq(pages1[0].candidates_shared(), pages2[0].candidates_shared()),
            "cache hit must preserve identical Arc candidates slice for PreparedUnprotectedAdmission"
        );
        assert_eq!(
            pages2[0].frontier(),
            CommitSequence::new(25),
            "cache hit must stamp the live application frontier onto returned evidence pages"
        );

        // Same-partition vector mutation bumps vec_revision=3 -> 26 and adds a 2nd doc.
        state
            .vec_entries
            .write()
            .unwrap()
            .push(make_vec_entry(2, 26));
        state.vec_revision.store(26, Ordering::Relaxed);
        state.head.store(26, Ordering::Relaxed);
        let pages3 = executor
            .inspect_vector_evidence_bounded(&vec_target, 500, &policy)
            .expect("third vector inspect after partition mutation");
        assert_eq!(
            state.vec_scans.load(Ordering::Relaxed),
            2,
            "vector evidence cache must invalidate immediately when partition revision advances"
        );
        assert_eq!(pages3[0].frontier(), CommitSequence::new(26));
        assert_eq!(pages3[0].candidates().len(), 2);
    }
}
