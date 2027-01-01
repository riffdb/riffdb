#![expect(
    clippy::expect_used,
    reason = "validated application transactions retain their nonempty command and canonical state components"
)]

//! Redb application admission and atomic command transactions.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU16;
use std::sync::Arc;

use redb::ReadableTable;
use riffdb_storage_api::{
    AbandonedCandidate, AdmissionLookupResultV1, AdmissionRepository, AdmissionRequestV1,
    AdmissionResultV1, AffectedEpochCurrentState, AffectedEpochCurrentStateBuilder,
    AffectedIndexEpochTargets, ApplicationCommandTransactionPort, ApplicationSequenceAllocator,
    AssignedCommandSequence, AtomicCommandRecordSet, AuditedCommittedBatchV1,
    AuditedExecutionFailureV1, CandidateAdmissionResult, CandidateCapacityResult,
    CandidateStartResult, CandidateValidationRejection, CommandAdmissionExpectationV1,
    CommandCandidateAdmission, CommandCandidateAffectedEpochRead, CommandCandidateAwaitingCapacity,
    CommandCandidateAwaitingValidation, CommandCandidateCapacityReserved,
    CommandCandidateSequenceAssigned, CommandCandidateStateRead, CommandDerivedIndexKindV1,
    CommandDerivedIndexManifestEntryV1, CommandDerivedMemberV1, CommandSegmentDigestV1,
    CommandSegmentManifestV1, CommandWriteSetPlanV1, CommitIntent, CommittedBatchV1,
    CommittedEntityTransitionV1, CurrentIndexGenerationObservation, CurrentRangeObservation,
    DeferredCommandEpoch, DeferredCommandEpochPort, DeferredNonEmptyCommandBatch,
    DetachedCommandGroupBatch, DetachedCommandRecordV1, DetachedCommandReservationV1,
    DurabilityMode, EmptyCommandBatch, EntityChainHeadV1, EntityChainStateV1, EntityObservation,
    EntityObservationPosition, EntityTarget, ExecutionFailureAdmissionRechecked,
    ExecutionFailureAdmissionResult, ExecutionFailureAwaitingDecision,
    ExecutionFailureTransitionPort, ExecutionFailureTransitionRequestV1, IdempotencyIdentity,
    IdempotencyIdentityKey, IdempotencyLookupCandidatesV1, IndexEntryMutationV1,
    IndexEpochPosition, IndexRangeEntry, IndexRangeTarget, MAX_INDEX_SCAN_INSPECTED_ENTRIES,
    NonEmptyCommandBatch, PartitionIndexTarget, ProvenanceIdCollision, ReadDependencies,
    ReadSnapshot, ReadSnapshotBuilder, SnapshotRequest, StagedBatchMetrics,
    StagedCommandAuditLinkEvidenceV1, StagedCommandEvidenceV1, StorageError, StorageErrorKind,
    StorageValueError, StoredAdmissionStateV1, StoredCommandCapsuleV2, StoredCommandSegmentV1,
    StoredEventRouteV1, StoredExecutionFailedV1, StoredIndexEpochV1, StoredOutboxIntentV1,
    StoredOutcomeV1, StoredPendingAdmissionV1, StoredVectorEvidenceV1,
    TransactionCurrentPolicyLookupV1, TransactionCurrentPolicyRequestV1,
    TransactionCurrentPolicyStateV1, TransactionCurrentState, TransactionCurrentStateBuilder,
    TransactionCurrentVectorEvidenceV1, TransactionLocalCommandBatch, UniqueIndexOccupancy,
    UniqueOccupancyKind, UnpublishedAuditedBatchV1, ValidationReadRequest,
    VectorEvidenceIndexEntryV1, VectorEvidenceIndexPageV1, VectorEvidenceIndexRepository,
    VectorEvidenceIndexScanRequestV1, VectorEvidenceReadRequestV1, VectorHealthObservationV1,
    VectorObservationRepository, VectorObservationTargetV1, encode_capsule_command_record_set_v1,
};
use riffdb_types::{CommitSequence, IndexEntryKey, ProvenanceId};

use crate::administration::{
    StagedCommandAuditRecordsV1, stage_command_service_audit_group_in_write,
    stage_service_audit_group_in_write,
};
use crate::codec::{
    IdempotencyRecordV1, decode_application_sequence_allocator_v1, decode_capability_record_v1,
    decode_database_identity_v1, decode_entity_record_v1, decode_history_incarnation_v1,
    decode_idempotency_record_v1, decode_index_entry_v2, decode_index_epoch_v1,
    decode_pending_admission_v1, decode_vector_evidence_index_v1, decode_vector_evidence_v1,
    decode_vector_health_observation_v1, decode_vector_observation_v1, encode_commit_record_v1,
    encode_durable_event_v1, encode_event_route_v1, encode_execution_failed_v1,
    encode_outbox_intent_v1, encode_pending_admission_v1, encode_provenance_record_v1,
    encode_stored_outcome_v1, encode_vector_evidence_index_v1, encode_vector_health_observation_v1,
    encode_vector_observation_v1,
};
use crate::command_authority::{command_member_at, command_member_at_access};
use crate::error::{codec_error, precommit_storage_error, table_error};
use crate::hooks::RedbTestOperation;
use crate::journal::{JournalCodecError, JournalMutation, JournalTable};
use crate::keys::{
    decode_index_entry_key, decode_vector_evidence_index_key, encode_application_sequence_key,
    encode_audit_by_request_key, encode_audit_key, encode_contract_bundle_key, encode_entity_key,
    encode_event_key, encode_event_route_key, encode_idempotency_key, encode_index_entry_key,
    encode_partition_index_key, encode_provenance_key, encode_vector_evidence_index_key,
    encode_vector_evidence_key, encode_vector_health_observation_key,
    encode_vector_observation_key,
};
use crate::layout::{
    COMMITS, CONTRACT_BUNDLES, ENTITIES, EVENT_ROUTES, EVENTS, IDEMPOTENCY, IDEMPOTENCY_PENDING,
    INDEX_EPOCHS, META_APPLICATION_SEQUENCE, META_DATABASE_ID, META_HISTORY_INCARNATION, OUTBOX,
    PROVENANCE,
};
use crate::store::{RedbDurabilityEpoch, RedbOperationalPorts, RedbReadAccess, RedbWriteAccess};

type SelectionResumeMap = BTreeMap<Vec<u8>, (PartitionIndexTarget, Vec<u8>)>;

struct BatchCore {
    access: RedbWriteAccess,
    allocator: ApplicationSequenceAllocator,
    staged: Vec<StagedCommandEvidenceV1>,
    metrics: Option<StagedBatchMetrics>,
    /// The epoch's frame ledger: the epoch base plus every reserved command's
    /// frame bound; `None` for a write with no journal frame (ADR-0039
    /// Amendment 2 decision 3).
    frame_ledger: Option<crate::journal::CommandFrameLedger>,
    /// Exact observations already materialized inside this write transaction.
    /// Entries are updated synchronously after every staged post-image, so a
    /// cache hit is byte-for-byte equivalent to another redb transaction-local
    /// read without repeating its B-tree lookup and durable decode.
    entity_observations: BTreeMap<EntityTarget, EntityObservation>,
    entity_observation_bytes: BTreeMap<EntityTarget, Option<Vec<u8>>>,
    index_generations: BTreeMap<PartitionIndexTarget, IndexEpochPosition>,
    pending_index_generations: BTreeMap<PartitionIndexTarget, PendingIndexGenerationPostImage>,
    selection_resume_keys: std::cell::RefCell<SelectionResumeMap>,
    reserved_provenance_ids: BTreeSet<ProvenanceId>,
    capsule_extensions: Vec<Vec<riffdb_storage_api::IndexEpochAdvanceV1>>,
    capsule_entity_transitions: Vec<Vec<CommittedEntityTransitionV1>>,
    capsule_independent_mutations: Vec<Vec<riffdb_storage_api::AuthoritativeMutationV3>>,
    detached: Vec<DetachedRedbCandidate>,
    detached_index_generation_base: Option<BTreeMap<PartitionIndexTarget, IndexEpochPosition>>,
}

struct PendingIndexGenerationPostImage {
    initial: IndexEpochPosition,
    final_record: StoredIndexEpochV1,
    final_bytes: riffdb_storage_api::CanonicalStoredEnvelopeV1,
}

struct DetachedRedbCandidate {
    assignment: AssignedCommandSequence,
    intent: Box<CommitIntent>,
    write_plan: CommandWriteSetPlanV1,
}

impl BatchCore {
    fn open(ports: &RedbOperationalPorts) -> Result<Self, StorageError> {
        Self::open_with_access(ports.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )?)
    }

    fn open_with_access(access: RedbWriteAccess) -> Result<Self, StorageError> {
        let allocator = read_application_allocator(&access)?;
        let frame_ledger = access.command_frame_ledger()?;
        Ok(Self {
            access,
            allocator,
            staged: Vec::new(),
            metrics: None,
            frame_ledger,
            entity_observations: BTreeMap::new(),
            entity_observation_bytes: BTreeMap::new(),
            index_generations: BTreeMap::new(),
            pending_index_generations: BTreeMap::new(),
            selection_resume_keys: std::cell::RefCell::new(BTreeMap::new()),
            reserved_provenance_ids: BTreeSet::new(),
            capsule_extensions: Vec::new(),
            capsule_entity_transitions: Vec::new(),
            capsule_independent_mutations: Vec::new(),
            detached: Vec::new(),
            detached_index_generation_base: None,
        })
    }
}

fn consume_staged_command_evidence(
    staged: Vec<StagedCommandEvidenceV1>,
) -> (Vec<StoredOutcomeV1>, Vec<StagedCommandAuditLinkEvidenceV1>) {
    let mut outcomes = Vec::with_capacity(staged.len());
    let mut command_links = Vec::with_capacity(staged.len());
    for evidence in staged {
        let (outcome, command_link) = evidence.into_outcome_and_command_audit_link();
        outcomes.push(outcome);
        command_links.push(command_link);
    }
    (outcomes, command_links)
}

/// Replaces the duplicated successful-command views with one canonical capsule
/// and payload-free lookup locators before the owning transaction can commit.
/// The full rows staged earlier are transaction-private validation material;
/// no reader or recovery boundary can observe them.
/// A capsulated segment, its terminal audits, and the exact canonical bytes
/// written to its `COMMITS` row.
type CapsulatedCommandRows = (
    StoredCommandSegmentV1,
    Vec<riffdb_storage_api::StoredServiceAuditRecordV1>,
    Arc<[u8]>,
);

fn capsulate_command_rows(
    core: &mut BatchCore,
    command_links: Vec<StagedCommandAuditLinkEvidenceV1>,
    audit_records: Vec<StagedCommandAuditRecordsV1>,
) -> Result<CapsulatedCommandRows, StorageError> {
    let mut terminals = Vec::with_capacity(command_links.len());
    if audit_records.len() != command_links.len()
        || audit_records.len() != core.capsule_extensions.len()
        || audit_records.len() != core.capsule_entity_transitions.len()
        || audit_records.len() != core.capsule_independent_mutations.len()
    {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    let mut capsules = Vec::with_capacity(command_links.len());
    for ((((link, audit), index_generation_transitions), entity_transitions), mutations) in
        command_links
            .into_iter()
            .zip(audit_records)
            .zip(core.capsule_extensions.drain(..))
            .zip(core.capsule_entity_transitions.drain(..))
            .zip(core.capsule_independent_mutations.drain(..))
    {
        let (started, terminal, predecessor_administration) = audit.into_parts();
        let base = link
            .into_capsule(started, terminal.clone())
            .map_err(invariant_value)?;
        let capsule =
            riffdb_storage_api::StoredCommandCapsuleV2::from_base_with_entity_transitions(
                base,
                index_generation_transitions,
                entity_transitions,
            )
            .map_err(invariant_value)?;
        let prefix = riffdb_storage_api::CommandPrefixEvidenceV1::new(
            riffdb_types::DualFrontier::new(
                CommitSequence::new(capsule.commit_sequence().get() - 1),
                predecessor_administration,
            ),
            riffdb_types::DualFrontier::new(
                Some(capsule.commit_sequence()),
                Some(terminal.administration_sequence()),
            ),
            mutations,
        )
        .map_err(crate::changelog_v3_write::value_error)?;
        let capsule = capsule
            .with_prefix_evidence(prefix)
            .map_err(invariant_value)?;
        capsules.push(capsule);
        terminals.push(terminal);
    }
    let wire_version = riffdb_storage_api::command_segment_wire_version_v1(&capsules);
    let access = &core.access;
    // `ADR-0381` decisions 1 and 10: only a pinned compensation carries the
    // discriminator that selects the V8 compensation extension, and only a
    // catalog V3 store runs one.
    if capsules
        .iter()
        .any(|capsule| capsule.base().saga_compensation_audit_target().is_some())
    {
        access.require_catalog_v3_saga_rows()?;
    }
    let (capsules, prepared_capsules) =
        access.prepare_command_segment_capsules(capsules, wire_version)?;
    let segment = build_command_segment(access, capsules)?;
    let commit_key = encode_application_sequence_key(segment.first_commit_sequence());
    let (segment, encoded_segment, encoding_metrics) = match prepared_capsules {
        Some(prepared_capsules) => {
            riffdb_storage_api::seal_and_encode_command_segment_with_prepared_capsules_v1(
                segment,
                prepared_capsules,
            )
            .map_err(codec_error)?
        }
        None => riffdb_storage_api::seal_and_encode_command_segment_with_metrics_v1(segment)
            .map_err(codec_error)?,
    };
    let canonical: Arc<[u8]> = Arc::from(encoded_segment.as_bytes());
    if !access.put_command_segment_value(
        commit_key.to_vec(),
        encoded_segment,
        crate::history_stub::SegmentSummary::of(&segment)?,
        crate::command_locators::manifest_rows(&segment),
        segment.commands().len(),
        encoding_metrics.raw_envelope_bytes(),
    )? {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    Ok((segment, terminals, canonical))
}

/// Newest command segment's first sequence and digest in the writer's own
/// view (ADR-0420 decision 4), through the payload cache its own seeded
/// segment hits.
///
/// The newest segment's physical key is its first commit sequence, and a segment
/// holds at most `MAX_STAGED_COMMANDS` commands, so it lies within a bounded
/// window ending at the application frontier. That keeps this a window read
/// rather than the full-table scan bounded startup exists to remove.
pub(crate) fn last_command_segment(
    access: &RedbWriteAccess,
) -> Result<Option<(CommitSequence, riffdb_storage_api::CommandSegmentDigestV1)>, StorageError> {
    let allocator = read_application_allocator(access)?;
    let last = match allocator {
        ApplicationSequenceAllocator::Next(next) => {
            CommitSequence::new(next.get().saturating_sub(1))
        }
        ApplicationSequenceAllocator::Exhausted => CommitSequence::new(u64::MAX),
    };
    let Some(last) = last else {
        return Ok(None);
    };
    let window = u64::try_from(riffdb_storage_api::MAX_STAGED_COMMANDS)
        .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?
        .saturating_sub(1);
    let first = CommitSequence::new(last.get().saturating_sub(window).max(1))
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let start = encode_application_sequence_key(first);
    let mut end = encode_application_sequence_key(last).to_vec();
    end.push(0);
    let rows =
        access.read_command_range_reverse(JournalTable::Commits, start.as_slice(), &end, 1)?;
    let Some((key, value)) = rows.into_iter().next() else {
        return Ok(None);
    };
    Ok(crate::command_locator_read::segment_from_row(
        access,
        Some(access.locator_cache_scope()),
        &key,
        value.into_vec(),
    )?
    .map(|segment| (segment.first_commit_sequence(), segment.segment_digest())))
}

fn build_command_segment(
    access: &RedbWriteAccess,
    capsules: Vec<StoredCommandCapsuleV2>,
) -> Result<StoredCommandSegmentV1, StorageError> {
    let first = capsules
        .first()
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
        .commit_sequence();
    let database_id_row = access
        .read_command_value(JournalTable::Meta, META_DATABASE_ID.as_bytes())?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let database_id = *decode_database_identity_v1(&database_id_row)?.value();
    let history_incarnation_row = access
        .read_command_value(JournalTable::Meta, META_HISTORY_INCARNATION.as_bytes())?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let history_incarnation = *decode_history_incarnation_v1(&history_incarnation_row)?.value();

    let predecessor = last_command_segment(access)?.map(|(_, digest)| digest);
    let manifest = build_command_segment_manifest(&capsules, first)?;
    StoredCommandSegmentV1::new(
        database_id,
        history_incarnation,
        predecessor,
        capsules,
        manifest,
        CommandSegmentDigestV1::from_bytes([0; 32]),
    )
    .map_err(invariant_value)
}

pub(crate) fn build_command_segment_manifest(
    capsules: &[StoredCommandCapsuleV2],
    segment_first: riffdb_types::CommitSequence,
) -> Result<CommandSegmentManifestV1, StorageError> {
    let entry_capacity = capsules.iter().try_fold(0_usize, |count, capsule| {
        capsule
            .events()
            .len()
            .checked_mul(2)
            .and_then(|event_entries| count.checked_add(6 + event_entries))
    });
    let mut entries = Vec::with_capacity(
        entry_capacity.ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?,
    );
    for (ordinal, capsule) in capsules.iter().enumerate() {
        let command_ordinal =
            u16::try_from(ordinal).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
        let base = capsule.base();
        let identity = base
            .outcome()
            .identity()
            .storage_key()
            .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
        let command_entries = [
            (
                CommandDerivedIndexKindV1::Idempotency,
                CommandDerivedMemberV1::Command,
                encode_idempotency_key(&identity).to_vec(),
            ),
            (
                CommandDerivedIndexKindV1::Provenance,
                CommandDerivedMemberV1::Command,
                encode_provenance_key(base.provenance().provenance_id()).to_vec(),
            ),
            (
                CommandDerivedIndexKindV1::AuditSequence,
                CommandDerivedMemberV1::AuditStarted,
                encode_audit_key(base.started_audit().administration_sequence()).to_vec(),
            ),
            (
                CommandDerivedIndexKindV1::AuditSequence,
                CommandDerivedMemberV1::AuditTerminal,
                encode_audit_key(base.terminal_audit().administration_sequence()).to_vec(),
            ),
            (
                CommandDerivedIndexKindV1::AuditRequest,
                CommandDerivedMemberV1::AuditStarted,
                encode_audit_by_request_key(
                    base.started_audit().request_id(),
                    base.started_audit().administration_sequence(),
                )
                .to_vec(),
            ),
            (
                CommandDerivedIndexKindV1::AuditRequest,
                CommandDerivedMemberV1::AuditTerminal,
                encode_audit_by_request_key(
                    base.terminal_audit().request_id(),
                    base.terminal_audit().administration_sequence(),
                )
                .to_vec(),
            ),
        ];
        for (kind, member, exact_key) in command_entries {
            entries.push(
                CommandDerivedIndexManifestEntryV1::new(
                    kind,
                    member,
                    exact_key,
                    command_ordinal,
                    0,
                    segment_first,
                )
                .map_err(invariant_value)?,
            );
        }
        for (event_ordinal, event) in capsule.events().iter().enumerate() {
            let member_ordinal = u16::try_from(event_ordinal)
                .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
            for (kind, key) in [
                (
                    CommandDerivedIndexKindV1::EventRoute,
                    encode_event_route_key(base.commit().partition_hash(), event.event_id())
                        .to_vec(),
                ),
                (
                    CommandDerivedIndexKindV1::PendingOutbox,
                    encode_event_key(event.event_id()).to_vec(),
                ),
            ] {
                entries.push(
                    CommandDerivedIndexManifestEntryV1::new(
                        kind,
                        CommandDerivedMemberV1::Event,
                        key,
                        command_ordinal,
                        member_ordinal,
                        segment_first,
                    )
                    .map_err(invariant_value)?,
                );
            }
        }
    }
    entries.sort_unstable();
    CommandSegmentManifestV1::new(entries).map_err(invariant_value)
}

/// Empty redb command batch. This state has no commit operation.
pub struct RedbEmptyBatch {
    core: BatchCore,
}

/// Nonempty redb command batch holding one uncommitted engine transaction.
pub struct RedbNonEmptyBatch {
    core: BatchCore,
}

/// Candidate before exact pending-admission recheck.
pub struct RedbCandidateAdmission<P> {
    prior: P,
    intent: Box<CommitIntent>,
}

/// Candidate permitted to read transaction-current values.
pub struct RedbCandidateStateRead<P> {
    prior: P,
    intent: Box<CommitIntent>,
}

/// Candidate awaiting the coordinator's validation decision.
pub struct RedbCandidateAwaitingValidation<P> {
    prior: P,
    intent: Box<CommitIntent>,
}

/// Candidate permitted to read mutation-affected epochs.
pub struct RedbCandidateAffectedEpochRead<P> {
    prior: P,
    intent: Box<CommitIntent>,
    affected_targets: AffectedIndexEpochTargets,
}

/// Candidate holding complete transaction-current observations.
pub struct RedbCandidateAwaitingCapacity<P> {
    prior: P,
    intent: Box<CommitIntent>,
    affected_targets: AffectedIndexEpochTargets,
    affected_current: AffectedEpochCurrentState,
}

/// Candidate with capacity and provenance uniqueness reserved.
pub struct RedbCandidateCapacityReserved<P> {
    prior: P,
    intent: Box<CommitIntent>,
    write_plan: CommandWriteSetPlanV1,
}

/// Candidate owning a transaction-local, still-invisible sequence.
pub struct RedbCandidateSequenceAssigned<P> {
    prior: P,
    intent: Box<CommitIntent>,
    write_plan: CommandWriteSetPlanV1,
    assignment: AssignedCommandSequence,
}

/// Rechecked short pending-to-failure transition.
pub struct RedbExecutionFailureRechecked {
    access: RedbWriteAccess,
    request: ExecutionFailureTransitionRequestV1,
}

/// Pending-to-failure transition after current reads.
pub struct RedbExecutionFailureAwaitingDecision {
    access: RedbWriteAccess,
    request: ExecutionFailureTransitionRequestV1,
    current: TransactionCurrentState,
}

impl ApplicationCommandTransactionPort for RedbOperationalPorts {
    type EmptyBatch = RedbEmptyBatch;

    fn begin_empty_batch(&self) -> Result<Self::EmptyBatch, StorageError> {
        Ok(RedbEmptyBatch {
            core: BatchCore::open(self)?,
        })
    }

    fn await_write_headroom(
        &self,
        lane: riffdb_storage_api::WriteAdmissionLane,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<(), StorageError> {
        self.await_write_headroom(lane, wait)
    }
}

impl VectorObservationRepository for RedbOperationalPorts {
    fn read_vector_observation(
        &self,
        target: &VectorObservationTargetV1,
    ) -> Result<Option<riffdb_storage_api::VectorObservationCountsV1>, StorageError> {
        let key = encode_vector_observation_key(target)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        self.begin_composite_read()?
            .read_value(JournalTable::VectorObservations, &key)?
            .map(|bytes| decode_vector_observation_v1(&bytes).map(decoded_value))
            .transpose()
    }

    fn read_vector_health_observation(
        &self,
        lineage: &riffdb_types::ContractLineage,
    ) -> Result<Option<VectorHealthObservationV1>, StorageError> {
        let key = encode_vector_health_observation_key(lineage)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        self.begin_composite_read()?
            .read_value(JournalTable::VectorObservations, &key)?
            .map(|bytes| decode_vector_health_observation_v1(&bytes).map(decoded_value))
            .transpose()
    }
}

impl VectorEvidenceIndexRepository for RedbOperationalPorts {
    fn scan_vector_evidence_index(
        &self,
        request: &VectorEvidenceIndexScanRequestV1,
    ) -> Result<VectorEvidenceIndexPageV1, StorageError> {
        let prefix = crate::keys::encode_vector_evidence_index_prefix(request.target())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let upper = exclusive_prefix_end(&prefix)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let start = request
            .after()
            .map_or_else(
                || Ok(prefix.clone()),
                |after| crate::keys::encode_vector_evidence_index_key(request.target(), after),
            )
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let limit = usize::from(request.limit().get());
        let rows = self.begin_composite_read()?.read_range(
            JournalTable::VectorEvidenceIndex,
            &start,
            &upper,
            limit.saturating_add(2),
        )?;
        let mut entries = Vec::with_capacity(limit);
        let mut encoded_bytes = 0usize;
        let mut more = false;
        for (key, value) in rows {
            let (target, entity_key) = decode_vector_evidence_index_key(&key)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            if request.after().is_some_and(|after| after == &entity_key) {
                continue;
            }
            if entries.len() == limit {
                more = true;
                break;
            }
            let decoded = decode_vector_evidence_index_v1(&value)?;
            if decoded.value().target() != &target
                || decoded.value().entity_key() != &entity_key
                || &target != request.target()
            {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            encoded_bytes = encoded_bytes
                .checked_add(decoded.encoded_content_charge().get())
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
            entries.push(decoded.into_parts().0);
        }
        let continuation = more.then(|| {
            entries
                .last()
                .expect("non-exact page is nonempty")
                .entity_key()
                .clone()
        });
        VectorEvidenceIndexPageV1::new(
            request.target(),
            entries,
            continuation,
            !more,
            encoded_bytes,
        )
        .map_err(|error| match error {
            StorageValueError::LimitExceeded => storage_error(StorageErrorKind::LimitExceeded),
            _ => storage_error(StorageErrorKind::InvariantViolation),
        })
    }
}

impl DeferredCommandEpochPort for RedbOperationalPorts {
    type Epoch = RedbDurabilityEpoch;

    fn begin_deferred_command_epoch_within(
        &self,
        wait: &riffdb_storage_api::WriteAdmissionWait,
    ) -> Result<Self::Epoch, StorageError> {
        self.begin_deferred_epoch_within(wait)
    }
}

impl DeferredCommandEpoch for RedbDurabilityEpoch {
    type EmptyBatch = RedbEmptyBatch;
    type Fence = crate::store::RedbSubmittedCommandFence;

    fn begin_empty_batch(self) -> Result<Self::EmptyBatch, StorageError> {
        Ok(RedbEmptyBatch {
            core: BatchCore::open_with_access(self.begin_write()?)?,
        })
    }

    fn seal(self) -> Result<Self::Fence, StorageError> {
        self.seal()
    }
}

impl EmptyCommandBatch for RedbEmptyBatch {
    type Candidate = RedbCandidateAdmission<Self>;

    fn begin_candidate(self, intent: Box<CommitIntent>) -> Result<Self::Candidate, StorageError> {
        Ok(RedbCandidateAdmission {
            prior: self,
            intent,
        })
    }

    fn rollback(self) {}
}

impl TransactionLocalCommandBatch for RedbEmptyBatch {
    fn read_transaction_local_snapshot(
        &self,
        request: SnapshotRequest,
    ) -> Result<ReadSnapshot, StorageError> {
        read_transaction_local_snapshot(&self.core, request, None)
    }

    fn read_transaction_local_decided_snapshot(
        &self,
        request: SnapshotRequest,
        decider: &mut dyn riffdb_storage_api::SnapshotObservationDecider,
    ) -> Result<ReadSnapshot, StorageError> {
        read_transaction_local_snapshot(&self.core, request, Some(decider))
    }
}

impl NonEmptyCommandBatch for RedbNonEmptyBatch {
    type Candidate = RedbCandidateAdmission<Self>;

    fn metrics(&self) -> StagedBatchMetrics {
        self.core
            .metrics
            .expect("nonempty batch construction installs metrics")
    }

    fn begin_candidate(
        self,
        intent: Box<CommitIntent>,
    ) -> Result<CandidateStartResult<Self, Self::Candidate>, StorageError> {
        if usize::from(self.metrics().command_count().get())
            == riffdb_storage_api::MAX_STAGED_COMMANDS
        {
            return Ok(CandidateStartResult::BatchFull {
                prior: self,
                intent,
            });
        }
        Ok(CandidateStartResult::Started(RedbCandidateAdmission {
            prior: self,
            intent,
        }))
    }

    fn commit(mut self, durability: DurabilityMode) -> Result<CommittedBatchV1, StorageError> {
        if durability == DurabilityMode::Memory
            || self
                .core
                .staged
                .iter()
                .any(|evidence| evidence.outcome().durability_mode() != durability)
            // WP-608: ENTITY_CHAIN_HEADS are valid only when the corresponding
            // transition is retained in a canonical command capsule. This
            // storage-only completion path has no service-audit lifecycle from
            // which such a capsule can be built, so every entity-bearing batch
            // refuses while its transaction is still private.
            || self
                .core
                .capsule_entity_transitions
                .iter()
                .any(|transitions| !transitions.is_empty())
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let outcomes = materialize_uncapsulated_command_rows(
            &self.core.access,
            std::mem::take(&mut self.core.staged),
        )?;
        let committed = CommittedBatchV1::new(outcomes, durability).map_err(invariant_value)?;
        flush_index_generation_post_images(&mut self.core)?;
        stage_application_allocator(&self.core.access, self.core.allocator)?;
        verify_frame_reservation(&self.core)?;
        self.core
            .access
            .commit_for(RedbTestOperation::CommandBatch)?;
        crate::journal::record_commands_per_durable_flush(committed.outcomes().len());
        Ok(committed)
    }

    fn commit_with_service_audit_transitions(
        mut self,
        durability: DurabilityMode,
        transitions: Vec<riffdb_storage_api::CommandServiceAuditTransitionV1>,
    ) -> Result<AuditedCommittedBatchV1, StorageError> {
        if durability == DurabilityMode::Memory
            || self.core.staged.len() != transitions.len()
            || transitions.is_empty()
            || self
                .core
                .staged
                .iter()
                .any(|evidence| evidence.outcome().durability_mode() != durability)
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let (outcomes, command_links) =
            consume_staged_command_evidence(std::mem::take(&mut self.core.staged));
        let committed = CommittedBatchV1::new(outcomes, durability).map_err(invariant_value)?;
        let records = stage_command_service_audit_group_in_write(
            &self.core.access,
            transitions,
            &command_links,
        )?;
        let (segment, terminal_records, canonical) =
            capsulate_command_rows(&mut self.core, command_links, records)?;
        let segment_digest = segment.segment_digest();
        let audited = AuditedCommittedBatchV1::new(committed, terminal_records.clone())
            .map_err(invariant_value)?;
        let segment = Arc::new(segment);
        // The writer's own segment seeds the payload cache, so its next tail
        // lookup compares bytes instead of decoding (ADR-0420 decision 4).
        crate::command_locator_read::seed_payload(
            self.core.access.locator_cache_scope(),
            Arc::clone(&segment),
            canonical,
        )?;
        flush_index_generation_post_images(&mut self.core)?;
        stage_application_allocator(&self.core.access, self.core.allocator)?;
        verify_frame_reservation(&self.core)?;
        let selection_resume_keys = self.core.selection_resume_keys.take();
        let index_generations = std::mem::take(&mut self.core.index_generations);
        self.core
            .access
            .commit_for(RedbTestOperation::CommandBatch)?;
        record_committed_selection_resume_keys(
            segment_digest,
            &index_generations,
            &selection_resume_keys,
        );
        crate::journal::record_commands_per_durable_flush(audited.batch().outcomes().len());
        Ok(audited)
    }

    fn rollback(self) {}
}

/// Completes the storage-only non-audited batch path. Public application
/// commands always use the audited capsule path; this retained lower-level
/// conformance path restores the historical complete rows before its direct
/// durable boundary so it never commits dangling capsule locators.
fn materialize_uncapsulated_command_rows(
    access: &RedbWriteAccess,
    staged: Vec<StagedCommandEvidenceV1>,
) -> Result<Vec<StoredOutcomeV1>, StorageError> {
    let transaction = access.transaction()?;
    let mut outcomes = Vec::with_capacity(staged.len());
    let event_count = staged
        .iter()
        .map(|evidence| evidence.event_ids().len())
        .sum();
    let mut event_ids = Vec::with_capacity(event_count);
    let mut idempotency = transaction.open_table(IDEMPOTENCY).map_err(table_error)?;
    let mut provenances = transaction.open_table(PROVENANCE).map_err(table_error)?;
    let mut commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let mut events = transaction.open_table(EVENTS).map_err(table_error)?;
    let mut event_routes = transaction.open_table(EVENT_ROUTES).map_err(table_error)?;
    let mut outbox = transaction.open_table(OUTBOX).map_err(table_error)?;
    let mut journal = access.retains_journal_mutations().then(Vec::new);
    for evidence in staged {
        let (outcome, provenance, commit) = evidence.into_authority_parts();
        let sequence = commit.commit_sequence();
        let identity_key = identity_key(outcome.identity())?;
        let idempotency_key = encode_idempotency_key(&identity_key);
        let provenance_key = encode_provenance_key(provenance.provenance_id());

        let encoded_outcome = encode_stored_outcome_v1(&outcome)?;
        if idempotency
            .insert(idempotency_key, encoded_outcome.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(journal) = journal.as_mut() {
            journal.push(
                JournalMutation::put(
                    JournalTable::Idempotency,
                    idempotency_key.to_vec(),
                    encoded_outcome.as_bytes().to_vec(),
                )
                .map_err(journal_codec_error)?,
            );
        }

        let encoded_provenance = encode_provenance_record_v1(&provenance)?;
        if provenances
            .insert(provenance_key.as_slice(), encoded_provenance.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(journal) = journal.as_mut() {
            journal.push(
                JournalMutation::put(
                    JournalTable::Provenance,
                    provenance_key.to_vec(),
                    encoded_provenance.as_bytes().to_vec(),
                )
                .map_err(journal_codec_error)?,
            );
        }

        for event in commit.events() {
            let key = encode_event_key(event.event_id());
            let route_key = encode_event_route_key(commit.partition_hash(), event.event_id());
            let route = StoredEventRouteV1::new(
                event.event_id(),
                event.event_type_id(),
                event.event_hash(),
            );
            let intent = StoredOutboxIntentV1::new(event.clone());
            let encoded_event = encode_durable_event_v1(event)?;
            let encoded_route = encode_event_route_v1(route)?;
            let encoded_intent = encode_outbox_intent_v1(&intent)?;
            if events
                .insert(key.as_slice(), encoded_event.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
                || event_routes
                    .insert(route_key.as_slice(), encoded_route.as_bytes())
                    .map_err(precommit_storage_error)?
                    .is_some()
                || outbox
                    .insert(key.as_slice(), encoded_intent.as_bytes())
                    .map_err(precommit_storage_error)?
                    .is_some()
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            if let Some(journal) = journal.as_mut() {
                for (table, exact_key, value) in [
                    (JournalTable::Events, key.to_vec(), encoded_event.as_bytes()),
                    (
                        JournalTable::EventRoutes,
                        route_key.to_vec(),
                        encoded_route.as_bytes(),
                    ),
                    (
                        JournalTable::Outbox,
                        key.to_vec(),
                        encoded_intent.as_bytes(),
                    ),
                ] {
                    journal.push(
                        JournalMutation::put(table, exact_key, value.to_vec())
                            .map_err(journal_codec_error)?,
                    );
                }
            }
        }

        let encoded_commit = encode_commit_record_v1(&commit)?;
        let commit_key = encode_application_sequence_key(sequence);
        if commits
            .insert(commit_key.as_slice(), encoded_commit.as_bytes())
            .map_err(precommit_storage_error)?
            .is_some()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if let Some(journal) = journal.as_mut() {
            journal.push(
                JournalMutation::put(
                    JournalTable::Commits,
                    commit_key.to_vec(),
                    encoded_commit.as_bytes().to_vec(),
                )
                .map_err(journal_codec_error)?,
            );
        }
        event_ids.extend(provenance.event_ids());
        outcomes.push(outcome);
    }
    drop((
        idempotency,
        provenances,
        commits,
        events,
        event_routes,
        outbox,
    ));
    // ADR-0420 Amendment 1: each fresh standalone intent enters state 1 in
    // this transaction, outside capture; a journal stage derives its own.
    let pending_keys = event_ids
        .iter()
        .map(|event_id| encode_event_key(*event_id).to_vec())
        .collect::<Vec<_>>();
    transaction.derive_pending_intents(&pending_keys)?;
    if let Some(journal) = journal {
        access.record_journal_mutations(journal)?;
    }
    Ok(outcomes)
}

impl DeferredNonEmptyCommandBatch for RedbNonEmptyBatch {
    type Epoch = RedbDurabilityEpoch;

    fn apply_unpublished_with_service_audit_transitions(
        mut self,
        durability: DurabilityMode,
        transitions: Vec<riffdb_storage_api::CommandServiceAuditTransitionV1>,
    ) -> Result<Self::Epoch, StorageError> {
        if durability == DurabilityMode::Memory
            || self.core.staged.len() != transitions.len()
            || transitions.is_empty()
            || self
                .core
                .staged
                .iter()
                .any(|evidence| evidence.outcome().durability_mode() != durability)
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let metrics = self.metrics();
        let (outcomes, command_links) =
            consume_staged_command_evidence(std::mem::take(&mut self.core.staged));
        let records = stage_command_service_audit_group_in_write(
            &self.core.access,
            transitions,
            &command_links,
        )?;
        let (segment, terminals, canonical) =
            capsulate_command_rows(&mut self.core, command_links, records)?;
        let segment_digest = segment.segment_digest();
        let unpublished =
            UnpublishedAuditedBatchV1::new(outcomes, terminals).map_err(invariant_value)?;
        let segment = Arc::new(segment);
        // The writer's own segment seeds the payload cache, so its next tail
        // lookup compares bytes instead of decoding (ADR-0420 decision 4).
        crate::command_locator_read::seed_payload(
            self.core.access.locator_cache_scope(),
            Arc::clone(&segment),
            canonical,
        )?;
        flush_index_generation_post_images(&mut self.core)?;
        stage_application_allocator(&self.core.access, self.core.allocator)?;
        verify_frame_reservation(&self.core)?;
        let selection_resume_keys = self.core.selection_resume_keys.take();
        let index_generations = std::mem::take(&mut self.core.index_generations);
        let epoch = self.core.access.apply_unpublished(unpublished, metrics)?;
        record_committed_selection_resume_keys(
            segment_digest,
            &index_generations,
            &selection_resume_keys,
        );
        Ok(epoch)
    }
}

impl TransactionLocalCommandBatch for RedbNonEmptyBatch {
    fn read_transaction_local_snapshot(
        &self,
        request: SnapshotRequest,
    ) -> Result<ReadSnapshot, StorageError> {
        read_transaction_local_snapshot(&self.core, request, None)
    }

    fn read_transaction_local_decided_snapshot(
        &self,
        request: SnapshotRequest,
        decider: &mut dyn riffdb_storage_api::SnapshotObservationDecider,
    ) -> Result<ReadSnapshot, StorageError> {
        read_transaction_local_snapshot(&self.core, request, Some(decider))
    }
}

/// Row-policy evidence read in one batch's private transaction state.
struct BatchPolicyEvidence<'a>(&'a BatchCore);

impl riffdb_storage_api::SnapshotPolicyEvidence for BatchPolicyEvidence<'_> {
    fn read_policy_evidence(
        &mut self,
        request: &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
        transaction_current_policy_state(self.0, request)
    }
}

fn decode_transaction_local_selection_entry(
    physical_key: &[u8],
    encoded: &[u8],
    expected_partition: &riffdb_types::PartitionKey,
) -> Result<riffdb_storage_api::StoredIndexEntryV2, StorageError> {
    let key = decode_index_entry_key(physical_key)
        .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
    let decoded = decode_index_entry_v2(encoded)?;
    if decoded.value().key() != &key || decoded.value().partition_key() != expected_partition {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(decoded.into_parts().0)
}

fn read_transaction_local_indexed_selection(
    core: &BatchCore,
    request: SnapshotRequest,
    observed_through: Option<riffdb_types::CommitSequence>,
    mut decider: Option<&mut dyn riffdb_storage_api::SnapshotObservationDecider>,
    evidence: &mut dyn riffdb_storage_api::SnapshotPolicyEvidence,
) -> Result<ReadSnapshot, StorageError> {
    let corrupt = || storage_error(StorageErrorKind::CorruptData);
    let selection = request.indexed_selection().ok_or_else(corrupt)?.clone();
    let target = selection.range().clone();
    let prefix = target.prefix().as_bytes();
    let upper = exclusive_prefix_end(prefix).ok_or_else(corrupt)?;
    let epoch = core
        .index_generations
        .get(target.generation_target())
        .copied()
        .map_or_else(
            || epoch_position_from_access(&core.access, target.generation_target()),
            Ok,
        )?;
    let expected_partition = target.generation_target().partition_key();
    let filtered = decider
        .as_ref()
        .is_some_and(|decider| decider.filters_indexed_selection());

    let ceiling = decider.as_ref().map_or(
        riffdb_storage_api::MAX_SELECTION_POLICY_INSPECTIONS_V1,
        |decider| decider.remaining_selection_hidden_work(),
    );

    if selection.is_candidate_window() {
        let resolved = request
            .resolve_candidate_window()
            .map_err(materialization_value)?;
        let entry_limit = riffdb_storage_api::MAX_MUTATE_ANY_CANDIDATE_WINDOW_V1;
        let mut admitted = Vec::new();
        let mut passed_over = Vec::new();
        let mut hidden = 0usize;
        let mut start = prefix.to_vec();
        while admitted.len() < entry_limit
            && hidden < ceiling
            && start.as_slice() < upper.as_slice()
        {
            let read_limit = if filtered {
                (ceiling - hidden).min(entry_limit)
            } else {
                entry_limit - admitted.len()
            };
            let entries = core.access.read_command_range(
                JournalTable::SecondaryIndexes,
                &start,
                &upper,
                read_limit,
            )?;
            let count = entries.len();
            let last_key = entries.last().map(|(key, _)| key.to_vec());
            for (physical_key, encoded) in entries {
                let cand_entry = decode_transaction_local_selection_entry(
                    &physical_key,
                    &encoded,
                    expected_partition,
                )?;
                if filtered {
                    let cand_target = selection
                        .selected_target_from_index_key(cand_entry.key())
                        .map_err(|_| corrupt())?;
                    let obs = entity_observation_from_access(&core.access, &cand_target)?.0;
                    let EntityObservation::Present(record) = &obs else {
                        return Err(corrupt());
                    };
                    let decider_ref = decider.as_mut().ok_or_else(corrupt)?;
                    if decider_ref.decide_selection_candidate(record, true, evidence)?
                        == riffdb_storage_api::SnapshotRowVisibility::Visible
                    {
                        let entry = crate::reads::materialize_selection_entry(cand_entry)?;
                        selection
                            .validate_record(&entry, &obs)
                            .map_err(|_| corrupt())?;
                        admitted.push(entry);
                    } else {
                        hidden += 1;
                        passed_over.push((cand_target, record.entity_version()));
                    }
                } else {
                    admitted.push(crate::reads::materialize_selection_entry(cand_entry)?);
                }
                if admitted.len() == entry_limit || hidden == ceiling {
                    break;
                }
            }
            if count < read_limit || admitted.len() == entry_limit || hidden == ceiling {
                break;
            }
            start = last_key.ok_or_else(corrupt)?;
            start.push(0);
        }
        if hidden == ceiling {
            admitted.clear();
        }
        if let Some(decider) = decider.as_mut() {
            decider.charge_selection_hidden_work(hidden);
            if !admitted.is_empty() {
                passed_over.clear();
                decider.discard_passed_over_selection_candidates();
            }
            decider.begin(&resolved, evidence)?;
        }
        let mut snapshot =
            ReadSnapshotBuilder::new(&resolved, observed_through).map_err(materialization_value)?;
        if filtered {
            selection
                .reserve_protected_dependencies(&mut snapshot)
                .map_err(materialization_value)?;
        }
        for (target, version) in passed_over {
            snapshot
                .push_passed_over_selection_candidate(target, version)
                .map_err(materialization_value)?;
        }
        let mut range = snapshot
            .begin_range(target, epoch)
            .map_err(materialization_value)?;
        for entry in admitted {
            range.push_entry(entry).map_err(materialization_value)?;
        }
        range.finish().map_err(materialization_value)?;
        if let Some(decider) = decider.as_mut() {
            decider.finish(evidence)?;
        }
        return snapshot.finish().map_err(materialization_value);
    }

    let mut preloaded_selected: Option<EntityObservation> = None;
    let mut passed_over: Vec<(EntityTarget, riffdb_types::EntityVersion)> = Vec::new();
    let empty = decider
        .as_mut()
        .and_then(|decider| decider.reuse_empty_selection(&target, epoch, observed_through));
    let entry = if let Some(hidden) = empty {
        passed_over = hidden;
        None
    } else if ceiling == 0 {
        None
    } else if let Some(pinned) = selection.pinned_candidate() {
        let entries = core.access.read_command_range(
            JournalTable::SecondaryIndexes,
            pinned.key().as_bytes(),
            &upper,
            1,
        )?;
        let mut found = entries
            .into_iter()
            .next()
            .map(|(physical_key, encoded)| {
                decode_transaction_local_selection_entry(
                    &physical_key,
                    &encoded,
                    expected_partition,
                )
            })
            .transpose()?;
        found = found.filter(|entry| entry.key() == pinned.key());
        if found.is_some() && filtered {
            let cand_target = selection.selected_target(pinned).map_err(|_| corrupt())?;
            let obs = entity_observation_from_access(&core.access, &cand_target)?.0;
            let EntityObservation::Present(record) = &obs else {
                return Err(corrupt());
            };
            let decider_ref = decider.as_mut().ok_or_else(corrupt)?;
            if decider_ref.decide_selection_candidate(record, true, evidence)?
                == riffdb_storage_api::SnapshotRowVisibility::Visible
            {
                preloaded_selected = Some(obs);
            } else {
                decider_ref.charge_selection_hidden_work(1);
                passed_over.push((cand_target, record.entity_version()));
                found = None;
            }
        }
        let found = found
            .map(crate::reads::materialize_selection_entry)
            .transpose()?;
        let found = found.filter(|entry| entry == pinned);
        if let (Some(found), Some(obs)) = (&found, &preloaded_selected) {
            selection
                .validate_record(found, obs)
                .map_err(|_| corrupt())?;
        }
        found
    } else if filtered {
        let mut selected = None;
        let mut hidden = 0usize;
        let mut start = prefix.to_vec();
        let mut first_batch = true;
        while hidden < ceiling && start.as_slice() < upper.as_slice() {
            let read_limit = if first_batch {
                first_batch = false;
                1
            } else {
                (ceiling - hidden).min(16)
            };
            let entries = core.access.read_command_range(
                JournalTable::SecondaryIndexes,
                &start,
                &upper,
                read_limit,
            )?;
            let count = entries.len();
            let last_key = entries.last().map(|(key, _)| key.to_vec());
            for (physical_key, encoded) in entries {
                let cand_entry = decode_transaction_local_selection_entry(
                    &physical_key,
                    &encoded,
                    expected_partition,
                )?;
                let cand_target = selection
                    .selected_target_from_index_key(cand_entry.key())
                    .map_err(|_| corrupt())?;
                let obs = entity_observation_from_access(&core.access, &cand_target)?.0;
                let EntityObservation::Present(record) = &obs else {
                    return Err(corrupt());
                };
                let version = record.entity_version();
                let decider_ref = decider.as_mut().ok_or_else(corrupt)?;
                if decider_ref.decide_selection_candidate(record, true, evidence)?
                    == riffdb_storage_api::SnapshotRowVisibility::Visible
                {
                    let entry = crate::reads::materialize_selection_entry(cand_entry)?;
                    selection
                        .validate_record(&entry, &obs)
                        .map_err(|_| corrupt())?;
                    selected = Some(entry);
                    preloaded_selected = Some(obs);
                    break;
                }
                hidden += 1;
                drop(obs);
                passed_over.push((cand_target, version));
                if hidden == ceiling {
                    break;
                }
            }
            if selected.is_some() || count < read_limit || hidden == ceiling {
                break;
            }
            start = last_key.ok_or_else(corrupt)?;
            start.push(0);
        }
        decider
            .as_mut()
            .ok_or_else(corrupt)?
            .charge_selection_hidden_work(hidden);
        if selected.is_some() && !selection.retains_passed_over_on_selection() {
            passed_over.clear();
            decider
                .as_mut()
                .ok_or_else(corrupt)?
                .discard_passed_over_selection_candidates();
        }
        selected
    } else {
        let resume_key = core
            .selection_resume_keys
            .borrow()
            .get(prefix)
            .map(|(_, key)| key.clone())
            .or_else(|| lookup_committed_selection_resume_key(&core.access, epoch, prefix))
            .filter(|resume| resume.as_slice() > prefix && resume.as_slice() < upper.as_slice());
        let seek_start = resume_key.as_deref().unwrap_or(prefix);
        let entries = core.access.read_command_range(
            JournalTable::SecondaryIndexes,
            seek_start,
            &upper,
            1,
        )?;
        if let Some((first_physical_key, _)) = entries.first() {
            core.selection_resume_keys.borrow_mut().insert(
                prefix.to_vec(),
                (
                    target.generation_target().clone(),
                    first_physical_key.to_vec(),
                ),
            );
        } else {
            core.selection_resume_keys.borrow_mut().insert(
                prefix.to_vec(),
                (target.generation_target().clone(), upper.clone()),
            );
        }
        entries
            .into_iter()
            .next()
            .map(|(physical_key, encoded)| {
                decode_transaction_local_selection_entry(
                    &physical_key,
                    &encoded,
                    expected_partition,
                )
            })
            .transpose()?
            .map(crate::reads::materialize_selection_entry)
            .transpose()?
    };

    let resolved = request
        .resolve_indexed_selection(entry.as_ref())
        .map_err(materialization_value)?;
    let range_target = resolved
        .range_targets()
        .first()
        .cloned()
        .unwrap_or_else(|| target.clone());
    let range_epoch = if range_target.is_point_validated() {
        IndexEpochPosition::BeforeFirst
    } else {
        epoch
    };
    if let Some(decider) = decider.as_mut() {
        decider.begin(&resolved, evidence)?;
    }
    let mut snapshot =
        ReadSnapshotBuilder::new(&resolved, observed_through).map_err(materialization_value)?;
    if filtered {
        selection
            .reserve_protected_dependencies(&mut snapshot)
            .map_err(materialization_value)?;
    }
    for (index, target) in resolved.binding_targets().iter().enumerate() {
        let observation = match preloaded_selected.take() {
            Some(obs) if obs.target() == target => obs,
            other => {
                preloaded_selected = other;
                entity_observation_from_access(&core.access, target)?.0
            }
        };
        crate::reads::push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::Binding(index),
            observation,
            &mut decider,
            evidence,
        )?;
    }
    for (index, target) in resolved.root_validation_targets().iter().enumerate() {
        crate::reads::push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::RootValidation(index),
            entity_observation_from_access(&core.access, target)?.0,
            &mut decider,
            evidence,
        )?;
    }
    for (hidden_target, hidden_version) in passed_over {
        snapshot
            .push_passed_over_selection_candidate(hidden_target, hidden_version)
            .map_err(materialization_value)?;
    }
    let mut range = snapshot
        .begin_range(range_target, range_epoch)
        .map_err(materialization_value)?;
    if let Some(entry) = entry {
        range.push_entry(entry).map_err(materialization_value)?;
    }
    range.finish().map_err(materialization_value)?;
    if let Some(decider) = decider.as_mut() {
        decider.finish(evidence)?;
    }
    let snapshot = snapshot.finish().map_err(materialization_value)?;
    selection.selected_key(&snapshot).map_err(|_| corrupt())?;
    core.access.observe_indexed_selection(
        snapshot
            .ranges()
            .iter()
            .map(|range| range.entries().len())
            .sum(),
    );
    Ok(snapshot)
}

fn read_transaction_local_snapshot(
    core: &BatchCore,
    request: SnapshotRequest,
    mut decider: Option<&mut dyn riffdb_storage_api::SnapshotObservationDecider>,
) -> Result<ReadSnapshot, StorageError> {
    let mut evidence = BatchPolicyEvidence(core);
    let observed_through = core
        .staged
        .last()
        .map(|evidence| evidence.outcome().commit_sequence())
        .or_else(|| match core.allocator {
            ApplicationSequenceAllocator::Next(next)
                if next == riffdb_types::CommitSequence::first() =>
            {
                None
            }
            ApplicationSequenceAllocator::Next(next) => {
                riffdb_types::CommitSequence::new(next.get().saturating_sub(1))
            }
            ApplicationSequenceAllocator::Exhausted => riffdb_types::CommitSequence::new(u64::MAX),
        });
    if request.indexed_selection().is_some() {
        return read_transaction_local_indexed_selection(
            core,
            request,
            observed_through,
            decider,
            &mut evidence,
        );
    }
    if let Some(decider) = decider.as_mut() {
        decider.begin(&request, &mut evidence)?;
    }
    let mut snapshot =
        ReadSnapshotBuilder::new(&request, observed_through).map_err(materialization_value)?;

    for (index, target) in request.binding_targets().iter().enumerate() {
        crate::reads::push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::Binding(index),
            entity_observation_from_access(&core.access, target)?.0,
            &mut decider,
            &mut evidence,
        )?;
    }
    for (index, target) in request.root_validation_targets().iter().enumerate() {
        crate::reads::push_decided_entity(
            &mut snapshot,
            EntityObservationPosition::RootValidation(index),
            entity_observation_from_access(&core.access, target)?.0,
            &mut decider,
            &mut evidence,
        )?;
    }
    while let Some(target) = snapshot.next_cascade_target() {
        let observation = entity_observation_from_access(&core.access, target)?.0;
        snapshot.push_decided_cascade_predecessor(
            decider.as_deref_mut(),
            &mut evidence,
            observation,
            materialization_value,
        )?;
    }
    for (position, target) in request.range_targets().iter().enumerate() {
        let epoch = core
            .index_generations
            .get(target.generation_target())
            .copied()
            .map_or_else(
                || epoch_position_from_access(&core.access, target.generation_target()),
                Ok,
            )?;
        let range = snapshot
            .begin_range(target.clone(), epoch)
            .map_err(materialization_value)?;
        // A hidden delete binding's check reads no entries: its range is
        // answered empty with its real epoch, as for a missing key.
        if decider
            .as_ref()
            .is_some_and(|decider| !decider.reads_range_entries(target))
        {
            range.finish().map_err(materialization_value)?;
            continue;
        }
        let mut range = range;
        let prefix = target.prefix().as_bytes();
        let upper = exclusive_prefix_end(prefix)
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        let entries = core.access.read_command_range(
            JournalTable::SecondaryIndexes,
            prefix,
            upper.as_slice(),
            riffdb_storage_api::MAX_INDEX_SCAN_INSPECTED_ENTRIES,
        )?;
        let entry_limit = request
            .range_entry_limit(position)
            .ok_or_else(|| materialization_value(StorageValueError::IdentityMismatch))?;
        let mut retained = 0usize;
        for (physical_key, encoded) in entries {
            let key = decode_index_entry_key(&physical_key)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            let decoded = decode_index_entry_v2(&encoded)?;
            if decoded.value().key() != &key {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if decoded.value().partition_key() != target.generation_target().partition_key() {
                continue;
            }
            if retained == entry_limit {
                break;
            }
            range
                .push_entry(
                    IndexRangeEntry::new(
                        key.index_id(),
                        key,
                        decoded.value().covered_values().clone(),
                    )
                    .map_err(|_| storage_error(StorageErrorKind::CorruptData))?,
                )
                .map_err(materialization_value)?;
            retained += 1;
        }
        range.finish().map_err(materialization_value)?;
    }
    if let Some(decider) = decider.as_mut() {
        decider.finish(&mut evidence)?;
    }
    snapshot.finish().map_err(materialization_value)
}

impl AdmissionRepository for RedbOperationalPorts {
    fn admit_or_resolve(
        &self,
        request: AdmissionRequestV1,
    ) -> Result<AdmissionResultV1, StorageError> {
        let mut results = self.admit_or_resolve_group(vec![request])?;
        results
            .pop()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    fn admit_or_resolve_group(
        &self,
        requests: Vec<AdmissionRequestV1>,
    ) -> Result<Vec<AdmissionResultV1>, StorageError> {
        if requests.is_empty() || requests.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let access = self
            .begin_attributed_write(riffdb_storage_api::ChangelogAttributionV3::CommandAdmission)?;
        let mut created_any = false;
        let staged = stage_admission_group(&access, requests.iter())?;
        let mut results = Vec::with_capacity(staged.len());
        for (result, created) in staged {
            created_any |= created;
            results.push(result);
        }
        if created_any {
            access.commit_for(RedbTestOperation::Admission)?;
        } else {
            access.abort()?;
        }
        Ok(results)
    }

    fn lookup_admission(
        &self,
        candidates: IdempotencyLookupCandidatesV1,
    ) -> Result<AdmissionLookupResultV1, StorageError> {
        let mut results = self.lookup_admission_group(vec![candidates])?;
        results
            .pop()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))
    }

    fn lookup_admission_group(
        &self,
        candidates: Vec<IdempotencyLookupCandidatesV1>,
    ) -> Result<Vec<AdmissionLookupResultV1>, StorageError> {
        if candidates.is_empty()
            || candidates.len() > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let transaction = self.begin_composite_read()?;
        candidates
            .iter()
            .map(|candidate| {
                match matching_admissions_from_access(self, &transaction, candidate)?.as_slice() {
                    [] => Ok(AdmissionLookupResultV1::NotFound),
                    [value] => Ok(AdmissionLookupResultV1::Found(Box::new(value.clone()))),
                    [_, ..] => Ok(AdmissionLookupResultV1::MultipleMatches),
                }
            })
            .collect()
    }
}

/// Stages a bounded FIFO admission group while reusing one handle for each
/// transaction-local authority table. Every request retains its independent
/// identity lookup, plan-retirement check, canonical encoding, and insert
/// assertion.
pub(crate) fn stage_admission_group<'a, I>(
    access: &RedbWriteAccess,
    requests: I,
) -> Result<Vec<(AdmissionResultV1, bool)>, StorageError>
where
    I: IntoIterator<Item = &'a AdmissionRequestV1>,
    I::IntoIter: ExactSizeIterator,
{
    let requests = requests.into_iter();
    let request_count = requests.len();
    if request_count == 0 || request_count > riffdb_storage_api::MAX_GROUPED_WRITE_TRANSITIONS {
        return Err(storage_error(StorageErrorKind::LimitExceeded));
    }
    let transaction = access.transaction()?;
    let mut pending = transaction
        .open_table(IDEMPOTENCY_PENDING)
        .map_err(table_error)?;
    let terminal = transaction.open_table(IDEMPOTENCY).map_err(table_error)?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let events = transaction.open_table(EVENTS).map_err(table_error)?;
    let retirements = transaction
        .open_table(crate::layout::CONTRACT_WRITE_RETIREMENTS)
        .map_err(table_error)?;
    let bundles = transaction
        .open_table(CONTRACT_BUNDLES)
        .map_err(table_error)?;
    struct PreparedAdmission {
        result: AdmissionResultV1,
        encoded: Option<(Vec<u8>, Vec<u8>)>,
    }
    let mut prepared: Vec<PreparedAdmission> = Vec::with_capacity(request_count);
    for request in requests {
        let mut matches = matching_admissions_from_tables(
            &pending,
            &terminal,
            &commits,
            &events,
            request.lookup_candidates(),
            |identity| command_outcome_from_write_indexes(access, identity),
        )?;
        for prior in &prepared {
            if let AdmissionResultV1::Created(pending) = &prior.result
                && request
                    .lookup_candidates()
                    .as_slice()
                    .contains(pending.identity())
            {
                matches.push(StoredAdmissionStateV1::Pending(pending.clone()));
            }
        }
        let result = if matches.len() > 1 {
            PreparedAdmission {
                result: AdmissionResultV1::MultipleMatches,
                encoded: None,
            }
        } else if let Some(existing) = matches.first() {
            PreparedAdmission {
                result: admission_result(existing, request.proposed_pending()),
                encoded: None,
            }
        } else {
            if !plan_bundle_exists_from_tables(
                &retirements,
                &bundles,
                request.proposed_pending().plan(),
            )? {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let key = identity_key(request.proposed_pending().identity())?;
            let encoded_key = encode_idempotency_key(&key).to_vec();
            let encoded = encode_pending_admission_v1(request.proposed_pending())?;
            PreparedAdmission {
                result: AdmissionResultV1::Created(request.proposed_pending().clone()),
                encoded: Some((encoded_key, encoded.as_bytes().to_vec())),
            }
        };
        prepared.push(result);
    }
    for admission in &prepared {
        if let Some((key, encoded)) = &admission.encoded
            && pending
                .insert(key.as_slice(), encoded.as_slice())
                .map_err(precommit_storage_error)?
                .is_some()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
    }
    Ok(prepared
        .into_iter()
        .map(|admission| {
            let created = admission.encoded.is_some();
            (admission.result, created)
        })
        .collect())
}

impl ExecutionFailureTransitionPort for RedbOperationalPorts {
    type Rechecked = RedbExecutionFailureRechecked;

    fn begin_execution_failure(
        &self,
        request: ExecutionFailureTransitionRequestV1,
    ) -> Result<ExecutionFailureAdmissionResult<Self::Rechecked>, StorageError> {
        let access = self.begin_attributed_write(
            riffdb_storage_api::ChangelogAttributionV3::CommandExecutionFailure,
        )?;
        // ADR-0378: a superseded executor must not make the step identity
        // terminal. Same check, same lease as the one that writes the record.
        match saga_step_fence_decision_in(
            &access,
            request.expected_pending().identity().principal_id(),
            request.saga_step_fence(),
        )? {
            SagaStepFenceDecision::Admitted => {}
            SagaStepFenceDecision::Superseded => {
                return Ok(ExecutionFailureAdmissionResult::SagaFenceSuperseded);
            }
            SagaStepFenceDecision::Unfenced => {
                return Ok(ExecutionFailureAdmissionResult::UnfencedSagaIdentity);
            }
        }
        let state = match request.admission_expectation() {
            CommandAdmissionExpectationV1::ExistingPending => {
                read_admission(&access, request.expected_pending().identity())?
            }
            CommandAdmissionExpectationV1::Vacant(candidates) => {
                let matches = matching_admissions(&access, candidates)?;
                if matches.len() > 1 {
                    return Ok(ExecutionFailureAdmissionResult::PendingMismatch);
                }
                matches.into_iter().next()
            }
        };
        Ok(match state {
            None if matches!(
                request.admission_expectation(),
                CommandAdmissionExpectationV1::Vacant(_)
            ) =>
            {
                ExecutionFailureAdmissionResult::Rechecked(RedbExecutionFailureRechecked {
                    access,
                    request,
                })
            }
            None => ExecutionFailureAdmissionResult::Missing,
            Some(ref existing)
                if stored_admission_lineage(existing)
                    != request.expected_pending().lineage_id() =>
            {
                ExecutionFailureAdmissionResult::KeyHeldByAnotherCapability
            }
            Some(StoredAdmissionStateV1::Pending(value))
                if value == *request.expected_pending() =>
            {
                ExecutionFailureAdmissionResult::Rechecked(RedbExecutionFailureRechecked {
                    access,
                    request,
                })
            }
            Some(StoredAdmissionStateV1::Pending(_)) => {
                ExecutionFailureAdmissionResult::PendingMismatch
            }
            Some(StoredAdmissionStateV1::StoredOutcome(value)) => {
                ExecutionFailureAdmissionResult::StoredOutcome(value)
            }
            Some(StoredAdmissionStateV1::ExecutionFailed(value)) => {
                ExecutionFailureAdmissionResult::ExecutionFailed(value)
            }
        })
    }
}

impl ExecutionFailureAdmissionRechecked for RedbExecutionFailureRechecked {
    type AwaitingDecision = RedbExecutionFailureAwaitingDecision;

    fn read_transaction_current(
        self,
    ) -> Result<(Self::AwaitingDecision, TransactionCurrentState), StorageError> {
        let current = current_state_uncached(
            self.access.transaction()?,
            self.request.validation_request(),
        )?;
        Ok((
            RedbExecutionFailureAwaitingDecision {
                access: self.access,
                request: self.request,
                current: current.clone(),
            },
            current,
        ))
    }
}

impl ExecutionFailureAwaitingDecision for RedbExecutionFailureAwaitingDecision {
    fn read_transaction_cause_catalog_mismatch(
        &self,
        trigger: &riffdb_storage_api::DurableKeySchemaBindingV1,
    ) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
        trigger_catalog_mismatch(&self.access, trigger)
    }

    fn read_transaction_current_policy(
        &self,
        request: &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
        transaction_current_policy_state_from_access(&self.access, request)
    }

    fn terminalize(self) -> Result<StoredExecutionFailedV1, StorageError> {
        self.terminalize_inner(None).map(|(failure, _)| failure)
    }

    fn terminalize_with_service_audit(
        self,
        transition: riffdb_storage_api::CommandServiceAuditTransitionV1,
    ) -> Result<AuditedExecutionFailureV1, StorageError> {
        let (failure, terminal) = self.terminalize_inner(Some(transition))?;
        AuditedExecutionFailureV1::new(
            failure,
            terminal.ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        )
        .map_err(invariant_value)
    }

    fn abandon(self) {}
}

impl RedbExecutionFailureAwaitingDecision {
    fn terminalize_inner(
        self,
        audit: Option<riffdb_storage_api::CommandServiceAuditTransitionV1>,
    ) -> Result<
        (
            StoredExecutionFailedV1,
            Option<riffdb_storage_api::StoredServiceAuditRecordV1>,
        ),
        StorageError,
    > {
        if dependencies_from_current(&self.current)? != *self.request.read_dependencies() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let terminal = self.request.terminal_record();
        let transaction = self.access.transaction()?;
        if !plan_bundle_exists(&self.access, self.request.expected_pending().plan())? {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        match self.request.admission_expectation() {
            CommandAdmissionExpectationV1::ExistingPending => {
                if read_admission(&self.access, self.request.expected_pending().identity())?
                    != Some(StoredAdmissionStateV1::Pending(
                        self.request.expected_pending().clone(),
                    ))
                {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
            }
            CommandAdmissionExpectationV1::Vacant(candidates) => {
                if !matching_admissions(&self.access, candidates)?.is_empty() {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
            }
        }
        let key = identity_key(self.request.expected_pending().identity())?;
        let encoded_key = encode_idempotency_key(&key);
        let encoded = encode_execution_failed_v1(&terminal)?;
        let terminal_audit = if let Some(transition) = audit {
            let intents = transition.into_intents();
            let records = stage_service_audit_group_in_write(&self.access, &intents)?;
            records.last().cloned()
        } else {
            None
        };
        if matches!(
            self.request.admission_expectation(),
            CommandAdmissionExpectationV1::ExistingPending
        ) {
            let mut pending = transaction
                .open_table(IDEMPOTENCY_PENDING)
                .map_err(table_error)?;
            if pending
                .remove(encoded_key)
                .map_err(precommit_storage_error)?
                .is_none()
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
        {
            let mut outcomes = transaction.open_table(IDEMPOTENCY).map_err(table_error)?;
            if outcomes
                .insert(encoded_key, encoded.as_bytes())
                .map_err(precommit_storage_error)?
                .is_some()
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
        // The one lane that writes a terminal ExecutionFailed row commits through
        // the one path that counts it, so the checkpoint's StoredOutcome-only
        // idempotency count can be derived from the IDEMPOTENCY row count.
        self.access.commit_execution_failure()?;
        Ok((terminal, terminal_audit))
    }
}

macro_rules! impl_candidate_chain {
    ($prior:ty) => {
        impl CommandCandidateAdmission for RedbCandidateAdmission<$prior> {
            type Prior = $prior;
            type StateRead = RedbCandidateStateRead<$prior>;

            fn recheck_admission(
                self,
            ) -> Result<CandidateAdmissionResult<Self::Prior, Self::StateRead>, StorageError> {
                // ADR-0378: before either admission expectation is rechecked,
                // a saga step must still be the invocation its executor was
                // fenced for. The saga instance is read through this batch's
                // own write access, under the mutation lease that also stages
                // the command, so no saga write can order between this check
                // and the staging it permits.
                match saga_step_fence_decision(&self.prior.core, &self.intent)? {
                    SagaStepFenceDecision::Admitted => {}
                    SagaStepFenceDecision::Superseded => {
                        return Ok(CandidateAdmissionResult::SagaFenceSuperseded(
                            AbandonedCandidate::new(self.prior, self.intent),
                        ));
                    }
                    SagaStepFenceDecision::Unfenced => {
                        return Ok(CandidateAdmissionResult::UnfencedSagaIdentity(
                            AbandonedCandidate::new(self.prior, self.intent),
                        ));
                    }
                }
                let state = match self.intent.admission_expectation() {
                    CommandAdmissionExpectationV1::ExistingPending => read_candidate_admission(
                        &self.prior.core,
                        self.intent.pending().identity(),
                    )?,
                    CommandAdmissionExpectationV1::Vacant(candidates) => {
                        let matches = matching_candidate_admissions(&self.prior.core, candidates)?;
                        match matches.as_slice() {
                            [] => {
                                return Ok(CandidateAdmissionResult::Proceed(
                                    RedbCandidateStateRead {
                                        prior: self.prior,
                                        intent: self.intent,
                                    },
                                ));
                            }
                            [state] => Some(state.clone()),
                            [_, ..] => {
                                return Ok(CandidateAdmissionResult::PendingMismatch(
                                    AbandonedCandidate::new(self.prior, self.intent),
                                ));
                            }
                        }
                    }
                };
                Ok(match state {
                    None => CandidateAdmissionResult::MissingPending(AbandonedCandidate::new(
                        self.prior,
                        self.intent,
                    )),
                    Some(ref existing)
                        if stored_admission_lineage(existing)
                            != self.intent.pending().lineage_id() =>
                    {
                        CandidateAdmissionResult::KeyHeldByAnotherCapability(
                            AbandonedCandidate::new(self.prior, self.intent),
                        )
                    }
                    Some(StoredAdmissionStateV1::Pending(pending))
                        if pending == *self.intent.pending() =>
                    {
                        CandidateAdmissionResult::Proceed(RedbCandidateStateRead {
                            prior: self.prior,
                            intent: self.intent,
                        })
                    }
                    Some(StoredAdmissionStateV1::Pending(pending))
                        if pending.canonical_input_hash()
                            != self.intent.pending().canonical_input_hash() =>
                    {
                        CandidateAdmissionResult::InputMismatch(AbandonedCandidate::new(
                            self.prior,
                            self.intent,
                        ))
                    }
                    Some(StoredAdmissionStateV1::Pending(_)) => {
                        CandidateAdmissionResult::PendingMismatch(AbandonedCandidate::new(
                            self.prior,
                            self.intent,
                        ))
                    }
                    Some(StoredAdmissionStateV1::StoredOutcome(outcome))
                        if outcome.canonical_input_hash()
                            == self.intent.pending().canonical_input_hash() =>
                    {
                        CandidateAdmissionResult::StoredOutcome {
                            prior: self.prior,
                            outcome,
                        }
                    }
                    Some(StoredAdmissionStateV1::ExecutionFailed(failure))
                        if failure.pending().canonical_input_hash()
                            == self.intent.pending().canonical_input_hash() =>
                    {
                        CandidateAdmissionResult::ExecutionFailed {
                            prior: self.prior,
                            failure,
                        }
                    }
                    Some(
                        StoredAdmissionStateV1::StoredOutcome(_)
                        | StoredAdmissionStateV1::ExecutionFailed(_),
                    ) => CandidateAdmissionResult::InputMismatch(AbandonedCandidate::new(
                        self.prior,
                        self.intent,
                    )),
                })
            }
        }

        impl CommandCandidateStateRead for RedbCandidateStateRead<$prior> {
            type Prior = $prior;
            type AwaitingValidation = RedbCandidateAwaitingValidation<$prior>;

            fn read_transaction_current(
                self,
            ) -> Result<(Self::AwaitingValidation, TransactionCurrentState), StorageError> {
                let mut prior = self.prior;
                let current = current_state_cached(
                    &mut prior.core,
                    self.intent.evaluated().validation_request(),
                )?;
                Ok((
                    RedbCandidateAwaitingValidation {
                        prior,
                        intent: self.intent,
                    },
                    current,
                ))
            }
        }

        impl CommandCandidateAwaitingValidation for RedbCandidateAwaitingValidation<$prior> {
            type Prior = $prior;
            type AffectedEpochRead = RedbCandidateAffectedEpochRead<$prior>;

            fn read_transaction_cause_catalog_mismatch(
                &self,
                trigger: &riffdb_storage_api::DurableKeySchemaBindingV1,
            ) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
                trigger_catalog_mismatch(&self.prior.core.access, trigger)
            }

            fn read_transaction_cause_commit(
                &self,
                partition: riffdb_types::PartitionKeyHash,
                trigger: riffdb_types::EventId,
            ) -> Result<Option<riffdb_storage_api::StoredCommitRecordV1>, StorageError> {
                let access = &self.prior.core.access;
                let key = encode_event_route_key(partition, trigger);
                let commit = if let Some((located, _)) =
                    access.command_derived_member(CommandDerivedIndexKindV1::EventRoute, &key)?
                {
                    Some(located.command().base().commit().clone())
                } else if let Ok(direct) = access.transaction() {
                    // Hardened can also have standalone historical commit rows.
                    crate::consumer_view::ConsumerView::commit(direct, trigger.commit_sequence())?
                } else {
                    None
                };
                Ok(commit.filter(|record| {
                    record.commit_sequence() == trigger.commit_sequence()
                        && record.partition_hash() == partition
                        && record
                            .events()
                            .get(trigger.event_ordinal() as usize)
                            .is_some_and(|event| event.event_id() == trigger)
                }))
            }

            fn read_transaction_cause_anchor(
                &self,
                target: &EntityTarget,
            ) -> Result<Option<riffdb_storage_api::StoredEntityRecordV1>, StorageError> {
                let access = &self.prior.core.access;
                let observation = if let Ok(direct) = access.transaction() {
                    let table = direct.open_table(ENTITIES)?;
                    entity_observation_from_table(&table, target)?
                } else {
                    entity_observation_from_access(access, target)?.0
                };
                Ok(match observation {
                    EntityObservation::Present(record) => Some(record),
                    EntityObservation::Absent(_) => None,
                })
            }

            fn read_transaction_cause_relationship(
                &self,
                lookup: &TransactionCurrentPolicyLookupV1,
            ) -> Result<bool, StorageError> {
                crate::consumer::event_relationship_exists_from_range(
                    lookup.index_prefix(),
                    lookup.partition(),
                    |start, end, max| {
                        self.prior.core.access.read_command_range(
                            JournalTable::SecondaryIndexes,
                            start,
                            end,
                            max,
                        )
                    },
                )
            }

            fn read_transaction_current_policy(
                &self,
                request: &TransactionCurrentPolicyRequestV1,
            ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
                transaction_current_policy_state(&self.prior.core, request)
            }

            fn read_transaction_current_vector_evidence(
                &self,
                request: &VectorEvidenceReadRequestV1,
            ) -> Result<TransactionCurrentVectorEvidenceV1, StorageError> {
                transaction_current_vector_evidence(&self.prior.core, request)
            }

            fn read_transaction_current_active_constraints(
                &self,
                targets: &[EntityTarget],
                restrict_ranges: &[IndexRangeTarget],
                max_entries_per_range: usize,
            ) -> Result<(Vec<EntityObservation>, Vec<Vec<IndexEntryKey>>), StorageError> {
                transaction_current_active_constraints(
                    &self.prior.core,
                    targets,
                    restrict_ranges,
                    max_entries_per_range,
                )
            }

            fn plan_validated(
                self,
                affected_targets: AffectedIndexEpochTargets,
            ) -> Self::AffectedEpochRead {
                RedbCandidateAffectedEpochRead {
                    prior: self.prior,
                    intent: self.intent,
                    affected_targets,
                }
            }

            fn reject(
                self,
                _reason: CandidateValidationRejection,
            ) -> AbandonedCandidate<Self::Prior> {
                AbandonedCandidate::new(self.prior, self.intent)
            }
        }

        impl CommandCandidateAffectedEpochRead for RedbCandidateAffectedEpochRead<$prior> {
            type Prior = $prior;
            type AwaitingCapacity = RedbCandidateAwaitingCapacity<$prior>;

            fn read_affected_epoch_current(self) -> Result<Self::AwaitingCapacity, StorageError> {
                let mut prior = self.prior;
                let current =
                    affected_current_state_cached(&mut prior.core, &self.affected_targets)?;
                Ok(RedbCandidateAwaitingCapacity {
                    prior,
                    intent: self.intent,
                    affected_targets: self.affected_targets,
                    affected_current: current,
                })
            }
        }

        impl CommandCandidateAwaitingCapacity for RedbCandidateAwaitingCapacity<$prior> {
            type Prior = $prior;
            type CapacityReserved = RedbCandidateCapacityReserved<$prior>;

            fn intent(&self) -> &CommitIntent {
                &self.intent
            }

            fn affected_targets(&self) -> &AffectedIndexEpochTargets {
                &self.affected_targets
            }

            fn affected_current(&self) -> &AffectedEpochCurrentState {
                &self.affected_current
            }

            fn reject(
                self,
                _reason: CandidateValidationRejection,
            ) -> AbandonedCandidate<Self::Prior> {
                AbandonedCandidate::new(self.prior, self.intent)
            }

            fn reserve_capacity(
                self,
                write_plan: CommandWriteSetPlanV1,
            ) -> Result<CandidateCapacityResult<Self::Prior, Self::CapacityReserved>, StorageError>
            {
                if !write_plan.matches_retained_candidate(
                    &self.intent,
                    &self.affected_targets,
                    &self.affected_current,
                ) {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                let mut prior = self.prior;
                if provenance_exists(&prior.core, self.intent.provenance_id())? {
                    return Ok(CandidateCapacityResult::ProvenanceIdCollision(
                        ProvenanceIdCollision::detected(),
                    ));
                }
                if prior
                    .core
                    .metrics
                    .is_some_and(|metrics| !metrics.can_add(write_plan.charge()))
                {
                    return Ok(CandidateCapacityResult::BatchFull(AbandonedCandidate::new(
                        prior,
                        self.intent,
                    )));
                }
                // Frame admission before the sequence (ADR-0039 Amendment 2
                // decision 3): a command that cannot fit an empty frame is
                // its own overflow; one that only meets a full epoch is
                // retried in a fresh one.
                match prior
                    .core
                    .frame_ledger
                    .map(|ledger| ledger.admission(write_plan.charge()))
                {
                    None | Some(crate::journal::CommandFrameAdmission::Admitted) => {}
                    Some(crate::journal::CommandFrameAdmission::ExceedsEmptyFrame) => {
                        return Ok(CandidateCapacityResult::ExceedsEmptyFrame(
                            AbandonedCandidate::new(prior, self.intent),
                        ));
                    }
                    Some(crate::journal::CommandFrameAdmission::EpochFull) => {
                        return Ok(CandidateCapacityResult::BatchFull(AbandonedCandidate::new(
                            prior,
                            self.intent,
                        )));
                    }
                }
                if !prior
                    .core
                    .reserved_provenance_ids
                    .insert(self.intent.provenance_id())
                {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                Ok(CandidateCapacityResult::Reserved(
                    RedbCandidateCapacityReserved {
                        prior,
                        intent: self.intent,
                        write_plan,
                    },
                ))
            }
        }

        impl CommandCandidateCapacityReserved for RedbCandidateCapacityReserved<$prior> {
            type Prior = $prior;
            type SequenceAssigned = RedbCandidateSequenceAssigned<$prior>;

            fn intent(&self) -> &CommitIntent {
                &self.intent
            }

            fn write_plan(&self) -> &CommandWriteSetPlanV1 {
                &self.write_plan
            }

            fn assign_sequence(mut self) -> Result<Self::SequenceAssigned, StorageError> {
                let allocation = self
                    .prior
                    .core
                    .allocator
                    .allocate_one()
                    .map_err(sequence_error)?;
                self.prior.core.allocator = allocation.next();
                Ok(RedbCandidateSequenceAssigned {
                    prior: self.prior,
                    intent: self.intent,
                    write_plan: self.write_plan,
                    assignment: AssignedCommandSequence::from_assigned(allocation.assigned()),
                })
            }
        }

        impl CommandCandidateSequenceAssigned for RedbCandidateSequenceAssigned<$prior> {
            type Prior = $prior;
            type Staged = RedbNonEmptyBatch;

            fn assignment(&self) -> AssignedCommandSequence {
                self.assignment
            }

            fn intent(&self) -> &CommitIntent {
                &self.intent
            }

            fn write_plan(&self) -> &CommandWriteSetPlanV1 {
                &self.write_plan
            }

            fn detach(
                mut self,
            ) -> Result<(Self::Prior, DetachedCommandReservationV1), StorageError> {
                let ordinal = u16::try_from(self.prior.core.detached.len())
                    .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?;
                let reservation = DetachedCommandReservationV1::new(ordinal, self.assignment)
                    .map_err(invariant_value)?;
                for advance in self.write_plan.index_epochs() {
                    retain_detached_index_generation_base(
                        &mut self.prior.core.detached_index_generation_base,
                        &self.prior.core.index_generations,
                        advance.post_image().target(),
                        advance.prior(),
                    )?;
                    self.prior.core.index_generations.insert(
                        advance.post_image().target().clone(),
                        IndexEpochPosition::Value(advance.next()),
                    );
                }
                self.prior.core.metrics = Some(metrics_after_charge(
                    self.prior.core.metrics,
                    self.write_plan.charge(),
                )?);
                reserve_frame(&mut self.prior.core, &self.write_plan)?;
                self.prior.core.detached.push(DetachedRedbCandidate {
                    assignment: self.assignment,
                    intent: self.intent,
                    write_plan: self.write_plan,
                });
                Ok((self.prior, reservation))
            }

            fn stage(
                self,
                mut records: AtomicCommandRecordSet,
            ) -> Result<Self::Staged, StorageError> {
                if !records.matches_reserved_candidate(
                    self.assignment,
                    &self.intent,
                    &self.write_plan,
                ) || records.next_application_sequence() != self.prior.core.allocator
                {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                // Canonical encoding and the complete reservation proof precede
                // every physical write for this candidate.
                let encoded =
                    encode_capsule_command_record_set_v1(&mut records).map_err(codec_error)?;
                let mut core = self.prior.core;
                let entity_transitions = apply_record_set(&mut core, &records, encoded)?;
                core.metrics = Some(metrics_after(core.metrics, &records)?);
                reserve_frame(&mut core, &self.write_plan)?;
                core.capsule_extensions
                    .push(records.index_epochs().to_vec());
                core.capsule_entity_transitions.push(entity_transitions);
                core.staged.push(records.into_staged_evidence());
                Ok(RedbNonEmptyBatch { core })
            }
        }
    };
}

/// Closed transaction-current decision for one candidate's saga step fence
/// (`ADR-0378`).
enum SagaStepFenceDecision {
    /// Not a saga step, or the saga instance still carries the fence.
    Admitted,
    /// The saga instance moved on: another executor holds it, or the
    /// invocation was dropped or resolved.
    Superseded,
    /// A delegated saga actor's identity without a fence, or a fence on an
    /// identity that is not one.
    Unfenced,
}

/// Compares a candidate's in-memory saga step fence with the saga instance as
/// this write transaction sees it. One point read, and only for a saga step.
fn saga_step_fence_decision(
    core: &BatchCore,
    intent: &CommitIntent,
) -> Result<SagaStepFenceDecision, StorageError> {
    saga_step_fence_decision_in(
        &core.access,
        intent.pending().identity().principal_id(),
        intent.saga_step_fence(),
    )
}

fn saga_step_fence_decision_in(
    access: &RedbWriteAccess,
    principal: &riffdb_types::ActorId,
    fence: Option<riffdb_types::SagaStepFence>,
) -> Result<SagaStepFenceDecision, StorageError> {
    let saga_identity = riffdb_types::is_saga_delegated_actor_namespace(principal);
    let Some(fence) = fence else {
        return Ok(if saga_identity {
            SagaStepFenceDecision::Unfenced
        } else {
            SagaStepFenceDecision::Admitted
        });
    };
    if !saga_identity {
        return Ok(SagaStepFenceDecision::Unfenced);
    }
    let current =
        crate::saga::read_saga_in_write_access(access, fence.saga_id(), access.saga_row_format()?)?;
    Ok(
        if current.is_some_and(|current| {
            fence.admits(&current) && current.delegated_actor_id() == principal
        }) {
            SagaStepFenceDecision::Admitted
        } else {
            SagaStepFenceDecision::Superseded
        },
    )
}

fn read_candidate_admission(
    core: &BatchCore,
    identity: &IdempotencyIdentity,
) -> Result<Option<StoredAdmissionStateV1>, StorageError> {
    let staged = core
        .staged
        .iter()
        .find(|evidence| evidence.outcome().identity() == identity)
        .map(|evidence| StoredAdmissionStateV1::StoredOutcome(evidence.outcome().clone()));
    let detached = core
        .detached
        .iter()
        .find(|candidate| candidate.intent.pending().identity() == identity)
        .map(|candidate| StoredAdmissionStateV1::Pending(candidate.intent.pending().clone()));
    let staged = match (staged, detached) {
        (None, value) | (value, None) => value,
        (Some(_), Some(_)) => return Err(storage_error(StorageErrorKind::CorruptData)),
    };
    let stored = read_admission(&core.access, identity)?;
    match (staged, stored) {
        (None, value) | (value, None) => Ok(value),
        (Some(_), Some(_)) => Err(storage_error(StorageErrorKind::CorruptData)),
    }
}

fn matching_candidate_admissions(
    core: &BatchCore,
    candidates: &IdempotencyLookupCandidatesV1,
) -> Result<Vec<StoredAdmissionStateV1>, StorageError> {
    let mut matches = Vec::new();
    for identity in candidates.as_slice() {
        if let Some(value) = read_candidate_admission(core, identity)? {
            matches.push(value);
        }
    }
    Ok(matches)
}

impl_candidate_chain!(RedbEmptyBatch);
impl_candidate_chain!(RedbNonEmptyBatch);

fn retain_detached_index_generation_base(
    base: &mut Option<BTreeMap<PartitionIndexTarget, IndexEpochPosition>>,
    current: &BTreeMap<PartitionIndexTarget, IndexEpochPosition>,
    target: &PartitionIndexTarget,
    prior: IndexEpochPosition,
) -> Result<(), StorageError> {
    if current.get(target) != Some(&prior) {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    base.get_or_insert_with(|| current.clone())
        .entry(target.clone())
        .or_insert(prior);
    Ok(())
}

impl DetachedCommandGroupBatch for RedbEmptyBatch {
    type Staged = RedbNonEmptyBatch;

    fn stage_detached_group(
        self,
        commands: Vec<DetachedCommandRecordV1>,
    ) -> Result<Self::Staged, StorageError> {
        let mut core = self.core;
        if commands.is_empty() || commands.len() != core.detached.len() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let expected_generations = core.index_generations.clone();
        let has_index_generation_advance = core
            .detached
            .iter()
            .any(|candidate| !candidate.write_plan.index_epochs().is_empty());
        core.index_generations = detached_index_generation_base(
            core.detached_index_generation_base.take(),
            &expected_generations,
            has_index_generation_advance,
        )?;
        let retained = std::mem::take(&mut core.detached);
        for (ordinal, (command, retained)) in commands.into_iter().zip(retained).enumerate() {
            let (reservation, mut records) = command.into_parts();
            if usize::from(reservation.ordinal()) != ordinal
                || reservation.assignment() != retained.assignment
                || !records.matches_reserved_candidate(
                    retained.assignment,
                    &retained.intent,
                    &retained.write_plan,
                )
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let encoded =
                encode_capsule_command_record_set_v1(&mut records).map_err(codec_error)?;
            let entity_transitions = apply_record_set(&mut core, &records, encoded)?;
            core.capsule_extensions
                .push(records.index_epochs().to_vec());
            core.capsule_entity_transitions.push(entity_transitions);
            core.staged.push(records.into_staged_evidence());
        }
        if core.index_generations != expected_generations
            || core.staged.len()
                != usize::from(
                    core.metrics
                        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?
                        .command_count()
                        .get(),
                )
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        Ok(RedbNonEmptyBatch { core })
    }
}

fn detached_index_generation_base(
    retained: Option<BTreeMap<PartitionIndexTarget, IndexEpochPosition>>,
    expected_generations: &BTreeMap<PartitionIndexTarget, IndexEpochPosition>,
    has_index_generation_advance: bool,
) -> Result<BTreeMap<PartitionIndexTarget, IndexEpochPosition>, StorageError> {
    match (retained, has_index_generation_advance) {
        (Some(base), _) => Ok(base),
        (None, false) => Ok(expected_generations.clone()),
        (None, true) => Err(storage_error(StorageErrorKind::InvariantViolation)),
    }
}

fn apply_record_set(
    core: &mut BatchCore,
    records: &AtomicCommandRecordSet,
    encoded: riffdb_storage_api::EncodedCapsuleCommandRecordSetV1,
) -> Result<Vec<CommittedEntityTransitionV1>, StorageError> {
    core.access.begin_command_prefix_capture(
        records
            .presequence_charge()
            .encoded_upper_bound()
            .classes()
            .commit(),
    )?;
    let BatchCore {
        access,
        entity_observations,
        entity_observation_bytes,
        index_generations,
        selection_resume_keys,
        ..
    } = core;
    let identity_key = identity_key(records.expected_pending().identity())?;
    let (entities, vector_evidence, index_entries, index_epochs) = encoded.into_parts();
    // `RedbCandidateAdmission::recheck_admission` established this exact
    // expectation earlier in the same exclusive write transaction. Every
    // subsequent state is consuming and backend-private, so no path can stage
    // without that transaction-current check and no other writer can alter the
    // identity before this point. The terminal insert/remove below remains the
    // authoritative duplicate/vacancy assertion. Re-reading and decoding both
    // idempotency tables here supplied no newer evidence.

    let entity_transitions = apply_entities(
        access,
        records,
        entities,
        entity_observations,
        entity_observation_bytes,
    )?;
    apply_vector_evidence(access, records, vector_evidence)?;
    apply_index_entries(
        access,
        records,
        index_entries,
        &mut selection_resume_keys.borrow_mut(),
    )?;
    apply_index_epochs(
        access,
        records,
        index_epochs,
        index_generations,
        &mut core.pending_index_generations,
    )?;

    if !records.events().is_empty() {
        for (event, intent) in records.events().iter().zip(records.outbox_intents()) {
            if event != intent.event() {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        }
    }
    if matches!(
        records.intent().admission_expectation(),
        CommandAdmissionExpectationV1::ExistingPending
    ) {
        let Some(_removed) = access.delete_command_value(
            JournalTable::IdempotencyPending,
            encode_idempotency_key(&identity_key).to_vec(),
        )?
        else {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        };
    }
    let independent = access.finish_command_prefix_capture()?;
    core.capsule_independent_mutations.push(independent);
    Ok(entity_transitions)
}

fn apply_vector_evidence(
    access: &RedbWriteAccess,
    records: &AtomicCommandRecordSet,
    encoded: Vec<Option<riffdb_storage_api::CanonicalStoredEnvelopeV1>>,
) -> Result<(), StorageError> {
    if records.vector_evidence().len() != encoded.len()
        || records.vector_evidence_transitions().len() != encoded.len()
    {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    let sequence = records.commit().commit_sequence();
    let mut observations = VectorObservationFold::default();
    for ((transition, mutation), bytes) in records
        .vector_evidence_transitions()
        .iter()
        .zip(records.vector_evidence())
        .zip(encoded)
    {
        let key = encode_vector_evidence_key(mutation.target().key(), mutation.vector_field())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let current_bytes = access.read_command_value(JournalTable::VectorEvidence, &key)?;
        let current = current_bytes
            .as_deref()
            .map(|value| decode_vector_evidence_v1(value).map(decoded_value))
            .transpose()?;
        if !transition.matches_current(current.as_ref()) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        observations.apply(access, transition, sequence)?;
        apply_vector_evidence_index(access, transition, mutation, current.as_ref())?;
        match (mutation, bytes, current_bytes) {
            (riffdb_storage_api::VectorEvidenceMutationV1::Put(_), Some(bytes), current) => {
                access.put_proven_command_value(
                    JournalTable::VectorEvidence,
                    key,
                    current,
                    bytes,
                )?;
            }
            (riffdb_storage_api::VectorEvidenceMutationV1::Delete { .. }, None, Some(current)) => {
                access.delete_proven_command_value(JournalTable::VectorEvidence, key, current)?;
            }
            _ => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
    }
    observations.finish(access, sequence)
}

/// Maintains the authoritative partition-ordered reciprocal index in the same
/// journal transaction as its primary evidence row and observation counters.
fn apply_vector_evidence_index(
    access: &RedbWriteAccess,
    transition: &riffdb_storage_api::VectorEvidenceTransitionPlanV1,
    mutation: &riffdb_storage_api::VectorEvidenceMutationV1,
    current: Option<&StoredVectorEvidenceV1>,
) -> Result<(), StorageError> {
    let target = transition.observation_target();
    let key = encode_vector_evidence_index_key(&target, mutation.target().key())
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    let current_bytes = access.read_command_value(JournalTable::VectorEvidenceIndex, &key)?;
    let current_index = current_bytes
        .as_deref()
        .map(|value| decode_vector_evidence_index_v1(value).map(decoded_value))
        .transpose()?;
    match (current, current_index.as_ref()) {
        (Some(evidence), Some(index)) if index.matches_evidence(evidence) => {}
        (None, None) => {}
        _ => return Err(storage_error(StorageErrorKind::InvariantViolation)),
    }

    match mutation {
        riffdb_storage_api::VectorEvidenceMutationV1::Put(value) => {
            let successor = VectorEvidenceIndexEntryV1::from_evidence(value)
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            let encoded = encode_vector_evidence_index_v1(&successor)?;
            access.put_proven_command_value(
                JournalTable::VectorEvidenceIndex,
                key,
                current_bytes,
                encoded,
            )?;
        }
        riffdb_storage_api::VectorEvidenceMutationV1::Delete { .. } => {
            let Some(current) = current_bytes else {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            };
            access.delete_proven_command_value(JournalTable::VectorEvidenceIndex, key, current)?;
        }
    }
    Ok(())
}

/// Maintains one partition/field observation from the exact evidence
/// predecessor already proven in this command's exclusive write transaction.
/// The observation mutation shares the entity/evidence journal transition, so
/// neither state can become visible without the other.
/// One command's vector observation rows, folded so each distinct row and
/// the lineage health row is put once, after the command's last transition on
/// it, proven against the value first read (ADR-0039 Amendment 3 decision 2).
#[derive(Default)]
struct VectorObservationFold {
    rows: BTreeMap<Vec<u8>, FoldedObservation>,
}

struct FoldedObservation {
    current_bytes: Option<Vec<u8>>,
    prior: Option<riffdb_storage_api::VectorObservationCountsV1>,
    folded: riffdb_storage_api::VectorObservationCountsV1,
    stale_entity_count_threshold: u64,
}

/// A row past its maximum at staging is an integrity defect: the contract
/// bounds every row's models and fields (ADR-0039 Amendment 3 decision 5).
fn observation_integrity(_: StorageValueError) -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

impl VectorObservationFold {
    fn apply(
        &mut self,
        access: &RedbWriteAccess,
        transition: &riffdb_storage_api::VectorEvidenceTransitionPlanV1,
        sequence: CommitSequence,
    ) -> Result<(), StorageError> {
        let target = transition.observation_target();
        let key = encode_vector_observation_key(&target)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let row = match self.rows.entry(key) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let current_bytes =
                    access.read_command_value(JournalTable::VectorObservations, entry.key())?;
                let prior = current_bytes
                    .as_deref()
                    .map(|value| decode_vector_observation_v1(value).map(decoded_value))
                    .transpose()?;
                let folded = prior.clone().unwrap_or_else(|| {
                    riffdb_storage_api::VectorObservationCountsV1::empty(target.clone(), sequence)
                });
                entry.insert(FoldedObservation {
                    current_bytes,
                    prior,
                    folded,
                    stale_entity_count_threshold: transition.stale_entity_count_threshold(),
                })
            }
        };
        if row.folded.target() != &target
            || row.stale_entity_count_threshold != transition.stale_entity_count_threshold()
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let classification = transition
            .classification_transition(sequence)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        row.folded
            .apply(&classification, sequence)
            .map_err(observation_integrity)
    }

    fn finish(
        self,
        access: &RedbWriteAccess,
        sequence: CommitSequence,
    ) -> Result<(), StorageError> {
        let Some(lineage) = self
            .rows
            .values()
            .next()
            .map(|row| row.folded.target().lineage().clone())
        else {
            return Ok(());
        };
        let health_key = encode_vector_health_observation_key(&lineage)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let health_current_bytes =
            access.read_command_value(JournalTable::VectorObservations, &health_key)?;
        let mut health = health_current_bytes
            .as_deref()
            .map(|value| decode_vector_health_observation_v1(value).map(decoded_value))
            .transpose()?
            .unwrap_or_else(|| VectorHealthObservationV1::empty(lineage.clone(), sequence));
        for (key, row) in self.rows {
            let target = row.folded.target().clone();
            if target.lineage() != &lineage {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            let present = row.folded.total_entities() != 0;
            health
                .apply_partition(
                    target.entity_type(),
                    target.vector_field(),
                    row.stale_entity_count_threshold,
                    row.prior.as_ref(),
                    present.then_some(&row.folded),
                    sequence,
                )
                .map_err(observation_integrity)?;
            match (present, row.current_bytes) {
                (true, current) => {
                    let encoded = encode_vector_observation_v1(&row.folded)?;
                    access.put_proven_command_value(
                        JournalTable::VectorObservations,
                        key,
                        current,
                        encoded,
                    )?;
                }
                (false, Some(current)) => access.delete_proven_command_value(
                    JournalTable::VectorObservations,
                    key,
                    current,
                )?,
                (false, None) => {}
            }
        }
        let health_encoded = encode_vector_health_observation_v1(&health)?;
        access.put_proven_command_value(
            JournalTable::VectorObservations,
            health_key,
            health_current_bytes,
            health_encoded,
        )
    }
}

fn journal_codec_error(error: JournalCodecError) -> StorageError {
    let kind = if error == JournalCodecError::LimitExceeded {
        StorageErrorKind::LimitExceeded
    } else {
        StorageErrorKind::InvariantViolation
    };
    storage_error(kind)
}

fn stage_application_allocator(
    access: &RedbWriteAccess,
    allocator: ApplicationSequenceAllocator,
) -> Result<(), StorageError> {
    let encoded = riffdb_storage_api::encode_application_sequence_allocator_v1(allocator)
        .map_err(codec_error)?;
    access
        .put_command_value(
            JournalTable::Meta,
            META_APPLICATION_SEQUENCE.as_bytes().to_vec(),
            encoded.into_bytes(),
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
    Ok(())
}

fn apply_entities(
    access: &RedbWriteAccess,
    records: &AtomicCommandRecordSet,
    encoded: Vec<Option<riffdb_storage_api::CanonicalStoredEnvelopeV1>>,
    observations: &mut BTreeMap<EntityTarget, EntityObservation>,
    observation_bytes: &mut BTreeMap<EntityTarget, Option<Vec<u8>>>,
) -> Result<Vec<CommittedEntityTransitionV1>, StorageError> {
    if records.entities().is_empty() {
        return Ok(Vec::new());
    }
    let mut transitions = Vec::with_capacity(records.entities().len());
    let mut retained_references = records.commit().entity_references().iter();
    for (ordinal, (mutation, bytes)) in records.entities().iter().zip(encoded).enumerate() {
        let target = mutation.target();
        let key = encode_entity_key(target.key());
        let observation = observations
            .get(target)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        if observation.expected_state() != mutation.expected() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        if mutation.is_delete()
            && !matches!(observation, EntityObservation::Present(record) if record == mutation.checked_image())
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let stored_head_bytes = access.read_command_value(JournalTable::EntityChainHeads, key)?;
        let stored_head = stored_head_bytes
            .as_deref()
            .map(|bytes| {
                riffdb_storage_api::decode_entity_chain_head_v1(bytes)
                    .map(|decoded| decoded.into_parts().0)
                    .map_err(codec_error)
            })
            .transpose()?;
        let (prior_state, prior_revision, prior_hash) = match (stored_head.as_ref(), observation) {
            (None, EntityObservation::Absent(_)) => (EntityChainStateV1::NeverExisted, 0, None),
            (Some(head), EntityObservation::Absent(_))
                if head.target() == target && head.state() == EntityChainStateV1::Deleted =>
            {
                (
                    head.state(),
                    head.chain_revision(),
                    Some(head.last_transition_hash()),
                )
            }
            (Some(head), EntityObservation::Present(record)) => {
                let expected_state = EntityChainStateV1::Live {
                    version: record.entity_version(),
                    value_hash: riffdb_storage_api::derive_entity_record_hash_v1(record)
                        .map_err(invariant_value)?,
                };
                if head.target() != target || head.state() != expected_state {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                (
                    head.state(),
                    head.chain_revision(),
                    Some(head.last_transition_hash()),
                )
            }
            _ => return Err(storage_error(StorageErrorKind::CorruptData)),
        };
        let next_state = match mutation.live_post_image() {
            Some(post_image) => {
                let reference = retained_references
                    .next()
                    .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
                if reference.target() != target
                    || reference.entity_version() != post_image.entity_version()
                {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                }
                EntityChainStateV1::Live {
                    version: reference.entity_version(),
                    // AtomicCommandRecordSet construction already proved this
                    // retained reference against the exact post-image. Consume
                    // that proof instead of rebuilding and hashing the same
                    // canonical preimage on the authoritative apply lane.
                    value_hash: reference.post_image_hash(),
                }
            }
            None => EntityChainStateV1::Deleted,
        };
        let transition = CommittedEntityTransitionV1::new(
            records.assignment().assigned(),
            u32::try_from(ordinal).map_err(|_| storage_error(StorageErrorKind::LimitExceeded))?,
            target.clone(),
            prior_state,
            prior_revision,
            prior_hash,
            next_state,
        )
        .map_err(invariant_value)?;
        let next_head = match stored_head {
            Some(head) => head.apply(&transition),
            None => EntityChainHeadV1::from_genesis(&transition),
        }
        .map_err(invariant_value)?;
        let encoded_head =
            riffdb_storage_api::encode_entity_chain_head_v1(&next_head).map_err(codec_error)?;
        access.put_proven_command_value(
            JournalTable::EntityChainHeads,
            key.to_vec(),
            stored_head_bytes,
            encoded_head,
        )?;
        let proven_current = observation_bytes
            .get(target)
            .cloned()
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        if proven_current.is_some() != matches!(observation, EntityObservation::Present(_)) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        access.note_mutated_entity_partition(
            target.entity_type_id(),
            records.commit().partition_hash(),
        );
        let next_bytes = bytes.as_ref().map(|value| value.as_bytes().to_vec());
        match (bytes, proven_current) {
            (Some(bytes), current) => access.put_proven_command_value(
                JournalTable::Entities,
                key.to_vec(),
                current,
                bytes,
            )?,
            (None, Some(current)) => {
                access.delete_proven_command_value(JournalTable::Entities, key.to_vec(), current)?
            }
            (None, None) => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
        let next_observation = match mutation.live_post_image() {
            Some(post_image) => EntityObservation::Present(post_image.clone()),
            None => EntityObservation::Absent(target.clone()),
        };
        observations.insert(target.clone(), next_observation);
        observation_bytes.insert(target.clone(), next_bytes);
        transitions.push(transition);
    }
    if retained_references.next().is_some() {
        return Err(storage_error(StorageErrorKind::InvariantViolation));
    }
    Ok(transitions)
}

const MAX_COMMITTED_SELECTION_RESUME_ENTRIES: usize = 64;

struct CommittedSelectionResumeEntry {
    segment_digest: riffdb_storage_api::CommandSegmentDigestV1,
    epoch: IndexEpochPosition,
    prefix: Vec<u8>,
    resume_key: Vec<u8>,
}

static COMMITTED_SELECTION_RESUME_KEYS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::VecDeque<CommittedSelectionResumeEntry>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::VecDeque::new()));

fn lookup_committed_selection_resume_key(
    access: &RedbWriteAccess,
    epoch: IndexEpochPosition,
    prefix: &[u8],
) -> Option<Vec<u8>> {
    let (_, segment_digest) = last_command_segment(access).ok()??;
    let guard = COMMITTED_SELECTION_RESUME_KEYS.lock().ok()?;
    guard
        .iter()
        .rev()
        .find(|entry| {
            entry.segment_digest == segment_digest
                && entry.epoch == epoch
                && entry.prefix.as_slice() == prefix
        })
        .map(|entry| entry.resume_key.clone())
}

fn record_committed_selection_resume_keys(
    segment_digest: riffdb_storage_api::CommandSegmentDigestV1,
    index_generations: &BTreeMap<PartitionIndexTarget, IndexEpochPosition>,
    selection_resume_keys: &SelectionResumeMap,
) {
    if selection_resume_keys.is_empty() {
        return;
    }
    let Ok(mut guard) = COMMITTED_SELECTION_RESUME_KEYS.lock() else {
        return;
    };
    for (prefix, (target, resume_key)) in selection_resume_keys {
        let Some(&epoch) = index_generations.get(target) else {
            continue;
        };
        if guard.len() >= MAX_COMMITTED_SELECTION_RESUME_ENTRIES {
            guard.pop_front();
        }
        guard.push_back(CommittedSelectionResumeEntry {
            segment_digest,
            epoch,
            prefix: prefix.clone(),
            resume_key: resume_key.clone(),
        });
    }
}

fn rewind_committed_selection_resume_keys(key: &[u8]) {
    let Ok(mut guard) = COMMITTED_SELECTION_RESUME_KEYS.lock() else {
        return;
    };
    for entry in guard.iter_mut() {
        if key.starts_with(entry.prefix.as_slice()) && key < entry.resume_key.as_slice() {
            entry.resume_key = key.to_vec();
        }
    }
}

fn apply_index_entries(
    access: &RedbWriteAccess,
    records: &AtomicCommandRecordSet,
    encoded: Vec<Option<riffdb_storage_api::CanonicalStoredEnvelopeV1>>,
    selection_resume_keys: &mut SelectionResumeMap,
) -> Result<(), StorageError> {
    if records.index_entries().is_empty() {
        return Ok(());
    }
    for (mutation, bytes) in records.index_entries().iter().zip(encoded) {
        let key = encode_index_entry_key(mutation.key());
        match (mutation, bytes) {
            (IndexEntryMutationV1::Delete(_), None) => {
                let Some(current) =
                    access.read_command_value(JournalTable::SecondaryIndexes, key)?
                else {
                    return Err(storage_error(StorageErrorKind::InvariantViolation));
                };
                access.delete_proven_command_value(
                    JournalTable::SecondaryIndexes,
                    key.to_vec(),
                    current,
                )?;
            }
            (IndexEntryMutationV1::Put(_), Some(bytes)) => {
                for (prefix, (_, resume)) in selection_resume_keys.iter_mut() {
                    if key.starts_with(prefix.as_slice()) && key < resume.as_slice() {
                        *resume = key.to_vec();
                    }
                }
                rewind_committed_selection_resume_keys(key);
                let current = access.read_command_value(JournalTable::SecondaryIndexes, key)?;
                access.put_proven_command_value(
                    JournalTable::SecondaryIndexes,
                    key.to_vec(),
                    current,
                    bytes,
                )?;
            }
            _ => return Err(storage_error(StorageErrorKind::InvariantViolation)),
        }
    }
    Ok(())
}

fn apply_index_epochs(
    access: &RedbWriteAccess,
    records: &AtomicCommandRecordSet,
    encoded: Vec<riffdb_storage_api::CanonicalStoredEnvelopeV1>,
    generations: &mut BTreeMap<PartitionIndexTarget, IndexEpochPosition>,
    pending: &mut BTreeMap<PartitionIndexTarget, PendingIndexGenerationPostImage>,
) -> Result<(), StorageError> {
    if records.index_epochs().is_empty() {
        return Ok(());
    }
    for (advance, bytes) in records.index_epochs().iter().zip(encoded) {
        if generations.get(advance.post_image().target()) != Some(&advance.prior()) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        match pending.get(advance.post_image().target()) {
            Some(prior)
                if IndexEpochPosition::Value(prior.final_record.epoch()) != advance.prior() =>
            {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
            _ => {}
        }
        let key = encode_partition_index_key(advance.post_image().target());
        let prior_bytes = match pending.get(advance.post_image().target()) {
            Some(prior) => Some(prior.final_bytes.as_bytes().to_vec()),
            None => access.read_command_value(JournalTable::IndexEpochs, &key)?,
        };
        let physical = match prior_bytes.as_deref() {
            Some(before) => {
                let row = decoded_value(decode_index_epoch_v1(before)?);
                if row.target() != advance.post_image().target() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                IndexEpochPosition::Value(row.epoch())
            }
            None => IndexEpochPosition::BeforeFirst,
        };
        if physical != advance.prior() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let logical = match prior_bytes.as_deref() {
            Some(before) => {
                JournalMutation::replace(JournalTable::IndexEpochs, key, before, bytes.as_bytes())
            }
            None => JournalMutation::put(JournalTable::IndexEpochs, key, bytes.as_bytes()),
        }
        .map_err(journal_codec_error)?;
        access.capture_logical_command_mutation(&logical)?;
        let initial = pending
            .get(advance.post_image().target())
            .map_or(advance.prior(), |prior| prior.initial);
        pending.insert(
            advance.post_image().target().clone(),
            PendingIndexGenerationPostImage {
                initial,
                final_record: advance.post_image().clone(),
                final_bytes: bytes,
            },
        );
        generations.insert(
            advance.post_image().target().clone(),
            IndexEpochPosition::Value(advance.next()),
        );
    }
    Ok(())
}

fn flush_index_generation_post_images(core: &mut BatchCore) -> Result<(), StorageError> {
    if core.pending_index_generations.is_empty() {
        return Ok(());
    }
    let pending = std::mem::take(&mut core.pending_index_generations);
    for (target, post_image) in pending {
        if post_image.final_record.target() != &target
            || core.index_generations.get(&target)
                != Some(&IndexEpochPosition::Value(post_image.final_record.epoch()))
        {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        let key = encode_partition_index_key(&target);
        let prior_bytes = core
            .access
            .read_command_value(JournalTable::IndexEpochs, key.as_slice())?;
        let physical = match prior_bytes.as_deref() {
            Some(bytes) => {
                let decoded = decoded_value(decode_index_epoch_v1(bytes)?);
                if decoded.target() != &target {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                IndexEpochPosition::Value(decoded.epoch())
            }
            None => IndexEpochPosition::BeforeFirst,
        };
        if physical != post_image.initial {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        core.access.put_proven_command_value(
            JournalTable::IndexEpochs,
            key.to_vec(),
            prior_bytes,
            post_image.final_bytes,
        )?;
    }
    Ok(())
}

fn read_application_allocator(
    access: &RedbWriteAccess,
) -> Result<ApplicationSequenceAllocator, StorageError> {
    let value = access
        .read_command_value(JournalTable::Meta, META_APPLICATION_SEQUENCE.as_bytes())?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    decode_application_sequence_allocator_v1(&value).map(decoded_value)
}

fn read_admission(
    access: &RedbWriteAccess,
    identity: &IdempotencyIdentity,
) -> Result<Option<StoredAdmissionStateV1>, StorageError> {
    let key = identity_key(identity)?;
    let physical_key = encode_idempotency_key(&key);
    let pending = access
        .read_command_value(JournalTable::IdempotencyPending, physical_key)?
        .map(|value| decode_pending_admission_v1(&value).map(decoded_value))
        .transpose()?;
    let physical = access
        .read_command_value(JournalTable::Idempotency, physical_key)?
        .map(|value| decode_idempotency_record_v1(&value).map(decoded_value))
        .transpose()?;
    let derived = command_outcome_from_write_indexes(access, identity)?;
    let terminal = match (physical, derived) {
        (None, None) => None,
        (None, Some(value)) => Some(IdempotencyRecordV1::StoredOutcome(value)),
        (Some(IdempotencyRecordV1::CommandLocator(locator)), Some(value))
            if locator.commit_sequence() == value.commit_sequence() =>
        {
            Some(IdempotencyRecordV1::StoredOutcome(value))
        }
        (Some(IdempotencyRecordV1::StoredOutcome(physical)), Some(derived))
            if physical == derived =>
        {
            Some(IdempotencyRecordV1::StoredOutcome(physical))
        }
        (Some(value), None) => Some(value),
        _ => return Err(storage_error(StorageErrorKind::CorruptData)),
    };
    match (pending, terminal) {
        (None, None) => Ok(None),
        (Some(value), None) if value.identity() == identity => {
            Ok(Some(StoredAdmissionStateV1::Pending(value)))
        }
        (None, Some(IdempotencyRecordV1::StoredOutcome(value))) if value.identity() == identity => {
            Ok(Some(StoredAdmissionStateV1::StoredOutcome(value)))
        }
        (None, Some(IdempotencyRecordV1::ExecutionFailed(value)))
            if value.pending().identity() == identity =>
        {
            Ok(Some(StoredAdmissionStateV1::ExecutionFailed(value)))
        }
        _ => Err(storage_error(StorageErrorKind::CorruptData)),
    }
}

fn read_admission_from_tables(
    pending: &impl ReadableTable<&'static [u8], &'static [u8]>,
    terminal: &impl ReadableTable<&'static [u8], &'static [u8]>,
    commits: &impl ReadableTable<&'static [u8], &'static [u8]>,
    events: &impl ReadableTable<&'static [u8], &'static [u8]>,
    identity: &IdempotencyIdentity,
    derived: Option<StoredOutcomeV1>,
) -> Result<Option<StoredAdmissionStateV1>, StorageError> {
    let key = identity_key(identity)?;
    let pending = pending
        .get(encode_idempotency_key(&key))
        .map_err(precommit_storage_error)?
        .map(|value| decode_pending_admission_v1(value.value()).map(decoded_value))
        .transpose()?;
    let terminal = terminal
        .get(encode_idempotency_key(&key))
        .map_err(precommit_storage_error)?
        .map(|value| decode_idempotency_record_v1(value.value()).map(decoded_value))
        .transpose()?;
    let physical = match terminal {
        Some(IdempotencyRecordV1::CommandLocator(locator)) => {
            let capsule = command_member_at(commits, events, locator.commit_sequence())?
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?
                .into_base();
            if capsule.commit_sequence() != locator.commit_sequence() {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            Some(IdempotencyRecordV1::StoredOutcome(
                capsule.outcome().clone(),
            ))
        }
        other => other,
    };
    let terminal = match (physical, derived) {
        (None, None) => None,
        (None, Some(value)) => Some(IdempotencyRecordV1::StoredOutcome(value)),
        (Some(value), None) => Some(value),
        (Some(IdempotencyRecordV1::StoredOutcome(physical)), Some(derived))
            if physical == derived =>
        {
            Some(IdempotencyRecordV1::StoredOutcome(physical))
        }
        _ => return Err(storage_error(StorageErrorKind::CorruptData)),
    };
    match (pending, terminal) {
        (None, None) => Ok(None),
        (Some(value), None) if value.identity() == identity => {
            Ok(Some(StoredAdmissionStateV1::Pending(value)))
        }
        (None, Some(IdempotencyRecordV1::StoredOutcome(value))) if value.identity() == identity => {
            Ok(Some(StoredAdmissionStateV1::StoredOutcome(value)))
        }
        (None, Some(IdempotencyRecordV1::ExecutionFailed(value)))
            if value.pending().identity() == identity =>
        {
            Ok(Some(StoredAdmissionStateV1::ExecutionFailed(value)))
        }
        (None, Some(IdempotencyRecordV1::CommandLocator(_))) => {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
        _ => Err(storage_error(StorageErrorKind::CorruptData)),
    }
}

fn command_outcome_from_member(
    located: &crate::command_locator_read::LocatedCommand,
    locator: crate::transient::CommandDerivedLocator,
    identity: &IdempotencyIdentity,
) -> Result<StoredOutcomeV1, StorageError> {
    if locator.member != CommandDerivedMemberV1::Command || locator.member_ordinal != 0 {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    let command = located.command();
    let outcome = command.base().outcome();
    if outcome.identity() != identity
        || command.commit_sequence() < located.segment_first()
        || command.commit_sequence() > located.segment_last()
    {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(outcome.clone())
}

fn command_outcome_from_write_indexes(
    access: &RedbWriteAccess,
    identity: &IdempotencyIdentity,
) -> Result<Option<StoredOutcomeV1>, StorageError> {
    let key = identity_key(identity)?;
    let exact_key = encode_idempotency_key(&key);
    let Some((located, locator)) =
        access.command_derived_member(CommandDerivedIndexKindV1::Idempotency, exact_key)?
    else {
        return Ok(None);
    };
    command_outcome_from_member(&located, locator, identity).map(Some)
}

pub(crate) fn matching_admissions(
    access: &RedbWriteAccess,
    candidates: &IdempotencyLookupCandidatesV1,
) -> Result<Vec<StoredAdmissionStateV1>, StorageError> {
    let mut matches = Vec::new();
    for identity in candidates.as_slice() {
        if let Some(value) = read_admission(access, identity)? {
            matches.push(value);
        }
    }
    Ok(matches)
}

fn matching_admissions_from_tables(
    pending: &impl ReadableTable<&'static [u8], &'static [u8]>,
    terminal: &impl ReadableTable<&'static [u8], &'static [u8]>,
    commits: &impl ReadableTable<&'static [u8], &'static [u8]>,
    events: &impl ReadableTable<&'static [u8], &'static [u8]>,
    candidates: &IdempotencyLookupCandidatesV1,
    mut derived: impl FnMut(&IdempotencyIdentity) -> Result<Option<StoredOutcomeV1>, StorageError>,
) -> Result<Vec<StoredAdmissionStateV1>, StorageError> {
    let mut matches = Vec::new();
    for identity in candidates.as_slice() {
        if let Some(value) = read_admission_from_tables(
            pending,
            terminal,
            commits,
            events,
            identity,
            derived(identity)?,
        )? {
            matches.push(value);
        }
    }
    Ok(matches)
}

fn matching_admissions_from_access(
    ports: &RedbOperationalPorts,
    access: &RedbReadAccess,
    candidates: &IdempotencyLookupCandidatesV1,
) -> Result<Vec<StoredAdmissionStateV1>, StorageError> {
    let mut matches = Vec::new();
    for identity in candidates.as_slice() {
        let key = identity_key(identity)?;
        let physical_key = encode_idempotency_key(&key);
        let pending = access
            .read_value(JournalTable::IdempotencyPending, physical_key)?
            .map(|value| decode_pending_admission_v1(&value).map(decoded_value))
            .transpose()?;
        let terminal = access
            .read_value(JournalTable::Idempotency, physical_key)?
            .map(|value| decode_idempotency_record_v1(&value).map(decoded_value))
            .transpose()?;
        let physical = match terminal {
            Some(IdempotencyRecordV1::CommandLocator(locator)) => {
                let capsule = command_member_at_access(access, locator.commit_sequence())?
                    .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?
                    .into_base();
                if capsule.commit_sequence() != locator.commit_sequence() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                Some(IdempotencyRecordV1::StoredOutcome(
                    capsule.outcome().clone(),
                ))
            }
            other => other,
        };
        let derived = command_outcome_from_operational_indexes(ports, access, identity)?;
        let terminal = match (physical, derived) {
            (None, None) => None,
            (None, Some(value)) => Some(IdempotencyRecordV1::StoredOutcome(value)),
            (Some(value), None) => Some(value),
            (Some(IdempotencyRecordV1::StoredOutcome(physical)), Some(derived))
                if physical == derived =>
            {
                Some(IdempotencyRecordV1::StoredOutcome(physical))
            }
            _ => return Err(storage_error(StorageErrorKind::CorruptData)),
        };
        let value = match (pending, terminal) {
            (None, None) => None,
            (Some(value), None) if value.identity() == identity => {
                Some(StoredAdmissionStateV1::Pending(value))
            }
            (None, Some(IdempotencyRecordV1::StoredOutcome(value)))
                if value.identity() == identity =>
            {
                Some(StoredAdmissionStateV1::StoredOutcome(value))
            }
            (None, Some(IdempotencyRecordV1::ExecutionFailed(value)))
                if value.pending().identity() == identity =>
            {
                Some(StoredAdmissionStateV1::ExecutionFailed(value))
            }
            _ => return Err(storage_error(StorageErrorKind::CorruptData)),
        };
        if let Some(value) = value {
            matches.push(value);
        }
    }
    Ok(matches)
}

fn command_outcome_from_operational_indexes(
    ports: &RedbOperationalPorts,
    access: &RedbReadAccess,
    identity: &IdempotencyIdentity,
) -> Result<Option<StoredOutcomeV1>, StorageError> {
    let key = identity_key(identity)?;
    let exact_key = encode_idempotency_key(&key);
    // ADR-0420 decision 4: the caller's own pinned view answers, and absence
    // from it is authoritative.
    let Some((located, locator)) = crate::command_locator_read::command_member(
        access,
        Some(ports.locator_cache_scope()),
        CommandDerivedIndexKindV1::Idempotency,
        exact_key,
    )?
    else {
        return Ok(None);
    };
    command_outcome_from_member(&located, locator, identity).map(Some)
}

fn stored_admission_lineage(existing: &StoredAdmissionStateV1) -> riffdb_types::CapabilityId {
    match existing {
        StoredAdmissionStateV1::Pending(value) => value.lineage_id(),
        StoredAdmissionStateV1::StoredOutcome(value) => value.lineage_id(),
        StoredAdmissionStateV1::ExecutionFailed(value) => value.pending().lineage_id(),
    }
}

fn admission_result(
    existing: &StoredAdmissionStateV1,
    proposed: &StoredPendingAdmissionV1,
) -> AdmissionResultV1 {
    if stored_admission_lineage(existing) != proposed.lineage_id() {
        return AdmissionResultV1::KeyHeldByAnotherCapability;
    }
    let equal_input = match existing {
        StoredAdmissionStateV1::Pending(value) => {
            value.canonical_input_hash() == proposed.canonical_input_hash()
        }
        StoredAdmissionStateV1::StoredOutcome(value) => {
            value.canonical_input_hash() == proposed.canonical_input_hash()
        }
        StoredAdmissionStateV1::ExecutionFailed(value) => {
            value.pending().canonical_input_hash() == proposed.canonical_input_hash()
        }
    };
    if !equal_input {
        return AdmissionResultV1::InputMismatch;
    }
    match existing {
        StoredAdmissionStateV1::Pending(value) => AdmissionResultV1::Resumed(value.clone()),
        StoredAdmissionStateV1::StoredOutcome(value) => {
            AdmissionResultV1::StoredOutcome(value.clone())
        }
        StoredAdmissionStateV1::ExecutionFailed(value) => {
            AdmissionResultV1::ExecutionFailed(value.clone())
        }
    }
}

fn plan_bundle_exists(
    access: &RedbWriteAccess,
    plan: &riffdb_storage_api::ExecutablePlanRef,
) -> Result<bool, StorageError> {
    let lineage = plan.contract_lineage();
    let version = plan.contract_version();
    let hash = plan.contract_bundle_hash();
    let retirement_key = crate::keys::encode_contract_write_retirement_key(hash);
    let has_retirement_edge = if let Some(value) = access.read_checkpoint_byte_value(
        crate::layout::CONTRACT_WRITE_RETIREMENTS,
        retirement_key.as_slice(),
    )? {
        let retirement =
            riffdb_storage_api::proto_codec::decode_contract_write_retirement_v1(&value)
                .map_err(crate::error::codec_error)?;
        if retirement.value().artifacts().parent() != hash {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        true
    } else {
        false
    };
    if writer_serving_floor(access, lineage)?.map_or(has_retirement_edge, |floor| version < floor) {
        return Ok(false);
    }
    exact_bundle_exists(access, lineage, version, hash)
}

fn trigger_catalog_mismatch(
    access: &RedbWriteAccess,
    trigger: &riffdb_storage_api::DurableKeySchemaBindingV1,
) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
    let encoded = access
        .read_checkpoint_byte_value(
            crate::layout::CATALOG_ACTIVE,
            crate::layout::CATALOG_ACTIVE_KEY.as_slice(),
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let active = decoded_value(crate::codec::decode_active_catalog_pointer_v1(&encoded)?);
    let active_version = active.contract_version();
    let served = trigger.lineage() == active.lineage()
        && match trigger.contract_version().cmp(&active_version) {
            std::cmp::Ordering::Greater => false,
            std::cmp::Ordering::Equal => trigger.bundle_hash() == active.bundle_hash(),
            std::cmp::Ordering::Less => {
                // Without a persisted window, only the active version is
                // served. Retained bytes alone do not admit predecessor policy.
                writer_serving_floor(access, trigger.lineage())?
                    .is_some_and(|floor| floor <= trigger.contract_version())
                    && exact_bundle_exists(
                        access,
                        trigger.lineage(),
                        trigger.contract_version(),
                        trigger.bundle_hash(),
                    )?
            }
        };
    Ok((!served).then_some(active_version))
}

fn writer_serving_floor(
    access: &RedbWriteAccess,
    lineage: &riffdb_types::ContractLineage,
) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
    let floor_key = crate::keys::encode_catalog_serving_floor_key(lineage)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    access
        .read_checkpoint_byte_value(
            crate::layout::CONTRACT_WRITE_RETIREMENTS,
            floor_key.as_slice(),
        )?
        .map(|bytes| {
            crate::keys::decode_catalog_serving_floor_value(lineage, &bytes)
                .map(|(version, _)| version)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))
        })
        .transpose()
}

fn exact_bundle_exists(
    access: &RedbWriteAccess,
    lineage: &riffdb_types::ContractLineage,
    version: riffdb_types::ContractVersion,
    hash: riffdb_types::ContractBundleHash,
) -> Result<bool, StorageError> {
    let key = encode_contract_bundle_key(lineage, version)
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    let Some(value) = access.read_checkpoint_byte_value(CONTRACT_BUNDLES, key.as_slice())? else {
        return Ok(false);
    };
    let bundle = decoded_value(crate::codec::decode_contract_bundle_v1(&value)?);
    Ok(bundle.lineage() == lineage
        && bundle.contract_version() == version
        && bundle.bundle_hash() == hash)
}

fn plan_bundle_exists_from_tables(
    retirements: &impl ReadableTable<&'static [u8], &'static [u8]>,
    bundles: &impl ReadableTable<&'static [u8], &'static [u8]>,
    plan: &riffdb_storage_api::ExecutablePlanRef,
) -> Result<bool, StorageError> {
    let retirement_key =
        crate::keys::encode_contract_write_retirement_key(plan.contract_bundle_hash());
    let has_retirement_edge = if let Some(value) = retirements
        .get(retirement_key.as_slice())
        .map_err(precommit_storage_error)?
    {
        let retirement =
            riffdb_storage_api::proto_codec::decode_contract_write_retirement_v1(value.value())
                .map_err(crate::error::codec_error)?;
        if retirement.value().artifacts().parent() != plan.contract_bundle_hash() {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        true
    } else {
        false
    };
    if let Some((floor_version, _)) =
        crate::administration::read_serving_floor_from_table(retirements, plan.contract_lineage())?
    {
        if plan.contract_version() < floor_version {
            return Ok(false);
        }
    } else if has_retirement_edge {
        return Ok(false);
    }
    let key = encode_contract_bundle_key(plan.contract_lineage(), plan.contract_version())
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
    let Some(value) = bundles
        .get(key.as_slice())
        .map_err(precommit_storage_error)?
    else {
        return Ok(false);
    };
    let bundle = decoded_value(crate::codec::decode_contract_bundle_v1(value.value())?);
    Ok(bundle.lineage() == plan.contract_lineage()
        && bundle.contract_version() == plan.contract_version()
        && bundle.bundle_hash() == plan.contract_bundle_hash())
}

fn current_state_uncached(
    transaction: &crate::store::OperationalWriteTransaction,
    request: &ValidationReadRequest,
) -> Result<TransactionCurrentState, StorageError> {
    let mut builder = TransactionCurrentStateBuilder::new(request);
    if !request.binding_targets().is_empty()
        || !request.root_validation_targets().is_empty()
        || !request.cascade_targets().is_empty()
        || !request.passed_over_selection_targets().is_empty()
    {
        let entities = transaction.open_table(ENTITIES).map_err(table_error)?;
        for target in request.binding_targets() {
            builder
                .push_binding(entity_observation_from_table(&entities, target)?)
                .map_err(materialization_value)?;
        }
        for target in request.root_validation_targets() {
            builder
                .push_root_validation(entity_observation_from_table(&entities, target)?)
                .map_err(materialization_value)?;
        }
        for (index, target) in request.cascade_targets().iter().enumerate() {
            // A predecessor past a cut-off is never read (ADR-0424
            // Amendment 2).
            let observation = if request.cascade_target_is_unread(index) {
                EntityObservation::Absent(target.clone())
            } else {
                entity_observation_from_table(&entities, target)?
            };
            builder
                .push_cascade_predecessor(observation)
                .map_err(materialization_value)?;
        }
        for target in request.passed_over_selection_targets() {
            let expected = entity_observation_from_table(&entities, target)?.expected_state();
            builder
                .push_passed_over_selection(target.clone(), expected)
                .map_err(materialization_value)?;
        }
    }
    if !request.range_targets().is_empty() {
        let epochs = transaction.open_table(INDEX_EPOCHS).map_err(table_error)?;
        for target in request.range_targets() {
            let epoch = if target.is_point_validated() {
                IndexEpochPosition::BeforeFirst
            } else {
                epoch_position_from_table(&epochs, target.generation_target())?
            };
            builder
                .push_range(CurrentRangeObservation::new(target.clone(), epoch))
                .map_err(materialization_value)?;
        }
    }
    builder.finish().map_err(materialization_value)
}

fn current_state_cached(
    core: &mut BatchCore,
    request: &ValidationReadRequest,
) -> Result<TransactionCurrentState, StorageError> {
    let mut builder = TransactionCurrentStateBuilder::new(request);
    for target in request.binding_targets() {
        builder
            .push_binding(cached_entity_observation(core, target)?)
            .map_err(materialization_value)?;
    }
    for target in request.root_validation_targets() {
        builder
            .push_root_validation(cached_entity_observation(core, target)?)
            .map_err(materialization_value)?;
    }
    for (index, target) in request.cascade_targets().iter().enumerate() {
        let observation = if request.cascade_target_is_unread(index) {
            EntityObservation::Absent(target.clone())
        } else {
            cached_entity_observation(core, target)?
        };
        builder
            .push_cascade_predecessor(observation)
            .map_err(materialization_value)?;
    }
    for target in request.range_targets() {
        let epoch = if target.is_point_validated() {
            IndexEpochPosition::BeforeFirst
        } else {
            cached_index_generation(core, target.generation_target())?
        };
        builder
            .push_range(CurrentRangeObservation::new(target.clone(), epoch))
            .map_err(materialization_value)?;
    }
    for target in request.passed_over_selection_targets() {
        let expected = cached_entity_observation(core, target)?.expected_state();
        builder
            .push_passed_over_selection(target.clone(), expected)
            .map_err(materialization_value)?;
    }
    builder.finish().map_err(materialization_value)
}

fn transaction_current_policy_state(
    core: &BatchCore,
    request: &TransactionCurrentPolicyRequestV1,
) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
    transaction_current_policy_state_from_access(&core.access, request)
}

fn transaction_current_policy_state_from_access(
    access: &RedbWriteAccess,
    request: &TransactionCurrentPolicyRequestV1,
) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
    let capability = access
        .read_command_capability_bytes(request.capability_id())?
        .map(|value| {
            let record = decoded_value(decode_capability_record_v1(&value)?);
            if record.capability_id() != request.capability_id() {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            Ok(record)
        })
        .transpose()?;
    let mut relationship_exists = Vec::with_capacity(request.lookups().len());
    for lookup in request.lookups() {
        let upper = exclusive_prefix_end(lookup.index_prefix())
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let mut exists = false;
        let rows = access.read_command_range(
            JournalTable::SecondaryIndexes,
            lookup.index_prefix(),
            &upper,
            MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1),
        )?;
        if rows.len() > MAX_INDEX_SCAN_INSPECTED_ENTRIES {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        for (key, value) in rows {
            let physical = decode_index_entry_key(&key)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            let record = decoded_value(decode_index_entry_v2(&value)?);
            if record.key() != &physical {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if record.key().index_id() == lookup.index_id()
                && record.partition_key() == lookup.partition()
            {
                exists = true;
                break;
            }
        }
        relationship_exists.push(exists);
    }
    TransactionCurrentPolicyStateV1::new(request, capability, relationship_exists)
        .map_err(materialization_value)
}

/// Reads one row-policy request from a committed read view (ADR-0424).
///
/// Capability rows are not journal tables, so the read view's root carries
/// them; relationship evidence uses the overlay-aware index range read.
pub(crate) fn policy_state_from_read_access(
    access: &crate::store::RedbReadAccess,
    request: &TransactionCurrentPolicyRequestV1,
) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
    let key = crate::keys::encode_capability_key(request.capability_id());
    let capability = access
        .open_table(crate::layout::CAPABILITIES)
        .map_err(crate::error::table_error)?
        .get(key.as_slice())
        .map_err(crate::error::precommit_storage_error)?
        .map(|value| {
            let record = decoded_value(decode_capability_record_v1(value.value())?);
            if record.capability_id() != request.capability_id() {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            Ok(record)
        })
        .transpose()?;
    let mut relationship_exists = Vec::with_capacity(request.lookups().len());
    for lookup in request.lookups() {
        let upper = exclusive_prefix_end(lookup.index_prefix())
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let rows = access.read_range(
            JournalTable::SecondaryIndexes,
            lookup.index_prefix(),
            &upper,
            MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1),
        )?;
        if rows.len() > MAX_INDEX_SCAN_INSPECTED_ENTRIES {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let mut exists = false;
        for (key, value) in rows {
            let physical = decode_index_entry_key(&key)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            let record = decoded_value(decode_index_entry_v2(&value)?);
            if record.key() != &physical {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if record.key().index_id() == lookup.index_id()
                && record.partition_key() == lookup.partition()
            {
                exists = true;
                break;
            }
        }
        relationship_exists.push(exists);
    }
    TransactionCurrentPolicyStateV1::new(request, capability, relationship_exists)
        .map_err(materialization_value)
}

fn transaction_current_vector_evidence(
    core: &BatchCore,
    request: &VectorEvidenceReadRequestV1,
) -> Result<TransactionCurrentVectorEvidenceV1, StorageError> {
    let mut observations = Vec::with_capacity(request.targets().len());
    for target in request.targets() {
        let key = encode_vector_evidence_key(target.target().key(), target.vector_field())
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        let observation = core
            .access
            .read_command_value(JournalTable::VectorEvidence, &key)?
            .map(|bytes| {
                let row: StoredVectorEvidenceV1 = decoded_value(decode_vector_evidence_v1(&bytes)?);
                if row.target() != target.target() || row.vector_field() != target.vector_field() {
                    return Err(storage_error(StorageErrorKind::CorruptData));
                }
                Ok(row)
            })
            .transpose()?;
        observations.push(observation);
    }
    TransactionCurrentVectorEvidenceV1::new(request.clone(), observations)
        .map_err(materialization_value)
}

fn transaction_current_active_constraints(
    core: &BatchCore,
    targets: &[EntityTarget],
    restrict_ranges: &[IndexRangeTarget],
    max_entries_per_range: usize,
) -> Result<(Vec<EntityObservation>, Vec<Vec<IndexEntryKey>>), StorageError> {
    let mut entities = Vec::with_capacity(targets.len());
    for target in targets {
        if let Some(observation) = core.entity_observations.get(target) {
            entities.push(observation.clone());
        } else {
            let (observation, _) = entity_observation_from_access(&core.access, target)?;
            entities.push(observation);
        }
    }
    let mut ranges = Vec::with_capacity(restrict_ranges.len());
    for range in restrict_ranges {
        let prefix = range.prefix().as_bytes();
        let upper = exclusive_prefix_end(prefix)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
        let scan_limit = max_entries_per_range
            .saturating_add(1)
            .min(MAX_INDEX_SCAN_INSPECTED_ENTRIES.saturating_add(1));
        let rows = core.access.read_command_range(
            JournalTable::SecondaryIndexes,
            prefix,
            upper.as_slice(),
            scan_limit,
        )?;
        if rows.len() > MAX_INDEX_SCAN_INSPECTED_ENTRIES {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let mut matched = Vec::new();
        for (key, value) in rows {
            let physical = decode_index_entry_key(&key)
                .map_err(|_| storage_error(StorageErrorKind::CorruptData))?;
            let record = decoded_value(decode_index_entry_v2(&value)?);
            if record.key() != &physical {
                return Err(storage_error(StorageErrorKind::CorruptData));
            }
            if record.key().index_id() == range.generation_target().index_id()
                && record.partition_key() == range.generation_target().partition_key()
            {
                matched.push(physical);
                if matched.len() >= max_entries_per_range {
                    break;
                }
            }
        }
        ranges.push(matched);
    }
    Ok((entities, ranges))
}

fn cached_entity_observation(
    core: &mut BatchCore,
    target: &EntityTarget,
) -> Result<EntityObservation, StorageError> {
    if let Some(observation) = core.entity_observations.get(target) {
        if !core.entity_observation_bytes.contains_key(target) {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        return Ok(observation.clone());
    }
    let (observation, encoded) = entity_observation_from_access(&core.access, target)?;
    core.entity_observations
        .insert(target.clone(), observation.clone());
    core.entity_observation_bytes
        .insert(target.clone(), encoded);
    Ok(observation)
}

fn cached_index_generation(
    core: &mut BatchCore,
    target: &PartitionIndexTarget,
) -> Result<IndexEpochPosition, StorageError> {
    if let Some(position) = core.index_generations.get(target) {
        return Ok(*position);
    }
    let position = { epoch_position_from_access(&core.access, target)? };
    core.index_generations.insert(target.clone(), position);
    Ok(position)
}

fn affected_current_state_cached(
    core: &mut BatchCore,
    targets: &AffectedIndexEpochTargets,
) -> Result<AffectedEpochCurrentState, StorageError> {
    let mut builder = AffectedEpochCurrentStateBuilder::new(targets);
    for target in targets.as_slice() {
        builder
            .push(CurrentIndexGenerationObservation::new(
                target.clone(),
                cached_index_generation(core, target)?,
            ))
            .map_err(materialization_value)?;
    }
    if !targets.unique_targets().is_empty() {
        for target in targets.unique_targets() {
            let prefix = target.prefix().prefix().as_bytes();
            let upper = exclusive_prefix_end(prefix)
                .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
            let rows = core.access.read_command_range(
                JournalTable::SecondaryIndexes,
                prefix,
                upper.as_slice(),
                2,
            )?;
            let kind = match rows.as_slice() {
                [] => UniqueOccupancyKind::Vacant,
                [(key, _)] if key.as_ref() == target.expected_entry().as_bytes() => {
                    UniqueOccupancyKind::Owned
                }
                [(_, _)] => UniqueOccupancyKind::Conflict,
                _ => return Err(storage_error(StorageErrorKind::CorruptData)),
            };
            builder
                .push_unique(UniqueIndexOccupancy::new(target.clone(), kind))
                .map_err(materialization_value)?;
        }
    }
    builder.finish().map_err(materialization_value)
}

fn exclusive_prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    let position = end.iter().rposition(|byte| *byte != u8::MAX)?;
    end[position] = end[position].checked_add(1)?;
    end.truncate(position + 1);
    Some(end)
}

fn entity_observation_from_table(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    target: &EntityTarget,
) -> Result<EntityObservation, StorageError> {
    let Some(value) = table
        .get(encode_entity_key(target.key()))
        .map_err(precommit_storage_error)?
    else {
        return Ok(EntityObservation::Absent(target.clone()));
    };
    let record = decoded_value(decode_entity_record_v1(value.value())?);
    if record.target() != target {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(EntityObservation::Present(record))
}

fn entity_observation_from_access(
    access: &RedbWriteAccess,
    target: &EntityTarget,
) -> Result<(EntityObservation, Option<Vec<u8>>), StorageError> {
    let Some(value) =
        access.read_command_value(JournalTable::Entities, encode_entity_key(target.key()))?
    else {
        return Ok((EntityObservation::Absent(target.clone()), None));
    };
    let record = decoded_value(decode_entity_record_v1(&value)?);
    if record.target() != target {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok((EntityObservation::Present(record), Some(value)))
}

fn epoch_position_from_table(
    table: &impl ReadableTable<&'static [u8], &'static [u8]>,
    target: &PartitionIndexTarget,
) -> Result<IndexEpochPosition, StorageError> {
    let key = encode_partition_index_key(target);
    let Some(value) = table.get(key.as_slice()).map_err(precommit_storage_error)? else {
        return Ok(IndexEpochPosition::BeforeFirst);
    };
    let record = decoded_value(decode_index_epoch_v1(value.value())?);
    if record.target() != target {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(IndexEpochPosition::Value(record.epoch()))
}

fn epoch_position_from_access(
    access: &RedbWriteAccess,
    target: &PartitionIndexTarget,
) -> Result<IndexEpochPosition, StorageError> {
    let key = encode_partition_index_key(target);
    let Some(value) = access.read_command_value(JournalTable::IndexEpochs, key.as_slice())? else {
        return Ok(IndexEpochPosition::BeforeFirst);
    };
    let record = decoded_value(decode_index_epoch_v1(&value)?);
    if record.target() != target {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    Ok(IndexEpochPosition::Value(record.epoch()))
}

/// Every dependency the transaction-current state proves, cascade
/// predecessors included, exactly as the evaluated snapshot retained them.
fn dependencies_from_current(
    current: &TransactionCurrentState,
) -> Result<ReadDependencies, StorageError> {
    current.read_dependencies().map_err(invariant_value)
}

fn provenance_exists(core: &BatchCore, provenance_id: ProvenanceId) -> Result<bool, StorageError> {
    if core.reserved_provenance_ids.contains(&provenance_id) {
        return Ok(true);
    }
    let key = encode_provenance_key(provenance_id);
    if core
        .access
        .command_derived_key_exists(CommandDerivedIndexKindV1::Provenance, key.as_slice())?
    {
        return Ok(true);
    }
    Ok(core
        .access
        .read_command_value(JournalTable::Provenance, key.as_slice())?
        .is_some())
}

/// Staging more than the epoch reserved is an under-reservation integrity
/// failure, refused before the seal (ADR-0039 Amendment 2 decision 2).
fn verify_frame_reservation(core: &BatchCore) -> Result<(), StorageError> {
    let (Some(ledger), Some((mutations, payload))) =
        (core.frame_ledger, core.access.journal_frame_occupancy()?)
    else {
        return Ok(());
    };
    if ledger.covers(mutations, payload) {
        Ok(())
    } else {
        Err(storage_error(StorageErrorKind::InvariantViolation))
    }
}

/// Adds one reserved command's frame bound to its epoch's ledger.
fn reserve_frame(core: &mut BatchCore, plan: &CommandWriteSetPlanV1) -> Result<(), StorageError> {
    if let Some(ledger) = core.frame_ledger {
        core.frame_ledger = Some(
            ledger
                .reserved(plan.charge())
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        );
    }
    Ok(())
}

fn metrics_after(
    current: Option<StagedBatchMetrics>,
    records: &AtomicCommandRecordSet,
) -> Result<StagedBatchMetrics, StorageError> {
    metrics_after_charge(current, records.presequence_charge())
}

fn metrics_after_charge(
    current: Option<StagedBatchMetrics>,
    charge: riffdb_storage_api::CommandWriteSetChargeV1,
) -> Result<StagedBatchMetrics, StorageError> {
    let (count, semantic, encoded) = match current {
        None => (
            1,
            charge.semantic_bytes(),
            charge.encoded_upper_bound().total(),
        ),
        Some(current) => (
            current
                .command_count()
                .get()
                .checked_add(1)
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
            current
                .semantic_bytes()
                .checked_add(charge.semantic_bytes())
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?,
            current
                .reserved_encoded_bytes()
                .checked_add(charge.encoded_upper_bound().total())
                .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?,
        ),
    };
    StagedBatchMetrics::new(
        NonZeroU16::new(count)
            .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?,
        semantic,
        encoded,
    )
    .map_err(invariant_value)
}

fn identity_key(identity: &IdempotencyIdentity) -> Result<IdempotencyIdentityKey, StorageError> {
    identity
        .storage_key()
        .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))
}

fn sequence_error(error: riffdb_storage_api::SequenceAllocationError) -> StorageError {
    match error {
        riffdb_storage_api::SequenceAllocationError::Exhausted => {
            storage_error(StorageErrorKind::SequenceExhausted)
        }
        riffdb_storage_api::SequenceAllocationError::ZeroCount
        | riffdb_storage_api::SequenceAllocationError::TooMany => {
            storage_error(StorageErrorKind::InvariantViolation)
        }
    }
}

fn invariant_value(_: StorageValueError) -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

fn materialization_value(error: StorageValueError) -> StorageError {
    match error {
        StorageValueError::LimitExceeded | StorageValueError::SizeOverflow => {
            storage_error(StorageErrorKind::LimitExceeded)
        }
        _ => storage_error(StorageErrorKind::CorruptData),
    }
}

fn storage_error(kind: StorageErrorKind) -> StorageError {
    StorageError::new(kind, None)
}

fn decoded_value<T>(item: riffdb_storage_api::EncodedPageItem<T>) -> T {
    item.into_parts().0
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use riffdb_query_executor::{QueryExecutionPort, VectorInspectionTargetV1};
    use riffdb_storage_api::{
        IdempotencyKeyDigest, IdempotencyLookupCandidatesV1, StorageScanLimit,
        VectorEvidenceIndexEntryV1, VectorEvidenceIndexScanRequestV1,
        VectorHealthFieldObservationV1, VectorHealthObservationV1, VectorObservationCountsV1,
    };
    use riffdb_types::{
        ActorId, AggregateTypeId, CommandId, ContractLineage, DatabaseId, DigestKeyId,
        EntityKeyBuilder, EntityTypeId, Environment, FieldId, PartitionKeyBuilder, TenantId,
        TenantScope,
    };

    use super::*;
    use crate::layout::{VECTOR_EVIDENCE_INDEX, VECTOR_OBSERVATIONS};
    use crate::store::RedbStore;

    fn vector_observation_target(partition: u64) -> VectorObservationTargetV1 {
        let mut key = PartitionKeyBuilder::new(
            AggregateTypeId::new(9).expect("vector observation aggregate"),
        );
        key.push_u64(partition).expect("partition component");
        VectorObservationTargetV1::new(
            ContractLineage::new("vector-observation-test").expect("lineage"),
            key.finish().expect("partition key"),
            EntityTypeId::new(7).expect("entity type"),
            FieldId::new(8).expect("vector field"),
        )
    }

    // req: OUT-001, OUT-002, TXN-042, PERF-019
    #[test]
    fn cold_fresh_database_publications_complete_without_history_scans() {
        let scope = crate::test_path::ScopedDirectory::new("fresh-prefix-private-scan-count");
        let path = scope.join("db.redb");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1, [0x74; 10]).expect("database ID");
        let mut store = RedbStore::open(&path).expect("open store");
        store
            .initialize_database(database_id)
            .expect("initialize store");
        let ports = crate::store::RedbDormantPorts {
            shared: Arc::clone(&store.shared),
        }
        .into_operational_after_catalog_validation()
        .expect("activate ports");
        let access = ports.begin_write().expect("first command-write entry");
        access.abort().expect("abort mutation-free entry");

        let identity = IdempotencyIdentity::new(
            database_id,
            Environment::new("test").expect("environment"),
            TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant")),
            ActorId::new("principal-a").expect("actor"),
            ContractLineage::new("fresh-prefix").expect("lineage"),
            CommandId::new(1).expect("command"),
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key"),
                [0x55; 32],
            ),
        );
        let candidates =
            IdempotencyLookupCandidatesV1::new(vec![identity]).expect("lookup candidates");
        assert_eq!(
            ports.lookup_admission(candidates).expect("covered miss"),
            AdmissionLookupResultV1::NotFound
        );
    }

    fn vector_index_entry(value: u64) -> VectorEvidenceIndexEntryV1 {
        let mut key = EntityKeyBuilder::new(EntityTypeId::new(7).expect("entity type"));
        key.push_u64(value).expect("entity key");
        VectorEvidenceIndexEntryV1::from_parts(
            vector_observation_target(1),
            key.finish().expect("entity key"),
            CommitSequence::new(value).expect("sequence"),
            Some(CommitSequence::new(value).expect("source sequence")),
            None,
        )
        .expect("index entry")
    }

    #[test]
    fn vector_observation_repository_reads_one_exact_canonical_row() {
        let scope = crate::test_path::ScopedDirectory::new("vector-observation-read");
        let path = scope.join("db.redb");
        let mut store = RedbStore::open(&path).expect("open store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1, [0x71; 10]).expect("database ID"),
            )
            .expect("initialize store");
        let ports = RedbOperationalPorts {
            shared: Arc::clone(&store.shared),
        };
        let present = vector_observation_target(1);
        let absent = vector_observation_target(2);
        let expected = VectorObservationCountsV1::from_parts(
            present.clone(),
            3,
            1,
            Vec::new(),
            CommitSequence::new(11).expect("revision"),
        )
        .expect("observation");
        let key = encode_vector_observation_key(&present).expect("observation key");
        let value = encode_vector_observation_v1(&expected).expect("observation value");
        let health = VectorHealthObservationV1::from_parts(
            present.lineage().clone(),
            vec![
                VectorHealthFieldObservationV1::from_parts(
                    present.entity_type(),
                    present.vector_field(),
                    3,
                    1,
                    0,
                )
                .expect("field health"),
            ],
            CommitSequence::new(11).expect("revision"),
        )
        .expect("health");
        let health_key = encode_vector_health_observation_key(present.lineage())
            .expect("health observation key");
        let health_value =
            encode_vector_health_observation_v1(&health).expect("health observation value");
        let transaction = store
            .shared
            .database
            .begin_write()
            .expect("write transaction");
        {
            let mut table = transaction
                .open_table(VECTOR_OBSERVATIONS)
                .expect("observation table");
            table
                .insert(key.as_slice(), value.as_bytes())
                .expect("insert observation");
            table
                .insert(health_key.as_slice(), health_value.as_bytes())
                .expect("insert health observation");
        }
        transaction.commit().expect("commit observation");

        assert_eq!(
            ports
                .read_vector_observation(&present)
                .expect("read present observation"),
            Some(expected)
        );
        assert_eq!(
            ports
                .read_vector_observation(&absent)
                .expect("read absent observation"),
            None
        );
        assert_eq!(
            ports
                .read_vector_health_observation(present.lineage())
                .expect("read health observation"),
            Some(health)
        );
    }

    #[test]
    fn vector_evidence_index_repository_pages_over_the_published_composite_view() {
        let scope = crate::test_path::ScopedDirectory::new("vector-evidence-index-read");
        let path = scope.join("db.redb");
        let mut store = RedbStore::open(&path).expect("open store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1, [0x72; 10]).expect("database ID"),
            )
            .expect("initialize store");
        let ports = RedbOperationalPorts {
            shared: Arc::clone(&store.shared),
        };
        let transaction = store
            .shared
            .database
            .begin_write()
            .expect("write transaction");
        {
            let mut table = transaction
                .open_table(VECTOR_EVIDENCE_INDEX)
                .expect("index table");
            for entry in [vector_index_entry(1), vector_index_entry(2)] {
                let key = crate::keys::encode_vector_evidence_index_key(
                    entry.target(),
                    entry.entity_key(),
                )
                .expect("index key");
                let value = encode_vector_evidence_index_v1(&entry).expect("index value");
                table
                    .insert(key.as_slice(), value.as_bytes())
                    .expect("insert index row");
            }
        }
        transaction.commit().expect("commit index rows");

        let limit = StorageScanLimit::new(1).expect("limit");
        let first_request =
            VectorEvidenceIndexScanRequestV1::new(vector_observation_target(1), None, limit)
                .expect("request");
        let first = ports
            .scan_vector_evidence_index(&first_request)
            .expect("first page");
        assert_eq!(first.entries().len(), 1);
        assert!(!first.exact_end());
        let second_request = VectorEvidenceIndexScanRequestV1::new(
            vector_observation_target(1),
            first.continuation().cloned(),
            limit,
        )
        .expect("request");
        let second = ports
            .scan_vector_evidence_index(&second_request)
            .expect("second page");
        assert_eq!(second.entries().len(), 1);
        assert!(second.exact_end());
        assert!(first.entries()[0].entity_key() < second.entries()[0].entity_key());
    }

    #[test]
    fn vector_inspection_reads_counts_evidence_and_frontier_from_one_snapshot() {
        let scope = crate::test_path::ScopedDirectory::new("vector-inspection-snapshot");
        let path = scope.join("db.redb");
        let mut store = RedbStore::open(&path).expect("open store");
        store
            .initialize_database(
                DatabaseId::from_unix_milliseconds_and_random(1, [0x73; 10]).expect("database ID"),
            )
            .expect("initialize store");
        let ports = RedbOperationalPorts {
            shared: Arc::clone(&store.shared),
        };
        let target = vector_observation_target(1);
        let observation = VectorObservationCountsV1::from_parts(
            target.clone(),
            2,
            2,
            Vec::new(),
            CommitSequence::new(2).expect("revision"),
        )
        .expect("observation");
        let transaction = store
            .shared
            .database
            .begin_write()
            .expect("write transaction");
        {
            let mut observations = transaction
                .open_table(VECTOR_OBSERVATIONS)
                .expect("observation table");
            let key = encode_vector_observation_key(&target).expect("observation key");
            let value = encode_vector_observation_v1(&observation).expect("observation value");
            observations
                .insert(key.as_slice(), value.as_bytes())
                .expect("insert observation");
        }
        {
            let mut index = transaction
                .open_table(VECTOR_EVIDENCE_INDEX)
                .expect("index table");
            for entry in [vector_index_entry(1), vector_index_entry(2)] {
                let key = crate::keys::encode_vector_evidence_index_key(
                    entry.target(),
                    entry.entity_key(),
                )
                .expect("index key");
                let value = encode_vector_evidence_index_v1(&entry).expect("index value");
                index
                    .insert(key.as_slice(), value.as_bytes())
                    .expect("insert index row");
            }
        }
        transaction.commit().expect("commit snapshot facts");

        let request = VectorInspectionTargetV1::new(
            target.lineage().clone(),
            target.partition_key().clone(),
            target.entity_type(),
            target.vector_field(),
            None,
            NonZeroU16::new(1).expect("limit"),
        );
        let policy =
            riffdb_policy::PolicyScopedView::test_unprotected_fixture([target.entity_type()]);
        let snapshot = QueryExecutionPort::inspect_vector_evidence(&ports, &request, &policy)
            .expect("inspect snapshot");
        assert_eq!(snapshot.total_entities(), 2);
        assert_eq!(snapshot.stale_entities(), 2);
        assert_eq!(
            snapshot.revision(),
            Some(CommitSequence::new(2).expect("revision"))
        );
        assert_eq!(snapshot.candidates().len(), 1);
        assert!(!snapshot.exact_end());
        assert!(snapshot.continuation().is_some());
        assert!(
            snapshot
                .admission()
                .is_some_and(riffdb_policy::AuthorizedProjectedRowAdmissionV1::is_unprotected)
        );
    }

    fn generation_target(index: u32) -> PartitionIndexTarget {
        let aggregate = riffdb_types::AggregateTypeId::new(1).expect("aggregate");
        let mut partition = riffdb_types::PartitionKeyBuilder::new(aggregate);
        partition.push_str("tenant").expect("partition component");
        PartitionIndexTarget::new(
            partition.finish().expect("partition"),
            riffdb_types::IndexId::new(index).expect("index"),
        )
    }

    #[test]
    fn detached_generation_base_retains_targets_discovered_after_the_first_candidate() {
        let first = generation_target(1);
        let later = generation_target(2);
        let first_prior =
            IndexEpochPosition::Value(riffdb_types::IndexEpoch::new(3).expect("first prior epoch"));
        let later_prior =
            IndexEpochPosition::Value(riffdb_types::IndexEpoch::new(7).expect("later prior epoch"));
        let mut current = BTreeMap::from([(first.clone(), first_prior)]);
        let mut base = None;

        retain_detached_index_generation_base(&mut base, &current, &first, first_prior)
            .expect("capture first target");
        current.insert(
            first.clone(),
            IndexEpochPosition::Value(
                riffdb_types::IndexEpoch::new(4).expect("advanced first epoch"),
            ),
        );
        current.insert(later.clone(), later_prior);
        retain_detached_index_generation_base(&mut base, &current, &later, later_prior)
            .expect("capture later target");

        assert_eq!(
            base,
            Some(BTreeMap::from(
                [(first, first_prior), (later, later_prior),]
            ))
        );
    }

    #[test]
    fn detached_index_free_group_preserves_the_exact_generation_map() {
        let target = generation_target(1);
        let position = IndexEpochPosition::Value(riffdb_types::IndexEpoch::new(3).expect("epoch"));
        let expected = BTreeMap::from([(target, position)]);

        let restored = detached_index_generation_base(None, &expected, false)
            .expect("index-free detached group");

        assert_eq!(restored, expected);
    }

    #[test]
    fn missing_detached_generation_base_with_an_advance_is_integrity() {
        let error = detached_index_generation_base(None, &BTreeMap::new(), true)
            .expect_err("advanced group requires retained base");

        assert_eq!(error.kind(), StorageErrorKind::InvariantViolation);
    }

    const MAX_OBSERVATION_ENVELOPE_BYTES: usize = 13_251;
    const MAX_HEALTH_OBSERVATION_ENVELOPE_BYTES: usize = 12_318;

    fn maximal_model_metadata(ordinal: u8) -> riffdb_types::EmbeddingMetadata {
        let suffix = format!("{ordinal:02x}");
        let fill = riffdb_types::EmbeddingMetadata::MAX_MODEL_STRING_LEN - suffix.len();
        riffdb_types::EmbeddingMetadata::new(
            format!("{}{suffix}", "m".repeat(fill)),
            format!("{}{suffix}", "v".repeat(fill)),
        )
        .expect("128-byte model metadata")
    }

    fn maximal_partition_key(tag: u8) -> riffdb_types::PartitionKey {
        let aggregate = AggregateTypeId::new(u32::MAX).expect("maximal aggregate type");
        let base = {
            let mut empty = PartitionKeyBuilder::new(aggregate);
            empty.push_str("").expect("empty string");
            empty
                .finish()
                .expect("empty partition key")
                .as_bytes()
                .len()
        };
        let mut builder = PartitionKeyBuilder::new(aggregate);
        let mut payload = vec![b'p'; riffdb_types::MAX_KEY_BYTES - base];
        payload[0] = tag;
        let text = String::from_utf8(payload).expect("ascii partition payload");
        builder.push_str(&text).expect("partition string");
        let key = builder.finish().expect("maximal partition key");
        assert_eq!(key.as_bytes().len(), riffdb_types::MAX_KEY_BYTES);
        key
    }

    fn fold_plan(lineage: &ContractLineage) -> riffdb_storage_api::ExecutablePlanRef {
        riffdb_storage_api::ExecutablePlanRef::new(
            lineage.clone(),
            riffdb_types::ContractVersion::new(u64::MAX).expect("version"),
            riffdb_types::ContractBundleHash::from_bytes([0x11; 32]),
            CommandId::new(u32::MAX).expect("command"),
            riffdb_types::PlanHash::from_bytes([0x22; 32]),
        )
    }

    fn fold_provenance() -> riffdb_types::ProvenanceId {
        riffdb_types::ProvenanceId::from_bytes([
            0x01, 0x8f, 0, 0, 0, 0, 0x70, 0x01, 0x80, 0x02, 0, 0, 0, 0, 0, 0x77,
        ])
        .expect("valid UUIDv7")
    }

    fn fold_entity_target(entity_type: EntityTypeId, id: u64) -> EntityTarget {
        let mut key = EntityKeyBuilder::new(entity_type);
        key.push_u64(id).expect("entity key component");
        EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("entity target")
    }

    /// ADR-0039 Amendment 3 decisions 1 and 2: one command's visible and
    /// interleaved withheld vector transitions fold into one proven put per
    /// distinct observation row and one proven put for the lineage health row,
    /// each within its row's envelope maximum (13,251 and 12,318 bytes).
    // req: TXN-041, VEC-002, VEC-012
    #[test]
    fn vector_observation_fold_puts_each_row_once_within_its_maximum_including_withheld_interleaving()
     {
        let scope = crate::test_path::ScopedDirectory::new("vector-observation-fold-one-put");
        let path = scope.join("db.redb");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1, [0x75; 10]).expect("database ID");
        let mut store = RedbStore::open(&path).expect("open store");
        store
            .initialize_database(database_id)
            .expect("initialize store");

        let lineage = ContractLineage::new("l".repeat(riffdb_types::MAX_CONTRACT_LINEAGE_BYTES))
            .expect("maximal lineage");
        let plan = fold_plan(&lineage);
        let binding = riffdb_storage_api::DurableKeySchemaBindingV1::from_plan(&plan);
        let provenance = fold_provenance();
        let entity_a = EntityTypeId::new(u32::MAX - 1).expect("entity A");
        let field_a = FieldId::new(u32::MAX - 1).expect("field A");
        let entity_b = EntityTypeId::new(u32::MAX).expect("entity B");
        let field_b = FieldId::new(u32::MAX).expect("field B");
        let partition_a = maximal_partition_key(b'a');
        let partition_b = maximal_partition_key(b'b');
        let target_a =
            VectorObservationTargetV1::new(lineage.clone(), partition_a.clone(), entity_a, field_a);
        let target_b =
            VectorObservationTargetV1::new(lineage.clone(), partition_b.clone(), entity_b, field_b);
        let prior_seq = CommitSequence::new(u64::MAX - 10).expect("prior sequence");
        let next_seq = CommitSequence::new(u64::MAX).expect("widest sequence");
        let threshold = u64::MAX - 1;

        // Seed `target_a` with 31 maximal models at high counts so adding one
        // visible 32nd model reaches the exact 32-model row ceiling while an
        // interleaved withheld delete and visible update adjust existing counts.
        let mut prior_models: Vec<_> = (0..31u8)
            .map(|ordinal| {
                (
                    maximal_model_metadata(ordinal),
                    1_000_000_000 + u64::from(ordinal),
                )
            })
            .collect();
        prior_models.sort_by(|left, right| left.0.cmp(&right.0));
        let prior_total: u64 = prior_models.iter().map(|(_, count)| *count).sum::<u64>() + 5;
        let seeded_a = VectorObservationCountsV1::from_parts(
            target_a.clone(),
            prior_total,
            5,
            prior_models.clone(),
            prior_seq,
        )
        .expect("seeded row A");
        let key_a = encode_vector_observation_key(&target_a).expect("key A");
        let seeded_a_bytes = encode_vector_observation_v1(&seeded_a)
            .expect("encode seeded A")
            .into_bytes();

        // Seed the health row with 254 existing maximal-width field entries plus
        // `target_a`, so adding `target_b` reaches all 256 fields.
        let mut health_fields: Vec<_> = (1..=254u32)
            .map(|idx| {
                VectorHealthFieldObservationV1::from_parts(
                    EntityTypeId::new(u32::MAX - 300 + idx).expect("entity"),
                    FieldId::new(u32::MAX - 300 + idx).expect("field"),
                    threshold,
                    u64::MAX - 2,
                    u64::MAX - 3,
                )
                .expect("health field")
            })
            .collect();
        health_fields.push(
            VectorHealthFieldObservationV1::from_parts(entity_a, field_a, threshold, 1, 0)
                .expect("health field A"),
        );
        health_fields.sort_by_key(|field| (field.entity_type(), field.vector_field()));
        let seeded_health =
            VectorHealthObservationV1::from_parts(lineage.clone(), health_fields, prior_seq)
                .expect("seeded health");
        let health_key = encode_vector_health_observation_key(&lineage).expect("health key");
        let seeded_health_bytes = encode_vector_health_observation_v1(&seeded_health)
            .expect("encode seeded health")
            .into_bytes();

        let transaction = store.shared.database.begin_write().expect("seed write");
        {
            let mut table = transaction
                .open_table(VECTOR_OBSERVATIONS)
                .expect("observations table");
            table
                .insert(key_a.as_slice(), seeded_a_bytes.as_slice())
                .expect("insert row A");
            table
                .insert(health_key.as_slice(), seeded_health_bytes.as_slice())
                .expect("insert health row");
        }
        transaction.commit().expect("commit seed");
        let ports = crate::store::RedbDormantPorts {
            shared: Arc::clone(&store.shared),
        }
        .into_operational_after_catalog_validation()
        .expect("activate ports");

        let prior_evidence =
            |entity_type, partition: &riffdb_types::PartitionKey, field, id, model| {
                riffdb_storage_api::StoredVectorEvidenceV1::new(
                    fold_entity_target(entity_type, id),
                    partition.clone(),
                    field,
                    riffdb_types::EntityVersion::new(1).expect("v1"),
                    prior_seq,
                    Some(prior_seq),
                    Some(riffdb_storage_api::StoredVectorEmbeddingWriteV1::new(
                        prior_seq, model,
                    )),
                    binding.clone(),
                    provenance,
                    plan.clone(),
                )
                .expect("prior evidence")
            };
        let withheld_prior_a = prior_evidence(
            entity_a,
            &partition_a,
            field_a,
            2,
            maximal_model_metadata(0),
        );
        let visible_prior_a = prior_evidence(
            entity_a,
            &partition_a,
            field_a,
            3,
            maximal_model_metadata(1),
        );

        // Interleave visible and withheld transitions across `target_a` and `target_b`:
        // 1. Visible create on `target_a` adding the 32nd maximal model;
        // 2. Visible create on `target_b` (fresh row);
        // 3. Interleaved withheld cascade delete on `target_a` (hidden child);
        // 4. Visible source-stale update on `target_a`;
        // 5. Visible create on `target_b` followed by interleaved withheld delete of a
        //    second entity in `target_b`.
        let withheld_prior_b = prior_evidence(
            entity_b,
            &partition_b,
            field_b,
            20,
            maximal_model_metadata(2),
        );
        // Seed `target_b` as absent on disk? Wait: `withheld_prior_b` requires `target_b`
        // to have counted it if `target_b` was on disk, OR on `target_b` we create two
        // entities and update one! Let's seed `target_b` absent and apply two creates +
        // one source-only update on `target_b`, while `target_a` exercises interleaved
        // visible create + withheld delete + visible update + second withheld delete!
        let second_withheld_prior_a = prior_evidence(
            entity_a,
            &partition_a,
            field_a,
            4,
            maximal_model_metadata(2),
        );
        let _ = withheld_prior_b;

        let transitions = [
            riffdb_storage_api::VectorEvidenceTransitionPlanV1::live(
                fold_entity_target(entity_a, 1),
                partition_a.clone(),
                field_a,
                threshold,
                riffdb_types::EntityVersion::new(1).expect("v1"),
                None,
                true,
                Some(maximal_model_metadata(31)),
                binding.clone(),
                provenance,
                plan.clone(),
            )
            .expect("visible create A"),
            riffdb_storage_api::VectorEvidenceTransitionPlanV1::live(
                fold_entity_target(entity_b, 10),
                partition_b.clone(),
                field_b,
                threshold,
                riffdb_types::EntityVersion::new(1).expect("v1"),
                None,
                true,
                Some(maximal_model_metadata(0)),
                binding.clone(),
                provenance,
                plan.clone(),
            )
            .expect("visible create B1"),
            riffdb_storage_api::VectorEvidenceTransitionPlanV1::delete(
                &withheld_prior_a,
                threshold,
                provenance,
                plan.clone(),
            )
            .expect("interleaved withheld delete A1"),
            riffdb_storage_api::VectorEvidenceTransitionPlanV1::live(
                fold_entity_target(entity_a, 3),
                partition_a.clone(),
                field_a,
                threshold,
                riffdb_types::EntityVersion::new(2).expect("v2"),
                Some(&visible_prior_a),
                true,
                None,
                binding.clone(),
                provenance,
                plan.clone(),
            )
            .expect("visible source update A"),
            riffdb_storage_api::VectorEvidenceTransitionPlanV1::delete(
                &second_withheld_prior_a,
                threshold,
                provenance,
                plan.clone(),
            )
            .expect("interleaved withheld delete A2"),
            riffdb_storage_api::VectorEvidenceTransitionPlanV1::live(
                fold_entity_target(entity_b, 11),
                partition_b.clone(),
                field_b,
                threshold,
                riffdb_types::EntityVersion::new(1).expect("v1"),
                None,
                true,
                None,
                binding,
                provenance,
                plan,
            )
            .expect("visible stale create B2"),
        ];

        let epoch = ports.begin_deferred_epoch().expect("open deferred epoch");
        let access = epoch.begin_write().expect("open command write");
        access
            .begin_command_prefix_capture(riffdb_storage_api::MAX_STAGED_WRITE_BYTES)
            .expect("begin prefix capture");

        let mut fold = VectorObservationFold::default();
        for transition in &transitions {
            fold.apply(&access, transition, next_seq)
                .expect("apply transition");
        }
        fold.finish(&access, next_seq).expect("finish fold");

        let (journal_mutations, _) = access
            .journal_frame_occupancy()
            .expect("occupancy")
            .expect("journaled epoch");
        let captured = access
            .finish_command_prefix_capture()
            .expect("finish prefix capture");

        // Six transitions across two observation rows and one lineage produce
        // exactly three journal puts: row A, row B, and the health row.
        assert_eq!(journal_mutations, 3);
        assert_eq!(captured.len(), 3);

        let key_b = encode_vector_observation_key(&target_b).expect("key B");
        let mut seen_keys = Vec::new();
        for mutation in &captured {
            assert_eq!(
                mutation.namespace(),
                riffdb_storage_api::AuthoritativeStateCatalogV3
                    .lookup_base(JournalTable::VectorObservations.label(), mutation.key())
                    .expect("vector observation namespace")
            );
            let value = mutation.value().expect("put value");
            seen_keys.push(mutation.key().to_vec());
            if mutation.key() == key_a.as_slice() {
                assert!(
                    mutation.matches_prior(Some(&seeded_a_bytes)),
                    "row A put must be proven against the value first read"
                );
                assert!(
                    value.len() <= MAX_OBSERVATION_ENVELOPE_BYTES,
                    "row A encoded bytes {} exceeded 13,251-byte ceiling",
                    value.len()
                );
                let decoded = decode_vector_observation_v1(value)
                    .expect("decode row A")
                    .into_parts()
                    .0;
                // +1 create - 2 withheld deletes = prior_total - 1; +1 stale update = 6 stale.
                assert_eq!(decoded.total_entities(), prior_total - 1);
                assert_eq!(decoded.source_stale_entities(), 6);
                assert_eq!(
                    decoded.model_counts().len(),
                    riffdb_storage_api::MAX_VECTOR_MODELS_PER_OBSERVATION
                );
            } else if mutation.key() == key_b.as_slice() {
                assert!(mutation.matches_prior(None));
                assert!(value.len() <= MAX_OBSERVATION_ENVELOPE_BYTES);
                let decoded = decode_vector_observation_v1(value)
                    .expect("decode row B")
                    .into_parts()
                    .0;
                assert_eq!(decoded.total_entities(), 2);
                assert_eq!(decoded.source_stale_entities(), 1);
            } else if mutation.key() == health_key.as_slice() {
                assert!(
                    mutation.matches_prior(Some(&seeded_health_bytes)),
                    "health row put must be proven against the value first read"
                );
                assert!(
                    value.len() <= MAX_HEALTH_OBSERVATION_ENVELOPE_BYTES,
                    "health row encoded bytes {} exceeded 12,318-byte ceiling",
                    value.len()
                );
                let decoded = decode_vector_health_observation_v1(value)
                    .expect("decode health")
                    .into_parts()
                    .0;
                assert_eq!(
                    decoded.fields().len(),
                    riffdb_storage_api::MAX_VECTOR_FIELDS_PER_HEALTH_OBSERVATION
                );
            } else {
                panic!("unexpected vector observation key {:?}", mutation.key());
            }
        }
        seen_keys.sort();
        let mut expected_keys = vec![key_a, key_b, health_key];
        expected_keys.sort();
        assert_eq!(seen_keys, expected_keys);
    }

    /// ADR-0039 Amendment 3 decision 5: a 33rd model revision or 257th
    /// lineage `(entity_type, vector_field)` pair reaching staging fails
    /// closed as `InvariantViolation`.
    // req: TXN-041, VEC-012
    #[test]
    fn a_thirty_third_model_reaching_staging_is_an_integrity_failure() {
        let scope = crate::test_path::ScopedDirectory::new("vector-observation-33rd-model");
        let path = scope.join("db.redb");
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1, [0x76; 10]).expect("database ID");
        let mut store = RedbStore::open(&path).expect("open store");
        store
            .initialize_database(database_id)
            .expect("initialize store");

        let lineage = ContractLineage::new("vector-33rd-model").expect("lineage");
        let plan = fold_plan(&lineage);
        let binding = riffdb_storage_api::DurableKeySchemaBindingV1::from_plan(&plan);
        let provenance = fold_provenance();
        let entity_type = EntityTypeId::new(7).expect("entity");
        let field = FieldId::new(8).expect("field");
        let partition = maximal_partition_key(b'z');
        let target =
            VectorObservationTargetV1::new(lineage.clone(), partition.clone(), entity_type, field);
        let prior_seq = CommitSequence::new(10).expect("prior sequence");
        let next_seq = CommitSequence::new(11).expect("next sequence");

        let mut models: Vec<_> = (0..32u8)
            .map(|ordinal| (maximal_model_metadata(ordinal), 1))
            .collect();
        models.sort_by(|left, right| left.0.cmp(&right.0));
        let full_observation =
            VectorObservationCountsV1::from_parts(target.clone(), 32, 0, models, prior_seq)
                .expect("32-model observation");
        let obs_key = encode_vector_observation_key(&target).expect("observation key");
        let obs_bytes = encode_vector_observation_v1(&full_observation)
            .expect("encode 32-model observation")
            .into_bytes();

        let full_health_fields: Vec<_> = (1..=256u32)
            .map(|idx| {
                VectorHealthFieldObservationV1::from_parts(
                    EntityTypeId::new(100 + idx).expect("entity"),
                    FieldId::new(100 + idx).expect("field"),
                    5,
                    1,
                    0,
                )
                .expect("health field")
            })
            .collect();
        let full_health =
            VectorHealthObservationV1::from_parts(lineage.clone(), full_health_fields, prior_seq)
                .expect("256-field health");
        let health_key = encode_vector_health_observation_key(&lineage).expect("health key");
        let health_bytes = encode_vector_health_observation_v1(&full_health)
            .expect("encode 256-field health")
            .into_bytes();

        let transaction = store.shared.database.begin_write().expect("seed write");
        {
            let mut table = transaction
                .open_table(VECTOR_OBSERVATIONS)
                .expect("observations table");
            table
                .insert(obs_key.as_slice(), obs_bytes.as_slice())
                .expect("insert 32-model row");
            table
                .insert(health_key.as_slice(), health_bytes.as_slice())
                .expect("insert 256-field health row");
        }
        transaction.commit().expect("commit seed");
        let ports = crate::store::RedbDormantPorts {
            shared: Arc::clone(&store.shared),
        }
        .into_operational_after_catalog_validation()
        .expect("activate ports");

        // 33rd model on the 32-model observation row -> InvariantViolation at apply.
        let epoch = ports.begin_deferred_epoch().expect("open epoch");
        let access = epoch.begin_write().expect("open write");
        let thirty_third_model = riffdb_storage_api::VectorEvidenceTransitionPlanV1::live(
            fold_entity_target(entity_type, 99),
            partition.clone(),
            field,
            5,
            riffdb_types::EntityVersion::new(1).expect("v1"),
            None,
            true,
            Some(maximal_model_metadata(32)),
            binding.clone(),
            provenance,
            plan.clone(),
        )
        .expect("33rd model transition");
        let mut fold = VectorObservationFold::default();
        let error = fold
            .apply(&access, &thirty_third_model, next_seq)
            .expect_err("33rd model must fail closed");
        assert_eq!(error.kind(), StorageErrorKind::InvariantViolation);
        drop(access);

        // 257th (entity_type, vector_field) pair on the 256-field health row ->
        // InvariantViolation at finish.
        let epoch = ports.begin_deferred_epoch().expect("open second epoch");
        let access = epoch.begin_write().expect("open second write");
        let extra_entity = EntityTypeId::new(999).expect("257th entity");
        let extra_field = FieldId::new(999).expect("257th field");
        let extra_pair = riffdb_storage_api::VectorEvidenceTransitionPlanV1::live(
            fold_entity_target(extra_entity, 1),
            partition,
            extra_field,
            5,
            riffdb_types::EntityVersion::new(1).expect("v1"),
            None,
            true,
            Some(maximal_model_metadata(0)),
            binding,
            provenance,
            plan,
        )
        .expect("257th field transition");
        let mut fold = VectorObservationFold::default();
        fold.apply(&access, &extra_pair, next_seq)
            .expect("fresh observation row applies");
        let health_error = fold
            .finish(&access, next_seq)
            .expect_err("257th health field must fail closed");
        assert_eq!(health_error.kind(), StorageErrorKind::InvariantViolation);
    }
}
