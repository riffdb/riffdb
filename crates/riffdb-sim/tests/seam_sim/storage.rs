//! Production `RedbStore`, `RedbControlStore`, and `RedbBootstrapReceiverRepository`
//! helpers for the deterministic seam simulator.
//!
//! Data stores run on `SimDisk` + `SimBackend` + `SimJournalMedia`; control
//! stores run on `SimDisk` + `SimBackend`. A synced primary store template is
//! initialized once per process (with a real compiled contract) and cloned via
//! `SimDisk::fork_durable` so every simulated node opens a real redb database
//! in sub-millisecond time.

use std::num::NonZeroU64;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use riffdb_catalog::{ValidatedContractBundle, validate_catalog_history};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_server::seam_sim_bridge::{SimCrossingOutcome, try_cross_fork_anchor_sim};
use riffdb_sim::{FaultConfig, SimBackend, SimDisk, SimJournalMedia};
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlNodeEntropyV1, ControlStateMachineV1, ControlStoreGenesisV1,
    ControlStorePort, ControlVoteV1,
};
use riffdb_storage_api::{
    AffectedEntityV1, AffectedEpochCurrentState, AffectedIndexEpochTargets,
    ApplicationCommandTransactionPort, AssignedCommandSequence, AtomicCommandRecordSet,
    AuditPrincipalV1, CandidateAdmissionResult, CandidateCapacityResult, CatalogActivationIntentV1,
    CatalogActivationResult, CatalogAdministrationRepository, ChangelogFrameBindingV3,
    ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, CommandCandidateAdmission,
    CommandCandidateAffectedEpochRead, CommandCandidateAwaitingCapacity,
    CommandCandidateAwaitingValidation, CommandCandidateCapacityReserved,
    CommandCandidateSequenceAssigned, CommandCandidateStateRead, CommandServiceAuditTransitionV1,
    CommandWriteSetPlanV1, CommittedEntityMutationV1, CommittedEntityReferenceV2,
    CurrentIndexGenerationObservation, DeclaredOutcome, DurabilityMode,
    DurableIndexSchemaBindingV1, DurableKeySchemaBindingV1, EmptyCommandBatch,
    EncodedWriteSetUpperBoundResultV1, EntityMutation, EntityObservation, EntityPostImage,
    EntityTarget, EvaluatedCommand, EvaluationBudget, EventIntent, EvidencePageLimit,
    ExecutablePlanRef, ExpectedEntityState, ForkOpenAnswerV3, IdempotencyIdentity,
    IdempotencyKeyDigest, IdempotencyLookupCandidatesV1, IndexEntryMutationV1, IndexEpochAdvanceV1,
    IndexEpochPosition, IndexLayoutEpoch, NonEmptyCommandBatch, PartitionIndexTarget,
    PreEvaluationCommitContext, ReadSnapshot, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, ServiceAuditAppendIntentV1, SnapshotRequest,
    StartupValidationInputs, StorageError, StoredAdmittedProvenanceClaimsV1,
    StoredContractBundleV1, StoredDurableEventV1, StoredEntityRecordV1, StoredIndexEntryV2,
    StoredOutcomeV1, StoredPendingAdmissionV1, StoredProvenanceRecordV1, StoredReadDependenciesV1,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, command_write_set_upper_bound_v1, derive_event_hash_v1,
};
use riffdb_storage_redb::{
    RedbBootstrapReceiverRepository, RedbControlStore, RedbMaintenanceStorage,
    RedbOperationalPorts, RedbStorageMedia, RedbStore, promote_follower_fixture,
};
use riffdb_types::{
    ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash, CanonicalRecord,
    CanonicalValue, CapabilityId, CommitSequence, DatabaseId, DigestKeyId, EntityKeyBuilder,
    EntityTypeId, EntityVersion, Environment, EventId, EventTypeId, FieldId, IndexEntryKeyBuilder,
    IndexId, LogicalTime, OutcomeId, PartitionKeyBuilder, ProvenanceId, ReplicationSourceHoldIdV1,
    RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceIngressKindV1, ServiceOperationV1, StoreInstanceId, TenantId, TenantScope, Timestamp,
    hash_partition_key,
};

use crate::network::SimAnchorSourcePort;

pub(crate) const SIM_DB_PATH: &str = "/sim/data.redb";
pub(crate) const SIM_CONTROL_PATH: &str = "/sim/control.redb";

const SEAM_CONTRACT: &str = r#"
contract SeamSim version 1 {
  entity Row {
    key (id: u64)
    field value: u64
    field payload: u64
    index ByValue(value) cover (payload)
  }

  event RowCreated {
    partition_by (id)
    id: u64
    value: u64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command CreateRow {
    input idempotency_key: string<128>
    input id: u64
    input value: u64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = 10
    set row.payload = value

    emit RowCreated { id: id, value: value }
    return RowCreatedOutcome { row: row }
  }
}
"#;

pub(crate) fn uuid_bytes(tag: u8, extra: u64) -> [u8; 16] {
    let mut bytes = [0_u8; 16];
    let hi = extra.to_be_bytes();
    bytes[0..6].copy_from_slice(&hi[2..8]);
    bytes[6] = 0x70 | (tag & 0x0f);
    bytes[7] = tag;
    bytes[8] = 0x80 | (tag & 0x3f);
    bytes[9] = (extra & 0xff) as u8;
    bytes[10] = ((extra >> 8) & 0xff) as u8;
    bytes[11] = ((extra >> 16) & 0xff) as u8;
    bytes[12] = ((extra >> 24) & 0xff) as u8;
    bytes[13] = ((extra >> 32) & 0xff) as u8;
    bytes[14] = ((extra >> 40) & 0xff) as u8;
    bytes[15] = tag.wrapping_add(1);
    bytes
}

pub(crate) fn sim_database_id() -> DatabaseId {
    DatabaseId::from_bytes(uuid_bytes(0x41, 1)).expect("sim database id")
}

pub(crate) fn sim_cluster_id() -> ControlClusterIdV1 {
    ControlClusterIdV1::new([0x5a; 16]).expect("sim cluster id")
}

pub(crate) fn sim_startup_inputs() -> StartupValidationInputs {
    let digest_key = DigestKeyId::new(1).expect("digest key");
    StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup ts"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("cap inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idem inventory"),
    )
}

fn validated_contract_bundle() -> &'static ValidatedContractBundle {
    static BUNDLE: OnceLock<ValidatedContractBundle> = OnceLock::new();
    BUNDLE.get_or_init(|| {
        ValidatedContractBundle::from_compiler_bundle(
            compile_contract_source(SEAM_CONTRACT).expect("compile seam contract"),
        )
        .expect("validate seam contract")
    })
}

fn sim_plan() -> ExecutablePlanRef {
    let bundle = validated_contract_bundle();
    let command = bundle
        .bundle()
        .commands()
        .first()
        .expect("CreateRow command");
    ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    )
}

fn sim_contract_bundle() -> StoredContractBundleV1 {
    validated_contract_bundle()
        .to_stored()
        .expect("stored bundle")
}

pub(crate) fn sim_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("seam-sim-operator").expect("actor id"),
        ActorKind::Human,
        CapabilityId::from_bytes(uuid_bytes(0x61, 1)).expect("cap id"),
        NonZeroU64::MIN,
    )
}

pub(crate) fn sim_control_plane_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("riffdb-control-plane").expect("cp actor id"),
        ActorKind::Service,
        CapabilityId::from_bytes(uuid_bytes(0x62, 2)).expect("cp cap id"),
        NonZeroU64::MIN,
    )
}

/// Synced primary `RedbStore` template image, created once per process and
/// cloned via [`SimDisk::fork_durable`] for every simulated node.
pub(crate) fn template_primary_disk() -> &'static SimDisk {
    static DISK: OnceLock<SimDisk> = OnceLock::new();
    DISK.get_or_init(|| {
        let disk = SimDisk::new(FaultConfig::quiet(0x5E40_0001));
        let mut store = open_raw_sim_store(&disk).expect("create template store");
        store
            .initialize_database(sim_database_id())
            .expect("init template db");
        let mut ports = activate_store_ports(store).expect("activate template ports");
        let bundle = sim_contract_bundle();
        let res = ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                bundle.clone(),
                RequestId::from_bytes(uuid_bytes(0x62, 1)).expect("catalog req id"),
                sim_principal(),
                Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
                None,
            ))
            .expect("activate template catalog");
        assert!(matches!(res, CatalogActivationResult::Activated { .. }));
        drop(ports);
        disk
    })
}

pub(crate) fn open_raw_sim_store(disk: &SimDisk) -> Result<RedbStore, StorageError> {
    RedbStore::open_with_storage_media(
        Path::new(SIM_DB_PATH),
        RedbStorageMedia::new(
            SimBackend::new(disk, SIM_DB_PATH),
            Arc::new(SimJournalMedia::new(disk)),
        ),
    )
}

pub(crate) fn activate_store_ports(store: RedbStore) -> Result<RedbOperationalPorts, StorageError> {
    let mut session = store.begin_structural_evidence(sim_startup_inputs())?;
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session.read_structural_evidence(cursor, limit)? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                if !findings.is_empty() {
                    return Err(StorageError::new(
                        riffdb_storage_api::StorageErrorKind::CorruptData,
                        None,
                    ));
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog_outcome, historical_end) = validate_catalog_history(&mut session)
        .map_err(|_| StorageError::new(riffdb_storage_api::StorageErrorKind::CorruptData, None))?
        .into_parts();
    let opened = session.finish(structural_end, historical_end)?;
    let (_, _, _, dormant) = opened.into_parts();
    let ports = dormant.into_operational_after_catalog_validation()?;
    ports.wait_for_exact_locator_fixture_completion()?;
    Ok(ports)
}

pub(crate) fn open_sim_store_ports(disk: &SimDisk) -> Result<RedbOperationalPorts, StorageError> {
    let store = open_raw_sim_store(disk)?;
    activate_store_ports(store)
}

/// Reads the durable [`ChangelogHistoryStateV3`] directly from the synced
/// durable image of `disk` without touching live handles or trusting any
/// node's in-memory state (ADR-0423 decision 4).
pub(crate) fn read_durable_data_history(disk: &SimDisk) -> Option<ChangelogHistoryStateV3> {
    let durable_copy = disk.fork_durable(FaultConfig::quiet(0xD00D));
    let ports = open_sim_store_ports(&durable_copy).ok()?;
    ports.read_current_history_state_v3().ok()
}

fn scalar_record(value: u64) -> CanonicalRecord {
    CanonicalRecord::new(vec![(
        FieldId::new(1).expect("field id"),
        CanonicalValue::U64(value),
    )])
    .expect("scalar record")
}

/// Commits one real application command transaction (`CreateRow`) at `ordinal`
/// through `ApplicationCommandTransactionPort`, returning the resulting durable
/// [`ChangelogHistoryPointV3`].
pub(crate) fn commit_sim_command(
    ports: &RedbOperationalPorts,
    ordinal: u64,
) -> Result<ChangelogHistoryPointV3, StorageError> {
    let next_commit_seq = ports
        .read_current_history_state_v3()?
        .tail()
        .frontier()
        .application();
    let assigned_seq_val = next_commit_seq
        .map_or(0, CommitSequence::get)
        .saturating_add(1);
    let sequence = CommitSequence::new(assigned_seq_val).expect("commit seq");
    let plan = sim_plan();
    let payload = 100 + ordinal;

    let entity_type_id = EntityTypeId::new(1).expect("entity type");
    let mut entity_key = EntityKeyBuilder::new(entity_type_id);
    entity_key.push_u64(1_000 + ordinal).expect("entity key");
    let entity_key = entity_key.finish().expect("finish entity key");
    let target = EntityTarget::new(entity_type_id, entity_key.clone()).expect("target");
    let index_id = IndexId::new(1).expect("index id");
    let mut index_key = IndexEntryKeyBuilder::new(index_id);
    index_key.push_u64(10).expect("index value");
    let index_key = index_key.finish(entity_key).expect("finish index key");

    let tenant_scope = TenantScope::Tenant(TenantId::new("tenant-sim").expect("tenant"));
    let principal_id = ActorId::new("sim-actor").expect("actor");
    let actor = AdmittedActorContext::new(
        principal_id.clone(),
        ActorKind::Human,
        tenant_scope.clone(),
        None,
    );
    let mut hmac = [0x40_u8; 32];
    hmac[0..8].copy_from_slice(&ordinal.to_be_bytes());
    let identity = IdempotencyIdentity::new(
        sim_database_id(),
        Environment::new("test").expect("env"),
        tenant_scope,
        principal_id,
        plan.contract_lineage().clone(),
        plan.command_id(),
        IdempotencyKeyDigest::from_hmac_bytes(DigestKeyId::new(1).expect("key"), hmac),
    );
    let request_id = RequestId::from_bytes(uuid_bytes(0x30, ordinal)).expect("request id");
    let provenance_id = ProvenanceId::from_bytes(uuid_bytes(0x50, ordinal)).expect("prov id");
    let logical_time = LogicalTime::new(
        Timestamp::new(1_700_000_000 + i64::try_from(ordinal).unwrap_or(1), 0).expect("ts"),
    );
    let mut partition = PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("agg"));
    partition.push_u64(1_000 + ordinal).expect("part key");
    let partition = partition.finish().expect("finish part key");
    let partition_hash = hash_partition_key(partition.as_bytes());
    let mut input_bytes = [0x21_u8; 32];
    input_bytes[0..8].copy_from_slice(&ordinal.to_be_bytes());
    let pending = StoredPendingAdmissionV1::new(
        identity.clone(),
        CanonicalInputHash::from_bytes(input_bytes),
        request_id,
        plan.clone(),
        logical_time,
        actor.clone(),
        partition.clone(),
        StoredAdmittedProvenanceClaimsV1::default(),
    )
    .expect("pending admission");

    let entity_val = CanonicalRecord::new(vec![
        (
            FieldId::new(1).expect("f1"),
            CanonicalValue::U64(1_000 + ordinal),
        ),
        (FieldId::new(2).expect("f2"), CanonicalValue::U64(10)),
        (FieldId::new(3).expect("f3"), CanonicalValue::U64(payload)),
    ])
    .expect("entity rec");
    let cover_val = CanonicalRecord::new(vec![(
        FieldId::new(3).expect("f3"),
        CanonicalValue::U64(payload),
    )])
    .expect("cover rec");

    let snapshot_request =
        SnapshotRequest::new(plan.clone(), vec![target.clone()], Vec::new(), Vec::new())
            .expect("snapshot req");
    let snapshot = ReadSnapshot::new(
        &snapshot_request,
        None,
        vec![EntityObservation::Absent(target.clone())],
        Vec::new(),
        Vec::new(),
    )
    .expect("read snapshot");
    let post_image =
        EntityPostImage::new(target.clone(), plan.contract_version(), entity_val.clone())
            .expect("post image");
    let event_intent = EventIntent::new(
        EventTypeId::new(1).expect("event type"),
        scalar_record(payload),
    )
    .expect("event intent");
    let declared_outcome = DeclaredOutcome::new(
        OutcomeId::new(1).expect("outcome id"),
        scalar_record(payload),
    )
    .expect("declared outcome");
    let evaluated = EvaluatedCommand::new(
        &snapshot,
        vec![EntityMutation::Create(post_image)],
        vec![event_intent],
        declared_outcome.clone(),
        EvaluationBudget::v1(),
    )
    .expect("evaluated command");
    let context = PreEvaluationCommitContext::new(pending.clone(), partition_hash, Vec::new())
        .expect("commit context");
    let candidates =
        IdempotencyLookupCandidatesV1::new(vec![identity.clone()]).expect("lookup candidates");
    let intent = riffdb_storage_api::CommitIntent::new_for_vacant_terminal_admission(
        context,
        candidates,
        evaluated,
        provenance_id,
    )
    .expect("commit intent");

    let stored_entity = StoredEntityRecordV1::new(
        target,
        EntityVersion::first(),
        plan.contract_version(),
        DurableKeySchemaBindingV1::from_plan(&plan),
        entity_val,
    )
    .expect("stored entity");
    let mutation = CommittedEntityMutationV1::new(ExpectedEntityState::Absent, stored_entity)
        .expect("committed mutation");
    let bundle = validated_contract_bundle();
    let entity_schema = bundle.bundle().schema().entities().first().expect("entity");
    let index_schema = entity_schema.indexes().first().expect("index");
    let layout_epoch = riffdb_catalog::compute_index_layout_epoch_v1(
        bundle.bundle().schema(),
        entity_schema,
        index_schema,
    )
    .expect("layout epoch");
    let index_record = StoredIndexEntryV2::new(
        index_key,
        DurableIndexSchemaBindingV1::new(
            plan.contract_lineage().clone(),
            entity_schema.id(),
            index_schema.id(),
            IndexLayoutEpoch::new(layout_epoch),
        ),
        cover_val,
        pending.partition_key().clone(),
    )
    .expect("stored index entry");
    let index_mutation = IndexEntryMutationV1::Put(index_record);
    let generation = PartitionIndexTarget::new(partition.clone(), index_id);
    let affected_targets =
        AffectedIndexEpochTargets::new(vec![generation.clone()]).expect("affected targets");
    let affected_current = AffectedEpochCurrentState::new(
        &affected_targets,
        vec![CurrentIndexGenerationObservation::new(
            generation.clone(),
            IndexEpochPosition::BeforeFirst,
        )],
    )
    .expect("affected current");
    let epoch_advance = IndexEpochAdvanceV1::new(
        generation,
        DurableKeySchemaBindingV1::from_plan(&plan),
        IndexEpochPosition::BeforeFirst,
    )
    .expect("epoch advance");
    let upper_bound = match command_write_set_upper_bound_v1(
        &intent,
        std::slice::from_ref(&index_mutation),
        std::slice::from_ref(&epoch_advance),
    )
    .expect("upper bound")
    {
        EncodedWriteSetUpperBoundResultV1::Fits(bound) => bound,
        EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_) => {
            return Err(StorageError::new(
                riffdb_storage_api::StorageErrorKind::LimitExceeded,
                None,
            ));
        }
    };
    let write_plan = CommandWriteSetPlanV1::new(
        &intent,
        affected_targets.clone(),
        affected_current,
        vec![index_mutation],
        vec![epoch_advance],
        upper_bound,
    )
    .expect("write plan");

    let assignment = AssignedCommandSequence::from_assigned(sequence);
    let event_id = EventId::new(sequence, 0);
    let event_type_id = EventTypeId::new(1).expect("event type");
    let event_payload = scalar_record(payload);
    let event = StoredDurableEventV1::new(
        event_id,
        event_type_id,
        event_payload.clone(),
        derive_event_hash_v1(event_id, event_type_id, &event_payload).expect("event hash"),
    )
    .expect("durable event");
    let stored_outcome = StoredOutcomeV1::new(
        identity.clone(),
        sequence,
        request_id,
        plan.clone(),
        pending.canonical_input_hash(),
        actor.clone(),
        logical_time,
        partition,
        partition_hash,
        Vec::new(),
        declared_outcome.clone(),
        StoredAdmittedProvenanceClaimsV1::default(),
        provenance_id,
        DurabilityMode::Sync,
    )
    .expect("stored outcome")
    .with_lineage_id(pending.lineage_id());
    let mutations = vec![mutation];
    let provenance = StoredProvenanceRecordV1::new(
        provenance_id,
        sequence,
        identity,
        request_id,
        plan.clone(),
        pending.canonical_input_hash(),
        actor.clone(),
        logical_time,
        partition_hash,
        Vec::new(),
        declared_outcome.outcome_id(),
        vec![AffectedEntityV1::from_record(mutations[0].post_image())],
        vec![event_id],
        StoredAdmittedProvenanceClaimsV1::default(),
    )
    .expect("provenance");
    let commit = riffdb_storage_api::StoredCommitRecordV1::new(
        sequence,
        request_id,
        plan,
        pending.canonical_input_hash(),
        actor,
        logical_time,
        partition_hash,
        Vec::new(),
        StoredReadDependenciesV1::from_live(snapshot.read_dependencies()).expect("deps"),
        mutations
            .iter()
            .map(CommittedEntityReferenceV2::from_mutation)
            .collect::<Result<Vec<_>, _>>()
            .expect("refs"),
        vec![event.clone()],
        declared_outcome,
        provenance_id,
        vec![event_id],
        DurabilityMode::Sync,
    )
    .expect("commit record");
    let records = AtomicCommandRecordSet::new(
        assignment,
        mutations,
        write_plan.clone(),
        stored_outcome,
        provenance,
        commit,
    )
    .expect("record set");

    let batch = ports.begin_empty_batch()?;
    let candidate = batch.begin_candidate(Box::new(intent))?;
    let candidate = match candidate.recheck_admission()? {
        CandidateAdmissionResult::Proceed(c) => c,
        _ => {
            return Err(StorageError::new(
                riffdb_storage_api::StorageErrorKind::Unavailable,
                None,
            ));
        }
    };
    let (candidate, _current) = candidate.read_transaction_current()?;
    let candidate = candidate
        .plan_validated(affected_targets)
        .read_affected_epoch_current()?;
    let candidate = match candidate.reserve_capacity(write_plan)? {
        CandidateCapacityResult::Reserved(c) => c,
        _ => {
            return Err(StorageError::new(
                riffdb_storage_api::StorageErrorKind::LimitExceeded,
                None,
            ));
        }
    };
    let candidate = candidate.assign_sequence()?;
    let staged = candidate.stage(records)?;

    let started = ServiceAuditAppendIntentV1::new(
        request_id,
        Timestamp::new(1_700_000_001, 0).expect("ts"),
        ServiceOperationV1::ExecuteCommand,
        ServiceAuditPhaseV1::Started,
        sim_principal(),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::None,
    )
    .expect("started audit");
    let terminal = ServiceAuditAppendIntentV1::new(
        request_id,
        Timestamp::new(1_700_000_002, 0).expect("ts"),
        ServiceOperationV1::ExecuteCommand,
        ServiceAuditPhaseV1::Succeeded,
        sim_principal(),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::Command {
            commit_sequence: sequence,
            provenance_id,
        },
    )
    .expect("terminal audit");
    let transition =
        CommandServiceAuditTransitionV1::started_and_terminal(started, terminal).expect("audit");
    let _ = staged.commit_with_service_audit_transitions(DurabilityMode::Sync, vec![transition])?;
    Ok(ports.read_current_history_state_v3()?.tail())
}

pub(crate) fn create_sim_control_store(
    disk: &SimDisk,
    entropy: ControlNodeEntropyV1,
    cluster_id: ControlClusterIdV1,
    genesis: Option<&ControlStoreGenesisV1>,
) -> Result<RedbControlStore, StorageError> {
    RedbControlStore::create_with_backend(
        Box::new(SimBackend::new(disk, SIM_CONTROL_PATH)),
        entropy,
        cluster_id,
        genesis,
    )
}

pub(crate) fn open_sim_control_store(disk: &SimDisk) -> Result<RedbControlStore, StorageError> {
    RedbControlStore::open_with_backend(Box::new(SimBackend::new(disk, SIM_CONTROL_PATH)))
}

/// Durable snapshot of one node's control store read directly from `disk`'s
/// synced durable image (never trusting in-memory state).
#[derive(Clone, Debug)]
pub(crate) struct DurableControlSnapshot {
    pub(crate) vote: Option<ControlVoteV1>,
    pub(crate) state: ControlStateMachineV1,
}

pub(crate) fn read_durable_control_snapshot(disk: &SimDisk) -> Option<DurableControlSnapshot> {
    let copy = disk.fork_durable(FaultConfig::quiet(0xC001));
    let store = open_sim_control_store(&copy).ok()?;
    let vote = store.read_vote().ok().flatten();
    let state = store.read_state_machine().ok()?;
    Some(DurableControlSnapshot { vote, state })
}

/// Exercises the exact production pending-bootstrap-attachment + `Fork`
/// crossing + reopen path (`b8add1e54`, ADR-0410 decision 2, CPC-011):
///
/// 1. Bootstraps a real attached follower store with a real pending attachment
///    manifest retained in `RedbBootstrapReceiverRepository`.
/// 2. Promotes a second attached follower at the same tail via
///    `promote_follower_fixture` to obtain a real `Fork` anchor frame whose
///    inheritance fact names that exact tail.
/// 3. Calls unmodified production
///    [`riffdb_server::seam_sim_bridge::try_cross_fork_anchor_sim`]
///    (which runs `daemon_follower::try_cross_fork_anchor`).
/// 4. Reopens the crossed follower store and validates any retained attachment
///    manifest via `repository.attachment_manifest()` +
///    `repository.retire_before_fork_crossing(&follower_path, crossed_history)`.
///
/// Returns `Ok(())` if crossing and reopen succeed cleanly, or `Err(reason)` if
/// the follower is quarantined (as occurs when `b8add1e54` is reverted or the
/// Decision 5 liveness negative control is armed).
pub(crate) async fn exercise_pending_manifest_fork_crossing(seed: u64) -> Result<(), String> {
    // Prefer tmpfs (`/dev/shm`) when available so real-filesystem RedbStore
    // fsyncs do not dominate large seed sweeps while running the exact same
    // production `RedbStore` + `daemon_follower::try_cross_fork_anchor` code.
    let temp = if std::path::Path::new("/dev/shm").is_dir() {
        tempfile::Builder::new()
            .prefix("riffdb-seam-cross-")
            .tempdir_in("/dev/shm")
            .or_else(|_| tempfile::tempdir())
    } else {
        tempfile::tempdir()
    }
    .map_err(|e| format!("tempdir failed: {e}"))?;
    let root = temp.path();

    // Steps 1-4 prepare a real source store, bootstrap two followers (one
    // promoted to a real Fork designee, one retaining its pending attachment
    // manifest), and extract the real encoded Fork anchor frame. They run
    // with an empty vote-epoch scope so the independent fixture source store
    // at epoch 1 is not fenced by the calling node's higher-term cluster vote.
    let (follower_path, follower_backups, repo_b, anchor_frame) = {
        let _unscoped_vote = riffdb_storage_redb::enter_vote_epoch_source(Arc::new(|| None));
        let src_path = root.join("source.redb");
        let src_backups = root.join("source-backups");
        let _ = std::fs::create_dir_all(&src_backups);

        // 1. Create a real source store on disk with the seam contract activated.
        let mut src_store =
            RedbStore::open(&src_path).map_err(|e| format!("open source failed: {e:?}"))?;
        src_store
            .initialize_database(sim_database_id())
            .map_err(|e| format!("init source failed: {e:?}"))?;
        let mut src_ports = activate_store_ports(src_store)
            .map_err(|e| format!("activate source failed: {e:?}"))?;
        let bundle = sim_contract_bundle();
        let _ = src_ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                bundle,
                RequestId::from_bytes(uuid_bytes(0x62, seed.wrapping_add(1))).expect("req"),
                sim_principal(),
                Timestamp::new(1_700_000_000, 0).expect("ts"),
                None,
            ))
            .map_err(|e| format!("activate source catalog failed: {e:?}"))?;
        let _ = commit_sim_command(&src_ports, 1)
            .map_err(|e| format!("source commit failed: {e:?}"))?;

        // Prepare ONE held bootstrap snapshot so both follower A (to be
        // promoted as Fork designee) and follower B (retaining its pending
        // attachment manifest) materialize at the exact same history tail!
        let held = src_ports
            .prepare_replication_bootstrap_v3(
                &root.join("shared-transfer"),
                ReplicationSourceHoldIdV1::new([0x65; 16]).expect("hold id"),
            )
            .map_err(|e| format!("prepare bootstrap failed: {e:?}"))?;
        let manifest = held.manifest();
        let shared_history = manifest.fence().history();

        let materialize_from_held = |name: &str,
                                     instance_byte: u8|
         -> Result<
            (
                std::path::PathBuf,
                RedbBootstrapReceiverRepository,
                StoreInstanceId,
            ),
            String,
        > {
            let receiver_dir = root.join(format!("{name}-receiver"));
            let live_path = root.join(format!("{name}.redb"));
            let repo = RedbBootstrapReceiverRepository::open(&receiver_dir)
                .map_err(|e| format!("open receiver repo failed: {e:?}"))?;
            let mut stage = repo
                .begin_transfer(manifest)
                .map_err(|e| format!("begin transfer failed: {e:?}"))?;
            for n in 1..=manifest.page_count() {
                let page = held
                    .read_page(n)
                    .map_err(|e| format!("read page failed: {e:?}"))?
                    .encode()
                    .map_err(|e| format!("encode page failed: {e:?}"))?;
                stage
                    .append(&page)
                    .map_err(|e| format!("append page failed: {e:?}"))?;
            }
            let mut candidate = repo
                .materialize_transfer(stage, &AtomicBool::new(false))
                .map_err(|e| format!("materialize transfer failed: {e:?}"))?;
            while candidate
                .copy_next_page()
                .map_err(|e| format!("copy page failed: {e:?}"))?
                .is_some()
            {}
            let instance_id =
                StoreInstanceId::from_unix_milliseconds_and_random(1, [instance_byte; 10])
                    .expect("store instance id");
            candidate
                .finish(instance_id)
                .map_err(|e| format!("finish candidate failed: {e:?}"))?
                .validate(sim_startup_inputs())
                .map_err(|e| format!("validate candidate failed: {e:?}"))?
                .publish(&live_path)
                .map_err(|e| format!("publish candidate failed: {e:?}"))?
                .release_for_startup()
                .map_err(|e| format!("release for startup failed: {e:?}"))?;
            Ok((live_path, repo, instance_id))
        };

        // 2. Materialize follower A (to be promoted as Fork designee) and follower B
        //    (keeps its pending attachment manifest in `repo_b`), both at `shared_history`.
        let (designee_path, _repo_a, designee_instance) = materialize_from_held("designee", 0x5a)?;
        let (follower_path, repo_b, _follower_instance) = materialize_from_held("follower", 0x5b)?;
        drop(held);
        drop(src_ports);

        // 3. Promote follower A to a real Fork designee so it holds a genuine Fork
        //    anchor frame whose inheritance fact names `shared_history.tail()`.
        let designee_backups = root.join("designee-backups");
        let _ = std::fs::create_dir_all(&designee_backups);
        promote_follower_fixture(
            &designee_path,
            &designee_backups,
            shared_history,
            designee_instance,
            sim_startup_inputs(),
        )
        .map_err(|e| format!("promote follower fixture failed: {e:?}"))?;

        let designee_store =
            RedbStore::open(&designee_path).map_err(|e| format!("open designee failed: {e:?}"))?;
        let designee_ports = activate_store_ports(designee_store)
            .map_err(|e| format!("activate designee failed: {e:?}"))?;
        let snapshot = designee_ports
            .published_changelog_snapshot_v3()
            .map_err(|e| format!("published snapshot failed: {e:?}"))?;
        let (published_lineage, fork_answer) = snapshot
            .fork_answer_v3(shared_history.lineage(), shared_history.tail())
            .map_err(|e| format!("fork_answer_v3 failed: {e:?}"))?;
        let anchor_frame: ChangelogFrameV3 = match fork_answer {
            ForkOpenAnswerV3::Anchor(receipt) => {
                let binding = ChangelogFrameBindingV3::new(
                    published_lineage.database_id(),
                    published_lineage.history_incarnation(),
                    published_lineage.leadership_epoch().get(),
                    published_lineage.catalog_digest(),
                    [0; 32],
                )
                .map_err(|e| format!("anchor frame binding failed: {e:?}"))?;
                ChangelogFrameV3::new(binding, vec![receipt])
                    .map_err(|e| format!("build anchor frame failed: {e:?}"))?
            }
            _ => return Err("fork_answer_v3 did not return Anchor".to_owned()),
        };
        drop(designee_ports);

        // 4. Confirm follower B indeed has a pending attachment manifest before crossing.
        if repo_b
            .attachment_manifest()
            .map_err(|e| format!("check manifest failed: {e:?}"))?
            .is_none()
        {
            return Err("expected pending attachment manifest before fork crossing".to_owned());
        }
        let follower_backups = root.join("follower-backups");
        let _ = std::fs::create_dir_all(&follower_backups);
        (follower_path, follower_backups, repo_b, anchor_frame)
    };

    // 5. Run production `daemon_follower::try_cross_fork_anchor`!
    let maint =
        RedbMaintenanceStorage::acquire_for_startup_recovery(&follower_path, &follower_backups)
            .map_err(|e| format!("acquire follower maintenance failed: {e:?}"))?;
    let peer = SimAnchorSourcePort::anchor(anchor_frame);
    let outcome = try_cross_fork_anchor_sim(maint, &peer, &repo_b, &follower_path).await;
    if outcome != SimCrossingOutcome::Crossed {
        return Err(format!("try_cross_fork_anchor returned {outcome:?}"));
    }

    // 6. Reopen the crossed follower store and run production startup's
    //    attachment-manifest validation. If `retire_before_fork_crossing` was
    //    skipped (as in `b8add1e54` reverted or the Liveness negative control),
    //    the retained predecessor manifest fails `continues_into` with
    //    CorruptData and quarantines the follower!
    let _unscoped_vote = riffdb_storage_redb::enter_vote_epoch_source(Arc::new(|| None));
    let reopened =
        RedbMaintenanceStorage::acquire_for_startup_recovery(&follower_path, &follower_backups)
            .map_err(|e| format!("reopen crossed follower failed: {e:?}"))?;
    let crossed_history = reopened
        .read_attached_follower_history_state()
        .map_err(|e| format!("read crossed history failed: {e:?}"))?
        .ok_or_else(|| "crossed follower missing history".to_owned())?;
    drop(reopened);

    if repo_b
        .attachment_manifest()
        .map_err(|e| format!("post-crossing manifest read failed: {e:?}"))?
        .is_some()
    {
        // Production startup tries to retire the retained manifest against the
        // crossed store's history — fails with CorruptData (`continues_into` is
        // false across a Fork incarnation boundary) -> follower quarantines!
        repo_b
            .retire_before_fork_crossing(&follower_path, crossed_history)
            .map_err(|_| "follower_quarantined_retained_bootstrap_manifest".to_owned())?;
    }
    Ok(())
}
