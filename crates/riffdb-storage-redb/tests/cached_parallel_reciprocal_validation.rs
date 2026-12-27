#![forbid(unsafe_code)]
// req: REC-005, REC-006, STO-031, REP-005

//! Public-boundary proof for `ADR-0439` (`OBL-0439-1`):
//! complete structural validation and `RedbOfflineIntegrityScrub` over a pruned
//! store with materialized `IDEMPOTENCY` and `PROVENANCE` rows use
//! `StructuralReadCache` and bounded 4-worker parallel inspection on phases 8
//! and 11, pass on valid pruned stores, and fail closed with `CorruptData`
//! when a materialized reciprocal row below the retention watermark is missing.

use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use redb::{ReadableTable, ReadableTableMetadata, TableDefinition};
use riffdb_catalog::ValidatedContractBundle;
use riffdb_contract_compiler::compile_contract_source;
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AffectedEntityV1, AffectedEpochCurrentState, AffectedIndexEpochTargets,
    ApplicationCommandTransactionPort, AssignedCommandSequence, AtomicCommandRecordSet,
    AuditPrincipalV1, AuthoritativeStateCatalogV3, CandidateAdmissionResult,
    CandidateCapacityResult, CatalogActivationIntentV1, CatalogActivationResult,
    CatalogAdministrationRepository, ChangelogHistoryPointV3, ChangelogHistoryStateV3,
    ChangelogPublicationPort, CommandCandidateAdmission, CommandCandidateAffectedEpochRead,
    CommandCandidateAwaitingCapacity, CommandCandidateAwaitingValidation,
    CommandCandidateCapacityReserved, CommandCandidateSequenceAssigned, CommandCandidateStateRead,
    CommandServiceAuditTransitionV1, CommandWriteSetPlanV1, CommitIntent,
    CommittedEntityMutationV1, CommittedEntityReferenceV2, CurrentIndexGenerationObservation,
    DatabaseIdentityProbe, DatabaseIdentityProbePort, DatabaseInitializationResult,
    DeclaredOutcome, DurabilityMode, DurableIndexSchemaBindingV1, DurableKeySchemaBindingV1,
    EmptyCommandBatch, EncodedWriteSetUpperBoundResultV1, EntityMutation, EntityObservation,
    EntityPostImage, EntityTarget, EvaluationBudget, EvidencePageLimit, ExecutablePlanRef,
    ExpectedEntityState, IdempotencyIdentity, IdempotencyKeyDigest, IdempotencyLookupCandidatesV1,
    IndexEntryMutationV1, IndexEpochAdvanceV1, IndexLayoutEpoch, NonEmptyCommandBatch,
    PartitionIndexTarget, PreEvaluationCommitContext, PrimaryFenceSourceEvidenceV1,
    PublishedFrontierAdvancement, ReadSnapshot, ReadableCapabilityDigestInventory,
    ReadableDigestKey, ReadableIdempotencyDigestInventory, ReplicationFollowerStateV3,
    ReplicationPromotionPhaseV1, ReplicationPromotionReceiptV1, ReplicationPromotionRequestV1,
    ReplicationPromotionSelectionV1, ReplicationPromotionStepV1, ReplicationSourceHoldIdV1,
    ServiceAuditAppendIntentV1, SnapshotRequest, StartupValidationInputs, StorageErrorKind,
    StoredContractBundleV1, StoredEntityRecordV1, StoredIndexEntryV2, StoredOutcomeV1,
    StoredPendingAdmissionV1, StoredPrimaryFenceAdministrationV1, StoredPromotionAdministrationV1,
    StoredProvenanceRecordV1, StoredReadDependenciesV1, StructuralEvidenceCursor,
    StructuralEvidenceOpen, StructuralEvidencePage, StructuralEvidenceSession,
    command_write_set_upper_bound_v1,
};
use riffdb_storage_redb::{
    OnlineRetentionStep, RedbBootstrapMaterializer, RedbBootstrapStage, RedbCommitProfile,
    RedbFollowerStore, RedbMaintenanceStorage, RedbOfflineIntegrityScrub, RedbOperationalPorts,
    RedbStore,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, AdmittedActorContext, AggregateTypeId,
    CanonicalInputHash, CanonicalRecord, CanonicalValue, CapabilityId, CommitSequence, DatabaseId,
    DigestKeyId, DualFrontier, EntityKeyBuilder, EntityTypeId, EntityVersion, Environment, FieldId,
    IndexEntryKeyBuilder, IndexEpochPosition, IndexId, LogicalTime, OutcomeId, PartitionKeyBuilder,
    ProvenanceId, ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1,
    ReplicationPromotionOperationId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, StoreInstanceId, TenantId,
    TenantScope, Timestamp, hash_partition_key,
};

static NEXT_TEST_ROOT: AtomicU64 = AtomicU64::new(1);

const PROVENANCE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("provenance");
const IDEMPOTENCY_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("idempotency");
const AUDIT_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("audit");
const AUDIT_BY_REQUEST_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("audit_by_request");
const ENTITIES_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("entities");
const SECONDARY_INDEXES_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("secondary_indexes");

const ITEM_CONTRACT: &str = r#"
contract ParallelReciprocalProof version 1 {
  entity Item {
    key (id: string<64>)
    field seq: u64
  }

  aggregate Items {
    root Item
    partition_by id
    conflict_key (id)
  }

  command PutItem {
    input idempotency_key: string<128>
    input id: string<64>
    input seq: u64

    idempotency_key idempotency_key
    create Item(id) as item
      else ItemAlreadyExists { id: id }

    set item.seq = seq
    return ItemSaved { seq: seq }
  }
}
"#;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let ordinal = NEXT_TEST_ROOT.fetch_add(1, Ordering::Relaxed);
        let dir = riffdb_bench_root::test_data_root(
            "storage-redb-parallel-reciprocal",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-adr0439-{label}-{}-{ordinal}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn ordinal_uuid_bytes(prefix: u8, ordinal: u64) -> [u8; 16] {
    let mut bytes = [prefix; 16];
    bytes[0..6].copy_from_slice(&ordinal.to_be_bytes()[2..8]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}

fn startup_inputs() -> StartupValidationInputs {
    let digest_key = DigestKeyId::new(1).expect("digest key");
    StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("capability inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idempotency inventory"),
    )
}

fn operator_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("operator").expect("actor"),
        ActorKind::Human,
        CapabilityId::from_unix_milliseconds_and_random(30, [0x33; 10]).expect("capability"),
        NonZeroU64::MIN,
    )
}

fn open_hardened_operational(path: &Path, expected_db: DatabaseId) -> RedbOperationalPorts {
    let store =
        RedbStore::open_with_commit_profile(path, RedbCommitProfile::Hardened).expect("open store");
    let mut session = store
        .begin_structural_evidence(startup_inputs())
        .expect("begin structural evidence");
    let db_id = session.database_id();
    assert_eq!(db_id, expected_db);
    let open_session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor = StructuralEvidenceCursor::start(db_id, open_session_id);
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read structural page")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "unexpected findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog_outcome, historical_end) = session
        .validate_startup_catalog_history()
        .expect("validate catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural open");
    let (_, _, _, dormant) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("activate operational ports")
}

struct PreparedItemCommand {
    intent: CommitIntent,
    write_plan: CommandWriteSetPlanV1,
    records: AtomicCommandRecordSet,
    audit: CommandServiceAuditTransitionV1,
    provenance_id: ProvenanceId,
    idempotency_key: Vec<u8>,
}

fn prepare_item_command(
    bundle: &ValidatedContractBundle,
    db_id: DatabaseId,
    ordinal: u64,
) -> PreparedItemCommand {
    let command = bundle.bundle().commands().first().expect("PutItem command");
    let plan = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    );
    let sequence = CommitSequence::new(ordinal).expect("commit sequence");
    let entity_type_id = EntityTypeId::new(1).expect("Item entity id");
    let item_id = format!("item-{ordinal:08}");
    let mut key_builder = EntityKeyBuilder::new(entity_type_id);
    key_builder.push_str(&item_id).expect("push string key");
    let entity_key = key_builder.finish().expect("entity key");
    let target = EntityTarget::new(entity_type_id, entity_key).expect("entity target");

    let fields = CanonicalRecord::new(vec![
        (
            FieldId::new(1).expect("id"),
            CanonicalValue::string(item_id.clone()).expect("id string"),
        ),
        (FieldId::new(2).expect("seq"), CanonicalValue::U64(ordinal)),
    ])
    .expect("fields");

    let tenant_scope = TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant"));
    let principal = ActorId::new("writer-a").expect("actor");
    let actor = AdmittedActorContext::new(
        principal.clone(),
        ActorKind::Human,
        tenant_scope.clone(),
        None,
    );
    let mut idem_bytes = [0x51_u8; 32];
    idem_bytes[0..8].copy_from_slice(&ordinal.to_be_bytes());
    let identity = IdempotencyIdentity::new(
        db_id,
        Environment::new("test").expect("env"),
        tenant_scope,
        principal,
        plan.contract_lineage().clone(),
        plan.command_id(),
        IdempotencyKeyDigest::from_hmac_bytes(DigestKeyId::new(1).expect("key"), idem_bytes),
    );
    let idempotency_key = identity
        .storage_key()
        .expect("storage key")
        .as_bytes()
        .to_vec();
    let request_id = RequestId::from_bytes(ordinal_uuid_bytes(0x61, ordinal)).expect("req id");
    let provenance_id =
        ProvenanceId::from_bytes(ordinal_uuid_bytes(0x71, ordinal)).expect("prov id");
    let logical_time = LogicalTime::new(Timestamp::new(1_700_000_010, 0).expect("logical ts"));
    let mut partition_builder =
        PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("Items aggregate"));
    partition_builder
        .push_str(&item_id)
        .expect("partition string");
    let partition = partition_builder.finish().expect("partition key");
    let pending = StoredPendingAdmissionV1::new(
        identity.clone(),
        CanonicalInputHash::from_bytes([0x43; 32]),
        request_id,
        plan.clone(),
        logical_time,
        actor.clone(),
        partition.clone(),
        Default::default(),
    )
    .expect("pending");

    let snapshot_req = SnapshotRequest::new(plan.clone(), vec![target.clone()], vec![], vec![])
        .expect("snapshot req");
    let snapshot = ReadSnapshot::new(
        &snapshot_req,
        None,
        vec![EntityObservation::Absent(target.clone())],
        vec![],
        vec![],
    )
    .expect("snapshot");
    let post_image = EntityPostImage::new(target.clone(), plan.contract_version(), fields.clone())
        .expect("post image");
    let outcome_payload = CanonicalRecord::new(vec![(
        FieldId::new(1).expect("seq"),
        CanonicalValue::U64(ordinal),
    )])
    .expect("outcome payload");
    let declared_outcome =
        DeclaredOutcome::new(OutcomeId::new(1).expect("outcome"), outcome_payload)
            .expect("declared outcome");
    let evaluated = riffdb_storage_api::EvaluatedCommand::new(
        &snapshot,
        vec![EntityMutation::Create(post_image)],
        vec![],
        declared_outcome.clone(),
        EvaluationBudget::v1(),
    )
    .expect("evaluated");
    let partition_hash = hash_partition_key(partition.as_bytes());
    let context =
        PreEvaluationCommitContext::new(pending.clone(), partition_hash, vec![]).expect("context");
    let candidates =
        IdempotencyLookupCandidatesV1::new(vec![identity.clone()]).expect("candidates");
    let intent = CommitIntent::new_for_vacant_terminal_admission(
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
        fields,
    )
    .expect("stored entity");
    let committed_mutation =
        CommittedEntityMutationV1::new(ExpectedEntityState::Absent, stored_entity)
            .expect("committed mutation");

    let affected_targets = AffectedIndexEpochTargets::new(vec![]).expect("empty affected targets");
    let affected_current =
        AffectedEpochCurrentState::new(&affected_targets, vec![]).expect("empty affected current");
    let EncodedWriteSetUpperBoundResultV1::Fits(bound) =
        command_write_set_upper_bound_v1(&intent, &[], &[]).expect("upper bound")
    else {
        panic!("write set fits");
    };
    let write_plan = CommandWriteSetPlanV1::new(
        &intent,
        affected_targets,
        affected_current,
        vec![],
        vec![],
        bound,
    )
    .expect("write plan");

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
        vec![],
        declared_outcome.clone(),
        Default::default(),
        provenance_id,
        DurabilityMode::Sync,
    )
    .expect("outcome");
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
        vec![],
        declared_outcome.outcome_id(),
        vec![AffectedEntityV1::from_record(
            committed_mutation.post_image(),
        )],
        vec![],
        Default::default(),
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
        vec![],
        StoredReadDependenciesV1::from_live(snapshot.read_dependencies()).expect("deps"),
        CommittedEntityReferenceV2::from_live_mutation(&committed_mutation)
            .expect("entity ref")
            .into_iter()
            .collect(),
        vec![],
        declared_outcome,
        provenance_id,
        vec![],
        DurabilityMode::Sync,
    )
    .expect("commit");
    let records = AtomicCommandRecordSet::new(
        AssignedCommandSequence::from_assigned(sequence),
        vec![committed_mutation],
        write_plan.clone(),
        stored_outcome,
        provenance,
        commit,
    )
    .expect("records");

    let audit_principal = operator_principal();
    let started = ServiceAuditAppendIntentV1::new(
        request_id,
        Timestamp::new(1_700_000_011, 0).expect("started ts"),
        ServiceOperationV1::ExecuteCommand,
        ServiceAuditPhaseV1::Started,
        audit_principal.clone(),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::None,
    )
    .expect("started audit");
    let terminal = ServiceAuditAppendIntentV1::new(
        request_id,
        Timestamp::new(1_700_000_012, 0).expect("terminal ts"),
        ServiceOperationV1::ExecuteCommand,
        ServiceAuditPhaseV1::Succeeded,
        audit_principal,
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::Command {
            commit_sequence: sequence,
            provenance_id,
        },
    )
    .expect("terminal audit");
    let audit =
        CommandServiceAuditTransitionV1::started_and_terminal(started, terminal).expect("audit");

    PreparedItemCommand {
        intent,
        write_plan,
        records,
        audit,
        provenance_id,
        idempotency_key,
    }
}

fn commit_single_item(
    ports: &RedbOperationalPorts,
    prepared: PreparedItemCommand,
) -> (ProvenanceId, Vec<u8>) {
    let affected_targets = prepared.write_plan.affected_targets().clone();
    let provenance_id = prepared.provenance_id;
    let idempotency_key = prepared.idempotency_key;

    let candidate = ports
        .begin_empty_batch()
        .expect("begin empty batch")
        .begin_candidate(Box::new(prepared.intent))
        .expect("begin candidate");
    let CandidateAdmissionResult::Proceed(candidate) =
        candidate.recheck_admission().expect("recheck")
    else {
        panic!("expected vacant admission");
    };
    let (candidate, _) = candidate.read_transaction_current().expect("read current");
    let candidate = candidate
        .plan_validated(affected_targets)
        .read_affected_epoch_current()
        .expect("read epoch");
    let CandidateCapacityResult::Reserved(candidate) = candidate
        .reserve_capacity(prepared.write_plan)
        .expect("reserve")
    else {
        panic!("expected reserved capacity");
    };
    let batch = candidate
        .assign_sequence()
        .expect("assign sequence")
        .stage(prepared.records)
        .expect("stage");
    batch
        .commit_with_service_audit_transitions(DurabilityMode::Sync, vec![prepared.audit])
        .expect("commit item");
    (provenance_id, idempotency_key)
}

fn copy_database_bundle(src: &Path, dst: &Path) {
    std::fs::copy(src, dst).expect("copy redb file");
    for (src_sidecar, dst_sidecar) in [
        (
            riffdb_storage_redb::durable_format_marker_path(src),
            riffdb_storage_redb::durable_format_marker_path(dst),
        ),
        (
            riffdb_storage_redb::durable_format_fence_marker_path(src),
            riffdb_storage_redb::durable_format_fence_marker_path(dst),
        ),
    ] {
        if src_sidecar.exists() {
            std::fs::copy(src_sidecar, dst_sidecar).expect("copy format marker");
        }
    }
}

#[test]
fn cached_parallel_reciprocal_validation_preserves_fail_closed_scrub() {
    let guard = TempDirGuard::new("parallel-reciprocal");
    let db_path = guard.path("store.redb");
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa2, 1)).expect("db id");

    {
        let mut store = RedbStore::open_with_commit_profile(&db_path, RedbCommitProfile::Hardened)
            .expect("open uninitialized hardened store");
        assert_eq!(
            store.probe_database_identity().expect("probe"),
            DatabaseIdentityProbe::NeedsInitialization
        );
        assert_eq!(
            store.initialize_database(db_id).expect("initialize"),
            DatabaseInitializationResult::Installed(db_id)
        );
    }

    let mut ports = open_hardened_operational(&db_path, db_id);
    let compiled = compile_contract_source(ITEM_CONTRACT).expect("compile contract");
    let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
    let stored_bundle: StoredContractBundleV1 = bundle.to_stored().expect("stored bundle");
    let activated = ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle.clone(),
            RequestId::from_bytes(ordinal_uuid_bytes(0x42, 1)).expect("catalog req"),
            operator_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
            None,
        ))
        .expect("activate catalog");
    assert!(matches!(
        &activated,
        CatalogActivationResult::Activated { active, .. }
            if *active == ActiveCatalogPointerV1::from_bundle(&stored_bundle)
    ));

    // Write 32 single-command commits (> WORKERS * 2 = 8) so online retention
    // materializes 28 StoredOutcomeV1 / StoredProvenanceRecordV1 rows below
    // the watermark while leaving 4 unpruned CommandLocator suffix rows.
    let mut committed = Vec::new();
    for ordinal in 1..=32_u64 {
        let prepared = prepare_item_command(&bundle, db_id, ordinal);
        committed.push(commit_single_item(&ports, prepared));
    }

    let step = ports
        .online_retention_step(NonZeroU64::new(4).unwrap(), NonZeroU64::new(64).unwrap())
        .expect("online retention step");
    assert_eq!(
        step,
        OnlineRetentionStep::Advanced {
            through: 28,
            sequences: 28,
        },
        "expected online retention to prune sequences 1..=28 and materialize reciprocal rows"
    );
    drop(ports);

    // 1. Valid pruned store passes offline integrity scrub through both
    //    StructuralReadCache and the 4-worker parallel phase 8 / 11 paths.
    RedbOfflineIntegrityScrub::from_inputs(&db_path, startup_inputs())
        .run()
        .expect("valid pruned store must pass offline integrity scrub");

    // 2. Deleting a materialized PROVENANCE row below the watermark must fail
    //    closed with CorruptData during parallel phase 8 reciprocal validation.
    let missing_prov = guard.path("missing-prov.redb");
    copy_database_bundle(&db_path, &missing_prov);
    {
        let db = redb::Database::open(&missing_prov).expect("open copy for prov delete");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut prov = write_tx.open_table(PROVENANCE_TABLE).expect("open prov");
            let removed = prov
                .remove(committed[5].0.as_bytes().as_slice())
                .expect("remove prov");
            assert!(removed.is_some(), "expected materialized provenance row");
        }
        write_tx.commit().expect("commit prov delete");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&missing_prov, startup_inputs())
        .run()
        .expect_err("missing materialized provenance row must fail closed");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);

    // 3. Deleting a materialized IDEMPOTENCY row below the watermark must fail
    //    closed with CorruptData during parallel phase 11 reciprocal validation.
    let missing_idem = guard.path("missing-idem.redb");
    copy_database_bundle(&db_path, &missing_idem);
    {
        let db = redb::Database::open(&missing_idem).expect("open copy for idem delete");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut idem = write_tx.open_table(IDEMPOTENCY_TABLE).expect("open idem");
            let len_before = idem.len().expect("len");
            assert_eq!(len_before, 28);
            let removed = idem
                .remove(committed[10].1.as_slice())
                .expect("remove idem");
            assert!(removed.is_some(), "expected materialized idempotency row");
        }
        write_tx.commit().expect("commit idem delete");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&missing_idem, startup_inputs())
        .run()
        .expect_err("missing materialized idempotency row must fail closed");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);
}

// req: REC-005, REC-006, STO-031, REP-005
#[test]
fn cached_audit_parallel_decode_and_single_pass_plan_collection_preserve_fail_closed_scrub() {
    let guard = TempDirGuard::new("adr0440-audit-plans");
    let db_path = guard.path("store.redb");
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa4, 1)).expect("db id");

    {
        let mut store = RedbStore::open_with_commit_profile(&db_path, RedbCommitProfile::Hardened)
            .expect("open uninitialized hardened store");
        assert_eq!(
            store.initialize_database(db_id).expect("initialize"),
            DatabaseInitializationResult::Installed(db_id)
        );
    }

    let mut ports = open_hardened_operational(&db_path, db_id);
    let compiled = compile_contract_source(ITEM_CONTRACT).expect("compile contract");
    let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
    let stored_bundle: StoredContractBundleV1 = bundle.to_stored().expect("stored bundle");
    ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle,
            RequestId::from_bytes(ordinal_uuid_bytes(0x44, 1)).expect("catalog req"),
            operator_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
            None,
        ))
        .expect("activate catalog");

    // Write 300 single-command commits and prune 280 so materialized phases 8,
    // 11, 21, and 22 each span multiple 256-row parallel pages (> MAX_ROWS)
    // alongside unpruned CommandLocator suffix rows.
    let mut committed = Vec::new();
    for ordinal in 1..=300_u64 {
        let prepared = prepare_item_command(&bundle, db_id, ordinal);
        committed.push(commit_single_item(&ports, prepared));
    }

    let mut pruned = 0_u64;
    for _ in 0..4 {
        if let OnlineRetentionStep::Advanced { through, .. } = ports
            .online_retention_step(NonZeroU64::new(20).unwrap(), NonZeroU64::new(512).unwrap())
            .expect("online retention step")
        {
            pruned = through;
            if pruned == 280 {
                break;
            }
        }
    }
    assert_eq!(
        pruned, 280,
        "expected online retention to prune sequences 1..=280"
    );
    drop(ports);

    // 1. Valid 300-commit pruned store passes offline integrity scrub across
    //    cached phases 8, 11, 21, and 22 + single-pass plan collection.
    RedbOfflineIntegrityScrub::from_inputs(&db_path, startup_inputs())
        .run()
        .expect("valid pruned store must pass offline integrity scrub");

    // 2. Removing an AUDIT_BY_REQUEST row for a pruned command must fail closed
    //    with CorruptData in cached phase 21 (service_audit_request_index_exists).
    let missing_audit_idx = guard.path("missing-audit-by-req.redb");
    copy_database_bundle(&db_path, &missing_audit_idx);
    {
        let db = redb::Database::open(&missing_audit_idx).expect("open copy for audit_by_request");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut tbl = write_tx
                .open_table(AUDIT_BY_REQUEST_TABLE)
                .expect("open audit_by_request");
            let victim_key = {
                let mut iter = tbl.iter().expect("iter audit_by_request");
                iter.nth(20)
                    .expect("pruned audit_by_request row")
                    .expect("entry")
                    .0
                    .value()
                    .to_vec()
            };
            assert!(
                tbl.remove(victim_key.as_slice())
                    .expect("remove audit_by_request")
                    .is_some()
            );
        }
        write_tx.commit().expect("commit audit_by_request delete");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&missing_audit_idx, startup_inputs())
        .run()
        .expect_err("missing pruned AUDIT_BY_REQUEST row must fail closed");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);

    // 3. Corrupting a pruned AUDIT row (breaking AUDIT_BY_REQUEST reciprocity)
    //    must fail closed with CorruptData in cached phase 21/22.
    let corrupt_audit = guard.path("corrupt-audit.redb");
    copy_database_bundle(&db_path, &corrupt_audit);
    {
        let db = redb::Database::open(&corrupt_audit).expect("open copy for audit corrupt");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut tbl = write_tx.open_table(AUDIT_TABLE).expect("open audit");
            let victim_key = {
                let mut iter = tbl.iter().expect("iter audit");
                iter.nth(25)
                    .expect("pruned audit row")
                    .expect("entry")
                    .0
                    .value()
                    .to_vec()
            };
            tbl.insert(victim_key.as_slice(), b"corrupt-audit-bytes".as_slice())
                .expect("corrupt audit row");
        }
        write_tx.commit().expect("commit audit corrupt");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&corrupt_audit, startup_inputs())
        .run()
        .expect_err("corrupt pruned AUDIT row must fail closed");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);

    // 4. Corrupting a materialized IDEMPOTENCY value below the watermark must
    //    fail closed with CorruptData through parallel decode + plan collector.
    let corrupt_idem = guard.path("corrupt-idem.redb");
    copy_database_bundle(&db_path, &corrupt_idem);
    {
        let db = redb::Database::open(&corrupt_idem).expect("open copy for idem corrupt");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut idem = write_tx.open_table(IDEMPOTENCY_TABLE).expect("open idem");
            idem.insert(committed[15].1.as_slice(), b"corrupt-idem-bytes".as_slice())
                .expect("corrupt idem row");
        }
        write_tx.commit().expect("commit idem corrupt");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&corrupt_idem, startup_inputs())
        .run()
        .expect_err("corrupt materialized IDEMPOTENCY row must fail closed");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);
}

const INDEXED_ITEM_CONTRACT: &str = r#"
contract ParallelIndexedProof version 1 {
  entity Item {
    key (id: string<64>)
    field seq: u64
    index by_seq (seq)
  }

  aggregate Items {
    root Item
    partition_by id
    conflict_key (id)
  }

  command PutItem {
    input idempotency_key: string<128>
    input id: string<64>
    input seq: u64

    idempotency_key idempotency_key
    create Item(id) as item
      else ItemAlreadyExists { id: id }

    set item.seq = seq
    return ItemSaved { seq: seq }
  }
}
"#;

#[derive(Debug)]
struct NoopPublication;

impl ChangelogPublicationPort for NoopPublication {
    fn observe_published_advancement(&self, _advancement: PublishedFrontierAdvancement) {}
}

fn prepare_indexed_item_command(
    bundle: &ValidatedContractBundle,
    db_id: DatabaseId,
    ordinal: u64,
) -> PreparedItemCommand {
    let command = bundle.bundle().commands().first().expect("PutItem command");
    let plan = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    );
    let sequence = CommitSequence::new(ordinal).expect("commit sequence");
    let entity_type_id = EntityTypeId::new(1).expect("Item entity id");
    let item_id = format!("item-{ordinal:08}");
    let mut key_builder = EntityKeyBuilder::new(entity_type_id);
    key_builder.push_str(&item_id).expect("push string key");
    let entity_key = key_builder.finish().expect("entity key");
    let target = EntityTarget::new(entity_type_id, entity_key.clone()).expect("entity target");

    let index_id = IndexId::new(1).expect("by_seq index id");
    let mut index_builder = IndexEntryKeyBuilder::new(index_id);
    index_builder.push_u64(ordinal).expect("push u64 index");
    let index_key = index_builder.finish(entity_key).expect("index key");

    let fields = CanonicalRecord::new(vec![
        (
            FieldId::new(1).expect("id"),
            CanonicalValue::string(item_id.clone()).expect("id string"),
        ),
        (FieldId::new(2).expect("seq"), CanonicalValue::U64(ordinal)),
    ])
    .expect("fields");

    let tenant_scope = TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant"));
    let principal = ActorId::new("writer-a").expect("actor");
    let actor = AdmittedActorContext::new(
        principal.clone(),
        ActorKind::Human,
        tenant_scope.clone(),
        None,
    );
    let mut idem_bytes = [0x61_u8; 32];
    idem_bytes[0..8].copy_from_slice(&ordinal.to_be_bytes());
    let identity = IdempotencyIdentity::new(
        db_id,
        Environment::new("test").expect("env"),
        tenant_scope,
        principal,
        plan.contract_lineage().clone(),
        plan.command_id(),
        IdempotencyKeyDigest::from_hmac_bytes(DigestKeyId::new(1).expect("key"), idem_bytes),
    );
    let idempotency_key = identity
        .storage_key()
        .expect("storage key")
        .as_bytes()
        .to_vec();
    let request_id = RequestId::from_bytes(ordinal_uuid_bytes(0x62, ordinal)).expect("req id");
    let provenance_id =
        ProvenanceId::from_bytes(ordinal_uuid_bytes(0x72, ordinal)).expect("prov id");
    let logical_time = LogicalTime::new(Timestamp::new(1_700_000_010, 0).expect("logical ts"));
    let mut partition_builder =
        PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("Items aggregate"));
    partition_builder
        .push_str(&item_id)
        .expect("partition string");
    let partition = partition_builder.finish().expect("partition key");
    let pending = StoredPendingAdmissionV1::new(
        identity.clone(),
        CanonicalInputHash::from_bytes([0x43; 32]),
        request_id,
        plan.clone(),
        logical_time,
        actor.clone(),
        partition.clone(),
        Default::default(),
    )
    .expect("pending");

    let snapshot_req = SnapshotRequest::new(plan.clone(), vec![target.clone()], vec![], vec![])
        .expect("snapshot req");
    let snapshot = ReadSnapshot::new(
        &snapshot_req,
        None,
        vec![EntityObservation::Absent(target.clone())],
        vec![],
        vec![],
    )
    .expect("snapshot");
    let post_image = EntityPostImage::new(target.clone(), plan.contract_version(), fields.clone())
        .expect("post image");
    let outcome_payload = CanonicalRecord::new(vec![(
        FieldId::new(1).expect("seq"),
        CanonicalValue::U64(ordinal),
    )])
    .expect("outcome payload");
    let declared_outcome =
        DeclaredOutcome::new(OutcomeId::new(1).expect("outcome"), outcome_payload)
            .expect("declared outcome");
    let evaluated = riffdb_storage_api::EvaluatedCommand::new(
        &snapshot,
        vec![EntityMutation::Create(post_image)],
        vec![],
        declared_outcome.clone(),
        EvaluationBudget::v1(),
    )
    .expect("evaluated");
    let partition_hash = hash_partition_key(partition.as_bytes());
    let context =
        PreEvaluationCommitContext::new(pending.clone(), partition_hash, vec![]).expect("context");
    let candidates =
        IdempotencyLookupCandidatesV1::new(vec![identity.clone()]).expect("candidates");
    let intent = CommitIntent::new_for_vacant_terminal_admission(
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
        fields,
    )
    .expect("stored entity");
    let committed_mutation =
        CommittedEntityMutationV1::new(ExpectedEntityState::Absent, stored_entity)
            .expect("committed mutation");

    let entity_schema = bundle
        .bundle()
        .schema()
        .entity(entity_type_id)
        .expect("entity schema");
    let index_schema = entity_schema
        .indexes()
        .iter()
        .find(|idx| idx.id() == index_id)
        .expect("index schema");
    let layout_epoch = riffdb_catalog::compute_index_layout_epoch_v1(
        bundle.bundle().schema(),
        entity_schema,
        index_schema,
    )
    .expect("layout epoch");
    let index_entry = StoredIndexEntryV2::new(
        index_key,
        DurableIndexSchemaBindingV1::new(
            bundle.lineage().clone(),
            entity_type_id,
            index_id,
            IndexLayoutEpoch::new(layout_epoch),
        ),
        CanonicalRecord::new(vec![]).expect("empty cover"),
        partition.clone(),
    )
    .expect("index entry");
    let index_mutations = vec![IndexEntryMutationV1::Put(index_entry)];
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
    let EncodedWriteSetUpperBoundResultV1::Fits(bound) = command_write_set_upper_bound_v1(
        &intent,
        &index_mutations,
        std::slice::from_ref(&epoch_advance),
    )
    .expect("upper bound") else {
        panic!("write set fits");
    };
    let write_plan = CommandWriteSetPlanV1::new(
        &intent,
        affected_targets,
        affected_current,
        index_mutations,
        vec![epoch_advance],
        bound,
    )
    .expect("write plan");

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
        vec![],
        declared_outcome.clone(),
        Default::default(),
        provenance_id,
        DurabilityMode::Sync,
    )
    .expect("outcome");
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
        vec![],
        declared_outcome.outcome_id(),
        vec![AffectedEntityV1::from_record(
            committed_mutation.post_image(),
        )],
        vec![],
        Default::default(),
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
        vec![],
        StoredReadDependenciesV1::from_live(snapshot.read_dependencies()).expect("deps"),
        CommittedEntityReferenceV2::from_live_mutation(&committed_mutation)
            .expect("entity ref")
            .into_iter()
            .collect(),
        vec![],
        declared_outcome,
        provenance_id,
        vec![],
        DurabilityMode::Sync,
    )
    .expect("commit");
    let records = AtomicCommandRecordSet::new(
        AssignedCommandSequence::from_assigned(sequence),
        vec![committed_mutation],
        write_plan.clone(),
        stored_outcome,
        provenance,
        commit,
    )
    .expect("records");
    let audit_principal = operator_principal();
    let started = ServiceAuditAppendIntentV1::new(
        request_id,
        Timestamp::new(1_700_000_011, 0).expect("started ts"),
        ServiceOperationV1::ExecuteCommand,
        ServiceAuditPhaseV1::Started,
        audit_principal.clone(),
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::None,
    )
    .expect("started audit");
    let terminal = ServiceAuditAppendIntentV1::new(
        request_id,
        Timestamp::new(1_700_000_012, 0).expect("terminal ts"),
        ServiceOperationV1::ExecuteCommand,
        ServiceAuditPhaseV1::Succeeded,
        audit_principal,
        ServiceIngressKindV1::Grpc,
        ServiceAuditTargetsV1::empty(),
        None,
        ServiceAuditLinkV1::Command {
            commit_sequence: sequence,
            provenance_id,
        },
    )
    .expect("terminal audit");
    let audit =
        CommandServiceAuditTransitionV1::started_and_terminal(started, terminal).expect("audit");
    PreparedItemCommand {
        intent,
        write_plan,
        records,
        audit,
        provenance_id,
        idempotency_key,
    }
}

// req: REC-005, REC-006, STO-031, REP-005
#[test]
fn fork_promotion_stamps_registry_completion_once_and_preserves_fail_closed_service_audit_and_entity_index_scrub()
 {
    let guard = TempDirGuard::new("adr0441-promotion-parallel");
    let db_path = guard.path("source.redb");
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa5, 1)).expect("db id");

    {
        let mut store = RedbStore::open_with_commit_profile(&db_path, RedbCommitProfile::Hardened)
            .expect("open uninitialized hardened store");
        assert_eq!(
            store.initialize_database(db_id).expect("initialize"),
            DatabaseInitializationResult::Installed(db_id)
        );
    }

    let mut ports = open_hardened_operational(&db_path, db_id);
    let compiled = compile_contract_source(INDEXED_ITEM_CONTRACT).expect("compile contract");
    let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
    let stored_bundle: StoredContractBundleV1 = bundle.to_stored().expect("stored bundle");
    ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle,
            RequestId::from_bytes(ordinal_uuid_bytes(0x45, 1)).expect("catalog req"),
            operator_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
            None,
        ))
        .expect("activate catalog");

    // Commit 300 indexed entities (> MAX_ROWS = 256) and prune 280 so AUDIT holds
    // 560+ materialized V3 compact ServiceAudit rows and phases 5 & 6 each span
    // multiple 256-row parallel pages.
    for ordinal in 1..=300_u64 {
        let prepared = prepare_indexed_item_command(&bundle, db_id, ordinal);
        commit_single_item(&ports, prepared);
    }

    let mut pruned = 0_u64;
    for _ in 0..4 {
        if let OnlineRetentionStep::Advanced { through, .. } = ports
            .online_retention_step(NonZeroU64::new(20).unwrap(), NonZeroU64::new(512).unwrap())
            .expect("online retention step")
        {
            pruned = through;
            if pruned == 280 {
                break;
            }
        }
    }
    assert_eq!(pruned, 280, "expected retention to prune 1..=280");

    // Materialize a follower from this pruned store before closing primary ports.
    let hold_id = ReplicationSourceHoldIdV1::new([0x74; 16]).expect("hold id");
    let held = ports
        .prepare_replication_bootstrap_v3(&guard.path("source-transfer"), hold_id)
        .expect("prepare replication bootstrap");
    let mut stage = RedbBootstrapStage::create(&guard.path("receiver-transfer"), held.manifest())
        .expect("create receiver stage");
    for ordinal in 1..=held.manifest().page_count() {
        stage
            .append(
                &held
                    .read_page(ordinal)
                    .expect("read page")
                    .encode()
                    .expect("encode page"),
            )
            .expect("append page");
    }
    let transfer = stage
        .into_materialization_input()
        .expect("materialization input");
    let history = transfer.manifest().fence().history();
    let follower_dir = guard.path("follower-candidate");
    let mut materializer =
        RedbBootstrapMaterializer::create(&follower_dir, transfer).expect("create materializer");
    while materializer.copy_next_page().expect("copy page").is_some() {}
    drop(
        materializer
            .finish(
                StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5b; 10]).expect("inst"),
            )
            .expect("finish materialize")
            .validate(startup_inputs())
            .expect("validate follower"),
    );
    drop(held);
    drop(ports);

    // 1. Offline scrub passes across parallel phases 5, 6, 8, 11, 21, 22, and
    //    begin_structural_evidence skips V3 compact ServiceAudit rows in
    //    build_publication_audit_cache (decoding << 560 rows).
    RedbOfflineIntegrityScrub::from_inputs(&db_path, startup_inputs())
        .run()
        .expect("valid 300-row indexed pruned store must pass offline scrub");
    let follower_db = follower_dir.join("follower.redb");
    {
        let follower_copy = guard.path("follower-audit-skip.redb");
        copy_database_bundle(&follower_db, &follower_copy);
        let store = RedbFollowerStore::open(&follower_copy).expect("open follower copy");
        let session = store
            .begin_structural_evidence_cancellable(
                startup_inputs(),
                Arc::new(AtomicBool::new(false)),
            )
            .expect("begin follower structural evidence");
        assert!(
            session.reactive_publication_audit_decodes() < 20,
            "build_publication_audit_cache must fast-skip V3 compact ServiceAudit rows (decoded {})",
            session.reactive_publication_audit_decodes()
        );
    }

    // 2. Corrupting a materialized V3 compact ServiceAudit payload while preserving
    //    its 8-byte V3 compact header must STILL fail closed in phase 21.
    let corrupt_v3_service = guard.path("corrupt-v3-service.redb");
    copy_database_bundle(&db_path, &corrupt_v3_service);
    {
        const SERVICE_COMPACT_PREFIX: [u8; 7] = [b'R', b'D', b'B', b'2', 2, 22, 0];
        let db = redb::Database::open(&corrupt_v3_service).expect("open copy");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut tbl = write_tx.open_table(AUDIT_TABLE).expect("open audit");
            let (victim_key, mut victim_val) = {
                let mut found = None;
                for entry in tbl.iter().expect("iter audit") {
                    let (k, v) = entry.expect("entry");
                    if v.value().len() >= 8
                        && v.value().starts_with(&SERVICE_COMPACT_PREFIX)
                        && matches!(v.value()[7], 2..=5)
                    {
                        found = Some((k.value().to_vec(), v.value().to_vec()));
                        break;
                    }
                }
                found.expect("expected a materialized compact ServiceAudit row")
            };
            let last = victim_val.len() - 1;
            victim_val[last] ^= 0xff;
            tbl.insert(victim_key.as_slice(), victim_val.as_slice())
                .expect("corrupt service audit payload");
        }
        write_tx.commit().expect("commit service audit corrupt");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&corrupt_v3_service, startup_inputs())
        .run()
        .expect_err("corrupted V3 compact ServiceAudit row must fail closed in phase 21");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);

    // 3. Corrupting an ENTITIES row must fail closed in parallel phase 5.
    let corrupt_entity = guard.path("corrupt-entity.redb");
    copy_database_bundle(&db_path, &corrupt_entity);
    {
        let db = redb::Database::open(&corrupt_entity).expect("open copy");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut tbl = write_tx.open_table(ENTITIES_TABLE).expect("open entities");
            let victim_key = tbl
                .iter()
                .expect("iter entities")
                .nth(270)
                .expect("entity row on second parallel page")
                .expect("entry")
                .0
                .value()
                .to_vec();
            tbl.insert(victim_key.as_slice(), b"corrupt-entity-bytes".as_slice())
                .expect("corrupt entity");
        }
        write_tx.commit().expect("commit entity corrupt");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&corrupt_entity, startup_inputs())
        .run()
        .expect_err("corrupt ENTITIES row must fail closed in parallel phase 5");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);

    // 4. Corrupting a SECONDARY_INDEXES row must fail closed in parallel phase 6.
    let corrupt_index = guard.path("corrupt-index.redb");
    copy_database_bundle(&db_path, &corrupt_index);
    {
        let db = redb::Database::open(&corrupt_index).expect("open copy");
        let write_tx = db.begin_write().expect("begin write");
        {
            let mut tbl = write_tx
                .open_table(SECONDARY_INDEXES_TABLE)
                .expect("open secondary_indexes");
            let victim_key = tbl
                .iter()
                .expect("iter secondary_indexes")
                .nth(270)
                .expect("index row on second parallel page")
                .expect("entry")
                .0
                .value()
                .to_vec();
            tbl.insert(victim_key.as_slice(), b"corrupt-index-bytes".as_slice())
                .expect("corrupt index");
        }
        write_tx.commit().expect("commit index corrupt");
    }
    let err = RedbOfflineIntegrityScrub::from_inputs(&corrupt_index, startup_inputs())
        .run()
        .expect_err("corrupt SECONDARY_INDEXES row must fail closed in parallel phase 6");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);

    // 5. Fork promotion (new history_incarnation) validates once before retirement
    //    and stamps CompleteRegistryValidation immediately after PromotionRetirement,
    //    so the promoted store's startup session enters bounded dirty startup without
    //    a second complete validation walk.
    let lineage = history.lineage();
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        hold_id,
    )
    .expect("target");
    let observed = ChangelogHistoryPointV3::new(
        history.tail().sequence().checked_next().expect("next seq"),
        [9; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(
                history
                    .tail()
                    .frontier()
                    .administration()
                    .map_or(AdministrationSequence::first(), |s| {
                        s.checked_next().expect("next admin")
                    }),
            ),
        ),
    );
    let fence_admin_seq = observed
        .frontier()
        .administration()
        .expect("admin")
        .checked_next()
        .expect("fence admin seq");
    let fence = StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        lineage,
        fence_admin_seq,
        Timestamp::new(1_700_000_050, 0).expect("fence ts"),
        ReplicationFenceOperationId::from_unix_milliseconds_and_random(1234, [3; 10])
            .expect("fence op"),
        RequestId::from_unix_milliseconds_and_random(1234, [4; 10]).expect("fence req"),
        operator_principal(),
        None,
        target,
        history.anchor().sequence(),
        observed,
    )
    .expect("fence");
    let fenced = ChangelogHistoryPointV3::new(
        observed.sequence().checked_next().expect("fenced seq"),
        [5; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(fence.administration_sequence()),
        ),
    );
    let source_history = ChangelogHistoryStateV3::new_unstepped_for_test(
        lineage,
        history.anchor(),
        fenced,
        history.minimum_resume(),
    )
    .expect("source history");
    let promo_req = ReplicationPromotionRequestV1::new(
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [6; 10])
            .expect("promo op"),
        fence.operation_id(),
        target,
        fence.generation(),
    );
    let selection = ReplicationPromotionSelectionV1::new_at_next_epoch(
        promo_req,
        ReplicationFollowerStateV3::attached(
            StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5b; 10]).expect("inst"),
            lineage,
            history.tail(),
            None,
        )
        .expect("attached follower"),
        PrimaryFenceSourceEvidenceV1::new(fence, history.tail(), source_history)
            .expect("fence evidence"),
    )
    .expect("selection");
    assert_eq!(
        selection.published_lineage().history_incarnation(),
        lineage.history_incarnation() + 1,
        "test must exercise a Fork promotion that advances history_incarnation"
    );
    let mut owner = RedbMaintenanceStorage::open_for_promotion_recovery(
        &follower_db,
        guard.path("follower-backups"),
    )
    .expect("open promotion owner");
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        promo_req,
        RequestId::from_unix_milliseconds_and_random(1234, [7; 10]).expect("promo req id"),
        operator_principal(),
        None,
        Timestamp::new(1_700_000_051, 0).expect("attempt ts"),
    );
    owner
        .persist_promotion_receipt(&attempt)
        .expect("persist attempted");
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .expect("advance phase");
        owner
            .persist_promotion_receipt(&attempt)
            .expect("persist phase");
    }
    attempt
        .record_selection(selection)
        .expect("record selection");
    owner
        .persist_promotion_receipt(&attempt)
        .expect("persist selection");
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .expect("advance cutover pending");
    owner
        .persist_promotion_receipt(&attempt)
        .expect("persist cutover pending");
    let record = StoredPromotionAdministrationV1::new(
        attempt,
        Timestamp::new(1_700_000_052, 0).expect("record ts"),
        ServiceIngressKindV1::Grpc,
    )
    .expect("promotion record");
    owner
        .apply_promotion_cutover(&record)
        .expect("apply promotion cutover");
    let promoted_store = owner
        .reconcile_committed_promotion(
            &record,
            startup_inputs(),
            Arc::new(AtomicBool::new(false)),
            RedbCommitProfile::Hardened,
            Arc::new(NoopPublication),
        )
        .expect("reconcile committed promotion");
    let mut session = promoted_store
        .begin_structural_evidence(startup_inputs())
        .expect("begin promoted startup evidence");
    assert!(
        session.bounded_dirty_startup_path(),
        "promoted Fork primary must take bounded dirty startup without a second full validation walk"
    );
    let db_id_promoted = session.database_id();
    let open_session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).expect("limit");
    let mut cursor = StructuralEvidenceCursor::start(db_id_promoted, open_session_id);
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read bounded structural page")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "unexpected findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("validate promoted catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish promoted startup");
    let (_, _, _, dormant) = opened.into_parts();
    let promoted_ports = dormant
        .into_operational_after_catalog_validation()
        .expect("activate promoted primary ports");
    assert_eq!(
        AuthoritativeStateCatalogV3.digest(),
        record
            .attempt()
            .selection()
            .expect("selection")
            .published_lineage()
            .catalog_digest()
    );
    drop(promoted_ports);
}

fn build_fork_promotion_record(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    history: ChangelogHistoryStateV3,
    follower_instance: StoreInstanceId,
    owner: &mut RedbMaintenanceStorage,
) -> StoredPromotionAdministrationV1 {
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x74; 16]).expect("hold id"),
    )
    .expect("target");
    let observed = ChangelogHistoryPointV3::new(
        history.tail().sequence().checked_next().expect("next seq"),
        [9; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(
                history
                    .tail()
                    .frontier()
                    .administration()
                    .map_or(AdministrationSequence::first(), |s| {
                        s.checked_next().expect("next admin")
                    }),
            ),
        ),
    );
    let fence_admin_seq = observed
        .frontier()
        .administration()
        .expect("admin")
        .checked_next()
        .expect("fence admin seq");
    let fence = StoredPrimaryFenceAdministrationV1::new_catalog_bound(
        lineage,
        fence_admin_seq,
        Timestamp::new(1_700_000_050, 0).expect("fence ts"),
        ReplicationFenceOperationId::from_unix_milliseconds_and_random(1234, [3; 10])
            .expect("fence op"),
        RequestId::from_unix_milliseconds_and_random(1234, [4; 10]).expect("fence req"),
        operator_principal(),
        None,
        target,
        history.anchor().sequence(),
        observed,
    )
    .expect("fence");
    let fenced = ChangelogHistoryPointV3::new(
        observed.sequence().checked_next().expect("fenced seq"),
        [5; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(fence.administration_sequence()),
        ),
    );
    let source_history = ChangelogHistoryStateV3::new_unstepped_for_test(
        lineage,
        history.anchor(),
        fenced,
        history.minimum_resume(),
    )
    .expect("source history");
    let promo_req = ReplicationPromotionRequestV1::new(
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [6; 10])
            .expect("promo op"),
        fence.operation_id(),
        target,
        fence.generation(),
    );
    let selection = ReplicationPromotionSelectionV1::new_at_next_epoch(
        promo_req,
        ReplicationFollowerStateV3::attached(follower_instance, lineage, history.tail(), None)
            .expect("attached follower"),
        PrimaryFenceSourceEvidenceV1::new(fence, history.tail(), source_history)
            .expect("fence evidence"),
    )
    .expect("selection");
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        promo_req,
        RequestId::from_unix_milliseconds_and_random(1234, [7; 10]).expect("promo req id"),
        operator_principal(),
        None,
        Timestamp::new(1_700_000_051, 0).expect("attempt ts"),
    );
    owner
        .persist_promotion_receipt(&attempt)
        .expect("persist attempted");
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .expect("advance phase");
        owner
            .persist_promotion_receipt(&attempt)
            .expect("persist phase");
    }
    attempt
        .record_selection(selection)
        .expect("record selection");
    owner
        .persist_promotion_receipt(&attempt)
        .expect("persist selection");
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .expect("advance cutover pending");
    owner
        .persist_promotion_receipt(&attempt)
        .expect("persist cutover pending");
    StoredPromotionAdministrationV1::new(
        attempt,
        Timestamp::new(1_700_000_052, 0).expect("record ts"),
        ServiceIngressKindV1::Grpc,
    )
    .expect("promotion record")
}

fn populate_certified_v3_primary(
    guard: &TempDirGuard,
    db_path: &std::path::Path,
    db_id: DatabaseId,
    item_count: u64,
) -> RedbOperationalPorts {
    {
        let mut store = RedbStore::open_with_commit_profile(db_path, RedbCommitProfile::Hardened)
            .expect("open uninitialized hardened store");
        assert_eq!(
            store.initialize_database(db_id).expect("initialize"),
            DatabaseInitializationResult::Installed(db_id)
        );
    }
    let mut ports = open_hardened_operational(db_path, db_id);
    let compiled = compile_contract_source(INDEXED_ITEM_CONTRACT).expect("compile contract");
    let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
    let stored_bundle: StoredContractBundleV1 = bundle.to_stored().expect("stored bundle");
    ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle,
            RequestId::from_bytes(ordinal_uuid_bytes(0x45, 1)).expect("catalog req"),
            operator_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
            None,
        ))
        .expect("activate catalog");
    for ordinal in 1..=item_count {
        let prepared = prepare_indexed_item_command(&bundle, db_id, ordinal);
        commit_single_item(&ports, prepared);
    }
    let _ = guard;
    ports
}

// req: REC-005, REC-006, STO-031, REP-005
#[test]
fn attached_v3_follower_reopen_and_fork_anchor_crossing_use_bounded_startup_and_preserve_bootstrap_scrub()
 {
    use redb::ReadableDatabase as _;
    let guard = TempDirGuard::new("adr-0442-follower-bounded");
    let source_path = guard.path("source.redb");
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa6, 1)).expect("db id");
    let source_ports = populate_certified_v3_primary(&guard, &source_path, db_id, 40);
    let transfer = source_ports
        .prepare_replication_bootstrap_v3(
            &guard.path("bootstrap-source"),
            ReplicationSourceHoldIdV1::new([0x74; 16]).expect("hold id"),
        )
        .expect("prepare bootstrap");
    let manifest = transfer.manifest();
    let history = manifest.fence().history();
    let lineage = history.lineage();
    assert_eq!(lineage.database_id(), db_id);

    let materialize_follower = |name: &str, inst_byte: u8| -> std::path::PathBuf {
        let mut stage = RedbBootstrapStage::create(&guard.path(&format!("{name}-stage")), manifest)
            .expect("create stage");
        for ordinal in 1..=manifest.page_count() {
            stage
                .append(
                    &transfer
                        .read_page(ordinal)
                        .expect("read page")
                        .encode()
                        .expect("encode page"),
                )
                .expect("append page");
        }
        let cand_dir = guard.path(&format!("{name}-cand"));
        let mut mat = RedbBootstrapMaterializer::create(
            &cand_dir,
            stage.into_materialization_input().expect("input"),
        )
        .expect("materializer");
        while mat.copy_next_page().expect("copy page").is_some() {}
        riffdb_storage_redb::reset_complete_history_validations_for_test();
        let validated = mat
            .finish(
                StoreInstanceId::from_unix_milliseconds_and_random(1, [inst_byte; 10])
                    .expect("instance"),
            )
            .expect("finish")
            .validate(startup_inputs())
            .expect("bootstrap scrub must pass");
        // ADR-0093 complete bootstrap scrub MUST still run before attachment.
        assert!(
            riffdb_storage_redb::complete_history_validations_for_test() >= 1,
            "bootstrap scrub must execute the complete ADR-0093 validation walk"
        );
        drop(validated);
        cand_dir.join("follower.redb")
    };

    let follower_a_path = materialize_follower("follower-a", 0x5a);
    let follower_b_path = materialize_follower("follower-b", 0x5b);
    drop(transfer);
    drop(source_ports);

    // 1. Reopen attached follower A: projection recovery + startup must both be bounded (0 complete history walks).
    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let follower_a = RedbFollowerStore::open(&follower_a_path).expect("open attached follower");
    let cancel = Arc::new(AtomicBool::new(false));
    let mut proj_session = follower_a
        .begin_projection_recovery(startup_inputs(), Arc::clone(&cancel))
        .expect("begin projection recovery");
    let (_proj_catalog, proj_end) = riffdb_catalog::validate_catalog_history(&mut proj_session)
        .expect("bounded projection catalog preflight")
        .into_parts();
    let follower_a = proj_session
        .finish_preflight(proj_end)
        .expect("finish projection preflight")
        .finish_rebuild()
        .expect("finish projection rebuild");
    let mut session = follower_a
        .begin_structural_evidence_cancellable(startup_inputs(), Arc::clone(&cancel))
        .expect("begin follower structural evidence");
    assert!(
        session.bounded_dirty_startup_path(),
        "already-attached certified V3 follower must use bounded dirty startup"
    );
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0,
        "attached follower reopen must not run a complete history walk"
    );
    let limit = EvidencePageLimit::new(64).expect("limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read bounded follower structural page")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "unexpected findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("validate follower bounded catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish follower bounded startup");
    let (_, _, _, dormant) = opened.into_parts();
    let applier = dormant
        .into_follower_after_catalog_validation()
        .expect("bounded follower startup must release follower applier");
    assert_eq!(
        applier.journal_tail_position().expect("tail"),
        history.tail()
    );
    applier.close().expect("close applier");

    // 2. Promote follower B (Fork) to obtain a real Fork anchor receipt, then cross follower A across it.
    let mut owner_b = RedbMaintenanceStorage::open_for_promotion_recovery(
        &follower_b_path,
        guard.path("follower-b-backups"),
    )
    .expect("open promotion owner b");
    let record_b = build_fork_promotion_record(
        lineage,
        history,
        StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5b; 10]).expect("inst b"),
        &mut owner_b,
    );
    owner_b
        .apply_promotion_cutover(&record_b)
        .expect("apply fork cutover on follower b");
    let fork_anchor_bytes = {
        let db = redb::Database::open(&follower_b_path).expect("open promoted b raw");
        let read = db.begin_read().expect("read b");
        let hist_table = read
            .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
                riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistory.table(),
            ))
            .expect("open history table");
        let (_, val) = hist_table
            .iter()
            .expect("iter history")
            .next_back()
            .expect("fork anchor row")
            .expect("anchor entry");
        val.value().to_vec()
    };

    // Capture META_RECORD_REGISTRY on follower A before fork crossing.
    let registry_before = {
        let db = redb::Database::open(&follower_a_path).expect("open follower a raw");
        let read = db.begin_read().expect("read a");
        let meta = read
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
            .expect("meta");
        meta.get("record_registry/v2")
            .expect("get registry")
            .expect("registry present")
            .value()
            .to_vec()
    };
    let mut owner_a = RedbMaintenanceStorage::open_for_promotion_recovery(
        &follower_a_path,
        guard.path("follower-a-backups"),
    )
    .expect("open maint owner a");
    let crossed_lineage = owner_a
        .advance_attached_follower_across_fork_anchor(&fork_anchor_bytes)
        .expect("cross fork anchor");
    assert_eq!(
        crossed_lineage.history_incarnation(),
        lineage.history_incarnation() + 1
    );
    drop(owner_a);

    // META_RECORD_REGISTRY must NOT be mutated by fork crossing.
    let registry_after = {
        let db = redb::Database::open(&follower_a_path).expect("open follower a raw");
        let read = db.begin_read().expect("read a");
        let meta = read
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
            .expect("meta");
        meta.get("record_registry/v2")
            .expect("get registry")
            .expect("registry present")
            .value()
            .to_vec()
    };
    assert_eq!(
        registry_before, registry_after,
        "fork-anchor crossing must not mutate META_RECORD_REGISTRY before tailing the primary's frame"
    );

    // Reopen fork-crossed follower A at history.tail == history.anchor: must STILL use bounded startup!
    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let follower_a = RedbFollowerStore::open(&follower_a_path).expect("reopen crossed follower");
    let mut session = follower_a
        .begin_structural_evidence_cancellable(startup_inputs(), Arc::clone(&cancel))
        .expect("begin crossed follower evidence");
    assert!(
        session.bounded_dirty_startup_path(),
        "fork-crossed attached follower at anchor must take bounded dirty startup via predecessor registry witness"
    );
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0
    );
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read crossed follower structural page")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty());
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("validate crossed follower catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish crossed follower startup");
    let (_, _, _, dormant) = opened.into_parts();
    let applier = dormant
        .into_follower_after_catalog_validation()
        .expect("release crossed follower applier");
    applier.close().expect("close crossed applier");

    // 3. Corrupt a bounded root on follower A and verify reopen fails closed.
    {
        let db = redb::Database::open(&follower_a_path).expect("open follower a for corruption");
        let write = db.begin_write().expect("begin write");
        {
            let mut meta = write
                .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
                .expect("meta");
            meta.insert("history_incarnation/v1", b"corrupt-incarnation".as_slice())
                .expect("corrupt bounded root");
        }
        write.commit().expect("commit corruption");
    }
    let corrupted_follower = RedbFollowerStore::open(&follower_a_path);
    let failed = match corrupted_follower {
        Err(_) => true,
        Ok(store) => store
            .begin_structural_evidence_cancellable(startup_inputs(), Arc::clone(&cancel))
            .is_err(),
    };
    assert!(
        failed,
        "corrupted bounded root on an attached follower must fail closed"
    );
}

// req: REC-005, REC-006, STO-031, REP-005, PRT-002
#[test]
fn certified_v3_promotion_uses_bounded_validation_with_registry_only_stamp_and_background_scrub() {
    use redb::ReadableDatabase as _;
    let guard = TempDirGuard::new("adr-0442-promotion-bounded");
    let source_path = guard.path("source.redb");
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa7, 1)).expect("db id");
    let source_ports = populate_certified_v3_primary(&guard, &source_path, db_id, 40);
    let transfer = source_ports
        .prepare_replication_bootstrap_v3(
            &guard.path("bootstrap-source"),
            ReplicationSourceHoldIdV1::new([0x74; 16]).expect("hold id"),
        )
        .expect("prepare bootstrap");
    let manifest = transfer.manifest();
    let history = manifest.fence().history();
    let lineage = history.lineage();
    assert_eq!(lineage.database_id(), db_id);

    let materialize = |name: &str, inst_byte: u8| -> std::path::PathBuf {
        let mut stage = RedbBootstrapStage::create(&guard.path(&format!("{name}-stage")), manifest)
            .expect("create stage");
        for ordinal in 1..=manifest.page_count() {
            stage
                .append(
                    &transfer
                        .read_page(ordinal)
                        .expect("read page")
                        .encode()
                        .expect("encode page"),
                )
                .expect("append page");
        }
        let cand_dir = guard.path(&format!("{name}-cand"));
        let mut mat = RedbBootstrapMaterializer::create(
            &cand_dir,
            stage.into_materialization_input().expect("input"),
        )
        .expect("materializer");
        while mat.copy_next_page().expect("copy page").is_some() {}
        let validated = mat
            .finish(
                StoreInstanceId::from_unix_milliseconds_and_random(1, [inst_byte; 10])
                    .expect("instance"),
            )
            .expect("finish")
            .validate(startup_inputs())
            .expect("validate bootstrap");
        drop(validated);
        cand_dir.join("follower.redb")
    };

    let certified_path = materialize("certified", 0x5c);
    let uncertified_path = materialize("uncertified", 0x5d);
    drop(transfer);
    drop(source_ports);

    // 1. Certified Fork promotion: bounded validation (0 complete history walks),
    // registry-only completion stamp (NO validated-prefix checkpoint fabricated for incarnation 2),
    // bounded dirty primary startup, and working background scrub.
    let mut owner = RedbMaintenanceStorage::open_for_promotion_recovery(
        &certified_path,
        guard.path("certified-backups"),
    )
    .expect("open certified owner");
    let record = build_fork_promotion_record(
        lineage,
        history,
        StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5c; 10]).expect("inst c"),
        &mut owner,
    );
    owner
        .apply_promotion_cutover(&record)
        .expect("apply certified cutover");
    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let promoted_store = owner
        .reconcile_committed_promotion(
            &record,
            startup_inputs(),
            Arc::new(AtomicBool::new(false)),
            RedbCommitProfile::Hardened,
            Arc::new(NoopPublication),
        )
        .expect("reconcile certified promotion");
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0,
        "certified live V3 promotion must use bounded promotion validation with 0 complete history walks"
    );

    let mut session = promoted_store
        .begin_structural_evidence(startup_inputs())
        .expect("begin promoted startup");
    assert!(
        session.bounded_dirty_startup_path(),
        "promoted Fork primary must take bounded dirty startup after registry-only stamp"
    );
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0
    );
    let limit = EvidencePageLimit::new(64).expect("limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read promoted structural page")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty());
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical_end) = session
        .validate_startup_catalog_history()
        .expect("validate promoted catalog")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish promoted startup");
    let (_, _, _, dormant) = opened.into_parts();
    let promoted_ports = dormant
        .into_operational_after_catalog_validation()
        .expect("activate promoted primary");
    // Background / online integrity scrub must run and pass cleanly on the promoted primary.
    promoted_ports
        .shared_ports()
        .run_online_integrity_scrub(startup_inputs())
        .expect("online integrity scrub must succeed on clean promoted primary");
    drop(promoted_ports);

    // Verify META_RECORD_REGISTRY is completed for incarnation 2 and NO prefix checkpoint was fabricated for incarnation 2.
    {
        let db = redb::Database::open(&certified_path).expect("open certified raw");
        let read = db.begin_read().expect("read certified");
        let meta = read
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
            .expect("meta");
        let reg_bytes = meta
            .get("record_registry/v2")
            .expect("get registry")
            .expect("registry present");
        let reg =
            riffdb_storage_api::decode_record_registry(reg_bytes.value()).expect("decode registry");
        let new_incarnation = lineage.history_incarnation() + 1;
        assert!(
            reg.value().completed_for(
                db_id,
                new_incarnation,
                riffdb_storage_api::current_record_registry_digest(),
            ),
            "Fork promotion must carry forward registry completion for the new incarnation"
        );
        if let Some(cp_bytes) = meta
            .get("validated_prefix_checkpoint/v1")
            .expect("get checkpoint")
        {
            let cp = riffdb_storage_api::decode_validated_prefix_checkpoint_v2(cp_bytes.value())
                .expect("decode checkpoint");
            assert_ne!(
                cp.value().base().history_incarnation(),
                new_incarnation,
                "bounded promotion must never fabricate a validated-prefix checkpoint for the new incarnation without a full walk"
            );
        }
    }

    // 2. Uncertified store fallback: replace META_RECORD_REGISTRY with an uncompleted
    // current-digest record AND plant non-root ENTITIES corruption. Reconcile MUST fall back
    // to complete OfflineIntegrityScrub and refuse synchronously.
    {
        let db = redb::Database::open(&uncertified_path).expect("open uncertified raw");
        let write = db.begin_write().expect("begin write");
        {
            let mut meta = write
                .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
                .expect("meta");
            let uncertified = riffdb_storage_api::encode_record_registry_v3(
                riffdb_storage_api::StoredRecordRegistry::pending(
                    riffdb_storage_api::current_record_registry_digest(),
                ),
            )
            .expect("encode uncertified registry");
            meta.insert("record_registry/v2", uncertified.as_bytes())
                .expect("write uncertified registry");
            let mut entities = write
                .open_table(redb::TableDefinition::<&[u8], &[u8]>::new("entities"))
                .expect("entities");
            entities
                .insert(
                    b"malformed-uncertified-entity".as_slice(),
                    b"malformed-value".as_slice(),
                )
                .expect("plant corruption");
        }
        write.commit().expect("commit uncertified corruption");
    }
    let mut owner_u = RedbMaintenanceStorage::open_for_promotion_recovery(
        &uncertified_path,
        guard.path("uncertified-backups"),
    )
    .expect("open uncertified owner");
    let record_u = build_fork_promotion_record(
        lineage,
        history,
        StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5d; 10]).expect("inst d"),
        &mut owner_u,
    );
    owner_u
        .apply_promotion_cutover(&record_u)
        .expect("apply uncertified cutover");
    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let res = owner_u.reconcile_committed_promotion(
        &record_u,
        startup_inputs(),
        Arc::new(AtomicBool::new(false)),
        RedbCommitProfile::Hardened,
        Arc::new(NoopPublication),
    );
    assert!(
        res.is_err(),
        "uncertified store must fall back to complete OfflineIntegrityScrub and refuse non-root corruption synchronously"
    );
    assert!(
        riffdb_storage_redb::complete_history_validations_for_test() >= 1,
        "uncertified promotion must invoke the complete history validation walk"
    );
}
