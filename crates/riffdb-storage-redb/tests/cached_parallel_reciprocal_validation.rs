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
use std::sync::atomic::{AtomicU64, Ordering};

use redb::{ReadableTable, ReadableTableMetadata, TableDefinition};
use riffdb_catalog::ValidatedContractBundle;
use riffdb_contract_compiler::compile_contract_source;
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AffectedEntityV1, AffectedEpochCurrentState, AffectedIndexEpochTargets,
    ApplicationCommandTransactionPort, AssignedCommandSequence, AtomicCommandRecordSet,
    AuditPrincipalV1, CandidateAdmissionResult, CandidateCapacityResult, CatalogActivationIntentV1,
    CatalogActivationResult, CatalogAdministrationRepository, CommandCandidateAdmission,
    CommandCandidateAffectedEpochRead, CommandCandidateAwaitingCapacity,
    CommandCandidateAwaitingValidation, CommandCandidateCapacityReserved,
    CommandCandidateSequenceAssigned, CommandCandidateStateRead, CommandServiceAuditTransitionV1,
    CommandWriteSetPlanV1, CommitIntent, CommittedEntityMutationV1, CommittedEntityReferenceV2,
    DatabaseIdentityProbe, DatabaseIdentityProbePort, DatabaseInitializationResult,
    DeclaredOutcome, DurabilityMode, DurableKeySchemaBindingV1, EmptyCommandBatch,
    EncodedWriteSetUpperBoundResultV1, EntityMutation, EntityObservation, EntityPostImage,
    EntityTarget, EvaluationBudget, EvidencePageLimit, ExecutablePlanRef, ExpectedEntityState,
    IdempotencyIdentity, IdempotencyKeyDigest, IdempotencyLookupCandidatesV1, NonEmptyCommandBatch,
    PreEvaluationCommitContext, ReadSnapshot, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, ServiceAuditAppendIntentV1, SnapshotRequest,
    StartupValidationInputs, StorageErrorKind, StoredContractBundleV1, StoredEntityRecordV1,
    StoredOutcomeV1, StoredPendingAdmissionV1, StoredProvenanceRecordV1, StoredReadDependenciesV1,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, command_write_set_upper_bound_v1,
};
use riffdb_storage_redb::{
    OnlineRetentionStep, RedbCommitProfile, RedbOfflineIntegrityScrub, RedbOperationalPorts,
    RedbStore,
};
use riffdb_types::{
    ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash, CanonicalRecord,
    CanonicalValue, CapabilityId, CommitSequence, DatabaseId, DigestKeyId, EntityKeyBuilder,
    EntityTypeId, EntityVersion, Environment, FieldId, LogicalTime, OutcomeId, PartitionKeyBuilder,
    ProvenanceId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceIngressKindV1, ServiceOperationV1, TenantId, TenantScope, Timestamp, hash_partition_key,
};

static NEXT_TEST_ROOT: AtomicU64 = AtomicU64::new(1);

const PROVENANCE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("provenance");
const IDEMPOTENCY_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("idempotency");
const AUDIT_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("audit");
const AUDIT_BY_REQUEST_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("audit_by_request");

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
        let dir = std::env::temp_dir().join(format!(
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
    let empty_targets = AffectedIndexEpochTargets::new(vec![]).expect("empty targets");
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
        .plan_validated(empty_targets)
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
