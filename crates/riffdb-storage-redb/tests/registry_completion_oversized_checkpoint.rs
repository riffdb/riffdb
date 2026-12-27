#![forbid(unsafe_code)]
// req: REC-005, REC-006, STO-030, REP-005

//! Public-boundary RED-then-GREEN proof for `ADR-0438` (`OBL-0438-1`):
//! completing `StoredRecordRegistryV3::Completed` after a full startup
//! validation pass on a new `history_incarnation` must not fail with
//! `StorageErrorKind::LimitExceeded` when the optional
//! `ValidatedPrefixEntityHeads` delta exceeds `MAX_CHANGELOG_FRAME_BYTES`.

use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_catalog::ValidatedContractBundle;
use riffdb_contract_compiler::compile_contract_source;
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AffectedEntityV1, AffectedEpochCurrentState, AffectedIndexEpochTargets,
    ApplicationCommandTransactionPort, AssignedCommandSequence, AtomicCommandRecordSet,
    AuditPrincipalV1, CandidateAdmissionResult, CandidateCapacityResult, CandidateStartResult,
    CatalogActivationIntentV1, CatalogActivationResult, CatalogAdministrationRepository,
    CommandCandidateAdmission, CommandCandidateAffectedEpochRead, CommandCandidateAwaitingCapacity,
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
    StartupValidationInputs, StoredContractBundleV1, StoredEntityRecordV1, StoredOutcomeV1,
    StoredPendingAdmissionV1, StoredProvenanceRecordV1, StoredReadDependenciesV1,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, command_write_set_upper_bound_v1,
};
use riffdb_storage_redb::{
    RedbOfflineIntegrityScrub, RedbOperationalPorts, RedbStore, stamp_history_incarnation,
};
use riffdb_types::{
    ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash, CanonicalRecord,
    CanonicalValue, CapabilityId, CommitSequence, DatabaseId, DigestKeyId, EntityKeyBuilder,
    EntityTypeId, EntityVersion, Environment, FieldId, LogicalTime, OutcomeId, PartitionKeyBuilder,
    ProvenanceId, RequestId, ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetsV1,
    ServiceIngressKindV1, ServiceOperationV1, StoreInstanceId, TenantId, TenantScope, Timestamp,
    hash_partition_key,
};

static NEXT_TEST_ROOT: AtomicU64 = AtomicU64::new(1);

const LARGE_KEY_CONTRACT: &str = r#"
contract OversizedPrefixCheckpoint version 1 {
  entity Blob {
    key (id: string<3780>)
    field seq: u64
  }

  aggregate Blobs {
    root Blob
    partition_by id
    conflict_key (id)
  }

  command PutBlob {
    input idempotency_key: string<128>
    input id: string<3780>
    input seq: u64

    idempotency_key idempotency_key
    create Blob(id) as blob
      else BlobAlreadyExists { id: id }

    set blob.seq = seq
    return BlobSaved { seq: seq }
  }
}
"#;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let ordinal = NEXT_TEST_ROOT.fetch_add(1, Ordering::Relaxed);
        let dir = riffdb_bench_root::test_data_root(
            "storage-redb-registry-completion",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-adr0438-{label}-{}-{ordinal}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        Self(dir)
    }

    fn db_path(&self) -> PathBuf {
        self.0.join("store.redb")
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
    // Version 7 + RFC 4122 variant bits.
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

fn open_operational(path: &Path, expected_db: DatabaseId) -> (RedbOperationalPorts, bool) {
    let store = RedbStore::open(path).expect("open RedbStore");
    let mut session = store
        .begin_structural_evidence(startup_inputs())
        .expect("begin structural evidence");
    let bounded_dirty = session.bounded_dirty_startup_path();
    let db_id = session.database_id();
    assert_eq!(db_id, expected_db);
    let open_session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(256).expect("page limit");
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
    let ports = dormant
        .into_operational_after_catalog_validation()
        .expect("activate operational ports");
    (ports, bounded_dirty)
}

struct PreparedBlobCommand {
    intent: CommitIntent,
    write_plan: CommandWriteSetPlanV1,
    records: AtomicCommandRecordSet,
    audit: CommandServiceAuditTransitionV1,
}

fn prepare_blob_command(
    bundle: &ValidatedContractBundle,
    db_id: DatabaseId,
    ordinal: u64,
    padding: &str,
) -> PreparedBlobCommand {
    let command = bundle.bundle().commands().first().expect("PutBlob command");
    let plan = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    );
    let sequence = CommitSequence::new(ordinal).expect("commit sequence");
    let entity_type_id = EntityTypeId::new(1).expect("Blob entity id");
    let blob_id = format!("{ordinal:016x}-{padding}");
    let mut key_builder = EntityKeyBuilder::new(entity_type_id);
    key_builder.push_str(&blob_id).expect("push string key");
    let entity_key = key_builder.finish().expect("entity key");
    let target = EntityTarget::new(entity_type_id, entity_key).expect("entity target");

    let fields = CanonicalRecord::new(vec![
        (
            FieldId::new(1).expect("id"),
            CanonicalValue::string(blob_id.clone()).expect("id string"),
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
    let mut idem_bytes = [0x50_u8; 32];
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
    let request_id = RequestId::from_bytes(ordinal_uuid_bytes(0x60, ordinal)).expect("req id");
    let provenance_id =
        ProvenanceId::from_bytes(ordinal_uuid_bytes(0x70, ordinal)).expect("prov id");
    let logical_time = LogicalTime::new(Timestamp::new(1_700_000_010, 0).expect("logical ts"));
    let mut partition_builder =
        PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("Blobs aggregate"));
    partition_builder
        .push_str(&blob_id)
        .expect("partition string");
    let partition = partition_builder.finish().expect("partition key");
    let pending = StoredPendingAdmissionV1::new(
        identity.clone(),
        CanonicalInputHash::from_bytes([0x42; 32]),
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
        DurabilityMode::Group,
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
        DurabilityMode::Group,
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

    PreparedBlobCommand {
        intent,
        write_plan,
        records,
        audit,
    }
}

fn commit_blob_batch(
    ports: &RedbOperationalPorts,
    bundle: &ValidatedContractBundle,
    db_id: DatabaseId,
    ordinals: std::ops::RangeInclusive<u64>,
    padding: &str,
) {
    let mut iter = ordinals.into_iter();
    let first_ordinal = iter.next().expect("nonempty batch");
    let first = prepare_blob_command(bundle, db_id, first_ordinal, padding);
    let empty_targets = AffectedIndexEpochTargets::new(vec![]).expect("empty targets");
    let mut audits = vec![first.audit];

    let candidate = ports
        .begin_empty_batch()
        .expect("begin empty batch")
        .begin_candidate(Box::new(first.intent))
        .expect("begin first candidate");
    let CandidateAdmissionResult::Proceed(candidate) =
        candidate.recheck_admission().expect("recheck first")
    else {
        panic!("expected vacant admission");
    };
    let (candidate, _) = candidate
        .read_transaction_current()
        .expect("read first current");
    let candidate = candidate
        .plan_validated(empty_targets.clone())
        .read_affected_epoch_current()
        .expect("read first epoch");
    let CandidateCapacityResult::Reserved(candidate) = candidate
        .reserve_capacity(first.write_plan)
        .expect("reserve first")
    else {
        panic!("expected reserved capacity");
    };
    let mut batch = candidate
        .assign_sequence()
        .expect("assign first sequence")
        .stage(first.records)
        .expect("stage first");

    for ordinal in iter {
        let next = prepare_blob_command(bundle, db_id, ordinal, padding);
        audits.push(next.audit);
        let CandidateStartResult::Started(candidate) = batch
            .begin_candidate(Box::new(next.intent))
            .expect("begin next candidate")
        else {
            panic!("batch command limit unexpectedly reached");
        };
        let CandidateAdmissionResult::Proceed(candidate) =
            candidate.recheck_admission().expect("recheck next")
        else {
            panic!("expected vacant admission");
        };
        let (candidate, _) = candidate
            .read_transaction_current()
            .expect("read next current");
        let candidate = candidate
            .plan_validated(empty_targets.clone())
            .read_affected_epoch_current()
            .expect("read next epoch");
        let CandidateCapacityResult::Reserved(candidate) = candidate
            .reserve_capacity(next.write_plan)
            .expect("reserve next")
        else {
            panic!("expected reserved capacity");
        };
        batch = candidate
            .assign_sequence()
            .expect("assign next sequence")
            .stage(next.records)
            .expect("stage next");
    }

    batch
        .commit_with_service_audit_transitions(DurabilityMode::Group, audits)
        .expect("commit blob batch");
}

#[test]
fn registry_completion_succeeds_when_prefix_head_delta_exceeds_frame_limit() {
    let guard = TempDirGuard::new("oversized-delta");
    let db_path = guard.db_path();
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa1, 1)).expect("db id");

    let mut store = RedbStore::open(&db_path).expect("open uninitialized store");
    assert_eq!(
        store.probe_database_identity().expect("probe"),
        DatabaseIdentityProbe::NeedsInitialization
    );
    assert_eq!(
        store.initialize_database(db_id).expect("initialize"),
        DatabaseInitializationResult::Installed(db_id)
    );
    drop(store);

    let (mut ports, bounded_initial) = open_operational(&db_path, db_id);
    assert!(!bounded_initial, "fresh store performs complete validation");

    let compiled = compile_contract_source(LARGE_KEY_CONTRACT).expect("compile contract");
    let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
    let stored_bundle: StoredContractBundleV1 = bundle.to_stored().expect("stored bundle");
    let activated = ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle.clone(),
            RequestId::from_bytes(ordinal_uuid_bytes(0x41, 1)).expect("catalog req"),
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

    // Each EntityChainHeadV1 row embeds its ~3,717-byte EntityKey in both key
    // and value (~7.5 KiB per ValidatedPrefixEntityHeads Put mutation). 4,800
    // net-new entities exceed MAX_CHANGELOG_FRAME_BYTES (32 MiB) by >2.4 MiB.
    const TOTAL_ENTITIES: u64 = 4_800;
    const BATCH_SIZE: u64 = 16;
    let padding = "k".repeat(3_680);
    let mut next_ordinal = 1_u64;
    while next_ordinal <= TOTAL_ENTITIES {
        let end = (next_ordinal + BATCH_SIZE - 1).min(TOTAL_ENTITIES);
        commit_blob_batch(&ports, &bundle, db_id, next_ordinal..=end, &padding);
        next_ordinal = end + 1;
    }
    drop(ports);

    // Advance history_incarnation (as Fork promotion / restore does), so the
    // next open must perform complete validation and publish
    // StoredRecordRegistryV3::Completed for incarnation 2.
    stamp_history_incarnation(
        &db_path,
        2,
        StoreInstanceId::from_bytes(ordinal_uuid_bytes(0xb2, 2)).expect("store instance id"),
    )
    .expect("stamp history incarnation 2");

    // Complete validation + finish must succeed via the ADR-0438 single-mutation
    // RecordRegistry completion fallback instead of failing with LimitExceeded.
    let (ports_inc2, bounded_inc2) = open_operational(&db_path, db_id);
    assert!(
        !bounded_inc2,
        "new incarnation requires complete startup validation before completing registry"
    );
    assert_eq!(
        ports_inc2.checkpoint_write_failures(),
        1,
        "oversized optional prefix checkpoint must be recorded in checkpoint_write_failures"
    );
    drop(ports_inc2);

    // Offline integrity scrub must accept the single-mutation RecordRegistry
    // receipt under ChangelogAttributionV3::ValidatedPrefixCheckpoint cleanly.
    RedbOfflineIntegrityScrub::from_inputs(&db_path, startup_inputs())
        .run()
        .expect("offline integrity scrub must pass after registry-only completion");

    // Subsequent reopen of incarnation 2 must qualify for ADR-0275 Decision 6
    // bounded-dirty startup even without a fresh prefix checkpoint.
    let (ports_reopen, bounded_reopen) = open_operational(&db_path, db_id);
    assert!(
        bounded_reopen,
        "reopen after ADR-0438 registry-only completion must admit bounded-dirty startup"
    );
    drop(ports_reopen);
}

#[test]
fn online_prefix_refresh_skips_oversized_checkpoint_without_retiring_source_admission() {
    let guard = TempDirGuard::new("oversized-online-refresh");
    let db_path = guard.db_path();
    let db_id = DatabaseId::from_bytes(ordinal_uuid_bytes(0xa2, 1)).expect("db id");

    let mut store = RedbStore::open(&db_path).expect("open uninitialized store");
    assert_eq!(
        store.initialize_database(db_id).expect("initialize"),
        DatabaseInitializationResult::Installed(db_id)
    );
    drop(store);

    let (mut ports, _) = open_operational(&db_path, db_id);
    let compiled = compile_contract_source(LARGE_KEY_CONTRACT).expect("compile contract");
    let bundle = ValidatedContractBundle::from_compiler_bundle(compiled).expect("validate bundle");
    let stored_bundle: StoredContractBundleV1 = bundle.to_stored().expect("stored bundle");
    ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle,
            RequestId::from_bytes(ordinal_uuid_bytes(0x42, 1)).expect("catalog req"),
            operator_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
            None,
        ))
        .expect("activate catalog");

    const TOTAL_ENTITIES: u64 = 4_800;
    const BATCH_SIZE: u64 = 16;
    let padding = "k".repeat(3_680);
    let mut next_ordinal = 1_u64;
    while next_ordinal <= TOTAL_ENTITIES {
        let end = (next_ordinal + BATCH_SIZE - 1).min(TOTAL_ENTITIES);
        commit_blob_batch(&ports, &bundle, db_id, next_ordinal..=end, &padding);
        next_ordinal = end + 1;
    }
    drop(ports);

    // Stamp incarnation 2 and reopen via ADR-0438 registry-only completion so
    // META_VALIDATED_PREFIX_CHECKPOINT is absent on the active primary.
    stamp_history_incarnation(
        &db_path,
        2,
        StoreInstanceId::from_bytes(ordinal_uuid_bytes(0xb3, 2)).expect("store instance id"),
    )
    .expect("stamp history incarnation 2");
    let (ports_inc2, bounded_inc2) = open_operational(&db_path, db_id);
    assert!(!bounded_inc2);
    assert_eq!(ports_inc2.checkpoint_write_failures(), 1);

    // Run online retention until it prunes at least one sequence, invalidating
    // the predecessor incarnation's optional META_VALIDATED_PREFIX_CHECKPOINT
    // exactly as on a promoted primary running online retention.
    let lane = ports_inc2.online_retention_lane();
    let mut pruned = false;
    for _ in 0..32 {
        match lane
            .step(
                NonZeroU64::new(8).expect("retain"),
                NonZeroU64::new(64).expect("max"),
            )
            .expect("online retention step")
        {
            riffdb_storage_redb::OnlineRetentionStep::Advanced { .. } => {
                pruned = true;
                break;
            }
            riffdb_storage_redb::OnlineRetentionStep::Held(_) => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    }
    assert!(
        pruned,
        "online retention must advance and invalidate the old prefix checkpoint"
    );
    drop(lane);
    // Close and reopen cleanly so the Standard-profile journal suffix from the
    // retention prune is materialized and drained while META_VALIDATED_PREFIX_CHECKPOINT
    // remains absent (bounded-dirty reopen after ADR-0438).
    drop(ports_inc2);
    let (ports_inc2, bounded_after_prune) = open_operational(&db_path, db_id);
    assert!(
        bounded_after_prune,
        "reopen after retention prune with completed registry must admit bounded-dirty startup"
    );
    let failures_before_refresh = ports_inc2.checkpoint_write_failures();
    let lane = ports_inc2.online_retention_lane();

    // Online retention calls `refresh_validated_prefix` when idle and
    // META_VALIDATED_PREFIX_CHECKPOINT is absent. An oversized optional
    // entity-head delta must be skipped non-fatally (not return LimitExceeded,
    // which would terminate the retention worker and retire source admission).
    let cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    lane.refresh_validated_prefix(startup_inputs(), std::sync::Arc::clone(&cancel))
        .expect("oversized optional prefix refresh must not fail with LimitExceeded");
    assert_eq!(
        ports_inc2.checkpoint_write_failures(),
        failures_before_refresh + 1,
        "first oversized online prefix refresh must record checkpoint_write_failures"
    );

    // A second idle refresh must short-circuit without re-running the scrub or
    // re-recording the failure on every idle tick.
    lane.refresh_validated_prefix(startup_inputs(), std::sync::Arc::clone(&cancel))
        .expect("memoized oversized online prefix refresh must short-circuit cleanly");
    assert_eq!(
        ports_inc2.checkpoint_write_failures(),
        failures_before_refresh + 1,
        "subsequent idle refresh must not re-run and re-fail once oversized is memoized"
    );

    // Source bootstrap custody must remain alive and able to prepare and verify
    // a new bootstrap transfer.
    let repo_dir = db_path
        .parent()
        .expect("parent")
        .join("bootstrap-source-repo");
    let repo = ports_inc2
        .bootstrap_repository(&repo_dir)
        .expect("open bootstrap repository");
    let hold_id = riffdb_storage_api::ReplicationSourceHoldIdV1::new([0x51; 16]).expect("hold id");
    let mut build = repo.begin(hold_id).expect("begin bootstrap");
    while !build.advance_batch(512).expect("advance bootstrap") {}
    let held = build.finish().expect("finish bootstrap");
    held.verify_private_identity()
        .expect("bootstrap custody must remain admitted after oversized prefix refresh");
    drop(held);
    drop(repo);
    drop(ports_inc2);
}
