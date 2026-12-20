#![forbid(unsafe_code)]
// req: MIG-007, MIG-020, MIG-021

//! Real-process `SIGKILL` crash/resume, zero-drain live `v1` Group-durability
//! concurrency, non-V3-consuming stage-local `StoredContractMigrationJournalV2`,
//! schema-driven $O(\text{entity\_indexes})$ index maintenance, and incremental
//! stage witness evidence for `ADR-0352` (`WP-938`).

use std::io::{BufRead, BufReader, Read, Write};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_catalog::{ValidatedContractBundle, ValidatedMigrationPlan, validate_catalog_history};
use riffdb_contract_compiler::{
    compile_contract_source, compile_contract_successor, compile_migration_source,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AffectedEntityV1, AffectedEpochCurrentState, AffectedIndexEpochTargets,
    ApplicationCommandTransactionPort, AssignedCommandSequence, AtomicCommandRecordSet,
    AuditPrincipalV1, AuthoritativePointReader, BackupBuildMetadataV1, CandidateAdmissionResult,
    CandidateCapacityResult, CatalogActivationIntentV1, CatalogActivationResult,
    CatalogAdministrationRepository, CatalogRepository, CommandCandidateAdmission,
    CommandCandidateAffectedEpochRead, CommandCandidateAwaitingCapacity,
    CommandCandidateAwaitingValidation, CommandCandidateCapacityReserved,
    CommandCandidateSequenceAssigned, CommandCandidateStateRead, CommandServiceAuditTransitionV1,
    CommandWriteSetPlanV1, CommitIntent, CommittedEntityMutationV1, CommittedEntityReferenceV2,
    ContractMigrationAdmissionV1, ContractMigrationArtifactFileV1, ContractMigrationArtifactsV1,
    ContractMigrationJournalStepV1, ContractMigrationOperationArtifactsV1,
    ContractMigrationReceiptFailureV1, ContractMigrationReceiptPhaseV1,
    ContractMigrationReceiptTransitionV1, ContractMigrationReceiptV1,
    CurrentIndexGenerationObservation, DatabaseIdentityProbe, DatabaseIdentityProbePort,
    DatabaseInitializationResult, DeclaredOutcome, DurabilityMode, DurableIndexSchemaBindingV1,
    DurableKeySchemaBindingV1, EmptyCommandBatch, EncodedWriteSetUpperBoundResultV1,
    EntityMutation, EntityObservation, EntityPostImage, EntityTarget, EvaluationBudget,
    EventIntent, EvidencePageLimit, ExecutablePlanRef, ExpectedEntityState, IdempotencyIdentity,
    IdempotencyKeyDigest, IdempotencyLookupCandidatesV1, IndexEntryMutationV1, IndexEpochAdvanceV1,
    IndexEpochPosition, IndexLayoutEpoch, MAX_MIGRATION_BATCH_MUTATIONS, MigrationBatch,
    MigrationCutover, MigrationRowEvidence, MigrationRowMutation, MigrationScanCursor,
    MigrationStagePort, NonEmptyCommandBatch, OnlineContractMigrationReceiptV1,
    OnlineMigrationPhaseV1, PartitionIndexTarget, PreEvaluationCommitContext, ReadSnapshot,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    ServiceAuditAppendIntentV1, SnapshotRequest, StartupValidationInputs, StorageErrorKind,
    StoredContractBundleV1, StoredDurableEventV1, StoredEntityRecordV1, StoredEventPolicyAnchorV1,
    StoredIndexEntryV2, StoredOutcomeV1, StoredPendingAdmissionV1, StoredProvenanceRecordV1,
    StoredReadDependenciesV1, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession, command_write_set_upper_bound_v1,
    derive_event_hash_v2,
};
use riffdb_storage_redb::{
    OnlineRetentionHold, OnlineRetentionStep, RedbCommitProfile, RedbContractMigrationStage,
    RedbMaintenanceFailpoint, RedbMaintenanceStorage, RedbMaintenanceTestController,
    RedbOnlineMigrationController, RedbOperationalPorts, RedbStore,
};
use riffdb_types::{
    ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, ApprovalId, CanonicalInputHash,
    CanonicalRecord, CanonicalValue, CapabilityId, CommitSequence, ContractMigrationInputHash,
    ContractMigrationOperationId, ContractMigrationValidationDigest, DatabaseId, DigestKeyId,
    EntityKeyBuilder, EntityTypeId, EntityVersion, Environment, EventId, EventTypeId, FieldId,
    IndexEntryKey, IndexEntryKeyBuilder, IndexId, LogicalTime, OutcomeId, PartitionKeyBuilder,
    ProvenanceId, RequestId, RowPolicyName, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1, TenantId, TenantScope,
    Timestamp, hash_contract_migration_input, hash_partition_key,
};
use sha2::{Digest, Sha256};

const CHILD_MODE_ENV: &str = "RIFFDB_ONLINE_MIGRATION_STAGE_CHILD_MODE";
const CHILD_ROOT_ENV: &str = "RIFFDB_ONLINE_MIGRATION_STAGE_CHILD_ROOT";
const CHILD_OP_SEED_ENV: &str = "RIFFDB_ONLINE_MIGRATION_STAGE_CHILD_OP_SEED";
const CHILD_READY_ADDR_ENV: &str = "RIFFDB_ONLINE_MIGRATION_STAGE_CHILD_READY_ADDR";

static NEXT_TEST_ROOT: AtomicU64 = AtomicU64::new(1);

const PARENT_CONTRACT: &str = r#"
contract OnlineStageEvolution version 1 {
  entity Row {
    key (id: u64)
    field value: i64
    index ByValue(value)
  }

  event RowSaved {
    partition_by (id)
    policy_anchor current Row(id: id)
    id: u64
    value: i64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  row policy RowAccess on Row {
    allow read when true
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value

    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }
}
"#;

const CANDIDATE_CONTRACT: &str = r#"
contract OnlineStageEvolution version 2 {
  entity Row {
    key (id: u64)
    field value: i64
    field doubled: i64
    invariant bounded_value: value < 1000
    index ByValue(value)
    index ByDoubled(doubled)
  }

  event RowSaved {
    partition_by (id)
    policy_anchor current Row(id: id)
    id: u64
    value: i64
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  row policy RowAccess on Row {
    allow read when true
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    set row.doubled = value + value

    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }
}
"#;

const MIGRATION_SOURCE: &str = r#"
migration OnlineStageEvolution from 1 to 2 {
  transform Row {
    set doubled = old.value + old.value
  }
}
"#;

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> Self {
        let ordinal = NEXT_TEST_ROOT.fetch_add(1, Ordering::Relaxed);
        let path = riffdb_bench_root::test_data_root(
            "online-migration-stage-recovery",
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        )
        .join(format!(
            "riffdb-online-stage-{label}-{}-{ordinal}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create test root");
        Self(path)
    }

    fn join(&self, child: &str) -> PathBuf {
        self.0.join(child)
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct CompiledMigrationFixtures {
    parent: ValidatedContractBundle,
    candidate_bytes: Vec<u8>,
    migration_bytes: Vec<u8>,
    plan: ValidatedMigrationPlan,
}

fn fixtures() -> &'static CompiledMigrationFixtures {
    static FIXTURES: OnceLock<CompiledMigrationFixtures> = OnceLock::new();
    FIXTURES.get_or_init(|| compile_fixtures(CANDIDATE_CONTRACT, MIGRATION_SOURCE))
}

/// The same migration with a changed row policy, which the migration must
/// acknowledge by name and which makes the successor a V27 bundle.
fn policy_fixtures() -> &'static CompiledMigrationFixtures {
    static FIXTURES: OnceLock<CompiledMigrationFixtures> = OnceLock::new();
    FIXTURES.get_or_init(|| {
        let candidate = CANDIDATE_CONTRACT.replacen(
            "    allow read when true\n",
            "    allow read when value == 1\n",
            1,
        );
        assert_ne!(candidate, CANDIDATE_CONTRACT);
        let migration = MIGRATION_SOURCE.replacen(
            "  transform Row {",
            "  acknowledge row_policy RowAccess\n  transform Row {",
            1,
        );
        assert_ne!(migration, MIGRATION_SOURCE);
        compile_fixtures(&candidate, &migration)
    })
}

fn compile_fixtures(candidate: &str, migration: &str) -> CompiledMigrationFixtures {
    {
        let parent_raw = compile_contract_source(PARENT_CONTRACT).expect("compile parent v1");
        let candidate_raw = compile_contract_successor(candidate, &parent_raw).expect("compile v2");
        let migration_raw = compile_migration_source(migration, &parent_raw, &candidate_raw)
            .expect("compile migration");
        let candidate_bytes = candidate_raw.canonical_bytes().to_vec();
        let parent =
            ValidatedContractBundle::from_compiler_bundle(parent_raw).expect("validate v1");
        let candidate =
            ValidatedContractBundle::from_compiler_bundle(candidate_raw).expect("validate v2");
        let plan = ValidatedMigrationPlan::from_artifacts(parent.clone(), candidate, migration_raw)
            .expect("validate migration plan");
        let migration_bytes = plan.canonical_migration_bundle().to_vec();
        CompiledMigrationFixtures {
            parent,
            candidate_bytes,
            migration_bytes,
            plan,
        }
    }
}

fn primary_database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(10, [0x11; 10]).expect("primary db id")
}

fn sibling_database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(11, [0x22; 10]).expect("sibling db id")
}

fn operation_id(seed: u8) -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(20, [seed; 10])
        .expect("operation id")
}

fn build_metadata() -> BackupBuildMetadataV1 {
    BackupBuildMetadataV1::new("0.2.5", "abc1234", "1.88.0", 1, vec![]).expect("build metadata")
}

fn operator_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("online-migration-operator").expect("actor"),
        ActorKind::Human,
        CapabilityId::from_unix_milliseconds_and_random(30, [0x33; 10]).expect("capability"),
        NonZeroU64::MIN,
    )
}

fn ordinal_uuid_bytes(prefix: u8, ordinal: u64) -> [u8; 16] {
    let mut bytes = [prefix; 16];
    bytes[0..6].copy_from_slice(&ordinal.to_be_bytes()[2..8]);
    // Version 7 + RFC 4122 variant bits.
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    bytes
}

fn open_operational_standard(path: &Path, expected_db: DatabaseId) -> RedbOperationalPorts {
    let store = RedbStore::open(path).expect("open RedbStore with Standard (Group) profile");
    let digest_key = DigestKeyId::new(1).expect("digest key");
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("capability inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idempotency inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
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
    let (_catalog_outcome, historical_end) = validate_catalog_history(&mut session)
        .expect("validate catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural open");
    let (_, _, _, dormant) = opened.into_parts();
    let ports = dormant
        .into_operational_after_catalog_validation()
        .expect("activate operational ports");
    ports
        .wait_for_exact_locator_fixture_completion()
        .expect("complete locator generation");
    ports
}

fn initialize_and_activate_v1(path: &Path, db_id: DatabaseId) {
    let mut store = RedbStore::open(path).expect("open uninitialized store");
    assert_eq!(
        store.probe_database_identity().expect("probe"),
        DatabaseIdentityProbe::NeedsInitialization
    );
    assert_eq!(
        store.initialize_database(db_id).expect("initialize"),
        DatabaseInitializationResult::Installed(db_id)
    );
    drop(store);

    let mut ports = open_operational_standard(path, db_id);
    let stored_parent: StoredContractBundleV1 = fixtures().parent.to_stored().expect("stored v1");
    let result = ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_parent.clone(),
            RequestId::from_bytes(ordinal_uuid_bytes(0x41, 1)).expect("catalog req"),
            operator_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog ts"),
            None,
        ))
        .expect("activate v1 catalog");
    assert!(matches!(
        &result,
        CatalogActivationResult::Activated { active, .. }
            if *active == ActiveCatalogPointerV1::from_bundle(&stored_parent)
    ));
}

struct RowWriteSpec {
    commit_ordinal: u64,
    row_id: u64,
    value: i64,
    prior: Option<(StoredEntityRecordV1, IndexEntryKey, IndexEpochPosition)>,
}

fn commit_v1_row(
    ports: &RedbOperationalPorts,
    db_id: DatabaseId,
    spec: RowWriteSpec,
) -> (StoredEntityRecordV1, IndexEntryKey, IndexEpochPosition) {
    let bundle = &fixtures().parent;
    let command = bundle.bundle().commands().first().expect("SaveRow command");
    let plan = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    );
    let sequence = CommitSequence::new(spec.commit_ordinal).expect("commit sequence");
    let entity_type_id = EntityTypeId::new(1).expect("Row entity id");
    let mut key_builder = EntityKeyBuilder::new(entity_type_id);
    key_builder.push_u64(spec.row_id).expect("push key");
    let entity_key = key_builder.finish().expect("entity key");
    let target = EntityTarget::new(entity_type_id, entity_key.clone()).expect("entity target");

    let index_id = IndexId::new(1).expect("ByValue index id");
    let mut index_builder = IndexEntryKeyBuilder::new(index_id);
    index_builder.push_i64(spec.value).expect("push i64 index");
    let index_key = index_builder.finish(entity_key).expect("index key");

    let fields = CanonicalRecord::new(vec![
        (
            FieldId::new(1).expect("id"),
            CanonicalValue::U64(spec.row_id),
        ),
        (
            FieldId::new(2).expect("value"),
            CanonicalValue::I64(spec.value),
        ),
    ])
    .expect("fields");

    let prior_entity = spec.prior.as_ref().map(|(entity, _, _)| entity.clone());
    let prior_epoch = spec
        .prior
        .as_ref()
        .map_or(IndexEpochPosition::BeforeFirst, |(_, _, pos)| *pos);

    let tenant_scope = TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant"));
    let principal = ActorId::new("writer-a").expect("actor");
    let actor = AdmittedActorContext::new(
        principal.clone(),
        ActorKind::Human,
        tenant_scope.clone(),
        None,
    );
    let mut idem_bytes = [0x50_u8; 32];
    idem_bytes[0..8].copy_from_slice(&spec.commit_ordinal.to_be_bytes());
    let identity = IdempotencyIdentity::new(
        db_id,
        Environment::new("test").expect("env"),
        tenant_scope,
        principal,
        plan.contract_lineage().clone(),
        plan.command_id(),
        IdempotencyKeyDigest::from_hmac_bytes(DigestKeyId::new(1).expect("key"), idem_bytes),
    );
    let request_id =
        RequestId::from_bytes(ordinal_uuid_bytes(0x60, spec.commit_ordinal)).expect("req id");
    let provenance_id =
        ProvenanceId::from_bytes(ordinal_uuid_bytes(0x70, spec.commit_ordinal)).expect("prov id");
    let logical_time = LogicalTime::new(Timestamp::new(1_700_000_010, 0).expect("logical ts"));
    let mut partition_builder =
        PartitionKeyBuilder::new(AggregateTypeId::new(1).expect("Rows aggregate"));
    partition_builder
        .push_u64(spec.row_id)
        .expect("partition u64");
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
        vec![prior_entity.clone().map_or_else(
            || EntityObservation::Absent(target.clone()),
            EntityObservation::Present,
        )],
        vec![],
        vec![],
    )
    .expect("snapshot");
    let post_image = EntityPostImage::new(target.clone(), plan.contract_version(), fields.clone())
        .expect("post image");
    let event_type_id = EventTypeId::new(1).expect("RowSaved");
    let event_anchor = StoredEventPolicyAnchorV1::new(
        DurableKeySchemaBindingV1::from_plan(&plan),
        event_type_id,
        target.clone(),
        RowPolicyName::new("RowAccess").expect("policy"),
    );
    let payload = CanonicalRecord::new(vec![
        (
            FieldId::new(1).expect("id"),
            CanonicalValue::U64(spec.row_id),
        ),
        (
            FieldId::new(2).expect("value"),
            CanonicalValue::I64(spec.value),
        ),
    ])
    .expect("event payload");
    let event_intent =
        EventIntent::new_anchored(event_type_id, payload.clone(), event_anchor.clone())
            .expect("event intent");
    let outcome_payload = CanonicalRecord::new(vec![(
        FieldId::new(1).expect("id"),
        CanonicalValue::U64(spec.row_id),
    )])
    .expect("outcome payload");
    let declared_outcome =
        DeclaredOutcome::new(OutcomeId::new(1).expect("outcome"), outcome_payload)
            .expect("declared outcome");
    let entity_mutation = match &prior_entity {
        None => EntityMutation::Create(post_image),
        Some(existing) => EntityMutation::Replace {
            expected_version: existing.entity_version(),
            post_image,
        },
    };
    let evaluated = riffdb_storage_api::EvaluatedCommand::new(
        &snapshot,
        vec![entity_mutation],
        vec![event_intent],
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

    let next_version = prior_entity
        .as_ref()
        .map_or_else(EntityVersion::first, |existing| {
            existing.entity_version().checked_next().expect("next ver")
        });
    let stored_entity = StoredEntityRecordV1::new(
        target.clone(),
        next_version,
        plan.contract_version(),
        DurableKeySchemaBindingV1::from_plan(&plan),
        fields,
    )
    .expect("stored entity");
    let committed_mutation = CommittedEntityMutationV1::new(
        prior_entity
            .as_ref()
            .map_or(ExpectedEntityState::Absent, |existing| {
                ExpectedEntityState::Present(existing.entity_version())
            }),
        stored_entity.clone(),
    )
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
        index_key.clone(),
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
    let mut index_mutations = vec![IndexEntryMutationV1::Put(index_entry)];
    if let Some((_, old_index_key, _)) = &spec.prior
        && *old_index_key != index_key
    {
        index_mutations.push(IndexEntryMutationV1::Delete(old_index_key.clone()));
    }
    index_mutations.sort_by(|left, right| left.key().cmp(right.key()));

    let generation = PartitionIndexTarget::new(partition.clone(), index_id);
    let affected_targets =
        AffectedIndexEpochTargets::new(vec![generation.clone()]).expect("affected targets");
    let affected_current = AffectedEpochCurrentState::new(
        &affected_targets,
        vec![CurrentIndexGenerationObservation::new(
            generation.clone(),
            prior_epoch,
        )],
    )
    .expect("affected current");
    let epoch_advance = IndexEpochAdvanceV1::new(
        generation,
        DurableKeySchemaBindingV1::from_plan(&plan),
        prior_epoch,
    )
    .expect("epoch advance");
    let next_epoch = IndexEpochPosition::Value(epoch_advance.next());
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
        affected_targets.clone(),
        affected_current,
        index_mutations,
        vec![epoch_advance],
        bound,
    )
    .expect("write plan");

    let event_id = EventId::new(sequence, 0);
    let event = StoredDurableEventV1::new_anchored(
        event_id,
        event_type_id,
        payload.clone(),
        derive_event_hash_v2(event_id, event_type_id, &payload, &event_anchor).expect("event hash"),
        event_anchor,
    )
    .expect("event");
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
        vec![event_id],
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
        vec![event],
        declared_outcome,
        provenance_id,
        vec![event_id],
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
    let transition =
        CommandServiceAuditTransitionV1::started_and_terminal(started, terminal).expect("audit");

    let candidate = ports
        .begin_empty_batch()
        .expect("begin empty batch")
        .begin_candidate(Box::new(intent))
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
    let CandidateCapacityResult::Reserved(candidate) =
        candidate.reserve_capacity(write_plan).expect("reserve")
    else {
        panic!("expected reserved capacity");
    };
    candidate
        .assign_sequence()
        .expect("assign sequence")
        .stage(records)
        .expect("stage")
        .commit_with_service_audit_transitions(DurabilityMode::Group, vec![transition])
        .expect("commit with Group durability");

    (stored_entity, index_key, next_epoch)
}

fn build_online_receipt(
    db_id: DatabaseId,
    op_id: ContractMigrationOperationId,
) -> OnlineContractMigrationReceiptV1 {
    build_online_receipt_for(db_id, op_id, fixtures())
}

fn build_online_receipt_for(
    db_id: DatabaseId,
    op_id: ContractMigrationOperationId,
    f: &CompiledMigrationFixtures,
) -> OnlineContractMigrationReceiptV1 {
    let file = |bytes: &[u8]| {
        ContractMigrationArtifactFileV1::new(
            u64::try_from(bytes.len()).expect("len"),
            Sha256::digest(bytes).into(),
        )
        .expect("artifact file")
    };
    let mut input_material = Vec::with_capacity(112);
    input_material.extend_from_slice(db_id.as_bytes());
    input_material.extend_from_slice(f.plan.parent_bundle_hash().as_bytes());
    input_material.extend_from_slice(f.plan.candidate_bundle_hash().as_bytes());
    input_material.extend_from_slice(f.plan.migration_bundle_hash().as_bytes());
    let input_hash: ContractMigrationInputHash = hash_contract_migration_input(&input_material);
    OnlineContractMigrationReceiptV1::accept(
        db_id,
        op_id,
        input_hash,
        ContractMigrationArtifactsV1::new(
            f.plan.parent_bundle_hash(),
            f.plan.candidate_bundle_hash(),
            f.plan.migration_bundle_hash(),
        ),
        ContractMigrationOperationArtifactsV1::new(
            file(&f.candidate_bytes),
            file(&f.migration_bytes),
        ),
        ContractMigrationAdmissionV1::new(
            operator_principal(),
            Some(ApprovalId::new("online-mig-approval").expect("approval")),
            RequestId::from_bytes(ordinal_uuid_bytes(0x77, u64::from(op_id.as_bytes()[15])))
                .expect("request id"),
            Timestamp::new(1_700_000_100, 0).expect("accepted ts"),
            ServiceIngressKindV1::Grpc,
        ),
    )
}

/// Drives one bounded backfill page (up to 256 scan rows, <= 64 mutations per
/// batch) on `stage`, returning `Ok(true)` once `ReadyForCutover` is reached.
fn drive_one_backfill_step(
    plan: &ValidatedMigrationPlan,
    stage: &mut RedbContractMigrationStage,
) -> Result<(bool, ContractMigrationValidationDigest), String> {
    if stage
        .migration_journal_step(plan.migration_bundle_hash())
        .map_err(|err| format!("{err:?}"))?
        == Some(ContractMigrationJournalStepV1::ReadyForCutover)
    {
        let journal = stage
            .durable_online_journal()
            .map_err(|err| format!("{err:?}"))?
            .expect("journal");
        let proof = plan
            .validate_successor_stage(stage, journal.checked_rows())
            .map_err(|finding| finding.code().to_owned())?;
        return Ok((true, proof.validation_digest()));
    }

    let step = stage
        .migration_journal_step(plan.migration_bundle_hash())
        .map_err(|err| format!("{err:?}"))?;
    if step.is_none() || step == Some(ContractMigrationJournalStepV1::Transforming) {
        let resume = stage
            .migration_journal_state(plan.migration_bundle_hash())
            .map_err(|err| format!("{err:?}"))?;
        let cursor = resume
            .as_ref()
            .map_or_else(MigrationScanCursor::start, |state| {
                state.checked_through().clone()
            });
        let mut checked_rows = resume.as_ref().map_or(0, |state| state.checked_rows());
        let mut changed_rows = resume.as_ref().map_or(0, |state| state.changed_rows());
        let page = stage
            .scan_migration_rows(&cursor)
            .map_err(|err| format!("{err:?}"))?;
        if !page.rows().is_empty() {
            for chunk in page.rows().chunks(MAX_MIGRATION_BATCH_MUTATIONS) {
                let mut mutations = Vec::new();
                let mut chunk_changed = 0_u64;
                for row in chunk {
                    let prepared = plan
                        .prepare_row(row.clone())
                        .map_err(|finding| finding.code().to_owned())?;
                    if prepared.post_image().is_some() || prepared.is_retired() {
                        chunk_changed += 1;
                    }
                    if prepared.post_image().is_some()
                        || prepared.is_retired()
                        || !prepared.rebuilt_indexes().is_empty()
                        || !prepared.obsolete_indexes().is_empty()
                    {
                        let base_mutation = if prepared.is_retired() {
                            Ok(MigrationRowMutation::retire(
                                MigrationRowEvidence::from_source(row.clone()),
                            ))
                        } else {
                            MigrationRowMutation::new(
                                MigrationRowEvidence::from_source(row.clone()),
                                prepared.post_image().cloned(),
                                prepared.rebuilt_indexes().to_vec(),
                            )
                        };
                        let mutation = base_mutation
                            .and_then(|m| {
                                m.with_obsolete_indexes(prepared.obsolete_indexes().to_vec())
                            })
                            .map_err(|err| format!("{err:?}"))?;
                        mutations.push(mutation);
                    }
                }
                checked_rows += u64::try_from(chunk.len()).expect("len");
                changed_rows += chunk_changed;
                let through =
                    MigrationScanCursor::after(chunk.last().expect("chunk").target().clone());
                let batch = MigrationBatch::new(
                    plan.migration_bundle_hash(),
                    mutations,
                    through,
                    checked_rows,
                    changed_rows,
                )
                .map_err(|err| format!("{err:?}"))?;
                stage
                    .apply_migration_batch(batch)
                    .map_err(|err| format!("{err:?}"))?;
            }
            if page.next().is_some() {
                return Ok((
                    false,
                    ContractMigrationValidationDigest::from_bytes([0_u8; 32]),
                ));
            }
        } else if resume.is_none() {
            let empty = MigrationBatch::new(plan.migration_bundle_hash(), vec![], cursor, 0, 0)
                .map_err(|err| format!("{err:?}"))?;
            stage
                .apply_migration_batch(empty)
                .map_err(|err| format!("{err:?}"))?;
        }
        stage
            .checkpoint_migration_step(ContractMigrationJournalStepV1::RebuildingProjections, &[])
            .map_err(|err| format!("{err:?}"))?;
    }

    if stage
        .migration_journal_step(plan.migration_bundle_hash())
        .map_err(|err| format!("{err:?}"))?
        == Some(ContractMigrationJournalStepV1::RebuildingProjections)
    {
        stage
            .checkpoint_migration_step(ContractMigrationJournalStepV1::Validating, &[])
            .map_err(|err| format!("{err:?}"))?;
    }

    let journal = stage
        .durable_online_journal()
        .map_err(|err| format!("{err:?}"))?
        .expect("journal before validation");
    let proof = plan
        .validate_successor_stage(stage, journal.checked_rows())
        .map_err(|finding| finding.code().to_owned())?;
    stage
        .validate_migration_stage_structure()
        .map_err(|err| format!("{err:?}"))?;
    stage
        .checkpoint_migration_step(ContractMigrationJournalStepV1::ReadyForCutover, &[])
        .map_err(|err| format!("{err:?}"))?;
    Ok((true, proof.validation_digest()))
}

fn spawn_and_sigkill_at_ready(mode: &str, root: &Path, op_id: ContractMigrationOperationId) {
    let listener =
        std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind loopback ready listener");
    let ready_addr = listener.local_addr().expect("listener addr");
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = ready_tx.send(listener.accept());
    });

    let seed = op_id.as_bytes()[15];
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .arg("--exact")
        .arg("online_migration_stage_sigkill_child")
        .arg("--nocapture")
        .env(CHILD_MODE_ENV, mode)
        .env(CHILD_ROOT_ENV, root)
        .env(CHILD_OP_SEED_ENV, seed.to_string())
        .env(CHILD_READY_ADDR_ENV, ready_addr.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn child process");

    let mut ready_stream = match ready_rx.recv_timeout(std::time::Duration::from_secs(15)) {
        Ok(Ok((stream, _))) => stream,
        other => {
            let _ = child.kill();
            let mut stdout_buf = String::new();
            let mut stderr_buf = String::new();
            if let Some(mut out) = child.stdout.take() {
                let _ = out.read_to_string(&mut stdout_buf);
            }
            if let Some(mut err) = child.stderr.take() {
                let _ = err.read_to_string(&mut stderr_buf);
            }
            let status = child.wait().expect("wait failed child");
            panic!(
                "child in mode {mode} failed before READY_FOR_SIGKILL ({other:?}, status={status}, stdout={stdout_buf:?}, stderr={stderr_buf})"
            );
        }
    };
    ready_stream
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .expect("set read timeout");
    let mut line = String::new();
    let bytes = BufReader::new(&mut ready_stream)
        .read_line(&mut line)
        .expect("read child ready token");
    assert!(
        bytes > 0 && line.trim() == "READY_FOR_SIGKILL",
        "unexpected child ready token: {line:?}"
    );

    child.kill().expect("send SIGKILL to child");
    let status = child.wait().expect("reap SIGKILLed child");
    drop(ready_stream);
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(9), "child must die from SIGKILL (9)");
    }
}

#[test]
fn online_migration_stage_sigkill_child() {
    let Ok(mode) = std::env::var(CHILD_MODE_ENV) else {
        return;
    };
    let root = PathBuf::from(std::env::var(CHILD_ROOT_ENV).expect("child root"));
    let seed: u8 = std::env::var(CHILD_OP_SEED_ENV)
        .expect("child op seed")
        .parse()
        .expect("parse u8 seed");
    let ready_addr = std::env::var(CHILD_READY_ADDR_ENV).expect("child ready addr");
    let op_id = operation_id(seed);
    let database = root.join("database.redb");
    let backup_root = root.join("backups");

    let signal_ready_and_park = || {
        let mut stream =
            std::net::TcpStream::connect(&ready_addr).expect("connect parent ready listener");
        stream
            .write_all(b"READY_FOR_SIGKILL\n")
            .expect("write ready token");
        stream.flush().expect("flush ready token");
        let mut sink = [0_u8; 1];
        let _ = stream.read(&mut sink);
        std::process::exit(2);
    };

    match mode.as_str() {
        "mid_snapshotting" => {
            let ports = open_operational_standard(&database, primary_database_id());
            let shared = ports.shared_ports();
            let (maintenance, _) =
                RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
            let receipt = build_online_receipt(primary_database_id(), op_id);
            let f = fixtures();
            let _ = RedbOnlineMigrationController::accept_and_snapshot_with_pacing(
                &maintenance,
                &shared,
                &receipt,
                &f.candidate_bytes,
                &f.migration_bytes,
                &build_metadata(),
                4 * 1024,
                |_copied, _total| {
                    signal_ready_and_park();
                    Ok(())
                },
            );
        }
        "mid_backfill_after_two_batches" => {
            let ports = open_operational_standard(&database, primary_database_id());
            let shared = ports.shared_ports();
            let (maintenance, _) =
                RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
            let _ = RedbOnlineMigrationController::reconcile_after_reopen(
                &maintenance,
                &shared,
                &build_metadata(),
            )
            .expect("reconcile");
            let mut stage = RedbOnlineMigrationController::open_stage(
                &maintenance,
                op_id,
                RedbCommitProfile::Standard,
            )
            .expect("open stage");
            let plan = &fixtures().plan;
            let page = stage
                .scan_migration_rows(&MigrationScanCursor::start())
                .expect("scan first page");
            assert_eq!(page.rows().len(), 256);
            let mut checked = 0_u64;
            let mut changed = 0_u64;
            for chunk in page.rows().chunks(MAX_MIGRATION_BATCH_MUTATIONS).take(2) {
                let mut mutations = Vec::new();
                for row in chunk {
                    let prepared = plan.prepare_row(row.clone()).expect("prepare row");
                    let mutation = MigrationRowMutation::new(
                        MigrationRowEvidence::from_source(row.clone()),
                        prepared.post_image().cloned(),
                        prepared.rebuilt_indexes().to_vec(),
                    )
                    .and_then(|m| m.with_obsolete_indexes(prepared.obsolete_indexes().to_vec()))
                    .expect("mutation");
                    mutations.push(mutation);
                    changed += 1;
                }
                checked += u64::try_from(chunk.len()).expect("len");
                let cursor =
                    MigrationScanCursor::after(chunk.last().expect("last").target().clone());
                stage
                    .apply_migration_batch(
                        MigrationBatch::new(
                            plan.migration_bundle_hash(),
                            mutations,
                            cursor,
                            checked,
                            changed,
                        )
                        .expect("batch"),
                    )
                    .expect("apply batch");
            }
            let journal = stage
                .durable_online_journal()
                .expect("read journal")
                .expect("journal exists");
            assert_eq!(journal.batch_count(), 2);
            assert_eq!(journal.checked_rows(), 128);
            signal_ready_and_park();
        }
        "while_paused" => {
            let ports = open_operational_standard(&database, primary_database_id());
            let shared = ports.shared_ports();
            let (maintenance, _) =
                RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
            let _ = RedbOnlineMigrationController::reconcile_after_reopen(
                &maintenance,
                &shared,
                &build_metadata(),
            )
            .expect("reconcile");
            let paused =
                RedbOnlineMigrationController::pause(&maintenance, op_id).expect("pause online");
            assert_eq!(paused.current_phase(), OnlineMigrationPhaseV1::Paused);
            signal_ready_and_park();
        }
        "cutting_over_before_publish" => {
            let (maintenance, _) =
                RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
            let cutting_over = RedbOnlineMigrationController::transition_phase(
                &maintenance,
                op_id,
                OnlineMigrationPhaseV1::CuttingOver,
            )
            .expect("transition to CuttingOver");
            assert_eq!(
                cutting_over.current_phase(),
                OnlineMigrationPhaseV1::CuttingOver
            );
            signal_ready_and_park();
        }
        "cutting_over_after_publish" => {
            let (maintenance, _) =
                RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
            let mut stage = RedbOnlineMigrationController::open_stage(
                &maintenance,
                op_id,
                RedbCommitProfile::Standard,
            )
            .expect("open stage");
            let plan = &fixtures().plan;
            let (done, digest) = loop {
                let (done, digest) =
                    drive_one_backfill_step(plan, &mut stage).expect("drive backfill");
                if done {
                    break (done, digest);
                }
            };
            assert!(done);
            let _ = RedbOnlineMigrationController::transition_phase(
                &maintenance,
                op_id,
                OnlineMigrationPhaseV1::CuttingOver,
            )
            .expect("transition to CuttingOver");
            let candidate_stored = plan.candidate().to_stored().expect("candidate stored");
            let cutover = MigrationCutover::new(
                plan.parent_bundle_hash(),
                candidate_stored,
                plan.migration_bundle_hash(),
                vec![],
                plan.parent_lineage_hashes().to_vec(),
                digest,
            )
            .with_serving_floor_preservation(plan.preserves_serving_floor(), f_migration_bytes());
            stage.finalize_migration(cutover).expect("finalize stage");
            drop(stage);
            maintenance
                .publish_online_contract_migration_stage(op_id)
                .expect("publish stage over database.redb");
            signal_ready_and_park();
        }
        other => panic!("unknown child mode: {other}"),
    }
}

fn f_migration_bytes() -> Vec<u8> {
    fixtures().migration_bytes.clone()
}

#[test]
fn online_snapshotting_and_backfilling_run_without_drain_or_v3_sequence_consumption_and_pin_retention()
 {
    let root = TestRoot::new("zero-drain-v3-pin");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    let sibling_db = root.join("sibling.redb");
    let sibling_backups = root.join("sibling_backups");

    initialize_and_activate_v1(&database, primary_database_id());
    initialize_and_activate_v1(&sibling_db, sibling_database_id());

    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();
    let sibling_ports = open_operational_standard(&sibling_db, sibling_database_id());

    // Seed 300 rows on primary (> 256 scan page, 5 mutation batches) under Group durability.
    for row_id in 1..=300_u64 {
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: row_id,
                row_id,
                value: i64::try_from(row_id).expect("i64"),
                prior: None,
            },
        );
    }

    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
    let _ = RedbMaintenanceStorage::open(&sibling_db, &sibling_backups).expect("open sibling");

    let op_1 = operation_id(0x10);
    let initial_receipt = build_online_receipt(primary_database_id(), op_1);
    let f = fixtures();

    // Begin online Snapshotting -> Backfilling with 0ms live drain.
    let receipt = RedbOnlineMigrationController::accept_and_snapshot(
        &maintenance,
        &shared,
        &initial_receipt,
        &f.candidate_bytes,
        &f.migration_bytes,
        &build_metadata(),
    )
    .expect("accept and snapshot online migration");
    assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Backfilling);
    let anchor_point = receipt.anchor_v3_point().expect("pinned V3 anchor");
    assert!(
        shared
            .online_migration_source_hold_v3(&receipt.source_hold_id())
            .expect("read hold")
            .is_some(),
        "V3 source hold must be registered at anchor_seq"
    );

    // MIG-007: Concurrent second online or offline migration on the same database fails closed,
    // while sibling databases continue serving writes without interference.
    let op_2 = operation_id(0x11);
    let second_online = build_online_receipt(primary_database_id(), op_2);
    assert_eq!(
        maintenance
            .accept_online_contract_migration(
                &second_online,
                &f.candidate_bytes,
                &f.migration_bytes,
            )
            .expect_err("concurrent second online migration must fail closed")
            .kind(),
        StorageErrorKind::InvariantViolation
    );
    let offline_attempt = ContractMigrationReceiptV1::from_canonical_parts(
        primary_database_id(),
        operation_id(0x12),
        second_online.input_hash(),
        second_online.artifacts(),
        second_online.operation_artifacts(),
        second_online.admission().clone(),
        None,
        None,
        None,
        vec![ContractMigrationReceiptTransitionV1::phase(
            ContractMigrationReceiptPhaseV1::Accepted,
        )],
    )
    .expect("offline receipt");
    // Also verify sibling database accepts live commits concurrently with 0ms drain.
    commit_v1_row(
        &sibling_ports,
        sibling_database_id(),
        RowWriteSpec {
            commit_ordinal: 1,
            row_id: 1,
            value: 77,
            prior: None,
        },
    );
    let _ = offline_attempt;

    // Live v1 commits (301..=332) proceed uninterrupted while Backfilling is active!
    for ordinal in 301..=332_u64 {
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: ordinal,
                row_id: ordinal,
                value: i64::try_from(ordinal).expect("i64"),
                prior: None,
            },
        );
    }
    assert!(
        ports
            .read_entity(
                &EntityTarget::new(EntityTypeId::new(1).expect("entity"), {
                    let mut b = EntityKeyBuilder::new(EntityTypeId::new(1).expect("entity"));
                    b.push_u64(332).expect("key");
                    b.finish().expect("finish")
                })
                .expect("target")
            )
            .expect("live v1 point read during backfill")
            .is_some()
    );

    // Online retention must NOT prune anchor_seq (commit 300) while the V3 migration hold is active.
    let retention_step = ports
        .online_retention_step(
            NonZeroU64::new(8).expect("retain 8"),
            NonZeroU64::new(64).expect("budget"),
        )
        .expect("online retention step");
    if let OnlineRetentionStep::Advanced { through, .. } = retention_step {
        assert!(
            through < 300,
            "online retention must never prune past pinned anchor commit 300 (pruned through {through})"
        );
    } else {
        assert!(matches!(
            retention_step,
            OnlineRetentionStep::Held(
                OnlineRetentionHold::Fenced(_)
                    | OnlineRetentionHold::TargetReached
                    | OnlineRetentionHold::RowBoundary
                    | OnlineRetentionHold::CheckpointInFlight
                    | OnlineRetentionHold::AwaitingCheckpoint
            )
        ));
    }
    assert!(
        ports
            .read_commit(CommitSequence::new(300).expect("seq 300"))
            .expect("anchor commit 300 remains retained")
            .is_some()
    );

    // Open sibling stage and drive bounded backfill across all 300 snapshot rows.
    let mut stage =
        RedbOnlineMigrationController::open_stage(&maintenance, op_1, RedbCommitProfile::Standard)
            .expect("open online stage");
    assert!(stage.is_online());
    assert_eq!(
        stage
            .stage_v3_history()
            .expect("stage history")
            .expect("v3 history")
            .tail(),
        anchor_point,
        "stage starts at exact anchor_seq V3 history point"
    );

    let (done_first, _) =
        drive_one_backfill_step(&f.plan, &mut stage).expect("first 256-row scan page");
    assert!(!done_first, "300 rows require two 256-row scan pages");
    let (done_second, _) =
        drive_one_backfill_step(&f.plan, &mut stage).expect("second scan page + validation");
    assert!(
        done_second,
        "second page completes backfill to ReadyForCutover"
    );

    // Zero stage V3 sequences consumed across all 5 backfill batches + 3 step checkpoints!
    assert_eq!(
        stage
            .stage_v3_history()
            .expect("stage history after backfill")
            .expect("v3 history")
            .tail(),
        anchor_point,
        "stage-local StoredContractMigrationJournalV2 must consume ZERO Changelog V3 sequences"
    );

    // Schema-driven index maintenance: 0 full-table scans, 300 point removes!
    assert_eq!(stage.secondary_index_full_scans(), 0);
    assert_eq!(stage.secondary_index_point_removes(), 300);

    let journal = stage
        .durable_online_journal()
        .expect("read V2 journal")
        .expect("V2 journal present");
    assert_eq!(journal.checked_rows(), 300);
    assert_eq!(journal.changed_rows(), 300);
    assert_eq!(journal.batch_count(), 5);
    assert_eq!(journal.online_phase(), OnlineMigrationPhaseV1::CatchingUp);
    assert_eq!(
        journal.step(),
        ContractMigrationJournalStepV1::ReadyForCutover
    );
    assert_eq!(journal.witness().live_entity_count(), 300);
    assert_eq!(journal.witness().secondary_index_count(), 600);
    assert_eq!(journal.witness().retired_entity_count(), 300);
}

#[test]
fn sigkill_across_snapshotting_backfilling_paused_and_cutting_over_resumes_cleanly() {
    let root = TestRoot::new("sigkill-matrix");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());

    // Seed 300 rows so backfill spans multiple 64-row batches and 2 scan pages.
    {
        let ports = open_operational_standard(&database, primary_database_id());
        for row_id in 1..=300_u64 {
            commit_v1_row(
                &ports,
                primary_database_id(),
                RowWriteSpec {
                    commit_ordinal: row_id,
                    row_id,
                    value: i64::try_from(row_id).expect("i64"),
                    prior: None,
                },
            );
        }
    }

    let op_1 = operation_id(0x21);

    // 1. SIGKILL mid-Snapshotting (during chunked .stage.copying materialization).
    spawn_and_sigkill_at_ready("mid_snapshotting", &root.0, op_1);
    {
        // Primary v1 reopens immediately and accepts live writes before/during reconciliation!
        let ports = open_operational_standard(&database, primary_database_id());
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: 301,
                row_id: 301,
                value: 301,
                prior: None,
            },
        );
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
        let reconciled = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile interrupted Snapshotting")
        .expect("active receipt");
        assert_eq!(
            reconciled.current_phase(),
            OnlineMigrationPhaseV1::Backfilling
        );
    }

    // 2. SIGKILL mid-Backfilling after committing 2 of 5 batches (128 rows).
    spawn_and_sigkill_at_ready("mid_backfill_after_two_batches", &root.0, op_1);
    {
        let ports = open_operational_standard(&database, primary_database_id());
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: 302,
                row_id: 302,
                value: 302,
                prior: None,
            },
        );
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
        let reconciled = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile mid-backfill")
        .expect("active receipt");
        assert_eq!(
            reconciled.current_phase(),
            OnlineMigrationPhaseV1::Backfilling
        );
        let stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_1,
            RedbCommitProfile::Standard,
        )
        .expect("reopen partial online stage");
        let journal = stage
            .durable_online_journal()
            .expect("read journal")
            .expect("2-batch journal survived SIGKILL");
        assert_eq!(journal.batch_count(), 2);
        assert_eq!(journal.checked_rows(), 128);
    }

    // 3. SIGKILL while Paused -> reopen preserves Paused + V3 hold -> resume finishes exact remaining 3 batches!
    spawn_and_sigkill_at_ready("while_paused", &root.0, op_1);
    {
        let ports = open_operational_standard(&database, primary_database_id());
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
        let paused = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile paused")
        .expect("paused receipt");
        assert_eq!(paused.current_phase(), OnlineMigrationPhaseV1::Paused);
        assert!(
            shared
                .online_migration_source_hold_v3(&paused.source_hold_id())
                .expect("read hold")
                .is_some()
        );

        let resumed =
            RedbOnlineMigrationController::resume(&maintenance, op_1).expect("resume migration");
        assert_eq!(resumed.current_phase(), OnlineMigrationPhaseV1::Backfilling);

        let mut stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_1,
            RedbCommitProfile::Standard,
        )
        .expect("open resumed stage");
        let f = fixtures();
        while !drive_one_backfill_step(&f.plan, &mut stage)
            .expect("drive resumed backfill")
            .0
        {}
        let final_journal = stage
            .durable_online_journal()
            .expect("read final journal")
            .expect("final journal");
        // 300 rows = 5 batches total (64 + 64 + 64 + 64 + 44). Resuming after batch 2 committed
        // batches 3, 4, and 5 without re-transforming batches 1 or 2!
        assert_eq!(final_journal.batch_count(), 5);
        assert_eq!(final_journal.checked_rows(), 300);
        drop(stage);
        let catching_up = RedbOnlineMigrationController::transition_phase(
            &maintenance,
            op_1,
            OnlineMigrationPhaseV1::CatchingUp,
        )
        .expect("transition receipt to CatchingUp");
        assert_eq!(
            catching_up.current_phase(),
            OnlineMigrationPhaseV1::CatchingUp
        );
    }

    // 4a. SIGKILL in CuttingOver BEFORE target publication -> fails closed cleanly, v1 stays active!
    spawn_and_sigkill_at_ready("cutting_over_before_publish", &root.0, op_1);
    {
        let ports = open_operational_standard(&database, primary_database_id());
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
        let failed = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile pre-publish CuttingOver crash")
        .expect("terminal receipt");
        assert_eq!(failed.current_phase(), OnlineMigrationPhaseV1::FailedClosed);
        assert_eq!(
            failed.failure(),
            Some(ContractMigrationReceiptFailureV1::PublicationUncertain)
        );
        assert!(
            shared
                .online_migration_source_hold_v3(&failed.source_hold_id())
                .expect("read hold")
                .is_none(),
            "V3 hold released on FailedClosed"
        );
        assert_eq!(
            shared
                .read_active_catalog()
                .expect("active catalog")
                .expect("pointer")
                .bundle_hash(),
            fixtures().plan.parent_bundle_hash(),
            "v1 remains untouched when SIGKILL occurs before atomic stage rename"
        );
    }

    // 4b. SIGKILL in CuttingOver AFTER atomic stage publication -> reopens v2 cleanly and marks Complete!
    let root_post = TestRoot::new("sigkill-post-publish");
    let db_post = root_post.join("database.redb");
    let backups_post = root_post.join("backups");
    initialize_and_activate_v1(&db_post, primary_database_id());
    let op_post = operation_id(0x22);
    {
        let ports = open_operational_standard(&db_post, primary_database_id());
        for row_id in 1..=10_u64 {
            commit_v1_row(
                &ports,
                primary_database_id(),
                RowWriteSpec {
                    commit_ordinal: row_id,
                    row_id,
                    value: i64::try_from(row_id).expect("i64"),
                    prior: None,
                },
            );
        }
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&db_post, &backups_post).expect("maintenance");
        let init = build_online_receipt(primary_database_id(), op_post);
        let f = fixtures();
        let _ = RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &shared,
            &init,
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("snapshot op_post");
        let _ = RedbOnlineMigrationController::transition_phase(
            &maintenance,
            op_post,
            OnlineMigrationPhaseV1::CatchingUp,
        )
        .expect("enter CatchingUp");
    }
    spawn_and_sigkill_at_ready("cutting_over_after_publish", &root_post.0, op_post);
    {
        let ports = open_operational_standard(&db_post, primary_database_id());
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&db_post, &backups_post).expect("reopen maintenance");
        let completed = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile post-publish CuttingOver crash")
        .expect("completed receipt");
        assert_eq!(completed.current_phase(), OnlineMigrationPhaseV1::Complete);
        assert!(completed.cutover_administration_sequence().is_some());
        assert_eq!(
            shared
                .read_active_catalog()
                .expect("active catalog")
                .expect("pointer")
                .bundle_hash(),
            fixtures().plan.candidate_bundle_hash(),
            "v2 catalog is active after post-publish recovery"
        );
    }
}

#[test]
fn invalid_predecessor_row_fails_closed_releases_hold_and_succeeds_after_v1_repair() {
    let root = TestRoot::new("fail-closed-and-repair");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());

    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();

    // Row 1 is valid (value = 10 < 1000); Row 2 violates successor invariant (value = 5000 >= 1000).
    let _ = commit_v1_row(
        &ports,
        primary_database_id(),
        RowWriteSpec {
            commit_ordinal: 1,
            row_id: 1,
            value: 10,
            prior: None,
        },
    );
    let bad_row_prior = commit_v1_row(
        &ports,
        primary_database_id(),
        RowWriteSpec {
            commit_ordinal: 2,
            row_id: 2,
            value: 5000,
            prior: None,
        },
    );

    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
    let op_bad = operation_id(0x31);
    let init_bad = build_online_receipt(primary_database_id(), op_bad);
    let f = fixtures();
    let receipt_bad = RedbOnlineMigrationController::accept_and_snapshot(
        &maintenance,
        &shared,
        &init_bad,
        &f.candidate_bytes,
        &f.migration_bytes,
        &build_metadata(),
    )
    .expect("snapshot with invalid row");

    let mut stage_bad = RedbOnlineMigrationController::open_stage(
        &maintenance,
        op_bad,
        RedbCommitProfile::Standard,
    )
    .expect("open stage_bad");
    let finding_code = drive_one_backfill_step(&f.plan, &mut stage_bad)
        .expect_err("row 2 with value=5000 must fail successor invariant bounded_value");
    drop(stage_bad);

    let failed = RedbOnlineMigrationController::fail_closed(
        &maintenance,
        &shared,
        op_bad,
        ContractMigrationReceiptFailureV1::InvalidPredecessor,
        Some(&finding_code),
    )
    .expect("transition to FailedClosed");
    assert_eq!(failed.current_phase(), OnlineMigrationPhaseV1::FailedClosed);
    assert_eq!(
        failed.failure(),
        Some(ContractMigrationReceiptFailureV1::InvalidPredecessor)
    );
    assert_eq!(failed.failure_finding_code(), Some(finding_code.as_str()));
    assert!(
        shared
            .online_migration_source_hold_v3(&receipt_bad.source_hold_id())
            .expect("read hold")
            .is_none(),
        "V3 hold must be released immediately on FailedClosed"
    );
    assert!(
        !maintenance
            .online_contract_migration_stage_path(op_bad)
            .expect("stage path")
            .exists(),
        "sibling .stage must be deleted on FailedClosed"
    );

    // Repair row 2 through an ordinary live v1 Replace commit (setting value = 42 < 1000).
    commit_v1_row(
        &ports,
        primary_database_id(),
        RowWriteSpec {
            commit_ordinal: 3,
            row_id: 2,
            value: 42,
            prior: Some(bad_row_prior),
        },
    );

    // Retry with a fresh online migration operation: succeeds cleanly!
    let op_good = operation_id(0x32);
    let init_good = build_online_receipt(primary_database_id(), op_good);
    let receipt_good = RedbOnlineMigrationController::accept_and_snapshot(
        &maintenance,
        &shared,
        &init_good,
        &f.candidate_bytes,
        &f.migration_bytes,
        &build_metadata(),
    )
    .expect("snapshot after live v1 repair");
    assert_eq!(
        receipt_good.current_phase(),
        OnlineMigrationPhaseV1::Backfilling
    );

    let mut stage_good = RedbOnlineMigrationController::open_stage(
        &maintenance,
        op_good,
        RedbCommitProfile::Standard,
    )
    .expect("open repaired stage");
    let (done, _) =
        drive_one_backfill_step(&f.plan, &mut stage_good).expect("repaired backfill succeeds");
    assert!(done);
}

#[test]
fn interrupted_post_rename_online_cutover_finishes_sidecars_and_cleans_predecessor_extents_on_reopen()
 {
    let root = TestRoot::new("post-rename-crash-window");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());

    let op_id = operation_id(0x44);
    let f = fixtures();
    let stage_path = {
        let ports = open_operational_standard(&database, primary_database_id());
        for row_id in 1..=5_u64 {
            commit_v1_row(
                &ports,
                primary_database_id(),
                RowWriteSpec {
                    commit_ordinal: row_id,
                    row_id,
                    value: i64::try_from(row_id * 10).expect("i64"),
                    prior: None,
                },
            );
        }
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
        let init = build_online_receipt(primary_database_id(), op_id);
        let _ = RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &shared,
            &init,
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("snapshot");
        let mut stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_id,
            RedbCommitProfile::Standard,
        )
        .expect("open stage");
        let (done, digest) = loop {
            let (done, digest) =
                drive_one_backfill_step(&f.plan, &mut stage).expect("drive backfill");
            if done {
                break (done, digest);
            }
        };
        assert!(done);
        let _ = RedbOnlineMigrationController::transition_phase(
            &maintenance,
            op_id,
            OnlineMigrationPhaseV1::CatchingUp,
        )
        .expect("CatchingUp");
        let _ = RedbOnlineMigrationController::transition_phase(
            &maintenance,
            op_id,
            OnlineMigrationPhaseV1::CuttingOver,
        )
        .expect("CuttingOver");
        let candidate_stored = f.plan.candidate().to_stored().expect("candidate stored");
        let cutover = MigrationCutover::new(
            f.plan.parent_bundle_hash(),
            candidate_stored,
            f.plan.migration_bundle_hash(),
            vec![],
            f.plan.parent_lineage_hashes().to_vec(),
            digest,
        )
        .with_serving_floor_preservation(f.plan.preserves_serving_floor(), f_migration_bytes());
        stage.finalize_migration(cutover).expect("finalize stage");
        let stage_ports = stage.into_ports();
        let _ = stage_ports.complete_graceful_close();
        drop(stage_ports);
        let stage_path = maintenance
            .online_contract_migration_stage_path(op_id)
            .expect("stage path");
        let _ = ports.complete_graceful_close();
        drop(ports);
        stage_path
    };

    // Simulate a crash immediately AFTER `fs::rename(&stage, &database)` and BEFORE
    // predecessor sealed extents are removed or stage sidecars (`stage.riffdb-format`,
    // `stage.riffjournal`, etc.) are moved into place (F-130/F-131).
    let pred_sealed = PathBuf::from(format!(
        "{}.riffjournal.sealed.00000000000000000001",
        database.display()
    ));
    std::fs::write(&pred_sealed, b"stale-predecessor-sealed-extent").expect("write stale sealed");
    let stage_format_marker = riffdb_storage_redb::durable_format_marker_path(&stage_path);
    assert!(
        stage_format_marker.is_file(),
        "stage format marker exists prior to crash"
    );
    std::fs::rename(&stage_path, &database).expect("atomic rename stage -> database");
    assert!(!stage_path.exists(), "stage file moved to target");
    assert!(
        stage_format_marker.exists(),
        "stage format marker still stranded after simulated crash"
    );
    assert!(
        pred_sealed.exists(),
        "predecessor sealed extent still stranded after simulated crash"
    );

    // Reopen maintenance storage first (same startup sequence as daemon): must finish
    // the interrupted post-rename sidecar publication and clean predecessor extents!
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
    assert!(
        !pred_sealed.exists(),
        "predecessor sealed extent must be cleaned on startup recovery"
    );
    assert!(
        !stage_format_marker.exists(),
        "stage format marker must be moved into place on startup recovery"
    );
    assert!(
        riffdb_storage_redb::durable_format_marker_path(&database).is_file(),
        "target format marker must exist after startup recovery"
    );

    // Opening the database and reconciling the online migration receipt must open v2 cleanly.
    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();
    let completed = RedbOnlineMigrationController::reconcile_after_reopen(
        &maintenance,
        &shared,
        &build_metadata(),
    )
    .expect("reconcile post-rename crash")
    .expect("completed receipt");
    assert_eq!(completed.current_phase(), OnlineMigrationPhaseV1::Complete);
    assert_eq!(
        shared
            .read_active_catalog()
            .expect("active catalog")
            .expect("pointer")
            .bundle_hash(),
        f.plan.candidate_bundle_hash(),
        "v2 catalog is active after post-rename crash recovery"
    );
}

/// CVT-013: a cut after the stage's v2 marker replaces the target's and
/// before the stage's own fence is removed leaves that fence beside the
/// published store. The next maintenance open removes it, and the migration
/// still completes.
// req: CVT-013
#[test]
fn a_cutover_cut_after_marker_publication_leaves_no_stage_fence_after_reopen() {
    let root = TestRoot::new("stage-fence-cut");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());

    let op_id = operation_id(0x45);
    let f = fixtures();
    let stage_path = {
        let ports = open_operational_standard(&database, primary_database_id());
        for row_id in 1..=5_u64 {
            commit_v1_row(
                &ports,
                primary_database_id(),
                RowWriteSpec {
                    commit_ordinal: row_id,
                    row_id,
                    value: i64::try_from(row_id * 10).expect("i64"),
                    prior: None,
                },
            );
        }
        let shared = ports.shared_ports();
        let (maintenance, _) = RedbMaintenanceStorage::open_with_test_controller(
            &database,
            &backup_root,
            RedbMaintenanceTestController::return_at(
                RedbMaintenanceFailpoint::AfterStageMarkerPublication,
            ),
        )
        .expect("open maintenance");
        let init = build_online_receipt(primary_database_id(), op_id);
        let _ = RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &shared,
            &init,
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("snapshot");
        let mut stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_id,
            RedbCommitProfile::Standard,
        )
        .expect("open stage");
        let (done, digest) = loop {
            let (done, digest) =
                drive_one_backfill_step(&f.plan, &mut stage).expect("drive backfill");
            if done {
                break (done, digest);
            }
        };
        assert!(done);
        for phase in [
            OnlineMigrationPhaseV1::CatchingUp,
            OnlineMigrationPhaseV1::CuttingOver,
        ] {
            let _ = RedbOnlineMigrationController::transition_phase(&maintenance, op_id, phase)
                .expect("advance phase");
        }
        let candidate_stored = f.plan.candidate().to_stored().expect("candidate stored");
        let cutover = MigrationCutover::new(
            f.plan.parent_bundle_hash(),
            candidate_stored,
            f.plan.migration_bundle_hash(),
            vec![],
            f.plan.parent_lineage_hashes().to_vec(),
            digest,
        )
        .with_serving_floor_preservation(f.plan.preserves_serving_floor(), f_migration_bytes());
        stage.finalize_migration(cutover).expect("finalize stage");
        let stage_ports = stage.into_ports();
        let _ = stage_ports.complete_graceful_close();
        drop(stage_ports);
        let stage_path = maintenance
            .online_contract_migration_stage_path(op_id)
            .expect("stage path");
        let _ = ports.complete_graceful_close();
        drop(ports);
        assert_eq!(
            maintenance
                .publish_online_contract_migration_stage(op_id)
                .expect_err("the cut after marker publication")
                .kind(),
            StorageErrorKind::CommitStatusUnknown
        );
        stage_path
    };
    let stage_fence = riffdb_storage_redb::durable_format_fence_marker_path(&stage_path);
    assert!(!stage_path.exists(), "the stage is published");
    assert!(
        !riffdb_storage_redb::durable_format_marker_path(&stage_path).exists(),
        "the stage marker is published"
    );
    assert!(stage_fence.is_file(), "the cut leaves the stage fence");

    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
    assert!(
        !stage_fence.exists(),
        "the next maintenance open removes the orphaned stage fence"
    );
    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();
    let completed = RedbOnlineMigrationController::reconcile_after_reopen(
        &maintenance,
        &shared,
        &build_metadata(),
    )
    .expect("reconcile after the cut")
    .expect("completed receipt");
    assert_eq!(completed.current_phase(), OnlineMigrationPhaseV1::Complete);
}

/// Opens a stopped store through the complete structural walk, requiring no
/// structural finding, and returns the catalog history validation's verdict.
fn startup_catalog_history(path: &Path) -> Result<(), riffdb_catalog::CatalogErrorKind> {
    let store = RedbStore::open(path).expect("open store");
    let digest_key = DigestKeyId::new(1).expect("digest key");
    let inputs = StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).expect("startup timestamp"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("capability inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idempotency inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
        .expect("begin structural evidence");
    let limit = EvidencePageLimit::new(64).expect("page limit");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    while let StructuralEvidencePage::Page { findings, next, .. } = session
        .read_structural_evidence(cursor, limit)
        .expect("read structural page")
    {
        assert!(findings.is_empty(), "unexpected findings: {findings:?}");
        cursor = next;
    }
    validate_catalog_history(&mut session)
        .map(drop)
        .map_err(|error| error.kind())
}

/// Start-up re-checks a migrated edge's acknowledgements against the
/// migration the store retains: a V27 edge that changed a row policy opens
/// with its retained migration and is refused once that migration is gone.
// req: MIG-015, SEC-001
#[test]
fn startup_rechecks_a_v27_migrated_edges_acknowledgement_against_its_retained_migration() {
    let root = TestRoot::new("retained-acknowledgement");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());

    let op_id = operation_id(0x45);
    let f = policy_fixtures();
    // The changed row policy makes the successor a post-cutoff (V27) bundle.
    assert!(
        f.plan.candidate().bundle().format_version()
            > fixtures().plan.candidate().bundle().format_version()
    );
    {
        let ports = open_operational_standard(&database, primary_database_id());
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: 1,
                row_id: 1,
                value: 10,
                prior: None,
            },
        );
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
        let init = build_online_receipt_for(primary_database_id(), op_id, f);
        let _ = RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &shared,
            &init,
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("snapshot");
        let mut stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_id,
            RedbCommitProfile::Standard,
        )
        .expect("open stage");
        let digest = loop {
            let (done, digest) =
                drive_one_backfill_step(&f.plan, &mut stage).expect("drive backfill");
            if done {
                break digest;
            }
        };
        for phase in [
            OnlineMigrationPhaseV1::CatchingUp,
            OnlineMigrationPhaseV1::CuttingOver,
        ] {
            let _ = RedbOnlineMigrationController::transition_phase(&maintenance, op_id, phase)
                .expect("phase transition");
        }
        let cutover = MigrationCutover::new(
            f.plan.parent_bundle_hash(),
            f.plan.candidate().to_stored().expect("candidate stored"),
            f.plan.migration_bundle_hash(),
            vec![],
            f.plan.parent_lineage_hashes().to_vec(),
            digest,
        )
        .with_serving_floor_preservation(
            f.plan.preserves_serving_floor(),
            f.migration_bytes.clone(),
        );
        stage.finalize_migration(cutover).expect("finalize stage");
        let stage_ports = stage.into_ports();
        let _ = stage_ports.complete_graceful_close();
        drop(stage_ports);
        let stage_path = maintenance
            .online_contract_migration_stage_path(op_id)
            .expect("stage path");
        let _ = ports.complete_graceful_close();
        drop(ports);
        // Publish as the interrupted-cutover test does; reopening maintenance
        // finishes the sidecars.
        std::fs::rename(&stage_path, &database).expect("publish stage");
    }
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
    {
        let ports = open_operational_standard(&database, primary_database_id());
        let shared = ports.shared_ports();
        let completed = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile")
        .expect("completed receipt");
        assert_eq!(completed.current_phase(), OnlineMigrationPhaseV1::Complete);
        assert_eq!(
            shared
                .read_active_catalog()
                .expect("active catalog")
                .expect("pointer")
                .bundle_hash(),
            f.plan.candidate_bundle_hash()
        );
        let _ = ports.complete_graceful_close();
    }
    drop(maintenance);

    // The migrated store starts: its session supplies the retained migration.
    assert_eq!(startup_catalog_history(&database), Ok(()));

    // Without the retained migration nothing acknowledges the changed row
    // policy, so the same store's history is refused at start-up.
    {
        let raw = redb::Database::create(&database).expect("open raw database");
        let write = raw.begin_write().expect("begin raw write");
        {
            let mut migrations = write
                .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
                    "contract_migrations",
                ))
                .expect("contract migrations table");
            let retained = redb::ReadableTable::iter(&migrations)
                .expect("scan migrations")
                .map(|entry| {
                    let (key, value) = entry.expect("migration row");
                    (key.value().to_vec(), value.value().to_vec())
                })
                .filter(|(_, value)| {
                    value
                        .windows(f.migration_bytes.len())
                        .any(|window| window == f.migration_bytes.as_slice())
                })
                .map(|(key, _)| key)
                .collect::<Vec<_>>();
            assert_eq!(retained.len(), 1, "one retained migration bundle row");
            migrations
                .remove(retained[0].as_slice())
                .expect("remove retained migration");
        }
        write.commit().expect("commit raw write");
    }
    assert_eq!(
        startup_catalog_history(&database),
        Err(riffdb_catalog::CatalogErrorKind::InvalidHistoricalEvidence)
    );
}

fn commit_v1_rows(ports: &RedbOperationalPorts, rows: std::ops::RangeInclusive<u64>) {
    for row_id in rows {
        commit_v1_row(
            ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: row_id,
                row_id,
                value: i64::try_from(row_id).expect("i64"),
                prior: None,
            },
        );
    }
}

fn retained_sync_event(
    database: &Path,
    operation: ContractMigrationOperationId,
) -> Option<riffdb_storage_api::OnlineMigrationReplicationEventV1> {
    riffdb_storage_redb::read_online_migration_sync_event_fixture(database, operation)
        .expect("read the retained sync event")
}

// A database promoted from follower holds the previous primary's `Prepare` and
// no receipt for it. Nothing can finish that migration, so primary start-up
// replaces the row with an `Abort`, and accepting the same operation again
// publishes a `Prepare` at the current history point instead of keeping the
// abandoned one.
// req: MIG-021, MIG-023
#[test]
fn a_prepare_without_a_receipt_is_aborted_on_reopen_and_the_same_operation_prepares_afresh() {
    use riffdb_storage_api::OnlineMigrationReplicationEventV1 as Event;
    let root = TestRoot::new("unowned-prepare");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());
    let operation = operation_id(0x31);
    let initial_receipt = build_online_receipt(primary_database_id(), operation);
    let f = fixtures();

    // The replicated `Prepare`, anchored after two commits, with no receipt.
    {
        let ports = open_operational_standard(&database, primary_database_id());
        commit_v1_rows(&ports, 1..=2);
        ports
            .shared_ports()
            .emit_online_migration_prepare_v3(
                primary_database_id(),
                operation,
                initial_receipt.input_hash(),
                initial_receipt.artifacts(),
                &f.candidate_bytes,
                &f.migration_bytes,
            )
            .expect("plant the replicated Prepare");
        commit_v1_rows(&ports, 3..=40);
    }
    let Some(Event::Prepare(abandoned)) = retained_sync_event(&database, operation) else {
        panic!("the abandoned Prepare is retained");
    };
    let abandoned_anchor = abandoned.anchor_v3_point();
    assert_eq!(
        abandoned_anchor.frontier().application(),
        CommitSequence::new(2)
    );

    {
        let ports = open_operational_standard(&database, primary_database_id());
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
        assert!(
            maintenance
                .read_online_contract_migration_receipt(operation)
                .expect("read receipt")
                .is_none()
        );
        assert!(
            RedbOnlineMigrationController::reconcile_after_reopen(
                &maintenance,
                &shared,
                &build_metadata(),
            )
            .expect("reconcile after reopen")
            .is_none(),
            "no migration is active on this database"
        );
        assert_eq!(
            RedbOnlineMigrationController::abort_unowned_prepares(&maintenance, &shared)
                .expect("reconcile again"),
            0,
            "nothing is left to abort"
        );
    }
    assert!(
        matches!(
            retained_sync_event(&database, operation),
            Some(Event::Abort(abort)) if abort.failure().is_none()
        ),
        "the unowned Prepare is replaced by an Abort"
    );

    // The same operation is accepted again and runs from the current point.
    {
        let ports = open_operational_standard(&database, primary_database_id());
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
        let receipt = RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &ports.shared_ports(),
            &initial_receipt,
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("accept the same operation again");
        assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Backfilling);
    }
    let Some(Event::Prepare(fresh)) = retained_sync_event(&database, operation) else {
        panic!("the accepted operation publishes a Prepare over the Abort");
    };
    assert_ne!(fresh.anchor_v3_point(), abandoned_anchor);
    assert!(
        fresh.anchor_v3_point().frontier().application() > CommitSequence::new(2),
        "the fresh Prepare is anchored at the current history point"
    );
}

// A migration this database is running owns its `Prepare`: a restart of the
// primary resumes it and leaves the replicated row exactly as it was.
// req: MIG-021, MIG-023
#[test]
fn an_in_progress_migration_keeps_its_prepare_across_a_primary_restart() {
    let root = TestRoot::new("owned-prepare");
    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());
    let operation = operation_id(0x32);
    let f = fixtures();
    {
        let ports = open_operational_standard(&database, primary_database_id());
        commit_v1_rows(&ports, 1..=20);
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
        let receipt = RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &ports.shared_ports(),
            &build_online_receipt(primary_database_id(), operation),
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("accept and snapshot");
        assert_eq!(receipt.current_phase(), OnlineMigrationPhaseV1::Backfilling);
    }
    let before = retained_sync_event(&database, operation).expect("Prepare is retained");
    assert!(matches!(
        before,
        riffdb_storage_api::OnlineMigrationReplicationEventV1::Prepare(_)
    ));
    {
        let ports = open_operational_standard(&database, primary_database_id());
        let shared = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&database, &backup_root).expect("reopen maintenance");
        assert_eq!(
            RedbOnlineMigrationController::abort_unowned_prepares(&maintenance, &shared)
                .expect("reconcile unowned prepares"),
            0
        );
        let resumed = RedbOnlineMigrationController::reconcile_after_reopen(
            &maintenance,
            &shared,
            &build_metadata(),
        )
        .expect("reconcile after restart")
        .expect("the migration is still active");
        assert_eq!(resumed.current_phase(), OnlineMigrationPhaseV1::Backfilling);
        assert!(
            shared
                .online_migration_source_hold_v3(&resumed.source_hold_id())
                .expect("read hold")
                .is_some()
        );
    }
    assert_eq!(
        retained_sync_event(&database, operation),
        Some(before),
        "an owned Prepare is left untouched"
    );
}

// A status read of an online migration receipt races the worker's atomic
// replacement of that receipt. The reader must return the receipt it opened
// (or the replacement), never a failure because the file it measured was
// replaced by a longer one before it read the bytes.
// req: MIG-007
#[test]
fn online_receipt_read_returns_a_whole_receipt_while_it_is_replaced() {
    use std::rc::Rc;
    let root = TestRoot::new("receipt-read-replace");
    let database = root.join("database.redb");
    initialize_and_activate_v1(&database, primary_database_id());
    let ports = open_operational_standard(&database, primary_database_id());
    let history = ports
        .shared_ports()
        .read_current_history_state_v3()
        .expect("read history");
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, root.join("backups")).expect("open maintenance");
    let maintenance = Rc::new(maintenance);
    let op = operation_id(0x31);
    let accepted = build_online_receipt(primary_database_id(), op);
    let f = fixtures();
    maintenance
        .accept_online_contract_migration(&accepted, &f.candidate_bytes, &f.migration_bytes)
        .expect("accept online migration");
    let anchored = accepted
        .clone()
        .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
        .expect("anchored receipt");
    assert_ne!(
        anchored.encode_canonical().expect("encode").len(),
        accepted.encode_canonical().expect("encode").len(),
        "the replacement must change the receipt length"
    );
    let writer = Rc::clone(&maintenance);
    let replacement = anchored.clone();
    let expected = accepted.clone();
    RedbMaintenanceStorage::on_next_online_receipt_read_for_test(move || {
        writer
            .replace_online_contract_migration_receipt(&replacement, &expected)
            .expect("replace the receipt mid-read");
    });
    let observed = maintenance
        .read_online_contract_migration_receipt(op)
        .expect("a receipt read never fails because the receipt was replaced")
        .expect("the receipt exists");
    assert!(
        observed == accepted || observed == anchored,
        "the read returns one whole receipt"
    );
    assert_eq!(
        maintenance
            .read_online_contract_migration_receipt(op)
            .expect("read after replacement")
            .expect("the receipt exists"),
        anchored
    );
    drop(ports);
}

// The lock-free receipt reader returns one whole published receipt while the
// worker replaces it, and a later read never returns the replaced one.
// req: MSC-004
#[test]
fn receipt_reader_returns_a_whole_receipt_while_it_is_replaced() {
    use riffdb_storage_redb::MaintenanceMigrationReceiptV1 as Read;
    use std::rc::Rc;
    let root = TestRoot::new("reader-read-replace");
    let database = root.join("database.redb");
    initialize_and_activate_v1(&database, primary_database_id());
    let ports = open_operational_standard(&database, primary_database_id());
    let history = ports
        .shared_ports()
        .read_current_history_state_v3()
        .expect("read history");
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, root.join("backups")).expect("open maintenance");
    let maintenance = Rc::new(maintenance);
    let reader = maintenance.receipt_reader();
    let op = operation_id(0x41);
    let accepted = build_online_receipt(primary_database_id(), op);
    let f = fixtures();
    maintenance
        .accept_online_contract_migration(&accepted, &f.candidate_bytes, &f.migration_bytes)
        .expect("accept online migration");
    let anchored = accepted
        .clone()
        .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
        .expect("anchored receipt");
    let writer = Rc::clone(&maintenance);
    let replacement = anchored.clone();
    let expected = accepted.clone();
    RedbMaintenanceStorage::on_next_online_receipt_read_for_test(move || {
        writer
            .replace_online_contract_migration_receipt(&replacement, &expected)
            .expect("replace the receipt mid-read");
    });
    let observed = reader
        .read_contract_migration(op)
        .expect("a reader never fails because the receipt was replaced")
        .expect("the receipt exists");
    assert!(
        matches!(
            observed.receipt(),
            Read::Online(receipt) if *receipt == accepted || *receipt == anchored
        ),
        "the read returns one whole published receipt"
    );
    assert_eq!(observed.migration_bundle(), f.migration_bytes.as_slice());
    assert_eq!(
        reader
            .read_contract_migration_receipt(op)
            .expect("read after replacement"),
        Some(Read::Online(anchored)),
        "a read that starts after the replacement never reports the replaced receipt"
    );
    drop(ports);
}

// The first receipt of an online migration is published by rename: a reader
// racing its publication, by exact ID or through the latest selector, sees
// either nothing or the whole receipt, never a partial one.
// req: MSC-004
#[test]
fn a_reader_racing_the_first_online_migration_receipt_sees_nothing_or_all_of_it() {
    use riffdb_storage_redb::MaintenanceMigrationReceiptV1 as Read;
    use std::cell::RefCell;
    use std::rc::Rc;
    let root = TestRoot::new("reader-first-online");
    let database = root.join("database.redb");
    initialize_and_activate_v1(&database, primary_database_id());
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, root.join("backups")).expect("open maintenance");
    let reader = maintenance.receipt_reader();
    let op = operation_id(0x44);
    let accepted = build_online_receipt(primary_database_id(), op);
    let racing = reader.clone();
    let seen = Rc::new(RefCell::new(None));
    let record = Rc::clone(&seen);
    RedbMaintenanceStorage::on_next_first_receipt_publication_for_test(move || {
        *record.borrow_mut() = Some((
            racing.read_contract_migration(op),
            racing.latest_contract_migration_operation_id(),
        ));
    });
    let f = fixtures();
    maintenance
        .accept_online_contract_migration(&accepted, &f.candidate_bytes, &f.migration_bytes)
        .expect("accept online migration");
    let (exact, latest) = seen
        .borrow_mut()
        .take()
        .expect("the hook ran mid-publication");
    let exact = exact.expect("an exact read never sees a partial receipt");
    let latest = latest.expect("the latest selector never sees a partial receipt");
    assert!(
        exact
            .as_ref()
            .is_none_or(|read| *read.receipt() == Read::Online(accepted.clone()))
    );
    assert!(latest.is_none() || latest == Some(op));
    assert_eq!(
        reader
            .read_contract_migration_receipt(op)
            .expect("published"),
        Some(Read::Online(accepted))
    );
}

// Decision 5's other branch: an artifact found missing beside a receipt that
// was replaced meanwhile is not an integrity failure. The reader re-reads the
// receipt once and reports the replacement, whose artifacts it then finds.
// req: MSC-004
#[test]
fn a_missing_artifact_beside_a_changed_receipt_reports_the_new_receipt() {
    use riffdb_storage_redb::MaintenanceMigrationReceiptV1 as Read;
    use std::rc::Rc;
    let root = TestRoot::new("reader-changed-receipt");
    let database = root.join("database.redb");
    initialize_and_activate_v1(&database, primary_database_id());
    let ports = open_operational_standard(&database, primary_database_id());
    let history = ports
        .shared_ports()
        .read_current_history_state_v3()
        .expect("read history");
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, root.join("backups")).expect("open maintenance");
    let maintenance = Rc::new(maintenance);
    let reader = maintenance.receipt_reader();
    let op = operation_id(0x45);
    let accepted = build_online_receipt(primary_database_id(), op);
    let f = fixtures();
    maintenance
        .accept_online_contract_migration(&accepted, &f.candidate_bytes, &f.migration_bytes)
        .expect("accept online migration");
    let anchored = accepted
        .clone()
        .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
        .expect("anchored receipt");
    let bundle = root
        .join("backups")
        .join(".maintenance")
        .join("online_migrations")
        .join(op.to_string())
        .join("migration.bundle");
    let saved = std::fs::read(&bundle).expect("read bundle");
    std::fs::remove_file(&bundle).expect("remove bundle");
    // The first hook runs inside the first receipt read, after the reader
    // opened the accepted receipt: it replaces the receipt and arms a second
    // hook, which runs inside the re-read and puts the artifact back.
    let writer = Rc::clone(&maintenance);
    let replacement = anchored.clone();
    let expected = accepted.clone();
    RedbMaintenanceStorage::on_next_online_receipt_read_for_test(move || {
        writer
            .replace_online_contract_migration_receipt(&replacement, &expected)
            .expect("replace the receipt");
        RedbMaintenanceStorage::on_next_online_receipt_read_for_test(move || {
            std::fs::write(&bundle, saved).expect("restore the artifact");
        });
    });
    let read = reader
        .read_contract_migration(op)
        .expect("a changed receipt is reported, not refused")
        .expect("the receipt exists");
    assert_eq!(read.receipt(), &Read::Online(anchored));
    assert_eq!(read.migration_bundle(), f.migration_bytes.as_slice());
    drop(ports);
}

// The reader mutates nothing: an unpublished temporary beside a receipt, and
// an operation directory whose first receipt was never published, are left
// alone and skipped. A missing artifact beside an unchanged receipt is an
// integrity failure after one re-read, and a symbolic link is never followed.
// req: MIG-024, MSC-004
#[test]
fn receipt_reader_skips_unpublished_files_and_refuses_damaged_ones() {
    let root = TestRoot::new("reader-unpublished");
    let database = root.join("database.redb");
    initialize_and_activate_v1(&database, primary_database_id());
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, root.join("backups")).expect("open maintenance");
    let reader = maintenance.receipt_reader();
    assert_eq!(
        reader
            .latest_contract_migration_operation_id()
            .expect("no migrations yet"),
        None
    );
    let op = operation_id(0x42);
    let f = fixtures();
    maintenance
        .accept_online_contract_migration(
            &build_online_receipt(primary_database_id(), op),
            &f.candidate_bytes,
            &f.migration_bytes,
        )
        .expect("accept online migration");
    let online = root
        .join("backups")
        .join(".maintenance")
        .join("online_migrations");
    let operation = online.join(op.to_string());
    let temporary = operation.join(".online-receipt-v1.tmp");
    std::fs::write(&temporary, b"a replacement being written").expect("plant temporary");
    let unpublished = online.join(operation_id(0x43).to_string());
    std::fs::create_dir(&unpublished).expect("unpublished operation directory");

    assert_eq!(
        reader
            .latest_contract_migration_operation_id()
            .expect("latest selection"),
        Some(op)
    );
    assert_eq!(
        reader
            .read_contract_migration_receipt(operation_id(0x43))
            .expect("an unpublished operation"),
        None
    );
    assert!(
        temporary.exists(),
        "the reader removed a writer's temporary"
    );
    assert!(unpublished.exists());
    std::fs::remove_dir(&unpublished).expect("remove unpublished directory");

    let bundle = operation.join("migration.bundle");
    let saved = std::fs::read(&bundle).expect("read bundle");
    std::fs::remove_file(&bundle).expect("remove bundle");
    assert_eq!(
        reader
            .read_contract_migration(op)
            .expect_err("a missing artifact beside an unchanged receipt")
            .kind(),
        StorageErrorKind::CorruptData
    );
    std::os::unix::fs::symlink(&temporary, &bundle).expect("link the bundle");
    assert_eq!(
        reader
            .read_contract_migration(op)
            .expect_err("a linked artifact")
            .kind(),
        StorageErrorKind::CorruptData
    );
    std::fs::remove_file(&bundle).expect("remove link");
    std::fs::remove_file(&temporary).expect("remove temporary");
    std::fs::write(&bundle, saved).expect("restore bundle");
    assert!(
        reader
            .read_contract_migration(op)
            .expect("restored")
            .is_some()
    );
}

// An abort names a `pre-migration-<operation-id>` backup that was published
// before the receipt recorded it (ADR-0388 decision 4), but only one it can
// validate as this database's. A directory under that name that fails
// validation, or that holds another database's backup, refuses the abort
// before it changes anything: the receipt stays as it was and the directory
// is neither adopted nor deleted.
// req: OAB-001
#[test]
fn an_abort_refuses_a_corrupt_or_foreign_backup_under_the_operation_name() {
    let root = TestRoot::new("abort-unadoptable-backup");
    let operation = operation_id(0x41);
    let f = fixtures();
    let name = format!("pre-migration-{operation}");

    // Another database runs the same operation and publishes its backup.
    let sibling = root.join("sibling.redb");
    let sibling_backups = root.join("sibling-backups");
    initialize_and_activate_v1(&sibling, sibling_database_id());
    {
        let ports = open_operational_standard(&sibling, sibling_database_id());
        commit_v1_rows(&ports, 1..=5);
        let (maintenance, _) =
            RedbMaintenanceStorage::open(&sibling, &sibling_backups).expect("open maintenance");
        RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &ports.shared_ports(),
            &build_online_receipt(sibling_database_id(), operation),
            &f.candidate_bytes,
            &f.migration_bytes,
            &build_metadata(),
        )
        .expect("the sibling publishes its backup");
    }
    assert!(sibling_backups.join(&name).is_dir());

    let database = root.join("database.redb");
    let backup_root = root.join("backups");
    initialize_and_activate_v1(&database, primary_database_id());
    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();
    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
    maintenance
        .accept_online_contract_migration(
            &build_online_receipt(primary_database_id(), operation),
            &f.candidate_bytes,
            &f.migration_bytes,
        )
        .expect("accept online migration");
    let before = maintenance
        .read_online_contract_migration_receipt(operation)
        .expect("read receipt")
        .expect("receipt");
    assert_eq!(before.current_phase(), OnlineMigrationPhaseV1::Snapshotting);
    assert!(before.backup_name().is_none());

    let directory = backup_root.join(&name);
    for case in ["corrupt", "foreign"] {
        let _ = std::fs::remove_dir_all(&directory);
        if case == "corrupt" {
            std::fs::create_dir_all(&directory).expect("create directory");
            std::fs::write(directory.join("database.redb"), b"not a backup").expect("write");
        } else {
            copy_directory(&sibling_backups.join(&name), &directory);
        }
        let refused = RedbOnlineMigrationController::abort(&maintenance, &shared, operation)
            .expect_err("an unadoptable backup refuses the abort");
        assert_eq!(refused.kind(), StorageErrorKind::CorruptData, "{case}");
        assert_eq!(
            maintenance
                .read_online_contract_migration_receipt(operation)
                .expect("read receipt"),
            Some(before.clone()),
            "a refused abort leaves the receipt unchanged ({case})"
        );
        assert!(directory.is_dir(), "the directory is kept ({case})");
    }

    // Without the directory the abort proceeds and names no backup.
    std::fs::remove_dir_all(&directory).expect("remove directory");
    let aborted =
        RedbOnlineMigrationController::abort(&maintenance, &shared, operation).expect("abort");
    assert_eq!(aborted.current_phase(), OnlineMigrationPhaseV1::Aborted);
    assert!(aborted.backup_name().is_none() && aborted.backup_manifest().is_none());
}

// req: MIG-021
#[test]
fn online_migration_single_pass_stage_tamper_and_batched_checkpoint_recovery() {
    let root = tempfile::tempdir().expect("tempdir");
    let database = root.path().join("database.redb");
    let backup_root = root.path().join("backups");
    initialize_and_activate_v1(&database, primary_database_id());
    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();

    // Seed 640 rows (> 2 scan pages, 10 mutation batches of 64) under Group durability.
    for row_id in 1..=640_u64 {
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: row_id,
                row_id,
                value: i64::try_from(row_id).expect("i64"),
                prior: None,
            },
        );
    }

    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
    let f = fixtures();

    // 1. Tampering with the backup database artifact must still fail closed on
    //    single-pass streaming stage materialization without publishing `.stage`.
    let op_tamper = operation_id(0x51);
    let tamper_receipt = build_online_receipt(primary_database_id(), op_tamper);
    maintenance
        .accept_online_contract_migration(&tamper_receipt, &f.candidate_bytes, &f.migration_bytes)
        .expect("accept tamper test migration");
    let (backup_name, _, identity, history) = maintenance
        .snapshot_online_contract_migration_backup(&shared, op_tamper, &build_metadata())
        .expect("snapshot backup");
    let after_backup = tamper_receipt
        .clone()
        .with_pinned_anchor(Some(history.lineage()), Some(history.tail()))
        .and_then(|r| r.with_backup(backup_name.clone(), identity))
        .expect("record backup");
    maintenance
        .replace_online_contract_migration_receipt(&after_backup, &tamper_receipt)
        .expect("replace receipt");
    let backup_db = backup_root.join(backup_name.as_str()).join("database.redb");
    let mut corrupt_bytes = std::fs::read(&backup_db).expect("read backup db");
    corrupt_bytes[0] ^= 0xFF;
    std::fs::write(&backup_db, &corrupt_bytes).expect("corrupt backup db");
    let err = maintenance
        .materialize_online_contract_migration_stage_paced(
            op_tamper,
            riffdb_storage_redb::DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
            |_, _| Ok(()),
        )
        .expect_err("tampered backup must fail closed during single-pass stage copy");
    assert_eq!(err.kind(), StorageErrorKind::CorruptData);
    let tamper_stage = maintenance
        .online_contract_migration_stage_path(op_tamper)
        .expect("stage path");
    assert!(
        !tamper_stage.exists(),
        "corrupt stage must never be published"
    );
    let _ = RedbOnlineMigrationController::fail_closed(
        &maintenance,
        &shared,
        op_tamper,
        ContractMigrationReceiptFailureV1::StageCorrupt,
        None,
    )
    .expect("fail closed tamper op");

    // 2. Batched backfill checkpointing (`set_backfill_checkpoint_interval(64)`)
    //    commits intermediate batches with Durability::None, flushes durably via
    //    `flush_backfill_checkpoint()` and `checkpoint_migration_step`, and
    //    survives stage reopen with exact witness counts and transformed rows.
    let op_batched = operation_id(0x52);
    let initial = build_online_receipt(primary_database_id(), op_batched);
    let backfilling = RedbOnlineMigrationController::accept_and_snapshot(
        &maintenance,
        &shared,
        &initial,
        &f.candidate_bytes,
        &f.migration_bytes,
        &build_metadata(),
    )
    .expect("accept and snapshot batched op");
    assert_eq!(
        backfilling.current_phase(),
        OnlineMigrationPhaseV1::Backfilling
    );

    {
        let mut stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_batched,
            RedbCommitProfile::Standard,
        )
        .expect("open batched stage");
        stage.set_backfill_checkpoint_interval(64);
        // Drive 1 scan page (256 rows = 4 batches, all unsynced inside interval 64),
        // then flush explicitly before dropping to simulate clean pause.
        let (done, _) = drive_one_backfill_step(&f.plan, &mut stage).expect("page 1");
        assert!(!done);
        stage
            .flush_backfill_checkpoint()
            .expect("flush batched checkpoint");
    }

    {
        let mut reopened = RedbOnlineMigrationController::open_stage(
            &maintenance,
            op_batched,
            RedbCommitProfile::Standard,
        )
        .expect("reopen batched stage after flush");
        let journal = reopened
            .durable_online_journal()
            .expect("read journal")
            .expect("flushed journal must persist across reopen");
        assert_eq!(journal.batch_count(), 4);
        assert_eq!(journal.checked_rows(), 256);

        reopened.set_backfill_checkpoint_interval(64);
        while !drive_one_backfill_step(&f.plan, &mut reopened)
            .expect("finish batched backfill")
            .0
        {}
        let final_journal = reopened
            .durable_online_journal()
            .expect("read final journal")
            .expect("final journal");
        assert_eq!(final_journal.batch_count(), 10);
        assert_eq!(final_journal.checked_rows(), 640);
        assert_eq!(
            final_journal.step(),
            ContractMigrationJournalStepV1::ReadyForCutover
        );
    }

    // Reopen again after ReadyForCutover (durable step commit) and verify
    // structural validation succeeds with all 640 rows intact.
    let verified = RedbOnlineMigrationController::open_stage(
        &maintenance,
        op_batched,
        RedbCommitProfile::Standard,
    )
    .expect("reopen ReadyForCutover stage");
    verified
        .validate_migration_stage_structure()
        .expect("batched stage passes structural witness validation");
}

fn copy_directory(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create directory copy");
    for entry in std::fs::read_dir(from).expect("read directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy file");
        }
    }
}

#[path = "../../../tests/storage_recovery/online_cutover_compose_commit.rs"]
mod online_cutover_compose_commit;

#[path = "../../../tests/storage_recovery/online_cutover_marker_rules.rs"]
mod online_cutover_marker_rules;
#[path = "../../../tests/storage_recovery/online_cutover_restart.rs"]
mod online_cutover_restart;

// req: MIG-021, MIG-022, MIG-023
#[test]
fn online_migration_stage_and_cutover_paths_do_not_full_scan_retained_history() {
    let root = tempfile::tempdir().expect("tempdir");
    let database = root.path().join("database.redb");
    let backup_root = root.path().join("backups");
    initialize_and_activate_v1(&database, primary_database_id());
    let ports = open_operational_standard(&database, primary_database_id());
    let shared = ports.shared_ports();

    for row_id in 1..=64_u64 {
        commit_v1_row(
            &ports,
            primary_database_id(),
            RowWriteSpec {
                commit_ordinal: row_id,
                row_id,
                value: i64::try_from(row_id).expect("i64"),
                prior: None,
            },
        );
    }

    let (maintenance, _) =
        RedbMaintenanceStorage::open(&database, &backup_root).expect("open maintenance");
    let f = fixtures();
    let op = operation_id(0x61);
    let initial = build_online_receipt(primary_database_id(), op);

    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let _backfilling = RedbOnlineMigrationController::accept_and_snapshot(
        &maintenance,
        &shared,
        &initial,
        &f.candidate_bytes,
        &f.migration_bytes,
        &build_metadata(),
    )
    .expect("accept_and_snapshot");
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0,
        "online migration snapshot backup must read O(1) checkpoint roots instead of full-scanning retained history"
    );

    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let mut stage =
        RedbOnlineMigrationController::open_stage(&maintenance, op, RedbCommitProfile::Standard)
            .expect("open stage for backfill");
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0,
        "open_online must use O(1) checkpoint root checks rather than full-scanning retained history"
    );

    stage.set_backfill_checkpoint_interval(64);
    let digest = loop {
        let (done, d) = drive_one_backfill_step(&f.plan, &mut stage).expect("backfill");
        if done {
            break d;
        }
    };
    stage.flush_backfill_checkpoint().expect("flush backfill");
    drop(stage);

    let _ = RedbOnlineMigrationController::transition_phase(
        &maintenance,
        op,
        OnlineMigrationPhaseV1::CatchingUp,
    )
    .expect("transition to CatchingUp");

    // Reopen stage in CatchingUp and exercise the exact hold-deadline cutover path.
    riffdb_storage_redb::reset_complete_history_validations_for_test();
    let stage =
        RedbOnlineMigrationController::open_stage(&maintenance, op, RedbCommitProfile::Standard)
            .expect("open stage for CatchingUp");
    let stage_history = stage
        .stage_v3_history()
        .expect("stage_v3_history")
        .expect("some history");
    let _slice = shared
        .read_online_migration_delta_slice(stage_history.lineage(), stage_history.tail())
        .expect("read_online_migration_delta_slice");
    stage
        .validate_migration_stage_structure()
        .expect("validate_migration_stage_structure");
    let cutover = MigrationCutover::new(
        f.plan.parent_bundle_hash(),
        f.plan.candidate().to_stored().expect("stored"),
        f.plan.migration_bundle_hash(),
        vec![],
        f.plan.parent_lineage_hashes().to_vec(),
        digest,
    );
    let _proposed = RedbOnlineMigrationController::propose_cutover_in_time(
        &maintenance,
        &stage,
        op,
        &cutover,
        || true,
    )
    .expect("propose_cutover_in_time")
    .expect("in time");
    assert_eq!(
        riffdb_storage_redb::complete_history_validations_for_test(),
        0,
        "online cutover hold path (open_stage, stage_v3_history, validate_migration_stage_structure, propose_cutover_in_time) must perform zero O(N) full-history scans"
    );
}
