use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};

use riffdb_contract_compiler::compile_contract_source;
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, AdmittedActorContext, AggregateTypeId,
    ApplicationInstallationCampaignId, ApplicationPortabilityManifestHash, ApplicationRoleHash,
    ApprovalId, Audience, CanonicalInputHash, CanonicalRecord, CanonicalValue,
    CapabilityApplicationExportGrantV1, CapabilityApplicationExportScopeV1,
    CapabilityApplicationReimportGrantV1, CapabilityApplicationReimportScopeV1,
    CapabilityExportGrantV1, CapabilityId, CapabilityPrincipalFactsV1,
    CapabilityRowPolicyBindingV1, CapabilityRowPolicyGrantV1, CapabilityRowPolicyOperationV1,
    CapabilityTokenDigest, CapabilityVectorInspectionGrantV1, CapabilityVectorInspectionTargetV1,
    CommandId, CommitSequence, ContractBundleHash, ContractLineage, ContractVersion, DatabaseId,
    DigestKeyId, EntityKeyBuilder, EntityTypeId, EntityVersion, Environment, EventId, EventTypeId,
    FieldId, IndexEntryKeyBuilder, IndexEpoch, IndexId, LogicalTime, OutcomeId, PartitionKey,
    PartitionKeyBuilder, PlanHash, ProjectionApplyHash, ProjectionApplyKey, ProjectionGeneration,
    ProjectionId, ProvenanceId, RequestId, RowPolicyName, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceAuditTargetV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    TenantId, TenantScope, Timestamp, hash_partition_key,
};

use crate::{
    ActiveCatalogPointerV1, AffectedEntityV1, AffectedEpochCurrentState, AffectedIndexEpochTargets,
    AssignedCommandSequence, AtomicCommandRecordSet, AuditPrincipalV1,
    CapabilityAdministrationOperationV1, CapabilityBootstrapMarkerV1, CapabilityGrantV1,
    CapabilityPermissionKindV1, CapabilityPermissionV1, CapabilityPermissionsV1,
    CapabilityRequestedRecordV1, CapabilityTokenLookupV1, CheckedProjectionSchema,
    CommandWriteSetPlanV1, CommitIntent, CommittedEntityMutationV1, CommittedEntityReferenceV2,
    DeclaredOutcome, DurabilityMode, DurableKeySchemaBindingV1, EntityFieldVisibilityV1,
    EntityMutation, EntityObservation, EntityPostImage, EntityTarget, EvaluatedCommand,
    EvaluationBudget, ExecutablePlanRef, ExpectedEntityState, IdempotencyKeyDigest,
    OutboxDestinationIdV1, OutboxRetryMetadataV1, OutboxSafeErrorV1, PartitionIndexTarget,
    PartitionScopeV1, PreEvaluationCommitContext, ReadSnapshot, ScopedPartitionV1, SnapshotRequest,
    StoredAdmittedProvenanceClaimsV1, StoredCapabilityAdministrationV1, StoredCapabilityRecordV1,
    StoredCatalogAdministrationV1, StoredCommitRecordV1, StoredContractBundleV1,
    StoredDurableEventV1, StoredEntityRecordV1, StoredIndexEntryV1, StoredIndexEntryV2,
    StoredIndexEpochV1, StoredOutboxStatusV1, StoredOutcomeV1, StoredPendingAdmissionV1,
    StoredProjectionApplyV1, StoredProjectionControlV1, StoredProjectionStateV1,
    StoredProvenanceRecordV1, StoredReadDependenciesV1, StoredServiceAuditRecordV1,
};

use crate::command_write_set_upper_bound_v1;

pub(super) fn uuid_v7(fill: u8) -> [u8; 16] {
    let mut bytes = [fill; 16];
    bytes[6] = 0x70 | (fill & 0x0f);
    bytes[8] = 0x80 | (fill & 0x3f);
    bytes
}

pub(super) fn database_id() -> DatabaseId {
    DatabaseId::from_bytes(uuid_v7(0x11)).expect("database ID")
}

pub(super) fn capability_id() -> CapabilityId {
    CapabilityId::from_bytes(uuid_v7(0x12)).expect("capability ID")
}

pub(super) fn request_id() -> RequestId {
    RequestId::from_bytes(uuid_v7(0x13)).expect("request ID")
}

pub(super) fn provenance_id() -> ProvenanceId {
    ProvenanceId::from_bytes(uuid_v7(0x14)).expect("provenance ID")
}

pub(super) fn lineage() -> ContractLineage {
    ContractLineage::new("codec-sample").expect("lineage")
}

pub(super) fn plan() -> ExecutablePlanRef {
    ExecutablePlanRef::new(
        lineage(),
        ContractVersion::new(1).expect("contract version"),
        ContractBundleHash::from_bytes([0x21; 32]),
        CommandId::first(),
        PlanHash::from_bytes([0x22; 32]),
    )
}

pub(super) fn actor() -> AdmittedActorContext {
    AdmittedActorContext::new(
        ActorId::new("codec-principal").expect("principal"),
        ActorKind::Human,
        TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant")),
        None,
    )
}

pub(super) fn audit_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        actor().principal_id().clone(),
        ActorKind::Human,
        capability_id(),
        NonZeroU64::MIN,
    )
}

pub(super) fn canonical_record(byte: u8) -> CanonicalRecord {
    CanonicalRecord::new(vec![
        (FieldId::first(), CanonicalValue::U64(u64::from(byte))),
        (
            FieldId::new(2).expect("field two"),
            CanonicalValue::bytes(vec![byte, byte.wrapping_add(1)]).expect("bytes"),
        ),
    ])
    .expect("canonical record")
}

pub(super) fn entity_target() -> EntityTarget {
    let entity_type = EntityTypeId::first();
    let mut key = EntityKeyBuilder::new(entity_type);
    key.push_u64(7).expect("entity key component");
    EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("entity target")
}

pub(super) fn partition_key() -> PartitionKey {
    let mut key = PartitionKeyBuilder::new(AggregateTypeId::first());
    key.push_str("partition-a").expect("partition component");
    key.finish().expect("partition key")
}

pub(super) fn identity() -> crate::IdempotencyIdentity {
    let plan = plan();
    let actor = actor();
    crate::IdempotencyIdentity::new(
        database_id(),
        Environment::new("test").expect("environment"),
        actor.tenant_scope().clone(),
        actor.principal_id().clone(),
        plan.contract_lineage().clone(),
        plan.command_id(),
        IdempotencyKeyDigest::from_hmac_bytes(
            DigestKeyId::new(1).expect("digest key ID"),
            [0x31; 32],
        ),
    )
}

pub(super) fn pending() -> StoredPendingAdmissionV1 {
    pending_for_request(request_id())
}

fn pending_for_request(request_id: RequestId) -> StoredPendingAdmissionV1 {
    pending_for_request_with_causation(request_id, None)
}

fn pending_for_request_with_causation(
    request_id: RequestId,
    causation: Option<crate::StoredCommandCausationV1>,
) -> StoredPendingAdmissionV1 {
    StoredPendingAdmissionV1::new_with_causation(
        identity(),
        CanonicalInputHash::from_bytes([0x32; 32]),
        request_id,
        plan(),
        LogicalTime::new(Timestamp::new(42, 7).expect("logical time")),
        actor(),
        partition_key(),
        StoredAdmittedProvenanceClaimsV1::new(
            None,
            None,
            None,
            Some(ApprovalId::new("approval-a").expect("approval")),
        )
        .expect("claims"),
        causation,
    )
    .expect("pending")
}

pub(super) fn commit_intent() -> CommitIntent {
    commit_intent_for(request_id(), provenance_id())
}

fn commit_intent_for(request_id: RequestId, provenance_id: ProvenanceId) -> CommitIntent {
    commit_intent_for_causation(request_id, provenance_id, None)
}

fn commit_intent_for_causation(
    request_id: RequestId,
    provenance_id: ProvenanceId,
    causation: Option<crate::StoredCommandCausationV1>,
) -> CommitIntent {
    let plan = plan();
    let target = entity_target();
    let snapshot_request =
        SnapshotRequest::new(plan.clone(), vec![target.clone()], Vec::new(), Vec::new())
            .expect("snapshot request");
    let snapshot = ReadSnapshot::new(
        &snapshot_request,
        None,
        vec![EntityObservation::Absent(target.clone())],
        Vec::new(),
        Vec::new(),
    )
    .expect("snapshot");
    let outcome =
        DeclaredOutcome::new(OutcomeId::first(), canonical_record(0x41)).expect("declared outcome");
    let evaluated = EvaluatedCommand::new(
        &snapshot,
        vec![EntityMutation::Create(
            EntityPostImage::new(
                target.clone(),
                plan.contract_version(),
                canonical_record(0x42),
            )
            .expect("entity post image"),
        )],
        vec![
            crate::EventIntent::new(EventTypeId::first(), canonical_record(0x43))
                .expect("event intent"),
        ],
        outcome.clone(),
        EvaluationBudget::v1(),
    )
    .expect("evaluated command");
    let pending = pending_for_request_with_causation(request_id, causation);
    let partition_hash = hash_partition_key(pending.partition_key().as_bytes());
    let context = PreEvaluationCommitContext::new(pending.clone(), partition_hash, Vec::new())
        .expect("pre-evaluation context");
    CommitIntent::new(context, evaluated, provenance_id).expect("commit intent")
}

pub(super) fn atomic_record_set() -> AtomicCommandRecordSet {
    atomic_record_set_at(CommitSequence::first(), request_id(), provenance_id())
}

pub(super) fn atomic_record_set_at(
    sequence: CommitSequence,
    request_id: RequestId,
    provenance_id: ProvenanceId,
) -> AtomicCommandRecordSet {
    atomic_record_set_at_with_causation(sequence, request_id, provenance_id, None)
}

pub(super) fn atomic_record_set_at_with_causation(
    sequence: CommitSequence,
    request_id: RequestId,
    provenance_id: ProvenanceId,
    causation: Option<crate::StoredCommandCausationV1>,
) -> AtomicCommandRecordSet {
    let intent = commit_intent_for_causation(request_id, provenance_id, causation);
    let plan = intent.evaluated().plan().clone();
    let target = intent.evaluated().mutations()[0]
        .post_image()
        .target()
        .clone();
    let outcome = intent.evaluated().outcome().clone();
    let pending = intent.pending().clone();
    let partition_hash = intent.partition_hash();
    let entity = StoredEntityRecordV1::new(
        target,
        EntityVersion::first(),
        plan.contract_version(),
        DurableKeySchemaBindingV1::from_plan(&plan),
        canonical_record(0x42),
    )
    .expect("entity record");
    let mutations = vec![
        CommittedEntityMutationV1::new(ExpectedEntityState::Absent, entity)
            .expect("committed mutation"),
    ];
    let event_id = EventId::new(sequence, 0);
    let event_hash =
        crate::derive_event_hash_v1(event_id, EventTypeId::first(), &canonical_record(0x43))
            .expect("event hash");
    let events = vec![
        StoredDurableEventV1::new(
            event_id,
            EventTypeId::first(),
            canonical_record(0x43),
            event_hash,
        )
        .expect("durable event"),
    ];
    let event_ids = vec![event_id];
    let stored_outcome = StoredOutcomeV1::new_with_causation(
        identity(),
        sequence,
        request_id,
        plan.clone(),
        CanonicalInputHash::from_bytes([0x32; 32]),
        actor(),
        pending.logical_time(),
        pending.partition_key().clone(),
        partition_hash,
        Vec::new(),
        outcome.clone(),
        pending.provenance_claims().clone(),
        provenance_id,
        DurabilityMode::Memory,
        causation,
    )
    .expect("stored outcome");
    let affected = mutations
        .iter()
        .map(|value| AffectedEntityV1::from_record(value.post_image()))
        .collect();
    let provenance = StoredProvenanceRecordV1::new_with_causation(
        provenance_id,
        sequence,
        identity(),
        request_id,
        plan.clone(),
        CanonicalInputHash::from_bytes([0x32; 32]),
        actor(),
        pending.logical_time(),
        partition_hash,
        Vec::new(),
        outcome.outcome_id(),
        affected,
        event_ids.clone(),
        pending.provenance_claims().clone(),
        causation,
    )
    .expect("provenance");
    let read_dependencies =
        StoredReadDependenciesV1::from_live(intent.evaluated().read_dependencies())
            .expect("stored read dependencies");
    let commit = StoredCommitRecordV1::new(
        sequence,
        request_id,
        plan,
        CanonicalInputHash::from_bytes([0x32; 32]),
        actor(),
        pending.logical_time(),
        partition_hash,
        Vec::new(),
        read_dependencies,
        mutations
            .iter()
            .map(CommittedEntityReferenceV2::from_mutation)
            .collect::<Result<Vec<_>, _>>()
            .expect("entity references"),
        events.clone(),
        outcome,
        provenance_id,
        event_ids,
        DurabilityMode::Memory,
    )
    .expect("commit");
    let affected_targets = AffectedIndexEpochTargets::new(Vec::new()).expect("affected targets");
    let affected_current =
        AffectedEpochCurrentState::new(&affected_targets, Vec::new()).expect("affected state");
    let encoded_upper_bound =
        match command_write_set_upper_bound_v1(&intent, &[], &[]).expect("encoded upper bound") {
            crate::EncodedWriteSetUpperBoundResultV1::Fits(bound) => bound,
            crate::EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_) => {
                panic!("small sample must fit the aggregate cap")
            }
        };
    let write_plan = CommandWriteSetPlanV1::new(
        &intent,
        affected_targets,
        affected_current,
        Vec::new(),
        Vec::new(),
        encoded_upper_bound,
    )
    .expect("write plan");
    AtomicCommandRecordSet::new(
        AssignedCommandSequence::from_assigned(sequence),
        mutations,
        write_plan,
        stored_outcome,
        provenance,
        commit,
    )
    .expect("atomic record set")
}

pub(super) fn index_records() -> (StoredIndexEntryV2, StoredIndexEpochV1) {
    let plan = plan();
    let index_id = IndexId::first();
    let mut index_key = IndexEntryKeyBuilder::new(index_id);
    index_key.push_str("group-a").expect("index component");
    let index_key = index_key
        .finish(entity_target().key().clone())
        .expect("index key");
    let index_binding = crate::DurableIndexSchemaBindingV1::new(
        plan.contract_lineage().clone(),
        entity_target().entity_type_id(),
        index_id,
        crate::IndexLayoutEpoch::new(std::num::NonZeroU64::MIN),
    );
    let entry = StoredIndexEntryV2::new(
        index_key,
        index_binding,
        canonical_record(0x44),
        partition_key(),
    )
    .expect("index entry");
    let epoch = StoredIndexEpochV1::new(
        PartitionIndexTarget::new(partition_key(), index_id),
        DurableKeySchemaBindingV1::from_plan(&plan),
        IndexEpoch::first(),
    );
    (entry, epoch)
}

pub(super) fn legacy_index_record() -> StoredIndexEntryV1 {
    let plan = plan();
    let (current, _) = index_records();
    StoredIndexEntryV1::new(
        current.key().clone(),
        DurableKeySchemaBindingV1::from_plan(&plan),
        current.covered_values().clone(),
    )
    .expect("legacy index entry")
}

pub(super) fn legacy_index_epoch() -> crate::LegacyStoredIndexEpochV1 {
    let plan = plan();
    let index_id = IndexId::first();
    let mut prefix = crate::IndexRangePrefixBuilder::new(index_id);
    prefix.push_str("group-a").expect("prefix component");
    crate::LegacyStoredIndexEpochV1::new(
        crate::StructurallyDecodedIndexRangePrefixV1::from_live(&prefix.finish()),
        DurableKeySchemaBindingV1::from_plan(&plan),
        IndexEpoch::first(),
    )
}

pub(super) fn catalog_records() -> (
    StoredContractBundleV1,
    ActiveCatalogPointerV1,
    StoredCatalogAdministrationV1,
) {
    let bundle = StoredContractBundleV1::new(
        lineage(),
        ContractVersion::new(1).expect("contract version"),
        ContractBundleHash::from_bytes([0x51; 32]),
        b"compiled-bundle-v1".to_vec(),
    )
    .expect("bundle");
    let active = ActiveCatalogPointerV1::from_bundle(&bundle);
    let administration = StoredCatalogAdministrationV1::from_stored_parts(
        AdministrationSequence::first(),
        request_id(),
        Timestamp::new(50, 5).expect("timestamp"),
        audit_principal(),
        None,
        active.clone(),
        Some(ApprovalId::new("catalog-approval").expect("approval")),
    );
    (bundle, active, administration)
}

pub(super) fn capability_records() -> (
    StoredCapabilityRecordV1,
    CapabilityTokenLookupV1,
    CapabilityBootstrapMarkerV1,
    StoredCapabilityAdministrationV1,
) {
    let mut permission_values = vec![
        CapabilityPermissionV1::ExplainCommand(lineage(), CommandId::first()),
        CapabilityPermissionV1::InvokeCommand(lineage(), CommandId::first()),
        CapabilityPermissionV1::ReadEntity(lineage(), EntityTypeId::first()),
        CapabilityPermissionV1::ScanIndex(lineage(), IndexId::first()),
        CapabilityPermissionV1::QueryProjection(lineage(), ProjectionId::first()),
        CapabilityPermissionV1::ReadProjectionStatus(lineage(), ProjectionId::first()),
    ];
    for kind in [
        CapabilityPermissionKindV1::ValidateContract,
        CapabilityPermissionKindV1::ReadContract,
        CapabilityPermissionKindV1::DeployContract,
        CapabilityPermissionKindV1::ReadCommit,
        CapabilityPermissionKindV1::ScanCommits,
        CapabilityPermissionKindV1::SubscribeCommits,
        CapabilityPermissionKindV1::ReadProvenance,
        CapabilityPermissionKindV1::InspectOutbox,
        CapabilityPermissionKindV1::ReadHealth,
        CapabilityPermissionKindV1::ReadStatistics,
        CapabilityPermissionKindV1::CreateCapability,
        CapabilityPermissionKindV1::RevokeCapability,
        CapabilityPermissionKindV1::AdministerCapabilities,
    ] {
        permission_values.push(
            CapabilityPermissionV1::unparameterized(kind).expect("unparameterized permission"),
        );
    }
    let permissions = CapabilityPermissionsV1::new(permission_values).expect("permission set");
    let partition_scope =
        PartitionScopeV1::explicit(vec![ScopedPartitionV1::new(lineage(), partition_key())])
            .expect("partition scope");
    let visibility = EntityFieldVisibilityV1::new(
        lineage(),
        EntityTypeId::first(),
        vec![FieldId::first(), FieldId::new(2).expect("field two")],
    )
    .expect("field visibility");
    let grant = CapabilityGrantV1::new(
        actor().tenant_scope().clone(),
        partition_scope,
        permissions,
        vec![visibility],
        NonZeroU16::new(100).expect("scan rows"),
        vec![CapabilityPermissionKindV1::InvokeCommand],
    )
    .expect("capability grant");
    let requested = CapabilityRequestedRecordV1::new(
        database_id(),
        Environment::new("test").expect("environment"),
        actor().principal_id().clone(),
        ActorKind::Human,
        NonZeroU32::new(60).expect("duration"),
        vec![Audience::new("riffdb-test").expect("audience")],
        grant,
    )
    .expect("requested capability");
    let digest = CapabilityTokenDigest::from_hmac_bytes(
        DigestKeyId::new(1).expect("digest key ID"),
        [0x61; 32],
    );
    let issued_at = Timestamp::new(1_000, 9).expect("issued timestamp");
    let expires_at = Timestamp::new(1_060, 9).expect("expiry timestamp");
    let record = StoredCapabilityRecordV1::active(
        capability_id(),
        digest,
        requested,
        issued_at,
        expires_at,
        AdministrationSequence::first(),
        request_id(),
    )
    .expect("active capability");
    let lookup = CapabilityTokenLookupV1::new(capability_id());
    let marker = CapabilityBootstrapMarkerV1::new(
        database_id(),
        capability_id(),
        AdministrationSequence::first(),
    );
    let administration = StoredCapabilityAdministrationV1::new(
        AdministrationSequence::first(),
        request_id(),
        CapabilityAdministrationOperationV1::Create,
        issued_at,
        Some(audit_principal()),
        capability_id(),
        NonZeroU64::MIN,
        Some(ApprovalId::new("capability-approval").expect("approval")),
        None,
    )
    .expect("capability administration");
    (record, lookup, marker, administration)
}

pub(super) fn capability_record_with_migration_authority() -> StoredCapabilityRecordV1 {
    let (base, _, _, _) = capability_records();
    let mut permissions = base.grant().permissions().as_slice().to_vec();
    permissions.extend([
        CapabilityPermissionV1::MigrateContract(
            ContractLineage::new("accounts").expect("migration lineage"),
        ),
        CapabilityPermissionV1::MigrateContract(
            ContractLineage::new("ticketdesk").expect("migration lineage"),
        ),
    ]);
    let permissions = CapabilityPermissionsV1::new(permissions).expect("migration permissions");
    let mut approval_required = base.grant().approval_required().to_vec();
    approval_required.push(CapabilityPermissionKindV1::MigrateContract);
    let grant = CapabilityGrantV1::new(
        base.grant().tenant_scope().clone(),
        base.grant().partition_scope().clone(),
        permissions,
        base.grant().field_visibility().to_vec(),
        base.grant().max_scan_rows(),
        approval_required,
    )
    .expect("migration grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("migration capability")
}

pub(super) fn capability_record_with_installation_authority() -> StoredCapabilityRecordV1 {
    let (base, _, _, _) = capability_records();
    let mut permissions = base.grant().permissions().as_slice().to_vec();
    permissions.push(CapabilityPermissionV1::InstallApplication(
        ContractLineage::new("ticketdesk").expect("installation lineage"),
    ));
    let permissions = CapabilityPermissionsV1::new(permissions).expect("installation permissions");
    let mut approval_required = base.grant().approval_required().to_vec();
    approval_required.push(CapabilityPermissionKindV1::InstallApplication);
    let grant = CapabilityGrantV1::new(
        base.grant().tenant_scope().clone(),
        base.grant().partition_scope().clone(),
        permissions,
        base.grant().field_visibility().to_vec(),
        base.grant().max_scan_rows(),
        approval_required,
    )
    .expect("installation grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("installation capability")
}

pub(super) fn capability_record_with_row_policy_authority() -> StoredCapabilityRecordV1 {
    let (base, _, _, _) = capability_records();
    let role_hash = ApplicationRoleHash::from_bytes([0x42; 32]);
    let mut permissions = base.grant().permissions().as_slice().to_vec();
    permissions.push(CapabilityPermissionV1::ApplicationRoleIdentity(role_hash));
    let permissions = CapabilityPermissionsV1::new(permissions).expect("policy permissions");
    let grant = CapabilityGrantV1::new(
        base.grant().tenant_scope().clone(),
        base.grant().partition_scope().clone(),
        permissions,
        base.grant().field_visibility().to_vec(),
        base.grant().max_scan_rows(),
        base.grant().approval_required().to_vec(),
    )
    .expect("base policy grant")
    .with_row_policy(
        CapabilityRowPolicyGrantV1::new(
            role_hash,
            CapabilityPrincipalFactsV1::empty(),
            vec![
                CapabilityRowPolicyBindingV1::new(
                    ContractLineage::new("ticketdesk").expect("policy lineage"),
                    RowPolicyName::new("TicketVisible").expect("policy name"),
                    EntityTypeId::first(),
                    vec![
                        CapabilityRowPolicyOperationV1::Read,
                        CapabilityRowPolicyOperationV1::Update,
                    ],
                )
                .expect("policy binding"),
            ],
        )
        .expect("policy extension"),
    )
    .expect("policy grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("row-policy capability")
}

pub(super) fn capability_record_with_export_authority() -> StoredCapabilityRecordV1 {
    let base = capability_record_with_row_policy_authority();
    let export = CapabilityExportGrantV1::new(vec![
        CapabilityApplicationExportGrantV1::new(
            ContractLineage::new("ticketdesk").expect("export lineage"),
            CapabilityApplicationExportScopeV1::PrincipalFiltered,
            true,
            true,
            true,
            false,
        )
        .expect("export application"),
    ])
    .expect("export extension");
    let grant = base
        .grant()
        .clone()
        .with_export(export)
        .expect("export grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("export capability")
}

/// A record whose grant explicitly names one secret field for reveal
/// (ADR-0118): rides the dedicated V6 extension, never the ordinary list.
pub(super) fn capability_record_with_secret_naming() -> StoredCapabilityRecordV1 {
    let (base, _, _, _) = capability_records();
    let visibility = EntityFieldVisibilityV1::with_secret_fields(
        lineage(),
        EntityTypeId::first(),
        vec![FieldId::first(), FieldId::new(2).expect("field two")],
        vec![FieldId::new(7).expect("secret field")],
    )
    .expect("secret naming");
    let grant = CapabilityGrantV1::new(
        base.grant().tenant_scope().clone(),
        base.grant().partition_scope().clone(),
        base.grant().permissions().clone(),
        vec![visibility],
        base.grant().max_scan_rows(),
        base.grant().approval_required().to_vec(),
    )
    .expect("secret grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("secret capability")
}

pub(super) fn capability_record_with_reimport_authority() -> StoredCapabilityRecordV1 {
    let base = capability_record_with_row_policy_authority();
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        base.grant().permissions().clone(),
        base.grant().field_visibility().to_vec(),
        base.grant().max_scan_rows(),
        base.grant().approval_required().to_vec(),
    )
    .expect("reimport base grant")
    .with_row_policy(
        base.grant()
            .internal_row_policy()
            .expect("row policy")
            .clone(),
    )
    .expect("reimport row policy")
    .with_reimport(CapabilityApplicationReimportGrantV1::new(
        ContractLineage::new("ticketdesk").expect("lineage"),
        ApplicationInstallationCampaignId::from_bytes(uuid_v7(0x52)).expect("campaign"),
        ApplicationPortabilityManifestHash::from_bytes([0x53; 32]),
        CapabilityApplicationReimportScopeV1::WholeApplication,
    ))
    .expect("reimport grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("reimport capability")
}

pub(super) fn capability_record_with_vector_inspection() -> StoredCapabilityRecordV1 {
    let (base, _, _, _) = capability_records();
    let role = ApplicationRoleHash::from_bytes([0x61; 32]);
    let mut permissions = base.grant().permissions().as_slice().to_vec();
    permissions.extend([
        CapabilityPermissionV1::ApplicationRoleIdentity(role),
        CapabilityPermissionV1::unparameterized(CapabilityPermissionKindV1::InspectVectorState)
            .expect("vector inspection permission"),
    ]);
    let grant = CapabilityGrantV1::new(
        base.grant().tenant_scope().clone(),
        base.grant().partition_scope().clone(),
        CapabilityPermissionsV1::new(permissions).expect("vector inspection permissions"),
        base.grant().field_visibility().to_vec(),
        base.grant().max_scan_rows(),
        base.grant().approval_required().to_vec(),
    )
    .expect("vector inspection base")
    .with_vector_inspection(
        CapabilityVectorInspectionGrantV1::new(
            role,
            vec![CapabilityVectorInspectionTargetV1::new(
                lineage(),
                EntityTypeId::first(),
                FieldId::first(),
                true,
            )],
        )
        .expect("vector inspection extension"),
    )
    .expect("vector inspection grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("vector inspection capability")
}

pub(super) fn capability_record_with_complete_export_authority() -> StoredCapabilityRecordV1 {
    let base = capability_record_with_row_policy_authority();
    let mut permissions = base.grant().permissions().as_slice().to_vec();
    permissions.extend([
        CapabilityPermissionV1::MigrateContract(
            ContractLineage::new("accounts").expect("migration lineage"),
        ),
        CapabilityPermissionV1::InstallApplication(
            ContractLineage::new("ticketdesk").expect("installation lineage"),
        ),
    ]);
    let mut approvals = base.grant().approval_required().to_vec();
    approvals.extend([
        CapabilityPermissionKindV1::MigrateContract,
        CapabilityPermissionKindV1::InstallApplication,
    ]);
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(permissions).expect("combined permissions"),
        base.grant().field_visibility().to_vec(),
        base.grant().max_scan_rows(),
        approvals,
    )
    .expect("combined base grant")
    .with_row_policy(
        base.grant()
            .internal_row_policy()
            .expect("row policy")
            .clone(),
    )
    .expect("combined row policy")
    .with_export(
        CapabilityExportGrantV1::new(vec![
            CapabilityApplicationExportGrantV1::new(
                ContractLineage::new("ticketdesk").expect("export lineage"),
                CapabilityApplicationExportScopeV1::PrincipalFiltered,
                true,
                true,
                true,
                false,
            )
            .expect("principal export"),
            CapabilityApplicationExportGrantV1::new(
                ContractLineage::new("accounts").expect("export lineage"),
                CapabilityApplicationExportScopeV1::WholeApplication,
                false,
                true,
                false,
                true,
            )
            .expect("whole export"),
        ])
        .expect("combined export extension"),
    )
    .expect("combined export grant");
    StoredCapabilityRecordV1::from_stored_parts(
        base.capability_id(),
        base.revision(),
        base.token_digest(),
        base.database_id(),
        base.environment().clone(),
        base.principal_id().clone(),
        base.actor_kind(),
        base.audiences().to_vec(),
        base.issued_at(),
        base.expires_at(),
        base.creation_sequence(),
        base.creation_request_id(),
        grant,
        base.lifecycle().clone(),
    )
    .expect("combined export capability")
}

pub(super) fn service_audit_record() -> StoredServiceAuditRecordV1 {
    let targets = ServiceAuditTargetsV1::new([
        ServiceAuditTargetV1::ContractLineage(lineage()),
        ServiceAuditTargetV1::ContractVersion {
            lineage: lineage(),
            version: ContractVersion::new(1).expect("contract version"),
        },
        ServiceAuditTargetV1::EntityType {
            lineage: lineage(),
            entity_type_id: EntityTypeId::first(),
        },
        ServiceAuditTargetV1::Command {
            lineage: lineage(),
            command_id: CommandId::first(),
        },
        ServiceAuditTargetV1::Projection {
            lineage: lineage(),
            projection_id: ProjectionId::first(),
        },
        ServiceAuditTargetV1::Index {
            lineage: lineage(),
            index_id: IndexId::first(),
        },
        ServiceAuditTargetV1::Commit(CommitSequence::first()),
        ServiceAuditTargetV1::Provenance(provenance_id()),
        ServiceAuditTargetV1::Capability(capability_id()),
    ])
    .expect("all audit target variants");
    StoredServiceAuditRecordV1::from_stored_parts(
        AdministrationSequence::first(),
        request_id(),
        Timestamp::new(2_000, 3).expect("audit timestamp"),
        ServiceOperationV1::GetEntity,
        ServiceAuditPhaseV1::Started,
        Some(audit_principal()),
        ServiceIngressKindV1::Grpc,
        targets,
        None,
        ServiceAuditLinkV1::None,
    )
    .expect("service audit record")
}

pub(super) fn outbox_status() -> StoredOutboxStatusV1 {
    StoredOutboxStatusV1::pending(
        EventId::new(CommitSequence::first(), 0),
        OutboxRetryMetadataV1::new(
            NonZeroU32::MIN,
            Timestamp::new(3_000, 4).expect("last attempt"),
            Some(Timestamp::new(3_030, 4).expect("next attempt")),
            OutboxDestinationIdV1::new("destination-a").expect("destination"),
            Some(OutboxSafeErrorV1::new("retryable").expect("safe error")),
        ),
    )
}

pub(super) fn projection_records() -> (
    CheckedProjectionSchema,
    StoredProjectionStateV1,
    StoredProjectionApplyV1,
    StoredProjectionControlV1,
) {
    let source = r#"
contract CodecSample version 1 {
  event Source { group: string<32> }
  projection Totals {
    source event Source
    key (group)
    measure total = count()
    frontier transactionally_ordered
  }
}
"#;
    let bundle = compile_contract_source(source).expect("projection contract compiles");
    let schema = CheckedProjectionSchema::new(
        bundle
            .bound_projection_group_schema(ProjectionId::first())
            .expect("projection schema"),
    );
    let generation = ProjectionGeneration::first();
    let group = CanonicalValue::string("group-a").expect("group value");
    let key = schema
        .group_key(generation, &[group])
        .expect("projection group key");
    let measures = CanonicalRecord::new(vec![(FieldId::first(), CanonicalValue::U64(3))])
        .expect("projection measures");
    let state = StoredProjectionStateV1::new(&schema, key, measures, CommitSequence::first())
        .expect("projection state");
    let apply = StoredProjectionApplyV1::new(
        ProjectionApplyKey::new(
            schema.identity().clone(),
            generation,
            CommitSequence::first(),
        ),
        ProjectionApplyHash::from_bytes([0x71; 32]),
    );
    let control = StoredProjectionControlV1::initial(schema.identity().clone());
    (schema, state, apply, control)
}
