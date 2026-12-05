#![allow(dead_code)]

//! Shared real-redb fixtures for command-semantic integration tests.

pub(crate) use std::collections::BTreeMap;
pub(crate) use std::num::{NonZeroU16, NonZeroU64};
pub(crate) use std::path::{Path, PathBuf};
pub(crate) use std::sync::atomic::{AtomicUsize, Ordering};
pub(crate) use std::sync::{Arc, Mutex};
pub(crate) use std::time::{Duration, Instant};

pub(crate) use riffdb_catalog::{
    ValidatedContractBundle, resolve_executable_plan, validate_catalog_history,
};
pub(crate) use riffdb_commit::{
    AdministrationAuditInputView, AdministrationClock, AdministrationClockError, AdmissionClock,
    AdmissionClockError, ApplicationCommitNotificationError, ApplicationCommitNotificationSink,
    CommandExecutionPreparation, CommandRequestControl, CommitTelemetry, CoordinatorDurability,
    CoordinatorWorkloadCapacity, PostEvaluationAuthorizationError, PostEvaluationCommandAuthorizer,
    ProvenanceIdSource, ProvenanceIdSourceError, RunningCommandCoordinator, ServiceUuidV7Source,
    ServiceUuidV7SourceError,
};
pub(crate) use riffdb_conflict::{ConflictManager, ConflictManagerConfig, ShardedConflictManager};
pub(crate) use riffdb_contract_compiler::compile_contract_source;
pub(crate) use riffdb_contract_ir::{CommandPlan, RecordSchema};
pub(crate) use riffdb_idempotency::{
    CommandIdempotencyScopeV1, IdempotencyDigestCandidatesV1, IdempotencyDigestError,
    IdempotencyDigestProvider, IdempotencyInspectionExecutor, prepare_idempotency_lookup,
};
pub(crate) use riffdb_invariant::derive_input_command_facts;
pub(crate) use riffdb_policy::{
    AgentSessionAdmissionPolicy, AuthorizationClock, AuthorizationClockError,
    AuthorizedCommandExecution, CommandExecutionClass, CurrentAuthorizer, Decision,
    NoopAuthorizationTelemetry, OperationRequest, UntrustedInvocationClaims,
};
pub(crate) use riffdb_storage_api::{
    ActiveCatalogPointerV1, AuditPrincipalV1, AuthoritativePointReader, CatalogActivationIntentV1,
    CatalogActivationResult, CatalogAdministrationRepository, EvidencePageLimit, ExecutablePlanRef,
    IdempotencyKeyDigest, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, StartupValidationInputs, StructuralEvidenceCursor,
    StructuralEvidenceOpen, StructuralEvidencePage, StructuralEvidenceSession,
};
pub(crate) use riffdb_storage_redb::{
    RedbDormantPorts, RedbOperationalPorts, RedbStore, RedbTestController,
};
pub(crate) use riffdb_testkit::authorization::{
    AuthorizationFixture, AuthorizationFixtureConfig, AuthorizationFixtureTimes,
};
pub(crate) use riffdb_testkit::scratch::ScratchDir;
pub(crate) use riffdb_types::{
    ActorId, ActorKind, ApprovalId, Audience, CanonicalList, CanonicalRecord, CanonicalValue,
    CapabilityGrantV1, CapabilityId, CapabilityPermissionV1, CapabilityPermissionsV1,
    CommitSequence, ContractLineage, DatabaseId, Decimal, DecimalSpec, DigestKeyId,
    EntityKeyBuilder, EntityTypeId, EntityVersion, Environment, FieldId, IdempotencyKey,
    PartitionKey, PartitionScopeV1, ProvenanceId, RequestId, ServiceAuditLinkV1,
    ServiceAuditPhaseV1, ServiceAuditTargetsV1, ServiceIngressKindV1, ServiceOperationV1,
    TenantScope, Timestamp,
};

const BUDGET_SOURCE: &str = include_str!("../../contracts/examples/budget.riff");
const UNIQUE_SOURCE: &str = r#"
contract UniqueUsers version 1 {
  entity Organization {
    key (organization_id: uuid)
  }
  entity User {
    key (organization_id: uuid, user_id: uuid)
    field email: string<128>
    unique user_email (organization_id, email)
    delete_policy no_inbound
  }
  entity Tag {
    key (organization_id: uuid, tag_id: uuid)
    field label: string<128>
  }
  aggregate Users {
    root Organization
    child User
    child Tag
    partition_by organization_id
    conflict_key (organization_id)
  }
  command CreateOrganization {
    input idempotency_key: string<128>
    input organization_id: uuid
    idempotency_key idempotency_key
    create Organization(organization_id) as organization
      else OrganizationExists { organization_id: organization_id }
    return Created { organization: organization }
  }
  command CreateUser {
    input idempotency_key: string<128>
    input organization_id: uuid
    input user_id: uuid
    input email: string<128>
    idempotency_key idempotency_key
    read Organization(organization_id) as organization
      else OrganizationMissing { organization_id: organization_id }
    create User(organization_id, user_id) as user
      else UserExists { user_id: user_id }
    set user.email = email
    return Created { user: user }
  }
  command ChangeEmail {
    input idempotency_key: string<128>
    input organization_id: uuid
    input user_id: uuid
    input email: string<128>
    idempotency_key idempotency_key
    mutate User(organization_id, user_id) as user
      else UserMissing { user_id: user_id }
    overwrite user.email = email
    return Changed { user: user }
  }
  bulk command DeleteUsers {
    input idempotency_key: string<128>
    input organization_id: uuid
    input user_ids: list<uuid, 1..8>
    idempotency_key idempotency_key
    for user_id in user_ids {
      delete User(organization_id, user_id) as user
        else DeleteUserMissing { user_id: user_id }
    }
    return UsersDeleted {}
  }
  bulk command RelabelUser {
    input idempotency_key: string<128>
    input organization_id: uuid
    input user_id: uuid
    input tags: list<Tag, 1..8>
    idempotency_key idempotency_key
    mutate User(organization_id, user_id) as user
      else RelabelUserMissing { user_id: user_id }
    for tag in tags {
      create Tag(organization_id, tag.tag_id) as stored_tag else TagExists {}
      set stored_tag.label = tag.label
      overwrite user.email = tag.label
    }
    return Relabeled {}
  }
}
"#;
const BULK_ROWS_SOURCE: &str = r#"
contract BulkRowsRecovery version 1 {
  entity Row {
    key (tenant_id: uuid, row_id: uuid)
    field value: i64
    delete_policy cascade {
      relationship Child.row using Child.by_row maximum 1
    }
  }
  entity Child {
    key (tenant_id: uuid, row_id: uuid, child_id: uuid)
    index by_row (tenant_id, row_id)
    reference row (tenant_id, row_id) -> Row(tenant_id, row_id)
    delete_policy no_inbound
  }
  entity SharedPartition {
    key (tenant_id: uuid)
    field revision: u64
  }
  entity SharedItem {
    key (tenant_id: uuid, item_id: uuid)
    field revision: u64
  }
  event RowWritten { row_id: uuid value: i64 }
  event RowDeleted { row_id: uuid }
  aggregate Rows {
    root Row
    child Child
    partition_by tenant_id
    conflict_key (tenant_id, row_id)
  }
  aggregate SharedItems {
    root SharedPartition
    child SharedItem
    partition_by tenant_id
    conflict_key (tenant_id)
  }
  bulk command PutRows {
    input request_id: uuid
    input rows: list<Row, 1..8>
    idempotency_key request_id
    for row in rows {
      create Row(row.tenant_id, row.row_id) as stored else Exists {}
      create Child(row.tenant_id, row.row_id, row.row_id) as stored_child else Exists {}
      set stored.value = row.value
      emit RowWritten { row_id: row.row_id, value: stored.value }
    }
    return Written {}
  }
  bulk command InitRows {
    input request_id: uuid
    input rows: list<Row, 1..8>
    idempotency_key request_id
    for row in rows {
      init_or_mutate Row(row.tenant_id, row.row_id) as stored initialize {
        value: 0,
      }
      init_or_mutate Child(row.tenant_id, row.row_id, row.row_id)
        as stored_child initialize {}
      overwrite stored.value = row.value
      emit RowWritten { row_id: row.row_id, value: stored.value }
    }
    return Written {}
  }
  bulk command DecideRows {
    input request_id: uuid
    input rows: list<Row, 1..8>
    idempotency_key request_id
    for row in rows {
      observe_or_initialize Row(row.tenant_id, row.row_id) as stored initialize {
        value: 0,
      }
      decide stored {
        when stored.value == row.value => no_effect
        when stored.value >= 0 => apply {
          overwrite stored.value = row.value
          emit RowWritten { row_id: row.row_id, value: stored.value }
        }
        else => reject NegativeCurrentValue { row_id: row.row_id }
      }
    }
    return Written {}
  }
  bulk command InitSharedItems {
    input request_id: uuid
    input tenant_id: uuid
    input item_ids: list<uuid, 1..8>
    idempotency_key request_id
    init_or_mutate SharedPartition(tenant_id) as partition initialize {
      revision: 0,
    }
    for item_id in item_ids {
      init_or_mutate SharedItem(tenant_id, item_id) as item initialize {
        revision: 0,
      }
      set item.revision = item.revision + 1
    }
    set partition.revision = partition.revision + 1
    return SharedItemsInitialized { revision: partition.revision }
  }
  bulk command PutManyItems {
    input request_id: uuid
    input tenant_id: uuid
    input items: list<SharedItem, 1..1000> aggregate_bytes <= 1048576
    idempotency_key request_id
    mutate SharedPartition(tenant_id) as partition else SharedPartitionMissing {}
    for item in items {
      create SharedItem(tenant_id, item.item_id) as stored else Exists {}
      set stored.revision = item.revision
    }
    set partition.revision = partition.revision + 1
    return ManyWritten { revision: partition.revision }
  }
  bulk command DeleteRows {
    input request_id: uuid
    input tenant_id: uuid
    input row_ids: list<uuid, 1..8>
    idempotency_key request_id
    for row_id in row_ids {
      delete Row(tenant_id, row_id) as stored else Missing {}
        cascade CascadeLimitExceeded {}
      emit RowDeleted { row_id: row_id }
    }
    return Deleted {}
  }
  command PutExtraChild {
    input request_id: uuid
    input tenant_id: uuid
    input row_id: uuid
    input child_id: uuid
    idempotency_key request_id
    read Row(tenant_id, row_id) as stored else Missing {}
    create Child(tenant_id, row_id, child_id) as stored_child else Exists {}
    return ExtraChildCreated {}
  }
  command ConsumeChild {
    input request_id: uuid
    input tenant_id: uuid
    input row_id: uuid
    input child_id: uuid
    idempotency_key request_id
    delete Child(tenant_id, row_id, child_id) as consumed else ChildMissing {}
    return ChildConsumed { child_id: consumed.child_id }
  }
}
"#;
/// Creates one `PutSingletonItems` command declaring
/// `SINGLETON_ITEM_COUNT` SharedItem creates and one SharedPartition
/// initialization. Every binding derives the SharedItems conflict key
/// `(tenant_id)`, so the command declares 301 identical conflict derivations
/// that deduplicate to one (ADR-0177 decision 2).
pub(crate) const SINGLETON_ITEM_COUNT: usize = 300;

fn bulk_rows_source() -> String {
    let mut command = String::from(
        "  command PutSingletonItems {\n    input request_id: uuid\n    input tenant_id: uuid\n",
    );
    for index in 0..SINGLETON_ITEM_COUNT {
        command.push_str(&format!("    input item_{index}: uuid\n"));
    }
    command.push_str(
        "    idempotency_key request_id\n    init_or_mutate SharedPartition(tenant_id) as partition initialize {\n      revision: 0,\n    }\n",
    );
    for index in 0..SINGLETON_ITEM_COUNT {
        command.push_str(&format!(
            "    create SharedItem(tenant_id, item_{index}) as stored_{index} else Exists {{}}\n"
        ));
    }
    for index in 0..SINGLETON_ITEM_COUNT {
        command.push_str(&format!("    set stored_{index}.revision = 1\n"));
    }
    command.push_str(
        "    set partition.revision = partition.revision + 1\n    return SingletonsWritten { revision: partition.revision }\n  }\n}\n",
    );
    let body = BULK_ROWS_SOURCE
        .trim_end()
        .strip_suffix('}')
        .expect("bulk rows contract closes");
    format!("{body}{command}")
}

const FRAMEWORK_PROFILE_SOURCE: &str =
    include_str!("../../fixtures/adapters/framework-profile/riffdb/contract.riff");
const PRINCIPAL: &str = "command-semantics-agent";
const CALLER_KEY: &str = "command-semantics-idempotency-key";
pub(crate) const ORGANIZATION_ID: [u8; 16] = [0x31; 16];
pub(crate) const FISCAL_YEAR: i64 = 2026;
const ENVIRONMENT: &str = "integration";

struct StartedCommandAuditInput {
    request_id: RequestId,
    principal_id: ActorId,
    capability_id: CapabilityId,
    capability_revision: NonZeroU64,
    targets: ServiceAuditTargetsV1,
}

impl StartedCommandAuditInput {
    fn new(request_id: RequestId) -> Self {
        Self {
            request_id,
            principal_id: ActorId::new(PRINCIPAL).expect("bounded principal"),
            capability_id: CapabilityId::from_bytes(uuid_bytes(0xd1)).expect("valid capability ID"),
            capability_revision: NonZeroU64::new(1).expect("nonzero capability revision"),
            targets: ServiceAuditTargetsV1::empty(),
        }
    }
}

impl AdministrationAuditInputView for StartedCommandAuditInput {
    fn request_id(&self) -> &RequestId {
        &self.request_id
    }

    fn operation(&self) -> &ServiceOperationV1 {
        &ServiceOperationV1::ExecuteCommand
    }

    fn phase(&self) -> &ServiceAuditPhaseV1 {
        &ServiceAuditPhaseV1::Started
    }

    fn principal_id(&self) -> &ActorId {
        &self.principal_id
    }

    fn actor_kind(&self) -> &ActorKind {
        &ActorKind::Agent
    }

    fn capability_id(&self) -> &CapabilityId {
        &self.capability_id
    }

    fn capability_revision(&self) -> &NonZeroU64 {
        &self.capability_revision
    }

    fn ingress(&self) -> &ServiceIngressKindV1 {
        &ServiceIngressKindV1::Grpc
    }

    fn targets(&self) -> &ServiceAuditTargetsV1 {
        &self.targets
    }

    fn approval_id(&self) -> Option<&ApprovalId> {
        None
    }

    fn link(&self) -> &ServiceAuditLinkV1 {
        &ServiceAuditLinkV1::None
    }
}

struct FixedPostEvaluationCommandAuthorizer {
    plan: CommandPlan,
    lineage: ContractLineage,
    partition: PartitionKey,
}

impl FixedPostEvaluationCommandAuthorizer {
    fn new(plan: &CommandPlan, lineage: ContractLineage, partition: PartitionKey) -> Self {
        Self {
            plan: plan.clone(),
            lineage,
            partition,
        }
    }
}

impl PostEvaluationCommandAuthorizer for FixedPostEvaluationCommandAuthorizer {
    fn authorize(&self) -> Result<AuthorizedCommandExecution, PostEvaluationAuthorizationError> {
        Ok(authorize_command(
            &self.plan,
            self.lineage.clone(),
            self.partition.clone(),
        ))
    }
}

pub(crate) struct BudgetDatabase {
    pub(crate) path: PathBuf,
    pub(crate) checked_bundle: ValidatedContractBundle,
    pub(crate) target_entity_type: EntityTypeId,
    pub(crate) approved_amount_field: FieldId,
    pub(crate) _scratch: ScratchDir,
}

pub(crate) struct UniqueUserDatabase {
    path: PathBuf,
    checked_bundle: ValidatedContractBundle,
    user_entity_type: EntityTypeId,
    email_field: FieldId,
    _scratch: ScratchDir,
}

struct UniqueCommandAttempt<'a> {
    caller_key: &'a str,
    digest_seed: u8,
    request_seed: u8,
    audited: bool,
}

pub(crate) struct FrameworkProfileDatabase {
    path: PathBuf,
    checked_bundle: ValidatedContractBundle,
    session_entity_type: EntityTypeId,
    session_state_field: FieldId,
    session_digest_field: FieldId,
    _scratch: ScratchDir,
}

pub(crate) struct BulkRowsDatabase {
    path: PathBuf,
    checked_bundle: ValidatedContractBundle,
    row_entity_type: EntityTypeId,
    child_entity_type: EntityTypeId,
    shared_partition_entity_type: EntityTypeId,
    shared_item_entity_type: EntityTypeId,
    _scratch: Option<ScratchDir>,
}

impl BulkRowsDatabase {
    pub(crate) fn create(label: &str) -> Self {
        let scratch = ScratchDir::new(&format!("bulk-recovery-{label}"))
            .expect("create bulk recovery scratch directory");
        let path = scratch.join("db.redb");
        let database = Self::from_path(path, Some(scratch));
        let mut store = RedbStore::open(&database.path).expect("create redb bulk database");
        store
            .initialize_database(database_id())
            .expect("initialize bulk database");
        let mut ports = open_operational(store);
        let stored_bundle = database
            .checked_bundle
            .to_stored()
            .expect("stored checked bulk bundle");
        let activation = ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                stored_bundle.clone(),
                request_id(0x91),
                catalog_principal(),
                timestamp(1_700_000_000),
                None,
            ))
            .expect("activate checked bulk bundle");
        assert!(matches!(
            activation,
            CatalogActivationResult::Activated { active, .. }
                if active == ActiveCatalogPointerV1::from_bundle(&stored_bundle)
        ));
        drop(ports);
        database
    }

    pub(crate) fn attach(path: &Path) -> Self {
        Self::from_path(path.to_path_buf(), None)
    }

    fn from_path(path: PathBuf, scratch: Option<ScratchDir>) -> Self {
        let compiled =
            compile_contract_source(&bulk_rows_source()).expect("bulk recovery contract compiles");
        riffdb_contract_ir::ContractBundle::decode(compiled.canonical_bytes())
            .expect("bulk recovery bundle round trips");
        let checked_bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("bulk recovery bundle passes catalog validation");
        let row_entity_type = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Row")
            .expect("Row entity schema")
            .id();
        let child_entity_type = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Child")
            .expect("Child entity schema")
            .id();
        let shared_partition_entity_type = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "SharedPartition")
            .expect("SharedPartition entity schema")
            .id();
        let shared_item_entity_type = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "SharedItem")
            .expect("SharedItem entity schema")
            .id();
        Self {
            path,
            checked_bundle,
            row_entity_type,
            child_entity_type,
            shared_partition_entity_type,
            shared_item_entity_type,
            _scratch: scratch,
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn open(&self) -> RedbOperationalPorts {
        open_ready_operational(RedbStore::open(&self.path).expect("reopen bulk database"))
    }

    pub(crate) fn open_with_controller(
        &self,
        controller: RedbTestController,
    ) -> RedbOperationalPorts {
        open_ready_operational(
            RedbStore::open_with_test_controller(&self.path, controller)
                .expect("reopen bulk database with test controller"),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_put(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("PutRows");
        let row_schema = self
            .checked_bundle
            .bundle()
            .schema()
            .entity(self.row_entity_type)
            .expect("Row schema")
            .record();
        let rows = row_ids
            .iter()
            .enumerate()
            .map(|(ordinal, row_id)| {
                CanonicalValue::Record(input_record(
                    row_schema,
                    [
                        ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                        ("row_id", CanonicalValue::Uuid(*row_id)),
                        (
                            "value",
                            CanonicalValue::I64(
                                i64::try_from(ordinal + 1).expect("bounded row ordinal"),
                            ),
                        ),
                    ],
                ))
            })
            .collect::<Vec<_>>();
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                (
                    "rows",
                    CanonicalValue::List(CanonicalList::new(rows).expect("bounded row list")),
                ),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_initialized_put(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("InitRows");
        let row_schema = self
            .checked_bundle
            .bundle()
            .schema()
            .entity(self.row_entity_type)
            .expect("Row schema")
            .record();
        let rows = row_ids
            .iter()
            .enumerate()
            .map(|(ordinal, row_id)| {
                CanonicalValue::Record(input_record(
                    row_schema,
                    [
                        ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                        ("row_id", CanonicalValue::Uuid(*row_id)),
                        (
                            "value",
                            CanonicalValue::I64(
                                i64::try_from(ordinal + 1).expect("bounded row ordinal"),
                            ),
                        ),
                    ],
                ))
            })
            .collect::<Vec<_>>();
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                (
                    "rows",
                    CanonicalValue::List(CanonicalList::new(rows).expect("bounded row list")),
                ),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_decision_put(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let values = (1..=row_ids.len())
            .map(|ordinal| i64::try_from(ordinal).expect("bounded row ordinal"))
            .collect::<Vec<_>>();
        self.prepare_decision_put_with_values(
            ports,
            row_ids,
            &values,
            input_request_seed,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_decision_put_with_values(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        values: &[i64],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        assert_eq!(row_ids.len(), values.len());
        let plan = self.command_plan("DecideRows");
        let row_schema = self
            .checked_bundle
            .bundle()
            .schema()
            .entity(self.row_entity_type)
            .expect("Row schema")
            .record();
        let rows = row_ids
            .iter()
            .zip(values)
            .map(|(row_id, value)| {
                CanonicalValue::Record(input_record(
                    row_schema,
                    [
                        ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                        ("row_id", CanonicalValue::Uuid(*row_id)),
                        ("value", CanonicalValue::I64(*value)),
                    ],
                ))
            })
            .collect::<Vec<_>>();
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                (
                    "rows",
                    CanonicalValue::List(CanonicalList::new(rows).expect("bounded row list")),
                ),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_shared_initialized_put(
        &self,
        ports: &RedbOperationalPorts,
        item_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("InitSharedItems");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                (
                    "item_ids",
                    CanonicalValue::List(
                        CanonicalList::new(
                            item_ids.iter().copied().map(CanonicalValue::Uuid).collect(),
                        )
                        .expect("bounded shared item list"),
                    ),
                ),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    /// Prepares `PutSingletonItems`, whose bindings all derive one conflict key.
    pub(crate) fn prepare_singleton_items(
        &self,
        ports: &RedbOperationalPorts,
        item_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        assert_eq!(item_ids.len(), SINGLETON_ITEM_COUNT);
        let plan = self.command_plan("PutSingletonItems");
        let mut by_name = BTreeMap::new();
        by_name.insert(
            "request_id".to_owned(),
            CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
        );
        by_name.insert(
            "tenant_id".to_owned(),
            CanonicalValue::Uuid(ORGANIZATION_ID),
        );
        for (index, item_id) in item_ids.iter().enumerate() {
            by_name.insert(format!("item_{index}"), CanonicalValue::Uuid(*item_id));
        }
        let input = CanonicalRecord::new(
            plan.input()
                .record()
                .fields()
                .iter()
                .map(|field| (field.id(), by_name[field.name()].clone()))
                .collect(),
        )
        .expect("canonical singleton input");
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    /// The single declared conflict key of `PutSingletonItems` after
    /// deduplication, and how many keys it declared before.
    pub(crate) fn singleton_declared_conflict_keys(
        &self,
        preparation_input: &[[u8; 16]],
    ) -> (usize, usize) {
        let plan = self.command_plan("PutSingletonItems");
        let mut by_name = BTreeMap::new();
        by_name.insert("request_id".to_owned(), CanonicalValue::Uuid(uuid_bytes(1)));
        by_name.insert(
            "tenant_id".to_owned(),
            CanonicalValue::Uuid(ORGANIZATION_ID),
        );
        for (index, item_id) in preparation_input.iter().enumerate() {
            by_name.insert(format!("item_{index}"), CanonicalValue::Uuid(*item_id));
        }
        let input = CanonicalRecord::new(
            plan.input()
                .record()
                .fields()
                .iter()
                .map(|field| (field.id(), by_name[field.name()].clone()))
                .collect(),
        )
        .expect("canonical singleton input");
        let facts = derive_input_command_facts(plan, input).expect("singleton input facts");
        let mut keys = facts.declared_conflict_keys().to_vec();
        let declared = keys.len();
        keys.sort_unstable();
        keys.dedup();
        (declared, keys.len())
    }

    pub(crate) fn assert_singleton_items_present(
        &self,
        ports: &RedbOperationalPorts,
        item_ids: &[[u8; 16]],
    ) {
        for item_id in item_ids {
            assert!(
                ports
                    .read_entity(&self.shared_item_target(*item_id))
                    .expect("read singleton item")
                    .is_some(),
                "every same-key create commits in the one atomic graph"
            );
        }
        let partition = ports
            .read_entity(&self.shared_partition_target())
            .expect("read singleton summary")
            .expect("singleton summary exists");
        assert_eq!(
            partition.entity_version(),
            EntityVersion::new(1).expect("summary version one")
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_many_rows(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("PutManyItems");
        let item_schema = self
            .checked_bundle
            .bundle()
            .schema()
            .entity(self.shared_item_entity_type)
            .expect("SharedItem schema")
            .record();
        let items = row_ids
            .iter()
            .enumerate()
            .map(|(ordinal, row_id)| {
                CanonicalValue::Record(input_record(
                    item_schema,
                    [
                        ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                        ("item_id", CanonicalValue::Uuid(*row_id)),
                        (
                            "revision",
                            CanonicalValue::U64(
                                u64::try_from(ordinal + 1).expect("bounded item ordinal"),
                            ),
                        ),
                    ],
                ))
            })
            .collect::<Vec<_>>();
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                (
                    "items",
                    CanonicalValue::List(CanonicalList::new(items).expect("bounded item list")),
                ),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_delete(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("DeleteRows");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                (
                    "row_ids",
                    CanonicalValue::List(
                        CanonicalList::new(
                            row_ids.iter().copied().map(CanonicalValue::Uuid).collect(),
                        )
                        .expect("bounded row-id list"),
                    ),
                ),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_extra_child(
        &self,
        ports: &RedbOperationalPorts,
        row_id: [u8; 16],
        child_id: [u8; 16],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_extra_child_with_cancel(
            ports,
            row_id,
            child_id,
            input_request_seed,
            digest_seed,
            admission_request_seed,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_cancelled_extra_child(
        &self,
        ports: &RedbOperationalPorts,
        row_id: [u8; 16],
        child_id: [u8; 16],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_extra_child_with_cancel(
            ports,
            row_id,
            child_id,
            input_request_seed,
            digest_seed,
            admission_request_seed,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_extra_child_with_cancel_handle(
        &self,
        ports: &RedbOperationalPorts,
        row_id: [u8; 16],
        child_id: [u8; 16],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> (
        CommandExecutionPreparation,
        riffdb_commit::CommandCancellationHandle,
    ) {
        let plan = self.command_plan("PutExtraChild");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                ("row_id", CanonicalValue::Uuid(row_id)),
                ("child_id", CanonicalValue::Uuid(child_id)),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command_with_handle(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_extra_child_with_cancel(
        &self,
        ports: &RedbOperationalPorts,
        row_id: [u8; 16],
        child_id: [u8; 16],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
        pre_cancel: bool,
    ) -> CommandExecutionPreparation {
        let (prep, handle) = self.prepare_extra_child_with_cancel_handle(
            ports,
            row_id,
            child_id,
            input_request_seed,
            digest_seed,
            admission_request_seed,
        );
        if pre_cancel {
            handle.cancel();
        }
        prep
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_consume_child(
        &self,
        ports: &RedbOperationalPorts,
        row_id: [u8; 16],
        child_id: [u8; 16],
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("ConsumeChild");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("tenant_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                ("row_id", CanonicalValue::Uuid(row_id)),
                ("child_id", CanonicalValue::Uuid(child_id)),
            ],
        );
        let caller_key = canonical_uuid_text(input_request_seed);
        self.prepare_command(
            ports,
            plan,
            input,
            &caller_key,
            digest_seed,
            admission_request_seed,
        )
    }

    pub(crate) fn outcome_id(
        &self,
        command_name: &str,
        outcome_name: &str,
    ) -> riffdb_types::OutcomeId {
        self.command_plan(command_name)
            .outcomes()
            .iter()
            .find(|outcome| outcome.name() == outcome_name)
            .unwrap_or_else(|| panic!("{outcome_name} outcome"))
            .id()
    }

    fn prepare_command(
        &self,
        ports: &RedbOperationalPorts,
        plan: &CommandPlan,
        input: CanonicalRecord,
        caller_key_text: &str,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_command_with_handle(
            ports,
            plan,
            input,
            caller_key_text,
            digest_seed,
            admission_request_seed,
        )
        .0
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_command_with_handle(
        &self,
        ports: &RedbOperationalPorts,
        plan: &CommandPlan,
        input: CanonicalRecord,
        caller_key_text: &str,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> (
        CommandExecutionPreparation,
        riffdb_commit::CommandCancellationHandle,
    ) {
        let reference = ExecutablePlanRef::new(
            self.checked_bundle.lineage().clone(),
            self.checked_bundle.contract_version(),
            self.checked_bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let resolved =
            resolve_executable_plan(ports, &reference).expect("deployed bulk command resolves");
        let facts = derive_input_command_facts(plan, input.clone())
            .expect("checked bulk command input facts");
        let caller_key = IdempotencyKey::new(caller_key_text).expect("bounded caller key");
        let scope = CommandIdempotencyScopeV1::new(
            database_id(),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            reference.contract_lineage().clone(),
            reference.command_id(),
        );
        let lookup =
            prepare_idempotency_lookup(&scope, &caller_key, &FixedDigestProvider(digest_seed))
                .expect("prepare bulk caller-key lookup");
        let idempotency = IdempotencyInspectionExecutor::new(ports)
            .inspect(lookup)
            .expect("inspect bulk idempotency state")
            .confirm_input(
                &input,
                plan.idempotency_input()
                    .expect("bulk command idempotency input"),
                &caller_key,
            )
            .expect("confirm bulk command input")
            .bind_selected_plan(reference)
            .expect("bind bulk command plan");
        let authorization = authorize_command(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let post_evaluation_authorization = FixedPostEvaluationCommandAuthorizer::new(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let (control, cancellation) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("representable bulk command deadline"),
        );
        let prep = CommandExecutionPreparation::new(
            database_id(),
            &environment(),
            resolved,
            input,
            idempotency,
            facts,
            authorization,
            request_id(admission_request_seed),
            ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("join exact bulk command preparation proofs")
        .with_audited_lifecycle(Box::new(StartedCommandAuditInput::new(request_id(
            admission_request_seed,
        ))))
        .expect("attach exact bulk audit lifecycle")
        .with_post_evaluation_authorizer(Box::new(post_evaluation_authorization))
        .expect("attach exact bulk post-evaluation authorization");
        (prep, cancellation)
    }

    pub(crate) fn assert_rows_present(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        expected: bool,
    ) {
        for row_id in row_ids {
            assert_eq!(
                ports
                    .read_entity(&self.row_target(*row_id))
                    .expect("read bulk row")
                    .is_some(),
                expected,
                "all collection elements must share one atomic visibility state"
            );
            assert_eq!(
                ports
                    .read_entity(&self.child_target(*row_id, *row_id))
                    .expect("read cascade child")
                    .is_some(),
                expected,
                "each cascade child must share its root's atomic visibility state"
            );
        }
    }

    pub(crate) fn assert_row_versions(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
        expected: EntityVersion,
    ) {
        for row_id in row_ids {
            let row = ports
                .read_entity(&self.row_target(*row_id))
                .expect("read initialized row")
                .expect("initialized row exists");
            let child = ports
                .read_entity(&self.child_target(*row_id, *row_id))
                .expect("read initialized child")
                .expect("initialized child exists");
            assert_eq!(row.entity_version(), expected);
            assert_eq!(child.entity_version(), expected);
        }
    }

    pub(crate) fn assert_shared_initialized_versions(
        &self,
        ports: &RedbOperationalPorts,
        item_ids: &[[u8; 16]],
        expected: EntityVersion,
    ) {
        let partition = ports
            .read_entity(&self.shared_partition_target())
            .expect("read shared partition")
            .expect("shared partition exists");
        assert_eq!(partition.entity_version(), expected);
        for item_id in item_ids {
            let item = ports
                .read_entity(&self.shared_item_target(*item_id))
                .expect("read shared initialized item")
                .expect("shared initialized item exists");
            assert_eq!(item.entity_version(), expected);
        }
    }

    pub(crate) fn assert_many_rows_present(
        &self,
        ports: &RedbOperationalPorts,
        row_ids: &[[u8; 16]],
    ) {
        for row_id in row_ids {
            assert!(
                ports
                    .read_entity(&self.shared_item_target(*row_id))
                    .expect("read high-cardinality item")
                    .is_some(),
                "all high-cardinality items must share one atomic visibility state"
            );
        }
        let partition = ports
            .read_entity(&self.shared_partition_target())
            .expect("read high-cardinality summary")
            .expect("high-cardinality summary exists");
        assert_eq!(
            partition.entity_version(),
            EntityVersion::new(2).expect("summary version two")
        );
    }

    pub(crate) fn assert_child_present(
        &self,
        ports: &RedbOperationalPorts,
        row_id: [u8; 16],
        child_id: [u8; 16],
        expected: bool,
    ) {
        assert_eq!(
            ports
                .read_entity(&self.child_target(row_id, child_id))
                .expect("read cascade child")
                .is_some(),
            expected
        );
    }

    pub(crate) fn assert_commit_graph(
        &self,
        ports: &RedbOperationalPorts,
        outcome: &riffdb_storage_api::StoredOutcomeV1,
        event_count: usize,
    ) {
        assert_eq!(
            ports
                .read_stored_outcome(outcome.identity())
                .expect("read bulk stored outcome"),
            Some(outcome.clone())
        );
        let commit = ports
            .read_commit(outcome.commit_sequence())
            .expect("read bulk commit")
            .expect("bulk commit exists");
        assert_eq!(commit.declared_outcome(), outcome.declared_outcome());
        assert_eq!(commit.provenance_id(), outcome.provenance_id());
        assert_eq!(commit.events().len(), event_count);
        for event in commit.events() {
            assert_eq!(
                ports
                    .read_durable_event(event.event_id())
                    .expect("read bulk durable event"),
                Some(event.clone())
            );
        }
        assert!(
            ports
                .read_provenance(outcome.provenance_id())
                .expect("read bulk provenance")
                .is_some()
        );
    }

    fn command_plan(&self, name: &str) -> &CommandPlan {
        self.checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == name)
            .unwrap_or_else(|| panic!("{name} command plan"))
    }

    pub(crate) fn row_target(&self, row_id: [u8; 16]) -> riffdb_storage_api::EntityTarget {
        let mut key = EntityKeyBuilder::new(self.row_entity_type);
        key.push_uuid(&ORGANIZATION_ID)
            .expect("tenant key component");
        key.push_uuid(&row_id).expect("row key component");
        riffdb_storage_api::EntityTarget::new(
            self.row_entity_type,
            key.finish().expect("row entity key"),
        )
        .expect("Row entity target")
    }

    fn child_target(
        &self,
        row_id: [u8; 16],
        child_id: [u8; 16],
    ) -> riffdb_storage_api::EntityTarget {
        let mut key = EntityKeyBuilder::new(self.child_entity_type);
        key.push_uuid(&ORGANIZATION_ID)
            .expect("tenant key component");
        key.push_uuid(&row_id).expect("row key component");
        key.push_uuid(&child_id).expect("child key component");
        riffdb_storage_api::EntityTarget::new(
            self.child_entity_type,
            key.finish().expect("child entity key"),
        )
        .expect("Child entity target")
    }

    fn shared_partition_target(&self) -> riffdb_storage_api::EntityTarget {
        let mut key = EntityKeyBuilder::new(self.shared_partition_entity_type);
        key.push_uuid(&ORGANIZATION_ID)
            .expect("shared partition key component");
        riffdb_storage_api::EntityTarget::new(
            self.shared_partition_entity_type,
            key.finish().expect("shared partition entity key"),
        )
        .expect("SharedPartition entity target")
    }

    fn shared_item_target(&self, item_id: [u8; 16]) -> riffdb_storage_api::EntityTarget {
        let mut key = EntityKeyBuilder::new(self.shared_item_entity_type);
        key.push_uuid(&ORGANIZATION_ID)
            .expect("shared item tenant key component");
        key.push_uuid(&item_id).expect("shared item key component");
        riffdb_storage_api::EntityTarget::new(
            self.shared_item_entity_type,
            key.finish().expect("shared item entity key"),
        )
        .expect("SharedItem entity target")
    }
}

fn canonical_uuid_text(seed: u8) -> String {
    let bytes = uuid_bytes(seed);
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15]
    )
}

impl UniqueUserDatabase {
    pub(crate) fn create(label: &str) -> Self {
        let scratch = ScratchDir::new(&format!("command-unique-{label}"))
            .expect("create unique-user scratch directory");
        let path = scratch.join("db.redb");
        let compiled = compile_contract_source(UNIQUE_SOURCE).expect("unique contract compiles");
        let checked_bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("unique bundle passes catalog validation");
        let user = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "User")
            .expect("User entity schema");
        let user_entity_type = user.id();
        let email_field = user
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "email")
            .expect("email field")
            .id();

        let mut store = RedbStore::open(&path).expect("create redb unique database");
        store
            .initialize_database(database_id())
            .expect("initialize unique database");
        let mut ports = open_operational(store);
        let stored_bundle = checked_bundle.to_stored().expect("stored unique bundle");
        let activation = ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                stored_bundle.clone(),
                request_id(0x71),
                catalog_principal(),
                timestamp(1_700_000_000),
                None,
            ))
            .expect("activate unique bundle");
        assert!(matches!(
            activation,
            CatalogActivationResult::Activated { active, .. }
                if active == ActiveCatalogPointerV1::from_bundle(&stored_bundle)
        ));
        drop(ports);

        Self {
            path,
            checked_bundle,
            user_entity_type,
            email_field,
            _scratch: scratch,
        }
    }

    pub(crate) fn open(&self) -> RedbOperationalPorts {
        open_ready_operational(RedbStore::open(&self.path).expect("reopen unique database"))
    }

    pub(crate) fn open_with_controller(
        &self,
        controller: RedbTestController,
    ) -> RedbOperationalPorts {
        open_ready_operational(
            RedbStore::open_with_test_controller(&self.path, controller)
                .expect("reopen unique database with test controller"),
        )
    }

    pub(crate) fn prepare(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        email: &str,
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_user_command(
            ports,
            "CreateUser",
            ORGANIZATION_ID,
            user_id,
            email,
            caller_key,
            digest_seed,
            request_seed,
            true,
        )
    }

    pub(crate) fn prepare_audited(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        email: &str,
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_user_command(
            ports,
            "CreateUser",
            ORGANIZATION_ID,
            user_id,
            email,
            caller_key,
            digest_seed,
            request_seed,
            true,
        )
    }

    pub(crate) fn prepare_email_change(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        email: &str,
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_user_command(
            ports,
            "ChangeEmail",
            ORGANIZATION_ID,
            user_id,
            email,
            caller_key,
            digest_seed,
            request_seed,
            true,
        )
    }

    pub(crate) fn prepare_delete(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("DeleteUsers");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "idempotency_key",
                    CanonicalValue::string(caller_key).expect("bounded caller key"),
                ),
                ("organization_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                (
                    "user_ids",
                    CanonicalValue::List(
                        CanonicalList::new(vec![CanonicalValue::Uuid(user_id)])
                            .expect("one bounded user-id element"),
                    ),
                ),
            ],
        );
        self.prepare_checked_user_command(
            ports,
            plan,
            input,
            UniqueCommandAttempt {
                caller_key,
                digest_seed,
                request_seed,
                audited: true,
            },
        )
    }

    /// Prepares `RelabelUser`: the top-level user's unique email is written
    /// from each collection element, so its unique-key derivation depends on
    /// the element although its owner binding is outside the loop.
    pub(crate) fn prepare_relabel(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        tags: &[([u8; 16], &str)],
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("RelabelUser");
        let tag_schema = self
            .checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Tag")
            .expect("Tag entity schema")
            .record();
        let tags = tags
            .iter()
            .map(|(tag_id, label)| {
                CanonicalValue::Record(input_record(
                    tag_schema,
                    [
                        ("organization_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                        ("tag_id", CanonicalValue::Uuid(*tag_id)),
                        (
                            "label",
                            CanonicalValue::string(*label).expect("bounded label"),
                        ),
                    ],
                ))
            })
            .collect::<Vec<_>>();
        let input = input_record(
            plan.input().record(),
            [
                (
                    "idempotency_key",
                    CanonicalValue::string(caller_key).expect("bounded caller key"),
                ),
                ("organization_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
                ("user_id", CanonicalValue::Uuid(user_id)),
                (
                    "tags",
                    CanonicalValue::List(CanonicalList::new(tags).expect("bounded tag list")),
                ),
            ],
        );
        self.prepare_checked_user_command(
            ports,
            plan,
            input,
            UniqueCommandAttempt {
                caller_key,
                digest_seed,
                request_seed,
                audited: true,
            },
        )
    }

    /// Hash of the `user_email` unique-key conflict key `RelabelUser` derives
    /// for `email`.
    pub(crate) fn relabel_unique_email_conflict_hash(
        &self,
        email: &str,
    ) -> riffdb_types::ConflictKeyHash {
        let plan = self.command_plan("RelabelUser");
        let [unique] = plan.unique_conflicts() else {
            panic!("RelabelUser derives one unique-key conflict");
        };
        let key = unique
            .schema()
            .encode_conflict(&[
                CanonicalValue::Uuid(ORGANIZATION_ID),
                CanonicalValue::string(email).expect("bounded email"),
            ])
            .expect("unique email conflict key");
        riffdb_types::hash_conflict_key(key.as_bytes())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_for_organization(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        user_id: [u8; 16],
        email: &str,
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_user_command(
            ports,
            "CreateUser",
            organization_id,
            user_id,
            email,
            caller_key,
            digest_seed,
            request_seed,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_user_command(
        &self,
        ports: &RedbOperationalPorts,
        command_name: &str,
        organization_id: [u8; 16],
        user_id: [u8; 16],
        email: &str,
        caller_key: &str,
        digest_seed: u8,
        request_seed: u8,
        audited: bool,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan(command_name);
        let input = input_record(
            plan.input().record(),
            [
                (
                    "idempotency_key",
                    CanonicalValue::string(caller_key).expect("bounded caller key"),
                ),
                ("organization_id", CanonicalValue::Uuid(organization_id)),
                ("user_id", CanonicalValue::Uuid(user_id)),
                (
                    "email",
                    CanonicalValue::string(email).expect("bounded email"),
                ),
            ],
        );
        self.prepare_checked_user_command(
            ports,
            plan,
            input,
            UniqueCommandAttempt {
                caller_key,
                digest_seed,
                request_seed,
                audited,
            },
        )
    }

    fn prepare_checked_user_command(
        &self,
        ports: &RedbOperationalPorts,
        plan: &CommandPlan,
        input: CanonicalRecord,
        attempt: UniqueCommandAttempt<'_>,
    ) -> CommandExecutionPreparation {
        let reference = ExecutablePlanRef::new(
            self.checked_bundle.lineage().clone(),
            self.checked_bundle.contract_version(),
            self.checked_bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let resolved =
            resolve_executable_plan(ports, &reference).expect("deployed user command resolves");
        let facts = derive_input_command_facts(plan, input.clone())
            .expect("checked user command input facts");
        let caller_key = IdempotencyKey::new(attempt.caller_key).expect("bounded caller key");
        let scope = CommandIdempotencyScopeV1::new(
            database_id(),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            reference.contract_lineage().clone(),
            reference.command_id(),
        );
        let lookup = prepare_idempotency_lookup(
            &scope,
            &caller_key,
            &FixedDigestProvider(attempt.digest_seed),
        )
        .expect("prepare unique caller-key lookup");
        let idempotency = IdempotencyInspectionExecutor::new(ports)
            .inspect(lookup)
            .expect("inspect unique idempotency state")
            .confirm_input(
                &input,
                plan.idempotency_input()
                    .expect("user command idempotency input"),
                &caller_key,
            )
            .expect("confirm unique command input")
            .bind_selected_plan(reference)
            .expect("bind unique command plan");
        let authorization = authorize_command(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let post_evaluation_authorization = attempt.audited.then(|| {
            FixedPostEvaluationCommandAuthorizer::new(
                plan,
                self.checked_bundle.lineage().clone(),
                facts.partition_key().clone(),
            )
        });
        let (control, _cancellation) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("representable unique command deadline"),
        );

        let preparation = CommandExecutionPreparation::new(
            database_id(),
            &environment(),
            resolved,
            input,
            idempotency,
            facts,
            authorization,
            request_id(attempt.request_seed),
            riffdb_types::ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("join exact unique command preparation proofs");
        if let Some(post_evaluation_authorization) = post_evaluation_authorization {
            preparation
                .with_audited_lifecycle(Box::new(StartedCommandAuditInput::new(request_id(
                    attempt.request_seed,
                ))))
                .expect("attach exact unique command audit lifecycle")
                .with_post_evaluation_authorizer(Box::new(post_evaluation_authorization))
                .expect("attach exact unique command post-evaluation authorization")
        } else {
            preparation
        }
    }

    pub(crate) fn prepare_organization(
        &self,
        ports: &RedbOperationalPorts,
    ) -> CommandExecutionPreparation {
        self.prepare_organization_for(ports, ORGANIZATION_ID, "create-organization", 0x60, 0x50)
    }

    pub(crate) fn prepare_organization_for(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        caller_key_text: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_organization_for_mode(
            ports,
            organization_id,
            caller_key_text,
            digest_seed,
            request_seed,
            true,
        )
    }

    pub(crate) fn prepare_audited_organization_for(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        caller_key_text: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_organization_for_mode(
            ports,
            organization_id,
            caller_key_text,
            digest_seed,
            request_seed,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_organization_for_mode(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        caller_key_text: &str,
        digest_seed: u8,
        request_seed: u8,
        audited: bool,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("CreateOrganization");
        let reference = ExecutablePlanRef::new(
            self.checked_bundle.lineage().clone(),
            self.checked_bundle.contract_version(),
            self.checked_bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let resolved = resolve_executable_plan(ports, &reference)
            .expect("deployed CreateOrganization plan resolves");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "idempotency_key",
                    CanonicalValue::string(caller_key_text).expect("bounded caller key"),
                ),
                ("organization_id", CanonicalValue::Uuid(organization_id)),
            ],
        );
        let facts = derive_input_command_facts(plan, input.clone())
            .expect("checked CreateOrganization input facts");
        let caller_key = IdempotencyKey::new(caller_key_text).expect("bounded caller key");
        let scope = CommandIdempotencyScopeV1::new(
            database_id(),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            reference.contract_lineage().clone(),
            reference.command_id(),
        );
        let lookup =
            prepare_idempotency_lookup(&scope, &caller_key, &FixedDigestProvider(digest_seed))
                .expect("prepare organization caller-key lookup");
        let idempotency = IdempotencyInspectionExecutor::new(ports)
            .inspect(lookup)
            .expect("inspect organization idempotency state")
            .confirm_input(
                &input,
                plan.idempotency_input()
                    .expect("CreateOrganization idempotency input"),
                &caller_key,
            )
            .expect("confirm organization command input")
            .bind_selected_plan(reference)
            .expect("bind organization command plan");
        let authorization = authorize_command(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let post_evaluation_authorization = audited.then(|| {
            FixedPostEvaluationCommandAuthorizer::new(
                plan,
                self.checked_bundle.lineage().clone(),
                facts.partition_key().clone(),
            )
        });
        let (control, _cancellation) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("representable organization command deadline"),
        );
        let preparation = CommandExecutionPreparation::new(
            database_id(),
            &environment(),
            resolved,
            input,
            idempotency,
            facts,
            authorization,
            request_id(request_seed),
            riffdb_types::ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("join exact organization preparation proofs");
        if let Some(post_evaluation_authorization) = post_evaluation_authorization {
            preparation
                .with_audited_lifecycle(Box::new(StartedCommandAuditInput::new(request_id(
                    request_seed,
                ))))
                .expect("attach matching checked Started audit lifecycle")
                .with_post_evaluation_authorizer(Box::new(post_evaluation_authorization))
                .expect("attach exact post-evaluation authorization safe point")
        } else {
            preparation
        }
    }

    pub(crate) fn assert_user_exists(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        expected: bool,
    ) {
        assert_eq!(
            ports
                .read_entity(&self.user_target(user_id))
                .expect("read unique user")
                .is_some(),
            expected
        );
    }

    pub(crate) fn assert_user_email(
        &self,
        ports: &RedbOperationalPorts,
        user_id: [u8; 16],
        expected: &str,
    ) {
        let user = ports
            .read_entity(&self.user_target(user_id))
            .expect("read unique user")
            .expect("unique user exists");
        assert_eq!(
            user.fields()
                .fields()
                .iter()
                .find(|(field, _)| *field == self.email_field)
                .map(|(_, value)| value),
            Some(&CanonicalValue::string(expected).expect("bounded expected email"))
        );
    }

    fn command_plan(&self, name: &str) -> &CommandPlan {
        self.checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == name)
            .unwrap_or_else(|| panic!("{name} command plan"))
    }

    fn user_target(&self, user_id: [u8; 16]) -> riffdb_storage_api::EntityTarget {
        let mut key = EntityKeyBuilder::new(self.user_entity_type);
        key.push_uuid(&ORGANIZATION_ID)
            .expect("organization key component");
        key.push_uuid(&user_id).expect("user key component");
        riffdb_storage_api::EntityTarget::new(
            self.user_entity_type,
            key.finish().expect("user entity key"),
        )
        .expect("User entity target")
    }
}

impl FrameworkProfileDatabase {
    pub(crate) fn create(label: &str) -> Self {
        let scratch = ScratchDir::new(&format!("framework-profile-{label}"))
            .expect("create framework-profile scratch directory");
        let path = scratch.join("db.redb");
        let compiled =
            compile_contract_source(FRAMEWORK_PROFILE_SOURCE).expect("profile contract compiles");
        let checked_bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("profile bundle passes catalog validation");
        let session = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Session")
            .expect("Session entity schema");
        let session_entity_type = session.id();
        let field = |name: &str| {
            session
                .record()
                .fields()
                .iter()
                .find(|field| field.name() == name)
                .unwrap_or_else(|| panic!("Session {name} field"))
                .id()
        };
        let session_state_field = field("state");
        let session_digest_field = field("token_digest");

        let mut store = RedbStore::open(&path).expect("create redb profile database");
        store
            .initialize_database(database_id())
            .expect("initialize profile database");
        let mut ports = open_operational(store);
        let stored_bundle = checked_bundle.to_stored().expect("stored profile bundle");
        let activation = ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                stored_bundle.clone(),
                request_id(0xb1),
                catalog_principal(),
                timestamp(1_700_000_000),
                None,
            ))
            .expect("activate profile bundle");
        assert!(matches!(
            activation,
            CatalogActivationResult::Activated { active, .. }
                if active == ActiveCatalogPointerV1::from_bundle(&stored_bundle)
        ));
        drop(ports);

        Self {
            path,
            checked_bundle,
            session_entity_type,
            session_state_field,
            session_digest_field,
            _scratch: scratch,
        }
    }

    pub(crate) fn open(&self) -> RedbOperationalPorts {
        open_ready_operational(RedbStore::open(&self.path).expect("reopen profile database"))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_signup(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        user_id: [u8; 16],
        account_id: [u8; 16],
        session_id: [u8; 16],
        token_digest: &str,
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("CreateUserAccountSessions");
        let signup_schema = self
            .checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "SignupGraphInput")
            .expect("SignupGraphInput schema")
            .record();
        let signup = CanonicalValue::Record(input_record(
            signup_schema,
            [
                ("organization_id", CanonicalValue::Uuid(organization_id)),
                ("user_id", CanonicalValue::Uuid(user_id)),
                ("account_id", CanonicalValue::Uuid(account_id)),
                ("session_id", CanonicalValue::Uuid(session_id)),
                (
                    "email",
                    CanonicalValue::string("signup@example.test").expect("bounded email"),
                ),
                (
                    "provider",
                    CanonicalValue::string("oidc").expect("bounded provider"),
                ),
                (
                    "provider_account_id",
                    CanonicalValue::string("provider-account-1").expect("bounded provider account"),
                ),
                (
                    "token_digest",
                    CanonicalValue::string(token_digest).expect("bounded token digest"),
                ),
                (
                    "expires_at",
                    CanonicalValue::Timestamp(timestamp(1_700_000_100)),
                ),
            ],
        ));
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                (
                    "signups",
                    CanonicalValue::List(
                        CanonicalList::new(vec![signup]).expect("bounded signup list"),
                    ),
                ),
            ],
        );
        self.prepare_command(
            ports,
            plan,
            input,
            &canonical_uuid_text(input_request_seed),
            digest_seed,
            admission_request_seed,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_refresh(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        user_id: [u8; 16],
        session_id: [u8; 16],
        expected_revision: u64,
        successor_token_digest: &str,
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("RefreshSession");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("organization_id", CanonicalValue::Uuid(organization_id)),
                ("user_id", CanonicalValue::Uuid(user_id)),
                ("session_id", CanonicalValue::Uuid(session_id)),
                ("expected_revision", CanonicalValue::U64(expected_revision)),
                (
                    "successor_token_digest",
                    CanonicalValue::string(successor_token_digest)
                        .expect("bounded successor digest"),
                ),
            ],
        );
        // WP-606: audited, like every public application command and like
        // the signup graph above. Mixing the audited capsule path with the
        // unaudited storage-only conformance path on one entity leaves the
        // stored chain head ahead of the walkable transition capsules, which
        // startup validation correctly reports as an Authoritative
        // MissingCrossLink. The harness now uses the production-shaped
        // audited path consistently.
        self.prepare_command(
            ports,
            plan,
            input,
            &canonical_uuid_text(input_request_seed),
            digest_seed,
            admission_request_seed,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_revoke(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        user_id: [u8; 16],
        session_id: [u8; 16],
        expected_revision: u64,
        input_request_seed: u8,
        digest_seed: u8,
        admission_request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan("RevokeSession");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "request_id",
                    CanonicalValue::Uuid(uuid_bytes(input_request_seed)),
                ),
                ("organization_id", CanonicalValue::Uuid(organization_id)),
                ("user_id", CanonicalValue::Uuid(user_id)),
                ("session_id", CanonicalValue::Uuid(session_id)),
                ("expected_revision", CanonicalValue::U64(expected_revision)),
            ],
        );
        // WP-606: audited for the same reason as prepare_refresh above.
        self.prepare_command(
            ports,
            plan,
            input,
            &canonical_uuid_text(input_request_seed),
            digest_seed,
            admission_request_seed,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_command(
        &self,
        ports: &RedbOperationalPorts,
        plan: &CommandPlan,
        input: CanonicalRecord,
        caller_key_text: &str,
        digest_seed: u8,
        admission_request_seed: u8,
        audited: bool,
    ) -> CommandExecutionPreparation {
        let reference = ExecutablePlanRef::new(
            self.checked_bundle.lineage().clone(),
            self.checked_bundle.contract_version(),
            self.checked_bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let resolved =
            resolve_executable_plan(ports, &reference).expect("deployed profile command resolves");
        let facts = derive_input_command_facts(plan, input.clone())
            .expect("checked profile command input facts");
        let caller_key = IdempotencyKey::new(caller_key_text).expect("bounded caller key");
        let scope = CommandIdempotencyScopeV1::new(
            database_id(),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            reference.contract_lineage().clone(),
            reference.command_id(),
        );
        let lookup =
            prepare_idempotency_lookup(&scope, &caller_key, &FixedDigestProvider(digest_seed))
                .expect("prepare profile caller-key lookup");
        let idempotency = IdempotencyInspectionExecutor::new(ports)
            .inspect(lookup)
            .expect("inspect profile idempotency state")
            .confirm_input(
                &input,
                plan.idempotency_input()
                    .expect("profile command idempotency input"),
                &caller_key,
            )
            .expect("confirm profile command input")
            .bind_selected_plan(reference)
            .expect("bind profile command plan");
        let authorization = authorize_command(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let (control, _cancellation) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("representable profile command deadline"),
        );
        let post_evaluation_authorization = audited.then(|| {
            FixedPostEvaluationCommandAuthorizer::new(
                plan,
                self.checked_bundle.lineage().clone(),
                facts.partition_key().clone(),
            )
        });
        let preparation = CommandExecutionPreparation::new(
            database_id(),
            &environment(),
            resolved,
            input,
            idempotency,
            facts,
            authorization,
            request_id(admission_request_seed),
            ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("join exact profile command preparation proofs");
        if let Some(post_evaluation_authorization) = post_evaluation_authorization {
            preparation
                .with_audited_lifecycle(Box::new(StartedCommandAuditInput::new(request_id(
                    admission_request_seed,
                ))))
                .expect("attach exact profile audit lifecycle")
                .with_post_evaluation_authorizer(Box::new(post_evaluation_authorization))
                .expect("attach exact profile post-evaluation authorization")
        } else {
            preparation
        }
    }

    pub(crate) fn outcome_id(
        &self,
        command_name: &str,
        outcome_name: &str,
    ) -> riffdb_types::OutcomeId {
        self.command_plan(command_name)
            .outcomes()
            .iter()
            .find(|outcome| outcome.name() == outcome_name)
            .unwrap_or_else(|| panic!("{command_name} outcome {outcome_name}"))
            .id()
    }

    pub(crate) fn session_state_value(&self, variant_name: &str) -> CanonicalValue {
        let enumeration = self
            .checked_bundle
            .bundle()
            .schema()
            .enums()
            .iter()
            .find(|enumeration| enumeration.name() == "SessionState")
            .expect("SessionState enum");
        let variant_id = enumeration
            .variants()
            .iter()
            .find(|variant| variant.name() == variant_name)
            .unwrap_or_else(|| panic!("SessionState variant {variant_name}"))
            .id();
        CanonicalValue::Enum {
            type_id: enumeration.id(),
            variant_id,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn assert_session(
        &self,
        ports: &RedbOperationalPorts,
        organization_id: [u8; 16],
        user_id: [u8; 16],
        session_id: [u8; 16],
        expected_state: &CanonicalValue,
        expected_digest: &str,
        expected_version: u64,
    ) {
        let mut key = EntityKeyBuilder::new(self.session_entity_type);
        key.push_uuid(&organization_id)
            .expect("session organization component");
        key.push_uuid(&user_id).expect("session user component");
        key.push_uuid(&session_id)
            .expect("session identity component");
        let target = riffdb_storage_api::EntityTarget::new(
            self.session_entity_type,
            key.finish().expect("session entity key"),
        )
        .expect("Session entity target");
        let session = ports
            .read_entity(&target)
            .expect("read session")
            .expect("session exists");
        assert_eq!(
            session.entity_version(),
            EntityVersion::new(expected_version).expect("session revision"),
            "exactly one transition may commit at one revision"
        );
        let field = |field_id: FieldId| {
            session
                .fields()
                .fields()
                .iter()
                .find(|(field, _)| *field == field_id)
                .map(|(_, value)| value.clone())
                .expect("session field present")
        };
        assert_eq!(field(self.session_state_field), *expected_state);
        assert_eq!(
            field(self.session_digest_field),
            CanonicalValue::string(expected_digest).expect("bounded expected digest")
        );
    }

    fn command_plan(&self, name: &str) -> &CommandPlan {
        self.checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == name)
            .unwrap_or_else(|| panic!("{name} command plan"))
    }
}

impl BudgetDatabase {
    pub(crate) fn create(label: &str) -> Self {
        Self::create_with_setup(label, |_, _| {})
    }

    pub(crate) fn create_with_setup(
        label: &str,
        setup: impl FnOnce(&mut RedbOperationalPorts, DatabaseId),
    ) -> Self {
        Self::create_from_source_with_setup(label, BUDGET_SOURCE, setup)
    }

    pub(crate) fn create_from_source_with_setup(
        label: &str,
        source: &str,
        setup: impl FnOnce(&mut RedbOperationalPorts, DatabaseId),
    ) -> Self {
        let scratch = ScratchDir::new(&format!("command-semantics-{label}"))
            .expect("create command-semantics scratch directory");
        let path = scratch.join("db.redb");
        let compiled = compile_contract_source(source).expect("budget contract compiles");
        let checked_bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("budget bundle passes catalog validation");
        let budget = checked_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Budget")
            .expect("Budget entity schema");
        let approved_amount_field = budget
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "approved_amount")
            .expect("approved amount field")
            .id();
        let target_entity_type = budget.id();

        let mut store = RedbStore::open(&path).expect("create redb command database");
        store
            .initialize_database(database_id())
            .expect("initialize command database");
        let mut ports = open_operational(store);
        setup(&mut ports, database_id());
        let stored_bundle = checked_bundle.to_stored().expect("stored checked bundle");
        let activation = ports
            .activate_catalog(&CatalogActivationIntentV1::new(
                None,
                stored_bundle.clone(),
                request_id(0x61),
                catalog_principal(),
                timestamp(1_700_000_000),
                None,
            ))
            .expect("activate checked budget bundle");
        assert!(matches!(
            activation,
            CatalogActivationResult::Activated { active, .. }
                if active == ActiveCatalogPointerV1::from_bundle(&stored_bundle)
        ));
        drop(ports);

        Self {
            path,
            checked_bundle,
            target_entity_type,
            approved_amount_field,
            _scratch: scratch,
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
    pub(crate) fn bundle(&self) -> &ValidatedContractBundle {
        &self.checked_bundle
    }

    pub(crate) fn prepare_allocation(
        &self,
        ports: &RedbOperationalPorts,
        amount: i128,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_allocation_for(ports, ORGANIZATION_ID, amount, request_seed)
    }

    pub(crate) fn prepare_allocation_for(
        &self,
        ports: &RedbOperationalPorts,
        organization: [u8; 16],
        amount: i128,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self
            .checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "AllocateBudget")
            .expect("allocation plan");
        let caller_key = format!("allocate-{request_seed}");
        let input = input_record(
            plan.input().record(),
            [
                (
                    "idempotency_key",
                    CanonicalValue::string(&caller_key).expect("caller key"),
                ),
                ("organization_id", CanonicalValue::Uuid(organization)),
                ("fiscal_year", CanonicalValue::I64(FISCAL_YEAR)),
                ("matter_id", CanonicalValue::Uuid([0x22; 16])),
                ("amount", decimal(amount)),
            ],
        );
        self.prepare_plan(ports, plan, input, &caller_key, request_seed, request_seed)
    }

    pub(crate) fn open(&self) -> RedbOperationalPorts {
        open_ready_operational(RedbStore::open(&self.path).expect("reopen command database"))
    }

    pub(crate) fn open_with_controller(
        &self,
        controller: RedbTestController,
    ) -> RedbOperationalPorts {
        open_ready_operational(
            RedbStore::open_with_test_controller(&self.path, controller)
                .expect("reopen command database with test controller"),
        )
    }

    pub(crate) fn prepare(
        &self,
        ports: &RedbOperationalPorts,
        approved_amount: i128,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan();
        self.prepare_plan(
            ports,
            plan,
            normalized_input(plan, approved_amount),
            CALLER_KEY,
            0x51,
            request_seed,
        )
    }

    pub(crate) fn prepare_budget_for(
        &self,
        ports: &RedbOperationalPorts,
        organization: [u8; 16],
        seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_budget_for_request(ports, organization, seed, seed)
    }

    pub(crate) fn prepare_budget_for_request(
        &self,
        ports: &RedbOperationalPorts,
        organization: [u8; 16],
        seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan();
        let key = format!("budget-{seed}");
        let input = input_record(
            plan.input().record(),
            [
                ("idempotency_key", CanonicalValue::string(&key).unwrap()),
                ("organization_id", CanonicalValue::Uuid(organization)),
                ("fiscal_year", CanonicalValue::I64(FISCAL_YEAR)),
                ("approved_amount", decimal(10000)),
            ],
        );
        self.prepare_plan_with_cancel(ports, plan, input, &key, seed, request_seed, false)
    }

    pub(crate) fn prepare_cancelled_budget_for_request(
        &self,
        ports: &RedbOperationalPorts,
        organization: [u8; 16],
        seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        let plan = self.command_plan();
        let key = format!("budget-{seed}");
        let input = input_record(
            plan.input().record(),
            [
                ("idempotency_key", CanonicalValue::string(&key).unwrap()),
                ("organization_id", CanonicalValue::Uuid(organization)),
                ("fiscal_year", CanonicalValue::I64(FISCAL_YEAR)),
                ("approved_amount", decimal(10000)),
            ],
        );
        self.prepare_plan_with_cancel(ports, plan, input, &key, seed, request_seed, true)
    }

    pub(crate) fn prepare_plan(
        &self,
        ports: &RedbOperationalPorts,
        plan: &CommandPlan,
        input: CanonicalRecord,
        caller_key_text: &str,
        digest_seed: u8,
        request_seed: u8,
    ) -> CommandExecutionPreparation {
        self.prepare_plan_with_cancel(
            ports,
            plan,
            input,
            caller_key_text,
            digest_seed,
            request_seed,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_plan_with_cancel(
        &self,
        ports: &RedbOperationalPorts,
        plan: &CommandPlan,
        input: CanonicalRecord,
        caller_key_text: &str,
        digest_seed: u8,
        request_seed: u8,
        pre_cancel: bool,
    ) -> CommandExecutionPreparation {
        let reference = ExecutablePlanRef::new(
            self.checked_bundle.lineage().clone(),
            self.checked_bundle.contract_version(),
            self.checked_bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let resolved = resolve_executable_plan(ports, &reference)
            .expect("deployed CreateBudget plan resolves");
        let facts = derive_input_command_facts(plan, input.clone())
            .expect("checked CreateBudget input facts");
        let caller_key = IdempotencyKey::new(caller_key_text).expect("bounded caller key");
        let scope = CommandIdempotencyScopeV1::new(
            database_id(),
            environment(),
            TenantScope::Global,
            ActorId::new(PRINCIPAL).expect("bounded principal"),
            reference.contract_lineage().clone(),
            reference.command_id(),
        );
        let lookup =
            prepare_idempotency_lookup(&scope, &caller_key, &FixedDigestProvider(digest_seed))
                .expect("prepare caller-key lookup");
        let idempotency = IdempotencyInspectionExecutor::new(ports)
            .inspect(lookup)
            .expect("inspect durable idempotency state")
            .confirm_input(
                &input,
                plan.idempotency_input()
                    .expect("CreateBudget idempotency input"),
                &caller_key,
            )
            .expect("confirm canonical command input")
            .bind_selected_plan(reference)
            .expect("bind selected historical command plan");
        let authorization = authorize_command(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let post_evaluation_authorization = FixedPostEvaluationCommandAuthorizer::new(
            plan,
            self.checked_bundle.lineage().clone(),
            facts.partition_key().clone(),
        );
        let (control, cancellation) = CommandRequestControl::new(
            Instant::now()
                .checked_add(Duration::from_secs(30))
                .expect("representable command deadline"),
        );
        if pre_cancel {
            cancellation.cancel();
        }

        CommandExecutionPreparation::new(
            database_id(),
            &environment(),
            resolved,
            input,
            idempotency,
            facts,
            authorization,
            request_id(request_seed),
            riffdb_types::ServiceIngressKindV1::Grpc,
            control,
        )
        .expect("join exact command preparation proofs")
        .with_audited_lifecycle(Box::new(StartedCommandAuditInput::new(request_id(
            request_seed,
        ))))
        .expect("attach exact budget audit lifecycle")
        .with_post_evaluation_authorizer(Box::new(post_evaluation_authorization))
        .expect("attach exact budget post-evaluation authorization")
    }

    pub(crate) fn assert_one_budget_commit(
        &self,
        ports: &RedbOperationalPorts,
        outcome: &riffdb_storage_api::StoredOutcomeV1,
        approved_amount: i128,
    ) {
        let entity = ports
            .read_entity(&self.entity_target())
            .expect("query committed budget")
            .expect("one budget row");
        assert_eq!(entity.entity_version(), EntityVersion::first());
        let approved = entity
            .fields()
            .fields()
            .iter()
            .find(|(field, _)| *field == self.approved_amount_field)
            .map(|(_, value)| value)
            .expect("committed approved amount");
        assert_eq!(approved, &decimal(approved_amount));

        assert_eq!(
            ports
                .read_stored_outcome(outcome.identity())
                .expect("query stored outcome"),
            Some(outcome.clone())
        );
        let commit = ports
            .read_commit(CommitSequence::first())
            .expect("query first commit")
            .expect("first commit exists");
        assert_eq!(commit.provenance_id(), outcome.provenance_id());
        assert_eq!(commit.durability_mode(), outcome.durability_mode());
        assert_eq!(
            ports
                .read_commit(
                    CommitSequence::first()
                        .checked_next()
                        .expect("second commit sequence"),
                )
                .expect("query second commit"),
            None,
            "replay or input mismatch must not allocate another sequence"
        );
        let provenance = ports
            .read_provenance(outcome.provenance_id())
            .expect("query provenance")
            .expect("first commit provenance exists");
        assert_eq!(provenance.commit_sequence(), CommitSequence::first());
    }

    fn command_plan(&self) -> &CommandPlan {
        self.checked_bundle
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "CreateBudget")
            .expect("CreateBudget command plan")
    }

    pub(crate) fn entity_target(&self) -> riffdb_storage_api::EntityTarget {
        let mut key = EntityKeyBuilder::new(self.target_entity_type);
        key.push_uuid(&ORGANIZATION_ID)
            .expect("organization key component");
        key.push_i64(FISCAL_YEAR)
            .expect("fiscal-year key component");
        riffdb_storage_api::EntityTarget::new(
            self.target_entity_type,
            key.finish().expect("budget entity key"),
        )
        .expect("Budget entity target")
    }
}

pub(crate) struct FixedAdmissionClock {
    value: Timestamp,
    calls: AtomicUsize,
    first_call: Option<std::sync::mpsc::SyncSender<()>>,
}

impl FixedAdmissionClock {
    pub(crate) fn new(value: Timestamp) -> Self {
        Self {
            value,
            calls: AtomicUsize::new(0),
            first_call: None,
        }
    }

    pub(crate) fn observed(value: Timestamp) -> (Self, std::sync::mpsc::Receiver<()>) {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let mut clock = Self::new(value);
        clock.first_call = Some(sender);
        (clock, receiver)
    }

    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

impl AdmissionClock for FixedAdmissionClock {
    fn now(&self) -> Result<Timestamp, AdmissionClockError> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == 0
            && let Some(sender) = &self.first_call
        {
            let _ = sender.try_send(());
        }
        Ok(self.value)
    }
}

pub(crate) struct FixedAdministrationClock(pub(crate) Timestamp);

pub(crate) struct FixedServiceUuidV7Source;

impl ServiceUuidV7Source for FixedServiceUuidV7Source {
    fn next_uuid_v7(&self) -> Result<[u8; 16], ServiceUuidV7SourceError> {
        Ok(uuid_bytes(0x7a))
    }
}

impl AdministrationClock for FixedAdministrationClock {
    fn now(&self) -> Result<Timestamp, AdministrationClockError> {
        Ok(self.0)
    }
}

pub(crate) struct CountingProvenanceSource {
    value: ProvenanceId,
    calls: AtomicUsize,
}

impl CountingProvenanceSource {
    pub(crate) fn new(seed: u8) -> Self {
        Self {
            value: ProvenanceId::from_bytes(uuid_bytes(seed)).expect("provenance UUIDv7"),
            calls: AtomicUsize::new(0),
        }
    }

    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

impl ProvenanceIdSource for CountingProvenanceSource {
    fn next_provenance_id(&self) -> Result<ProvenanceId, ProvenanceIdSourceError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(self.value)
    }
}

pub(crate) struct IncrementingProvenanceSource {
    seed: u8,
    calls: AtomicUsize,
}

impl IncrementingProvenanceSource {
    pub(crate) fn new(seed: u8) -> Self {
        Self {
            seed,
            calls: AtomicUsize::new(0),
        }
    }
}

impl ProvenanceIdSource for IncrementingProvenanceSource {
    fn next_provenance_id(&self) -> Result<ProvenanceId, ProvenanceIdSourceError> {
        let offset = self.calls.fetch_add(1, Ordering::Relaxed);
        let offset = u8::try_from(offset).unwrap_or(u8::MAX);
        ProvenanceId::from_bytes(uuid_bytes(self.seed.wrapping_add(offset)))
            .map_err(|_| ProvenanceIdSourceError)
    }
}

pub(crate) fn start_coordinator<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    start_coordinator_with_notifications(
        ports,
        admission_clock,
        provenance_source,
        Arc::new(DiscardApplicationCommitNotifications),
    )
}

pub(crate) fn start_coordinator_with_notifications<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    start_coordinator_with_durability(
        ports,
        admission_clock,
        provenance_source,
        notifications,
        CoordinatorDurability::Group,
    )
}

pub(crate) fn start_sync_coordinator<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    start_sync_coordinator_with_notifications(
        ports,
        admission_clock,
        provenance_source,
        Arc::new(DiscardApplicationCommitNotifications),
    )
}

pub(crate) fn start_sync_coordinator_with_notifications<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    start_coordinator_with_durability(
        ports,
        admission_clock,
        provenance_source,
        notifications,
        CoordinatorDurability::Sync,
    )
}

pub(crate) fn start_group_coordinator_with_notifications<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    start_coordinator_with_durability(
        ports,
        admission_clock,
        provenance_source,
        notifications,
        CoordinatorDurability::Group,
    )
}

fn start_coordinator_with_durability<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
    durability: CoordinatorDurability,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    let conflicts: Arc<dyn ConflictManager> = Arc::new(
        ShardedConflictManager::new(ConflictManagerConfig::default())
            .expect("start conflict manager"),
    );
    let admission_clock: Arc<dyn AdmissionClock> = admission_clock;
    let administration_clock: Arc<dyn AdministrationClock> =
        Arc::new(FixedAdministrationClock(timestamp(1_700_000_002)));
    let authorization_clock: Arc<dyn AuthorizationClock> =
        Arc::new(FixedAuthorizationClock(timestamp(1_700_000_002)));
    let provenance_source: Arc<dyn ProvenanceIdSource> = provenance_source;
    RunningCommandCoordinator::start(
        CoordinatorWorkloadCapacity::new(8).expect("nonzero coordinator capacity"),
        durability,
        ports,
        conflicts,
        admission_clock,
        Arc::new(FixedServiceUuidV7Source),
        administration_clock,
        authorization_clock,
        provenance_source,
        notifications,
    )
    .expect("start command coordinator")
}

pub(crate) fn start_group_coordinator_with_commit_telemetry<P>(
    ports: RedbOperationalPorts,
    admission_clock: Arc<FixedAdmissionClock>,
    provenance_source: Arc<P>,
    notifications: Arc<dyn ApplicationCommitNotificationSink>,
    telemetry: Arc<dyn CommitTelemetry>,
) -> RunningCommandCoordinator
where
    P: ProvenanceIdSource + 'static,
{
    let conflicts: Arc<dyn ConflictManager> = Arc::new(
        ShardedConflictManager::new(ConflictManagerConfig::default())
            .expect("start conflict manager"),
    );
    RunningCommandCoordinator::start_with_commit_telemetry(
        CoordinatorWorkloadCapacity::new(8).expect("nonzero coordinator capacity"),
        CoordinatorDurability::Group,
        ports,
        conflicts,
        admission_clock,
        Arc::new(FixedServiceUuidV7Source),
        Arc::new(FixedAdministrationClock(timestamp(1_700_000_002))),
        Arc::new(FixedAuthorizationClock(timestamp(1_700_000_002))),
        provenance_source,
        notifications,
        telemetry,
    )
    .expect("start group coordinator with commit telemetry")
}

pub(crate) struct DiscardApplicationCommitNotifications;

impl ApplicationCommitNotificationSink for DiscardApplicationCommitNotifications {
    fn publish_first_commit(
        &self,
        _: CommitSequence,
    ) -> Result<(), ApplicationCommitNotificationError> {
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct RecordingApplicationCommitNotifications(Mutex<Vec<CommitSequence>>);

impl RecordingApplicationCommitNotifications {
    pub(crate) fn sequences(&self) -> Vec<CommitSequence> {
        self.0.lock().expect("notification lock").clone()
    }
}

impl ApplicationCommitNotificationSink for RecordingApplicationCommitNotifications {
    fn publish_first_commit(
        &self,
        sequence: CommitSequence,
    ) -> Result<(), ApplicationCommitNotificationError> {
        self.0.lock().expect("notification lock").push(sequence);
        Ok(())
    }
}

pub(crate) struct FailingApplicationCommitNotifications;

impl ApplicationCommitNotificationSink for FailingApplicationCommitNotifications {
    fn publish_first_commit(
        &self,
        _: CommitSequence,
    ) -> Result<(), ApplicationCommitNotificationError> {
        Err(ApplicationCommitNotificationError)
    }
}

pub(crate) struct PanickingApplicationCommitNotifications;

impl ApplicationCommitNotificationSink for PanickingApplicationCommitNotifications {
    fn publish_first_commit(
        &self,
        _: CommitSequence,
    ) -> Result<(), ApplicationCommitNotificationError> {
        panic!("injected notification panic")
    }
}

pub(crate) fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("build command test runtime")
}

pub(crate) fn command_timestamp() -> Timestamp {
    timestamp(1_700_000_001)
}

pub(crate) fn open_operational(store: RedbStore) -> RedbOperationalPorts {
    let opened = complete_structural_open(store);
    let (_, _, _, dormant) = opened.into_parts();
    dormant
        .into_operational_after_catalog_validation()
        .expect("activate structurally checked redb ports")
}

pub(crate) fn open_ready_operational(store: RedbStore) -> RedbOperationalPorts {
    let ports = open_operational(store);
    ports
        .wait_for_exact_locator_fixture_completion()
        .expect("complete background locator build");
    ports
}

fn complete_structural_open(
    store: RedbStore,
) -> riffdb_storage_api::StructurallyOpened<RedbDormantPorts> {
    let digest_key = DigestKeyId::new(1).expect("digest key ID");
    let inputs = StartupValidationInputs::new(
        timestamp(1_700_000_000),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(digest_key)])
            .expect("idempotency digest inventory"),
    );
    let mut session = store
        .begin_structural_evidence(inputs)
        .expect("begin structural validation");
    let database_id = session.database_id();
    let open_session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).expect("evidence page limit");

    let mut structural_cursor = StructuralEvidenceCursor::start(database_id, open_session_id);
    let structural_end = loop {
        match session
            .read_structural_evidence(structural_cursor, limit)
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(
                    findings.is_empty(),
                    "valid fixture has no findings at {structural_cursor:?}: {findings:?}"
                );
                structural_cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };

    let (history, historical_end) = validate_catalog_history(&mut session)
        .expect("validate exact catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural validation");
    assert!(
        history.matches(opened.database_id(), opened.open_session_id()),
        "catalog proof must belong to the exact structural-open session"
    );
    opened
}

fn normalized_input(plan: &CommandPlan, approved_amount: i128) -> CanonicalRecord {
    input_record(
        plan.input().record(),
        [
            (
                "idempotency_key",
                CanonicalValue::string(CALLER_KEY).expect("bounded idempotency key"),
            ),
            ("organization_id", CanonicalValue::Uuid(ORGANIZATION_ID)),
            ("fiscal_year", CanonicalValue::I64(FISCAL_YEAR)),
            ("approved_amount", decimal(approved_amount)),
        ],
    )
}

fn input_record<const N: usize>(
    schema: &RecordSchema,
    fields: [(&str, CanonicalValue); N],
) -> CanonicalRecord {
    let by_name = fields.into_iter().collect::<BTreeMap<_, _>>();
    CanonicalRecord::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                (
                    field.id(),
                    by_name
                        .get(field.name())
                        .unwrap_or_else(|| panic!("missing field {}", field.name()))
                        .clone(),
                )
            })
            .collect(),
    )
    .expect("canonical command input")
}

pub(crate) fn decimal(coefficient: i128) -> CanonicalValue {
    CanonicalValue::Decimal(
        Decimal::new(
            DecimalSpec::new(28, 2).expect("budget decimal spec"),
            coefficient,
        )
        .expect("budget decimal value"),
    )
}

fn authorize_command(
    plan: &CommandPlan,
    lineage: ContractLineage,
    partition: PartitionKey,
) -> AuthorizedCommandExecution {
    let grant = CapabilityGrantV1::new(
        TenantScope::Global,
        PartitionScopeV1::All,
        CapabilityPermissionsV1::new(vec![CapabilityPermissionV1::InvokeCommand(
            lineage.clone(),
            plan.command_id(),
        )])
        .expect("command permission"),
        Vec::new(),
        NonZeroU16::new(10).expect("nonzero row bound"),
        Vec::new(),
    )
    .expect("valid capability grant");
    let fixture = AuthorizationFixture::new(AuthorizationFixtureConfig::new(
        database_id(),
        environment(),
        ActorId::new(PRINCIPAL).expect("bounded principal"),
        ActorKind::Agent,
        Audience::new("riffdb-command-semantics").expect("bounded audience"),
        AuthorizationFixtureTimes::new(timestamp(100), timestamp(300), timestamp(150)),
        grant,
    ))
    .expect("authorization fixture");
    let resolver = fixture.current_capability_resolver();
    let clock = FixedAuthorizationClock(timestamp(200));
    let decision = CurrentAuthorizer::new(
        &resolver,
        &clock,
        &NoopAuthorizationTelemetry,
        database_id(),
        environment(),
    )
    .authorize(
        fixture.authenticated_principal(),
        OperationRequest::execute_command(
            lineage,
            plan.contract_version(),
            plan.command_id(),
            CommandExecutionClass::Mutation,
            partition,
        ),
    )
    .expect("authorize CreateBudget");
    let Decision::Allow(proof) = decision else {
        panic!("CreateBudget fixture must be authorized");
    };
    proof
        .into_command_execution(
            UntrustedInvocationClaims::new(None, None, None, None, None),
            AgentSessionAdmissionPolicy::Discard,
        )
        .expect("exact command authorization")
}

pub(crate) struct FixedAuthorizationClock(pub(crate) Timestamp);

impl AuthorizationClock for FixedAuthorizationClock {
    fn now(&self) -> Result<Timestamp, AuthorizationClockError> {
        Ok(self.0)
    }
}

struct FixedDigestProvider(u8);

impl IdempotencyDigestProvider for FixedDigestProvider {
    fn digest_candidates(
        &self,
        _: &IdempotencyKey,
    ) -> Result<IdempotencyDigestCandidatesV1, IdempotencyDigestError> {
        IdempotencyDigestCandidatesV1::new(vec![IdempotencyKeyDigest::from_hmac_bytes(
            DigestKeyId::new(1).expect("digest key ID"),
            [self.0; 32],
        )])
    }
}

fn catalog_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("command-semantics-maintainer").expect("catalog principal"),
        ActorKind::Human,
        CapabilityId::from_bytes(uuid_bytes(0x62)).expect("catalog capability UUIDv7"),
        NonZeroU64::MIN,
    )
}

fn database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x71; 10])
        .expect("database UUIDv7")
}

fn environment() -> Environment {
    Environment::new(ENVIRONMENT).expect("bounded environment")
}

fn request_id(seed: u8) -> RequestId {
    RequestId::from_bytes(uuid_bytes(seed)).expect("request UUIDv7")
}

pub(crate) fn timestamp(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).expect("canonical timestamp")
}

fn uuid_bytes(fill: u8) -> [u8; 16] {
    let mut bytes = [fill; 16];
    bytes[6] = 0x70 | (fill & 0x0f);
    bytes[8] = 0x80 | (fill & 0x3f);
    bytes
}
