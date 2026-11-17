// req: EVL-007, EVL-008
#![forbid(unsafe_code)]

//! Catalog serving-window (`CatalogServingWindowV1`, `[v_floor ..= v_active]`),
//! stable physical index layout epochs (`compute_index_layout_epoch_v1`),
//! optional command input/write compatibility (`RDB-K110` relaxation), and
//! catalog-proved `QueryLineageMaterializationV1` `NullFillMask` + numeric
//! `FieldId` projection rules.

use std::collections::BTreeMap;

use riffdb_catalog::{
    ActiveCatalogSnapshot, CatalogErrorKind, CatalogServingWindowV1, MAX_ACTIVE_SERVING_VERSIONS,
    ServingVersionMemberV1, ValidatedContractBundle, ValidatedQueryModule, ValidatedReactiveModule,
    compute_index_layout_epoch_v1, transition_preserves_serving_floor,
};
use riffdb_contract_compiler::{
    compile_contract_migration_successor, compile_contract_source, compile_contract_successor,
};
use riffdb_contract_ir::{CompatibilityClass, ContractCandidateV1, compare_successor};
use riffdb_query_compiler::compile_query;
use riffdb_query_ir::SymbolicCatalog;
use riffdb_query_module::{
    NamedQuerySource, QueryModuleCandidate, QueryModuleName, QueryModuleVersion,
};
use riffdb_riffql_syntax::parse_query;
use riffdb_storage_api::{
    ActiveCatalogPointerV1, ActiveQueryModulePointerV1, AuditPrincipalV1,
    BackupIntegrityChecksumV1, CatalogRepository, ContractMigrationArtifactFileV1,
    ContractMigrationArtifactsV1, ContractMigrationOperationArtifactsV1, QueryModuleRepository,
    ReactiveModuleRepository, StorageError, StoredContractBundleV1, StoredContractMigrationEdgeV1,
    StoredContractMigrationRecordV1, StoredContractWriteRetirementV1, StoredQueryModuleV1,
    StoredReactiveModuleV1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, BackupNameV1, CapabilityId, ContractBundleHash,
    ContractLineage, ContractMigrationInputHash, ContractMigrationOperationId,
    ContractMigrationValidationDigest, ContractVersion, DatabaseId, MigrationBundleHash,
    QueryModuleHash, ReactiveModuleHash,
};

struct InMemoryWindowRepo {
    active_pointer: Option<ActiveCatalogPointerV1>,
    bundles: BTreeMap<(String, ContractVersion), StoredContractBundleV1>,
    migration_edges: BTreeMap<ContractBundleHash, StoredContractMigrationEdgeV1>,
    migration_bundles: BTreeMap<MigrationBundleHash, Vec<u8>>,
    serving_floor: Option<ContractVersion>,
    active_query_modules:
        BTreeMap<(String, ContractVersion, ContractBundleHash), ActiveQueryModulePointerV1>,
    query_modules: BTreeMap<QueryModuleHash, StoredQueryModuleV1>,
    reactive_modules: BTreeMap<ReactiveModuleHash, StoredReactiveModuleV1>,
}

fn synthetic_migration_edge(
    parent: ContractBundleHash,
    candidate: ContractBundleHash,
    migration_hash: MigrationBundleHash,
    seq: u64,
) -> StoredContractMigrationEdgeV1 {
    let artifacts = ContractMigrationArtifactsV1::new(parent, candidate, migration_hash);
    let op_id =
        ContractMigrationOperationId::from_unix_milliseconds_and_random(seq, [seq as u8; 10])
            .expect("operation id");
    let admin_seq = AdministrationSequence::new(seq).expect("admin seq");
    let retirement = StoredContractWriteRetirementV1::new(artifacts, op_id, admin_seq);
    let file_id = ContractMigrationArtifactFileV1::new(128, [seq as u8; 32]).expect("file id");
    let record = StoredContractMigrationRecordV1::new(
        DatabaseId::from_unix_milliseconds_and_random(1, [1; 10]).expect("db id"),
        op_id,
        ContractMigrationInputHash::from_bytes([seq as u8; 32]),
        artifacts,
        ContractMigrationOperationArtifactsV1::new(file_id, file_id),
        BackupNameV1::new(format!("pre-migration-{seq}")).expect("backup name"),
        BackupIntegrityChecksumV1::new(vec![seq as u8; 32]).expect("checksum"),
        AuditPrincipalV1::new(
            ActorId::new("test-operator").expect("actor"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1, [2; 10]).expect("cap id"),
            std::num::NonZeroU64::MIN,
        ),
        None,
        None,
        None,
        1,
        1,
        1,
        ContractMigrationValidationDigest::from_bytes([seq as u8; 32]),
        admin_seq,
    )
    .expect("migration record");
    StoredContractMigrationEdgeV1::new(retirement, record).expect("migration edge")
}

impl InMemoryWindowRepo {
    fn from_chain(
        chain: &[ValidatedContractBundle],
        migrated_from_versions: &[u64],
        serving_floor: Option<ContractVersion>,
    ) -> Self {
        let mut bundles = BTreeMap::new();
        let mut migration_edges = BTreeMap::new();
        let mut migration_bundles = BTreeMap::new();
        for (idx, bundle) in chain.iter().enumerate() {
            let stored = bundle.to_stored().expect("stored bundle");
            bundles.insert(
                (
                    bundle.lineage().as_str().to_owned(),
                    bundle.contract_version(),
                ),
                stored,
            );
            if idx + 1 < chain.len()
                && migrated_from_versions.contains(&bundle.contract_version().get())
            {
                let next = &chain[idx + 1];
                let (contract_src, migration_src) = match bundle.contract_version().get() {
                    2 => (V3_GATE_A_REQUIRED_CONTRACT, V3_GATE_A_MIGRATION),
                    3 => (V4_GATE_B_RENAME_CONTRACT, V4_RENAME_MIGRATION),
                    4 => (V5_DESTRUCTIVE_RETIRE_CONTRACT, V5_RETIRE_MIGRATION),
                    other => panic!("unexpected migrated parent version {other}"),
                };
                let (_compiled_next, migration_bundle) = compile_contract_migration_successor(
                    contract_src,
                    migration_src,
                    bundle.bundle(),
                )
                .expect("migration bundle compiles");
                let migration_hash = migration_bundle.bundle_hash();
                let migration_bytes = migration_bundle.canonical_bytes().to_vec();
                migration_bundles.insert(migration_hash, migration_bytes);
                migration_edges.insert(
                    bundle.bundle_hash(),
                    synthetic_migration_edge(
                        bundle.bundle_hash(),
                        next.bundle_hash(),
                        migration_hash,
                        (idx + 1) as u64,
                    ),
                );
            }
        }
        let tip = chain.last().expect("non-empty chain");
        let active_pointer = Some(ActiveCatalogPointerV1::new(
            tip.lineage().clone(),
            tip.contract_version(),
            tip.bundle_hash(),
        ));
        Self {
            active_pointer,
            bundles,
            migration_edges,
            migration_bundles,
            serving_floor,
            active_query_modules: BTreeMap::new(),
            query_modules: BTreeMap::new(),
            reactive_modules: BTreeMap::new(),
        }
    }

    fn publish_query_module(
        &mut self,
        bundle: &ValidatedContractBundle,
        module: &ValidatedQueryModule,
    ) {
        let stored = module.to_stored().expect("stored query module");
        let pointer = ActiveQueryModulePointerV1::new(
            module.module().name().clone(),
            module.module().version(),
            module.identity(),
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        );
        self.active_query_modules.insert(
            (
                bundle.lineage().as_str().to_owned(),
                bundle.contract_version(),
                bundle.bundle_hash(),
            ),
            pointer,
        );
        self.query_modules.insert(module.identity(), stored);
    }

    fn publish_reactive_module(&mut self, reactive: &ValidatedReactiveModule) {
        let stored = reactive.to_stored().expect("stored reactive module");
        self.reactive_modules.insert(reactive.identity(), stored);
    }
}

impl CatalogRepository for InMemoryWindowRepo {
    fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
        Ok(self.active_pointer.clone())
    }

    fn read_contract_bundle(
        &self,
        lineage: &ContractLineage,
        contract_version: ContractVersion,
    ) -> Result<Option<StoredContractBundleV1>, StorageError> {
        Ok(self
            .bundles
            .get(&(lineage.as_str().to_owned(), contract_version))
            .cloned())
    }

    fn read_contract_migration_edge(
        &self,
        predecessor: ContractBundleHash,
    ) -> Result<Option<StoredContractMigrationEdgeV1>, StorageError> {
        Ok(self.migration_edges.get(&predecessor).cloned())
    }

    fn read_contract_migration_bundle(
        &self,
        migration_bundle_hash: MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.migration_bundles.get(&migration_bundle_hash).cloned())
    }

    fn read_serving_floor_version(
        &self,
        _lineage: &ContractLineage,
    ) -> Result<Option<ContractVersion>, StorageError> {
        Ok(self.serving_floor)
    }
}

impl QueryModuleRepository for InMemoryWindowRepo {
    fn read_active_query_module(
        &self,
        contract_lineage: &ContractLineage,
        contract_version: ContractVersion,
        contract_bundle_hash: riffdb_types::ContractBundleHash,
    ) -> Result<Option<ActiveQueryModulePointerV1>, StorageError> {
        Ok(self
            .active_query_modules
            .get(&(
                contract_lineage.as_str().to_owned(),
                contract_version,
                contract_bundle_hash,
            ))
            .cloned())
    }

    fn read_query_module(
        &self,
        module_hash: QueryModuleHash,
    ) -> Result<Option<StoredQueryModuleV1>, StorageError> {
        Ok(self.query_modules.get(&module_hash).cloned())
    }
}

impl ReactiveModuleRepository for InMemoryWindowRepo {
    fn read_reactive_module(
        &self,
        module_hash: ReactiveModuleHash,
    ) -> Result<Option<StoredReactiveModuleV1>, StorageError> {
        Ok(self.reactive_modules.get(&module_hash).cloned())
    }
}

const V1_CONTRACT: &str = r#"
contract ServingSuite version 1 {
  enum TicketState {
    Open,
    Closed,
  }

  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field priority: i64
    field state: TicketState
    index by_org_priority (org_id, priority, ticket_id) cover (title, state)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketCreated {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    title: string<128>
  }

  command CreateTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input priority: i64
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket else DuplicateTicket {}
    set ticket.title = title
    set ticket.priority = priority
    set ticket.state = TicketState.Open
    emit TicketCreated { org_id: org_id, ticket_id: ticket_id, title: title }
    return Created { priority: ticket.priority }
  }
}
"#;

const V2_COMPATIBLE_OPTIONAL_CONTRACT: &str = r#"
contract ServingSuite version 2 {
  enum TicketState {
    Open,
    Closed,
  }

  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field priority: i64
    field state: TicketState
    field summary: optional<string<256>>
    index by_org_priority (org_id, priority, ticket_id) cover (title, state)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketCreated {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    title: string<128>
    summary: optional<string<256>>
  }

  command CreateTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input priority: i64
    input summary: optional<string<256>>
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket else DuplicateTicket {}
    set ticket.title = title
    set ticket.priority = priority
    set ticket.state = TicketState.Open
    set ticket.summary = summary
    emit TicketCreated { org_id: org_id, ticket_id: ticket_id, title: title, summary: summary }
    return Created { priority: ticket.priority, summary: ticket.summary }
  }
}
"#;

const V3_GATE_A_REQUIRED_CONTRACT: &str = r#"
contract ServingSuite version 3 {
  enum TicketState {
    Open,
    Closed,
  }

  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field priority: i64
    field state: TicketState
    field summary: optional<string<256>>
    field severity: i64
    index by_org_priority (org_id, priority, ticket_id) cover (title, state)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketCreated {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    title: string<128>
    summary: optional<string<256>>
  }

  command CreateTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input priority: i64
    input summary: optional<string<256>>
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket else DuplicateTicket {}
    set ticket.title = title
    set ticket.priority = priority
    set ticket.state = TicketState.Open
    set ticket.summary = summary
    set ticket.severity = 1
    emit TicketCreated { org_id: org_id, ticket_id: ticket_id, title: title, summary: summary }
    return Created { priority: ticket.priority, summary: ticket.summary }
  }
}
"#;

const V3_GATE_A_MIGRATION: &str = r#"
migration ServingSuite from 2 to 3 {
  transform Ticket {
    set severity = 1
  }
}
"#;

const V4_GATE_B_RENAME_CONTRACT: &str = r#"
contract ServingSuite version 4 {
  enum TicketState {
    Open,
    Closed,
  }

  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field headline: string<128>
    field priority: i64
    field state: TicketState
    field summary: optional<string<256>>
    field severity: i64
    index by_org_priority (org_id, priority, ticket_id) cover (headline, state)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketCreated {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    title: string<128>
    summary: optional<string<256>>
  }

  command CreateTicket {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input priority: i64
    input summary: optional<string<256>>
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket else DuplicateTicket {}
    set ticket.headline = title
    set ticket.priority = priority
    set ticket.state = TicketState.Open
    set ticket.summary = summary
    set ticket.severity = 1
    emit TicketCreated { org_id: org_id, ticket_id: ticket_id, title: title, summary: summary }
    return Created { priority: ticket.priority, summary: ticket.summary }
  }
}
"#;

const V4_RENAME_MIGRATION: &str = r#"
migration ServingSuite from 3 to 4 {
  rename field Ticket.title to headline
}
"#;

const V5_DESTRUCTIVE_RETIRE_CONTRACT: &str = r#"
contract ServingSuite version 5 {
  enum TicketState {
    Open,
    Closed,
  }

  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field headline: string<128>
    field priority: i64
    field state: TicketState
    field summary: optional<string<256>>
    field severity_u64: u64
    index by_org_priority (org_id, priority, ticket_id) cover (headline, state)
  }

  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }

  event TicketCreated {
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    title: string<128>
    summary: optional<string<256>>
  }

  command CreateTicketV5 {
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input priority: i64
    input summary: optional<string<256>>
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket else DuplicateTicket {}
    set ticket.headline = title
    set ticket.priority = priority
    set ticket.state = TicketState.Open
    set ticket.summary = summary
    set ticket.severity_u64 = 1
    emit TicketCreated { org_id: org_id, ticket_id: ticket_id, title: title, summary: summary }
    return Created { priority: ticket.priority, summary: ticket.summary }
  }
}
"#;

const V5_RETIRE_MIGRATION: &str = r#"
migration ServingSuite from 4 to 5 {
  retire command CreateTicket
  transform Ticket {
    require old.severity >= 0
    replace severity with severity_u64 using checked_i64_to_u64
  }
}
"#;

fn build_four_version_coexistence_chain() -> Vec<ValidatedContractBundle> {
    let v1 = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_source(V1_CONTRACT).expect("v1 compiles"),
    )
    .expect("v1 valid");
    let v2 = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_successor(V2_COMPATIBLE_OPTIONAL_CONTRACT, v1.bundle())
            .expect("v2 compiles"),
    )
    .expect("v2 valid");
    let (v3_raw, _) = compile_contract_migration_successor(
        V3_GATE_A_REQUIRED_CONTRACT,
        V3_GATE_A_MIGRATION,
        v2.bundle(),
    )
    .expect("v3 Gate A migration compiles");
    let v3 = ValidatedContractBundle::from_compiler_bundle(v3_raw).expect("v3 valid");
    let (v4_raw, _migration) = compile_contract_migration_successor(
        V4_GATE_B_RENAME_CONTRACT,
        V4_RENAME_MIGRATION,
        v3.bundle(),
    )
    .expect("v4 rename migration compiles");
    let v4 = ValidatedContractBundle::from_compiler_bundle(v4_raw).expect("v4 valid");
    vec![v1, v2, v3, v4]
}

#[test]
fn optional_command_input_and_write_addition_is_compatible_without_k110() {
    let v1 = compile_contract_source(V1_CONTRACT).expect("v1 compiles");

    // 1. Unchanged outcome (`return Created { priority: ticket.priority }`) -> `Compatible`.
    let v2_same_outcome_src = V2_COMPATIBLE_OPTIONAL_CONTRACT.replace(
        "return Created { priority: ticket.priority, summary: ticket.summary }",
        "return Created { priority: ticket.priority }",
    );
    let v2_same_outcome =
        compile_contract_successor(&v2_same_outcome_src, &v1).expect("v2 same outcome compiles");
    let same_outcome_report = compare_successor(
        &v1,
        ContractCandidateV1::new(
            v2_same_outcome.schema(),
            v2_same_outcome.commands(),
            v2_same_outcome.projections(),
            v2_same_outcome.mcp_command_names(),
        )
        .expect("candidate"),
    )
    .expect("compare successor");
    assert_eq!(
        same_outcome_report.overall(),
        CompatibilityClass::Compatible,
        "appending optional command input + setting newly added optional entity/event fields with unchanged outcome must classify as Compatible: {same_outcome_report:?}"
    );

    // 2. Also appending optional outcome field (`summary: ticket.summary`) -> `RequiresExplicitVersion` (still zero RDB-K110).
    let v2 = compile_contract_successor(V2_COMPATIBLE_OPTIONAL_CONTRACT, &v1).expect("v2 compiles");
    let candidate = ContractCandidateV1::new(
        v2.schema(),
        v2.commands(),
        v2.projections(),
        v2.mcp_command_names(),
    )
    .expect("candidate");
    let report = compare_successor(&v1, candidate).expect("compare successor");
    assert_eq!(
        report.overall(),
        CompatibilityClass::RequiresExplicitVersion,
        "also appending an optional outcome field classifies as RequiresExplicitVersion without RDB-K110: {report:?}"
    );
}

#[test]
fn serving_window_preserves_floor_across_compatible_gate_a_and_rename_then_resets_on_retire() {
    let mut chain = build_four_version_coexistence_chain();
    assert!(transition_preserves_serving_floor(&chain[0], &chain[1]));
    assert!(transition_preserves_serving_floor(&chain[1], &chain[2]));
    assert!(transition_preserves_serving_floor(&chain[2], &chain[3]));

    let repo_v4 = InMemoryWindowRepo::from_chain(&chain, &[2, 3], None);
    let snapshot_v4 = ActiveCatalogSnapshot::read(&repo_v4)
        .expect("read v4 snapshot")
        .expect("active catalog");
    assert_eq!(
        snapshot_v4.serving_floor_version(),
        ContractVersion::new(1).expect("v1")
    );
    assert_eq!(snapshot_v4.serving_window_bundles().len(), 4);

    // Explicit `retire-before 3` raises `v_floor` monotonically to 3.
    let repo_retired_to_v3 =
        InMemoryWindowRepo::from_chain(&chain, &[2, 3], Some(ContractVersion::new(3).expect("v3")));
    let snapshot_retired = ActiveCatalogSnapshot::read(&repo_retired_to_v3)
        .expect("read retired snapshot")
        .expect("active catalog");
    assert_eq!(
        snapshot_retired.serving_floor_version(),
        ContractVersion::new(3).expect("v3")
    );
    assert_eq!(snapshot_retired.serving_window_bundles().len(), 2);

    // Destructive Gate B `retire field Ticket.severity` advances `v_floor = v_active` (v5).
    let (v5_raw, _) = compile_contract_migration_successor(
        V5_DESTRUCTIVE_RETIRE_CONTRACT,
        V5_RETIRE_MIGRATION,
        chain[3].bundle(),
    )
    .expect("v5 retire migration compiles");
    let v5 = ValidatedContractBundle::from_compiler_bundle(v5_raw).expect("v5 valid");
    assert!(!transition_preserves_serving_floor(&chain[3], &v5));
    chain.push(v5);

    let repo_v5 = InMemoryWindowRepo::from_chain(&chain, &[2, 3, 4], None);
    let snapshot_v5 = ActiveCatalogSnapshot::read(&repo_v5)
        .expect("read v5 snapshot")
        .expect("active catalog");
    assert_eq!(
        snapshot_v5.serving_floor_version(),
        ContractVersion::new(5).expect("v5")
    );
    assert_eq!(snapshot_v5.serving_window_bundles().len(), 1);
}

#[test]
fn serving_window_caps_at_eight_consecutive_versions() {
    let mut chain = Vec::new();
    let v1 = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_source(V1_CONTRACT).expect("v1 compiles"),
    )
    .expect("v1 valid");
    chain.push(v1);

    for version in 2..=10_u64 {
        let mut extra_fields = String::new();
        for idx in 2..=version {
            extra_fields.push_str(&format!("    field note_{idx}: optional<string<64>>\n"));
        }
        let source = format!(
            r#"
contract ServingSuite version {version} {{
  enum TicketState {{
    Open,
    Closed,
  }}

  entity Ticket {{
    key (org_id: uuid, ticket_id: uuid)
    field title: string<128>
    field priority: i64
    field state: TicketState
{extra_fields}    index by_org_priority (org_id, priority, ticket_id) cover (title, state)
  }}

  aggregate Tickets {{
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }}

  event TicketCreated {{
    partition_by (org_id)
    org_id: uuid
    ticket_id: uuid
    title: string<128>
  }}

  command CreateTicket {{
    input req_key: string<128>
    input org_id: uuid
    input ticket_id: uuid
    input title: string<128>
    input priority: i64
    idempotency_key req_key
    create Ticket(org_id, ticket_id) as ticket else DuplicateTicket {{}}
    set ticket.title = title
    set ticket.priority = priority
    set ticket.state = TicketState.Open
    emit TicketCreated {{ org_id: org_id, ticket_id: ticket_id, title: title }}
    return Created {{ priority: ticket.priority }}
  }}
}}
"#
        );
        let next = ValidatedContractBundle::from_compiler_bundle(
            compile_contract_successor(&source, chain.last().expect("parent").bundle())
                .expect("successor compiles"),
        )
        .expect("successor valid");
        chain.push(next);
    }

    let repo = InMemoryWindowRepo::from_chain(&chain, &[], None);
    let snapshot = ActiveCatalogSnapshot::read(&repo)
        .expect("read v10 snapshot")
        .expect("active catalog");
    assert_eq!(
        snapshot.serving_floor_version(),
        ContractVersion::new(3).expect("v3"),
        "10 compatible versions must cap the active window at [v3 ..= v10] (8 versions)"
    );
    assert_eq!(
        snapshot.serving_window_bundles().len(),
        MAX_ACTIVE_SERVING_VERSIONS
    );

    let window = snapshot.load_serving_window(&repo).expect("load window");
    assert_eq!(window.len(), MAX_ACTIVE_SERVING_VERSIONS);
    assert_eq!(window.floor_version(), ContractVersion::new(3).expect("v3"));
    assert_eq!(
        window.active_version(),
        ContractVersion::new(10).expect("v10")
    );
    assert!(
        window
            .member_for_version(ContractVersion::new(2).expect("v2"))
            .is_none()
    );

    // Explicitly constructing a 9-member CatalogServingWindowV1 fails closed.
    let nine_members = chain[1..]
        .iter()
        .map(|bundle| {
            ServingVersionMemberV1::new(bundle.clone(), None, Vec::new()).expect("valid member")
        })
        .collect::<Vec<_>>();
    assert_eq!(nine_members.len(), 9);
    let err = CatalogServingWindowV1::new(nine_members).expect_err("9 members must fail closed");
    assert_eq!(err.kind(), CatalogErrorKind::ActiveCatalogMismatch);
}

#[test]
fn index_layout_epoch_is_stable_across_unrelated_fields_and_renames_but_advances_on_cover_change() {
    let chain = build_four_version_coexistence_chain();
    let epoch_for = |bundle: &ValidatedContractBundle| {
        let schema = bundle.bundle().schema();
        let entity = &schema.entities()[0];
        let index = &entity.indexes()[0];
        compute_index_layout_epoch_v1(schema, entity, index).expect("layout epoch")
    };

    let e1 = epoch_for(&chain[0]);
    let e2 = epoch_for(&chain[1]);
    let e3 = epoch_for(&chain[2]);
    let e4 = epoch_for(&chain[3]);
    assert_eq!(
        e1, e2,
        "adding optional entity/command/event fields must not change physical index layout epoch"
    );
    assert_eq!(
        e2, e3,
        "adding an unrelated required field must not change physical index layout epoch"
    );
    assert_eq!(
        e3, e4,
        "symbolic field rename preserving numeric FieldId must not change physical index layout epoch"
    );

    // Changing `cover (headline, state)` to `cover (headline, state, severity)` advances epoch.
    let changed_cover_source = V4_GATE_B_RENAME_CONTRACT.replace(
        "index by_org_priority (org_id, priority, ticket_id) cover (headline, state)",
        "index by_org_priority_v2 (org_id, priority, ticket_id) cover (headline, state, severity)",
    );
    let changed_cover_bundle = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_source(&changed_cover_source.replace("version 4", "version 1"))
            .expect("cover-extended contract compiles"),
    )
    .expect("valid bundle");
    let e_changed = epoch_for(&changed_cover_bundle);
    assert_ne!(
        e4, e_changed,
        "changing covered fields must produce a distinct physical index layout epoch"
    );
}

#[test]
fn serving_window_resolves_pinned_query_and_reactive_modules_and_binds_null_fill_masks() {
    let chain = build_four_version_coexistence_chain();
    let v1 = &chain[0];
    let v2 = &chain[1];
    let v3 = &chain[2];
    let v4 = &chain[3];

    let q_v1_src = r#"
query ListTickets($org_id: Ticket.org_id) {
    many tickets from Ticket
        where org_id == $org_id
        order by priority asc, ticket_id asc
        take 10
    return Found { tickets: tickets { ticket_id title state } }
    outcomes Found
}
"#;
    let q_v2_src = r#"
query ListTickets($org_id: Ticket.org_id) {
    many tickets from Ticket
        where org_id == $org_id
        order by priority asc, ticket_id asc
        take 10
    return Found { tickets: tickets { ticket_id title state summary } }
    outcomes Found
}
"#;
    let q_v4_src = r#"
query ListTickets($org_id: Ticket.org_id) {
    many tickets from Ticket
        where org_id == $org_id
        order by priority asc, ticket_id asc
        take 10
    return Found { tickets: tickets { ticket_id headline state summary severity } }
    outcomes Found
}
"#;

    let build_qm = |version_num: u64, src: &str, bundle: &ValidatedContractBundle| {
        let candidate = QueryModuleCandidate::new(
            QueryModuleName::new("ticket_queries").expect("module name"),
            QueryModuleVersion::new(version_num).expect("module version"),
            vec![NamedQuerySource::new("ListTickets", src).expect("named query")],
        )
        .expect("module candidate");
        ValidatedQueryModule::compile(candidate, bundle).expect("validated query module")
    };

    let qm_v1 = build_qm(1, q_v1_src, v1);
    let qm_v2 = build_qm(2, q_v2_src, v2);
    let qm_v4 = build_qm(4, q_v4_src, v4);

    let reactive_v1_src = r#"
reactive ticket_watchers version 1 {
  stream created_feed($org_id: Ticket.org_id) {
    partition (org_id = $org_id);
    event TicketCreated select (
      org_id,
      ticket_id,
      title
    );
  }
}
"#;
    let rm_v1 = ValidatedReactiveModule::compile(reactive_v1_src, v1, std::slice::from_ref(&qm_v1))
        .expect("reactive module v1");

    let mut repo = InMemoryWindowRepo::from_chain(&chain, &[2, 3], None);
    repo.publish_query_module(v1, &qm_v1);
    repo.publish_query_module(v2, &qm_v2);
    repo.publish_query_module(v4, &qm_v4);
    repo.publish_reactive_module(&rm_v1);

    let snapshot = ActiveCatalogSnapshot::read(&repo)
        .expect("read snapshot")
        .expect("active catalog");
    let window = snapshot
        .load_serving_window_with_reactive(&repo, &repo, &[rm_v1.identity()])
        .expect("serving window with reactive");

    assert!(window.member_for_query_module(qm_v1.identity()).is_some());
    assert!(window.member_for_query_module(qm_v2.identity()).is_some());
    assert!(window.member_for_query_module(qm_v4.identity()).is_some());
    assert!(
        window
            .resolve_reactive_module_in_window(&repo, &repo, rm_v1.identity())
            .expect("resolve reactive")
            .is_some()
    );

    // Check `bind_query_program` for v2 (optional `summary` added over v1):
    // v1 writer MUST be allowed with `NullFillMask` containing `summary`'s FieldId.
    let parsed_v2 = parse_query(q_v2_src).expect("parse v2 query");
    let catalog_v2 = SymbolicCatalog::from_bundle(v2.bundle()).expect("v2 symbolic catalog");
    let compiled_v2 = compile_query(&parsed_v2, &catalog_v2).expect("compile v2 query");
    let bound_v2 = snapshot
        .bind_query_program(&compiled_v2)
        .expect("bind v2 query program");
    let mat_v2 = bound_v2
        .internal_lineage_materialization()
        .expect("lineage materialization attached");
    let ticket_id = v2.bundle().schema().entities()[0].id();
    let summary_field_id = v2.bundle().schema().entities()[0]
        .record()
        .fields()
        .iter()
        .find(|f| f.name() == "summary")
        .expect("summary field")
        .id();
    let v1_null_fill = mat_v2
        .entity_rule(ticket_id)
        .expect("ticket entity rule")
        .null_fill_for_writer(v1.contract_version(), v1.bundle_hash())
        .expect("v1 writer must be allowed for v2 query via NullFillMask");
    assert_eq!(
        v1_null_fill,
        &[summary_field_id],
        "v2 query reading untouched v1 row must null-fill only optional `summary`"
    );

    // Check `bind_query_program` for v4 (required `severity` added in v3, `title -> headline` renamed in v4):
    // - v1 and v2 writers MUST NOT be in `allowed_writers` for a v4 query projecting required `severity`
    //   (never fabricate non-null defaults without row migration!).
    // - v3 and v4 writers MUST both be allowed (because `title` and `headline` share the exact numeric FieldId!).
    let parsed_v4 = parse_query(q_v4_src).expect("parse v4 query");
    let catalog_v4 = SymbolicCatalog::from_bundle(v4.bundle()).expect("v4 symbolic catalog");
    let compiled_v4 = compile_query(&parsed_v4, &catalog_v4).expect("compile v4 query");
    let bound_v4 = snapshot
        .bind_query_program(&compiled_v4)
        .expect("bind v4 query program");
    let rule_v4 = bound_v4
        .internal_lineage_materialization()
        .expect("v4 materialization")
        .entity_rule(ticket_id)
        .expect("ticket rule");
    assert!(
        rule_v4
            .null_fill_for_writer(v1.contract_version(), v1.bundle_hash())
            .is_none(),
        "required field `severity` has no NullFillMask on unmigrated v1 writer; must fail closed"
    );
    assert!(
        rule_v4
            .null_fill_for_writer(v2.contract_version(), v2.bundle_hash())
            .is_none(),
        "required field `severity` has no NullFillMask on unmigrated v2 writer; must fail closed"
    );
    assert!(
        rule_v4
            .null_fill_for_writer(v3.contract_version(), v3.bundle_hash())
            .is_some(),
        "v3 writer shares numeric FieldId across `title -> headline` rename and must be allowed"
    );
    assert!(
        rule_v4
            .null_fill_for_writer(v4.contract_version(), v4.bundle_hash())
            .is_some()
    );

    // Check `bind_query_program` for v1 query while v4 is active:
    // v1 query reads v1, v2, v3, and v4 writers cleanly (ignoring newly added v2/v3 fields and projecting `headline` back as `title` by numeric FieldId!).
    let parsed_v1 = parse_query(q_v1_src).expect("parse v1 query");
    let catalog_v1 = SymbolicCatalog::from_bundle(v1.bundle()).expect("v1 symbolic catalog");
    let compiled_v1 = compile_query(&parsed_v1, &catalog_v1).expect("compile v1 query");
    let bound_v1 = snapshot
        .bind_query_program(&compiled_v1)
        .expect("bind v1 query program");
    let rule_v1 = bound_v1
        .internal_lineage_materialization()
        .expect("v1 materialization")
        .entity_rule(ticket_id)
        .expect("ticket rule");
    for member in [&v1, &v2, &v3, &v4] {
        assert!(
            rule_v1
                .null_fill_for_writer(member.contract_version(), member.bundle_hash())
                .is_some(),
            "v1 query must read rows written by {} in [v1..=v4]",
            member.contract_version()
        );
    }

    // Retiring versions `< 2` rejects `bind_query_program` and `resolve_query_module_in_window` for v1!
    let mut retired_repo = repo;
    retired_repo.serving_floor = Some(ContractVersion::new(2).expect("v2"));
    let retired_snapshot = ActiveCatalogSnapshot::read(&retired_repo)
        .expect("read retired snapshot")
        .expect("active catalog");
    let err = retired_snapshot
        .bind_query_program(&compiled_v1)
        .expect_err("retired v1 query program must be rejected");
    assert_eq!(err.kind(), CatalogErrorKind::ActiveCatalogMismatch);
    let retired_window = retired_snapshot
        .load_serving_window(&retired_repo)
        .expect("load retired window");
    assert!(
        retired_window
            .resolve_query_module_in_window(&retired_repo, qm_v1.identity())
            .expect("lookup retired module")
            .is_none()
    );
}

#[test]
fn expanding_index_cover_preserves_serving_floor_and_shrinking_index_cover_closes_it() {
    let chain = build_four_version_coexistence_chain();
    let v4 = &chain[3];

    let v5_expanded_src = V4_GATE_B_RENAME_CONTRACT
        .replace("version 4", "version 5")
        .replace(
            "index by_org_priority (org_id, priority, ticket_id) cover (headline, state)",
            "index by_org_priority (org_id, priority, ticket_id) cover (headline, state, severity)",
        );
    let v5_expanded = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_successor(&v5_expanded_src, v4.bundle())
            .expect("compile cover-expanded v5"),
    )
    .expect("validate v5 expanded");
    assert!(
        transition_preserves_serving_floor(v4, &v5_expanded),
        "expanding index cover(...) with identical key layout must preserve serving floor"
    );

    let v5_shrunk_src = V4_GATE_B_RENAME_CONTRACT
        .replace("version 4", "version 5")
        .replace(
            "index by_org_priority (org_id, priority, ticket_id) cover (headline, state)",
            "index by_org_priority (org_id, priority, ticket_id) cover (headline)",
        );
    let v5_shrunk = ValidatedContractBundle::from_compiler_bundle(
        compile_contract_successor(&v5_shrunk_src, v4.bundle()).expect("compile cover-shrunk v5"),
    )
    .expect("validate v5 shrunk");
    assert!(
        !transition_preserves_serving_floor(v4, &v5_shrunk),
        "shrinking index cover(...) must close predecessor serving floor"
    );
}
