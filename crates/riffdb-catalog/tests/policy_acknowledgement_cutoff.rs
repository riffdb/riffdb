//! F-54: a role or row-policy change is declared, and a V27 edge proves it.
//!
//! A successor that removes, changes, or adds a contract role, or a row
//! policy over an entity its parent already defines, cannot be deployed
//! directly; it needs a migration that acknowledges each one by name. Such a
//! successor is the only kind of bundle written as `BUNDLE_FORMAT_VERSION_V27`.
//! Deployment refuses a candidate that makes such a change below V27 or with a
//! report that hides it, so every stored edge that changes authority is V27.
//! Loading a stored V27 edge recomputes the difference from the two bundles
//! and refuses an edge whose report misstates it or whose migration does not
//! acknowledge it. Edges stored below V27 keep loading under the rules they
//! were written with.
// req: MIG-015, SEC-001

use std::collections::BTreeMap;

use riffdb_catalog::{
    ActiveCatalogSnapshot, CatalogErrorKind, ReadOnlyCatalogHistoryEvidenceV1,
    ReadOnlyCatalogHistoryOutcomeV1, ValidatedContractBundle, ValidatedMigrationPlan,
    prepare_catalog_activation, validate_catalog_history_read_only_v1,
};
use riffdb_contract_compiler::{
    compile_contract_migration_successor, compile_contract_source, compile_contract_successor,
    compile_migration_source,
};
use riffdb_contract_ir::{
    BUNDLE_FORMAT_VERSION_V26, BUNDLE_FORMAT_VERSION_V27, CompatibilityReport, ContractBundle,
    MigrationBundleV1, MigrationStepId, MigrationStepKindV1, MigrationStepV1,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AuditPrincipalV1, BackupIntegrityChecksumV1, CatalogRepository,
    ContractMigrationArtifactFileV1, ContractMigrationArtifactsV1,
    ContractMigrationOperationArtifactsV1, EvidencePageLimit, HistoricalActiveCatalogEvidence,
    HistoricalBundleBytes, HistoricalBundleEvidence, HistoricalEvidenceCursor,
    HistoricalEvidenceEnd, HistoricalEvidencePage, HistoricalSemanticEvidence, OpenSessionId,
    StorageError, StorageErrorKind, StoredContractBundleV1, StoredContractMigrationEdgeV1,
    StoredContractMigrationRecordV1, StoredContractWriteRetirementV1,
};
use riffdb_types::{
    ActorId, ActorKind, AdministrationSequence, BackupNameV1, CapabilityId, ContractBundleHash,
    ContractLineage, ContractMigrationInputHash, ContractMigrationOperationId,
    ContractMigrationValidationDigest, ContractVersion, DatabaseId, MigrationBundleHash,
};

const PARENT: &str = r#"
contract PolicyCutoff version 1 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field status: i64
  }
  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }
  row policy TicketAccess on Ticket {
    allow read when true
  }
  command OpenTicket {
    input req_id: string<128>
    input org_id: uuid
    input ticket_id: uuid
    idempotency_key req_id
    create Ticket(org_id, ticket_id) as ticket else Exists {}
    set ticket.status = 1
    return Opened {}
  }
  command CloseTicket {
    input req_id: string<128>
    input org_id: uuid
    input ticket_id: uuid
    idempotency_key req_id
    mutate Ticket(org_id, ticket_id) as ticket else Missing {}
    overwrite ticket.status = 2
    return Closed {}
  }
  role OperatorRole {
    commands (OpenTicket)
  }
}
"#;

/// One undeclared change a successor can make, with the acknowledgement that
/// declares it.
struct Change {
    name: &'static str,
    from: &'static str,
    to: &'static str,
    acknowledgement: &'static str,
}

const CHANGES: [Change; 6] = [
    Change {
        name: "role changed",
        from: "    commands (OpenTicket)\n",
        to: "    commands (OpenTicket, CloseTicket)\n",
        acknowledgement: "acknowledge role OperatorRole",
    },
    Change {
        name: "role removed",
        from: "  role OperatorRole {\n    commands (OpenTicket)\n  }\n",
        to: "",
        acknowledgement: "acknowledge role OperatorRole",
    },
    Change {
        name: "role added",
        from: "  role OperatorRole {\n",
        to: "  role AuditorRole {\n    commands (CloseTicket)\n  }\n  role OperatorRole {\n",
        acknowledgement: "acknowledge role AuditorRole",
    },
    Change {
        name: "row policy changed",
        from: "    allow read when true\n",
        to: "    allow read when status == 1\n",
        acknowledgement: "acknowledge row_policy TicketAccess",
    },
    Change {
        name: "row policy removed",
        from: "  row policy TicketAccess on Ticket {\n    allow read when true\n  }\n",
        to: "",
        acknowledgement: "acknowledge row_policy TicketAccess",
    },
    Change {
        name: "row policy added on an existing entity",
        from: "  row policy TicketAccess on Ticket {\n",
        to: concat!(
            "  row policy TicketAudit on Ticket {\n    allow read when status == 2\n  }\n",
            "  row policy TicketAccess on Ticket {\n",
        ),
        acknowledgement: "acknowledge row_policy TicketAudit",
    },
];

fn successor_source(change: &Change) -> String {
    let source = PARENT.replacen("version 1", "version 2", 1);
    let changed = source.replacen(change.from, change.to, 1);
    assert_ne!(changed, source, "{}", change.name);
    changed
}

fn migration_source(body: &str) -> String {
    format!("migration PolicyCutoff from 1 to 2 {{\n{body}\n}}\n")
}

fn parent() -> ContractBundle {
    compile_contract_source(PARENT).expect("parent compiles")
}

fn checked(bundle: &ContractBundle) -> ValidatedContractBundle {
    ValidatedContractBundle::from_compiler_bundle(bundle.clone()).expect("catalog bundle")
}

/// The same successor content with a stored compatibility report that leaves
/// out what `keep` rejects. Built through the public constructor, so its
/// version is whatever that report selects.
fn with_report_entries(bundle: &ContractBundle, keep: impl Fn(&str) -> bool) -> ContractBundle {
    let entries = bundle
        .compatibility()
        .entries()
        .iter()
        .filter(|entry| keep(entry.affected_path()))
        .cloned()
        .collect::<Vec<_>>();
    ContractBundle::new_with_workflows_and_row_policies(
        bundle.compiler_version(),
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.parent(),
        bundle.source_hash(),
        bundle.ledger().clone(),
        bundle.schema().clone(),
        bundle.workflows().workflows().to_vec(),
        bundle.row_policies().clone(),
        bundle.commands().to_vec(),
        bundle.projections().to_vec(),
        bundle.schema_artifacts().to_vec(),
        bundle.mcp_command_names().clone(),
        CompatibilityReport::successor(entries).expect("compatibility report"),
    )
    .expect("the constructor does not recompute the report; the catalog does")
}

fn is_policy_finding(path: &str) -> bool {
    path.starts_with("role:") || path.starts_with("row_policy:")
}

#[derive(Default)]
struct Repository {
    active: Option<ActiveCatalogPointerV1>,
    bundles: Vec<StoredContractBundleV1>,
    edges: BTreeMap<ContractBundleHash, StoredContractMigrationEdgeV1>,
    migrations: BTreeMap<MigrationBundleHash, Vec<u8>>,
}

impl Repository {
    fn chain(parent: &ContractBundle, successor: &ContractBundle) -> Self {
        let parent = checked(parent).to_stored().expect("stored parent");
        let successor = checked(successor).to_stored().expect("stored successor");
        Self {
            active: Some(ActiveCatalogPointerV1::from_bundle(&successor)),
            bundles: vec![parent, successor],
            ..Self::default()
        }
    }

    fn with_edge(
        mut self,
        parent: &ContractBundle,
        successor: &ContractBundle,
        migration: MigrationBundleHash,
    ) -> Self {
        self.edges.insert(
            parent.bundle_hash(),
            migration_edge(parent.bundle_hash(), successor.bundle_hash(), migration),
        );
        self
    }

    fn retaining(mut self, migration: &MigrationBundleV1) -> Self {
        self.migrations.insert(
            migration.bundle_hash(),
            migration.canonical_bytes().to_vec(),
        );
        self
    }

    fn load(&self) -> Result<(), CatalogErrorKind> {
        ActiveCatalogSnapshot::read(self)
            .map(|snapshot| {
                snapshot.expect("active catalog present");
            })
            .map_err(|error| error.kind())
    }
}

impl CatalogRepository for Repository {
    fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
        Ok(self.active.clone())
    }

    fn read_contract_bundle(
        &self,
        lineage: &ContractLineage,
        contract_version: ContractVersion,
    ) -> Result<Option<StoredContractBundleV1>, StorageError> {
        Ok(self
            .bundles
            .iter()
            .find(|bundle| {
                bundle.lineage() == lineage && bundle.contract_version() == contract_version
            })
            .cloned())
    }

    fn read_contract_migration_edge(
        &self,
        predecessor: ContractBundleHash,
    ) -> Result<Option<StoredContractMigrationEdgeV1>, StorageError> {
        Ok(self.edges.get(&predecessor).cloned())
    }

    fn read_contract_migration_bundle(
        &self,
        migration: MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.migrations.get(&migration).cloned())
    }
}

fn migration_edge(
    parent: ContractBundleHash,
    candidate: ContractBundleHash,
    migration: MigrationBundleHash,
) -> StoredContractMigrationEdgeV1 {
    let artifacts = ContractMigrationArtifactsV1::new(parent, candidate, migration);
    let operation = ContractMigrationOperationId::from_unix_milliseconds_and_random(7, [7; 10])
        .expect("operation id");
    let sequence = AdministrationSequence::new(7).expect("administration sequence");
    let file = ContractMigrationArtifactFileV1::new(128, [7; 32]).expect("artifact file");
    let record = StoredContractMigrationRecordV1::new(
        DatabaseId::from_unix_milliseconds_and_random(1, [1; 10]).expect("database id"),
        operation,
        ContractMigrationInputHash::from_bytes([7; 32]),
        artifacts,
        ContractMigrationOperationArtifactsV1::new(file, file),
        BackupNameV1::new("pre-migration".to_owned()).expect("backup name"),
        BackupIntegrityChecksumV1::new(vec![7; 32]).expect("checksum"),
        AuditPrincipalV1::new(
            ActorId::new("test-operator").expect("actor"),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1, [2; 10]).expect("capability"),
            std::num::NonZeroU64::MIN,
        ),
        None,
        None,
        None,
        1,
        1,
        1,
        ContractMigrationValidationDigest::from_bytes([7; 32]),
        sequence,
    )
    .expect("migration record");
    StoredContractMigrationEdgeV1::new(
        StoredContractWriteRetirementV1::new(artifacts, operation, sequence),
        record,
    )
    .expect("migration edge")
}

#[test]
fn v27_is_written_only_for_a_successor_that_changes_a_role_or_row_policy() {
    let parent = parent();
    assert!(parent.format_version() < BUNDLE_FORMAT_VERSION_V27);
    let unchanged =
        compile_contract_successor(&PARENT.replacen("version 1", "version 2", 1), &parent)
            .expect("unchanged successor compiles");
    assert_eq!(
        unchanged.format_version(),
        parent.format_version(),
        "a successor that changes no role or row policy keeps its least-sufficient version"
    );
    Repository::chain(&parent, &unchanged)
        .load()
        .expect("an ordinary edge loads");
    for change in &CHANGES {
        let successor = compile_contract_successor(&successor_source(change), &parent)
            .unwrap_or_else(|error| panic!("{} compiles: {error:?}", change.name));
        assert_eq!(
            successor.format_version(),
            BUNDLE_FORMAT_VERSION_V27,
            "{}",
            change.name
        );
        assert_eq!(successor.grammar_version(), BUNDLE_FORMAT_VERSION_V27);
        assert_eq!(successor.ir_version(), BUNDLE_FORMAT_VERSION_V27);
    }
}

#[test]
fn a_role_or_row_policy_change_cannot_be_deployed_without_a_migration() {
    let parent = parent();
    let parent_checked = checked(&parent);
    let stored = parent_checked.to_stored().expect("stored parent");
    let repository = Repository {
        active: Some(ActiveCatalogPointerV1::from_bundle(&stored)),
        bundles: vec![stored],
        ..Repository::default()
    };
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("active read")
        .expect("active present");
    for change in &CHANGES {
        let successor = compile_contract_successor(&successor_source(change), &parent)
            .unwrap_or_else(|error| panic!("{} compiles: {error:?}", change.name));
        assert!(
            successor
                .compatibility()
                .entries()
                .iter()
                .any(|entry| is_policy_finding(entry.affected_path())),
            "{} is reported",
            change.name
        );
        let error =
            prepare_catalog_activation(successor, Some(parent.contract_version()), Some(&active))
                .err()
                .unwrap_or_else(|| panic!("{} must not deploy directly", change.name));
        assert_eq!(
            error.kind(),
            CatalogErrorKind::IncompatibleContract,
            "{}",
            change.name
        );
    }
}

#[test]
fn a_migration_must_acknowledge_each_change_by_name_and_is_then_admitted() {
    let parent = parent();
    for change in &CHANGES {
        let successor = compile_contract_successor(&successor_source(change), &parent)
            .unwrap_or_else(|error| panic!("{} compiles: {error:?}", change.name));
        compile_migration_source(&migration_source(""), &parent, &successor)
            .expect_err("a migration that acknowledges nothing does not cover the change");
        let migration = compile_migration_source(
            &migration_source(&format!("  {}", change.acknowledgement)),
            &parent,
            &successor,
        )
        .unwrap_or_else(|error| panic!("{} acknowledged: {error:?}", change.name));
        ValidatedMigrationPlan::from_lineage_artifact_bytes(
            vec![checked(&parent)],
            checked(&successor),
            migration.canonical_bytes(),
        )
        .unwrap_or_else(|error| panic!("{} admitted: {error:?}", change.name));
    }
}

#[test]
fn a_row_policy_added_with_its_new_entity_needs_no_acknowledgement() {
    let parent = parent();
    let source = PARENT.replacen("version 1", "version 2", 1).replacen(
        "  aggregate Tickets {\n",
        concat!(
            "  entity Note {\n    key (org_id: uuid, note_id: uuid)\n    field body: string<64>\n  }\n",
            "  aggregate Notes {\n    root Note\n    partition_by org_id\n",
            "    conflict_key (org_id, note_id)\n  }\n",
            "  row policy NoteAccess on Note {\n    allow read when true\n  }\n",
            "  aggregate Tickets {\n",
        ),
        1,
    );
    let successor = compile_contract_successor(&source, &parent).expect("successor compiles");
    assert!(
        !successor
            .compatibility()
            .entries()
            .iter()
            .any(|entry| is_policy_finding(entry.affected_path())),
        "a policy over an entity with no existing rows protects nothing that exists: {:?}",
        successor.compatibility().entries()
    );
    Repository::chain(&parent, &successor)
        .load()
        .expect("the additive edge loads");
}

/// A successor that changes both a role and a row policy.
fn doubly_changed_successor(parent: &ContractBundle) -> ContractBundle {
    let source = PARENT
        .replacen("version 1", "version 2", 1)
        .replacen(CHANGES[0].from, CHANGES[0].to, 1)
        .replacen(CHANGES[3].from, CHANGES[3].to, 1);
    compile_contract_successor(&source, parent).expect("doubly changed successor compiles")
}

#[test]
fn a_v27_edge_whose_stored_report_misstates_the_change_fails_load() {
    let parent = parent();
    let honest = doubly_changed_successor(&parent);
    // Hiding one of two findings leaves a V27 bundle, built by the public
    // constructor with no re-versioning, whose report is no longer true.
    let misstated = with_report_entries(&honest, |path| !path.starts_with("row_policy:"));
    assert_eq!(misstated.format_version(), BUNDLE_FORMAT_VERSION_V27);
    assert_eq!(
        Repository::chain(&parent, &misstated).load(),
        Err(CatalogErrorKind::InvalidHistoricalEvidence)
    );
}

/// What stops a client from evading the V27 load check by supplying a
/// successor below V27: deployment recomputes the difference and refuses it,
/// directly and through a migration, whether the report hides the change or
/// states it honestly under an older version.
#[test]
fn a_successor_below_v27_that_changes_a_role_or_row_policy_is_refused_at_deploy() {
    let parent = parent();
    let parent_checked = checked(&parent);
    let stored = parent_checked.to_stored().expect("stored parent");
    let repository = Repository {
        active: Some(ActiveCatalogPointerV1::from_bundle(&stored)),
        bundles: vec![stored],
        ..Repository::default()
    };
    let active = ActiveCatalogSnapshot::read(&repository)
        .expect("active read")
        .expect("active present");
    for change in &CHANGES {
        let honest = compile_contract_successor(&successor_source(change), &parent)
            .unwrap_or_else(|error| panic!("{} compiles: {error:?}", change.name));
        let hidden = with_report_entries(&honest, |path| !is_policy_finding(path));
        assert!(
            hidden.format_version() < BUNDLE_FORMAT_VERSION_V27,
            "{}: a report without the finding selects a version below V27",
            change.name
        );
        // A forged frame: the honest report under a pre-cutoff version. No
        // compiler writes this, so the test re-encoder stands in for the client.
        let downgraded = honest
            .reencode_with_version_for_test(BUNDLE_FORMAT_VERSION_V26)
            .expect("the content is representable at V26");
        assert_eq!(downgraded.format_version(), BUNDLE_FORMAT_VERSION_V26);

        for (label, candidate) in [("hidden", &hidden), ("downgraded", &downgraded)] {
            let error = prepare_catalog_activation(
                candidate.clone(),
                Some(parent.contract_version()),
                Some(&active),
            )
            .err()
            .unwrap_or_else(|| panic!("{} {label} must not deploy directly", change.name));
            assert_eq!(
                error.kind(),
                CatalogErrorKind::IncompatibleContract,
                "{} {label}",
                change.name
            );

            let migration = compile_migration_source(
                &migration_source(&format!("  {}", change.acknowledgement)),
                &parent,
                candidate,
            )
            .unwrap_or_else(|error| panic!("{} {label} migration: {error:?}", change.name));
            assert!(
                ValidatedMigrationPlan::from_lineage_artifact_bytes(
                    vec![checked(&parent)],
                    checked(candidate),
                    migration.canonical_bytes(),
                )
                .is_err(),
                "{} {label} must not be admitted through a migration",
                change.name
            );
        }
    }
}

#[test]
fn an_edge_stored_below_v27_still_loads() {
    let parent = parent();
    for change in &CHANGES {
        let honest = compile_contract_successor(&successor_source(change), &parent)
            .unwrap_or_else(|error| panic!("{} compiles: {error:?}", change.name));
        // A pre-cutoff compiler recorded no role or row-policy findings and so
        // wrote the least-sufficient version, exactly as this constructor does.
        let stored_before_cutoff = with_report_entries(&honest, |path| !is_policy_finding(path));
        assert!(stored_before_cutoff.format_version() < BUNDLE_FORMAT_VERSION_V27);
        Repository::chain(&parent, &stored_before_cutoff)
            .load()
            .unwrap_or_else(|kind| panic!("{} stored below V27 loads: {kind:?}", change.name));
    }
}

/// A successor that needs a real migration (a required field) and also widens
/// a role and changes a row policy.
const MIGRATED_SUCCESSOR_FIELD: &str = "    field status: i64\n    field priority: i64\n";
const MIGRATED_BODY: &str = concat!(
    "  transform Ticket {\n    set priority = 0\n  }\n",
    "  acknowledge role OperatorRole\n",
    "  acknowledge row_policy TicketAccess",
);

fn migrated_successor_source() -> String {
    PARENT
        .replacen("version 1", "version 2", 1)
        .replacen("    field status: i64\n", MIGRATED_SUCCESSOR_FIELD, 1)
        .replacen(
            "    set ticket.status = 1\n",
            "    set ticket.status = 1\n    set ticket.priority = 0\n",
            1,
        )
        .replacen(CHANGES[0].from, CHANGES[0].to, 1)
        .replacen(CHANGES[3].from, CHANGES[3].to, 1)
}

fn migrated_pair() -> (ContractBundle, ContractBundle, MigrationBundleV1) {
    let parent = parent();
    let (successor, migration) = compile_contract_migration_successor(
        &migrated_successor_source(),
        &migration_source(MIGRATED_BODY),
        &parent,
    )
    .expect("migrated successor compiles");
    assert_eq!(successor.format_version(), BUNDLE_FORMAT_VERSION_V27);
    (parent, successor, migration)
}

/// The same migration without the steps `drop` selects, renumbered so the
/// remaining steps stay a canonical dependency-ordered sequence.
fn migration_without(
    migration: &MigrationBundleV1,
    drop: impl Fn(&MigrationStepKindV1) -> bool,
) -> MigrationBundleV1 {
    let mut renumbered = BTreeMap::new();
    let mut steps = Vec::new();
    for step in migration.steps() {
        if drop(step.kind()) {
            continue;
        }
        let id = MigrationStepId::new(u32::try_from(steps.len() + 1).expect("step count"))
            .expect("step id");
        renumbered.insert(step.id(), id);
        let dependencies = step
            .dependencies()
            .iter()
            .filter_map(|dependency| renumbered.get(dependency).copied())
            .collect();
        steps.push(
            MigrationStepV1::new(id, dependencies, step.kind().clone()).expect("renumbered step"),
        );
    }
    assert!(steps.len() < migration.steps().len());
    MigrationBundleV1::new(
        migration.compiler_version(),
        migration.lineage().clone(),
        migration.parent_version(),
        migration.parent_bundle_hash(),
        migration.candidate_version(),
        migration.candidate_bundle_hash(),
        migration.source_hash(),
        steps,
        migration.resource_bounds(),
    )
    .expect("migration bundle without the acknowledgement")
}

#[test]
fn a_v27_migrated_edge_loads_when_its_retained_migration_acknowledges_the_change() {
    let (parent, successor, migration) = migrated_pair();
    Repository::chain(&parent, &successor)
        .with_edge(&parent, &successor, migration.bundle_hash())
        .retaining(&migration)
        .load()
        .expect("the acknowledged migrated edge loads");
}

#[test]
fn a_v27_migrated_edge_fails_load_when_its_migration_does_not_acknowledge_the_change() {
    let (parent, successor, migration) = migrated_pair();
    for (name, unacknowledged) in [
        (
            "role",
            migration_without(&migration, |kind| {
                matches!(kind, MigrationStepKindV1::AcknowledgeRole { .. })
            }),
        ),
        (
            "row policy",
            migration_without(&migration, |kind| {
                matches!(kind, MigrationStepKindV1::AcknowledgeRowPolicy { .. })
            }),
        ),
    ] {
        assert_eq!(
            Repository::chain(&parent, &successor)
                .with_edge(&parent, &successor, unacknowledged.bundle_hash())
                .retaining(&unacknowledged)
                .load(),
            Err(CatalogErrorKind::InvalidHistoricalEvidence),
            "{name} acknowledgement missing"
        );
    }
}

#[test]
fn a_v27_migrated_edge_fails_load_when_the_acknowledging_migration_was_not_retained() {
    let (parent, successor, migration) = migrated_pair();
    assert_eq!(
        Repository::chain(&parent, &successor)
            .with_edge(&parent, &successor, migration.bundle_hash())
            .load(),
        Err(CatalogErrorKind::InvalidHistoricalEvidence),
        "an acknowledgement that cannot be read is not an acknowledgement"
    );
}

#[test]
fn a_v27_migrated_edge_fails_load_when_its_stored_report_misstates_the_change() {
    let (parent, successor, migration) = migrated_pair();
    let hidden = with_report_entries(&successor, |path| !path.starts_with("row_policy:"));
    assert_eq!(hidden.format_version(), BUNDLE_FORMAT_VERSION_V27);
    let migration_for_hidden = MigrationBundleV1::new(
        migration.compiler_version(),
        migration.lineage().clone(),
        migration.parent_version(),
        migration.parent_bundle_hash(),
        migration.candidate_version(),
        hidden.bundle_hash(),
        migration.source_hash(),
        migration.steps().to_vec(),
        migration.resource_bounds(),
    )
    .expect("migration bound to the hidden-report candidate");
    assert_eq!(
        Repository::chain(&parent, &hidden)
            .with_edge(&parent, &hidden, migration_for_hidden.bundle_hash())
            .retaining(&migration_for_hidden)
            .load(),
        Err(CatalogErrorKind::InvalidHistoricalEvidence)
    );
}

#[test]
fn a_migrated_edge_stored_below_v27_loads_without_acknowledgement_evidence() {
    let (parent, successor, migration) = migrated_pair();
    // Before the cutoff neither the report nor the migration could name a
    // role or row policy, and the migration bundle was not always retained.
    let stored_before_cutoff = with_report_entries(&successor, |path| !is_policy_finding(path));
    assert!(stored_before_cutoff.format_version() < BUNDLE_FORMAT_VERSION_V27);
    Repository::chain(&parent, &stored_before_cutoff)
        .with_edge(&parent, &stored_before_cutoff, migration.bundle_hash())
        .load()
        .expect("a pre-cutoff migrated edge keeps loading");
}

/// The stored history of a two-bundle lineage with one recorded migrated
/// edge, as startup history validation reads it: bundles, the edge, then the
/// active catalog, with the migration bundles the store retains.
struct History {
    database_id: DatabaseId,
    open_session_id: OpenSessionId,
    page: Option<Vec<HistoricalSemanticEvidence>>,
    bundles: Vec<HistoricalBundleEvidence>,
    migrations: BTreeMap<MigrationBundleHash, Vec<u8>>,
    migration_reads: usize,
}

struct HistoryEnd(HistoricalEvidenceCursor);

impl HistoricalEvidenceEnd for HistoryEnd {
    fn cursor(&self) -> HistoricalEvidenceCursor {
        self.0
    }
}

impl History {
    fn chain(
        parent: &ContractBundle,
        successor: &ContractBundle,
        migration: MigrationBundleHash,
    ) -> Self {
        let bundle = |bundle: &ContractBundle| {
            let checked = checked(bundle);
            HistoricalBundleEvidence::new(
                checked.lineage().clone(),
                checked.contract_version(),
                checked.bundle_hash(),
                HistoricalBundleBytes::new(bundle.canonical_bytes().to_vec()).expect("bytes"),
            )
        };
        let bundles = vec![bundle(parent), bundle(successor)];
        let active = checked(successor);
        Self {
            database_id: DatabaseId::from_unix_milliseconds_and_random(1, [1; 10])
                .expect("database id"),
            open_session_id: OpenSessionId::new(7).expect("session"),
            page: Some(vec![
                HistoricalSemanticEvidence::Bundle(bundles[0].clone()),
                HistoricalSemanticEvidence::Bundle(bundles[1].clone()),
                HistoricalSemanticEvidence::ContractMigrationEdge(Box::new(migration_edge(
                    parent.bundle_hash(),
                    successor.bundle_hash(),
                    migration,
                ))),
                HistoricalSemanticEvidence::ActiveCatalog(Some(
                    HistoricalActiveCatalogEvidence::new(
                        active.lineage().clone(),
                        active.contract_version(),
                        active.bundle_hash(),
                    ),
                )),
            ]),
            bundles,
            migrations: BTreeMap::new(),
            migration_reads: 0,
        }
    }

    fn retaining(mut self, migration: &MigrationBundleV1) -> Self {
        self.migrations.insert(
            migration.bundle_hash(),
            migration.canonical_bytes().to_vec(),
        );
        self
    }

    /// Validates the history; `Ok` carries how often a migration was read.
    fn validate(mut self) -> Result<usize, CatalogErrorKind> {
        let validation =
            validate_catalog_history_read_only_v1(&mut self).map_err(|error| error.kind())?;
        let (outcome, _) = validation.into_parts();
        assert!(matches!(outcome, ReadOnlyCatalogHistoryOutcomeV1::Ready(_)));
        Ok(self.migration_reads)
    }
}

impl ReadOnlyCatalogHistoryEvidenceV1 for History {
    type HistoricalEnd = HistoryEnd;

    fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    fn open_session_id(&self) -> OpenSessionId {
        self.open_session_id
    }
    fn read_historical_evidence(
        &mut self,
        cursor: HistoricalEvidenceCursor,
        _limit: EvidencePageLimit,
    ) -> Result<HistoricalEvidencePage<Self::HistoricalEnd>, StorageError> {
        let invariant = |_| StorageError::new(StorageErrorKind::InvariantViolation, None);
        let Some(evidence) = self.page.take() else {
            return Ok(HistoricalEvidencePage::ExactEnd(HistoryEnd(cursor)));
        };
        let next = cursor
            .advanced(u64::try_from(evidence.len()).expect("evidence count"))
            .map_err(invariant)?;
        HistoricalEvidencePage::page(cursor, evidence, next).map_err(invariant)
    }
    fn read_historical_bundle(
        &mut self,
        lineage: &ContractLineage,
        version: ContractVersion,
        hash: ContractBundleHash,
    ) -> Result<Option<HistoricalBundleEvidence>, StorageError> {
        Ok(self.bundles.iter().find_map(|bundle| {
            (bundle.lineage() == lineage
                && bundle.version() == version
                && bundle.bundle_hash() == hash)
                .then(|| bundle.clone())
        }))
    }
    fn read_historical_migration_bundle(
        &mut self,
        migration: MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.migration_reads += 1;
        Ok(self.migrations.get(&migration).cloned())
    }
    fn read_integrity_entity(
        &mut self,
        _target: &riffdb_storage_api::EntityTarget,
    ) -> Result<Option<riffdb_storage_api::StoredEntityRecordV1>, StorageError> {
        Ok(None)
    }
    fn read_integrity_unique_occupancy(
        &mut self,
        _target: &riffdb_storage_api::UniqueIndexTarget,
    ) -> Result<riffdb_storage_api::UniqueOccupancyKind, StorageError> {
        Ok(riffdb_storage_api::UniqueOccupancyKind::Vacant)
    }
    fn read_integrity_secondary_index_entry(
        &mut self,
        _key: &riffdb_types::IndexEntryKey,
    ) -> Result<bool, StorageError> {
        Ok(false)
    }
}

#[test]
fn history_accepts_a_v27_migrated_edge_whose_retained_migration_acknowledges_the_change() {
    let (parent, successor, migration) = migrated_pair();
    assert_eq!(
        History::chain(&parent, &successor, migration.bundle_hash())
            .retaining(&migration)
            .validate(),
        Ok(1),
        "the edge's migration is read once"
    );
}

#[test]
fn history_refuses_a_v27_migrated_edge_whose_migration_does_not_acknowledge_the_change() {
    let (parent, successor, migration) = migrated_pair();
    for (name, unacknowledged) in [
        (
            "role",
            migration_without(&migration, |kind| {
                matches!(kind, MigrationStepKindV1::AcknowledgeRole { .. })
            }),
        ),
        (
            "row policy",
            migration_without(&migration, |kind| {
                matches!(kind, MigrationStepKindV1::AcknowledgeRowPolicy { .. })
            }),
        ),
    ] {
        assert_eq!(
            History::chain(&parent, &successor, unacknowledged.bundle_hash())
                .retaining(&unacknowledged)
                .validate(),
            Err(CatalogErrorKind::InvalidHistoricalEvidence),
            "{name} acknowledgement missing"
        );
    }
}

#[test]
fn history_refuses_a_v27_migrated_edge_whose_migration_was_not_retained() {
    let (parent, successor, migration) = migrated_pair();
    assert_eq!(
        History::chain(&parent, &successor, migration.bundle_hash()).validate(),
        Err(CatalogErrorKind::InvalidHistoricalEvidence),
        "an acknowledgement that cannot be read is not an acknowledgement"
    );
    // The retained bundle must be the one the permanent record names.
    let other = migration_without(&migration, |kind| {
        matches!(kind, MigrationStepKindV1::AcknowledgeRole { .. })
    });
    let mut history = History::chain(&parent, &successor, migration.bundle_hash());
    history
        .migrations
        .insert(migration.bundle_hash(), other.canonical_bytes().to_vec());
    assert_eq!(
        history.validate(),
        Err(CatalogErrorKind::InvalidHistoricalEvidence)
    );
}

#[test]
fn history_accepts_a_migrated_edge_stored_below_v27_without_reading_a_migration() {
    let (parent, successor, migration) = migrated_pair();
    let stored_before_cutoff = with_report_entries(&successor, |path| !is_policy_finding(path));
    assert!(stored_before_cutoff.format_version() < BUNDLE_FORMAT_VERSION_V27);
    assert_eq!(
        History::chain(&parent, &stored_before_cutoff, migration.bundle_hash()).validate(),
        Ok(0),
        "a pre-cutoff migrated edge needs no acknowledgement evidence"
    );
}

/// A third bundle reached by a second migration over the migrated pair.
fn second_migration(successor: &ContractBundle) -> (ContractBundle, MigrationBundleV1) {
    let source = migrated_successor_source()
        .replacen("version 2", "version 3", 1)
        .replacen(
            "    field priority: i64\n",
            "    field priority: i64\n    field severity: i64\n",
            1,
        )
        .replacen(
            "    set ticket.priority = 0\n",
            "    set ticket.priority = 0\n    set ticket.severity = 0\n",
            1,
        );
    compile_contract_migration_successor(
        &source,
        "migration PolicyCutoff from 2 to 3 {\n  transform Ticket {\n    set severity = 0\n  }\n}\n",
        successor,
    )
    .expect("second migrated successor compiles")
}

#[test]
fn a_later_migration_plan_rechecks_the_prior_edges_acknowledgements() {
    let (parent, successor, migration) = migrated_pair();
    let (third, second) = second_migration(&successor);
    let lineage = || vec![checked(&parent), checked(&successor)];
    let edges = BTreeMap::from([(
        (parent.bundle_hash(), successor.bundle_hash()),
        migration.bundle_hash(),
    )]);
    let plan = |retained: &BTreeMap<MigrationBundleHash, Vec<u8>>| {
        ValidatedMigrationPlan::from_lineage_artifact_bytes_with_migrations(
            lineage(),
            &edges,
            retained,
            checked(&third),
            second.canonical_bytes(),
        )
        .map(|_| ())
        .map_err(|finding| finding.code().to_owned())
    };

    let retained = BTreeMap::from([(
        migration.bundle_hash(),
        migration.canonical_bytes().to_vec(),
    )]);
    plan(&retained).expect("the acknowledged prior edge admits the later plan");

    assert!(
        plan(&BTreeMap::new()).is_err(),
        "a prior V27 edge whose migration was not retained is refused"
    );
    let unacknowledged = migration_without(&migration, |kind| {
        matches!(kind, MigrationStepKindV1::AcknowledgeRowPolicy { .. })
    });
    let wrong = BTreeMap::from([(
        migration.bundle_hash(),
        unacknowledged.canonical_bytes().to_vec(),
    )]);
    assert!(
        plan(&wrong).is_err(),
        "a retained bundle that is not the recorded migration acknowledges nothing"
    );
}
