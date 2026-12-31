//! Exact-parent migration compiler contract tests.

use riffdb_contract_compiler::{
    CompilationError, CompilerDiagnosticCode, compile_contract_migration_successor,
    compile_contract_source, compile_contract_successor, compile_migration_source,
};
use riffdb_contract_ir::{CompatibilityClass, MigrationBundleV1, MigrationStepKindV1};

const GENESIS: &str = r#"
contract Evolution version 1 {
  entity Row {
    key (id: uuid)
    field value: i64
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
}
"#;

const SUCCESSOR: &str = r#"
contract Evolution version 2 {
  entity Row {
    key (id: uuid)
    field value: i64
    field doubled: i64
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
}
"#;

fn contracts() -> (
    riffdb_contract_ir::ContractBundle,
    riffdb_contract_ir::ContractBundle,
) {
    let parent = compile_contract_source(GENESIS).expect("genesis compiles");
    let candidate = compile_contract_successor(SUCCESSOR, &parent).expect("successor compiles");
    assert_eq!(
        candidate.compatibility().overall(),
        CompatibilityClass::RequiresMigration
    );
    (parent, candidate)
}

fn first_code(error: &CompilationError) -> CompilerDiagnosticCode {
    error.semantic().expect("semantic diagnostic").as_slice()[0].code()
}

fn has_code(error: &CompilationError, code: CompilerDiagnosticCode) -> bool {
    error
        .semantic()
        .expect("semantic diagnostic")
        .as_slice()
        .iter()
        .any(|diagnostic| diagnostic.code() == code)
}

#[test]
fn exact_parent_set_proof_compiles_to_canonical_round_trippable_bundle() {
    let (parent, candidate) = contracts();
    let source = r#"
migration Evolution from 1 to 2 {
  transform Row {
    set doubled = old.value + 1
  }
}
"#;
    let bundle = compile_migration_source(source, &parent, &candidate).expect("migration compiles");
    assert_eq!(bundle.parent_bundle_hash(), parent.bundle_hash());
    assert_eq!(bundle.candidate_bundle_hash(), candidate.bundle_hash());
    assert_eq!(bundle.steps().len(), 1);
    assert!(matches!(
        bundle.steps()[0].kind(),
        MigrationStepKindV1::SetField { .. }
    ));
    assert_eq!(
        MigrationBundleV1::decode(bundle.canonical_bytes()).expect("strict round trip"),
        bundle
    );
}

#[test]
fn missing_duplicate_and_unnecessary_proofs_fail_closed() {
    let (parent, candidate) = contracts();
    let missing = "migration Evolution from 1 to 2 {}";
    assert_eq!(
        first_code(&compile_migration_source(missing, &parent, &candidate).unwrap_err()),
        CompilerDiagnosticCode::MissingMigrationProof
    );

    let duplicate = r#"
migration Evolution from 1 to 2 {
  transform Row {
    set doubled = old.value
    set doubled = 1
  }
}
"#;
    assert_eq!(
        first_code(&compile_migration_source(duplicate, &parent, &candidate).unwrap_err()),
        CompilerDiagnosticCode::DuplicateMigrationProof
    );

    let unnecessary = r#"
migration Evolution from 1 to 2 {
  transform Row { set value = old.value }
}
"#;
    assert!(has_code(
        &compile_migration_source(unnecessary, &parent, &candidate).unwrap_err(),
        CompilerDiagnosticCode::UnnecessaryMigrationProof
    ));
}

#[test]
fn wrong_identity_and_unimplemented_steps_have_stable_diagnostics() {
    let (parent, candidate) = contracts();
    let wrong_parent = "migration Evolution from 9 to 2 {}";
    assert_eq!(
        first_code(&compile_migration_source(wrong_parent, &parent, &candidate).unwrap_err()),
        CompilerDiagnosticCode::InvalidMigrationIdentity
    );

    let rename = r#"
migration Evolution from 1 to 2 {
  rename field Row.value to amount
}
"#;
    assert!(has_code(
        &compile_migration_source(rename, &parent, &candidate).unwrap_err(),
        CompilerDiagnosticCode::MissingMigrationProof
    ));
}

#[test]
fn gate_c_rekey_requires_exact_key_and_locality_proofs() {
    let parent = compile_contract_source(GENESIS).expect("parent");
    let successor = r#"
contract Evolution version 2 {
  entity Row {
    key (scope: string<32>, id: uuid)
    field value: i64
  }
  aggregate Rows { root Row partition_by scope conflict_key (scope, id) }
}
"#;
    let candidate = compile_contract_successor(successor, &parent).expect("candidate");
    let migration = r#"
migration Evolution from 1 to 2 {
  transform Row {
    set scope = "default"
    rekey ("default", old.id)
  }
  acknowledge repartition Rows
  acknowledge conflict Rows
}
"#;
    let bundle = compile_migration_source(migration, &parent, &candidate).expect("Gate C");
    assert!(bundle.steps().iter().any(|step| matches!(
        step.kind(),
        MigrationStepKindV1::RekeyEntity { components, .. } if components.len() == 2
    )));
    assert!(bundle.steps().iter().any(|step| matches!(
        step.kind(),
        MigrationStepKindV1::AcknowledgeRepartition { .. }
    )));
    assert!(
        bundle
            .steps()
            .iter()
            .any(|step| matches!(step.kind(), MigrationStepKindV1::AcknowledgeConflict { .. }))
    );

    let missing_acknowledgement = migration.replace("  acknowledge conflict Rows\n", "");
    assert!(has_code(
        &compile_migration_source(&missing_acknowledgement, &parent, &candidate).unwrap_err(),
        CompilerDiagnosticCode::MissingMigrationProof
    ));
}

#[test]
fn gate_c_rejects_an_unrelated_existing_command_plan_change() {
    let parent_source = r#"
contract CoupledPlans version 1 {
  entity Rekeyed { key (id: uuid) }
  entity Unchanged { key (id: uuid) field value: i64 }
  aggregate RekeyedRows { root Rekeyed partition_by id conflict_key (id) }
  aggregate UnchangedRows { root Unchanged partition_by id conflict_key (id) }
  command ChangeUnchanged {
    input idempotency_key: string<128>
    input id: uuid
    idempotency_key idempotency_key
    mutate Unchanged(id) as row else Missing { id: id }
    overwrite row.value = 1
    return Changed { row: row }
  }
}
"#;
    let candidate_source = parent_source
        .replace("version 1", "version 2")
        .replacen("key (id: uuid) }", "key (scope: string<16>, id: uuid) }", 1)
        .replacen(
            "partition_by id conflict_key (id) }",
            "partition_by scope conflict_key (scope, id) }",
            1,
        )
        .replace("overwrite row.value = 1", "overwrite row.value = 2");
    let parent = compile_contract_source(parent_source).expect("parent");
    let candidate =
        compile_contract_successor(&candidate_source, &parent).expect("candidate successor");
    let migration = r#"
migration CoupledPlans from 1 to 2 {
  transform Rekeyed {
    set scope = "default"
    rekey ("default", old.id)
  }
  acknowledge repartition RekeyedRows
  acknowledge conflict RekeyedRows
}
"#;

    assert_eq!(
        first_code(&compile_migration_source(migration, &parent, &candidate).unwrap_err()),
        CompilerDiagnosticCode::UnsupportedMigrationStep
    );
}

#[test]
fn gate_c_accepts_a_command_plan_coupled_to_the_rekeyed_entity() {
    let parent_source = r#"
contract CoupledCommand version 1 {
  entity Row { key (id: uuid) field scope: string<16> field value: i64 }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Change {
    input idempotency_key: string<128>
    input id: uuid
    input scope: string<16>
    idempotency_key idempotency_key
    mutate Row(id) as row else Missing { id: id }
    overwrite row.value = 1
    return Changed { row: row }
  }
}
"#;
    let candidate_source = parent_source
        .replace("version 1", "version 2")
        .replace(
            "key (id: uuid) field scope: string<16>",
            "key (scope: string<16>, id: uuid)",
        )
        .replace(
            "partition_by id conflict_key (id)",
            "partition_by scope conflict_key (scope, id)",
        )
        .replace("mutate Row(id)", "mutate Row(scope, id)");
    let parent = compile_contract_source(parent_source).expect("parent");
    let candidate =
        compile_contract_successor(&candidate_source, &parent).expect("candidate successor");
    let migration = r#"
migration CoupledCommand from 1 to 2 {
  transform Row { rekey (old.scope, old.id) }
  acknowledge repartition Rows
  acknowledge conflict Rows
}
"#;

    compile_migration_source(migration, &parent, &candidate)
        .expect("the successor command is coupled to the exact Gate C change");
}

#[test]
fn older_supported_parent_targets_the_one_canonical_successor_bundle() {
    let v1 = compile_contract_source(GENESIS).expect("v1");
    let v2_source = GENESIS.replace("version 1", "version 2");
    let v2 = compile_contract_successor(&v2_source, &v1).expect("v2");
    let v3_source = SUCCESSOR.replace("version 2", "version 3");
    let v3 = compile_contract_successor(&v3_source, &v2).expect("canonical v3");
    let from_v1 = r#"
migration Evolution from 1 to 3 {
  transform Row { set doubled = old.value + 1 }
}
"#;
    let from_v2 = r#"
migration Evolution from 2 to 3 {
  transform Row { set doubled = old.value + 1 }
}
"#;
    let first = compile_migration_source(from_v1, &v1, &v3).expect("v1 to v3");
    let second = compile_migration_source(from_v2, &v2, &v3).expect("v2 to v3");
    assert_eq!(first.candidate_bundle_hash(), v3.bundle_hash());
    assert_eq!(second.candidate_bundle_hash(), v3.bundle_hash());
    assert_ne!(first.parent_bundle_hash(), second.parent_bundle_hash());
}

#[test]
fn migration_aware_successor_preserves_renamed_field_id_and_emits_alias() {
    let parent = compile_contract_source(GENESIS).expect("parent");
    let successor = GENESIS
        .replace("version 1", "version 2")
        .replace("field value: i64", "field amount: i64");
    let source = r#"
migration Evolution from 1 to 2 {
  rename field Row.value to amount
}
"#;
    let (candidate, migration) =
        compile_contract_migration_successor(&successor, source, &parent).expect("rename");
    let old = parent.schema().entities()[0].record().fields()[1].id();
    let renamed = candidate.schema().entities()[0].record().fields()[1].id();

    assert_eq!(old, renamed);
    assert_eq!(candidate.ledger().version(), 2);
    assert_eq!(candidate.ledger().aliases().len(), 1);
    assert_eq!(
        candidate.compatibility().overall(),
        CompatibilityClass::RequiresMigration
    );
    assert!(
        candidate
            .compatibility()
            .entries()
            .iter()
            .any(|entry| entry.code().as_str() == "RDB-K036")
    );
    assert!(matches!(
        migration.steps()[0].kind(),
        MigrationStepKindV1::RenameIdentity { stable_id, new_name, .. }
            if *stable_id == old.get() && new_name == "amount"
    ));
    assert_eq!(
        riffdb_contract_ir::ContractBundle::decode(candidate.canonical_bytes())
            .expect("bundle round trip")
            .canonical_bytes(),
        candidate.canonical_bytes()
    );
}

#[test]
fn added_index_requires_a_proof_and_derives_an_index_rebuild_step() {
    let parent = compile_contract_source(GENESIS).expect("parent");
    let candidate_source = GENESIS.replace("version 1", "version 2").replace(
        "field value: i64",
        "field value: i64\n    index by_value (value, id)",
    );
    let candidate =
        compile_contract_successor(&candidate_source, &parent).expect("index successor");
    assert_eq!(
        candidate.compatibility().overall(),
        CompatibilityClass::RequiresMigration
    );

    let source = "migration Evolution from 1 to 2 {}";
    let bundle = compile_migration_source(source, &parent, &candidate).expect("derived proof");
    assert_eq!(bundle.steps().len(), 1);
    assert!(matches!(
        bundle.steps()[0].kind(),
        MigrationStepKindV1::RebuildIndex { .. }
    ));
}

#[test]
fn replacement_retirement_and_exhaustive_enum_map_compile() {
    let parent = compile_contract_source(GENESIS).expect("parent");
    let replacement_source = GENESIS
        .replace("version 1", "version 2")
        .replace("field value: i64", "field amount: u64");
    let replacement =
        compile_contract_successor(&replacement_source, &parent).expect("replacement successor");
    let replacement_migration = r#"
migration Evolution from 1 to 2 {
  transform Row {
    replace value with amount using checked_i64_to_u64
  }
}
"#;
    let replacement = compile_migration_source(replacement_migration, &parent, &replacement)
        .expect("checked replacement");
    assert!(matches!(
        replacement.steps()[0].kind(),
        MigrationStepKindV1::ReplaceField { .. }
    ));

    let retired_source = "contract Evolution version 2 {}";
    let retired =
        compile_contract_successor(retired_source, &parent).expect("retirement successor");
    let retirement = compile_migration_source(
        "migration Evolution from 1 to 2 { retire entity Row }",
        &parent,
        &retired,
    )
    .expect("logical retirement");
    assert!(matches!(
        retirement.steps()[0].kind(),
        MigrationStepKindV1::RetireIdentity { .. }
    ));

    let enum_parent_source = r#"
contract EnumEvolution version 1 {
  enum WorkflowStatus { Open, Closed }
  entity Row {
    key (id: uuid)
    field status: WorkflowStatus
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
}
"#;
    let enum_successor_source = enum_parent_source
        .replace("version 1", "version 2")
        .replace("Open, Closed", "Open, Archived");
    let enum_parent = compile_contract_source(enum_parent_source).expect("enum parent");
    let enum_successor =
        compile_contract_successor(&enum_successor_source, &enum_parent).expect("enum successor");
    let enum_migration = r#"
migration EnumEvolution from 1 to 2 {
  map enum WorkflowStatus {
    Open -> Open
    Closed -> Archived
  }
}
"#;
    let mapped = compile_migration_source(enum_migration, &enum_parent, &enum_successor)
        .expect("exhaustive map");
    assert!(matches!(
        mapped.steps()[0].kind(),
        MigrationStepKindV1::MapEnum { mappings, .. } if mappings.len() == 2
    ));

    let incomplete = r#"
migration EnumEvolution from 1 to 2 {
  map enum WorkflowStatus { Open -> Open }
}
"#;
    assert_eq!(
        first_code(
            &compile_migration_source(incomplete, &enum_parent, &enum_successor).unwrap_err()
        ),
        CompilerDiagnosticCode::MissingMigrationProof
    );
}

#[test]
fn scoped_field_renames_with_equal_numeric_ids_remain_distinct() {
    let parent_source = r#"
contract ScopedRenames version 1 {
  entity Left { key (id: uuid) field value: i64 }
  entity Right { key (id: uuid) field value: i64 }
  aggregate Lefts { root Left partition_by id conflict_key (id) }
  aggregate Rights { root Right partition_by id conflict_key (id) }
}
"#;
    let successor_source = parent_source
        .replace("version 1", "version 2")
        .replace("field value: i64", "field amount: i64");
    let migration_source = r#"
migration ScopedRenames from 1 to 2 {
  rename field Left.value to amount
  rename field Right.value to amount
}
"#;
    let parent = compile_contract_source(parent_source).expect("parent");
    let (candidate, migration) =
        compile_contract_migration_successor(&successor_source, migration_source, &parent)
            .expect("scoped renames");
    let renames = migration
        .steps()
        .iter()
        .filter_map(|step| match step.kind() {
            MigrationStepKindV1::RenameIdentity {
                owner_ids,
                stable_id,
                ..
            } => Some((owner_ids.clone(), *stable_id)),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(renames.len(), 2);
    assert_ne!(renames[0].0, renames[1].0);
    assert_eq!(renames[0].1, renames[1].1);
    assert_eq!(candidate.ledger().aliases().len(), 2);
    assert_eq!(
        MigrationBundleV1::decode(migration.canonical_bytes()).expect("scoped round trip"),
        migration
    );
}

#[test]
fn logical_retirement_closes_owned_identities_and_rebuilds_replacement_projection() {
    let parent_source = r#"
contract RetiredSurface version 1 {
  entity Row { key (id: uuid) }
  event Audit { id: uuid }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Observe {
    input id: uuid
    read Row(id) as row else Missing {}
    return Found {}
  }
  projection OldAudit {
    source event Audit
    key (id)
    measure seen = count()
    frontier transactionally_ordered
  }
}
"#;
    let successor_source = r#"
contract RetiredSurface version 2 {
  entity Row { key (id: uuid) }
  event Audit { id: uuid }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  projection CurrentAudit {
    source event Audit
    key (id)
    measure seen = count()
    frontier transactionally_ordered
  }
}
"#;
    let parent = compile_contract_source(parent_source).expect("parent");
    let candidate =
        compile_contract_successor(successor_source, &parent).expect("retired successor");
    let migration = compile_migration_source(
        r#"
migration RetiredSurface from 1 to 2 {
  retire command Observe
  retire projection OldAudit
}
"#,
        &parent,
        &candidate,
    )
    .expect("logical retirement and replacement projection");

    assert!(migration.steps().iter().any(|step| matches!(
        step.kind(),
        MigrationStepKindV1::RetireIdentity { namespace, .. }
            if *namespace == riffdb_contract_ir::StableIdNamespaceTag::Command
    )));
    assert!(migration.steps().iter().any(|step| matches!(
        step.kind(),
        MigrationStepKindV1::RetireIdentity { namespace, .. }
            if *namespace == riffdb_contract_ir::StableIdNamespaceTag::Projection
    )));
    assert!(
        migration
            .steps()
            .iter()
            .any(|step| matches!(step.kind(), MigrationStepKindV1::RebuildProjection { .. }))
    );
}

#[test]
fn f54_undeclared_role_and_row_policy_changes_fail_with_span_and_explicit_acknowledgements_pass() {
    let parent_source = r#"
contract PolicyEvolution version 1 {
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
    let successor_source = r#"
contract PolicyEvolution version 2 {
  entity Ticket {
    key (org_id: uuid, ticket_id: uuid)
    field status: i64
    field priority: i64
  }
  aggregate Tickets {
    root Ticket
    partition_by org_id
    conflict_key (org_id, ticket_id)
  }
  row policy TicketAccess on Ticket {
    allow read when status == 1
  }
  command OpenTicket {
    input req_id: string<128>
    input org_id: uuid
    input ticket_id: uuid
    idempotency_key req_id
    create Ticket(org_id, ticket_id) as ticket else Exists {}
    set ticket.status = 1
    set ticket.priority = 1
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
    commands (OpenTicket, CloseTicket)
  }
}
"#;
    let parent = compile_contract_source(parent_source).expect("parent compiles");
    let candidate =
        compile_contract_successor(successor_source, &parent).expect("candidate compiles");

    // Without explicit `acknowledge role` / `acknowledge row_policy`, migration compilation MUST
    // fail closed with MissingMigrationProof carrying a source span.
    let undeclared = r#"
migration PolicyEvolution from 1 to 2 {
  transform Ticket { set priority = 1 }
}
"#;
    let undeclared_err = compile_migration_source(undeclared, &parent, &candidate)
        .expect_err("undeclared role and row_policy changes must be rejected");
    let diags = undeclared_err
        .semantic()
        .expect("semantic diagnostics for undeclared role/row_policy change");
    assert!(
        diags.as_slice().iter().any(|diag| diag.code()
            == CompilerDiagnosticCode::MissingMigrationProof
            && diag.primary_span().end() > diag.primary_span().start()),
        "expected MissingMigrationProof with non-empty source span, got {diags:?}"
    );

    // Explicitly acknowledging BOTH the changed role and changed row_policy MUST compile cleanly
    // and round-trip through MigrationBundleV1::decode.
    let declared = r#"
migration PolicyEvolution from 1 to 2 {
  transform Ticket { set priority = 1 }
  acknowledge role OperatorRole
  acknowledge row_policy TicketAccess
}
"#;
    let compiled_migration = compile_migration_source(declared, &parent, &candidate)
        .expect("explicit role and row_policy acknowledgements must compile");
    let decoded =
        riffdb_contract_ir::MigrationBundleV1::decode(compiled_migration.canonical_bytes())
            .expect("migration bundle with role and row_policy acknowledgements must decode");
    assert_eq!(decoded, compiled_migration);
    assert!(decoded.steps().iter().any(|step| matches!(
        step.kind(),
        MigrationStepKindV1::AcknowledgeRole { name } if name == "OperatorRole"
    )));
    assert!(decoded.steps().iter().any(|step| matches!(
        step.kind(),
        MigrationStepKindV1::AcknowledgeRowPolicy { name } if name == "TicketAccess"
    )));

    // Declaring an unnecessary role acknowledgement MUST fail closed with a span on the name.
    let unnecessary = r#"
migration PolicyEvolution from 1 to 2 {
  transform Ticket { set priority = 1 }
  acknowledge role OperatorRole
  acknowledge role UnknownRole
  acknowledge row_policy TicketAccess
}
"#;
    let unnecessary_err = compile_migration_source(unnecessary, &parent, &candidate)
        .expect_err("unnecessary role acknowledgement must be rejected");
    let unnecessary_diags = unnecessary_err
        .semantic()
        .expect("semantic diagnostics for unnecessary role acknowledgement");
    assert!(
        unnecessary_diags.as_slice().iter().any(|diag| {
            diag.code() == CompilerDiagnosticCode::UnnecessaryMigrationProof
                && &unnecessary
                    [diag.primary_span().start() as usize..diag.primary_span().end() as usize]
                    == "UnknownRole"
        }),
        "expected UnnecessaryMigrationProof spanning UnknownRole, got {unnecessary_diags:?}"
    );
}

/// The checked-in acknowledgement fixture is exactly what the compiler writes
/// for its sources: the successor is V27, its parent is not, and the migration
/// acknowledges a changed and an added role and a changed and an added row
/// policy.
#[test]
fn checked_in_policy_acknowledgement_fixture_is_the_canonical_v27_compiler_output() {
    let parent_source = include_str!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/parent.riff"
    );
    let successor_source = include_str!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/successor.riff"
    );
    let migration_source = include_str!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/v1-to-v2.riffm"
    );
    let parent = compile_contract_source(parent_source).expect("parent compiles");
    let (successor, migration) =
        compile_contract_migration_successor(successor_source, migration_source, &parent)
            .expect("acknowledged successor compiles");

    assert!(
        parent.format_version() < riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27,
        "a genesis bundle is never V27"
    );
    assert_eq!(
        successor.format_version(),
        riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27
    );
    let expected_parent: &[u8] = include_bytes!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/parent.contract.bundle"
    );
    let expected_successor: &[u8] = include_bytes!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/successor.contract.bundle"
    );
    let expected_migration: &[u8] = include_bytes!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/v1-to-v2.migration.bundle"
    );
    assert_eq!(parent.canonical_bytes(), expected_parent);
    assert_eq!(successor.canonical_bytes(), expected_successor);
    assert_eq!(migration.canonical_bytes(), expected_migration);

    let decoded = MigrationBundleV1::decode(expected_migration).expect("fixture decodes");
    assert_eq!(decoded, migration);
    let acknowledged = decoded
        .steps()
        .iter()
        .filter_map(|step| match step.kind() {
            MigrationStepKindV1::AcknowledgeRole { name } => Some(format!("role:{name}")),
            MigrationStepKindV1::AcknowledgeRowPolicy { name } => {
                Some(format!("row_policy:{name}"))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        acknowledged,
        [
            "role:AuditorRole",
            "role:OperatorRole",
            "row_policy:TicketAccess",
            "row_policy:TicketAudit",
        ]
    );
    let reported = successor
        .compatibility()
        .entries()
        .iter()
        .map(|entry| entry.affected_path().to_owned())
        .filter(|path| path.starts_with("role:") || path.starts_with("row_policy:"))
        .collect::<Vec<_>>();
    assert_eq!(
        reported, acknowledged,
        "the acknowledgements are exactly what the compatibility report names"
    );
}

/// An added role, or an added row policy over an entity the parent already
/// defines, owes an acknowledgement like a changed one; leaving it out is
/// refused at the migration.
#[test]
fn an_added_role_or_row_policy_on_an_existing_entity_requires_acknowledgement() {
    let parent_source = include_str!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/parent.riff"
    );
    let successor_source = include_str!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/successor.riff"
    );
    let complete = include_str!(
        "../../../fixtures/migrations/policy-acknowledgement/role-row-policy/v1-to-v2.riffm"
    );
    let parent = compile_contract_source(parent_source).expect("parent compiles");
    for omitted in [
        "  acknowledge role AuditorRole\n",
        "  acknowledge row_policy TicketAudit\n",
    ] {
        let incomplete = complete.replacen(omitted, "", 1);
        assert_ne!(incomplete, complete);
        let error = compile_contract_migration_successor(successor_source, &incomplete, &parent)
            .expect_err("an unacknowledged addition must be refused");
        assert!(
            has_code(&error, CompilerDiagnosticCode::MissingMigrationProof),
            "{omitted:?} omitted: {error:?}"
        );
    }
}

#[test]
fn adding_required_vector_field_to_existing_entity_reports_vector_specific_migration_cause() {
    let v1 = r#"contract SearchApp version 1 {
  entity Doc {
    key (org_id: uuid, doc_id: uuid)
    field title: string<80>
  }
  aggregate Docs { root Doc partition_by org_id conflict_key (org_id, doc_id) }
}
"#;
    let v2 = r#"contract SearchApp version 2 {
  entity Doc {
    key (org_id: uuid, doc_id: uuid)
    field title: string<80>
    vector_field embedding(4, cosine, (title), staleness_slo 60,
      model "embed-v1", current_version "2026-11-30",
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
  }
  aggregate Docs { root Doc partition_by org_id conflict_key (org_id, doc_id) }
}
"#;
    let mig = "migration SearchApp from 1 to 2 {}\n";
    let parent = compile_contract_source(v1).expect("v1 compiles");
    let error = compile_contract_migration_successor(v2, mig, &parent)
        .expect_err("adding required vector field without proof must fail");
    let diags = match &error {
        riffdb_contract_compiler::CompilationError::Semantic(diags) => diags.as_slice(),
        other => panic!("expected semantic diagnostic, got {other:?}"),
    };
    assert!(
        diags.iter().any(|d| {
            d.code() == CompilerDiagnosticCode::MissingMigrationProof
                && d.cause()
                    == Some(riffdb_contract_compiler::CompilerDiagnosticCause::MigrationRequiredVectorFieldAdded)
        }),
        "expected MigrationRequiredVectorFieldAdded cause on RDB-C028, got: {diags:?}"
    );
}

const SIGNATURE_GENESIS: &str = r#"contract Signatures version 1 {
  entity Item {
    key (item_id: uuid)
    field title: string<64>
  }
  aggregate Items { root Item partition_by item_id conflict_key (item_id) }
  command CreateItem {
    input idempotency_key: string<128>
    input item_id: uuid
    input title: string<64>
    idempotency_key idempotency_key
    create Item(item_id) as item
      else ItemExists { item_id: item_id }
    set item.title = title
    return Created { item: item }
  }
}
"#;

/// Renders the line holding `span` with a caret underline, so a changed
/// location shows as a readable snapshot diff.
fn span_snapshot(source: &str, start: usize, end: usize) -> String {
    let line_start = source[..start].rfind('\n').map_or(0, |index| index + 1);
    let line_end = source[start..]
        .find('\n')
        .map_or(source.len(), |index| start + index);
    let line_number = source[..start].matches('\n').count() + 1;
    format!(
        "{line_number} | {}\n{} | {}{}",
        &source[line_start..line_end],
        " ".repeat(line_number.to_string().len()),
        " ".repeat(start - line_start),
        "^".repeat(end - start)
    )
}

/// An incompatible change to an existing command's inputs or outcome fields
/// is reported at that command's declaration in the successor contract, with
/// its cause, not at the migration header.
// req: DX-005
#[test]
fn incompatible_command_signature_points_at_the_command_declaration() {
    use riffdb_contract_compiler::{
        CompilerDiagnosticCause, MigrationSuccessorErrorSource,
        compile_contract_migration_successor_with_source,
    };

    let parent = compile_contract_source(SIGNATURE_GENESIS).expect("genesis compiles");
    let migration = "migration Signatures from 1 to 2 {}\n";
    let successor = SIGNATURE_GENESIS.replace("version 1", "version 2");
    let cases = [
        (
            successor
                .replace("input title: string<64>", "input name: string<64>")
                .replace("set item.title = title", "set item.title = name"),
            CompilerDiagnosticCause::MigrationCommandInputChanged,
        ),
        (
            successor.replace(
                "ItemExists { item_id: item_id }",
                "ItemExists { id: item_id }",
            ),
            CompilerDiagnosticCause::MigrationCommandOutcomeChanged,
        ),
    ];
    for (contract, cause) in cases {
        let error = compile_contract_migration_successor_with_source(&contract, migration, &parent)
            .expect_err("an incompatible command signature needs a migration step");
        assert_eq!(error.source(), MigrationSuccessorErrorSource::Contract);
        let diagnostics = error.error().semantic().expect("semantic diagnostic");
        let [diagnostic] = diagnostics.as_slice() else {
            panic!("one diagnostic: {diagnostics:?}");
        };
        assert_eq!(
            diagnostic.code(),
            CompilerDiagnosticCode::UnsupportedMigrationStep
        );
        assert_eq!(diagnostic.code().as_str(), "RDB-C031");
        assert_eq!(diagnostic.cause(), Some(cause));
        let span = diagnostic.primary_span();
        assert_eq!(
            &contract[span.start() as usize..span.end() as usize],
            "CreateItem"
        );
        assert_eq!(
            span_snapshot(&contract, span.start() as usize, span.end() as usize),
            "7 |   command CreateItem {\n  |           ^^^^^^^^^^"
        );
    }

    // The direct migration compiler keeps the migration-header location for a
    // caller without the contract source, but still names the cause.
    let candidate = compile_contract_successor(
        &successor
            .replace("input title: string<64>", "input name: string<64>")
            .replace("set item.title = title", "set item.title = name"),
        &parent,
    )
    .expect("the successor itself compiles");
    let error = compile_migration_source(migration, &parent, &candidate).unwrap_err();
    let diagnostic = &error.semantic().expect("semantic").as_slice()[0];
    assert_eq!(
        diagnostic.code(),
        CompilerDiagnosticCode::UnsupportedMigrationStep
    );
    assert_eq!(
        diagnostic.cause(),
        Some(CompilerDiagnosticCause::MigrationCommandInputChanged)
    );
}
