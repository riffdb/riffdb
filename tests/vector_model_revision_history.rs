#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! A real `riffdbd` holds a vector field to 32 declared model revisions over
//! its lineage's activated history (ADR-0039 Amendment 3 item 5).
//!
//! Each successor declares one new model revision, so every step passes the
//! offline check, which compares only the predecessor and the candidate.
//! Deploy counts over every activated bundle and refuses the 33rd revision
//! with a source-spanned diagnostic, leaving the 32nd active.
#[allow(dead_code)]
#[path = "replication_follower/support.rs"]
mod support;

use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, CheckContractMigration, RiffDbClient,
    generate_contract_migration_operation_id, generate_request_id, v1,
};
use riffdb_contract_compiler::{
    compile_contract_migration_successor, compile_contract_source, compile_contract_successor,
};
use support::{Fixture, seed_primary, stop};

fn source(version: u32, model_version: u32) -> String {
    source_with(version, model_version, "")
}

/// The same contract with `extra` declared after the title field.
fn source_with(version: u32, model_version: u32, extra: &str) -> String {
    format!(
        r#"contract Revisions version {version} {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>{extra}
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "embed", current_version "r{model_version}", replay_age_seconds 86400, replay_bytes 1048576, replay_backlog 1000)
  }}

  aggregate Documents {{
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }}
}}
"#
    )
}

async fn deploy(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    source: String,
    request: u8,
) -> v1::deploy_contract_response::Result {
    client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: generate_request_id()
                    .expect("request id")
                    .into_bytes()
                    .to_vec(),
                source,
                expected_active_version: (request > 1).then(|| u64::from(request) - 1),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap_or_else(|error| panic!("deploy {request} answers: {error:?}"))
        .result
        .expect("a deploy result")
}

// req: VEC-012
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thirty_third_model_revision_is_refused_at_deploy_though_each_step_passes_offline() {
    let fixture = Fixture::new();
    let mut process = fixture.start("primary", None);
    stop(&mut process);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    let mut predecessor = compile_contract_source(&source(1, 1)).expect("genesis compiles");
    for revision in 1..=32u32 {
        if revision > 1 {
            predecessor = compile_contract_successor(&source(revision, revision), &predecessor)
                .expect("each step passes the offline predecessor check");
        }
        let request = u8::try_from(revision).expect("small");
        let result = deploy(&mut client, &admin, source(revision, revision), request).await;
        assert!(
            matches!(result, v1::deploy_contract_response::Result::Activated(_)),
            "revision {revision} activates: {result:?}"
        );
    }

    let refused_source = source(33, 33);
    compile_contract_successor(&refused_source, &predecessor)
        .expect("the 33rd revision passes the offline predecessor check");
    let result = deploy(&mut client, &admin, refused_source.clone(), 33).await;
    let v1::deploy_contract_response::Result::InvalidSource(diagnostics) = result else {
        panic!("deploy refuses the 33rd revision as invalid source: {result:?}");
    };
    let Some(v1::compilation_diagnostics::Diagnostics::Semantic(list)) = diagnostics.diagnostics
    else {
        panic!("a semantic diagnostic");
    };
    let diagnostic = &list.diagnostics[0];
    assert_eq!(diagnostic.code, "RDB-C020");
    // The wire summary is the code's value-free registry text.
    assert_eq!(
        diagnostic.summary,
        "a compiled artifact exceeds a fixed semantic bound"
    );
    let span = diagnostic.primary_span.as_ref().expect("a primary span");
    let spanned = &refused_source[span.start as usize..span.end as usize];
    assert!(
        spanned.starts_with("vector_field embedding(4, cosine"),
        "the vector field declaration owns the span: {spanned}"
    );

    // An offline migration to the 33rd revision passes the offline compiler,
    // which sees only the predecessor, and is refused by the daemon's
    // migration check over the whole activated lineage (RDB-M109). The same
    // migration re-declaring an earlier revision passes the check.
    let migrator = migrator(&mut client, &admin).await;
    let migration_source =
        "migration Revisions from 32 to 33 {\n  transform Document {\n    set rank = 0\n  }\n}\n";
    for (model_version, expected_phase) in [
        (7, v1::ContractMigrationPhase::Succeeded),
        (33, v1::ContractMigrationPhase::FailedClosed),
    ] {
        let candidate = source_with(33, model_version, "\n    field rank: i64");
        let (bundle, migration) =
            compile_contract_migration_successor(&candidate, migration_source, &predecessor)
                .expect("the offline migration compiler sees only the predecessor");
        let check = CheckContractMigration::new(
            generate_contract_migration_operation_id().expect("operation id"),
            bundle.canonical_bytes().to_vec(),
            migration.canonical_bytes().to_vec(),
        )
        .expect("bounded artifacts");
        let checked = client
            .check_contract_migration_with_retry(
                &check,
                AttemptBudget::new(1).expect("one"),
                &migrator,
            )
            .await
            .expect("the check answers");
        let operation = checked.operation.expect("a check operation");
        assert_eq!(
            operation.phase, expected_phase as i32,
            "revision r{model_version}: {operation:?}"
        );
    }

    let active = client
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: generate_request_id()
                    .expect("request id")
                    .into_bytes()
                    .to_vec(),
            },
            &admin,
        )
        .await
        .expect("active contract answers")
        .result;
    let Some(v1::get_active_contract_response::Result::Present(active)) = active else {
        panic!("a contract stays active");
    };
    assert_eq!(
        active.contract_version, 32,
        "the 32nd revision stays active"
    );
    stop(&mut process);
}

/// A capability that may check and apply migrations of the `Revisions`
/// lineage.
async fn migrator(client: &mut RiffDbClient, admin: &CallMetadata) -> CallMetadata {
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: generate_request_id()
                    .expect("request id")
                    .into_bytes()
                    .to_vec(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: support::capability_id(0x33).as_bytes().to_vec(),
                principal_id: "revisions-migrator".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec!["replication-process-test".into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(v1::capability_permission::Permission::MigrateContract(
                            "Revisions".into(),
                        )),
                    }],
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .expect("create capability answers");
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability required")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("new capability required")
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).expect("token"))
}
