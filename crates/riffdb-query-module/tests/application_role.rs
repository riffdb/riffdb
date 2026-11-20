#![forbid(unsafe_code)]

//! Symbolic application-role authority tests.

use riffdb_contract_compiler::compile_contract_source;
use riffdb_query_ir::SymbolicCatalog;
use riffdb_query_module::{
    ApplicationManifest, ApplicationRoleErrorKind, ApplicationRoleOperationKind,
    ApplicationSourceManifest, NamedQuerySource, QueryModule, QueryModuleCandidate,
    QueryModuleName, QueryModuleVersion, compile_application_role, generate_go_application_client,
    generate_python_application_client, generate_rust_application_client,
    generate_typescript_application_client,
};
use riffdb_types::{
    ActorId, CanonicalValue, CapabilityPermissionKindV1, CapabilityPermissionV1,
    CapabilityPrincipalFactV1, CapabilityPrincipalFactsV1, PartitionScopeV1, TenantId, TenantScope,
};

const CONTRACT: &str = include_str!("../../../examples/app-baseline/contracts/ticketdesk.riff");
const MANIFEST: &str = include_str!("../../../fixtures/application-manifests/ticketdesk-v1.json");
const QUERIES: [(&str, &str); 13] = [
    (
        "BoardPage200",
        include_str!("../../../queries/ticketdesk/board_page_200.riffq"),
    ),
    (
        "BoardPage450",
        include_str!("../../../queries/ticketdesk/board_page_450.riffq"),
    ),
    (
        "BoardPage50",
        include_str!("../../../queries/ticketdesk/board_page_50.riffq"),
    ),
    (
        "GetTicket",
        include_str!("../../../queries/ticketdesk/get_ticket.riffq"),
    ),
    (
        "GetUser",
        include_str!("../../../queries/ticketdesk/get_user.riffq"),
    ),
    (
        "ListComments",
        include_str!("../../../queries/ticketdesk/list_comments.riffq"),
    ),
    (
        "ListTickets",
        include_str!("../../../queries/ticketdesk/list_tickets.riffq"),
    ),
    (
        "ListTicketsByAssignee",
        include_str!("../../../queries/ticketdesk/list_tickets_by_assignee.riffq"),
    ),
    (
        "ProjectMembers",
        include_str!("../../../queries/ticketdesk/project_members.riffq"),
    ),
    (
        "ProjectSummary",
        include_str!("../../../queries/ticketdesk/project_summary.riffq"),
    ),
    (
        "TicketPage",
        include_str!("../../../queries/ticketdesk/ticket_page.riffq"),
    ),
    (
        "TicketPagePaged",
        include_str!("../../../queries/ticketdesk/ticket_page_paged.riffq"),
    ),
    (
        "TicketQueue",
        include_str!("../../../queries/ticketdesk/ticket_queue.riffq"),
    ),
];

fn exact_application() -> (
    ApplicationManifest,
    riffdb_contract_ir::ContractBundle,
    QueryModule,
) {
    let manifest = ApplicationManifest::decode_canonical(MANIFEST.as_bytes()).expect("manifest");
    let contract = compile_contract_source(CONTRACT).expect("contract");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("ticketdesk").expect("module name"),
        QueryModuleVersion::new(1).expect("module version"),
        QUERIES
            .into_iter()
            .map(|(name, source)| NamedQuerySource::new(name, source).expect("query"))
            .collect(),
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &contract).expect("module");
    (manifest, contract, module)
}

#[test]
fn nearest_query_derives_exact_role_bound_vector_inspection() {
    let contract = compile_contract_source(include_str!(
        "../../../fixtures/compiler/production-embedding/contract.riff"
    ))
    .expect("production vector contract");
    let query_source = r#"
query SimilarDocuments(
    $org_id: Document.org_id,
    $query_vec: Document.embedding,
) {
    source projected Document.embedding
    freshness available

    many results from Document
        where org_id == $org_id
        nearest(embedding, $query_vec, 10)
    return Found { results: results { title } }
    outcomes Found
}
"#;
    let module = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("documents").expect("module name"),
            QueryModuleVersion::new(1).expect("module version"),
            vec![NamedQuerySource::new("SimilarDocuments", query_source).expect("query")],
        )
        .expect("candidate"),
        &contract,
    )
    .expect("module");
    let source = r#"{
  "application": "documents",
  "contract": {"lineage": "ProductionEmbeddingShape", "source": "contract.riff", "version": 1},
  "generation": {"go": "generated/go/client.go", "mcp": "generated/mcp/tools.json", "python": "generated/python/client.py", "rust": "generated/rust/client.rs", "typescript": "generated/typescript/client.ts"},
  "migrations": [],
  "query_modules": [{"name": "documents", "queries": [{"name": "SimilarDocuments", "source": "queries/similar_documents.riffq"}], "version": 1}],
  "reactive_modules": [],
  "roles": [{"agent_subscriptions": [], "commands": ["SetDocumentEmbedding"], "environment": "development", "event_streams": [], "name": "DocumentAgent", "queries": ["SimilarDocuments"], "row_policies": [], "tenant_scope": "global", "watch_queries": []}],
  "schema": "riffdb.application-source/v6",
  "seed_inputs": []
}"#;
    let exact = ApplicationSourceManifest::parse(source)
        .expect("source")
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .expect("exact manifest");
    let role = compile_application_role(
        &exact,
        "DocumentAgent",
        None,
        &contract,
        std::slice::from_ref(&module),
    )
    .expect("compiled role");

    assert_eq!(role.vector_inspections().len(), 1);
    let target = &role.vector_inspections()[0];
    assert_eq!(target.entity(), "Document");
    assert_eq!(target.field(), "embedding");
    assert!(target.allow_counts());
    assert!(
        role.internal_grant()
            .permissions()
            .contains_kind(CapabilityPermissionKindV1::InspectVectorState)
    );
    let inspection = role
        .internal_grant()
        .internal_vector_inspection()
        .expect("exact V8 extension");
    assert_eq!(inspection.application_role_hash(), role.identity());
    assert_eq!(inspection.targets().len(), 1);
    assert_eq!(inspection.targets()[0].field(), target.internal_field_id());

    let rebound = role
        .bind_principal_facts_for(
            &ActorId::new("agent:documents").expect("principal"),
            CapabilityPrincipalFactsV1::empty(),
        )
        .expect("bound grant");
    assert_eq!(rebound.internal_vector_inspection(), Some(inspection));
}

#[test]
fn v4_role_identity_covers_symbolic_policy_and_fact_schema() {
    let contract = compile_contract_source(include_str!(
        "../../../fixtures/compiler/row-policy/valid/document-access.riff"
    ))
    .expect("policy contract");
    let query_source = r#"
query GetDocument(
    $organization_id: Document.organization_id,
    $document_id: Document.document_id,
) {
    one document from Document
        where organization_id == $organization_id
          && document_id == $document_id
        else NotFound
    return Found {
        document: document { document_id owner_id team_id visibility }
    }
    outcomes Found | NotFound
}
"#;
    let module = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("policy_surface").expect("module name"),
            QueryModuleVersion::new(1).expect("module version"),
            vec![NamedQuerySource::new("GetDocument", query_source).expect("query")],
        )
        .expect("candidate"),
        &contract,
    )
    .expect("module");
    let source = |policies: &str| {
        format!(
            r#"{{
  "application": "policy-surface",
  "contract": {{"lineage": "PolicySurface", "source": "contract.riff", "version": 1}},
  "generation": {{"go": "generated/go/client.go", "mcp": "generated/mcp/tools.json", "python": "generated/python/client.py", "rust": "generated/rust/client.rs", "typescript": "generated/typescript/client.ts"}},
  "migrations": [],
  "query_modules": [{{"name": "policy_surface", "queries": [{{"name": "GetDocument", "source": "queries/get_document.riffq"}}], "version": 1}}],
  "reactive_modules": [],
  "roles": [{{"agent_subscriptions": [], "commands": [], "environment": "development", "event_streams": [], "name": "DocumentReader", "queries": ["GetDocument"], "row_policies": {policies}, "tenant_scope": "global", "watch_queries": []}}],
  "schema": "riffdb.application-source/v6",
  "seed_inputs": []
}}"#
        )
    };
    let exact = ApplicationSourceManifest::parse(&source("[\"DocumentAccess\"]"))
        .expect("source")
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .expect("exact manifest");
    let role = compile_application_role(
        &exact,
        "DocumentReader",
        None,
        &contract,
        std::slice::from_ref(&module),
    )
    .expect("compiled role");

    assert_eq!(exact.schema(), "riffdb.application-manifest/v4");
    assert_eq!(role.row_policies().len(), 1);
    assert_eq!(role.row_policies()[0].name(), "DocumentAccess");
    assert_eq!(role.row_policies()[0].entity(), "Document");
    assert_eq!(role.principal_fact_schemas().len(), 1);
    assert_eq!(role.principal_fact_schemas()[0].name(), "team_ids");
    assert_eq!(
        role.principal_fact_schemas()[0].value_type(),
        "List<Uuid,32>"
    );
    let catalog = SymbolicCatalog::from_bundle(&contract).expect("safe catalog");
    let policy = catalog.row_policy("DocumentAccess").expect("policy symbol");
    assert_eq!(policy.entity(), "Document");
    assert_eq!(policy.operations().len(), 4);
    let fact = catalog.principal_fact("team_ids").expect("fact schema");
    assert_eq!(fact.value_type(), "List<Uuid,32>");
    let safe_catalog = format!("{policy:?} {fact:?}");
    assert!(!safe_catalog.contains("field_id"));
    assert!(!safe_catalog.contains("team-a"));
    let generated = [
        generate_rust_application_client(&module, &contract, &[]),
        generate_typescript_application_client(&module, &contract, &[]),
        generate_python_application_client(&module, &contract, &[]).expect("Python client"),
        generate_go_application_client(&module, &contract, &[]),
    ];
    for client in generated {
        let client = client.to_ascii_lowercase().replace("row_policy_denied", "");
        assert!(!client.contains("row_policy"));
        assert!(!client.contains("principal_fact"));
        assert!(!client.contains("policy_bypass"));
    }
    assert!(
        !role
            .internal_grant()
            .permissions()
            .as_slice()
            .iter()
            .any(|permission| matches!(permission, CapabilityPermissionV1::ExecuteNamedQuery(..)))
    );

    let team = CanonicalValue::Uuid([7; 16]);
    let facts = CapabilityPrincipalFactsV1::new(vec![
        CapabilityPrincipalFactV1::new(
            "team_ids",
            CanonicalValue::list(vec![team]).expect("bounded fact list"),
        )
        .expect("principal fact"),
    ])
    .expect("fact set");
    let bound = role
        .bind_principal_facts_for(
            &ActorId::new("00000000-0000-0000-0000-000000000007").expect("UUID principal"),
            facts,
        )
        .expect("trusted role binding");
    assert!(bound.internal_row_policy().is_some());
    assert!(
        bound.permissions().as_slice().iter().any(|permission| {
            matches!(permission, CapabilityPermissionV1::ExecuteNamedQuery(..))
        })
    );
    assert_eq!(
        role.bind_principal_facts_for(
            &ActorId::new("not-a-uuid").expect("bounded actor"),
            CapabilityPrincipalFactsV1::empty(),
        )
        .expect_err("missing required fact must deny")
        .kind(),
        ApplicationRoleErrorKind::PrincipalFacts
    );
    assert_eq!(
        role.bind_principal_facts_for(
            &ActorId::new("not-a-uuid").expect("bounded actor"),
            CapabilityPrincipalFactsV1::new(vec![
                CapabilityPrincipalFactV1::new(
                    "team_ids",
                    CanonicalValue::list(vec![CanonicalValue::Uuid([7; 16])])
                        .expect("bounded fact list"),
                )
                .expect("principal fact"),
            ])
            .expect("fact set"),
        )
        .expect_err("principal.id policy must require a canonical UUID")
        .kind(),
        ApplicationRoleErrorKind::PrincipalFacts
    );

    let missing = ApplicationSourceManifest::parse(&source("[]"))
        .expect("source")
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .expect("exact manifest");
    let error = compile_application_role(&missing, "DocumentReader", None, &contract, &[module])
        .expect_err("missing protected policy must deny");
    assert_eq!(error.kind(), ApplicationRoleErrorKind::PolicyCoverage);
}

#[test]
fn initialized_transition_role_requires_both_create_and_update_policy_coverage() {
    let contract_source = |rules: &str| {
        format!(
            r#"
contract InitializedPolicySurface version 1 {{
  entity Document {{
    key (organization_id: uuid, document_id: uuid)
    field owner_id: uuid
    field value: u64
  }}
  aggregate Documents {{
    root Document
    partition_by organization_id
    conflict_key (organization_id, document_id)
  }}
  row policy DocumentAccess on Document {{
    {rules}
  }}
  command PutDocument {{
    input request_id: uuid
    input organization_id: uuid
    input document_id: uuid
    input owner_id: uuid
    input value: u64
    idempotency_key request_id
    init_or_mutate Document(organization_id, document_id) as document initialize {{
      owner_id: owner_id,
      value: 0,
    }}
    overwrite document.owner_id = owner_id
    overwrite document.value = value
    return Written {{}}
  }}
}}
"#
        )
    };
    let manifest_source = r#"{
      "application":"init-policy",
      "contract":{"lineage":"InitializedPolicySurface","source":"contract.riff","version":1},
      "generation":{"go":"generated/go/client.go","mcp":"generated/mcp/tools.json","python":"generated/python/client.py","rust":"generated/rust/client.rs","typescript":"generated/typescript/client.ts"},
      "migrations":[],
      "query_modules":[{"name":"empty","queries":[],"version":1}],
      "reactive_modules":[],
      "roles":[{"agent_subscriptions":[],"commands":["PutDocument"],"environment":"development","event_streams":[],"name":"DocumentWriter","queries":[],"row_policies":["DocumentAccess"],"tenant_scope":"global","watch_queries":[]}],
      "schema":"riffdb.application-source/v6",
      "seed_inputs":[]
    }"#;

    for incomplete_rules in [
        "allow create when owner_id == principal.id",
        "allow update when owner_id == principal.id",
    ] {
        let contract = compile_contract_source(&contract_source(incomplete_rules))
            .expect("incomplete policy contract compiles");
        let module = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("empty").expect("module name"),
                QueryModuleVersion::new(1).expect("module version"),
                vec![],
            )
            .expect("candidate"),
            &contract,
        )
        .expect("empty module");
        let manifest = ApplicationSourceManifest::parse(manifest_source)
            .expect("source manifest")
            .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
            .expect("exact manifest");
        let error = compile_application_role(
            &manifest,
            "DocumentWriter",
            None,
            &contract,
            std::slice::from_ref(&module),
        )
        .expect_err("one policy operation cannot authorize both runtime alternatives");
        assert_eq!(error.kind(), ApplicationRoleErrorKind::PolicyCoverage);
    }

    let contract = compile_contract_source(&contract_source(
        "allow create when owner_id == principal.id\n    allow update when owner_id == principal.id",
    ))
    .expect("complete policy contract compiles");
    let module = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("empty").expect("module name"),
            QueryModuleVersion::new(1).expect("module version"),
            vec![],
        )
        .expect("candidate"),
        &contract,
    )
    .expect("empty module");
    let manifest = ApplicationSourceManifest::parse(manifest_source)
        .expect("source manifest")
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .expect("exact manifest");
    let role = compile_application_role(
        &manifest,
        "DocumentWriter",
        None,
        &contract,
        std::slice::from_ref(&module),
    )
    .expect("create and update policy union authorizes the command");
    assert_eq!(role.row_policies()[0].operations().len(), 2);
}

#[test]
fn compiled_role_resolves_enum_principal_facts_by_symbol_only() {
    let contract = compile_contract_source(
        r#"
contract EnumPolicySurface version 1 {
  enum Visibility { Private, Team, Public }

  principal fact allowed_visibility: Visibility
  principal fact allowed_visibilities: list<Visibility, 3>

  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field visibility: Visibility
  }

  aggregate Documents {
    root Document
    partition_by organization_id
    conflict_key (organization_id)
  }

  row policy DocumentAccess on Document {
    allow read when visibility == principal.fact.allowed_visibility
      || visibility in principal.fact.allowed_visibilities
  }
}
"#,
    )
    .expect("enum policy contract");
    let query = r#"
query GetDocument(
    $organization_id: Document.organization_id,
    $document_id: Document.document_id,
) {
    one document from Document
        where organization_id == $organization_id
          && document_id == $document_id
        else NotFound
    return Found { document: document { document_id visibility } }
    outcomes Found | NotFound
}
"#;
    let module = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("enum_policy_surface").expect("module"),
            QueryModuleVersion::new(1).expect("version"),
            vec![NamedQuerySource::new("GetDocument", query).expect("query")],
        )
        .expect("candidate"),
        &contract,
    )
    .expect("module");
    let source = r#"{
      "application":"enum-policy-surface",
      "contract":{"lineage":"EnumPolicySurface","source":"contract.riff","version":1},
      "generation":{"go":"generated/go/client.go","mcp":"generated/mcp/tools.json","python":"generated/python/client.py","rust":"generated/rust/client.rs","typescript":"generated/typescript/client.ts"},
      "migrations":[],
      "query_modules":[{"name":"enum_policy_surface","queries":[{"name":"GetDocument","source":"queries/get_document.riffq"}],"version":1}],
      "reactive_modules":[],
      "roles":[{"agent_subscriptions":[],"commands":[],"environment":"development","event_streams":[],"name":"DocumentReader","queries":["GetDocument"],"row_policies":["DocumentAccess"],"tenant_scope":"global","watch_queries":[]}],
      "schema":"riffdb.application-source/v6",
      "seed_inputs":[]
    }"#;
    let exact = ApplicationSourceManifest::parse(source)
        .expect("source")
        .exact_manifest_v2(&contract, std::slice::from_ref(&module), &[])
        .expect("exact");
    let role = compile_application_role(
        &exact,
        "DocumentReader",
        None,
        &contract,
        std::slice::from_ref(&module),
    )
    .expect("role");

    let scalar = role
        .internal_resolve_principal_fact_enum("allowed_visibility", "Team")
        .expect("scalar enum symbol");
    let list_member = role
        .internal_resolve_principal_fact_enum("allowed_visibilities", "Team")
        .expect("list enum symbol");
    assert_eq!(scalar, list_member);
    assert!(matches!(scalar, CanonicalValue::Enum { .. }));
    assert!(
        role.internal_resolve_principal_fact_enum("allowed_visibility", "Missing")
            .is_none()
    );
    assert!(
        role.internal_resolve_principal_fact_enum("unknown_fact", "Team")
            .is_none()
    );
}

#[test]
fn symbolic_role_lowers_only_to_exact_application_operations() {
    let (manifest, contract, module) = exact_application();
    let role = compile_application_role(&manifest, "TicketDeskAgent", None, &contract, &[module])
        .expect("role");

    assert_eq!(role.application_name(), "ticketdesk");
    assert_eq!(role.role_name(), "TicketDeskAgent");
    assert_eq!(role.environment().as_str(), "development");
    assert_eq!(role.tenant_scope(), &TenantScope::Global);
    assert_eq!(role.operations().len(), 24);
    assert!(role.operations().iter().any(|operation| {
        operation.kind() == ApplicationRoleOperationKind::Query && operation.name() == "TicketPage"
    }));
    assert!(role.operations().iter().any(|operation| {
        operation.kind() == ApplicationRoleOperationKind::Query
            && operation.name() == "TicketPagePaged"
    }));
    assert!(role.operations().iter().any(|operation| {
        operation.kind() == ApplicationRoleOperationKind::Query && operation.name() == "TicketQueue"
    }));
    assert!(role.operations().iter().any(|operation| {
        operation.kind() == ApplicationRoleOperationKind::Query && operation.name() == "BoardPage50"
    }));
    assert!(role.operations().iter().any(|operation| {
        operation.kind() == ApplicationRoleOperationKind::Query
            && operation.name() == "BoardPage200"
    }));
    assert!(role.operations().iter().any(|operation| {
        operation.kind() == ApplicationRoleOperationKind::Query
            && operation.name() == "BoardPage450"
    }));
    for command in [
        "CloseTicketWithComment",
        "OpenTicketWithLabels",
        "SwapMemberRoles",
    ] {
        assert!(role.operations().iter().any(|operation| {
            operation.kind() == ApplicationRoleOperationKind::Command && operation.name() == command
        }));
    }

    let grant = role.internal_grant();
    assert!(matches!(grant.partition_scope(), PartitionScopeV1::All));
    assert!(grant.approval_required().is_empty());
    assert!(!grant.field_visibility().is_empty());
    assert!(grant.permissions().as_slice().iter().all(|permission| {
        matches!(
            permission,
            CapabilityPermissionV1::Unparameterized(CapabilityPermissionKindV1::ReadContract)
                | CapabilityPermissionV1::ExecuteNamedQuery(..)
                | CapabilityPermissionV1::InvokeCommand(..)
                | CapabilityPermissionV1::ApplicationRoleIdentity(..)
        )
    }));
    assert!(grant.permissions().as_slice().iter().any(|permission| {
        matches!(
            permission,
            CapabilityPermissionV1::ApplicationRoleIdentity(hash) if *hash == role.identity()
        )
    }));
    assert!(
        grant
            .permissions()
            .contains_kind(CapabilityPermissionKindV1::ReadContract)
    );
    for forbidden in [
        CapabilityPermissionKindV1::ReadEntity,
        CapabilityPermissionKindV1::ScanIndex,
        CapabilityPermissionKindV1::CheckAdHocQuery,
        CapabilityPermissionKindV1::ExplainAdHocQuery,
        CapabilityPermissionKindV1::ExecuteAdHocQuery,
        CapabilityPermissionKindV1::CreateCapability,
        CapabilityPermissionKindV1::AdministerCapabilities,
    ] {
        assert!(!grant.permissions().contains_kind(forbidden));
    }
}

#[test]
fn role_identity_and_authority_fail_closed_on_substitution() {
    let (manifest, contract, module) = exact_application();
    let original = compile_application_role(
        &manifest,
        "TicketDeskAgent",
        None,
        &contract,
        std::slice::from_ref(&module),
    )
    .expect("original");
    let application = compile_application_role(
        &manifest,
        "TicketDeskApplication",
        None,
        &contract,
        std::slice::from_ref(&module),
    )
    .expect("second role");
    assert_ne!(original.identity(), application.identity());

    let stale = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("ticketdesk").expect("name"),
            QueryModuleVersion::new(2).expect("version"),
            QUERIES
                .into_iter()
                .map(|(name, source)| NamedQuerySource::new(name, source).expect("query"))
                .collect(),
        )
        .expect("candidate"),
        &contract,
    )
    .expect("stale module");
    let error = compile_application_role(&manifest, "TicketDeskAgent", None, &contract, &[stale])
        .expect_err("stale module rejected");
    assert_eq!(error.kind(), ApplicationRoleErrorKind::ModuleMismatch);

    let error = compile_application_role(
        &manifest,
        "TicketDeskAgent",
        Some(TenantId::new("injected").expect("tenant")),
        &contract,
        &[module],
    )
    .expect_err("scope injection rejected");
    assert_eq!(
        error.kind(),
        ApplicationRoleErrorKind::TenantBindingMismatch
    );
}

#[test]
fn reactive_operations_require_row_policy_coverage_and_saga_role_grants_only_execute_saga() {
    let contract_source = r#"
contract ProtectedReactiveAndSaga version 1 {
  entity Document {
    key (organization_id: uuid, document_id: uuid)
    field owner_id: uuid
    field status: u64
    index by_org (organization_id, document_id)
  }
  event DocumentUpdated {
    partition_by (organization_id)
    policy_anchor current Document(
      organization_id: organization_id,
      document_id: document_id,
    )
    organization_id: uuid
    document_id: uuid
    status: u64
  }
  aggregate Documents {
    root Document
    partition_by organization_id
    conflict_key (organization_id, document_id)
  }
  row policy DocumentAccess on Document {
    allow read when owner_id == principal.id
    allow update when owner_id == principal.id
  }
  command MarkDocument {
    input idempotency_key: string<128>
    input organization_id: uuid
    input document_id: uuid
    input status: u64
    idempotency_key idempotency_key
    mutate Document(organization_id, document_id) as doc else Missing {}
    overwrite doc.status = status
    emit DocumentUpdated {
      organization_id: organization_id,
      document_id: document_id,
      status: status,
    }
    return Updated {}
  }
  role DocSagaRole {
    commands (MarkDocument)
  }
  saga UpdateDocSaga {
    partition_by organization_id
    input idempotency_key: string<128>
    input saga_id: uuid
    input organization_id: uuid
    input document_id: uuid
    input status: u64
    idempotency_key idempotency_key
    execution_role DocSagaRole
    step mark {
      command MarkDocument(idempotency_key, organization_id, document_id, status)
      on Updated (effectful) => complete Done {}
      on Missing (no_effect) => abort Missing {}
    }
  }
}
"#;
    let contract = compile_contract_source(contract_source).expect("compile contract");
    let query_source = r#"query ListDocs($org: Document.organization_id) {
    many docs from Document where organization_id == $org order by document_id asc take 10
    return Found { docs: docs { organization_id document_id status } }
    outcomes Found
}"#;
    let query_module = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("docs").expect("module name"),
            QueryModuleVersion::new(1).expect("version"),
            vec![NamedQuerySource::new("ListDocs", query_source).expect("query")],
        )
        .expect("candidate"),
        &contract,
    )
    .expect("compile query module");
    let reactive_module = riffdb_query_module::compile_reactive_source(
        r#"
reactive DocActivity version 1 {
  stream DocEvents($org: Document.organization_id) {
    partition (organization_id = $org);
    event DocumentUpdated select (organization_id, document_id, status);
  }
  watch DocWatch($org: Document.organization_id) query ListDocs updates patch;
}
"#,
        &contract,
        std::slice::from_ref(&query_module),
    )
    .expect("compile reactive");

    let role_manifest_with = |event_streams: &str, watch_queries: &str, row_policies: &str| {
        format!(
            r#"{{
  "schema": "riffdb.application-source/v6",
  "application": "docs",
  "contract": {{"source": "riffdb/contract.riff", "lineage": "ProtectedReactiveAndSaga", "version": 1}},
  "generation": {{"rust": "generated/rust/client.rs", "go": "generated/go/client.go", "typescript": "generated/typescript/client.ts", "python": "generated/python/client.py", "mcp": "generated/mcp/tools.json"}},
  "migrations": [],
  "query_modules": [{{"name": "docs", "version": 1, "queries": [{{"name": "ListDocs", "source": "riffdb/queries/list_docs.riffq"}}]}}],
  "reactive_modules": [{{"name": "DocActivity", "version": 1, "source": "riffdb/reactive/doc_activity.riffr"}}],
  "roles": [
    {{
      "name": "DocWorker",
      "environment": "dev",
      "tenant_scope": "global",
      "commands": ["UpdateDocSaga"],
      "queries": [],
      "event_streams": {event_streams},
      "watch_queries": {watch_queries},
      "agent_subscriptions": [],
      "row_policies": {row_policies}
    }}
  ],
  "seed_inputs": []
}}"#
        )
    };
    let role_manifest = |row_policies: &str| {
        role_manifest_with(r#"["DocEvents"]"#, r#"["DocWatch"]"#, row_policies)
    };

    // F-164: omitting row_policies MUST fail closed with PolicyCoverage for
    // event_streams-only, watch_queries-only, and combined reactive roles.
    for (label, events, watches) in [
        ("event_streams-only", r#"["DocEvents"]"#, "[]"),
        ("watch_queries-only", "[]", r#"["DocWatch"]"#),
        ("combined", r#"["DocEvents"]"#, r#"["DocWatch"]"#),
    ] {
        let missing_manifest =
            ApplicationSourceManifest::parse(&role_manifest_with(events, watches, "[]"))
                .expect("parse missing")
                .exact_manifest_v2(
                    &contract,
                    std::slice::from_ref(&query_module),
                    std::slice::from_ref(&reactive_module),
                )
                .expect("exact manifest");
        let err = riffdb_query_module::compile_application_role_v2(
            &missing_manifest,
            "DocWorker",
            None,
            &contract,
            std::slice::from_ref(&query_module),
            std::slice::from_ref(&reactive_module),
        )
        .expect_err("reactive role without row_policies must fail closed (F-164)");
        assert_eq!(
            err.kind(),
            ApplicationRoleErrorKind::PolicyCoverage,
            "expected PolicyCoverage for {label} reactive role without row_policies"
        );
    }

    // With DocumentAccess declared, role compiles and grants ExecuteSaga WITHOUT InvokeCommand (D-13).
    let valid_manifest = ApplicationSourceManifest::parse(&role_manifest(r#"["DocumentAccess"]"#))
        .expect("parse valid")
        .exact_manifest_v2(
            &contract,
            std::slice::from_ref(&query_module),
            std::slice::from_ref(&reactive_module),
        )
        .expect("exact manifest");
    let role = riffdb_query_module::compile_application_role_v2(
        &valid_manifest,
        "DocWorker",
        None,
        &contract,
        std::slice::from_ref(&query_module),
        std::slice::from_ref(&reactive_module),
    )
    .expect("covered reactive+saga role compiles");
    let bound = role
        .bind_principal_facts_for(
            &ActorId::new("018f0f79-7b5e-7c03-9b12-b16f57a4c998").expect("uuid actor"),
            CapabilityPrincipalFactsV1::empty(),
        )
        .expect("bind principal");
    assert!(
        bound.internal_row_policy().is_some(),
        "bound reactive role must carry row policy authority"
    );
    assert!(
        bound.permissions().as_slice().iter().any(|perm| matches!(
            perm,
            CapabilityPermissionV1::ExecuteSaga(_, name) if name.as_str() == "UpdateDocSaga"
        )),
        "saga role must grant ExecuteSaga (D-13)"
    );
    assert!(
        !bound
            .permissions()
            .as_slice()
            .iter()
            .any(|perm| matches!(perm, CapabilityPermissionV1::InvokeCommand(..))),
        "saga role must NOT grant direct InvokeCommand on execution-role commands (D-13)"
    );
}

#[test]
fn query_and_reactive_modules_reject_reserved_riffdb_prefix_and_snake_case_collisions() {
    let contract_source = r#"
contract NamespaceCheck version 1 {
  entity Item {
    key (org_id: uuid, item_id: uuid)
    field label: string<64>
    index by_org (org_id, item_id)
  }
  event ItemSaved {
    partition_by (org_id)
    org_id: uuid
    item_id: uuid
  }
  aggregate Items {
    root Item
    partition_by org_id
    conflict_key (org_id, item_id)
  }
  command SaveItem {
    input idempotency_key: string<64>
    input org_id: uuid
    input item_id: uuid
    input label: string<64>
    idempotency_key idempotency_key
    create Item(org_id, item_id) as item else Duplicate {}
    set item.label = label
    emit ItemSaved {
      org_id: org_id,
      item_id: item_id,
    }
    return Saved {}
  }
}
"#;
    let contract = compile_contract_source(contract_source).expect("compile contract");
    let q_a = r#"query GetUser($org: Item.org_id, $id: Item.item_id) {
    one item from Item where org_id == $org && item_id == $id else Missing
    return Found { item: item { label } }
    outcomes Found | Missing
}"#;
    let q_b = r#"query get_user($org: Item.org_id, $id: Item.item_id) {
    one item from Item where org_id == $org && item_id == $id else Missing
    return Found { item: item { label } }
    outcomes Found | Missing
}"#;

    // Reserved `riffdb` module prefix must be rejected (F-166).
    let reserved_err = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("riffdb").expect("name"),
            QueryModuleVersion::new(1).expect("version"),
            vec![NamedQuerySource::new("GetUser", q_a).expect("q")],
        )
        .expect("candidate"),
        &contract,
    )
    .expect_err("riffdb module prefix must be rejected");
    assert_eq!(
        reserved_err.kind(),
        riffdb_query_module::QueryModuleErrorKind::InvalidName
    );

    // Snake-case collision (`GetUser` vs `get_user`) must be rejected at compile time (F-166).
    let collision_err = QueryModule::compile(
        QueryModuleCandidate::new(
            QueryModuleName::new("app").expect("name"),
            QueryModuleVersion::new(1).expect("version"),
            vec![
                NamedQuerySource::new("GetUser", q_a).expect("q_a"),
                NamedQuerySource::new("get_user", q_b).expect("q_b"),
            ],
        )
        .expect("candidate"),
        &contract,
    )
    .expect_err("snake-case tool collision must be rejected");
    assert_eq!(
        collision_err.kind(),
        riffdb_query_module::QueryModuleErrorKind::DuplicateQuery
    );

    // Reactive module with reserved `riffdb` prefix must also be rejected (F-166).
    let reserved_reactive = riffdb_reactive_syntax::parse_module(
        r#"
reactive riffdb version 1 {
  stream Events($org: Item.org_id) {
    partition (org_id = $org);
    event ItemSaved select (org_id, item_id);
  }
}
"#,
    )
    .expect("parse reactive");
    assert!(
        riffdb_query_compiler::compile_reactive_module(&reserved_reactive, &contract, &[]).is_err(),
        "reactive module named riffdb must be rejected"
    );
}
