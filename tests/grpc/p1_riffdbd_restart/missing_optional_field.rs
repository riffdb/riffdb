//! `OBL-0428-7`: Through a real `riffdbd`, a row stored before an optional
//! field was added reads it as null through a query, projected read, policy
//! rule, event payload, export page and command binding (`ADR-0428` decision 6).

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
    ProjectedQuery, ProjectedQueryOutcome, QueryOptions, StableApplicationClient,
};
use riffdb_contract_compiler::{compile_contract_successor, compile_migration_source};
use riffdb_types::{
    ApplicationExportOperationId, CanonicalValue, FreshnessPolicy, FrontierPosition,
};
use v1::capability_permission::Permission;

use super::*;

const CONTRACT_V1: &str = r#"
contract OptionalFieldParity version 1 {
  entity Note {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field label: string<64>
    index by_org (org_id, note_id)
  }

  event NoteCreated {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    label: string<64>
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input label: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else Exists {}
    set note.owner_id = owner_id
    set note.label = label
    emit NoteCreated { org_id: org_id, note_id: note_id, label: label }
    return Created {}
  }
}
"#;

/// Additive v2: adds optional fields to `Note` and `NoteCreated`, adds a
/// columnar projection reading the new optional field, and adds `InspectNote`
/// binding and emitting the new optional field. Because the policy stays
/// unchanged, v2 activates via `deploy_contract` with no row rewrite: v1 rows
/// stay stored on disk without `tag` or `delegate_id`.
const CONTRACT_V2: &str = r#"
contract OptionalFieldParity version 2 {
  entity Note {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field label: string<64>
    field tag: optional<string<32>>
    field delegate_id: optional<uuid>
    index by_org (org_id, note_id)
  }

  event NoteCreated {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    label: string<64>
    tag: optional<string<32>>
  }

  event NoteInspected {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    tag: optional<string<32>>
  }

  columnar_projection note_metrics {
    source entity Note
    fields (label, tag)
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when owner_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input label: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else Exists {}
    set note.owner_id = owner_id
    set note.label = label
    emit NoteCreated { org_id: org_id, note_id: note_id, label: label }
    return Created {}
  }

  command InspectNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    idempotency_key request_key
    mutate Note(org_id, note_id) as note else Missing {}
    require tag_null: note.tag == null else TagWasPresent {}
    require delegate_null: note.delegate_id == null else DelegateWasPresent {}
    overwrite note.label = note.label
    emit NoteInspected { org_id: org_id, note_id: note_id, tag: note.tag }
    return Inspected {
      label: note.label,
      tag: note.tag,
      delegate_id: note.delegate_id,
    }
  }
}
"#;

/// v3: updates `NoteAccess` to evaluate the newly added optional `delegate_id`
/// (`delegate_id == null`) directly in the row-policy rule.
const CONTRACT_V3: &str = r#"
contract OptionalFieldParity version 3 {
  entity Note {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field label: string<64>
    field tag: optional<string<32>>
    field delegate_id: optional<uuid>
    index by_org (org_id, note_id)
  }

  event NoteCreated {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    label: string<64>
    tag: optional<string<32>>
  }

  event NoteInspected {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: u64
    tag: optional<string<32>>
  }

  columnar_projection note_metrics {
    source entity Note
    fields (label, tag)
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteAccess on Note {
    allow read when (owner_id == principal.id && delegate_id == null) || delegate_id == principal.id
    allow create when true
    allow update when owner_id == principal.id
  }

  command CreateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input label: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else Exists {}
    set note.owner_id = owner_id
    set note.label = label
    emit NoteCreated { org_id: org_id, note_id: note_id, label: label }
    return Created {}
  }

  command InspectNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: u64
    idempotency_key request_key
    mutate Note(org_id, note_id) as note else Missing {}
    require tag_null: note.tag == null else TagWasPresent {}
    require delegate_null: note.delegate_id == null else DelegateWasPresent {}
    overwrite note.label = note.label
    emit NoteInspected { org_id: org_id, note_id: note_id, tag: note.tag }
    return Inspected {
      label: note.label,
      tag: note.tag,
      delegate_id: note.delegate_id,
    }
  }
}
"#;

const MIGRATION_V2_TO_V3: &str =
    "migration OptionalFieldParity from 2 to 3 {\n  acknowledge row_policy NoteAccess\n}\n";

const QUERY_NOTES_V2: &str = r#"
query NotesFor($org_id: Note.org_id) {
  many notes from Note where org_id == $org_id order by note_id asc take 8
  return Found { notes: notes { note_id label tag delegate_id } }
  outcomes Found
}
"#;

const ORG_BYTES: [u8; 16] = [0x61; 16];
const OWNER: &str = "018f0000-0000-7000-8000-000000000701";
const OTHER: &str = "018f0000-0000-7000-8000-000000000702";
const PROJECTION_SETTLE: Duration = Duration::from_secs(20);

fn sorted_non_key_and_all_fields(entity: &riffdb_contract_ir::EntitySchema) -> Vec<u32> {
    let mut fields: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    fields.sort_unstable();
    fields
}

async fn issue_protected_caller(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    bundle: &riffdb_contract_ir::ContractBundle,
    query_module_hash: Option<&[u8]>,
    principal_id: &str,
    role_byte: u8,
) -> TestResult<CallMetadata> {
    let lineage = bundle.lineage().as_str().to_owned();
    let note = bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Note")
        .ok_or_else(|| test_failure("Note entity missing"))?;
    let role = vec![role_byte; 32];
    let mut perms = vec![
        Permission::ReadCommit(v1::Unit {}),
        Permission::ApplicationRoleIdentity(role.clone()),
        Permission::ExecuteAdHocQuery(v1::Unit {}),
    ];
    for cmd in bundle.commands() {
        perms.push(Permission::InvokeCommand(v1::LineageScopedStableId {
            contract_lineage: lineage.clone(),
            stable_id: cmd.command_id().get(),
        }));
    }
    if let Some(qm_hash) = query_module_hash {
        perms.push(Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
            contract_lineage: lineage.clone(),
            query_module_hash: qm_hash.to_vec(),
            query_name: "NotesFor".to_owned(),
        }));
    }
    use v1::CapabilityRowPolicyOperation::{Create, Read, Update};
    let grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(
            perms
                .into_iter()
                .map(|permission| v1::CapabilityPermission {
                    permission: Some(permission),
                })
                .collect(),
        )?,
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: note.id().get(),
            field_ids: sorted_non_key_and_all_fields(note),
            secret_field_ids: Vec::new(),
        }],
        max_scan_rows: 100,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: role,
            principal_facts: Vec::new(),
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage.clone(),
                policy_name: "NoteAccess".to_owned(),
                entity_type_id: note.id().get(),
                operations: vec![Read as i32, Create as i32, Update as i32],
            }],
        }),
        export: Some(v1::CapabilityExportGrant {
            applications: vec![v1::CapabilityApplicationExportGrant {
                contract_lineage: lineage,
                scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                entities: true,
                events: true,
                provenance: false,
                public_audit: false,
            }],
        }),
        ..Default::default()
    };
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: principal_id.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(grant),
                rotates_capability_id: None,
            },
            admin,
        )
        .await?;
    let Some(v1::create_capability_response::Result::Normal(v1::NormalCreateCapabilityResult {
        result: Some(v1::normal_create_capability_result::Result::Created(created)),
    })) = response.result
    else {
        return Err(test_failure(format!(
            "caller capability not created: {response:?}"
        )));
    };
    Ok(CallMetadata::authenticated(BearerCredential::new(
        &created.token,
    )?))
}

async fn assert_literal_ready(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    label: &str,
) -> TestResult<()> {
    let response = client
        .health(authenticated_health_request()?, admin)
        .await?;
    let Some(v1::health_response::Result::Authenticated(report)) = response.result else {
        return Err(test_failure(format!(
            "{label}: unauthenticated health response"
        )));
    };
    if report.status != v1::HealthStatus::Ready as i32 {
        return Err(test_failure(format!(
            "{label}: expected HealthStatus::Ready, got {:?}",
            report
        )));
    }
    Ok(())
}

async fn run_export_lines(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    lineage: &str,
    ordinal: u8,
) -> Result<Vec<serde_json::Value>, String> {
    let operation_id =
        ApplicationExportOperationId::from_unix_milliseconds_and_random(7, [ordinal; 10])
            .map_err(|e| format!("export operation id: {e}"))?;
    let started = client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id: fresh_request_id_bytes().map_err(|e| e.to_string())?,
                operation_id: operation_id.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: lineage.to_owned(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: true,
                    events: true,
                    provenance: false,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            caller,
        )
        .await
        .map_err(|e| format!("start export: {e:?}"))?;
    let mut cursor = started.cursor;
    let mut lines = Vec::new();
    for _ in 0..16 {
        let page = client
            .get_application_export_page(
                v1::GetApplicationExportPageRequest {
                    request_id: fresh_request_id_bytes().map_err(|e| e.to_string())?,
                    operation_id: operation_id.as_bytes().to_vec(),
                    cursor,
                    max_rows: 32,
                },
                caller,
            )
            .await
            .map_err(|e| format!("export page: {e:?}"))?
            .page
            .ok_or_else(|| "missing export page".to_owned())?;
        for raw in page.canonical_json_lines {
            let parsed: serde_json::Value =
                serde_json::from_slice(&raw).map_err(|e| format!("parse export JSON: {e}"))?;
            lines.push(parsed);
        }
        if page.operation_complete {
            return Ok(lines);
        }
        cursor = page.next_cursor;
    }
    Err("export did not complete within 16 pages".to_owned())
}

/// `OBL-0428-7`: Through a real `riffdbd`, a row stored before an optional
/// field was added reads it as null through a query, projected read, policy
/// rule, event payload, export page and command binding.
// req: RAP-006, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_optional_field_reads_as_null_on_every_surface() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");
    let outbox_dir = temporary.path().join("outbox");
    std::fs::create_dir_all(&outbox_dir)?;
    std::fs::set_permissions(&outbox_dir, std::fs::Permissions::from_mode(0o700))?;
    let config_path = temporary.path().join("server.toml");
    std::fs::write(
        &config_path,
        format!(
            "[maintenance.outbox]\nkind = 'durable_local'\ndirectory = '{}'\nquota_encoded_bytes = 1048576\n",
            outbox_dir.display()
        ),
    )?;
    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(&bootstrap_path, generated.render_document().expose_secret())?;
    let bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let admin = CallMetadata::authenticated(bearer_credential(&bootstrap)?);

    let mut process = ServerProcess::spawn_with_config(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
        Some(&config_path),
    )?;
    let address = process.wait_for_ready_address()?;
    let mut client = connect(address).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;

    let v1_bundle = compile_contract_source(CONTRACT_V1)?;
    let lineage = v1_bundle.lineage().as_str().to_owned();
    let mut admin_perms = vec![
        Permission::ReadContract(v1::Unit {}),
        Permission::DeployContract(v1::Unit {}),
        Permission::AdministerCapabilities(v1::Unit {}),
        Permission::ReadHealth(v1::Unit {}),
        Permission::ReadCommit(v1::Unit {}),
        Permission::ScanCommits(v1::Unit {}),
        Permission::MigrateContract(lineage.clone()),
    ];
    for cmd in v1_bundle.commands() {
        admin_perms.push(Permission::InvokeCommand(v1::LineageScopedStableId {
            contract_lineage: lineage.clone(),
            stable_id: cmd.command_id().get(),
        }));
    }
    let boot = client
        .create_bootstrap_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Bootstrap as i32,
                capability_id: bootstrap.capability_id().into_bytes().to_vec(),
                principal_id: "optional-field-admin".to_owned(),
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                rotates_capability_id: None,
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: riffdb_client_rust::canonicalize_capability_permissions(
                        admin_perms
                            .into_iter()
                            .map(|permission| v1::CapabilityPermission {
                                permission: Some(permission),
                            })
                            .collect(),
                    )?,
                    max_scan_rows: 1_000,
                    ..Default::default()
                }),
            },
            &bootstrap_metadata(&bootstrap)?,
        )
        .await?;
    assert!(matches!(
        boot.result,
        Some(v1::create_capability_response::Result::Bootstrap(
            v1::BootstrapCreateCapabilityResult {
                result: Some(v1::bootstrap_create_capability_result::Result::Created(_)),
            }
        ))
    ));

    // Deploy contract v1 and write v1 rows BEFORE optional fields `tag` and `delegate_id` exist.
    let deployed_v1 = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: CONTRACT_V1.to_owned(),
                ..Default::default()
            },
            &admin,
        )
        .await?;
    assert!(matches!(
        deployed_v1.result,
        Some(v1::deploy_contract_response::Result::Activated(ref active)) if active.contract_version == 1
    ));

    let v1_owner =
        issue_protected_caller(&mut client, &admin, &v1_bundle, None, OWNER, 0x11).await?;
    let v1_other =
        issue_protected_caller(&mut client, &admin, &v1_bundle, None, OTHER, 0x12).await?;
    let mut head = 0_u64;
    for (key, note_id, owner_id, label, caller) in [
        ("v1-visible-note", 1_u64, OWNER, "v1-visible", &v1_owner),
        ("v1-hidden-note", 2_u64, OTHER, "v1-hidden", &v1_other),
    ] {
        let cmd = ApplicationCommand::new(
            "CreateNote",
            Some(1),
            BTreeMap::from([
                ("request_key".into(), ApplicationValue::String(key.into())),
                (
                    "org_id".into(),
                    ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
                ),
                ("note_id".into(), ApplicationValue::U64(note_id)),
                (
                    "owner_id".into(),
                    ApplicationValue::Uuid(ApplicationUuid::from_text(owner_id)?),
                ),
                ("label".into(), ApplicationValue::String(label.into())),
            ]),
        )?;
        let res = stable.execute_command(cmd, one_attempt(), caller).await?;
        assert_eq!(res.outcome.as_deref(), Some("Created"));
        head = head.max(res.commit_sequence.unwrap_or(0));
    }

    // Activate additive v2 (NO migration: v1 rows stay written with v1's schema on disk).
    let v2_bundle = compile_contract_successor(CONTRACT_V2, &v1_bundle)?;
    let deployed_v2 = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: CONTRACT_V2.to_owned(),
                expected_active_version: Some(1),
                expected_active_bundle_hash: v1_bundle.bundle_hash().as_bytes().to_vec(),
                expected_candidate_bundle_hash: v2_bundle.bundle_hash().as_bytes().to_vec(),
                retire_serving_versions_before: None,
            },
            &admin,
        )
        .await?;
    assert!(matches!(
        deployed_v2.result,
        Some(v1::deploy_contract_response::Result::Activated(ref active)) if active.contract_version == 2
    ));

    let v2_selector = app_v1::ContractSelector {
        lineage: lineage.clone(),
        version: 2,
        bundle_hash: v2_bundle.bundle_hash().as_bytes().to_vec(),
    };
    let qm_v2 = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(v2_selector.clone()),
                module_name: "optional_queries".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "NotesFor".into(),
                    source: QUERY_NOTES_V2.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                ),
            },
            &admin,
        )
        .await?
        .module
        .ok_or_else(|| test_failure("missing v2 query module"))?
        .module_hash;
    let qm_v2_hash: [u8; 32] = qm_v2
        .try_into()
        .map_err(|_| test_failure("query module hash len"))?;

    // Restart daemon once so startup-fixed columnar projection `note_metrics`
    // activates and builds over the unrewritten v1 rows.
    drop(client);
    drop(stable);
    process.shutdown_cleanly()?;
    let mut process = ServerProcess::spawn_with_config(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
        Some(&config_path),
    )?;
    let address = process.wait_for_ready_address()?;
    let mut client = connect(address).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;

    let v2_owner = issue_protected_caller(
        &mut client,
        &admin,
        &v2_bundle,
        Some(&qm_v2_hash),
        OWNER,
        0x21,
    )
    .await?;

    let mut failures = Vec::new();
    let mut report = String::from("OBL-0428-7 surface outcomes (unrewritten v1 rows under v2):\n");

    // Surface 1: Named query (`ExecuteQuery`).
    let query = NamedQuery::new(
        ApplicationContract::Active,
        "NotesFor".to_owned(),
        Some(qm_v2_hash),
        BTreeMap::from([(
            "org_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
        )]),
        None,
    )?
    .with_options(
        QueryOptions::new()
            .with_maximum_attempts(one_attempt())
            .read_after_commit(head),
    )?;
    match stable.execute_named_query(query, &v2_owner).await {
        Ok(result) => {
            let notes = result
                .fields
                .get("notes")
                .map(|field| field.records.as_slice())
                .unwrap_or(&[]);
            if notes.len() != 1
                || notes[0].fields.get("label")
                    != Some(&ApplicationValue::String("v1-visible".to_owned()))
                || notes[0].fields.get("tag") != Some(&ApplicationValue::Null)
                || notes[0].fields.get("delegate_id") != Some(&ApplicationValue::Null)
            {
                failures.push(format!("query: unexpected notes {notes:?}"));
                report.push_str(&format!("  [FAIL] query: {notes:?}\n"));
            } else {
                report.push_str("  [PASS] query: tag=Null, delegate_id=Null\n");
            }
        }
        Err(error) => {
            failures.push(format!("query failed: {error:?}"));
            report.push_str(&format!("  [FAIL] query: {error:?}\n"));
        }
    }

    // Surface 2: Projected read (`ExecuteProjectedQuery`).
    let proj_query = ProjectedQuery::new(
        ApplicationContract::Active,
        "note_metrics".to_owned(),
        ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
    )?
    .select(vec!["label".to_owned(), "tag".to_owned()])
    .limit(Some(8))
    .freshness(FreshnessPolicy::Available);
    let settle_by = Instant::now() + PROJECTION_SETTLE;
    loop {
        match stable
            .execute_projected_query(proj_query.clone(), &v2_owner)
            .await
        {
            Ok(ProjectedQueryOutcome::Ready {
                frontier,
                fields,
                rows,
                ..
            }) if matches!(
                frontier.position(),
                FrontierPosition::AppliedThrough(sequence) if sequence.get() >= head
            ) =>
            {
                let expected_label = CanonicalValue::String(riffdb_types::CanonicalString::new(
                    "v1-visible".to_owned(),
                )?);
                let cell = |name: &str| {
                    fields
                        .iter()
                        .position(|column| column == name)
                        .and_then(|idx| rows.first().and_then(|row| row.cells.get(idx)))
                };
                if rows.len() != 1
                    || cell("label") != Some(&expected_label)
                    || cell("tag") != Some(&CanonicalValue::Null)
                {
                    failures.push(format!(
                        "projected read: unexpected fields={fields:?} rows={rows:?}"
                    ));
                    report.push_str(&format!(
                        "  [FAIL] projected read: fields={fields:?} rows={rows:?}\n"
                    ));
                } else {
                    report.push_str("  [PASS] projected read: label=\"v1-visible\", tag=Null\n");
                }
                break;
            }
            Ok(
                ProjectedQueryOutcome::Ready { .. }
                | ProjectedQueryOutcome::Building { .. }
                | ProjectedQueryOutcome::Lagging { .. },
            ) if Instant::now() < settle_by => {
                tokio::task::yield_now().await;
            }
            other => {
                failures.push(format!("projected read failed: {other:?}"));
                report.push_str(&format!("  [FAIL] projected read: {other:?}\n"));
                break;
            }
        }
    }

    // Surface 3: Event payload (`ReplayEvents` over v1 NoteCreated).
    let replay_res = client
        .replay_events(
            v1::ReplayEventsRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(v1::EventSelection {
                    event_name: "NoteCreated".to_owned(),
                    partition: vec![v1::EventPartitionComponent {
                        name: "org_id".to_owned(),
                        value: Some(v1::Value {
                            kind: Some(v1::value::Kind::UuidValue(ORG_BYTES.to_vec())),
                        }),
                    }],
                    selected_fields: vec!["label".to_owned(), "tag".to_owned()],
                }),
                after_event_id: None,
                page: Some(v1::PageRequest {
                    limit: Some(10),
                    cursor: None,
                }),
                observed_history_incarnation: 0,
            },
            &v2_owner,
        )
        .await;
    match replay_res {
        Ok(resp) => {
            let items = resp.page.map(|p| p.items).unwrap_or_default();
            let tag_is_null = items.len() == 1
                && items[0]
                    .fields
                    .iter()
                    .find(|f| f.name == "tag")
                    .and_then(|f| f.value.as_ref())
                    .and_then(|v| v.kind.as_ref())
                    .is_some_and(|k| matches!(k, v1::value::Kind::NullValue(_)));
            if !tag_is_null {
                failures.push(format!(
                    "event payload (replay): expected 1 event with tag=Null, got {items:?}"
                ));
                report.push_str(&format!("  [FAIL] event payload (replay): {items:?}\n"));
            } else {
                report.push_str("  [PASS] event payload (replay): tag=Null\n");
            }
        }
        Err(error) => {
            failures.push(format!("event payload (replay) failed: {error:?}"));
            report.push_str(&format!("  [FAIL] event payload (replay): {error:?}\n"));
        }
    }

    // Surface 4: Export page (principal-filtered export under v2 over unrewritten v1 row & event).
    match run_export_lines(&mut client, &v2_owner, &lineage, 1).await {
        Ok(lines) => {
            let entity_line = lines.iter().find(|line| {
                line.get("kind").and_then(|v| v.as_str()) == Some("entity")
                    || line.get("entity").and_then(|v| v.as_str()) == Some("Note")
            });
            let event_line = lines.iter().find(|line| {
                line.get("kind").and_then(|v| v.as_str()) == Some("event")
                    || line.get("event").and_then(|v| v.as_str()) == Some("NoteCreated")
            });
            let entity_fields = entity_line.and_then(|line| line.get("fields"));
            let entity_has_nulls = entity_fields.is_some_and(|fields| {
                fields.get("tag") == Some(&serde_json::Value::Null)
                    && fields.get("delegate_id") == Some(&serde_json::Value::Null)
            });
            let event_fields =
                event_line.and_then(|line| line.get("payload").or_else(|| line.get("fields")));
            let event_has_null = event_fields
                .is_some_and(|fields| fields.get("tag") == Some(&serde_json::Value::Null));
            if !entity_has_nulls {
                failures.push(format!(
                    "export page (entity): missing tag=null or delegate_id=null in {entity_line:?}"
                ));
                report.push_str(&format!("  [FAIL] export page (entity): {entity_line:?}\n"));
            } else {
                report.push_str("  [PASS] export page (entity): tag=null, delegate_id=null\n");
            }
            if !event_has_null {
                failures.push(format!(
                    "export page (event): missing tag=null in {event_line:?}"
                ));
                report.push_str(&format!("  [FAIL] export page (event): {event_line:?}\n"));
            } else {
                report.push_str("  [PASS] export page (event): tag=null\n");
            }
        }
        Err(error) => {
            failures.push(format!("export page failed: {error}"));
            report.push_str(&format!("  [FAIL] export page: {error}\n"));
        }
    }

    // Surface 5: Command binding (`InspectNote` reading unrewritten v1 row's missing optional fields).
    let inspect = ApplicationCommand::new(
        "InspectNote",
        Some(2),
        BTreeMap::from([
            (
                "request_key".into(),
                ApplicationValue::String("inspect-v1-note-1".into()),
            ),
            (
                "org_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
            ),
            ("note_id".into(), ApplicationValue::U64(1)),
        ]),
    )?;
    match stable
        .execute_command(inspect, one_attempt(), &v2_owner)
        .await
    {
        Ok(res) => {
            let ok = res.outcome.as_deref() == Some("Inspected")
                && matches!(
                    res.outcome_value.as_ref(),
                    Some(ApplicationValue::Record(fields))
                        if fields.get("label")
                            == Some(&ApplicationValue::String("v1-visible".to_owned()))
                            && fields.get("tag") == Some(&ApplicationValue::Null)
                            && fields.get("delegate_id") == Some(&ApplicationValue::Null)
                );
            if !ok {
                failures.push(format!(
                    "command binding: expected Inspected with tag=Null, delegate_id=Null, got {res:?}"
                ));
                report.push_str(&format!("  [FAIL] command binding: {res:?}\n"));
            } else {
                report.push_str("  [PASS] command binding: tag=Null, delegate_id=Null\n");
            }
        }
        Err(error) => {
            failures.push(format!("command binding failed: {error:?}"));
            report.push_str(&format!("  [FAIL] command binding: {error:?}\n"));
        }
    }

    // Surface 6: Policy rule directly evaluating `delegate_id == null` (v2 -> v3).
    let v3_bundle = compile_contract_successor(CONTRACT_V3, &v2_bundle)?;
    let migration = compile_migration_source(MIGRATION_V2_TO_V3, &v2_bundle, &v3_bundle)?;
    let plan = riffdb_catalog::ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone())?,
        ValidatedContractBundle::from_compiler_bundle(v3_bundle.clone())?,
        migration,
    )
    .map_err(|finding| test_failure(format!("v2->v3 migration plan: {finding:?}")))?;
    let mig_op = riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
        1_786_000_000_000,
        [0x81; 10],
    )
    .map_err(|e| test_failure(format!("migration op id: {e:?}")))?;
    client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: mig_op.as_bytes().to_vec(),
                candidate_bundle: v3_bundle.canonical_bytes().to_vec(),
                migration_bundle: plan.canonical_migration_bundle().to_vec(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &admin,
        )
        .await?;
    loop {
        let status = client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: mig_op.as_bytes().to_vec(),
                },
                &admin,
            )
            .await?;
        if let Some(v1::get_contract_migration_operation_response::Result::Found(found)) =
            status.result
        {
            match v1::ContractMigrationPhase::try_from(found.phase) {
                Ok(v1::ContractMigrationPhase::Succeeded) => break,
                Ok(
                    v1::ContractMigrationPhase::FailedClosed
                    | v1::ContractMigrationPhase::FailedRolledBack,
                ) => {
                    failures.push(format!("policy rule v3 migration failed: {found:?}"));
                    break;
                }
                _ => {}
            }
        }
        tokio::task::yield_now().await;
    }
    let v3_selector = app_v1::ContractSelector {
        lineage: lineage.clone(),
        version: 3,
        bundle_hash: v3_bundle.bundle_hash().as_bytes().to_vec(),
    };
    let qm_v3: [u8; 32] = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(v3_selector),
                module_name: "optional_queries".into(),
                module_version: 2,
                queries: vec![app_v1::NamedQuerySource {
                    name: "NotesFor".into(),
                    source: QUERY_NOTES_V2.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                ),
            },
            &admin,
        )
        .await?
        .module
        .ok_or_else(|| test_failure("missing v3 query module"))?
        .module_hash
        .try_into()
        .map_err(|_| test_failure("v3 query module hash len"))?;
    let v3_owner =
        issue_protected_caller(&mut client, &admin, &v3_bundle, Some(&qm_v3), OWNER, 0x31).await?;
    let v3_query = NamedQuery::new(
        ApplicationContract::Active,
        "NotesFor".to_owned(),
        Some(qm_v3),
        BTreeMap::from([(
            "org_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORG_BYTES)),
        )]),
        None,
    )?
    .with_options(QueryOptions::new().with_maximum_attempts(one_attempt()))?;
    match stable.execute_named_query(v3_query, &v3_owner).await {
        Ok(result) => {
            let notes = result
                .fields
                .get("notes")
                .map(|field| field.records.as_slice())
                .unwrap_or(&[]);
            if notes.len() != 1
                || notes[0].fields.get("delegate_id") != Some(&ApplicationValue::Null)
            {
                failures.push(format!(
                    "policy rule (`delegate_id == null`): unexpected {notes:?}"
                ));
                report.push_str(&format!("  [FAIL] policy rule: {notes:?}\n"));
            } else {
                report.push_str("  [PASS] policy rule: delegate_id == null admitted v1 row\n");
            }
        }
        Err(error) => {
            failures.push(format!("policy rule query failed: {error:?}"));
            report.push_str(&format!("  [FAIL] policy rule: {error:?}\n"));
        }
    }

    assert_literal_ready(&mut client, &admin, "after OBL-0428-7").await?;
    drop(client);
    drop(stable);
    process.shutdown_cleanly()?;

    eprintln!("{report}");
    if failures.is_empty() {
        Ok(())
    } else {
        Err(test_failure(format!(
            "{report}failures:\n  {}",
            failures.join("\n  ")
        )))
    }
}
