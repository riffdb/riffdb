//! `OBL-0453-1`: Through a real `riffdbd` (`Group` / `Standard` durability),
//! commands declaring `patch<T>` inputs and `apply_patch(patch, entity.field)`
//! atomically preserve, replace, and clear nullable entity fields under
//! `CallerVersionFence` and idempotency checks (including
//! `IdempotencyPayloadMismatch` across distinct patch states), emit closed MCP
//! JSON Schema unions, and fail closed on malformed patch inputs or invalid
//! type placements (`ADR-0453`).

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
    QueryOptions, StableApplicationClient,
};

use super::*;

const PATCH_TODO_CONTRACT: &str = r#"
contract PatchTodoBoundary version 1 {
  entity Todo {
    key (org_id: uuid, todo_id: uuid)
    field title: string<120>
    field due_date: optional<date>
    field notes: optional<string<500>>
    field revision: u64
  }

  aggregate Todos {
    root Todo
    partition_by org_id
    conflict_key (org_id, todo_id)
  }

  event TodoUpdated {
    partition_by (org_id)
    org_id: uuid
    todo_id: uuid
    revision: u64
  }

  command CreateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input title: string<120>
    input due_date: optional<date>
    input notes: optional<string<500>>
    idempotency_key idempotency_key
    create Todo(org_id, todo_id) as todo else AlreadyExists { todo_id: todo_id }
    set todo.title = title
    set todo.due_date = due_date
    set todo.notes = notes
    set todo.revision = 1
    return Created { todo: todo }
  }

  command UpdateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input todo_id: uuid
    input expected_revision: u64
    input title: optional<string<120>>
    input due_date: patch<date>
    input notes: patch<string<500>>
    idempotency_key idempotency_key
    mutate Todo(org_id, todo_id) as todo else NotFound { todo_id: todo_id }
    require revision_matches: todo.revision == expected_revision else StaleRevision {
      expected_revision: expected_revision,
      actual_revision: todo.revision
    }
    set todo.title = title ?? todo.title
    set todo.due_date = apply_patch(due_date, todo.due_date)
    set todo.notes = apply_patch(notes, todo.notes)
    set todo.revision = todo.revision + 1
    emit TodoUpdated {
      org_id: org_id,
      todo_id: todo_id,
      revision: todo.revision
    }
    return Updated { todo: todo }
  }
}
"#;

const INVALID_ENTITY_PATCH_CONTRACT: &str = r#"
contract InvalidEntityPatch version 1 {
  entity Bad {
    key (org_id: uuid, id: uuid)
    field due_date: patch<date>
  }
  aggregate Bads {
    root Bad
    partition_by org_id
    conflict_key (org_id, id)
  }
}
"#;

const INVALID_NESTED_OPTIONAL_PATCH_CONTRACT: &str = r#"
contract InvalidNestedPatch version 1 {
  entity Todo {
    key (org_id: uuid, id: uuid)
    field due_date: optional<date>
    field revision: u64
  }
  aggregate Todos {
    root Todo
    partition_by org_id
    conflict_key (org_id, id)
  }
  command BadUpdate {
    input idempotency_key: string<128>
    input org_id: uuid
    input id: uuid
    input due_date: patch<optional<date>>
    idempotency_key idempotency_key
    mutate Todo(org_id, id) as todo else NotFound {}
    return Ok {}
  }
}
"#;

const QUERY_GET_TODO: &str = r#"
query GetTodo($org_id: Todo.org_id, $todo_id: Todo.todo_id) {
  one todo from Todo
    where org_id == $org_id && todo_id == $todo_id
    else NotFound

  return Found {
    todo: todo {
      title
      due_date
      notes
      revision
    }
  }
  outcomes Found | NotFound
}
"#;

fn patch_keep() -> ApplicationValue {
    ApplicationValue::Record(BTreeMap::from([(
        "op".to_owned(),
        ApplicationValue::String("keep".to_owned()),
    )]))
}

fn patch_clear() -> ApplicationValue {
    ApplicationValue::Record(BTreeMap::from([(
        "op".to_owned(),
        ApplicationValue::String("clear".to_owned()),
    )]))
}

fn patch_set(value: ApplicationValue) -> ApplicationValue {
    ApplicationValue::Record(BTreeMap::from([
        ("op".to_owned(), ApplicationValue::String("set".to_owned())),
        ("value".to_owned(), value),
    ]))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn patch_command_preserves_replaces_clears_atomically_with_revision_fence_and_idempotency()
-> TestResult<()> {
    // 1. Compile-time type placement guards: patch<T> forbidden on entities and patch<optional<T>> forbidden.
    assert!(
        riffdb_contract_compiler::compile_contract_source(INVALID_ENTITY_PATCH_CONTRACT).is_err(),
        "patch<T> on entity field must fail compilation"
    );
    assert!(
        riffdb_contract_compiler::compile_contract_source(INVALID_NESTED_OPTIONAL_PATCH_CONTRACT)
            .is_err(),
        "patch<optional<T>> must fail compilation"
    );

    // 2. Compile valid patch contract and verify V28 least-sufficient version + MCP JSON Schema union.
    let bundle = riffdb_contract_compiler::compile_contract_source(PATCH_TODO_CONTRACT)?;
    assert_eq!(bundle.format_version(), 28);
    let update_cmd = bundle
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "UpdateTodo")
        .expect("UpdateTodo command");
    let input_schema = bundle
        .schema_artifacts()
        .iter()
        .find(|artifact| {
            artifact.key()
                == riffdb_contract_ir::SchemaArtifactKey::CommandInput(update_cmd.command_id())
        })
        .expect("UpdateTodo command input JSON schema");
    let schema_json = input_schema.canonical_json();
    assert!(
        schema_json.contains("\"x-riffdb-patch\":true")
            && schema_json.contains("\"const\":\"keep\"")
            && schema_json.contains("\"const\":\"clear\"")
            && schema_json.contains("\"const\":\"set\""),
        "expected closed patch JSON Schema oneOf in UpdateTodo input schema, got: {schema_json}"
    );

    // 3. Deploy and exercise live `riffdbd` (`Group` / `Standard` durability).
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, admin) =
        bootstrap_contract_process(&temporary, PATCH_TODO_CONTRACT).await?;
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?;
    let mut stable = StableApplicationClient::connect(endpoint.clone()).await?;
    let lineage = bundle.lineage().as_str().to_owned();

    let deployed = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "patch_boundary".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "GetTodo".into(),
                    source: QUERY_GET_TODO.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await
        .expect("deploy GetTodo query module");
    assert_eq!(
        deployed.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32
    );
    let module_hash: [u8; 32] = deployed
        .module
        .expect("activated query module")
        .module_hash
        .try_into()
        .expect("32-byte module hash");

    let field_visibility = bundle
        .schema()
        .entities()
        .iter()
        .map(|entity| {
            let mut field_ids: Vec<u32> = entity
                .record()
                .fields()
                .iter()
                .map(|field| field.id().get())
                .collect();
            field_ids.sort_unstable();
            v1::EntityFieldVisibility {
                contract_lineage: lineage.clone(),
                entity_type_id: entity.id().get(),
                field_ids,
                secret_field_ids: Vec::new(),
            }
        })
        .collect::<Vec<_>>();

    let reader_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(vec![
            v1::CapabilityPermission {
                permission: Some(v1::capability_permission::Permission::ExecuteNamedQuery(
                    v1::NamedQueryPermission {
                        contract_lineage: lineage.clone(),
                        query_module_hash: module_hash.to_vec(),
                        query_name: "GetTodo".to_owned(),
                    },
                )),
            },
            v1::CapabilityPermission {
                permission: Some(
                    v1::capability_permission::Permission::ApplicationRoleIdentity(vec![0x56; 32]),
                ),
            },
        ])?,
        field_visibility,
        max_scan_rows: 100,
        ..Default::default()
    };
    let reader = normal_capability_metadata(
        client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: "018f0000-0000-7000-8000-000000000456".to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(reader_grant),
                    rotates_capability_id: None,
                },
                &admin,
            )
            .await?,
    )?;

    let org_id = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x31; 16]));
    let todo_id = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x41; 16]));

    // Seed Todo with due_date = day 20892 (2027-03-15), notes = "initial notes", revision = 1.
    let created = stable
        .execute_command(
            ApplicationCommand::new(
                "CreateTodo",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("create-1".into()),
                    ),
                    ("org_id".into(), org_id.clone()),
                    ("todo_id".into(), todo_id.clone()),
                    ("title".into(), ApplicationValue::String("Original".into())),
                    ("due_date".into(), ApplicationValue::Date(20_892)),
                    (
                        "notes".into(),
                        ApplicationValue::String("initial notes".into()),
                    ),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    assert_eq!(created.outcome.as_deref(), Some("Created"));

    // 4. Atomic update 1: replace title, CLEAR due_date, KEEP notes under revision fence 1.
    let upd1_cmd = ApplicationCommand::new(
        "UpdateTodo",
        Some(1),
        BTreeMap::from([
            (
                "idempotency_key".into(),
                ApplicationValue::String("upd-1".into()),
            ),
            ("org_id".into(), org_id.clone()),
            ("todo_id".into(), todo_id.clone()),
            ("expected_revision".into(), ApplicationValue::U64(1)),
            ("title".into(), ApplicationValue::String("Updated".into())),
            ("due_date".into(), patch_clear()),
            ("notes".into(), patch_keep()),
        ]),
    )?;
    let upd1 = stable
        .execute_command(upd1_cmd.clone(), one_attempt(), &admin)
        .await?;
    assert_eq!(upd1.outcome.as_deref(), Some("Updated"));
    let head1 = upd1.commit_sequence.expect("commit seq 1");

    // Verify stored state after update 1
    let read1 = stable
        .execute_named_query(
            NamedQuery::new(
                ApplicationContract::Exact {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
                },
                "GetTodo",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_id.clone()),
                    ("todo_id".into(), todo_id.clone()),
                ]),
                None,
            )?
            .with_options(QueryOptions::new().read_after_commit(head1))?,
            &reader,
        )
        .await?;
    let row1 = &read1.fields["todo"].records[0].fields;
    assert_eq!(
        row1.get("title"),
        Some(&ApplicationValue::String("Updated".into()))
    );
    assert_eq!(row1.get("due_date"), Some(&ApplicationValue::Null));
    assert_eq!(
        row1.get("notes"),
        Some(&ApplicationValue::String("initial notes".into()))
    );
    assert_eq!(row1.get("revision"), Some(&ApplicationValue::U64(2)));

    // 5. Idempotency replay with identical patch payload succeeds and returns same commit sequence.
    let replayed = stable
        .execute_command(upd1_cmd, one_attempt(), &admin)
        .await?;
    assert_eq!(replayed.outcome.as_deref(), Some("Updated"));
    assert_eq!(replayed.commit_sequence, Some(head1));

    // 6. Idempotency mismatch: same key `"upd-1"` with changed patch variant (keep vs clear) MUST fail closed!
    let mismatch = stable
        .execute_command(
            ApplicationCommand::new(
                "UpdateTodo",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("upd-1".into()),
                    ),
                    ("org_id".into(), org_id.clone()),
                    ("todo_id".into(), todo_id.clone()),
                    ("expected_revision".into(), ApplicationValue::U64(1)),
                    ("title".into(), ApplicationValue::String("Updated".into())),
                    ("due_date".into(), patch_keep()),
                    ("notes".into(), patch_keep()),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await
        .expect_err("reusing idempotency key with different patch variant must fail");
    assert!(
        matches!(
            mismatch,
            riffdb_client_rust::ApplicationClientError::Client(ClientError::Application(ref err))
                if err.code() == riffdb_client_rust::ApplicationErrorCode::IdempotencyKeyReuse
        ),
        "expected IdempotencyKeyReuse error, got: {mismatch:?}"
    );

    // 7. Atomic update 2: KEEP title (null), SET due_date = 20909, CLEAR notes under revision 2.
    let upd2 = stable
        .execute_command(
            ApplicationCommand::new(
                "UpdateTodo",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("upd-2".into()),
                    ),
                    ("org_id".into(), org_id.clone()),
                    ("todo_id".into(), todo_id.clone()),
                    ("expected_revision".into(), ApplicationValue::U64(2)),
                    ("title".into(), ApplicationValue::Null),
                    ("due_date".into(), patch_set(ApplicationValue::Date(20_909))),
                    ("notes".into(), patch_clear()),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    assert_eq!(upd2.outcome.as_deref(), Some("Updated"));
    let head2 = upd2.commit_sequence.expect("commit seq 2");

    let read2 = stable
        .execute_named_query(
            NamedQuery::new(
                ApplicationContract::Exact {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
                },
                "GetTodo",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_id.clone()),
                    ("todo_id".into(), todo_id.clone()),
                ]),
                None,
            )?
            .with_options(QueryOptions::new().read_after_commit(head2))?,
            &reader,
        )
        .await?;
    let row2 = &read2.fields["todo"].records[0].fields;
    assert_eq!(
        row2.get("title"),
        Some(&ApplicationValue::String("Updated".into()))
    );
    assert_eq!(row2.get("due_date"), Some(&ApplicationValue::Date(20_909)));
    assert_eq!(row2.get("notes"), Some(&ApplicationValue::Null));
    assert_eq!(row2.get("revision"), Some(&ApplicationValue::U64(3)));

    // 8. Stale revision fence still fires when expected_revision != todo.revision.
    let stale = stable
        .execute_command(
            ApplicationCommand::new(
                "UpdateTodo",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("upd-stale".into()),
                    ),
                    ("org_id".into(), org_id.clone()),
                    ("todo_id".into(), todo_id.clone()),
                    ("expected_revision".into(), ApplicationValue::U64(2)),
                    ("title".into(), ApplicationValue::Null),
                    ("due_date".into(), patch_keep()),
                    ("notes".into(), patch_keep()),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    assert_eq!(stale.outcome.as_deref(), Some("StaleRevision"));

    // 9. Fail-closed malformed patch payloads (unknown op, value on keep/clear, missing/null value on set).
    let malformed_cases: Vec<(&str, ApplicationValue)> = vec![
        (
            "bad-op",
            ApplicationValue::Record(BTreeMap::from([(
                "op".to_owned(),
                ApplicationValue::String("unset".to_owned()),
            )])),
        ),
        (
            "keep-with-value",
            ApplicationValue::Record(BTreeMap::from([
                ("op".to_owned(), ApplicationValue::String("keep".to_owned())),
                ("value".to_owned(), ApplicationValue::Date(20_909)),
            ])),
        ),
        (
            "clear-with-value",
            ApplicationValue::Record(BTreeMap::from([
                (
                    "op".to_owned(),
                    ApplicationValue::String("clear".to_owned()),
                ),
                ("value".to_owned(), ApplicationValue::Date(20_909)),
            ])),
        ),
        (
            "set-missing-value",
            ApplicationValue::Record(BTreeMap::from([(
                "op".to_owned(),
                ApplicationValue::String("set".to_owned()),
            )])),
        ),
        (
            "set-null-value",
            ApplicationValue::Record(BTreeMap::from([
                ("op".to_owned(), ApplicationValue::String("set".to_owned())),
                ("value".to_owned(), ApplicationValue::Null),
            ])),
        ),
    ];
    for (case_key, bad_patch) in malformed_cases {
        let err = stable
            .execute_command(
                ApplicationCommand::new(
                    "UpdateTodo",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("malformed-{case_key}")),
                        ),
                        ("org_id".into(), org_id.clone()),
                        ("todo_id".into(), todo_id.clone()),
                        ("expected_revision".into(), ApplicationValue::U64(3)),
                        ("title".into(), ApplicationValue::Null),
                        ("due_date".into(), bad_patch),
                        ("notes".into(), patch_keep()),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await
            .expect_err(&format!("malformed patch `{case_key}` must fail closed"));
        assert!(
            matches!(
                err,
                riffdb_client_rust::ApplicationClientError::Client(ClientError::Application(ref e))
                    if e.code() == riffdb_client_rust::ApplicationErrorCode::InputInvalid
            ),
            "malformed patch `{case_key}` must return InputInvalid error, got: {err:?}"
        );
    }

    process.shutdown_cleanly()?;
    Ok(())
}
