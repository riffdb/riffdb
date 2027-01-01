//! `OBL-0452-1`: Through a real `riffdbd` (`Group` / `Standard` durability),
//! primary-key-prefix ordered `many` queries without any declared secondary
//! index execute directly against `ENTITIES` in forward and reverse order with
//! range predicates, residual filtering, row-policy noninterference,
//! fail-closed post-mutation cursor rejection, and compile-time `RDB-QP003`
//! rejection when ordering or ranging on length-prefixed `string`/`bytes`
//! primary-key components (`ADR-0452`).

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
    NamedQueryResult, QueryOptions, StableApplicationClient,
};

use super::*;

const PK_RANGE_CONTRACT: &str = r#"
contract PrimaryKeyRangeBoundary version 1 {
  entity Todo {
    key (org_id: uuid, seq: u64)
    field title: string<128>
    field done: bool
  }

  entity SecretNote {
    key (org_id: uuid, note_id: u64)
    field owner_id: uuid
    field body: string<128>
  }

  entity SlugItem {
    key (org_id: uuid, slug: string<64>)
    field label: string<64>
  }

  aggregate Todos {
    root Todo
    partition_by org_id
    conflict_key (org_id, seq)
  }

  aggregate SecretNotes {
    root SecretNote
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  aggregate SlugItems {
    root SlugItem
    partition_by org_id
    conflict_key (org_id, slug)
  }

  row policy Ownership on SecretNote {
    allow read when owner_id == principal.id
    allow create when true
  }

  command CreateTodo {
    input idempotency_key: string<128>
    input org_id: uuid
    input seq: u64
    input title: string<128>
    input done: bool
    idempotency_key idempotency_key
    create Todo(org_id, seq) as todo else AlreadyExists { seq: seq }
    set todo.title = title
    set todo.done = done
    return Created { seq: seq }
  }

  command CreateSecretNote {
    input idempotency_key: string<128>
    input org_id: uuid
    input note_id: u64
    input owner_id: uuid
    input body: string<128>
    idempotency_key idempotency_key
    create SecretNote(org_id, note_id) as note else AlreadyExists { note_id: note_id }
    set note.owner_id = owner_id
    set note.body = body
    return Created { note_id: note_id }
  }
}
"#;

const QUERY_TODOS_ASC: &str = r#"
query ListTodosAsc($org_id: Todo.org_id, $after: Cursor?) {
  many todos from Todo
    where org_id == $org_id
    order by seq asc
    take 2 after $after

  return Found {
    todos: todos {
      seq
      title
      done
    }
  }
  outcomes Found
}
"#;

const QUERY_TODOS_DESC: &str = r#"
query ListTodosDesc($org_id: Todo.org_id, $after: Cursor?) {
  many todos from Todo
    where org_id == $org_id
    order by seq desc
    take 2 after $after

  return Found {
    todos: todos {
      seq
      title
      done
    }
  }
  outcomes Found
}
"#;

const QUERY_TODOS_RANGE_FILTERED: &str = r#"
query ListTodosInRange($org_id: Todo.org_id, $min_seq: Todo.seq, $max_seq: Todo.seq) {
  many todos from Todo
    where org_id == $org_id
      && seq >= $min_seq
      && seq <= $max_seq
    order by seq asc
    take 10

  return Found {
    todos: todos {
      seq
      title
      done
    }
  }
  outcomes Found
}
"#;

const QUERY_INVALID_RESIDUAL_FILTER: &str = r#"
query ListTodosUnindexedFilter($org_id: Todo.org_id, $done: Todo.done) {
  many todos from Todo
    where org_id == $org_id
      && done == $done
    order by seq asc
    take 10

  return Found {
    todos: todos {
      seq
      title
    }
  }
  outcomes Found
}
"#;

const QUERY_SECRET_NOTES: &str = r#"
query ListSecretNotes($org_id: SecretNote.org_id) {
  many notes from SecretNote
    where org_id == $org_id
    order by note_id asc
    take 10

  return Found {
    notes: notes {
      note_id
      body
    }
  }
  outcomes Found
}
"#;

const QUERY_INVALID_STRING_PK_ORDER: &str = r#"
query ListSlugItems($org_id: SlugItem.org_id) {
  many items from SlugItem
    where org_id == $org_id
    order by slug asc
    take 10

  return Found {
    items: items {
      slug
      label
    }
  }
  outcomes Found
}
"#;

fn extract_u64_column(result: &NamedQueryResult, list: &str, field: &str) -> Vec<u64> {
    result.fields[list]
        .records
        .iter()
        .map(|row| match row.fields.get(field) {
            Some(ApplicationValue::U64(v)) => *v,
            other => panic!("expected u64 for {field}, got {other:?}"),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_key_prefix_range_scans_order_paginate_filter_and_fence_cursors_without_secondary_index()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, admin) =
        bootstrap_contract_process(&temporary, PK_RANGE_CONTRACT).await?;
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?;
    let mut stable = StableApplicationClient::connect(endpoint.clone()).await?;
    let bundle = riffdb_contract_compiler::compile_contract_source(PK_RANGE_CONTRACT)?;
    let lineage = bundle.lineage().as_str().to_owned();

    // 1. Byte-order soundness at the public gRPC deploy boundary: ordering on a
    // length-prefixed `string` primary-key component MUST fail closed with RDB-QP003.
    let slug_rejected = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "invalid_string_pk_order".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "ListSlugItems".into(),
                    source: QUERY_INVALID_STRING_PK_ORDER.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await;
    assert!(
        matches!(
            slug_rejected,
            Err(ClientError::Application(ref err))
                if err.code() == riffdb_errors::ApplicationErrorCode::QueryInvalid
        ),
        "ordering on length-prefixed string PK must fail with QueryInvalid: {slug_rejected:?}"
    );

    // 1b. Zero hidden scan amplification: an unindexed non-key filter (`done == $done`)
    // MUST still fail closed with QueryInvalid / RDB-QP003 rather than scanning via PK.
    let residual_rejected = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "invalid_unindexed_filter".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "ListTodosUnindexedFilter".into(),
                    source: QUERY_INVALID_RESIDUAL_FILTER.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await;
    assert!(
        matches!(
            residual_rejected,
            Err(ClientError::Application(ref err))
                if err.code() == riffdb_errors::ApplicationErrorCode::QueryInvalid
        ),
        "unindexed non-key filter must fail with QueryInvalid: {residual_rejected:?}"
    );

    // 2. Deploy valid primary-key-prefix ordered queries with ZERO secondary indexes declared.
    let deployed = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "pk_range_boundary".into(),
                module_version: 1,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "ListSecretNotes".into(),
                        source: QUERY_SECRET_NOTES.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "ListTodosAsc".into(),
                        source: QUERY_TODOS_ASC.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "ListTodosDesc".into(),
                        source: QUERY_TODOS_DESC.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "ListTodosInRange".into(),
                        source: QUERY_TODOS_RANGE_FILTERED.into(),
                    },
                ],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await
        .expect("deploy_query_module with primary-key-prefix ordered queries");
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

    let secret_note_entity = bundle
        .schema()
        .entities()
        .iter()
        .find(|e| e.name() == "SecretNote")
        .expect("SecretNote entity");
    let create_secret_cmd = bundle
        .commands()
        .iter()
        .find(|c| c.name() == "CreateSecretNote")
        .expect("CreateSecretNote command");

    // Grant for unprotected Todo reader
    let reader_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(
            ["ListTodosAsc", "ListTodosDesc", "ListTodosInRange"]
                .into_iter()
                .map(|query_name| v1::CapabilityPermission {
                    permission: Some(v1::capability_permission::Permission::ExecuteNamedQuery(
                        v1::NamedQueryPermission {
                            contract_lineage: lineage.clone(),
                            query_module_hash: module_hash.to_vec(),
                            query_name: query_name.to_owned(),
                        },
                    )),
                })
                .chain(std::iter::once(v1::CapabilityPermission {
                    permission: Some(
                        v1::capability_permission::Permission::ApplicationRoleIdentity(vec![
                            0x52;
                            32
                        ]),
                    ),
                }))
                .collect(),
        )?,
        field_visibility: field_visibility.clone(),
        max_scan_rows: 1_000,
        ..Default::default()
    };
    let created_reader = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: "018f0000-0000-7000-8000-000000000452".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(reader_grant),
                rotates_capability_id: None,
            },
            &admin,
        )
        .await?;
    let reader = normal_capability_metadata(created_reader)?;

    // Grants for row-policy protected SecretNote writer + Alice & Bob readers
    let alice_principal = "018f0000-0000-7000-8000-000000000454";
    let bob_principal = "018f0000-0000-7000-8000-000000000455";
    let alice_id = [
        0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04,
        0x54,
    ];
    let bob_id = [
        0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04,
        0x55,
    ];
    let writer_role = vec![0x53; 32];
    let note_writer = {
        let grant = v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: riffdb_client_rust::canonicalize_capability_permissions(vec![
                v1::CapabilityPermission {
                    permission: Some(v1::capability_permission::Permission::InvokeCommand(
                        v1::LineageScopedStableId {
                            contract_lineage: lineage.clone(),
                            stable_id: create_secret_cmd.command_id().get(),
                        },
                    )),
                },
                v1::CapabilityPermission {
                    permission: Some(
                        v1::capability_permission::Permission::ApplicationRoleIdentity(
                            writer_role.clone(),
                        ),
                    ),
                },
            ])?,
            field_visibility: field_visibility.clone(),
            max_scan_rows: 100,
            row_policy: Some(v1::CapabilityRowPolicyGrant {
                application_role_hash: writer_role,
                principal_facts: vec![],
                policies: vec![v1::CapabilityRowPolicyBinding {
                    contract_lineage: lineage.clone(),
                    policy_name: "Ownership".to_owned(),
                    entity_type_id: secret_note_entity.id().get(),
                    operations: vec![v1::CapabilityRowPolicyOperation::Create as i32],
                }],
            }),
            ..Default::default()
        };
        let created = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: "018f0000-0000-7000-8000-000000000453".to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(grant),
                    rotates_capability_id: None,
                },
                &admin,
            )
            .await?;
        normal_capability_metadata(created)?
    };

    let make_note_reader = |principal_id: &str, role_byte: u8| {
        let role_hash = vec![role_byte; 32];
        v1::CreateCapabilityRequest {
            request_id: fresh_request_id_bytes().expect("req id"),
            mode: v1::CapabilityCreateMode::Normal as i32,
            capability_id: generate_capability_id()
                .expect("cap id")
                .as_bytes()
                .to_vec(),
            principal_id: principal_id.to_owned(),
            actor_kind: v1::ActorKind::Service as i32,
            requested_lifetime_seconds: 3600,
            audiences: vec![AUDIENCE.to_owned()],
            grant: Some(v1::CapabilityGrant {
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
                                query_name: "ListSecretNotes".to_owned(),
                            },
                        )),
                    },
                    v1::CapabilityPermission {
                        permission: Some(
                            v1::capability_permission::Permission::ApplicationRoleIdentity(
                                role_hash.clone(),
                            ),
                        ),
                    },
                ])
                .expect("canonicalize"),
                field_visibility: field_visibility.clone(),
                max_scan_rows: 100,
                row_policy: Some(v1::CapabilityRowPolicyGrant {
                    application_role_hash: role_hash,
                    principal_facts: vec![],
                    policies: vec![v1::CapabilityRowPolicyBinding {
                        contract_lineage: lineage.clone(),
                        policy_name: "Ownership".to_owned(),
                        entity_type_id: secret_note_entity.id().get(),
                        operations: vec![v1::CapabilityRowPolicyOperation::Read as i32],
                    }],
                }),
                ..Default::default()
            }),
            rotates_capability_id: None,
        }
    };
    let alice_reader = normal_capability_metadata(
        client
            .create_capability(make_note_reader(alice_principal, 0x54), &admin)
            .await?,
    )?;
    let bob_reader = normal_capability_metadata(
        client
            .create_capability(make_note_reader(bob_principal, 0x55), &admin)
            .await?,
    )?;

    let org_a = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x11; 16]));
    let org_b = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x22; 16]));

    // Seed 5 Todos in org_a (seqs 10, 20, 30, 40, 50) + 1 in org_b (seq 15) out of order.
    let mut last_head = 0_u64;
    for (seq, done) in [
        (30_u64, true),
        (10, false),
        (50, true),
        (20, true),
        (40, false),
    ] {
        let res = stable
            .execute_command(
                ApplicationCommand::new(
                    "CreateTodo",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("todo-a-{seq}")),
                        ),
                        ("org_id".into(), org_a.clone()),
                        ("seq".into(), ApplicationValue::U64(seq)),
                        (
                            "title".into(),
                            ApplicationValue::String(format!("Todo {seq}")),
                        ),
                        ("done".into(), ApplicationValue::Bool(done)),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await?;
        let _ = res.commit_sequence.expect("commit seq");
    }
    let res_b = stable
        .execute_command(
            ApplicationCommand::new(
                "CreateTodo",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("todo-b-15".into()),
                    ),
                    ("org_id".into(), org_b.clone()),
                    ("seq".into(), ApplicationValue::U64(15)),
                    ("title".into(), ApplicationValue::String("Other org".into())),
                    ("done".into(), ApplicationValue::Bool(true)),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let _ = res_b.commit_sequence.expect("commit seq");

    // Seed SecretNotes for Alice (1, 3) and Bob (2, 4) in org_a.
    for (note_id, owner) in [(1_u64, alice_id), (2, bob_id), (3, alice_id), (4, bob_id)] {
        let res = stable
            .execute_command(
                ApplicationCommand::new(
                    "CreateSecretNote",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("note-{note_id}")),
                        ),
                        ("org_id".into(), org_a.clone()),
                        ("note_id".into(), ApplicationValue::U64(note_id)),
                        (
                            "owner_id".into(),
                            ApplicationValue::Uuid(ApplicationUuid::from_bytes(owner)),
                        ),
                        (
                            "body".into(),
                            ApplicationValue::String(format!("Note {note_id}")),
                        ),
                    ]),
                )?,
                one_attempt(),
                &note_writer,
            )
            .await?;
        last_head = res.commit_sequence.expect("commit seq");
    }

    let contract_sel = || ApplicationContract::Exact {
        lineage: lineage.clone(),
        version: 1,
        bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
    };

    // 3. Forward pagination over ENTITIES without secondary index: [10, 20], [30, 40], [50]
    let p1 = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosAsc",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("after".into(), ApplicationValue::Null),
                ]),
                None,
            )?
            .with_options(QueryOptions::new().read_after_commit(last_head))?,
            &reader,
        )
        .await?;
    assert_eq!(extract_u64_column(&p1, "todos", "seq"), vec![10, 20]);
    let c1 = p1.next_cursor.clone().expect("page 1 cursor");

    let p2 = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosAsc",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("after".into(), ApplicationValue::Null),
                ]),
                Some(c1.clone()),
            )?,
            &reader,
        )
        .await?;
    assert_eq!(extract_u64_column(&p2, "todos", "seq"), vec![30, 40]);
    let c2 = p2.next_cursor.clone().expect("page 2 cursor");

    let p3 = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosAsc",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("after".into(), ApplicationValue::Null),
                ]),
                Some(c2),
            )?,
            &reader,
        )
        .await?;
    assert_eq!(extract_u64_column(&p3, "todos", "seq"), vec![50]);
    assert!(p3.next_cursor.is_none(), "final page must have no cursor");

    // 4. Reverse pagination over ENTITIES: [50, 40], [30, 20]
    let r1 = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosDesc",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("after".into(), ApplicationValue::Null),
                ]),
                None,
            )?,
            &reader,
        )
        .await?;
    assert_eq!(extract_u64_column(&r1, "todos", "seq"), vec![50, 40]);
    let rc1 = r1.next_cursor.clone().expect("rev page 1 cursor");

    let r2 = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosDesc",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("after".into(), ApplicationValue::Null),
                ]),
                Some(rc1),
            )?,
            &reader,
        )
        .await?;
    assert_eq!(extract_u64_column(&r2, "todos", "seq"), vec![30, 20]);

    // 5. Range predicates (>= 20 && <= 40) on primary-key suffix: [20, 30, 40]
    let filtered = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosInRange",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("min_seq".into(), ApplicationValue::U64(20)),
                    ("max_seq".into(), ApplicationValue::U64(40)),
                ]),
                None,
            )?,
            &reader,
        )
        .await?;
    assert_eq!(
        extract_u64_column(&filtered, "todos", "seq"),
        vec![20, 30, 40]
    );

    // 6. Row-policy noninterference on PrimaryKeyRange: Alice sees [1, 3], Bob sees [2, 4]
    let alice_notes = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListSecretNotes",
                Some(module_hash),
                BTreeMap::from([("org_id".into(), org_a.clone())]),
                None,
            )?,
            &alice_reader,
        )
        .await?;
    assert_eq!(
        extract_u64_column(&alice_notes, "notes", "note_id"),
        vec![1, 3]
    );

    let bob_notes = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListSecretNotes",
                Some(module_hash),
                BTreeMap::from([("org_id".into(), org_a.clone())]),
                None,
            )?,
            &bob_reader,
        )
        .await?;
    assert_eq!(
        extract_u64_column(&bob_notes, "notes", "note_id"),
        vec![2, 4]
    );

    // 7. Fail-closed post-mutation cursor fencing: mutate a row, then replay `c1`.
    let mutate_res = stable
        .execute_command(
            ApplicationCommand::new(
                "CreateTodo",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("todo-a-25".into()),
                    ),
                    ("org_id".into(), org_a.clone()),
                    ("seq".into(), ApplicationValue::U64(25)),
                    (
                        "title".into(),
                        ApplicationValue::String("Inserted mid-page".into()),
                    ),
                    ("done".into(), ApplicationValue::Bool(false)),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let post_mutate_head = mutate_res.commit_sequence.expect("commit seq");

    let stale_err = stable
        .execute_named_query(
            NamedQuery::new(
                contract_sel(),
                "ListTodosAsc",
                Some(module_hash),
                BTreeMap::from([
                    ("org_id".into(), org_a.clone()),
                    ("after".into(), ApplicationValue::Null),
                ]),
                None,
            )?
            .with_options(
                QueryOptions::new()
                    .after(c1)
                    .read_after_commit(post_mutate_head),
            )?,
            &reader,
        )
        .await
        .expect_err("cursor minted before mutation must fail closed");
    assert!(
        matches!(
            stale_err,
            riffdb_client_rust::ApplicationClientError::Client(ClientError::Application(ref err))
                if err.code() == riffdb_errors::ApplicationErrorCode::CursorInvalid
        ) || matches!(
            stale_err,
            riffdb_client_rust::ApplicationClientError::Client(ClientError::Public(ref err))
                if err.kind() == PublicErrorKind::Validation
        ),
        "expected fail-closed CursorInvalid/Validation error after mutation, got: {stale_err:?}"
    );

    process.shutdown_cleanly()?;
    Ok(())
}
