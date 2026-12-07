//! A capability that passes operation authorization but whose row-policy
//! grant has no read binding for a protected entity an event read needs is
//! refused by policy on every event read path, never answered as an internal
//! defect: plain and contextual pulls, acknowledgement and negative
//! acknowledgement, contextual hydration, contextual reaction, and replay, and
//! on a principal-filtered application export. A protected replay with every
//! read binding releases the visible events and leaves the database ready.

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationCommandResult, ApplicationEventConsumer,
    ApplicationReactiveOperation, ApplicationUuid, ApplicationValue, EventConsumerOptions,
    StableApplicationClient,
};
use riffdb_contract_compiler::compile_contract_successor;
use riffdb_types::ApplicationExportOperationId;
use v1::capability_permission::Permission;

use super::*;

const SOURCE: &str = r#"
contract UnboundEventReads version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
    index by_org (org_id, doc_id)
  }
  entity Note {
    key (org_id: uuid, note_id: uuid)
    field owner_id: uuid
    index by_org (org_id, note_id)
  }
  event Added {
    partition_by (org_id)
    policy_anchor current Document(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: uuid
    amount: i64
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }
  row policy Ownership on Document {
    allow read when owner_id == principal.id
    allow create when true
  }
  row policy NoteOwnership on Note {
    allow read when owner_id == principal.id
  }
  command CreateDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else Exists {}
    set stored.owner_id = owner_id
    emit Added { org_id: org_id, doc_id: doc_id, amount: 7 }
    return Created {}
  }
}
"#;

const NOTES_QUERY: &str = r#"
query NotesFor($org_id: Note.org_id) {
  many notes from Note where org_id == $org_id order by note_id asc take 8
  return Found { notes: notes { note_id owner_id } }
  outcomes Found
}
"#;

const DOCUMENTS_QUERY: &str = r#"
query DocumentsFor($org_id: Document.org_id) {
  many documents from Document where org_id == $org_id order by doc_id asc take 8
  return Found { documents: documents { doc_id owner_id } }
  outcomes Found
}
"#;

const REACTIVE: &str = r#"
reactive UnboundEventActivity version 1 {
  stream DocumentAdded($org_id: Document.org_id) {
    partition (org_id = $org_id);
    event Added select (org_id, doc_id, amount);
  }
  subscription TriageDocument($org_id: Document.org_id) {
    stream DocumentAdded(org_id = $org_id);
    hydrate notes query NotesFor(org_id = $org_id);
    reaction redo command CreateDocument;
    limits { batch 1; in_flight 4; lease_seconds 60; }
  }
  watch DocumentsWatch($org_id: Document.org_id) query DocumentsFor updates reset;
}
"#;

const ORGANIZATION: [u8; 16] = [0x41; 16];
const OWNER: &str = "018f0000-0000-7000-8000-000000000301";
const OTHER: &str = "018f0000-0000-7000-8000-000000000302";

/// The row-policy bindings one capability holds, by policy name.
#[derive(Clone, Copy)]
enum Bindings {
    /// Read on both protected entities.
    Full,
    /// Read on the event's anchor entity, none on the hydrated entity.
    AnchorOnly,
    /// Create only on the anchor entity, none on the hydrated entity.
    WithoutRead,
    /// Read on both entities, but the anchor binding names a policy the
    /// contract does not declare: a stale or inconsistent authority.
    UnknownPolicy,
}

struct Fixture {
    lineage: String,
    command_id: u32,
    document: u32,
    note: u32,
    document_fields: Vec<u32>,
    note_fields: Vec<u32>,
    module_hash: Vec<u8>,
}

fn sorted_fields(entity: &riffdb_contract_ir::EntitySchema) -> Vec<u32> {
    let mut fields: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    fields.sort_unstable();
    fields
}

async fn capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    fixture: &Fixture,
    role: u8,
    bindings: Bindings,
) -> TestResult<CallMetadata> {
    create_capability(client, admin, grant(fixture, role, bindings)?).await
}

fn grant(fixture: &Fixture, role: u8, bindings: Bindings) -> TestResult<v1::CapabilityGrant> {
    let role = vec![role; 32];
    let reactive = |name: &str| v1::ReactiveOperationPermission {
        contract_lineage: fixture.lineage.clone(),
        reactive_module_hash: fixture.module_hash.clone(),
        operation_name: name.to_owned(),
    };
    let binding = |policy: &str, entity: u32, operations: &[v1::CapabilityRowPolicyOperation]| {
        v1::CapabilityRowPolicyBinding {
            contract_lineage: fixture.lineage.clone(),
            policy_name: policy.to_owned(),
            entity_type_id: entity,
            operations: operations
                .iter()
                .map(|operation| *operation as i32)
                .collect(),
        }
    };
    use v1::CapabilityRowPolicyOperation::{Create, Read};
    let policies = match bindings {
        Bindings::Full => vec![
            binding("Ownership", fixture.document, &[Read, Create]),
            binding("NoteOwnership", fixture.note, &[Read]),
        ],
        Bindings::AnchorOnly => vec![binding("Ownership", fixture.document, &[Read, Create])],
        Bindings::WithoutRead => vec![binding("Ownership", fixture.document, &[Create])],
        Bindings::UnknownPolicy => vec![
            binding("Undeclared", fixture.document, &[Read]),
            binding("NoteOwnership", fixture.note, &[Read]),
        ],
    };
    let mut field_visibility = vec![
        v1::EntityFieldVisibility {
            contract_lineage: fixture.lineage.clone(),
            entity_type_id: fixture.document,
            field_ids: fixture.document_fields.clone(),
            secret_field_ids: vec![],
        },
        v1::EntityFieldVisibility {
            contract_lineage: fixture.lineage.clone(),
            entity_type_id: fixture.note,
            field_ids: fixture.note_fields.clone(),
            secret_field_ids: vec![],
        },
    ];
    field_visibility.sort_by_key(|entry| entry.entity_type_id);
    let mut policies = policies;
    policies.sort_by_key(|binding| binding.entity_type_id);
    let grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(
            [
                Permission::InvokeCommand(v1::LineageScopedStableId {
                    contract_lineage: fixture.lineage.clone(),
                    stable_id: fixture.command_id,
                }),
                Permission::ReadCommit(v1::Unit {}),
                Permission::ApplicationRoleIdentity(role.clone()),
                Permission::ConsumeEventStream(reactive("DocumentAdded")),
                Permission::ConsumeContextualSubscription(reactive("TriageDocument")),
                Permission::WatchNamedQuery(reactive("DocumentsWatch")),
            ]
            .into_iter()
            .map(|permission| v1::CapabilityPermission {
                permission: Some(permission),
            })
            .collect(),
        )?,
        field_visibility,
        max_scan_rows: 100,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: role,
            principal_facts: vec![],
            policies,
        }),
        ..Default::default()
    };
    Ok(grant)
}

async fn create_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    grant: v1::CapabilityGrant,
) -> TestResult<CallMetadata> {
    let token = create_capability_token(client, admin, grant).await?;
    Ok(CallMetadata::authenticated(BearerCredential::new(&token)?))
}

/// Issues an ordinary capability and returns its bearer token.
async fn create_capability_token(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    grant: v1::CapabilityGrant,
) -> TestResult<String> {
    Ok(issue_capability(client, admin, grant).await?.1)
}

/// Issues an ordinary capability and returns its identity and bearer token.
async fn issue_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    grant: v1::CapabilityGrant,
) -> TestResult<(Vec<u8>, String)> {
    let capability_id = generate_capability_id()?.as_bytes().to_vec();
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id.clone(),
                principal_id: OWNER.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(grant),
                rotates_capability_id: None,
            },
            admin,
        )
        .await?;
    let Some(v1::create_capability_response::Result::Normal(result)) = response.result else {
        return Err(test_failure("expected an ordinary capability result"));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(test_failure("expected an issued capability"));
    };
    Ok((capability_id, created.token))
}

fn create_document(request_key: &str, document: u8) -> TestResult<ApplicationCommand> {
    create_owned_document(request_key, document, OWNER)
}

fn create_owned_document(
    request_key: &str,
    document: u8,
    owner: &str,
) -> TestResult<ApplicationCommand> {
    Ok(ApplicationCommand::new(
        "CreateDocument",
        Some(1),
        BTreeMap::from([
            (
                "request_key".into(),
                ApplicationValue::String(request_key.into()),
            ),
            (
                "org_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORGANIZATION)),
            ),
            (
                "doc_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([document; 16])),
            ),
            (
                "owner_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_text(owner)?),
            ),
        ]),
    )?)
}

fn consumer(
    fixture: &Fixture,
    operation: &str,
    name: &str,
) -> TestResult<ApplicationEventConsumer> {
    let module_hash: [u8; 32] = fixture
        .module_hash
        .clone()
        .try_into()
        .map_err(|_| test_failure("module hash width"))?;
    Ok(ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            module_hash,
            operation,
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORGANIZATION)),
            )]),
        )?,
        name,
    )?)
}

fn options() -> EventConsumerOptions {
    EventConsumerOptions {
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 0,
    }
}

/// The refusal class of a failed call: the public error kind or the
/// application error code, whichever the daemon answered with.
fn refusal(error: &ClientError) -> String {
    match error {
        ClientError::Public(public) => format!("{:?}", public.kind()),
        ClientError::Application(application) => format!("{:?}", application.code()),
        other => format!("{other:?}"),
    }
}

fn code<T>(result: &Result<T, ApplicationClientError>) -> Option<String> {
    match result {
        Ok(_) => None,
        Err(ApplicationClientError::Client(error)) => Some(refusal(error)),
        Err(other) => Some(format!("{other:?}")),
    }
}

fn denied() -> Option<String> {
    Some("AuthorizationDenied".to_owned())
}

fn replay_request() -> TestResult<v1::ReplayEventsRequest> {
    Ok(v1::ReplayEventsRequest {
        request_id: fresh_request_id_bytes()?,
        selection: Some(v1::EventSelection {
            event_name: "Added".to_owned(),
            partition: vec![v1::EventPartitionComponent {
                name: "org_id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(ORGANIZATION.to_vec())),
                }),
            }],
            selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
        }),
        after_event_id: None,
        page: Some(v1::PageRequest {
            limit: Some(10),
            cursor: None,
        }),
        observed_history_incarnation: 0,
    })
}

fn replay_refusal(result: Result<v1::ReplayEventsResponse, ClientError>) -> Option<String> {
    result.err().as_ref().map(refusal)
}

/// A daemon serving the contract, the hydration query module, and the
/// reactive module, with the identities the capabilities need.
struct Deployed {
    process: ServerProcess,
    address: SocketAddr,
    client: RiffDbClient,
    admin: CallMetadata,
    fixture: Fixture,
}

/// Deploys the hydration query module and the reactive module against the
/// exact contract `bundle` at `version`, and returns the identities the
/// capabilities need.
async fn deploy_modules(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    bundle: &riffdb_contract_ir::ContractBundle,
    version: u64,
) -> TestResult<Fixture> {
    let lineage = bundle.lineage().as_str().to_owned();
    let entity = |name: &str| {
        bundle
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == name)
            .expect("declared entity")
    };
    let contract = app_v1::ContractSelector {
        lineage: lineage.clone(),
        version,
        bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
    };
    let queries = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(contract.clone()),
                module_name: "notes".into(),
                module_version: version,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "DocumentsFor".into(),
                        source: DOCUMENTS_QUERY.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "NotesFor".into(),
                        source: NOTES_QUERY.into(),
                    },
                ],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                ),
            },
            admin,
        )
        .await?
        .module
        .ok_or_else(|| test_failure("query module descriptor"))?
        .module_hash;
    let module_hash = client
        .deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(contract),
                source: REACTIVE.to_owned(),
                query_module_hashes: vec![queries],
            },
            admin,
        )
        .await?
        .module
        .ok_or_else(|| test_failure("reactive module descriptor"))?
        .module_hash;
    Ok(Fixture {
        lineage,
        command_id: bundle
            .commands()
            .iter()
            .find(|command| command.name() == "CreateDocument")
            .expect("CreateDocument command")
            .command_id()
            .get(),
        document: entity("Document").id().get(),
        note: entity("Note").id().get(),
        document_fields: sorted_fields(entity("Document")),
        note_fields: sorted_fields(entity("Note")),
        module_hash,
    })
}

async fn deploy(temporary: &TemporaryDirectory) -> TestResult<Deployed> {
    let (process, address, mut client, admin) =
        bootstrap_contract_process(temporary, SOURCE).await?;
    let bundle = compile_contract_source(SOURCE)?;
    let fixture = deploy_modules(&mut client, &admin, &bundle, 1).await?;
    Ok(Deployed {
        process,
        address,
        client,
        admin,
        fixture,
    })
}

// req: RAP-005, RAP-007, RAP-013, EVT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_read_without_a_read_binding_is_refused_by_policy_not_an_internal_defect()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    // Every capability is the same principal, so they share its durable
    // consumers and leases; only their row-policy bindings differ.
    let full = capability(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let anchor_only = capability(&mut client, &admin, &fixture, 0x52, Bindings::AnchorOnly).await?;
    let without_read =
        capability(&mut client, &admin, &fixture, 0x53, Bindings::WithoutRead).await?;

    // Every refusal is collected so one run shows the answer on each path.
    let mut answers: Vec<(&str, Option<String>)> = Vec::new();
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let written = stable
        .execute_command(create_document("owner-doc", 0x01)?, one_attempt(), &full)
        .await
        .map_err(|error| test_failure(format!("owner write: {error:?}")))?;
    assert_eq!(written.outcome.as_deref(), Some("Created"));

    // Plain stream: the pull, then acknowledgement and negative
    // acknowledgement of a lease the full capability holds.
    let stream = consumer(&fixture, "DocumentAdded", "stream-worker")?;
    answers.push((
        "a stream pull without a read binding for the event's anchor entity",
        code(
            &stable
                .consume_event_stream(&stream, options(), &without_read)
                .await,
        ),
    ));
    let leased = stable
        .consume_event_stream(&stream, options(), &full)
        .await
        .map_err(|error| test_failure(format!("full stream pull: {error:?}")))?;
    let [delivery] = leased.events.as_slice() else {
        return Err(test_failure(format!("one leased event: {leased:?}")));
    };
    answers.push((
        "a stream negative acknowledgement without a read binding",
        code(
            &stable
                .negative_acknowledge_event(&stream, delivery, 0, &without_read)
                .await,
        ),
    ));
    answers.push((
        "a stream acknowledgement without a read binding",
        code(
            &stable
                .acknowledge_event(&stream, delivery, &without_read)
                .await,
        ),
    ));
    let unused_stream = consumer(&fixture, "DocumentAdded", "unused-worker")?;
    answers.push((
        "a stream acknowledgement without a read binding for an unused consumer",
        code(
            &stable
                .acknowledge_event(&unused_stream, delivery, &without_read)
                .await,
        ),
    ));

    // Contextual subscription: the pull, hydration of an entity the
    // capability has no read binding for, the reaction, and acknowledgement.
    let pulled = consumer(&fixture, "TriageDocument", "pull-worker")?;
    answers.push((
        "a contextual pull without a read binding for the event's anchor entity",
        code(
            &stable
                .consume_contextual_subscription(&pulled, 0, &without_read)
                .await,
        ),
    ));
    let hydrated = consumer(&fixture, "TriageDocument", "hydration-worker")?;
    answers.push((
        "a contextual hydration without a read binding for the hydrated entity",
        code(
            &stable
                .consume_contextual_subscription(&hydrated, 0, &anchor_only)
                .await,
        ),
    ));
    let reacting = consumer(&fixture, "TriageDocument", "reaction-worker")?;
    let batch = stable
        .consume_contextual_subscription(&reacting, 0, &full)
        .await
        .map_err(|error| test_failure(format!("full contextual pull: {error:?}")))?;
    let [item] = batch.items.as_slice() else {
        return Err(test_failure(format!("one contextual item: {batch:?}")));
    };
    let reaction = item
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "redo")
        .ok_or_else(|| test_failure(format!("an available reaction: {item:?}")))?;
    answers.push((
        "a contextual reaction without a read binding for the event's anchor entity",
        code(
            &stable
                .execute_contextual_reaction(
                    &reacting,
                    reaction,
                    create_document("reaction", 0x02)?,
                    &without_read,
                )
                .await,
        ),
    ));
    answers.push((
        "a contextual acknowledgement without a read binding",
        code(
            &stable
                .acknowledge_contextual_item(&reacting, item, &without_read)
                .await,
        ),
    ));

    // Replay: the policy context is resolved before storage is read, so the
    // refusal does not depend on the protected replay storage path.
    answers.push((
        "a replay without a read binding for the event's anchor entity",
        replay_refusal(client.replay_events(replay_request()?, &without_read).await),
    ));

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    let wrong = answers
        .iter()
        .filter(|(_, answer)| *answer != denied())
        .collect::<Vec<_>>();
    assert!(
        wrong.is_empty(),
        "each event read without a read binding is refused by policy: {wrong:#?}"
    );
    Ok(())
}

/// A capability that may read health and nothing else.
async fn health_reader(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> TestResult<CallMetadata> {
    normal_capability_metadata(
        client
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: "health-reader".to_owned(),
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
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(Permission::ReadHealth(v1::Unit {})),
                        }],
                        max_scan_rows: 1,
                        ..Default::default()
                    }),
                },
                admin,
            )
            .await?,
    )
}

async fn health_status(client: &mut RiffDbClient, admin: &CallMetadata) -> TestResult<i32> {
    let response = client
        .health(
            v1::HealthRequest {
                request_id: Some(fresh_request_id_bytes()?),
            },
            admin,
        )
        .await?;
    match response.result {
        Some(v1::health_response::Result::Authenticated(report)) => Ok(report.status),
        other => Err(test_failure(format!("authenticated health: {other:?}"))),
    }
}

/// ADR-0116 and the domain-events handbook: a protected replay examines its
/// partition's retained routes up to the fixed 1,024-candidate work ceiling,
/// in storage scan pages within the generic 500-entry page bound (ADR-0004),
/// and releases only the events whose current anchor row the principal may
/// read. A replay is a read: it never marks the database not ready.
// req: EVT-003, RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protected_replay_releases_visible_events_and_keeps_the_database_ready() -> TestResult<()>
{
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    let full = capability(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    for (request_key, document, owner) in [
        ("visible-one", 0x01, OWNER),
        ("hidden", 0x02, OTHER),
        ("visible-two", 0x03, OWNER),
    ] {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, owner)?,
                one_attempt(),
                &full,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }
    let health = health_reader(&mut client, &admin).await?;
    // The daemon serves; its status may be degraded by unrelated optional
    // components, but it is never not-ready, and a replay must not change it.
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    let replayed = client.replay_events(replay_request()?, &full).await;
    let documents = replayed.as_ref().map(|response| {
        response.page.as_ref().map_or_else(Vec::new, |page| {
            page.items
                .iter()
                .map(|item| format!("{:?}", item.fields))
                .collect::<Vec<_>>()
        })
    });
    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        after,
        Ok(before),
        "a protected replay must leave the database ready: {replayed:?}"
    );
    let documents =
        documents.map_err(|error| test_failure(format!("protected replay: {error:?}")))?;
    assert_eq!(
        documents.len(),
        2,
        "the replay releases the two visible events and withholds the hidden one: {replayed:?}"
    );
    let carries = |document: u8| format!("{:?}", [document; 16]);
    assert!(
        documents[0].contains(&carries(0x01)) && documents[1].contains(&carries(0x03)),
        "the visible events are released in order: {documents:#?}"
    );
    assert!(
        documents
            .iter()
            .all(|fields| !fields.contains(&carries(0x02))),
        "the hidden event is withheld: {documents:#?}"
    );
    let page = replayed
        .map_err(|error| test_failure(format!("protected replay: {error:?}")))?
        .page
        .ok_or_else(|| test_failure("a replay answers a page"))?;
    assert!(
        page.next_cursor.is_empty(),
        "a page that reached the end of the stream carries no cursor: {page:?}"
    );

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// A capability that may export the application filtered to its principal.
async fn exporter(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    fixture: &Fixture,
    role: u8,
    bindings: Bindings,
) -> TestResult<CallMetadata> {
    let mut grant = grant(fixture, role, bindings)?;
    grant.export = Some(v1::CapabilityExportGrant {
        applications: vec![v1::CapabilityApplicationExportGrant {
            contract_lineage: fixture.lineage.clone(),
            scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
            entities: true,
            events: false,
            provenance: false,
            public_audit: false,
        }],
    });
    create_capability(client, admin, grant).await
}

/// The first page of a principal-filtered entity export, or its refusal.
async fn first_export_page(
    client: &mut RiffDbClient,
    fixture: &Fixture,
    operation: u8,
    metadata: &CallMetadata,
) -> Result<v1::GetApplicationExportPageResponse, String> {
    let operation =
        ApplicationExportOperationId::from_unix_milliseconds_and_random(1, [operation; 10])
            .map_err(|error| format!("operation identity: {error:?}"))?;
    let start = client
        .start_application_export(
            v1::StartApplicationExportRequest {
                request_id: fresh_request_id_bytes().map_err(|error| error.to_string())?,
                operation_id: operation.as_bytes().to_vec(),
                selection: Some(v1::ApplicationExportSelection {
                    contract_lineage: fixture.lineage.clone(),
                    scope: v1::CapabilityApplicationExportScope::PrincipalFiltered as i32,
                    entities: true,
                    events: false,
                    provenance: false,
                    public_audit: false,
                }),
                lease_seconds: 600,
                canonical_portability_manifest_json: Vec::new(),
            },
            metadata,
        )
        .await
        .map_err(|error| format!("start: {}", refusal(&error)))?;
    client
        .get_application_export_page(
            v1::GetApplicationExportPageRequest {
                request_id: fresh_request_id_bytes().map_err(|error| error.to_string())?,
                operation_id: operation.as_bytes().to_vec(),
                cursor: start.cursor,
                max_rows: 16,
            },
            metadata,
        )
        .await
        .map_err(|error| format!("page: {}", refusal(&error)))
}

/// A principal-filtered export applies the capability's row policies, so a
/// capability with no read binding for a protected entity is refused by
/// policy, as every other read path is (AUTHORING.md). The refusal is an
/// authorization answer: it is not an integrity failure and leaves the
/// database ready.
// req: RAP-005, RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_principal_filtered_export_without_a_read_binding_is_refused_by_policy() -> TestResult<()>
{
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    let full = exporter(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let without_read = exporter(&mut client, &admin, &fixture, 0x53, Bindings::WithoutRead).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    for (request_key, document, owner) in [("visible", 0x01, OWNER), ("hidden", 0x02, OTHER)] {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, owner)?,
                one_attempt(),
                &full,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }
    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    let refused = first_export_page(&mut client, &fixture, 0x61, &without_read).await;
    let after_refusal = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        after_refusal,
        Ok(before),
        "a refused export must leave the database ready: {refused:?}"
    );
    assert_eq!(
        refused.as_ref().err().map(String::as_str),
        Some("page: AuthorizationDenied"),
        "an export without a read binding is refused by policy: {refused:?}"
    );

    // The same export by a capability with every read binding releases the
    // principal's own row and withholds the other principal's.
    let released = first_export_page(&mut client, &fixture, 0x62, &full)
        .await
        .map_err(|error| test_failure(format!("full export: {error}")))?;
    let lines = released
        .page
        .map(|page| page.canonical_json_lines)
        .unwrap_or_default();
    let text = String::from_utf8_lossy(&lines.concat()).into_owned();
    assert!(
        text.contains(OWNER) && !text.contains(OTHER),
        "the export releases only the principal's own row: {text}"
    );

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// A principal-filtered export whose row-policy authority does not resolve
/// against the contract (a binding names a policy the contract does not
/// declare) is answered as an internal defect, as the query and event paths
/// answer it. It is not evidence of damaged storage: the database stays ready.
// req: RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_export_whose_row_policy_authority_does_not_resolve_keeps_the_database_ready()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        mut client,
        admin,
        fixture,
        ..
    } = deploy(&temporary).await?;
    let inconsistent =
        exporter(&mut client, &admin, &fixture, 0x54, Bindings::UnknownPolicy).await?;
    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    let refused = first_export_page(&mut client, &fixture, 0x63, &inconsistent).await;
    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        after,
        Ok(before),
        "an unresolvable row-policy authority must leave the database ready: {refused:?}"
    );
    assert_eq!(
        refused.as_ref().err().map(String::as_str),
        Some("page: InternalDefect"),
        "an unresolvable row-policy authority is an internal defect: {refused:?}"
    );

    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// The contract's successor: `Document` gains an optional `delegate_id`, and
/// the read policy also admits the delegate.
fn successor_source() -> String {
    SOURCE
        .replacen("UnboundEventReads version 1", "UnboundEventReads version 2", 1)
        .replacen(
            "    field owner_id: uuid\n    index by_org",
            "    field owner_id: uuid\n    field delegate_id: optional<uuid>\n    index by_org",
            1,
        )
        .replacen(
            "  row policy Ownership on Document {\n    allow read when owner_id == principal.id\n",
            "  row policy Ownership on Document {\n    allow read when owner_id == principal.id || delegate_id == principal.id\n",
            1,
        )
}

/// The migration to the successor: the field addition needs nothing, and the
/// read policy change is acknowledged. No row is transformed.
const MIGRATION: &str =
    "migration UnboundEventReads from 1 to 2 {\n  acknowledge row_policy Ownership\n}\n";

/// The additive successor: `Document` gains an optional `delegate_id` and
/// every row policy stays identical, so version 1 stays in the serving window.
fn additive_successor_source() -> String {
    SOURCE
        .replacen(
            "UnboundEventReads version 1",
            "UnboundEventReads version 2",
            1,
        )
        .replacen(
            "    field owner_id: uuid\n    index by_org",
            "    field owner_id: uuid\n    field delegate_id: optional<uuid>\n    index by_org",
            1,
        )
}

/// Activates the additive successor, which needs no migration.
async fn activate_additive_successor(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> TestResult<()> {
    let parent = compile_contract_source(SOURCE)?;
    let candidate = compile_contract_successor(&additive_successor_source(), &parent)?;
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: additive_successor_source(),
                expected_active_version: Some(1),
                expected_active_bundle_hash: parent.bundle_hash().as_bytes().to_vec(),
                expected_candidate_bundle_hash: candidate.bundle_hash().as_bytes().to_vec(),
                retire_serving_versions_before: None,
            },
            admin,
        )
        .await?;
    match deployed.result {
        Some(v1::deploy_contract_response::Result::Activated(active))
            if active.contract_version == 2 =>
        {
            Ok(())
        }
        other => Err(test_failure(format!("successor not activated: {other:?}"))),
    }
}

/// Applies the online migration to the successor and waits for it to
/// succeed. Returns the successor bundle.
async fn migrate_to_successor(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    predecessor: &Fixture,
) -> TestResult<riffdb_contract_ir::ContractBundle> {
    use riffdb_catalog::ValidatedMigrationPlan;
    let parent = compile_contract_source(SOURCE)?;
    let candidate = compile_contract_successor(&successor_source(), &parent)?;
    let migration =
        riffdb_contract_compiler::compile_migration_source(MIGRATION, &parent, &candidate)?;
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(parent)?,
        ValidatedContractBundle::from_compiler_bundle(candidate.clone())?,
        migration,
    )
    .map_err(|finding| test_failure(format!("migration plan: {finding:?}")))?;
    let migrator = create_capability(
        client,
        admin,
        v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![v1::CapabilityPermission {
                permission: Some(Permission::MigrateContract(predecessor.lineage.clone())),
            }],
            max_scan_rows: 1,
            ..Default::default()
        },
    )
    .await?;
    let operation = riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
        1_785_000_000_000,
        [0x71; 10],
    )
    .map_err(|error| test_failure(format!("operation identity: {error:?}")))?;
    client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: operation.as_bytes().to_vec(),
                candidate_bundle: candidate.canonical_bytes().to_vec(),
                migration_bundle: plan.canonical_migration_bundle().to_vec(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &migrator,
        )
        .await?;
    loop {
        let response = client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: operation.as_bytes().to_vec(),
                },
                &migrator,
            )
            .await?;
        if let Some(v1::get_contract_migration_operation_response::Result::Found(found)) =
            response.result
        {
            match v1::ContractMigrationPhase::try_from(found.phase) {
                Ok(v1::ContractMigrationPhase::Succeeded) => return Ok(candidate),
                Ok(
                    v1::ContractMigrationPhase::FailedClosed
                    | v1::ContractMigrationPhase::FailedRolledBack,
                ) => return Err(test_failure(format!("migration failed: {found:?}"))),
                _ => {}
            }
        }
        tokio::task::yield_now().await;
    }
}

/// A migration that adds an optional field and makes the read policy
/// reference it, with no transform of the entity, still rewrites every row
/// under the successor's schema: a row written before it carries the field as
/// null. Every event and export path then evaluates the new policy over the
/// pre-migration rows, releases the principal's own row and withholds the
/// other, and keeps the database ready.
// req: RAP-007, EVT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_policy_referencing_a_migrated_optional_field_reads_pre_migration_rows() -> TestResult<()>
{
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture: predecessor,
    } = deploy(&temporary).await?;
    let writer = capability(&mut client, &admin, &predecessor, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    for (request_key, document, owner) in [("visible", 0x01, OWNER), ("hidden", 0x02, OTHER)] {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }

    let bundle = migrate_to_successor(&mut client, &admin, &predecessor).await?;
    let fixture = deploy_modules(&mut client, &admin, &bundle, 2).await?;
    let reader = exporter(&mut client, &admin, &fixture, 0x55, Bindings::Full).await?;
    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    let mut answers: Vec<(&str, Result<String, String>)> = Vec::new();
    let replayed = client.replay_events(replay_request()?, &reader).await;
    answers.push((
        "replay",
        replayed
            .map(|response| {
                format!(
                    "{} released",
                    response.page.map_or(0, |page| page.items.len())
                )
            })
            .map_err(|error| refusal(&error)),
    ));
    let stream = consumer(&fixture, "DocumentAdded", "successor-worker")?;
    let pulled = stable
        .consume_event_stream(&stream, options(), &reader)
        .await;
    answers.push((
        "stream pull",
        pulled
            .map(|batch| format!("{} released", batch.events.len()))
            .map_err(|error| format!("{error:?}")),
    ));
    let exported = first_export_page(&mut client, &fixture, 0x64, &reader).await;
    answers.push((
        "export",
        exported.map(|response| {
            let lines = response
                .page
                .map(|page| page.canonical_json_lines)
                .unwrap_or_default();
            let text = String::from_utf8_lossy(&lines.concat()).into_owned();
            format!(
                "owner={} other={}",
                text.contains(OWNER),
                text.contains(OTHER)
            )
        }),
    ));
    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        after,
        Ok(before),
        "reads over pre-migration rows must leave the database ready: {answers:#?}"
    );
    assert_eq!(
        answers,
        vec![
            ("replay", Ok("1 released".to_owned())),
            ("stream pull", Ok("1 released".to_owned())),
            ("export", Ok("owner=true other=false".to_owned())),
        ],
        "each path releases the principal's own pre-migration row and withholds the other"
    );

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// One unary call encoded with prost alone, past the client's outbound
/// validation, as any other gRPC client could send it. Answers the response,
/// or the status code and message.
async fn raw_unary<Request, Response>(
    address: std::net::SocketAddr,
    path: &'static str,
    token: &str,
    request: Request,
) -> TestResult<Result<Response, String>>
where
    Request: tonic_prost::prost::Message + Send + Sync + 'static,
    Response: tonic_prost::prost::Message + Default + Send + Sync + 'static,
{
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect()
        .await?;
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await?;
    let mut request = tonic::Request::new(request);
    let mut bearer: tonic::metadata::MetadataValue<_> = format!("Bearer {token}").parse()?;
    bearer.set_sensitive(true);
    request.metadata_mut().insert("authorization", bearer);
    let answer = grpc
        .unary(
            request,
            tonic::codegen::http::uri::PathAndQuery::from_static(path),
            tonic_prost::ProstCodec::<Request, Response>::default(),
        )
        .await;
    Ok(answer
        .map(tonic::Response::into_inner)
        .map_err(|status| format!("{:?}: {}", status.code(), status.message())))
}

const REPLAY_EVENTS: &str = "/riffdb.v1.EventService/ReplayEvents";
const TAIL_EVENTS: &str = "/riffdb.v1.EventService/TailEvents";
const CONSUME_EVENT_STREAM: &str = "/riffdb.v1.EventService/ConsumeEventStream";
const SEEK_EVENT_STREAM_CONSUMER: &str = "/riffdb.v1.EventService/SeekEventStreamConsumer";
const SCAN_COMMITS: &str = "/riffdb.v1.CommitService/ScanCommits";

/// A position or cursor a client sends is untrusted input. A forged, unknown,
/// mismatched or out-of-range one is answered on its own request, never as an
/// internal defect, and never changes the health of the database: otherwise
/// any authenticated caller could take it down with one request. Every call
/// is encoded past the client's own outbound validation.
// req: EVT-003, RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forged_event_position_or_cursor_is_refused_and_keeps_the_database_ready()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    // The protected reader, which may also seek the stream consumer.
    let mut reading = grant(&fixture, 0x51, Bindings::Full)?;
    reading.permissions.push(v1::CapabilityPermission {
        permission: Some(Permission::SeekEventStreamConsumer(
            v1::ReactiveOperationPermission {
                contract_lineage: fixture.lineage.clone(),
                reactive_module_hash: fixture.module_hash.clone(),
                operation_name: "DocumentAdded".to_owned(),
            },
        )),
    });
    reading.permissions =
        riffdb_client_rust::canonicalize_capability_permissions(reading.permissions)?;
    let reader = create_capability_token(&mut client, &admin, reading).await?;
    let full = CallMetadata::authenticated(BearerCredential::new(&reader)?);
    let scanner = create_capability_token(
        &mut client,
        &admin,
        v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![v1::CapabilityPermission {
                permission: Some(Permission::ScanCommits(v1::Unit {})),
            }],
            max_scan_rows: 100,
            ..Default::default()
        },
    )
    .await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    for (request_key, document, owner) in [
        ("visible-one", 0x01, OWNER),
        ("hidden", 0x02, OTHER),
        ("visible-two", 0x03, OWNER),
    ] {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, owner)?,
                one_attempt(),
                &full,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }
    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    // Genuine continuation cursors, to send against a different request.
    let mut first = replay_request()?;
    first.page = Some(v1::PageRequest {
        limit: Some(1),
        cursor: None,
    });
    let replay_cursor = client
        .replay_events(first, &full)
        .await?
        .page
        .map(|page| page.next_cursor)
        .unwrap_or_default();
    assert!(
        !replay_cursor.is_empty(),
        "a one-event page carries a cursor"
    );
    let scanned: v1::ScanCommitsResponse = raw_unary(
        address,
        SCAN_COMMITS,
        &scanner,
        v1::ScanCommitsRequest {
            request_id: fresh_request_id_bytes()?,
            page: Some(v1::PageRequest {
                limit: Some(1),
                cursor: None,
            }),
            observed_history_incarnation: None,
        },
    )
    .await?
    .map_err(test_failure)?;
    let commit_cursor = scanned
        .page
        .and_then(|page| page.next_cursor)
        .ok_or_else(|| test_failure("a one-commit page carries a cursor"))?;

    let page_shape = |page: Option<v1::EventPage>| {
        page.map_or_else(
            || "no page".to_owned(),
            |page| format!("{} released", page.items.len()),
        )
    };
    let flatten = |answer: Result<String, String>| answer.unwrap_or_else(|refused| refused);
    let mut answers = Vec::new();
    // Controls: each call with genuine input is answered.
    let mut controls = Vec::new();
    for wait in [1_000_000_u64] {
        let tailed = raw_unary::<_, v1::TailEventsResponse>(
            address,
            TAIL_EVENTS,
            &reader,
            v1::TailEventsRequest {
                request_id: fresh_request_id_bytes()?,
                selection: replay_request()?.selection,
                after_event_id: None,
                page: Some(v1::PageRequest {
                    limit: Some(10),
                    cursor: None,
                }),
                maximum_wait_nanos: wait,
                observed_history_incarnation: 0,
            },
        )
        .await?
        .map(|response| page_shape(response.page));
        controls.push((format!("tail waiting {wait}"), flatten(tailed)));
    }
    let mut replay = replay_request()?;
    replay.page = Some(v1::PageRequest {
        limit: Some(1),
        cursor: Some(replay_cursor.clone()),
    });
    let replayed =
        raw_unary::<_, v1::ReplayEventsResponse>(address, REPLAY_EVENTS, &reader, replay)
            .await?
            .map(|response| page_shape(response.page));
    controls.push(("replay continued".to_owned(), flatten(replayed)));
    let scanned = raw_unary::<_, v1::ScanCommitsResponse>(
        address,
        SCAN_COMMITS,
        &scanner,
        v1::ScanCommitsRequest {
            request_id: fresh_request_id_bytes()?,
            page: Some(v1::PageRequest {
                limit: Some(1),
                cursor: Some(commit_cursor.clone()),
            }),
            observed_history_incarnation: None,
        },
    )
    .await?
    .map(|response| {
        format!(
            "{} commits",
            response.page.map_or(0, |page| page.items.len())
        )
    });
    controls.push(("commit scan continued".to_owned(), flatten(scanned)));
    let pulled = raw_unary::<_, v1::ConsumeEventStreamResponse>(
        address,
        CONSUME_EVENT_STREAM,
        &reader,
        v1::ConsumeEventStreamRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(stream_selection(&fixture)),
            batch_limit: 4,
            in_flight_limit: 4,
            lease_seconds: 60,
            maximum_wait_nanos: 0,
            progress_cursor: Vec::new(),
        },
    )
    .await?;
    let progress_cursor = pulled
        .as_ref()
        .ok()
        .and_then(|response| response.protected_status.as_ref())
        .map(|status| status.progress_cursor.clone())
        .unwrap_or_default();
    let pulled = pulled.map(|response| format!("{} released", response.events.len()));
    controls.push(("stream pull".to_owned(), flatten(pulled)));
    let sought = raw_unary::<_, v1::EventConsumerMutationResponse>(
        address,
        SEEK_EVENT_STREAM_CONSUMER,
        &reader,
        v1::SeekEventStreamConsumerRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(stream_selection(&fixture)),
            checkpoint: None,
            progress_cursor: progress_cursor.clone(),
        },
    )
    .await?
    .map(|response| mutation(response.result));
    controls.push((
        "protected seek to an issued position".to_owned(),
        flatten(sought),
    ));
    let sought = raw_unary::<_, v1::EventConsumerMutationResponse>(
        address,
        SEEK_EVENT_STREAM_CONSUMER,
        &reader,
        v1::SeekEventStreamConsumerRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(stream_selection(&fixture)),
            checkpoint: Some(v1::EventConsumerCheckpoint {
                position: Some(v1::event_consumer_checkpoint::Position::BeforeFirst(
                    v1::Unit {},
                )),
            }),
            progress_cursor: Vec::new(),
        },
    )
    .await?
    .map(|response| mutation(response.result));
    controls.push(("seek before first".to_owned(), flatten(sought)));
    assert_eq!(
        controls,
        vec![
            ("tail waiting 1000000".to_owned(), "2 released".to_owned()),
            ("replay continued".to_owned(), "1 released".to_owned()),
            ("commit scan continued".to_owned(), "1 commits".to_owned()),
            ("stream pull".to_owned(), "2 released".to_owned()),
            (
                "protected seek to an issued position".to_owned(),
                "OutstandingLease".to_owned()
            ),
            (
                "seek before first".to_owned(),
                "InvalidArgument: request validation failed".to_owned()
            ),
        ],
        "the issued seek reaches the consumer's outstanding leases, while a protected reset before the first event requires an issued cursor"
    );

    let forged_ids = [
        ("far beyond the head", u64::MAX, u32::MAX),
        ("an ordinal the commit lacks", 1, 999),
        ("the zero position", 0, 0),
    ];
    for (label, sequence, ordinal) in forged_ids {
        let event_id = Some(v1::EventId {
            commit_sequence: sequence,
            event_ordinal: ordinal,
        });
        let mut replay = replay_request()?;
        replay.after_event_id = event_id;
        let replayed =
            raw_unary::<_, v1::ReplayEventsResponse>(address, REPLAY_EVENTS, &reader, replay)
                .await?
                .map(|response| page_shape(response.page));
        answers.push((format!("replay after {label}"), flatten(replayed)));
        let tailed = raw_unary::<_, v1::TailEventsResponse>(
            address,
            TAIL_EVENTS,
            &reader,
            v1::TailEventsRequest {
                request_id: fresh_request_id_bytes()?,
                selection: replay_request()?.selection,
                after_event_id: event_id,
                page: Some(v1::PageRequest {
                    limit: Some(10),
                    cursor: None,
                }),
                maximum_wait_nanos: 1_000_000,
                observed_history_incarnation: 0,
            },
        )
        .await?
        .map(|response| page_shape(response.page));
        answers.push((format!("tail after {label}"), flatten(tailed)));
        let sought = raw_unary::<_, v1::EventConsumerMutationResponse>(
            address,
            SEEK_EVENT_STREAM_CONSUMER,
            &reader,
            v1::SeekEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(stream_selection(&fixture)),
                checkpoint: Some(v1::EventConsumerCheckpoint {
                    position: event_id.map(v1::event_consumer_checkpoint::Position::AfterEventId),
                }),
                progress_cursor: Vec::new(),
            },
        )
        .await?
        .map(|response| mutation(response.result));
        answers.push((format!("seek after {label}"), flatten(sought)));
    }
    let forged_cursors = [
        ("random bytes", vec![0x5a; 16]),
        ("an oversized blob", vec![0xa5; 300]),
        ("one byte", vec![0x01]),
        ("a genuine replay cursor", replay_cursor),
        ("a genuine commit cursor", commit_cursor),
    ];
    for (label, cursor) in forged_cursors {
        let mut replay = replay_request()?;
        if let Some(selection) = replay.selection.as_mut() {
            selection.selected_fields = vec!["doc_id".to_owned()];
        }
        replay.page = Some(v1::PageRequest {
            limit: Some(10),
            cursor: Some(cursor.clone()),
        });
        let replayed =
            raw_unary::<_, v1::ReplayEventsResponse>(address, REPLAY_EVENTS, &reader, replay)
                .await?
                .map(|response| page_shape(response.page));
        answers.push((format!("replay with {label}"), flatten(replayed)));
        let tailed = raw_unary::<_, v1::TailEventsResponse>(
            address,
            TAIL_EVENTS,
            &reader,
            v1::TailEventsRequest {
                request_id: fresh_request_id_bytes()?,
                selection: replay_request()?.selection,
                after_event_id: None,
                page: Some(v1::PageRequest {
                    limit: Some(10),
                    cursor: Some(cursor.clone()),
                }),
                maximum_wait_nanos: 1_000_000,
                observed_history_incarnation: 0,
            },
        )
        .await?
        .map(|response| page_shape(response.page));
        answers.push((format!("tail with {label}"), flatten(tailed)));
        let scanned = raw_unary::<_, v1::ScanCommitsResponse>(
            address,
            SCAN_COMMITS,
            &scanner,
            v1::ScanCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(5),
                    cursor: Some(cursor.clone()),
                }),
                observed_history_incarnation: None,
            },
        )
        .await?
        .map(|response| {
            format!(
                "{} commits",
                response.page.map_or(0, |page| page.items.len())
            )
        });
        answers.push((format!("commit scan with {label}"), flatten(scanned)));
        let pulled = raw_unary::<_, v1::ConsumeEventStreamResponse>(
            address,
            CONSUME_EVENT_STREAM,
            &reader,
            v1::ConsumeEventStreamRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(stream_selection(&fixture)),
                batch_limit: 4,
                in_flight_limit: 4,
                lease_seconds: 60,
                maximum_wait_nanos: 0,
                progress_cursor: cursor.clone(),
            },
        )
        .await?
        .map(|response| format!("{} released", response.events.len()));
        answers.push((format!("stream pull with {label}"), flatten(pulled)));
        let sought = raw_unary::<_, v1::EventConsumerMutationResponse>(
            address,
            SEEK_EVENT_STREAM_CONSUMER,
            &reader,
            v1::SeekEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(stream_selection(&fixture)),
                checkpoint: None,
                progress_cursor: cursor,
            },
        )
        .await?
        .map(|response| mutation(response.result));
        answers.push((format!("protected seek with {label}"), flatten(sought)));
    }

    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        after,
        Ok(before),
        "no forged position or cursor may change the health of the database: {answers:#?}"
    );
    let defects = answers
        .iter()
        .filter(|(_, answer)| answer.starts_with("Internal") || answer.contains("defect"))
        .collect::<Vec<_>>();
    assert!(
        defects.is_empty(),
        "a forged position or cursor is refused as input, never as a defect: {defects:#?}\nall answers: {answers:#?}"
    );

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// The name of a consumer mutation's result.
fn mutation(result: i32) -> String {
    v1::EventConsumerMutationResult::try_from(result).map_or_else(
        |_| format!("unknown {result}"),
        |result| format!("{result:?}"),
    )
}

/// The wire selection of the protected `DocumentAdded` stream consumer.
fn stream_selection(fixture: &Fixture) -> v1::EventConsumerSelection {
    v1::EventConsumerSelection {
        reactive_module_hash: fixture.module_hash.clone(),
        operation_name: "DocumentAdded".to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(ORGANIZATION.to_vec())),
            }),
        }],
        consumer_name: "forged-worker".to_owned(),
    }
}

/// One protected replay page: the released documents' first byte, the
/// observed upper position, and the continuation cursor.
async fn protected_page(
    client: &mut RiffDbClient,
    reader: &CallMetadata,
    after: Option<v1::EventId>,
    cursor: Option<Vec<u8>>,
    limit: u32,
) -> TestResult<(Vec<v1::EventId>, Option<v1::EventId>, Vec<u8>)> {
    let mut request = replay_request()?;
    request.after_event_id = after;
    request.page = Some(v1::PageRequest {
        limit: Some(limit),
        cursor,
    });
    let page = client
        .replay_events(request, reader)
        .await?
        .page
        .ok_or_else(|| test_failure("a replay answers a page"))?;
    let released = page
        .items
        .iter()
        .map(|item| {
            item.event_id
                .ok_or_else(|| test_failure("a released event carries its ID"))
        })
        .collect::<TestResult<Vec<_>>>()?;
    Ok((released, page.observed_upper, page.next_cursor))
}

/// ADR-0116, "a protected page reports the last released position": a page's
/// `observed_upper` is the last event it releases to the caller, or the
/// position the request resumed from, and never names or moves because of an
/// event the caller cannot see. Scan progress past hidden events is carried
/// by the cursor alone.
// req: EVT-003, RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protected_page_reports_the_last_released_position() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    let full = capability(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let mut write = async |request_key: &str, document: u8, owner: &str| -> TestResult<()> {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, owner)?,
                one_attempt(),
                &full,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
        Ok(())
    };
    write("visible-one", 0x01, OWNER).await?;
    write("visible-two", 0x03, OWNER).await?;
    let (visible, before_hidden, cursor) =
        protected_page(&mut client, &full, None, None, 10).await?;
    assert_eq!(visible.len(), 2, "both owned events are released");
    assert_eq!(before_hidden, Some(visible[1]), "the last released event");
    assert!(cursor.is_empty(), "the page reached the end: {cursor:?}");

    // The partition's last event is now hidden from this caller.
    write("hidden", 0x02, OTHER).await?;
    let (released, observed, _) = protected_page(&mut client, &full, None, None, 10).await?;
    assert_eq!(released, visible, "the hidden event is withheld");
    assert_eq!(
        observed, before_hidden,
        "observed_upper names the last released event, not the hidden one after it"
    );

    // Resuming from the last released event releases nothing and reports
    // that same position.
    let (released, observed, _) =
        protected_page(&mut client, &full, Some(visible[1]), None, 10).await?;
    assert!(released.is_empty(), "nothing visible follows: {released:?}");
    assert_eq!(
        observed,
        Some(visible[1]),
        "a page that releases none reports the position it resumed from"
    );

    // Following the cursor one event at a time releases each visible event
    // once, in order, and reaches the end; no page reports a hidden position.
    let mut followed = Vec::new();
    let mut cursor = None;
    for _ in 0..8 {
        let (released, observed, next) =
            protected_page(&mut client, &full, None, cursor.take(), 1).await?;
        followed.extend(released.iter().copied());
        assert_eq!(
            observed,
            followed.last().copied(),
            "each page reports the last event released to this caller so far"
        );
        if next.is_empty() {
            break;
        }
        cursor = Some(next);
    }
    assert_eq!(followed, visible, "each visible event once, in order");
    assert!(cursor.is_none(), "following the cursor reaches the end");

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// ADR-0080, "the causation token binds the capability that pulled the
/// item": a reaction is admitted only under the capability that pulled the
/// item, at the revision it had then. A sibling capability of the same
/// principal with every permission is refused, a revoked pulling capability
/// is refused, and the pulling capability reacts once: its retry replays the
/// same commit.
// req: CTX-005
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_causation_token_admits_only_the_capability_that_pulled_the_item() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    let (pulling_id, pulling) =
        issue_capability(&mut client, &admin, grant(&fixture, 0x51, Bindings::Full)?).await?;
    let pulling = CallMetadata::authenticated(BearerCredential::new(&pulling)?);
    let sibling = capability(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let mut answers: Vec<(&str, String)> = Vec::new();
    let answer = |result: Result<ApplicationCommandResult, ApplicationClientError>| match result {
        Ok(result) => format!(
            "{} replayed={}",
            result.outcome.as_deref().unwrap_or("no outcome"),
            result.replayed
        ),
        Err(ApplicationClientError::Client(ClientError::Application(error))) => format!(
            "{:?} {:?}",
            error.code(),
            error.context().authorization_diagnostic()
        ),
        Err(ApplicationClientError::Client(ClientError::Public(error))) => {
            format!("{:?} {:?}", error.kind(), error.authorization_diagnostic())
        }
        Err(other) => format!("{other:?}"),
    };

    let reacting = consumer(&fixture, "TriageDocument", "binding-worker")?;
    let pull = async |stable: &mut StableApplicationClient,
                      request_key: &str,
                      document: u8|
           -> TestResult<riffdb_client_rust::ApplicationContextualReaction> {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, OWNER)?,
                one_attempt(),
                &pulling,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
        let batch = stable
            .consume_contextual_subscription(&reacting, 0, &pulling)
            .await
            .map_err(|error| test_failure(format!("contextual pull: {error:?}")))?;
        let [item] = batch.items.as_slice() else {
            return Err(test_failure(format!("one contextual item: {batch:?}")));
        };
        item.available_reactions
            .iter()
            .find(|reaction| reaction.name == "redo")
            .cloned()
            .ok_or_else(|| test_failure(format!("an available reaction: {item:?}")))
    };

    let first = pull(&mut stable, "first", 0x01).await?;
    answers.push((
        "a sibling capability with every permission",
        answer(
            stable
                .execute_contextual_reaction(
                    &reacting,
                    &first,
                    create_owned_document("sibling-reaction", 0x11, OWNER)?,
                    &sibling,
                )
                .await,
        ),
    ));
    for label in ["the pulling capability", "the pulling capability, retried"] {
        answers.push((
            label,
            answer(
                stable
                    .execute_contextual_reaction(
                        &reacting,
                        &first,
                        create_owned_document("pulling-reaction", 0x12, OWNER)?,
                        &pulling,
                    )
                    .await,
            ),
        ));
    }

    let second = pull(&mut stable, "second", 0x02).await?;
    client
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                capability_id: pulling_id,
                reason: v1::RevocationReason::Requested as i32,
            },
            &admin,
        )
        .await?;
    answers.push((
        "the pulling capability, revoked",
        answer(
            stable
                .execute_contextual_reaction(
                    &reacting,
                    &second,
                    create_owned_document("revoked-reaction", 0x13, OWNER)?,
                    &pulling,
                )
                .await,
        ),
    ));
    answers.push((
        "a sibling capability after the pulling one was revoked",
        answer(
            stable
                .execute_contextual_reaction(
                    &reacting,
                    &second,
                    create_owned_document("orphaned-reaction", 0x14, OWNER)?,
                    &sibling,
                )
                .await,
        ),
    ));

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    assert_eq!(
        answers,
        vec![
            (
                "a sibling capability with every permission",
                "AuthorizationDenied None".to_owned()
            ),
            (
                "the pulling capability",
                "Created replayed=false".to_owned()
            ),
            (
                "the pulling capability, retried",
                "Created replayed=true".to_owned()
            ),
            (
                "the pulling capability, revoked",
                "AuthorizationDenied None".to_owned()
            ),
            (
                "a sibling capability after the pulling one was revoked",
                "AuthorizationDenied None".to_owned()
            ),
        ],
        "only the pulling capability reacts, once; the daemon withholds denial \
         diagnostics by default"
    );
    Ok(())
}

fn documents_watch(fixture: &Fixture) -> TestResult<ApplicationReactiveOperation> {
    let module_hash: [u8; 32] = fixture
        .module_hash
        .clone()
        .try_into()
        .map_err(|_| test_failure("module hash width"))?;
    Ok(ApplicationReactiveOperation::new(
        module_hash,
        "DocumentsWatch",
        BTreeMap::from([(
            "org_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORGANIZATION)),
        )]),
    )?)
}

/// How many returned documents the owner and the other principal own.
fn owners(result: &riffdb_client_rust::NamedQueryResult) -> TestResult<String> {
    let owner = ApplicationValue::Uuid(ApplicationUuid::from_text(OWNER)?);
    let other = ApplicationValue::Uuid(ApplicationUuid::from_text(OTHER)?);
    let records = result
        .fields
        .get("documents")
        .map(|field| field.records.as_slice())
        .unwrap_or_default();
    let count = |value: &ApplicationValue| {
        records
            .iter()
            .filter(|record| record.fields.get("owner_id") == Some(value))
            .count()
    };
    Ok(format!("owner={} other={}", count(&owner), count(&other)))
}

/// One live update, named by kind, with the documents a snapshot or reset
/// releases, or the reason a terminal update names.
fn live_update(
    update: Option<riffdb_client_rust::ApplicationLiveQueryUpdate>,
) -> TestResult<String> {
    use riffdb_client_rust::ApplicationLiveQueryUpdate as Update;
    Ok(match update {
        None => "end of stream".to_owned(),
        Some(Update::Snapshot { result, .. }) => format!("Snapshot {}", owners(&result)?),
        Some(Update::Reset { result, .. }) => format!("Reset {}", owners(&result)?),
        Some(Update::Patch(_)) => "Patch".to_owned(),
        Some(Update::Checkpoint(_)) => "Checkpoint".to_owned(),
        Some(Update::Terminal(terminal)) => format!("Terminal {}", terminal.reason),
    })
}

/// A live watch whose reactive module exists only at the predecessor contract
/// version is pinned to that version while an additive successor is active;
/// the serving window holds both because their row policies are identical. A
/// protected watch pinned that way is legitimate: it opens, releases only the
/// principal's own rows on its initial snapshot and subsequent resets, and
/// keeps the database ready.
// req: RAP-007, RAP-008
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protected_watch_pinned_to_the_predecessor_version_releases_its_own_rows()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture: predecessor,
    } = deploy(&temporary).await?;
    let writer = capability(&mut client, &admin, &predecessor, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    for (request_key, document, owner) in [("visible", 0x01, OWNER), ("hidden", 0x02, OTHER)] {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }
    // The successor is active; the reactive module stays at version 1 only.
    activate_additive_successor(&mut client, &admin).await?;
    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    let mut watcher =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let mut stream = match watcher
        .watch_named_query(&documents_watch(&predecessor)?, None, &writer)
        .await
    {
        Ok(stream) => stream,
        Err(error) => {
            return Err(test_failure(format!(
                "pinned watch refused {:?}, expected Snapshot owner=1 other=0",
                code::<()>(&Err(error))
            )));
        }
    };
    let mut next = async || -> TestResult<String> {
        live_update(
            timeout(Duration::from_secs(30), stream.message())
                .await
                .map_err(|_| test_failure("the pinned watch sent no update"))??,
        )
    };
    let first = next().await?;
    assert_eq!(
        first.as_str(),
        "Snapshot owner=1 other=0",
        "the initial snapshot releases only the principal's own row"
    );

    // Write another principal's row first, then another row of our own, so any
    // snapshot observing the second owner row is past the second other row too.
    for (request_key, document, owner) in [
        ("hidden-after", 0x03, OTHER),
        ("visible-after", 0x04, OWNER),
    ] {
        let written = stable
            .execute_command(
                create_owned_document_at(None, request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }

    let mut updates = Vec::new();
    for _ in 0..8 {
        let update = next().await?;
        let converged = update == "Reset owner=2 other=0"
            || update.starts_with("Terminal")
            || update == "end of stream";
        updates.push(update);
        if converged {
            break;
        }
    }
    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert!(
        updates.iter().all(|update| matches!(
            update.as_str(),
            "Checkpoint" | "Reset owner=1 other=0" | "Reset owner=2 other=0"
        )),
        "intermediate updates on the pinned watch must never release another principal's row: {updates:?}"
    );
    assert_eq!(
        (updates.last().map(String::as_str), after),
        (Some("Reset owner=2 other=0"), Ok(before)),
        "a watch pinned to the predecessor delivers Reset owner=2 other=0 and keeps \
         the database ready: {updates:?}"
    );

    drop(stream);
    drop(watcher);
    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// A successor activation while a protected watch pinned to the predecessor
/// is open closes the watch as an authorization change: the principal must
/// reopen it under current authority. It is never an integrity failure, and
/// the database stays ready.
// req: RAP-007, RAP-008
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_successor_activation_during_a_protected_watch_closes_it_as_an_authorization_change()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    let writer = capability(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let mut write = async |request_key: &str, document: u8| -> TestResult<()> {
        let written = stable
            .execute_command(
                create_owned_document(request_key, document, OWNER)?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
        Ok(())
    };
    write("before", 0x01).await?;
    let mut watcher =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let mut stream = watcher
        .watch_named_query(&documents_watch(&fixture)?, None, &writer)
        .await?;
    let mut next = async || -> TestResult<String> {
        live_update(
            timeout(Duration::from_secs(30), stream.message())
                .await
                .map_err(|_| test_failure("the watch sent no update"))??,
        )
    };
    assert_eq!(next().await?, "Snapshot owner=1 other=0");

    activate_additive_successor(&mut client, &admin).await?;
    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);
    write("after", 0x03).await?;
    let mut updates = Vec::new();
    for _ in 0..8 {
        let update = next().await?;
        let terminal = update.starts_with("Terminal") || update == "end of stream";
        updates.push(update);
        if terminal {
            break;
        }
    }
    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    assert_eq!(
        (updates.last().map(String::as_str), after),
        (
            Some("Terminal LIVE_QUERY_TERMINAL_REASON_AUTHORIZATION_CHANGED"),
            Ok(before)
        ),
        "the activation closes the watch as an authorization change: {updates:?}"
    );

    drop(stream);
    drop(watcher);
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

fn create_owned_document_at(
    expected_version: Option<u64>,
    request_key: &str,
    document: u8,
    owner: &str,
) -> TestResult<ApplicationCommand> {
    Ok(ApplicationCommand::new(
        "CreateDocument",
        expected_version,
        BTreeMap::from([
            (
                "request_key".into(),
                ApplicationValue::String(request_key.into()),
            ),
            (
                "org_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(ORGANIZATION)),
            ),
            (
                "doc_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([document; 16])),
            ),
            (
                "owner_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_text(owner)?),
            ),
        ]),
    )?)
}

fn delivered_document(delivery: &riffdb_client_rust::ApplicationEventDelivery) -> TestResult<u8> {
    match delivery.event.fields.get("doc_id") {
        Some(ApplicationValue::Uuid(uuid)) => Ok(uuid.as_bytes()[0]),
        other => Err(test_failure(format!("expected uuid doc_id, got {other:?}"))),
    }
}

/// Retires version 1 from the serving window while keeping version 2 active.
async fn retire_predecessor_from_serving_window(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> TestResult<()> {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: String::new(),
                expected_active_version: Some(2),
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: Some(2),
            },
            admin,
        )
        .await?;
    match deployed.result {
        Some(v1::deploy_contract_response::Result::Activated(active))
            if active.contract_version == 2 =>
        {
            Ok(())
        }
        other => Err(test_failure(format!(
            "predecessor not retired in place: {other:?}"
        ))),
    }
}

/// A durable event stream or contextual subscription whose reactive module
/// exists only at the predecessor contract version is pinned to that version
/// while an additive successor is active in the serving window. Every
/// protected consumer operation — unary and streaming pulls, batched and
/// single acknowledgements, negative acknowledgements, contextual hydrations,
/// and contextual reactions — resolves row policy against the pinned version,
/// releases only the principal's own items across predecessor and successor
/// commits, answers `ContractMismatch` once the predecessor is retired from
/// the serving window, and keeps the database ready.
// req: RAP-005, RAP-007, RAP-013, EVT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protected_consumer_pinned_to_the_predecessor_version_delivers_and_resolves_its_own_items()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture: predecessor,
    } = deploy(&temporary).await?;
    let writer = capability(&mut client, &admin, &predecessor, 0x51, Bindings::Full).await?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;

    for (request_key, document, owner) in [("visible-v1", 0x01, OWNER), ("hidden-v1", 0x02, OTHER)]
    {
        let written = stable
            .execute_command(
                create_owned_document_at(Some(1), request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }

    // Lease one item on dedicated consumers before activation so nack, ack,
    // and contextual reaction are exercised directly under the successor too.
    let pre_nack = consumer(&predecessor, "DocumentAdded", "pre-nack")?;
    let [nack_lease] = stable
        .consume_event_stream(&pre_nack, options(), &writer)
        .await?
        .events
        .try_into()
        .map_err(|events| test_failure(format!("expected one pre-nack lease: {events:?}")))?;
    let pre_ack = consumer(&predecessor, "DocumentAdded", "pre-ack")?;
    let [ack_lease] = stable
        .consume_event_stream(&pre_ack, options(), &writer)
        .await?
        .events
        .try_into()
        .map_err(|events| test_failure(format!("expected one pre-ack lease: {events:?}")))?;
    let pre_contextual = consumer(&predecessor, "TriageDocument", "pre-contextual")?;
    let [pre_item] = stable
        .consume_contextual_subscription(&pre_contextual, 0, &writer)
        .await?
        .items
        .try_into()
        .map_err(|items| test_failure(format!("expected one pre-contextual item: {items:?}")))?;
    let pre_redo = pre_item
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "redo")
        .cloned()
        .ok_or_else(|| test_failure(format!("expected redo reaction: {pre_item:?}")))?;

    // Activate version 2 while the reactive module remains deployed at version 1 only,
    // and write successor-version rows for both principals.
    activate_additive_successor(&mut client, &admin).await?;
    for (request_key, document, owner) in [("hidden-v2", 0x03, OTHER), ("visible-v2", 0x04, OWNER)]
    {
        let written = stable
            .execute_command(
                create_owned_document_at(None, request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await
            .map_err(|error| test_failure(format!("write {request_key}: {error:?}")))?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }

    let health = health_reader(&mut client, &admin).await?;
    let before = health_status(&mut client, &health).await?;
    assert_ne!(before, v1::HealthStatus::NotReady as i32);

    let mut answers: Vec<(&str, String)> = Vec::new();
    let refused = |error: ApplicationClientError| format!("refused {:?}", code::<()>(&Err(error)));

    let pinned_stream = consumer(&predecessor, "DocumentAdded", "pinned-stream")?;
    let pull_and_ack = match stable
        .consume_event_stream(&pinned_stream, options(), &writer)
        .await
    {
        Ok(batch) => {
            let docs = batch
                .events
                .iter()
                .map(delivered_document)
                .collect::<TestResult<Vec<_>>>()?;
            match stable
                .acknowledge_events(&pinned_stream, &batch.events, &writer)
                .await
            {
                Ok(acks) => {
                    let results = acks.iter().map(|ack| ack.result).collect::<Vec<_>>();
                    format!("docs={docs:?} ack={results:?}")
                }
                Err(error) => format!("docs={docs:?} ack {}", refused(error)),
            }
        }
        Err(error) => refused(error),
    };
    answers.push(("stream pull and batch ack", pull_and_ack));

    let streamed = consumer(&predecessor, "DocumentAdded", "pinned-stream-rpc")?;
    let mut streaming_client =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let stream_options = EventConsumerOptions {
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 1_000_000_000,
    };
    let stream_rpc = match streaming_client
        .stream_event_consumer(&streamed, stream_options, &writer)
        .await
    {
        Ok(mut response_stream) => {
            match timeout(Duration::from_secs(30), response_stream.message())
                .await
                .map_err(|_| test_failure("pinned stream_event_consumer timed out"))?
            {
                Ok(Some(batch)) => {
                    let docs = batch
                        .events
                        .iter()
                        .map(delivered_document)
                        .collect::<TestResult<Vec<_>>>()?;
                    format!("docs={docs:?}")
                }
                Ok(None) => "end of stream".to_owned(),
                Err(error) => refused(error),
            }
        }
        Err(error) => refused(error),
    };
    drop(streaming_client);
    answers.push(("stream server-stream", stream_rpc));

    answers.push((
        "stream pre-leased nack",
        match stable
            .negative_acknowledge_event(&pre_nack, &nack_lease, 0, &writer)
            .await
        {
            Ok(result) => format!("{result:?}"),
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "stream pre-leased ack",
        match stable
            .acknowledge_event(&pre_ack, &ack_lease, &writer)
            .await
        {
            Ok(result) => format!("{result:?}"),
            Err(error) => refused(error),
        },
    ));

    let pinned_contextual = consumer(&predecessor, "TriageDocument", "pinned-contextual")?;
    let contextual_flow = match stable
        .consume_contextual_subscription(&pinned_contextual, 0, &writer)
        .await
    {
        Ok(first_batch) => {
            let [first_item] = first_batch.items.as_slice() else {
                return Err(test_failure(format!(
                    "expected one contextual item: {first_batch:?}"
                )));
            };
            let doc1 = delivered_document(&first_item.delivery)?;
            let notes = first_item
                .hydrations
                .iter()
                .find(|hydration| hydration.name == "notes")
                .map(|hydration| hydration.outcome.as_str())
                .unwrap_or("missing");
            match stable
                .negative_acknowledge_contextual_item(&pinned_contextual, first_item, 0, &writer)
                .await
            {
                Ok(nack) => {
                    let redelivered_batch = stable
                        .consume_contextual_subscription(&pinned_contextual, 0, &writer)
                        .await?;
                    let [redelivered] = redelivered_batch.items.as_slice() else {
                        return Err(test_failure(format!(
                            "expected redelivered contextual item: {redelivered_batch:?}"
                        )));
                    };
                    let redelivered_doc = delivered_document(&redelivered.delivery)?;
                    let attempt = redelivered.delivery.attempt;
                    let ack1 = stable
                        .acknowledge_contextual_item(&pinned_contextual, redelivered, &writer)
                        .await?;
                    let second_batch = stable
                        .consume_contextual_subscription(&pinned_contextual, 0, &writer)
                        .await?;
                    let [second_item] = second_batch.items.as_slice() else {
                        return Err(test_failure(format!(
                            "expected second contextual item: {second_batch:?}"
                        )));
                    };
                    let doc2 = delivered_document(&second_item.delivery)?;
                    let redo = second_item
                        .available_reactions
                        .iter()
                        .find(|reaction| reaction.name == "redo")
                        .ok_or_else(|| {
                            test_failure(format!("expected redo reaction: {second_item:?}"))
                        })?;
                    let reacted = stable
                        .execute_contextual_reaction(
                            &pinned_contextual,
                            redo,
                            create_owned_document_at(None, "pinned-react", 0x11, OWNER)?,
                            &writer,
                        )
                        .await?;
                    let ack2 = stable
                        .acknowledge_contextual_item(&pinned_contextual, second_item, &writer)
                        .await?;
                    format!(
                        "doc={doc1} notes={notes} nack={nack:?} redelivered={redelivered_doc}@{attempt} \
                         ack1={ack1:?} doc2={doc2} reaction={} ack2={ack2:?}",
                        reacted.outcome.as_deref().unwrap_or("none")
                    )
                }
                Err(error) => format!("doc={doc1} notes={notes} nack {}", refused(error)),
            }
        }
        Err(error) => refused(error),
    };
    answers.push((
        "contextual pull, hydrate, nack, react, and ack",
        contextual_flow,
    ));

    answers.push((
        "contextual pre-leased react",
        match stable
            .execute_contextual_reaction(
                &pre_contextual,
                &pre_redo,
                create_owned_document_at(None, "pre-react", 0x12, OWNER)?,
                &writer,
            )
            .await
        {
            Ok(result) => result.outcome.unwrap_or_else(|| "none".to_owned()),
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "contextual pre-leased ack",
        match stable
            .acknowledge_contextual_item(&pre_contextual, &pre_item, &writer)
            .await
        {
            Ok(result) => format!("{result:?}"),
            Err(error) => refused(error),
        },
    ));

    retire_predecessor_from_serving_window(&mut client, &admin).await?;
    answers.push((
        "retired stream pull",
        match stable
            .consume_event_stream(&pinned_stream, options(), &writer)
            .await
        {
            Ok(batch) => format!("unexpected ok: {} events", batch.events.len()),
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "retired contextual pull",
        match stable
            .consume_contextual_subscription(&pinned_contextual, 0, &writer)
            .await
        {
            Ok(batch) => format!("unexpected ok: {} items", batch.items.len()),
            Err(error) => refused(error),
        },
    ));

    let after = health_status(&mut client, &health)
        .await
        .map_err(|error| error.to_string());
    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;

    assert_eq!(
        after,
        Ok(before),
        "pinned consumer operations and retirement checks must keep the database ready"
    );
    assert_eq!(
        answers,
        vec![
            (
                "stream pull and batch ack",
                "docs=[1, 4] ack=[Applied, Applied]".to_owned()
            ),
            ("stream server-stream", "docs=[1, 4]".to_owned()),
            ("stream pre-leased nack", "Applied".to_owned()),
            ("stream pre-leased ack", "Applied".to_owned()),
            (
                "contextual pull, hydrate, nack, react, and ack",
                "doc=1 notes=Found nack=Applied redelivered=1@2 ack1=Applied doc2=4 reaction=Created ack2=Applied".to_owned()
            ),
            ("contextual pre-leased react", "Created".to_owned()),
            ("contextual pre-leased ack", "Applied".to_owned()),
            (
                "retired stream pull",
                "refused Some(\"ContractMismatch\")".to_owned()
            ),
            (
                "retired contextual pull",
                "refused Some(\"ContractMismatch\")".to_owned()
            ),
        ],
        "a protected consumer pinned to a serving-window predecessor must succeed \
         across all consumer operations until retired"
    );
    Ok(())
}

/// A capability that may read operational statistics and nothing else.
async fn stats_reader(client: &mut RiffDbClient, admin: &CallMetadata) -> TestResult<CallMetadata> {
    normal_capability_metadata(
        client
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: "stats-reader".to_owned(),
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
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(Permission::ReadStatistics(v1::Unit {})),
                        }],
                        max_scan_rows: 1,
                        ..Default::default()
                    }),
                },
                admin,
            )
            .await?,
    )
}

async fn wait_for_commit_subscribers(
    client: &mut RiffDbClient,
    stats: &CallMetadata,
    expected: u32,
) -> TestResult<()> {
    timeout(Duration::from_secs(30), async {
        loop {
            let response = client
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id_bytes()?,
                    },
                    stats,
                )
                .await?;
            if response.active_commit_subscribers >= expected {
                return Ok::<(), Box<dyn std::error::Error + Send + Sync>>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| test_failure(format!("commit subscribers never reached {expected}")))?
}

fn create_owned_document_in_org(
    expected_version: Option<u64>,
    org: [u8; 16],
    request_key: &str,
    document: u8,
    owner: &str,
) -> TestResult<ApplicationCommand> {
    Ok(ApplicationCommand::new(
        "CreateDocument",
        expected_version,
        BTreeMap::from([
            (
                "request_key".into(),
                ApplicationValue::String(request_key.into()),
            ),
            (
                "org_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(org)),
            ),
            (
                "doc_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([document; 16])),
            ),
            (
                "owner_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_text(owner)?),
            ),
        ]),
    )?)
}

fn consumer_in_org(
    fixture: &Fixture,
    org: [u8; 16],
    operation: &str,
    name: &str,
) -> TestResult<ApplicationEventConsumer> {
    let module_hash: [u8; 32] = fixture
        .module_hash
        .clone()
        .try_into()
        .map_err(|_| test_failure("module hash width"))?;
    Ok(ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            module_hash,
            operation,
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(org)),
            )]),
        )?,
        name,
    )?)
}

/// Long-polling unary, server-streaming, and contextual consumers that parked
/// while version 1 was active refresh their catalog across an additive
/// version 2 activation + write and deliver only the principal's own items,
/// and long-polling consumers parked while version 1 was in the serving window
/// refuse with `ContractMismatch` as soon as version 1 is retired.
// req: RAP-005, RAP-007, RAP-013, EVT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_polling_protected_consumer_refreshes_across_additive_activation_and_refuses_retirement()
-> TestResult<()> {
    const RETIRE_ORG: [u8; 16] = [0x42; 16];
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture: predecessor,
    } = deploy(&temporary).await?;
    let writer = capability(&mut client, &admin, &predecessor, 0x51, Bindings::Full).await?;
    let health = health_reader(&mut client, &admin).await?;
    let stats = stats_reader(&mut client, &admin).await?;

    let endpoint = Endpoint::from_shared(format!("http://{address}"))?;
    let wait_options = EventConsumerOptions {
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 15_000_000_000,
    };
    let refused = |error: ApplicationClientError| format!("refused {:?}", code::<()>(&Err(error)));

    // Part A: park unary pull, server-stream, and contextual pull at v1, then
    // activate additive v2 and write v2 rows.
    let stream_a = consumer(&predecessor, "DocumentAdded", "longpoll-stream")?;
    let writer_a1 = writer.clone();
    let endpoint_a1 = endpoint.clone();
    let unary_task = tokio::spawn(async move {
        let mut c = StableApplicationClient::connect(endpoint_a1).await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            c.consume_event_stream(&stream_a, wait_options, &writer_a1)
                .await,
        )
    });

    let rpc_a = consumer(&predecessor, "DocumentAdded", "longpoll-rpc")?;
    let writer_a2 = writer.clone();
    let endpoint_a2 = endpoint.clone();
    let rpc_task = tokio::spawn(async move {
        let mut c = StableApplicationClient::connect(endpoint_a2).await?;
        match c
            .stream_event_consumer(&rpc_a, wait_options, &writer_a2)
            .await
        {
            Ok(mut s) => Ok::<_, Box<dyn std::error::Error + Send + Sync>>(s.message().await),
            Err(error) => Ok(Err(error)),
        }
    });

    let ctx_a = consumer(&predecessor, "TriageDocument", "longpoll-contextual")?;
    let writer_a3 = writer.clone();
    let endpoint_a3 = endpoint.clone();
    let ctx_task = tokio::spawn(async move {
        let mut c = StableApplicationClient::connect(endpoint_a3).await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            c.consume_contextual_subscription(&ctx_a, 15_000_000_000, &writer_a3)
                .await,
        )
    });

    wait_for_commit_subscribers(&mut client, &stats, 3).await?;
    activate_additive_successor(&mut client, &admin).await?;

    let mut stable = StableApplicationClient::connect(endpoint.clone()).await?;
    for (request_key, document, owner) in [("hidden-v2", 0x03, OTHER), ("visible-v2", 0x04, OWNER)]
    {
        let written = stable
            .execute_command(
                create_owned_document_at(None, request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }

    let mut answers = Vec::new();
    answers.push((
        "additive wakeup unary pull",
        match unary_task.await?? {
            Ok(batch) => {
                let docs = batch
                    .events
                    .iter()
                    .map(delivered_document)
                    .collect::<TestResult<Vec<_>>>()?;
                format!("docs={docs:?}")
            }
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "additive wakeup server-stream",
        match rpc_task.await?? {
            Ok(Some(batch)) => {
                let docs = batch
                    .events
                    .iter()
                    .map(delivered_document)
                    .collect::<TestResult<Vec<_>>>()?;
                format!("docs={docs:?}")
            }
            Ok(None) => "end of stream".to_owned(),
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "additive wakeup contextual pull",
        match ctx_task.await?? {
            Ok(batch) => {
                let [item] = batch.items.as_slice() else {
                    return Err(test_failure(format!(
                        "expected one contextual item: {batch:?}"
                    )));
                };
                let doc = delivered_document(&item.delivery)?;
                let notes = item
                    .hydrations
                    .iter()
                    .find(|hydration| hydration.name == "notes")
                    .map(|hydration| hydration.outcome.as_str())
                    .unwrap_or("missing");
                format!("doc={doc} notes={notes}")
            }
            Err(error) => refused(error),
        },
    ));

    // Wait for Part A's subscriber leases to drop before counting Part B's.
    timeout(Duration::from_secs(10), async {
        loop {
            let s = client
                .stats(
                    v1::StatsRequest {
                        request_id: fresh_request_id_bytes()?,
                    },
                    &stats,
                )
                .await?;
            if s.active_commit_subscribers == 0 {
                break Ok::<(), Box<dyn std::error::Error + Send + Sync>>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| test_failure("Part A subscribers did not drain"))??;

    // Part B: park unary pull, server-stream, and contextual pull while v1 is
    // in [v1, v2], then retire v1 from the serving window and write at v2.
    let stream_b = consumer_in_org(&predecessor, RETIRE_ORG, "DocumentAdded", "retire-stream")?;
    let writer_b1 = writer.clone();
    let endpoint_b1 = endpoint.clone();
    let retire_unary_task = tokio::spawn(async move {
        let mut c = StableApplicationClient::connect(endpoint_b1).await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            c.consume_event_stream(&stream_b, wait_options, &writer_b1)
                .await,
        )
    });

    let rpc_b = consumer_in_org(&predecessor, RETIRE_ORG, "DocumentAdded", "retire-rpc")?;
    let writer_b2 = writer.clone();
    let endpoint_b2 = endpoint.clone();
    let retire_rpc_task = tokio::spawn(async move {
        let mut c = StableApplicationClient::connect(endpoint_b2).await?;
        match c
            .stream_event_consumer(&rpc_b, wait_options, &writer_b2)
            .await
        {
            Ok(mut s) => Ok::<_, Box<dyn std::error::Error + Send + Sync>>(s.message().await),
            Err(error) => Ok(Err(error)),
        }
    });

    let ctx_b = consumer_in_org(
        &predecessor,
        RETIRE_ORG,
        "TriageDocument",
        "retire-contextual",
    )?;
    let writer_b3 = writer.clone();
    let endpoint_b3 = endpoint.clone();
    let retire_ctx_task = tokio::spawn(async move {
        let mut c = StableApplicationClient::connect(endpoint_b3).await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            c.consume_contextual_subscription(&ctx_b, 15_000_000_000, &writer_b3)
                .await,
        )
    });

    wait_for_commit_subscribers(&mut client, &stats, 3).await?;
    retire_predecessor_from_serving_window(&mut client, &admin).await?;
    let written = stable
        .execute_command(
            create_owned_document_in_org(None, RETIRE_ORG, "visible-retired", 0x06, OWNER)?,
            one_attempt(),
            &writer,
        )
        .await?;
    assert_eq!(written.outcome.as_deref(), Some("Created"));

    answers.push((
        "retired wakeup unary pull",
        match retire_unary_task.await?? {
            Ok(batch) => {
                let docs = batch
                    .events
                    .iter()
                    .map(delivered_document)
                    .collect::<TestResult<Vec<_>>>()?;
                format!("unexpected docs={docs:?}")
            }
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "retired wakeup server-stream",
        match retire_rpc_task.await?? {
            Ok(Some(batch)) => {
                let docs = batch
                    .events
                    .iter()
                    .map(delivered_document)
                    .collect::<TestResult<Vec<_>>>()?;
                format!("unexpected docs={docs:?}")
            }
            Ok(None) => "end of stream".to_owned(),
            Err(error) => refused(error),
        },
    ));
    answers.push((
        "retired wakeup contextual pull",
        match retire_ctx_task.await?? {
            Ok(batch) => format!("unexpected items={}", batch.items.len()),
            Err(error) => refused(error),
        },
    ));

    assert_authoritative_components_healthy(&mut client, &health).await?;
    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;

    assert_eq!(
        answers,
        vec![
            ("additive wakeup unary pull", "docs=[4]".to_owned()),
            ("additive wakeup server-stream", "docs=[4]".to_owned()),
            (
                "additive wakeup contextual pull",
                "doc=4 notes=Found".to_owned()
            ),
            (
                "retired wakeup unary pull",
                "refused Some(\"ContractMismatch\")".to_owned()
            ),
            (
                "retired wakeup server-stream",
                "refused Some(\"ContractMismatch\")".to_owned()
            ),
            (
                "retired wakeup contextual pull",
                "refused Some(\"ContractMismatch\")".to_owned()
            ),
        ],
        "long-polling consumers must refresh across additive activation, refuse in-flight retirement, and keep the database ready"
    );
    Ok(())
}

/// A `TailEvents` call parked while version 1 is active refreshes its catalog
/// across an additive version 2 activation + write, releases only visible
/// events for a protected caller (and all matching events for an unrestricted
/// caller), and never marks the database not ready.
// req: EVT-003, RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_polling_event_tail_refreshes_across_additive_activation_and_keeps_the_database_ready()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let Deployed {
        mut process,
        address,
        mut client,
        admin,
        fixture,
    } = deploy(&temporary).await?;
    let writer = capability(&mut client, &admin, &fixture, 0x51, Bindings::Full).await?;
    let unrestricted = create_capability(
        &mut client,
        &admin,
        v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![v1::CapabilityPermission {
                permission: Some(Permission::ReadCommit(v1::Unit {})),
            }],
            max_scan_rows: 100,
            ..Default::default()
        },
    )
    .await?;
    let health = health_reader(&mut client, &admin).await?;
    let stats = stats_reader(&mut client, &admin).await?;

    let endpoint = Endpoint::from_shared(format!("http://{address}"))?;
    let selection = replay_request()?.selection;

    let writer_tail = writer.clone();
    let endpoint_protected = endpoint.clone();
    let selection_protected = selection.clone();
    let protected_tail = tokio::spawn(async move {
        let mut tail_client = RiffDbClient::connect(endpoint_protected).await?;
        let req = v1::TailEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection: selection_protected,
            after_event_id: None,
            page: Some(v1::PageRequest {
                limit: Some(10),
                cursor: None,
            }),
            maximum_wait_nanos: 15_000_000_000,
            observed_history_incarnation: 0,
        };
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            tail_client.tail_events(req, &writer_tail).await,
        )
    });

    let endpoint_unrestricted = endpoint.clone();
    let unrestricted_tail = tokio::spawn(async move {
        let mut tail_client = RiffDbClient::connect(endpoint_unrestricted).await?;
        let req = v1::TailEventsRequest {
            request_id: fresh_request_id_bytes()?,
            selection,
            after_event_id: None,
            page: Some(v1::PageRequest {
                limit: Some(10),
                cursor: None,
            }),
            maximum_wait_nanos: 15_000_000_000,
            observed_history_incarnation: 0,
        };
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            tail_client.tail_events(req, &unrestricted).await,
        )
    });

    wait_for_commit_subscribers(&mut client, &stats, 2).await?;
    activate_additive_successor(&mut client, &admin).await?;

    let mut stable = StableApplicationClient::connect(endpoint).await?;
    for (request_key, document, owner) in [("hidden-v2", 0x03, OTHER), ("visible-v2", 0x04, OWNER)]
    {
        let written = stable
            .execute_command(
                create_owned_document_at(None, request_key, document, owner)?,
                one_attempt(),
                &writer,
            )
            .await?;
        assert_eq!(written.outcome.as_deref(), Some("Created"));
    }

    let event_docs = |response: Result<v1::TailEventsResponse, ClientError>| match response {
        Ok(resp) => {
            let docs = resp
                .page
                .map(|page| {
                    page.items
                        .into_iter()
                        .filter_map(|item| {
                            item.fields
                                .into_iter()
                                .find(|field| field.name == "doc_id")
                                .and_then(|field| field.value)
                                .and_then(|value| match value.kind {
                                    Some(v1::value::Kind::UuidValue(bytes)) => {
                                        bytes.first().copied()
                                    }
                                    _ => None,
                                })
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            format!("docs={docs:?}")
        }
        Err(error) => format!("refused {}", refusal(&error)),
    };

    let protected_answer = event_docs(protected_tail.await??);
    let unrestricted_answer = event_docs(unrestricted_tail.await??);
    assert_authoritative_components_healthy(&mut client, &health).await?;

    drop(stable);
    drop(client);
    process.shutdown_cleanly()?;

    assert_eq!(
        protected_answer, "docs=[4]",
        "protected TailEvents must release only the principal's own v2 event"
    );
    assert!(
        unrestricted_answer == "docs=[3]" || unrestricted_answer == "docs=[3, 4]",
        "unrestricted TailEvents must materialize v2 events cleanly, got {unrestricted_answer}"
    );
    Ok(())
}

async fn assert_authoritative_components_healthy(
    client: &mut RiffDbClient,
    health: &CallMetadata,
) -> TestResult<()> {
    let response = client
        .health(
            v1::HealthRequest {
                request_id: Some(fresh_request_id_bytes()?),
            },
            health,
        )
        .await?;
    let Some(v1::health_response::Result::Authenticated(report)) = response.result else {
        return Err(test_failure(format!(
            "expected authenticated health report: {response:?}"
        )));
    };
    assert_ne!(
        report.status,
        v1::HealthStatus::NotReady as i32,
        "database readiness must not be withdrawn: {report:?}"
    );
    for required in [
        v1::HealthComponentKind::AuthoritativeStorage,
        v1::HealthComponentKind::Catalog,
        v1::HealthComponentKind::CommitCoordinator,
        v1::HealthComponentKind::Projection,
        v1::HealthComponentKind::Replication,
    ] {
        let status = report
            .components
            .iter()
            .find(|component| component.component == required as i32)
            .map(|component| component.status);
        assert_eq!(
            status,
            Some(v1::HealthComponentStatus::Healthy as i32),
            "component {required:?} must stay Healthy: {report:?}"
        );
    }
    Ok(())
}
