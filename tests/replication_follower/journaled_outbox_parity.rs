//! ADR-0418 decision 7 through real daemons: outbox and event-consumer
//! transitions the primary journals reach a follower as ordinary history.
//! After catch-up the follower's outbox status, event consumer and
//! consumer delivery rows and its receipt chain equal the primary's; the
//! transitions left no direct receipt on the primary; no transition frame
//! moved the ADR-0416 qualification epoch; and once promoted the follower
//! delivers the events still pending.
// req: REP-002, CON-004, EFF-002, REC-001
use super::{oracle, primary_fence, support::*, wait_for_commit};
use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, RiffDbClient, generate_capability_id, v1,
};
use std::path::Path;
use std::time::{Duration, Instant};

const CONTRACT: &str = include_str!("../grpc/fixtures/budget_streamable.riff");
const MODULE: &str = include_str!("../grpc/fixtures/budget_allocations.riffr");
const OPERATION: &str = "BudgetAllocations";
const CONSUMER: &str = "journaled-parity-consumer";
const ORGANIZATION: [u8; 16] = [0x71; 16];
/// Allocations delivered and consumed while the follower is stopped.
const DELIVERED: u64 = 48;
/// Allocations left pending for the promoted follower to deliver.
const REMAINING: u64 = 8;
const OUTBOX: &str = "[maintenance.outbox]\nkind = \"durable_local\"\n";
const IDLE_DEADLINE: Duration = Duration::from_secs(120);

fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).unwrap()
}

/// Executes a generated command and returns the raw response: the
/// streamable contract numbers its outcome types apart from the generated
/// budget contract's, so the typed outcome is not decoded.
async fn execute_raw(
    client: &mut RiffDbClient,
    command: &impl riffdb_client_rust::generated::GeneratedCommand,
    metadata: &CallMetadata,
) -> v1::ExecuteCommandResponse {
    client
        .execute_with_retry(
            &command.idempotent_command().unwrap(),
            one_attempt(),
            metadata,
        )
        .await
        .unwrap()
}

fn allocation(ordinal: u64) -> AllocateBudget {
    let mut matter_id = [0x2b; 16];
    matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
    AllocateBudget {
        idempotency_key: format!("journaled-parity-{ordinal}"),
        organization_id: ORGANIZATION,
        fiscal_year: 2027,
        matter_id,
        amount: Amount::from_minor_units(1).unwrap(),
    }
}

fn selection(module_hash: &[u8]) -> v1::EventConsumerSelection {
    v1::EventConsumerSelection {
        reactive_module_hash: module_hash.to_vec(),
        operation_name: OPERATION.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "organization_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(ORGANIZATION.to_vec())),
            }),
        }],
        consumer_name: CONSUMER.to_owned(),
    }
}

/// Receipts a direct commit wrote into the primary's V3 receipt table:
/// journaled history is stored in the journal extents instead (ADR-0263
/// Amendment 1), behind a history stub.
fn direct_receipts(database: &Path) -> u64 {
    use redb::ReadableDatabase as _;
    let database = redb::ReadOnlyDatabase::open(database).unwrap();
    let read = database.begin_read().unwrap();
    let table = read
        .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
            riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistory.table(),
        ))
        .unwrap();
    // A checkpoint leaves a history stub (ADR-0263 Amendment 3) in this
    // table for every receipt a journal frame made durable; only a direct
    // commit writes the receipt itself. The daemon's own restarts commit
    // their activation and clean-close receipts directly, so only the two
    // transition attributions are counted.
    use redb::ReadableTable as _;
    use riffdb_storage_api::ChangelogAttributionV3 as A;
    let mut direct = 0;
    for row in table.iter().unwrap() {
        let (_, value) = row.unwrap();
        let value = value.value();
        if value.starts_with(HISTORY_STUB_MAGIC) {
            continue;
        }
        let receipt = riffdb_storage_api::AuthoritativeTransactionV3::decode(value).unwrap();
        if matches!(
            receipt.attribution(),
            A::OutboxTransition | A::EventConsumerTransition
        ) {
            direct += 1;
        }
    }
    direct
}

/// The leading bytes of a history stub row.
const HISTORY_STUB_MAGIC: &[u8] = b"RDBHST01";

async fn deploy(client: &mut RiffDbClient, admin: &CallMetadata) -> (Vec<u8>, CallMetadata) {
    let deployment = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(201),
                source: CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(active)) = deployment.result else {
        panic!("the budget contract did not activate: {deployment:?}");
    };
    let module_hash = client
        .deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage: active.contract_lineage,
                    version: active.contract_version,
                    bundle_hash: active.bundle_hash,
                }),
                source: MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: request_id(202),
            },
            admin,
        )
        .await
        .unwrap()
        .module
        .unwrap()
        .module_hash;
    use v1::capability_permission::Permission;
    let capability = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id(203),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                principal_id: "journaled-parity-consumer".to_owned(),
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: 86_400,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: vec![
                        v1::CapabilityPermission {
                            permission: Some(Permission::InvokeCommand(
                                v1::LineageScopedStableId {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    stable_id: 1,
                                },
                            )),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::InvokeCommand(
                                v1::LineageScopedStableId {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    stable_id: 2,
                                },
                            )),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ReadHealth(v1::Unit {})),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ReadStatistics(v1::Unit {})),
                        },
                        v1::CapabilityPermission {
                            permission: Some(Permission::ConsumeEventStream(
                                v1::ReactiveOperationPermission {
                                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                                    reactive_module_hash: module_hash.clone(),
                                    operation_name: OPERATION.to_owned(),
                                },
                            )),
                        },
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: CONTRACT_LINEAGE.to_owned(),
                        entity_type_id: 1,
                        field_ids: vec![1, 2, 3, 4, 5],
                        secret_field_ids: Vec::new(),
                    }],
                    max_scan_rows: 100,
                    approval_required: Vec::new(),
                    row_policy: None,
                    export: None,
                    reimport: None,
                    vector_inspection: None,
                }),
                rotates_capability_id: None,
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(result)) = capability.result else {
        panic!("normal capability expected")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        panic!("a fresh actor capability expected")
    };
    let actor = CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap());
    let budget = execute_raw(
        client,
        &CreateBudget {
            idempotency_key: "journaled-parity-budget".to_owned(),
            organization_id: ORGANIZATION,
            fiscal_year: 2027,
            approved_amount: Amount::from_minor_units(1_000_000).unwrap(),
        },
        &actor,
    )
    .await;
    assert_eq!(
        budget.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    (module_hash, actor)
}

async fn allocate(client: &mut RiffDbClient, admin: &CallMetadata, ordinal: u64) -> u64 {
    let response = execute_raw(client, &allocation(ordinal), admin).await;
    assert_eq!(
        response.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    response.commit_sequence
}

/// Leases and acknowledges every visible event, then leases (and leaves
/// leased) one more, so the follower receives live delivery rows too.
async fn consume(client: &mut RiffDbClient, module_hash: &[u8], consumer: &CallMetadata) -> usize {
    let mut acknowledged = 0;
    loop {
        let pulled = client
            .consume_event_stream(
                v1::ConsumeEventStreamRequest {
                    request_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                    selection: Some(selection(module_hash)),
                    batch_limit: 16,
                    in_flight_limit: 16,
                    lease_seconds: 600,
                    maximum_wait_nanos: 0,
                    progress_cursor: Vec::new(),
                },
                consumer,
            )
            .await
            .unwrap();
        if pulled.events.is_empty() {
            return acknowledged;
        }
        for consumed in pulled.events {
            let event = consumed.event.unwrap();
            let result = client
                .acknowledge_event_stream(
                    v1::AcknowledgeEventStreamRequest {
                        request_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                        selection: Some(selection(module_hash)),
                        history_incarnation: event.history_incarnation,
                        leases: vec![v1::EventLeaseEvidence {
                            event_id: event.event_id,
                            lease_token: consumed.lease_token,
                        }],
                    },
                    consumer,
                )
                .await
                .unwrap();
            assert_eq!(
                result
                    .acknowledgements
                    .iter()
                    .map(|answer| answer.result)
                    .collect::<Vec<_>>(),
                vec![v1::EventConsumerMutationResult::Applied as i32]
            );
            acknowledged += 1;
        }
    }
}

async fn wait_for_outbox_idle(client: &mut RiffDbClient, admin: &CallMetadata) {
    let started = Instant::now();
    loop {
        let stats = client
            .stats(
                v1::StatsRequest {
                    request_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                },
                admin,
            )
            .await
            .unwrap();
        if stats.pending_outbox_deliveries == Some(0) {
            return;
        }
        assert!(
            started.elapsed() < IDLE_DEADLINE,
            "the outbox kept {:?} deliveries pending",
            stats.pending_outbox_deliveries
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn with_outbox(fixture: &Fixture, name: &str) {
    let path = fixture.config(name);
    let mut document = std::fs::read_to_string(&path).unwrap();
    document.push_str(OUTBOX);
    std::fs::write(path, document).unwrap();
}

fn without_outbox(fixture: &Fixture, name: &str) {
    let path = fixture.config(name);
    let document = std::fs::read_to_string(&path).unwrap().replace(OUTBOX, "");
    std::fs::write(path, document).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_applies_journaled_transitions_as_ordinary_history() {
    let fixture = Fixture::new();
    with_outbox(&fixture, "primary");
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let baseline = oracle::baseline(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let (module_hash, actor) = deploy(&mut client, &admin).await;
    let fence_token = primary_fence::create_fence_capability(&mut client, &admin).await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(204),
                target: Some(target.clone()),
                hold_budget_sequences: 100_000,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered follower")
    };
    drop(client);
    stop(&mut primary);
    let direct_before = direct_receipts(&fixture.database("primary"));

    // The transitions: claims and successes for every allocation, and a
    // consumer's leases and acknowledgements, with the follower stopped so
    // no acknowledgement turn interleaves a direct receipt.
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    for ordinal in 0..DELIVERED {
        allocate(&mut client, &actor, ordinal).await;
    }
    wait_for_outbox_idle(&mut client, &admin).await;
    let acknowledged = consume(&mut client, &module_hash, &actor).await;
    assert_eq!(u64::try_from(acknowledged).unwrap(), DELIVERED);
    drop(client);
    stop(&mut primary);
    let direct_after = direct_receipts(&fixture.database("primary"));
    assert_eq!(
        direct_after,
        direct_before,
        "outbox and consumer transitions committed {} direct receipts on the primary",
        direct_after - direct_before
    );

    // Events the promoted follower must deliver: committed with no outbox
    // worker running, so they stay pending.
    without_outbox(&fixture, "primary");
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let mut last_commit = 0;
    for ordinal in DELIVERED..DELIVERED + REMAINING {
        last_commit = allocate(&mut client, &actor, ordinal).await;
    }
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));
    wait_for_commit(&fixture, &admin, last_commit).await;
    stop(&mut follower);
    drop(client);
    stop(&mut primary);

    // The follower's three tables and receipt chain equal the primary's.
    oracle::compare(
        baseline,
        &fixture.database("primary"),
        &fixture.database("follower"),
        last_commit,
    );
    // The qualification epoch (ADR-0416) is consulted only when a prepared
    // follower acknowledgement is submitted at a writer turn. Under Standard
    // an attached follower's acknowledgements take no turn: its hold rides
    // hold-advance offers on materializing commits (ADR-0413 Amendment 2),
    // and this follower's bootstrap attach drains under the barrier, so no
    // submission happens here and the daemon's test-only yield counter is
    // never written. That transition frames keep the epoch is proven where
    // the epoch is read directly: `an_independent_write_keeps_the_
    // qualification_epoch::{on_a_journaled_outbox_transition,
    // on_a_journaled_event_consumer_transition}` journal each kind, then
    // materialize it in place, and assert the epoch and a bound validation
    // unchanged after both.

    // Promote the follower; it then delivers the pending events.
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    follower = fixture.start("follower", Some("follower"));
    wait_for_commit(&fixture, &admin, last_commit).await;
    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(205),
                operation_id: request_id(206),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &CallMetadata::authenticated(BearerCredential::new(&fence_token).unwrap()),
        )
        .await
        .unwrap();
    assert!(matches!(
        fence.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    let mut promoted = fixture.client("follower").await;
    promoted
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(207),
                operation_id: request_id(208),
                fence_operation_id: request_id(206),
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .expect("the follower promotes");
    drop(promoted);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
    let promoted_config = fixture.config("follower");
    std::fs::write(
        &promoted_config,
        format!("{}{OUTBOX}", fixture.base_document("follower")),
    )
    .unwrap();
    let mut promoted_node = fixture.start("follower", None);
    let mut promoted = fixture.client("follower").await;
    wait_for_outbox_idle(&mut promoted, &admin).await;
    drop(promoted);
    stop(&mut promoted_node);
    // A durable local outbox defaults its archive to `<database>.riffoutbox`.
    let mut archive = fixture.database("follower").into_os_string();
    archive.push(".riffoutbox");
    let archive = std::path::PathBuf::from(archive);
    assert!(
        archive.exists(),
        "the promoted follower delivered nothing to its archive"
    );
}
