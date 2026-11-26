#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! The conversion of `riffdbd --convert-storage` (`ADR-0384`, WP-976) keeps
//! every durable class a pinned earlier binary wrote through its public API:
//! entities, commits, events, outcomes and idempotency records, audit facts,
//! capabilities, consumer checkpoints, outbox rows and the application
//! frontier, and removes only the validated Retired follower registration.
#[allow(dead_code)]
#[path = "../replication_follower/support.rs"]
mod support;

#[allow(dead_code)]
#[path = "previous_binaries.rs"]
mod previous_binaries;

#[allow(dead_code)]
#[path = "conversion_host_cli.rs"]
mod host_cli;

use host_cli::{CONVERTED, LogicalContent, convert, logical_content, stderr, stdout};
use previous_binaries::{
    Operator, Pinned, bootstrap_with_descriptor, commit_workload, start, workload_budget,
};
use riffdb_client_rust::generated::GeneratedCommand as _;
use riffdb_client_rust::generated::legal_spend::{AllocateBudget, Amount, CONTRACT_LINEAGE};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, RiffDbClient, app_v1, generate_capability_id,
    generate_request_id, v1,
};
use riffdb_storage_api::ChangelogLineageV3;
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};
use support::Fixture;

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");
const FIXTURE_HOST: &str = env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture");
const STREAM_MODULE: &str = include_str!("../grpc/fixtures/budget_allocations.riffr");
const STREAM_OPERATION: &str = "BudgetAllocations";
const CONSUMER_NAME: &str = "conversion-classes-consumer";
const ALLOCATIONS: usize = 6;
/// Allocations committed while the outbox destination delivers.
const DELIVERED: usize = 3;
/// Events the consumer pulls and acknowledges, fewer than the allocations so
/// its checkpoint sits strictly inside the stream.
const ACKNOWLEDGED: usize = 3;

const AUDIT: &str = "audit";
const HISTORY: &str = "changelog_history/v3";
const HOLDS: &str = "replication_source_holds/v1";

/// The tables holding each class CVT-009 names, which the fixture must hold
/// rows of before conversion and the conversion must keep byte-identical.
///
/// Both pinned writers keep a command's events, provenance and outbox
/// intents in its segment-owned `commits` row rather than in the standalone
/// `events`, `provenance` and `outbox` tables, which they leave empty: those
/// classes are proven present through the public API (the consumer pulls the
/// events, the pending listing names the undelivered intents) and kept by the
/// `commits` rows. `outbox_status` holds the delivered intents' status, the
/// `idempotency` row the terminal execution failure, `event_consumers` the
/// checkpoint and `event_consumer_deliveries` the scheduled retry.
const KEPT_CLASSES: [&str; 10] = [
    "entities",
    "commits",
    "idempotency",
    "capabilities",
    "capability_tokens",
    "audit_by_request",
    "event_consumers",
    "event_consumer_deliveries",
    "outbox_status",
    "reactive_modules",
];

/// Tables the pinned writers leave empty in favour of the `commits` row; the
/// conversion must keep them empty.
const SEGMENT_OWNED: [&str; 3] = ["events", "provenance", "outbox"];

fn request_id() -> Vec<u8> {
    generate_request_id().unwrap().into_bytes().to_vec()
}

/// The lineage of the cleanly stopped store at `database`, read-only.
fn lineage_of(database: &Path) -> ChangelogLineageV3 {
    use redb::{ReadableDatabase as _, TableDefinition};
    let key = riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
        .metadata_key()
        .unwrap();
    let engine = redb::Builder::new().open_read_only(database).unwrap();
    let read = engine.begin_read().unwrap();
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    let row = meta.get(key).unwrap().unwrap();
    riffdb_storage_api::decode_changelog_history_state_v3(row.value())
        .unwrap()
        .value()
        .lineage()
}

/// One allocation whose `allocated_amount + amount` exceeds `decimal<28,2>`:
/// the command fails deterministically with an arithmetic fault, which the
/// writer records as a terminal `ExecutionFailed` idempotency record.
async fn fail_one_allocation(client: &mut RiffDbClient, operator: &Operator) {
    let (organization_id, fiscal_year) = workload_budget();
    let command = AllocateBudget {
        idempotency_key: "classes-overflowing-allocation".to_owned(),
        organization_id,
        fiscal_year,
        matter_id: [0x33; 16],
        amount: Amount::from_minor_units(9_999_999_999_999_999_999_999_999_999).unwrap(),
    }
    .idempotent_command()
    .unwrap();
    let error = client
        .execute_with_retry(&command, AttemptBudget::new(1).unwrap(), &operator.metadata)
        .await
        .expect_err("an overflowing allocation fails");
    // A replay of the same idempotency key serves the same terminal failure.
    let replay = client
        .execute_with_retry(&command, AttemptBudget::new(1).unwrap(), &operator.metadata)
        .await
        .expect_err("the replay serves the recorded failure");
    assert_eq!(format!("{error:?}"), format!("{replay:?}"));
}

/// Publishes the budget stream module and returns its hash.
async fn publish_stream_module(
    client: &mut RiffDbClient,
    operator: &Operator,
    contract: &v1::ContractDescriptor,
) -> Vec<u8> {
    let publication = client
        .deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                contract: Some(app_v1::ContractSelector {
                    lineage: contract.contract_lineage.clone(),
                    version: contract.contract_version,
                    bundle_hash: contract.bundle_hash.clone(),
                }),
                source: STREAM_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: request_id(),
            },
            &operator.metadata,
        )
        .await
        .expect("publish the stream module");
    assert_eq!(
        publication.outcome,
        app_v1::ReactiveModuleDeploymentOutcome::Published as i32,
        "{publication:?}"
    );
    publication.module.expect("a published module").module_hash
}

/// A capability that consumes the budget stream.
async fn consumer_capability(
    client: &mut RiffDbClient,
    operator: &Operator,
    module_hash: &[u8],
) -> CallMetadata {
    use v1::capability_permission::Permission;
    // Canonical order: ReadHealth (15) precedes ConsumeEventStream (27).
    normal_capability(
        client,
        operator,
        "conversion-classes-consumer",
        vec![
            Permission::ReadHealth(v1::Unit {}),
            Permission::ConsumeEventStream(v1::ReactiveOperationPermission {
                contract_lineage: CONTRACT_LINEAGE.to_owned(),
                reactive_module_hash: module_hash.to_vec(),
                operation_name: STREAM_OPERATION.to_owned(),
            }),
        ],
    )
    .await
}

/// One ordinary capability `operator` issues to `principal` with
/// `permissions`, given in canonical order.
async fn normal_capability(
    client: &mut RiffDbClient,
    operator: &Operator,
    principal: &str,
    permissions: Vec<v1::capability_permission::Permission>,
) -> CallMetadata {
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id().unwrap().into_bytes().to_vec(),
                principal_id: principal.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3_600,
                audiences: vec!["replication-process-test".to_owned()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: permissions
                        .into_iter()
                        .map(|permission| v1::CapabilityPermission {
                            permission: Some(permission),
                        })
                        .collect(),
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
            },
            &operator.metadata,
        )
        .await
        .expect("create an ordinary capability");
    let Some(v1::create_capability_response::Result::Normal(result)) = response.result else {
        panic!("an ordinary capability result");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        panic!("an issued capability");
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

/// Pulls the first `ACKNOWLEDGED + 1` events of the budget stream as one
/// durable consumer, acknowledges all but the last, which advances its
/// checkpoint, and negatively acknowledges the last, which leaves it a
/// scheduled retry.
async fn consume_acknowledge_and_retry(
    client: &mut RiffDbClient,
    consumer: &CallMetadata,
    module_hash: &[u8],
) {
    let (organization_id, _) = workload_budget();
    let selection = v1::EventConsumerSelection {
        reactive_module_hash: module_hash.to_vec(),
        operation_name: STREAM_OPERATION.to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "organization_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(organization_id.to_vec())),
            }),
        }],
        consumer_name: CONSUMER_NAME.to_owned(),
    };
    let pulled = client
        .consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id(),
                selection: Some(selection.clone()),
                batch_limit: ACKNOWLEDGED as u32 + 1,
                in_flight_limit: ACKNOWLEDGED as u32 + 1,
                lease_seconds: 300,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            consumer,
        )
        .await
        .expect("pull the budget stream");
    assert_eq!(pulled.events.len(), ACKNOWLEDGED + 1, "{pulled:?}");
    for (ordinal, consumed) in pulled.events.into_iter().enumerate() {
        let event = consumed.event.expect("a consumed event");
        let settled = if ordinal < ACKNOWLEDGED {
            client
                .acknowledge_event_stream(
                    v1::AcknowledgeEventStreamRequest {
                        request_id: request_id(),
                        selection: Some(selection.clone()),
                        event_id: event.event_id,
                        lease_token: consumed.lease_token,
                        history_incarnation: event.history_incarnation,
                    },
                    consumer,
                )
                .await
                .expect("acknowledge one event")
        } else {
            client
                .negative_acknowledge_event_stream(
                    v1::NegativeAcknowledgeEventStreamRequest {
                        request_id: request_id(),
                        selection: Some(selection.clone()),
                        event_id: event.event_id,
                        lease_token: consumed.lease_token,
                        history_incarnation: event.history_incarnation,
                        retry_delay_nanos: 60_000_000_000,
                    },
                    consumer,
                )
                .await
                .expect("negatively acknowledge one event")
        };
        assert_eq!(
            settled.result,
            v1::EventConsumerMutationResult::Applied as i32,
            "{settled:?}"
        );
    }
}

/// Registers a follower hold and retires it, leaving one validated Retired
/// registration.
async fn retired_registration(
    client: &mut RiffDbClient,
    operator: &Operator,
    lineage: ChangelogLineageV3,
) {
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![0x72; 16],
    };
    let registered = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(),
                target: Some(target.clone()),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &operator.metadata,
        )
        .await
        .expect("register a follower");
    let Some(v1::register_follower_response::Result::Receipt(registered)) = registered.result
    else {
        panic!("a registration receipt: {registered:?}");
    };
    let retired = client
        .retire_follower(
            v1::RetireFollowerRequest {
                request_id: request_id(),
                target: Some(target),
                registration_generation: registered.registration_generation,
            },
            &operator.metadata,
        )
        .await
        .expect("retire the follower");
    assert!(
        matches!(
            retired.result,
            Some(v1::retire_follower_response::Result::Receipt(_))
        ),
        "{retired:?}"
    );
}

/// The outbox intents the daemon lists as pending, at most 10.
async fn pending_outbox(client: &mut RiffDbClient, inspector: &CallMetadata) -> usize {
    let pending = client
        .list_pending_outbox_deliveries(
            v1::ListPendingOutboxDeliveriesRequest {
                request_id: request_id(),
                page: Some(v1::PageRequest {
                    limit: Some(10),
                    cursor: None,
                }),
            },
            inspector,
        )
        .await
        .expect("list the pending outbox deliveries");
    pending.page.expect("a pending delivery page").items.len()
}

/// Waits, bounded by a deadline, until the daemon's own outbox dispatcher
/// has delivered every pending intent, as its public pending listing shows.
async fn outbox_drained(client: &mut RiffDbClient, inspector: &CallMetadata) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let pending = pending_outbox(client, inspector).await;
        if pending == 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the outbox never drained: {pending} pending"
        );
        // Bounded polling of an external process's dispatcher, not test
        // synchronisation.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A store `pinned` wrote through its public API alone, holding every class
/// CVT-009 names at once, cleanly stopped.
///
/// The first daemon runs with the durable-local outbox destination, which
/// delivers the first allocations' intents and records their delivered
/// status; the second runs without one, so the later allocations' intents
/// stay pending.
async fn written_with_every_class(pinned: Pinned) -> Fixture {
    use v1::capability_permission::Permission;
    let fixture = Fixture::new();
    let config = fixture.config("primary");
    // The first start initializes the store; its lineage names the follower
    // registration's target.
    start(&pinned.binary(), &config).stop();
    let lineage = lineage_of(&fixture.database("primary"));
    let document = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        format!("{document}[maintenance.outbox]\nkind = \"durable_local\"\n"),
    )
    .unwrap();
    let mut daemon = start(&pinned.binary(), &config);
    let mut client = fixture.client("primary").await;
    let (operator, contract) = bootstrap_with_descriptor(&mut client, fixture.root()).await;
    commit_workload(&mut client, &operator, 0, DELIVERED).await;
    fail_one_allocation(&mut client, &operator).await;
    let inspector = normal_capability(
        &mut client,
        &operator,
        "conversion-classes-inspector",
        vec![Permission::InspectOutbox(v1::Unit {})],
    )
    .await;
    outbox_drained(&mut client, &inspector).await;
    drop(client);
    daemon.stop();

    fs::write(&config, document).unwrap();
    let mut daemon = start(&pinned.binary(), &config);
    let mut client = fixture.client("primary").await;
    commit_workload(&mut client, &operator, DELIVERED, ALLOCATIONS - DELIVERED).await;
    assert_eq!(
        pending_outbox(&mut client, &inspector).await,
        ALLOCATIONS - DELIVERED,
        "{pinned:?}: the later allocations' outbox intents stay pending"
    );
    let module_hash = publish_stream_module(&mut client, &operator, &contract).await;
    let consumer = consumer_capability(&mut client, &operator, &module_hash).await;
    consume_acknowledge_and_retry(&mut client, &consumer, &module_hash).await;
    retired_registration(&mut client, &operator, lineage).await;
    drop(client);
    daemon.stop();
    fixture
}

/// Runs the fixture host to the `validated` edge, which hydrates the history
/// stubs the final host would, and stops before any marker or cut.
fn prepare_only(config: &Path) {
    let output = convert(
        Path::new(FIXTURE_HOST),
        config,
        &[],
        &[
            ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
            ("RIFFDB_TEST_CONVERSION_CUT", "validated"),
        ],
    );
    assert!(!output.status.success(), "{}", stderr(&output));
}

fn rows<'a>(content: &'a LogicalContent, table: &str) -> &'a [(Vec<u8>, Vec<u8>)] {
    content
        .get(table)
        .unwrap_or_else(|| panic!("the store has no {table} table"))
}

/// Every kept table is byte-identical; the cut adds exactly one Audit row
/// (its V2ToV3 fact) and one history row and changes no earlier one; the
/// validated Retired registration is removed.
fn assert_only_the_cut_changed(
    pinned: Pinned,
    pruned: bool,
    prepared: &LogicalContent,
    converted: &LogicalContent,
) {
    // The application frontier: the next application sequence in META.
    let frontier = |content: &LogicalContent| {
        rows(content, "meta")
            .iter()
            .find(|(key, _)| key.as_slice() == b"next_application_sequence")
            .map(|(_, value)| value.clone())
            .expect("the application frontier")
    };
    assert_eq!(
        frontier(converted),
        frontier(prepared),
        "{pinned:?} pruned={pruned}"
    );
    for (table, before) in prepared {
        if table == "meta" {
            continue;
        }
        let after = rows(converted, table);
        if table == AUDIT || table == HISTORY {
            assert_eq!(
                after.len(),
                before.len() + 1,
                "{pinned:?} pruned={pruned} {table}"
            );
            assert_eq!(
                &after[..before.len()],
                &before[..],
                "{pinned:?} pruned={pruned} {table}"
            );
        } else if table == HOLDS {
            assert!(after.is_empty(), "{pinned:?} pruned={pruned} {table}");
        } else {
            assert_eq!(after, &before[..], "{pinned:?} pruned={pruned} {table}");
        }
    }
}

/// Prunes `database`'s retained history with `pinned`'s own offline
/// `riffdb retention prune`, as an operator would before converting.
fn prune(pinned: Pinned, database: &Path) {
    let output = std::process::Command::new(pinned.cli())
        .env_clear()
        .args(["retention", "prune", "--output", "json", "--database-path"])
        .arg(database)
        .args(["--target-sequence", "1"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{pinned:?}: {}{}",
        stdout(&output),
        stderr(&output)
    );
    // The prune moved the retention watermark and tombstoned history.
    let text = stdout(&output);
    assert!(
        text.contains("\"watermark_sequence\":\"1\"")
            && !text.contains("\"tombstone_count\":\"0\""),
        "{pinned:?}: {text}"
    );
}

// req: CVT-009
/// A store each pinned binary wrote through its public API, holding entities,
/// commits, events, an idempotency record, capabilities, an acknowledged
/// durable consumer, outbox rows and a retired follower registration, pruned
/// by that binary's own offline retention or not, is converted keeping every
/// one of those rows byte-identical: the cut adds only its V2ToV3 audit fact
/// and history row and removes only the Retired registration, and a rerun
/// reports the same conversion and changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_conversion_keeps_every_class_each_pinned_binary_wrote() {
    for (pinned, pruned) in [
        (Pinned::V025, false),
        (Pinned::V025, true),
        (Pinned::PreviousMain, false),
        (Pinned::PreviousMain, true),
    ] {
        let fixture = written_with_every_class(pinned).await;
        let database = fixture.database("primary");
        let config = fixture.config("primary");
        if pruned {
            prune(pinned, &database);
        }
        prepare_only(&config);
        let prepared = logical_content(&database);
        // Every command segment, with its events, provenance and outbox
        // intents, is held inline in its `commits` row, none as a history
        // stub, so the byte comparison covers those classes.
        assert!(
            rows(&prepared, "commits")
                .iter()
                .all(|(_, value)| !value.starts_with(b"RDBHST01")),
            "{pinned:?} pruned={pruned}: a commits row is a history stub"
        );
        for table in KEPT_CLASSES.iter().chain(&[AUDIT, HOLDS]) {
            assert!(
                !rows(&prepared, table).is_empty(),
                "{pinned:?} pruned={pruned}: the fixture holds no {table} row"
            );
        }
        assert_eq!(
            rows(&prepared, HOLDS).len(),
            1,
            "{pinned:?} pruned={pruned}: one retired registration"
        );

        let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(
            stdout(&output),
            CONVERTED,
            "{pinned:?} pruned={pruned}: {}",
            stderr(&output)
        );
        let converted = logical_content(&database);
        assert_only_the_cut_changed(pinned, pruned, &prepared, &converted);
        // Pruning moves retained provenance into its own table, which the
        // comparison above keeps byte-identical; unpruned, the segment-owned
        // tables stay empty.
        for table in SEGMENT_OWNED.iter().filter(|_| !pruned) {
            assert!(
                rows(&converted, table).is_empty(),
                "{pinned:?} pruned={pruned} {table}"
            );
        }
        for table in KEPT_CLASSES {
            assert_eq!(
                rows(&converted, table),
                rows(&prepared, table),
                "{pinned:?} pruned={pruned} {table}"
            );
        }

        let rerun = convert(Path::new(RIFFDBD), &config, &[], &[]);
        assert_eq!(
            stdout(&rerun),
            CONVERTED,
            "{pinned:?} pruned={pruned}: {}",
            stderr(&rerun)
        );
        assert_eq!(
            logical_content(&database),
            converted,
            "{pinned:?} pruned={pruned}"
        );
    }
}
