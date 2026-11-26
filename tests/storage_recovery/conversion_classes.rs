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
    CallMetadata::authenticated(
        BearerCredential::new(&normal_token(client, operator, principal, permissions).await)
            .unwrap(),
    )
}

/// The bearer token of one ordinary capability `operator` issues to
/// `principal` with `permissions`, given in canonical order.
async fn normal_token(
    client: &mut RiffDbClient,
    operator: &Operator,
    principal: &str,
    permissions: Vec<v1::capability_permission::Permission>,
) -> String {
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
    created.token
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

/// Gives the stopped node `node` of `fixture` every class CVT-009 names
/// through `pinned`'s public API, as `operator`, against the deployed budget
/// `contract`, its allocations numbered from `first`. Leaves it stopped.
///
/// The first daemon runs with the durable-local outbox destination, which
/// delivers the first allocations' intents and records their delivered
/// status; the second runs without one, so the later allocations' intents
/// stay pending.
async fn class_workload(
    pinned: Pinned,
    fixture: &Fixture,
    node: &str,
    operator: &Operator,
    contract: &v1::ContractDescriptor,
    first: usize,
) {
    use v1::capability_permission::Permission;
    let config = fixture.config(node);
    // The node's own lineage names the follower registration's target.
    let lineage = lineage_of(&fixture.database(node));
    let document = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        format!("{document}[maintenance.outbox]\nkind = \"durable_local\"\n"),
    )
    .unwrap();
    let mut daemon = start(&pinned.binary(), &config);
    let mut client = fixture.client(node).await;
    commit_workload(&mut client, operator, first, DELIVERED).await;
    fail_one_allocation(&mut client, operator).await;
    let inspector = normal_capability(
        &mut client,
        operator,
        "conversion-classes-inspector",
        vec![Permission::InspectOutbox(v1::Unit {})],
    )
    .await;
    outbox_drained(&mut client, &inspector).await;
    drop(client);
    daemon.stop();

    fs::write(&config, document).unwrap();
    let mut daemon = start(&pinned.binary(), &config);
    let mut client = fixture.client(node).await;
    commit_workload(
        &mut client,
        operator,
        first + DELIVERED,
        ALLOCATIONS - DELIVERED,
    )
    .await;
    assert_eq!(
        pending_outbox(&mut client, &inspector).await,
        ALLOCATIONS - DELIVERED,
        "{pinned:?}: the later allocations' outbox intents stay pending"
    );
    let module_hash = publish_stream_module(&mut client, operator, contract).await;
    let consumer = consumer_capability(&mut client, operator, &module_hash).await;
    consume_acknowledge_and_retry(&mut client, &consumer, &module_hash).await;
    retired_registration(&mut client, operator, lineage).await;
    drop(client);
    daemon.stop();
}

/// A primary store `pinned` wrote through its public API alone, holding
/// every class CVT-009 names at once, cleanly stopped.
async fn primary_with_every_class(pinned: Pinned) -> Fixture {
    let fixture = Fixture::new();
    let mut daemon = start(&pinned.binary(), &fixture.config("primary"));
    let mut client = fixture.client("primary").await;
    let (operator, contract) = bootstrap_with_descriptor(&mut client, fixture.root()).await;
    drop(client);
    daemon.stop();
    class_workload(pinned, &fixture, "primary", &operator, &contract, 0).await;
    fixture
}

/// Waits, bounded by a deadline, until the follower serves the budget the
/// primary created, and so everything committed before it.
async fn replicated(client: &mut RiffDbClient, operator: &Operator) {
    use riffdb_types::{EntityKeyBuilder, EntityTypeId};
    let (organization_id, fiscal_year) = workload_budget();
    let mut key = EntityKeyBuilder::new(EntityTypeId::new(1).unwrap());
    key.push_uuid(&organization_id).unwrap();
    key.push_i64(fiscal_year).unwrap();
    let key = key.finish().unwrap().into_bytes();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let found = client
            .get_entity(
                v1::GetEntityRequest {
                    request_id: request_id(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    entity_type_id: 1,
                    entity_key: key.clone(),
                    fields: Some(v1::FieldSelection { field_ids: vec![1] }),
                },
                &operator.metadata,
            )
            .await
            .ok()
            .and_then(|response| response.result);
        if matches!(found, Some(v1::get_entity_response::Result::NotFound(_))) {
            return;
        }
        assert!(Instant::now() < deadline, "the follower never caught up");
        // Bounded polling of an external process's replication, not test
        // synchronisation.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A store `pinned` promoted through its own public live-promotion API, then
/// given every class CVT-009 names, cleanly stopped: the primary bootstraps
/// and deploys the budget contract; a registered follower of the same build
/// replicates it; the primary is fenced and the follower promoted, its
/// promotion receipt kept in its backup root. The promoted node, now a
/// primary, runs the class workload.
async fn promoted_with_every_class(pinned: Pinned) -> Fixture {
    use v1::capability_permission::Permission;
    let fixture = Fixture::new();
    let primary_config = fixture.config("primary");
    start(&pinned.binary(), &primary_config).stop();
    let lineage = lineage_of(&fixture.database("primary"));
    let mut primary = start(&pinned.binary(), &primary_config);
    let mut client = fixture.client("primary").await;
    let (operator, contract) = bootstrap_with_descriptor(&mut client, fixture.root()).await;
    let replication = support::create_replication_capability(&mut client, &operator.metadata).await;
    let fence = CallMetadata::authenticated(
        BearerCredential::new(
            &normal_token(
                &mut client,
                &operator,
                "conversion-classes-fence",
                vec![Permission::FenceReplicationPrimary(v1::Unit {})],
            )
            .await,
        )
        .unwrap(),
    );
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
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
        .expect("register the follower");
    let Some(v1::register_follower_response::Result::Receipt(registered)) = registered.result
    else {
        panic!("{pinned:?}: a registration receipt: {registered:?}");
    };
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start_binary(&pinned.binary(), "follower", Some("follower"));
    let mut promoting = fixture.client("follower").await;
    replicated(&mut promoting, &operator).await;
    let fence_operation = request_id();
    let fenced = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(),
                operation_id: fence_operation.clone(),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &fence,
        )
        .await
        .expect("fence the primary");
    assert!(
        matches!(
            fenced.result,
            Some(v1::fence_replication_primary_response::Result::Receipt(_))
        ),
        "{pinned:?}: {fenced:?}"
    );
    drop(client);
    let promoted = promoting
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(),
                operation_id: request_id(),
                fence_operation_id: fence_operation,
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
            },
            &operator.metadata,
        )
        .await
        .expect("promote the follower");
    let receipt = promoted.receipt.expect("a promotion receipt");
    assert_eq!(
        receipt.history_incarnation,
        lineage.history_incarnation() + 1,
        "{pinned:?}"
    );
    drop(promoting);
    support::stop(&mut follower);
    primary.stop();

    // The promoted store is a primary now: the operator drops its source.
    let config = fs::read_to_string(fixture.config("follower")).unwrap();
    let (promoted_config, _) = config
        .split_once("\n[server.replication_source]")
        .expect("a source section");
    fs::write(fixture.config("follower"), format!("{promoted_config}\n")).unwrap();
    class_workload(pinned, &fixture, "follower", &operator, &contract, 0).await;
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

/// One conversion leg: the binary that wrote the store, whether that
/// binary's offline retention pruned it, and whether it is a promoted store.
#[derive(Clone, Copy, Debug)]
struct Leg {
    pinned: Pinned,
    pruned: bool,
    promoted: bool,
}

impl Leg {
    /// Rows the conversion adds to `table`: the cut's `V2ToV3` Audit fact
    /// and history row, and on a promoted store the retirement's Audit fact,
    /// request-index row and history row
    /// (`commit_promotion_retirement`).
    fn added(self, table: &str) -> usize {
        let retirement = self.promoted as usize;
        match table {
            AUDIT | HISTORY => 1 + retirement,
            "audit_by_request" => retirement,
            _ => 0,
        }
    }
}

/// How the conversion may change one META key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MetaChange {
    /// Present before and after with different bytes.
    Replaced,
    /// Absent before, present after.
    Added,
    /// Present before, absent after.
    Removed,
}

/// The META keys the cut (`commit_v2_to_v3_cut` and its receipt,
/// `v2_to_v3_cut_receipt`, in `native_source_fresh/cut.rs`) and the
/// promotion retirement (`commit_promotion_retirement`) write; every other
/// META key, the application frontier and the retention watermark among
/// them, is byte-identical.
fn meta_allow_list() -> Vec<(&'static str, MetaChange)> {
    use riffdb_storage_api::{
        AuthoritativeNamespaceV1 as V1, AuthoritativeNamespaceV2 as V2,
        AuthoritativeNamespaceV3 as V3,
    };
    let key = |key: Option<&'static str>| key.expect("a META namespace");
    vec![
        // The cut's control roots.
        (
            key(V1::AuthoritativeStateCatalog.metadata_key()),
            MetaChange::Replaced,
        ),
        (
            key(V1::ChangelogHistoryState.metadata_key()),
            MetaChange::Replaced,
        ),
        (
            key(V1::NextChangelogTransaction.metadata_key()),
            MetaChange::Replaced,
        ),
        (
            key(V2::ReplicationPrimaryAdmission.metadata_key()),
            MetaChange::Replaced,
        ),
        // The cut receipt's mutations; the retirement advances the
        // administration allocator again.
        (
            key(V1::NextAdministrationSequence.metadata_key()),
            MetaChange::Replaced,
        ),
        (key(V1::RecordRegistry.metadata_key()), MetaChange::Replaced),
        (
            key(V3::ProjectionSourceAllocator.metadata_key()),
            MetaChange::Added,
        ),
        // The stale proofs the cut (and the retirement) remove.
        (
            key(V1::CleanCloseLifecycle.metadata_key()),
            MetaChange::Removed,
        ),
        (
            key(V1::ValidatedPrefixCheckpoint.metadata_key()),
            MetaChange::Removed,
        ),
    ]
}

fn meta(content: &LogicalContent) -> std::collections::BTreeMap<String, Vec<u8>> {
    rows(content, "meta")
        .iter()
        .map(|(key, value)| (String::from_utf8(key.clone()).unwrap(), value.clone()))
        .collect()
}

/// Every META key outside the allow-list is byte-identical, and each
/// allowed key changed exactly as the cut and retirement write it.
fn assert_meta_kept(leg: Leg, prepared: &LogicalContent, converted: &LogicalContent) {
    let (before, after) = (meta(prepared), meta(converted));
    let allowed = meta_allow_list();
    for (key, change) in &allowed {
        let (old, new) = (before.get(*key), after.get(*key));
        let expected = match change {
            MetaChange::Replaced => old.is_some() && new.is_some() && old != new,
            MetaChange::Added => old.is_none() && new.is_some(),
            // The pinned binary's own prune already deleted the
            // validated-prefix checkpoint; every other removed proof is
            // present until the cut removes it.
            MetaChange::Removed => {
                new.is_none()
                    && (old.is_some()
                        || (leg.pruned
                            && Some(*key)
                                == riffdb_storage_api::AuthoritativeNamespaceV1::ValidatedPrefixCheckpoint
                                    .metadata_key()))
            }
        };
        assert!(expected, "{leg:?}: META {key} is not {change:?}");
    }
    let keys = before
        .keys()
        .chain(after.keys())
        .collect::<std::collections::BTreeSet<_>>();
    for key in keys {
        if allowed.iter().any(|(allowed, _)| allowed == key) {
            continue;
        }
        assert_eq!(after.get(key), before.get(key), "{leg:?}: META {key}");
    }
}

/// Every kept table is byte-identical apart from the rows the cut and the
/// retirement add, which change no earlier row; the validated Retired
/// registrations are removed; the tables the cut installs are empty.
fn assert_kept(leg: Leg, prepared: &LogicalContent, converted: &LogicalContent) {
    assert_meta_kept(leg, prepared, converted);
    for (table, before) in prepared {
        if table == "meta" {
            continue;
        }
        let after = rows(converted, table);
        if table == HOLDS {
            assert!(after.is_empty(), "{leg:?} {table}");
            continue;
        }
        assert_eq!(
            after.len(),
            before.len() + leg.added(table),
            "{leg:?} {table}"
        );
        if leg.added(table) == 0 {
            assert_eq!(after, &before[..], "{leg:?} {table}");
        } else {
            for row in before {
                assert!(
                    after.contains(row),
                    "{leg:?} {table}: an earlier row changed"
                );
            }
        }
    }
    for (table, after) in converted {
        if !prepared.contains_key(table) {
            assert!(after.is_empty(), "{leg:?}: the cut filled {table}");
        }
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-009
/// A store each pinned binary wrote through its public API, holding entities,
/// commits, events, an idempotency record, capabilities, an acknowledged
/// durable consumer with a scheduled retry, delivered and pending outbox
/// rows and a retired follower registration, pruned by that binary's own
/// offline retention or not, promoted through that binary's live promotion
/// or not, is converted keeping every one of those rows, the application
/// frontier, the retention watermark and every other META key
/// byte-identical: the cut adds only its V2ToV3 Audit fact and history row,
/// a promoted store's retirement only its Audit fact, request-index row and
/// history row, the two rewrite only their named META roots, and the Retired
/// registration is removed. A rerun reports the same conversion and changes
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn the_conversion_keeps_every_class_each_pinned_binary_wrote() {
    for pinned in [Pinned::V025, Pinned::PreviousMain] {
        // No promoted store is pruned: each pinned binary's own offline
        // `riffdb retention prune` refuses a promoted store at every target
        // up to its permissible maximum, so neither binary can write one.
        for (pruned, promoted) in [(false, false), (true, false), (false, true)] {
            let leg = Leg {
                pinned,
                pruned,
                promoted,
            };
            let (fixture, node) = if promoted {
                (promoted_with_every_class(leg.pinned).await, "follower")
            } else {
                (primary_with_every_class(leg.pinned).await, "primary")
            };
            let database = fixture.database(node);
            let config = fixture.config(node);
            if pruned {
                prune(leg.pinned, &database);
            }
            prepare_only(&config);
            let prepared = logical_content(&database);
            // Every command segment, with its events, provenance and outbox
            // intents, is held inline in its `commits` row, none as a
            // history stub, so the byte comparison covers those classes.
            assert!(
                rows(&prepared, "commits")
                    .iter()
                    .all(|(_, value)| !value.starts_with(b"RDBHST01")),
                "{leg:?}: a commits row is a history stub"
            );
            for table in KEPT_CLASSES.iter().chain(&[AUDIT, HOLDS]) {
                assert!(
                    !rows(&prepared, table).is_empty(),
                    "{leg:?}: the fixture holds no {table} row"
                );
            }
            assert_eq!(
                rows(&prepared, HOLDS).len(),
                1,
                "{leg:?}: one retired registration"
            );

            let output = convert(Path::new(RIFFDBD), &config, &[], &[]);
            assert_eq!(stdout(&output), CONVERTED, "{leg:?}: {}", stderr(&output));
            let converted = logical_content(&database);
            assert_kept(leg, &prepared, &converted);
            // Pruning moves retained provenance into its own table, which the
            // comparison above keeps byte-identical; unpruned, the
            // segment-owned tables stay empty.
            for table in SEGMENT_OWNED.iter().filter(|_| !pruned) {
                assert!(rows(&converted, table).is_empty(), "{leg:?} {table}");
            }

            let rerun = convert(Path::new(RIFFDBD), &config, &[], &[]);
            assert_eq!(stdout(&rerun), CONVERTED, "{leg:?}: {}", stderr(&rerun));
            assert_eq!(logical_content(&database), converted, "{leg:?}");
        }
    }
}
