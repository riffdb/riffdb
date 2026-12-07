//! A read-after-commit named query on a follower waits for its local applied
//! frontier to reach the token, inside the request's bounded wait (REP-004,
//! OQ-079, OQ-080), instead of refusing at once while the frontier is behind.
// req: REP-004

use super::columnar_reads::write;
use super::proxy::Proxy;
use super::support::*;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, AttemptBudget, BearerCredential,
    CallMetadata, NamedQuery, NamedQueryResult, QueryOptions, RiffDbClient,
    StableApplicationClient, app_v1, v1,
};
use riffdb_errors::ApplicationErrorCode;
use riffdb_testkit_server::process::ChildProcessController;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

const CONTRACT: &str = include_str!("../../fixtures/vector-exit/documents.riff");
const QUERY_NAME: &str = "DocumentTitle";
const QUERY: &str = "query DocumentTitle(
    $organization_id: Document.organization_id,
    $document_id: Document.document_id,
) {
    one document from Document
        where organization_id == $organization_id
            && document_id == $document_id
        else NotFound

    return Found {
        document: document {
            document_id
            title
        }
    }
}
";
pub(super) const ORGANIZATION: u8 = 0x31;
const WAIT_REGISTERED: &str = "riffdb-application-head-wait-registered-v1";
/// The server-owned freshness-wait ceiling the timed-out case must outlast.
const CEILING: Duration = Duration::from_secs(10);
/// The Rust SDK's cap on a routed read-after-commit attempt at a replica.
const ROUTED_REPLICA_SHARE: Duration = Duration::from_millis(250);
/// Connection and scheduling allowance for the routed read's two hops; far
/// below the follower's 10 s ceiling that an unbounded replica attempt hits.
const ROUTED_SLACK: Duration = Duration::from_secs(2);

pub(super) async fn deploy(client: &mut RiffDbClient, admin: &CallMetadata) -> [u8; 32] {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(80),
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = deployed.result else {
        panic!("contract not activated: {deployed:?}")
    };
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id(81),
                contract: Some(app_v1::ContractSelector {
                    lineage: "VectorDocuments".into(),
                    version: 1,
                    bundle_hash: contract.bundle_hash,
                }),
                module_name: "titles".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: QUERY_NAME.into(),
                    source: QUERY.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            admin,
        )
        .await
        .unwrap();
    assert_eq!(
        module.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32,
        "{module:?}"
    );
    module.module.unwrap().module_hash.try_into().unwrap()
}

pub(super) async fn authority(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    module: [u8; 32],
) -> CallMetadata {
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT).unwrap();
    let entity = &bundle.schema().entities()[0];
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(82),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(82).as_bytes().to_vec(),
                principal_id: "causal-reader".into(),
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
                    permissions: vec![
                        permission(v1::capability_permission::Permission::InvokeCommand(
                            v1::LineageScopedStableId {
                                contract_lineage: "VectorDocuments".into(),
                                stable_id: bundle.commands()[0].command_id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ReadEntity(
                            v1::LineageScopedStableId {
                                contract_lineage: "VectorDocuments".into(),
                                stable_id: entity.id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ExecuteNamedQuery(
                            v1::NamedQueryPermission {
                                contract_lineage: "VectorDocuments".into(),
                                query_module_hash: module.to_vec(),
                                query_name: QUERY_NAME.into(),
                            },
                        )),
                        permission(
                            v1::capability_permission::Permission::ApplicationRoleIdentity(
                                vec![0x66; 32],
                            ),
                        ),
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: "VectorDocuments".into(),
                        entity_type_id: entity.id().get(),
                        field_ids: entity
                            .record()
                            .fields()
                            .iter()
                            .map(|f| f.id().get())
                            .collect(),
                        secret_field_ids: vec![],
                    }],
                    max_scan_rows: 1000,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability")
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

pub(super) fn title_query(module: [u8; 32], document: u8, head: u64) -> NamedQuery {
    NamedQuery::new(
        ApplicationContract::Active,
        QUERY_NAME,
        Some(module),
        BTreeMap::from([
            (
                "organization_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([ORGANIZATION; 16])),
            ),
            (
                "document_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([document; 16])),
            ),
        ]),
        None,
    )
    .unwrap()
    .with_options(
        // One submission: a client retry must not mask the server's answer.
        QueryOptions::new()
            .read_after_commit(head)
            .with_maximum_attempts(AttemptBudget::new(1).unwrap()),
    )
    .unwrap()
}

/// Issues the read while the follower's apply of `head` is held, and returns
/// once the follower reports the read registered and parked below its token.
/// A read that finishes first is the defect: it refused without waiting.
async fn read_parked_below_token(
    follower: ChildProcessController,
    mut client: StableApplicationClient,
    caller: CallMetadata,
    query: NamedQuery,
) -> (
    ChildProcessController,
    tokio::task::JoinHandle<(
        Result<NamedQueryResult, riffdb_client_rust::ApplicationClientError>,
        Duration,
    )>,
) {
    let mut reading = tokio::spawn(async move {
        let started = Instant::now();
        let result = client.execute_named_query(query, &caller).await;
        (result, started.elapsed())
    });
    let mut parked = tokio::task::spawn_blocking(move || {
        let line = follower.wait_for_readiness(WAIT_REGISTERED, Duration::from_secs(30));
        (follower, line)
    });
    tokio::select! {
        finished = &mut reading => {
            let (result, elapsed) = finished.unwrap();
            panic!(
                "the follower answered a read-after-commit query below its token without \
                 waiting ({elapsed:?}): {:?}",
                result.map(|r| r.outcome).map_err(|e| e.semantic_error().map(|s| s.code()))
            );
        }
        parked = &mut parked => {
            let (follower, line) = parked.unwrap();
            line.expect("the follower registered the read's head wait");
            assert!(!reading.is_finished(), "a registered read cannot finish below its token");
            (follower, reading)
        }
    }
}

// req: REP-004
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_read_after_commit_waits_for_its_applied_frontier() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    let first = write(
        &mut client,
        &caller,
        0x41,
        ORGANIZATION,
        "first",
        [1.0, 0.0, 0.0, 0.0],
    )
    .await;
    let proxy = Proxy::start(fixture.channel("primary").await).await;
    fixture.configure_follower_via(lineage, &replication, proxy.endpoint());
    let mut follower = fixture.start_wait_observed_follower();
    super::wait_for_commit(&fixture, &admin, first).await;

    // Ready: the token's frame is held at the relay, so the read starts before
    // the follower can apply it; releasing the frame must complete the read.
    let (entered, release) = proxy.hold_after_commit(first);
    let second = write(
        &mut client,
        &caller,
        0x42,
        ORGANIZATION,
        "second",
        [0.0, 1.0, 0.0, 0.0],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(30), entered)
        .await
        .unwrap()
        .unwrap();
    let (returned, reading) = read_parked_below_token(
        follower,
        fixture.application_client_for("follower").await,
        caller.clone(),
        title_query(module, 0x42, second),
    )
    .await;
    follower = returned;
    let _ = release.send(());
    let (result, _) = tokio::time::timeout(Duration::from_secs(30), reading)
        .await
        .unwrap()
        .unwrap();
    let result = result.expect("the released frame satisfies the waiting read");
    assert_eq!(result.outcome, "Found");
    assert!(result.application_head >= second);
    assert_eq!(
        result.fields["document"].records[0].fields["title"],
        ApplicationValue::String("second".into())
    );

    // Timed out: an apply held past the server-owned wait ends in the typed
    // freshness family after waiting, never a lower snapshot.
    let (entered, release) = proxy.hold_after_commit(second);
    let third = write(
        &mut client,
        &caller,
        0x43,
        ORGANIZATION,
        "third",
        [0.0, 0.0, 1.0, 0.0],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(30), entered)
        .await
        .unwrap()
        .unwrap();
    let (returned, reading) = read_parked_below_token(
        follower,
        fixture.application_client_for("follower").await,
        caller.clone(),
        title_query(module, 0x43, third),
    )
    .await;
    follower = returned;
    let (result, elapsed) = tokio::time::timeout(Duration::from_secs(30), reading)
        .await
        .unwrap()
        .unwrap();
    let error = result.expect_err("a held apply cannot satisfy the token");
    assert_eq!(
        error.semantic_error().map(|e| e.code()),
        Some(ApplicationErrorCode::FreshnessUnsatisfied),
        "{error:?}"
    );
    assert!(
        elapsed >= CEILING,
        "refused after {elapsed:?}, before the wait ceiling"
    );
    let _ = release.send(());
    super::wait_for_commit(&fixture, &admin, third).await;

    // Routed: a read-after-commit query routed to the lagging replica spends
    // only the client's small replica share there, then the primary answers
    // with a fresh row long before the follower's ceiling.
    let (entered, release) = proxy.hold_after_commit(third);
    let fourth = write(
        &mut client,
        &caller,
        0x44,
        ORGANIZATION,
        "fourth",
        [0.0, 0.0, 0.0, 1.0],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(30), entered)
        .await
        .unwrap()
        .unwrap();
    let mut routed = fixture
        .application_client()
        .await
        .with_read_replica_clients(vec![fixture.application_client_for("follower").await])
        .unwrap();
    let started = Instant::now();
    let result = routed
        .execute_named_query(title_query(module, 0x44, fourth), &caller)
        .await
        .expect("the primary answers after the replica share");
    let routed_elapsed = started.elapsed();
    assert_eq!(result.outcome, "Found");
    assert!(result.application_head >= fourth);
    assert_eq!(
        result.fields["document"].records[0].fields["title"],
        ApplicationValue::String("fourth".into())
    );
    // The replica really held the routed attempt below its token.
    let (returned, parked) = tokio::task::spawn_blocking(move || {
        let line = follower.wait_for_readiness(WAIT_REGISTERED, Duration::from_secs(30));
        (follower, line)
    })
    .await
    .unwrap();
    follower = returned;
    parked.expect("the routed attempt parked on the replica");
    let mut primary_reader = fixture.application_client().await;
    let started = Instant::now();
    primary_reader
        .execute_named_query(title_query(module, 0x44, fourth), &caller)
        .await
        .unwrap();
    let primary_elapsed = started.elapsed();
    assert!(
        routed_elapsed < ROUTED_REPLICA_SHARE + primary_elapsed + ROUTED_SLACK,
        "routed read took {routed_elapsed:?}; replica share {ROUTED_REPLICA_SHARE:?}, \
         primary read {primary_elapsed:?}"
    );
    let _ = release.send(());
    super::wait_for_commit(&fixture, &admin, fourth).await;

    stop(&mut follower);
    proxy.shutdown().await;
    stop(&mut primary);
}
