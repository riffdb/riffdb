#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! Follower start-up after a replicated retention prune (`ADR-0392` WP-993).
//!
//! The obsolete primary cache-copy checkpoint and deferred-validation tests
//! were removed with `derived/checkpoint.rs` (`ADR-0392` decision 6); primary
//! authoritative projection source proofs live in `tests/projection_sources_v3.rs`.

#[allow(dead_code)]
#[path = "replication_follower/support.rs"]
mod support;

use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, PublicErrorKind, RiffDbClient,
    generate_request_id, v1,
};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use std::fs::OpenOptions;
use std::io::Write;
use std::time::{Duration, Instant};
use support::{Fixture, seed_primary, stop};

const CONTRACT: &str = include_str!("../contracts/examples/budget.riff");
const ORG: [u8; 16] = [0x31; 16];
const TIMEOUT: Duration = Duration::from_secs(60);
const ALLOCATIONS: u64 = 3;
const STATUS_POLL_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Clone, Copy, Debug)]
enum Profile {
    Standard,
    Hardened,
}

impl Profile {
    const fn argument(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Hardened => "hardened",
        }
    }
}

fn request_id() -> Vec<u8> {
    generate_request_id().unwrap().into_bytes().to_vec()
}

fn active_contract() -> Option<v1::ContractSelection> {
    Some(v1::ContractSelection {
        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
    })
}

struct Database {
    fixture: Fixture,
    profile: Profile,
}

impl Database {
    fn configure_retention(&self, retained_sequences: u64, per_epoch: u64) {
        let mut file = OpenOptions::new()
            .append(true)
            .open(self.fixture.config("primary"))
            .unwrap();
        writeln!(
            file,
            "\n[maintenance.retention]\nretained_sequences = {retained_sequences}\nsequences_per_epoch = {per_epoch}"
        )
        .unwrap();
    }

    fn spawn(&self) -> ChildProcessController {
        let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
            .unwrap()
            .clear_environment()
            .arg("--config")
            .unwrap()
            .arg(self.fixture.config("primary"))
            .unwrap()
            .arg("--redb-commit-profile")
            .unwrap()
            .arg(self.profile.argument())
            .unwrap();
        ChildProcessController::spawn(&spec).unwrap()
    }

    fn start(&self) -> ChildProcessController {
        let process = self.spawn();
        let readiness = process.wait_for_readiness("riffdbd-", TIMEOUT).unwrap();
        assert!(readiness.starts_with("riffdbd-ready-v1\t"), "{readiness}");
        process
    }

    async fn commit_prunable_prefix(&self, client: &mut RiffDbClient, writer: &CallMetadata) {
        match self.profile {
            Profile::Hardened => {
                for index in 0..8 {
                    let _ = create(client, writer, index).await;
                }
            }
            Profile::Standard => {
                let directory = self
                    .fixture
                    .database("primary")
                    .parent()
                    .unwrap()
                    .to_path_buf();
                let mut lanes = tokio::task::JoinSet::new();
                for lane in 0..12_u64 {
                    let mut client = self.fixture.client("primary").await;
                    let writer = writer.clone();
                    let directory = directory.clone();
                    let _ = lanes.spawn(async move {
                        for index in 0..4_096_u64 {
                            let _ = create(&mut client, &writer, lane * 10_000 + index).await;
                            if index % 32 == 31 && sealed_extent_in(&directory) {
                                return;
                            }
                        }
                    });
                }
                while let Some(joined) = lanes.join_next().await {
                    joined.unwrap();
                }
            }
        }
    }
}

fn sealed_extent_in(directory: &std::path::Path) -> bool {
    std::fs::read_dir(directory).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".riffjournal.sealed.")
    })
}

async fn deploy_and_authorize(client: &mut RiffDbClient, admin: &CallMetadata) -> CallMetadata {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    assert!(matches!(
        deployed.result,
        Some(v1::deploy_contract_response::Result::Activated(_))
    ));
    use v1::capability_permission::Permission;
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.into(),
        stable_id,
    };
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: support::capability_id(9).as_bytes().to_vec(),
                principal_id: "projection-writer".into(),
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
                    permissions: [
                        Permission::InvokeCommand(scoped(1)),
                        Permission::InvokeCommand(scoped(2)),
                        Permission::QueryProjection(scoped(1)),
                        Permission::ReadProjectionStatus(scoped(1)),
                        Permission::ScanCommits(v1::Unit {}),
                    ]
                    .into_iter()
                    .map(|permission| v1::CapabilityPermission {
                        permission: Some(permission),
                    })
                    .collect(),
                    max_scan_rows: 100,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability required")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("new capability required")
    };
    let writer = CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap());
    let created = client
        .execute_generated(
            &CreateBudget {
                idempotency_key: "projection-base-budget".into(),
                organization_id: ORG,
                fiscal_year: 2027,
                approved_amount: Amount::from_minor_units(1_000_000).unwrap(),
            },
            AttemptBudget::new(1).unwrap(),
            &writer,
        )
        .await
        .unwrap();
    assert_eq!(created.response().commit_sequence, 1);
    writer
}

async fn create(client: &mut RiffDbClient, writer: &CallMetadata, index: u64) -> u64 {
    client
        .execute_generated(
            &CreateBudget {
                idempotency_key: format!("projection-prefix-{index}"),
                organization_id: ORG,
                fiscal_year: 3_000 + i64::try_from(index).unwrap(),
                approved_amount: Amount::from_minor_units(1_000_000).unwrap(),
            },
            AttemptBudget::new(1).unwrap(),
            writer,
        )
        .await
        .unwrap()
        .response()
        .commit_sequence
}

async fn allocate(client: &mut RiffDbClient, writer: &CallMetadata, index: u64) -> u64 {
    client
        .execute_generated(
            &AllocateBudget {
                idempotency_key: format!("projection-suffix-{index}"),
                organization_id: ORG,
                fiscal_year: 2027,
                matter_id: u128::from(index).to_be_bytes(),
                amount: Amount::from_minor_units(1).unwrap(),
            },
            AttemptBudget::new(1).unwrap(),
            writer,
        )
        .await
        .unwrap()
        .response()
        .commit_sequence
}

async fn allocate_all(client: &mut RiffDbClient, writer: &CallMetadata) -> u64 {
    let mut head = 0;
    for index in 0..ALLOCATIONS {
        head = allocate(client, writer, index).await;
    }
    head
}

async fn query(
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    sequence: u64,
) -> v1::query_projection_response::Result {
    client
        .query_projection(
            v1::QueryProjectionRequest {
                request_id: request_id(),
                contract: active_contract(),
                projection_id: 1,
                leading_components: Vec::new(),
                required_sequence: Some(sequence),
                wait_nanos: 10_000_000_000,
                page: Some(v1::PageRequest {
                    limit: Some(100),
                    cursor: None,
                }),
            },
            writer,
        )
        .await
        .unwrap()
        .result
        .expect("projection query result")
}

async fn served_at(client: &mut RiffDbClient, writer: &CallMetadata, sequence: u64, rows: usize) {
    let started = Instant::now();
    loop {
        let published = status(client, writer)
            .await
            .published
            .and_then(|published| published.frontier)
            .and_then(|frontier| frontier.position);
        if let Some(v1::frontier_position::Position::AppliedThrough(applied)) = published
            && applied >= sequence
        {
            break;
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "projection never applied through {sequence}: {published:?}"
        );
        tokio::time::sleep(STATUS_POLL_INTERVAL).await;
    }
    loop {
        match query(client, writer, sequence).await {
            v1::query_projection_response::Result::Ready(ready) => {
                assert_eq!(ready.data.expect("projection page").items.len(), rows);
                return;
            }
            v1::query_projection_response::Result::WaitTimedOut(waited) => {
                assert!(
                    started.elapsed() < TIMEOUT,
                    "projection never applied through {sequence}: {waited:?}"
                );
            }
            other => panic!("projection was not served at {sequence}: {other:?}"),
        }
    }
}

async fn status(client: &mut RiffDbClient, writer: &CallMetadata) -> v1::ProjectionStatus {
    let response = client
        .get_projection_status(
            v1::GetProjectionStatusRequest {
                request_id: request_id(),
                contract: active_contract(),
                projection_id: 1,
            },
            writer,
        )
        .await
        .unwrap();
    let Some(v1::get_projection_status_response::Result::Found(status)) = response.result else {
        panic!("projection status missing")
    };
    status
}

async fn first_commit_is_pruned(client: &mut RiffDbClient, writer: &CallMetadata) -> bool {
    let scan = client
        .scan_commits(
            v1::ScanCommitsRequest {
                request_id: request_id(),
                page: Some(v1::PageRequest {
                    limit: Some(1),
                    cursor: None,
                }),
                observed_history_incarnation: None,
            },
            writer,
        )
        .await;
    match scan {
        Ok(_) => false,
        Err(error) => {
            assert_eq!(
                error.public_error().map(|error| error.kind()),
                Some(PublicErrorKind::HistoryPruned),
                "{error:?}"
            );
            true
        }
    }
}

async fn follower_applied(reader: &mut RiffDbClient, admin: &CallMetadata, sequence: u64) {
    let started = Instant::now();
    loop {
        let stats = reader
            .stats(
                v1::StatsRequest {
                    request_id: request_id(),
                },
                admin,
            )
            .await
            .unwrap();
        if stats
            .last_commit_sequence
            .is_some_and(|applied| applied >= sequence)
        {
            return;
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "follower stopped at {:?}",
            stats.last_commit_sequence
        );
        tokio::task::yield_now().await;
    }
}

/// The primary prunes while a follower is attached, and the prune reaches the
/// follower as an ordinary changelog transaction. The follower must restart
/// cleanly and validate its projection against the replicated authoritative source.
async fn follower_restarts_after_a_replicated_prune(profile: Profile) {
    let database = Database {
        fixture: Fixture::new(),
        profile,
    };
    let fixture = &database.fixture;
    let mut process = database.start();
    stop(&mut process);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = database.start();
    let mut client = fixture.client("primary").await;
    let token = support::create_replication_capability(&mut client, &admin).await;
    fixture.configure_follower(lineage, &token);
    let writer = deploy_and_authorize(&mut client, &admin).await;
    database.commit_prunable_prefix(&mut client, &writer).await;
    let head = allocate_all(&mut client, &writer).await;
    served_at(&mut client, &writer, head, 1).await;

    let mut follower = fixture.start("follower", Some("follower"));
    let mut reader = fixture.client("follower").await;
    follower_applied(&mut reader, &admin, head).await;

    // Restart primary with online retention enabled so commit 1 prunes with the
    // follower attached and acknowledged.
    drop(client);
    stop(&mut primary);
    database.configure_retention(4, 256);
    let mut primary = database.start();
    let mut client = fixture.client("primary").await;
    let started = Instant::now();
    while !first_commit_is_pruned(&mut client, &writer).await {
        assert!(started.elapsed() < TIMEOUT, "primary never pruned commit 1");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let next = allocate(&mut client, &writer, ALLOCATIONS).await;
    assert_eq!(next, head + 1);
    follower_applied(&mut reader, &admin, next).await;
    drop(reader);
    stop(&mut follower);
    let follower_watermark =
        riffdb_storage_redb::RedbOfflineRetention::bind(fixture.database("follower"))
            .status()
            .map(|status| status.watermark_sequence)
            .unwrap();
    assert!(follower_watermark >= 1, "the prune was not replicated");

    let mut follower = fixture.spawn("follower", Some("follower"));
    let readiness = follower.wait_for_readiness("riffdbd-", TIMEOUT).unwrap();
    assert!(
        readiness.starts_with("riffdbd-ready-v1\t"),
        "the follower refused to restart after a replicated prune: {readiness}"
    );
    let mut reader = fixture.client("follower").await;
    let last = allocate(&mut client, &writer, ALLOCATIONS + 1).await;
    follower_applied(&mut reader, &admin, last).await;
    assert_ne!(
        status(&mut reader, &writer).await.lifecycle,
        v1::ProjectionLifecycle::Invalid as i32
    );
    drop(reader);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0392 WP-993: follower sidecar generations and post-prune restart"]
async fn hardened_follower_restarts_after_a_replicated_retention_prune() {
    follower_restarts_after_a_replicated_prune(Profile::Hardened).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0392 WP-993: follower sidecar generations and post-prune restart (Standard twin)"]
async fn standard_follower_restarts_after_a_replicated_retention_prune() {
    follower_restarts_after_a_replicated_prune(Profile::Standard).await;
}
