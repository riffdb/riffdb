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
// Under ADR-0435 V4 LZ4 extent compression, sealing one Standard extent of
// small `CreateBudget` commands commits ~26,000 commands (~55 s unloaded); keep
// the projection-catch-up timeout well inside `.config/nextest.toml`'s 240 s
// CI budget so loaded runs do not flake right below completion.
const TIMEOUT: Duration = Duration::from_secs(180);
/// Commits whose `BudgetAllocated` events give the projection its row. They
/// follow the event-free prefix, because an undelivered outbox event fences
/// retention at its own sequence.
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

    fn spawn_follower(&self) -> ChildProcessController {
        let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
            .unwrap()
            .clear_environment()
            .arg("--config")
            .unwrap()
            .arg(self.fixture.config("follower"))
            .unwrap()
            .arg("--mode")
            .unwrap()
            .arg("follower")
            .unwrap()
            .arg("--redb-commit-profile")
            .unwrap()
            .arg(self.profile.argument())
            .unwrap();
        ChildProcessController::spawn(&spec).unwrap()
    }

    fn start_follower(&self) -> ChildProcessController {
        let process = self.spawn_follower();
        let readiness = process.wait_for_readiness("riffdbd-", TIMEOUT).unwrap();
        assert!(readiness.starts_with("riffdbd-ready-v1\t"), "{readiness}");
        process
    }

    async fn commit_prunable_prefix(
        &self,
        client: &mut RiffDbClient,
        writer: &CallMetadata,
        round: u64,
    ) {
        let base_offset = round * 1_000_000;
        match self.profile {
            Profile::Hardened => {
                for index in 0..8 {
                    let _ = create(client, writer, base_offset + index).await;
                }
            }
            Profile::Standard => {
                let directory = self
                    .fixture
                    .database("primary")
                    .parent()
                    .unwrap()
                    .to_path_buf();
                let before_sealed = sealed_extent_count_in(&directory);
                let mut lanes = tokio::task::JoinSet::new();
                for lane in 0..12_u64 {
                    let mut client = self.fixture.client("primary").await;
                    let writer = writer.clone();
                    let directory = directory.clone();
                    let _ = lanes.spawn(async move {
                        for index in 0..4_096_u64 {
                            let _ =
                                create(&mut client, &writer, base_offset + lane * 10_000 + index)
                                    .await;
                            if index % 32 == 31
                                && sealed_extent_count_in(&directory) > before_sealed
                            {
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

fn sealed_extent_count_in(directory: &std::path::Path) -> usize {
    std::fs::read_dir(directory)
        .unwrap()
        .filter(|entry| {
            entry.as_ref().ok().is_some_and(|e| {
                e.file_name()
                    .to_string_lossy()
                    .contains(".riffjournal.sealed.")
            })
        })
        .count()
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
                        Permission::ReadCommit(v1::Unit {}),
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

async fn served_at(
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    sequence: u64,
    rows: usize,
    timeout: Duration,
) {
    let started = Instant::now();
    loop {
        let current_status = status(client, writer).await;
        let published = current_status
            .published
            .as_ref()
            .and_then(|published| published.frontier.as_ref())
            .and_then(|frontier| frontier.position);
        if let Some(v1::frontier_position::Position::AppliedThrough(applied)) = published
            && applied >= sequence
        {
            break;
        }
        assert!(
            started.elapsed() < timeout,
            "projection never applied through {sequence}: {current_status:?}"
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
                    started.elapsed() < timeout,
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

async fn commit_is_pruned(client: &mut RiffDbClient, writer: &CallMetadata, sequence: u64) -> bool {
    match client
        .get_commit(
            v1::GetCommitRequest {
                request_id: request_id(),
                commit_sequence: sequence,
                observed_history_incarnation: None,
            },
            writer,
        )
        .await
    {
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
/// cleanly after one and after several replicated prunes, serving Ready rows
/// matching the primary from `<db>.derived` with zero projection rows in its
/// authoritative `.redb` (`ADR-0392` decisions 10–12).
async fn follower_restarts_after_a_replicated_prune(profile: Profile) {
    let database = Database {
        fixture: Fixture::new(),
        profile,
    };
    let fixture = &database.fixture;
    let mut process = database.start();
    stop(&mut process);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    database.configure_retention(4, 256);
    let mut primary = database.start();
    let mut client = fixture.client("primary").await;
    let token = support::create_replication_capability(&mut client, &admin).await;
    fixture.configure_follower(lineage, &token);
    let writer = deploy_and_authorize(&mut client, &admin).await;

    // Attach the follower before the prunable prefix so it receives the full
    // stream live on `profile`, then survives replicated prunes and restarts.
    let mut follower = database.start_follower();
    let mut reader = fixture.client("follower").await;

    let profile_timeout = match profile {
        Profile::Hardened => TIMEOUT,
        Profile::Standard => Duration::from_secs(180),
    };
    let head = allocate_all(&mut client, &writer).await;
    served_at(&mut client, &writer, head, 1, profile_timeout).await;
    // Commit enough early transactions (> retained_sequences = 4) so
    // `source_worker` publishes its initial authoritative source quickly before
    // sealing a Standard journal extent.
    for early in 0..8_u64 {
        let _ = create(&mut client, &writer, 500_000 + early).await;
    }
    let early_head = allocate(&mut client, &writer, ALLOCATIONS).await;
    served_at(&mut client, &writer, early_head, 1, profile_timeout).await;
    follower_applied(&mut reader, &admin, early_head).await;
    served_at(&mut reader, &writer, early_head, 1, profile_timeout).await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    database
        .commit_prunable_prefix(&mut client, &writer, 0)
        .await;

    // Cycle 1: Wait for primary to prune commit 1 with follower attached.
    let started = Instant::now();
    while !first_commit_is_pruned(&mut client, &writer).await {
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "primary never pruned commit 1"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let next = allocate(&mut client, &writer, ALLOCATIONS + 1).await;
    assert!(next > early_head);
    follower_applied(&mut reader, &admin, next).await;
    served_at(&mut reader, &writer, next, 1, profile_timeout).await;
    drop(reader);
    stop(&mut follower);

    let follower_watermark_1 =
        riffdb_storage_redb::RedbOfflineRetention::bind(fixture.database("follower"))
            .status()
            .map(|status| status.watermark_sequence)
            .unwrap();
    assert!(
        follower_watermark_1 >= 1,
        "the first prune was not replicated"
    );
    assert_zero_authoritative_projection_rows(&fixture.database("follower"));

    // Restart follower after first replicated prune.
    let mut follower = database.spawn_follower();
    let readiness = follower
        .wait_for_readiness("riffdbd-", profile_timeout)
        .unwrap();
    assert!(
        readiness.starts_with("riffdbd-ready-v1\t"),
        "the follower refused to restart after first replicated prune: {readiness}"
    );
    let mut reader = fixture.client("follower").await;
    served_at(&mut reader, &writer, next, 1, profile_timeout).await;

    // Cycle 2: Drive further commits and a second replicated prune cycle, then
    // restart the follower again and verify Ready convergence and exact rows.
    let mut latest = next;
    for extra in 2..=9_u64 {
        latest = allocate(&mut client, &writer, ALLOCATIONS + extra).await;
    }
    if matches!(profile, Profile::Standard) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        database
            .commit_prunable_prefix(&mut client, &writer, 1)
            .await;
    }
    let started_2 = Instant::now();
    let target_second_wm = follower_watermark_1 + 1;
    while !commit_is_pruned(&mut client, &writer, target_second_wm).await {
        assert!(
            started_2.elapsed() < Duration::from_secs(240),
            "primary never advanced retention past first watermark {follower_watermark_1}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let after_second = allocate(&mut client, &writer, ALLOCATIONS + 10).await;
    assert!(after_second > latest);
    follower_applied(&mut reader, &admin, after_second).await;
    served_at(&mut reader, &writer, after_second, 1, profile_timeout).await;
    drop(reader);
    stop(&mut follower);

    let follower_watermark_2 =
        riffdb_storage_redb::RedbOfflineRetention::bind(fixture.database("follower"))
            .status()
            .map(|status| status.watermark_sequence)
            .unwrap();
    assert!(
        follower_watermark_2 > follower_watermark_1,
        "second prune was not replicated ({follower_watermark_2} <= {follower_watermark_1})"
    );
    assert_zero_authoritative_projection_rows(&fixture.database("follower"));

    // Restart follower after several replicated prunes.
    let mut follower = database.spawn_follower();
    let readiness = follower
        .wait_for_readiness("riffdbd-", profile_timeout)
        .unwrap();
    assert!(
        readiness.starts_with("riffdbd-ready-v1\t"),
        "the follower refused to restart after several replicated prunes: {readiness}"
    );
    let mut reader = fixture.client("follower").await;
    let last = allocate(&mut client, &writer, ALLOCATIONS + 11).await;
    follower_applied(&mut reader, &admin, last).await;
    served_at(&mut reader, &writer, last, 1, profile_timeout).await;
    // A post-prune rollover rebuild may be transiently in flight right after
    // `served_at` returns Ready rows from the live generation; wait within the
    // profile timeout for lifecycle to settle back to Ready.
    let lifecycle_wait = Instant::now();
    loop {
        let current_lifecycle = status(&mut reader, &writer).await.lifecycle;
        if current_lifecycle == v1::ProjectionLifecycle::Ready as i32 {
            break;
        }
        assert!(
            lifecycle_wait.elapsed() < profile_timeout,
            "follower projection lifecycle never settled to Ready (observed {current_lifecycle})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let primary_ready = query(&mut client, &writer, last).await;
    let follower_ready = query(&mut reader, &writer, last).await;
    match (primary_ready, follower_ready) {
        (
            v1::query_projection_response::Result::Ready(p),
            v1::query_projection_response::Result::Ready(f),
        ) => {
            assert_eq!(
                p.data.unwrap().items,
                f.data.unwrap().items,
                "follower projection rows must match primary exactly after replicated prunes"
            );
        }
        other => panic!("expected Ready rows on both primary and follower: {other:?}"),
    }
    drop(reader);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
}

fn assert_zero_authoritative_projection_rows(db_path: &std::path::Path) {
    use redb::{ReadableDatabase as _, ReadableTableMetadata as _};
    let db = redb::Database::open(db_path).expect("open stopped follower db");
    let read = db.begin_read().expect("read tx");
    for table_name in [
        "projection_state",
        "projection_frontier",
        "projection_applied",
    ] {
        let def: redb::TableDefinition<'_, &[u8], &[u8]> = redb::TableDefinition::new(table_name);
        let table = read
            .open_table(def)
            .unwrap_or_else(|error| panic!("expected authoritative table `{table_name}`: {error}"));
        assert_eq!(
            table.len().unwrap(),
            0,
            "ADR-0392 D10: follower authoritative .redb table `{table_name}` must contain zero rows"
        );
    }
}

// req: PRJ-004, REC-003, REP-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hardened_follower_restarts_after_a_replicated_retention_prune() {
    follower_restarts_after_a_replicated_prune(Profile::Hardened).await;
}

// req: PRJ-004, REC-003, REP-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_follower_restarts_after_a_replicated_retention_prune() {
    follower_restarts_after_a_replicated_prune(Profile::Standard).await;
}
