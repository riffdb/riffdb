#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! A real `riffdbd` whose projection validation meets pruned replay history.
//!
//! Validation reads a recovery checkpoint and then replays commits from it.
//! The fixture daemon runs one real online retention step between those two
//! reads, or the projection sidecar is put back to an older copy while the
//! daemon is stopped, so that the checkpoint in the primary store is ahead of
//! the sidecar. Every assertion on the projection itself is made through the
//! public API; the fixture's evidence file only says which reads and
//! validation results the worker went through.
//!
//! A follower runs no projection worker; it replays and validates its local
//! projection generations once, at start-up. The last case covers a follower
//! that received a retention prune through replication.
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
use std::path::PathBuf;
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
/// The pause between projection status polls while the worker catches up.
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
    fn evidence_path(&self) -> PathBuf {
        self.fixture
            .database("primary")
            .with_extension("probe-evidence")
    }

    fn sidecar(&self) -> PathBuf {
        let mut name = self.fixture.database("primary").into_os_string();
        name.push(".derived");
        PathBuf::from(name)
    }

    fn saved_sidecar(&self) -> PathBuf {
        self.fixture
            .database("primary")
            .with_extension("saved-sidecar")
    }

    /// Spawns the production daemon, or the fixture daemon when `steps` is
    /// given: after each listed checkpoint read it runs one retention step,
    /// and it aborts after the read numbered `abort_after`.
    fn spawn(&self, steps: Option<&str>, abort_after: Option<u64>) -> ChildProcessController {
        let executable = if steps.is_some() {
            env!("CARGO_BIN_EXE_riffdbd-projection-checkpoint-fixture")
        } else {
            env!("CARGO_BIN_EXE_riffdbd")
        };
        let mut spec = ChildProcessSpec::new(executable)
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
        if let Some(steps) = steps {
            spec = spec
                .env("RIFFDB_PROJECTION_PROBE_EVIDENCE", self.evidence_path())
                .unwrap();
            if !steps.is_empty() {
                spec = spec.env("RIFFDB_PROJECTION_PROBE_STEPS", steps).unwrap();
            }
            if let Some(ordinal) = abort_after {
                spec = spec
                    .env("RIFFDB_PROJECTION_PROBE_ABORT", ordinal.to_string())
                    .unwrap();
            }
        }
        ChildProcessController::spawn(&spec).unwrap()
    }

    fn start(&self, steps: Option<&str>) -> ChildProcessController {
        let process = self.spawn(steps, None);
        let readiness = process.wait_for_readiness("riffdbd-", TIMEOUT).unwrap();
        assert!(readiness.starts_with("riffdbd-ready-v1\t"), "{readiness}");
        process
    }

    fn evidence(&self) -> Vec<String> {
        std::fs::read_to_string(self.evidence_path())
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    /// Returns once the worker has recorded that validation settled. The
    /// worker publishes nothing public at that moment, so this observes the
    /// fixture's own record of it.
    async fn validation_settled(&self) {
        let started = Instant::now();
        while !self.evidence().iter().any(|line| line == "validated") {
            assert!(
                started.elapsed() < TIMEOUT,
                "validation never settled: {:?}",
                self.evidence()
            );
            tokio::task::yield_now().await;
        }
    }

    fn sealed_extent_exists(&self) -> bool {
        sealed_extent_in(self.fixture.database("primary").parent().unwrap())
    }

    /// Commits event-free commands until the profile can prune them. Hardened
    /// prunes directly from the engine. Standard prunes only commands whose
    /// journal extent is sealed, so it loads until the background checkpoint
    /// has sealed one.
    async fn commit_prunable_prefix(&self, client: &mut RiffDbClient, writer: &CallMetadata) {
        match self.profile {
            Profile::Hardened => {
                for index in 0..8 {
                    let _ = create(client, writer, 1_000 + index).await;
                }
            }
            Profile::Standard => {
                let mut lanes = tokio::task::JoinSet::new();
                for lane in 0..16_u64 {
                    let mut client = self.fixture.client("primary").await;
                    let writer = writer.clone();
                    let directory = self
                        .fixture
                        .database("primary")
                        .parent()
                        .unwrap()
                        .to_owned();
                    let _ = lanes.spawn(async move {
                        for index in 0..4_096_u64 {
                            let _ =
                                create(&mut client, &writer, 1_000_000 * (lane + 1) + index).await;
                            if index % 32 == 31 && sealed_extent_in(&directory) {
                                return;
                            }
                        }
                    });
                }
                while let Some(lane) = lanes.join_next().await {
                    lane.unwrap();
                }
                assert!(self.sealed_extent_exists(), "no journal extent was sealed");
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

/// Creates the database, deploys the contract, and commits the one budget the
/// allocations draw on. Returns the running daemon and the writer capability.
async fn bootstrap(profile: Profile) -> (Database, ChildProcessController, CallMetadata) {
    let database = Database {
        fixture: Fixture::new(),
        profile,
    };
    let mut process = database.start(None);
    stop(&mut process);
    let (_, admin, _) = seed_primary(&database.fixture.database("primary"));
    let process = database.start(None);
    let mut client = database.fixture.client("primary").await;
    let writer = deploy_and_authorize(&mut client, &admin).await;
    (database, process, writer)
}

/// Deploys the contract, creates the writer capability, and commits the one
/// budget the allocations draw on.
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
                idempotency_key: "projection-base".into(),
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

/// Commits one command that emits no event; returns its commit sequence.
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

/// Commits one command whose event the projection aggregates.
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

/// Requires the projection to answer a query at `sequence` with `rows` rows:
/// it is still published, and it has applied through `sequence`.
///
/// The Standard prefix commits about 10,000 commands faster than the worker
/// applies them, and one bounded query wait refuses as `StorageUnavailable`
/// once the projection has advanced 64 times without reaching its required
/// sequence. So this first waits, through the public status, until the
/// published generation has applied through `sequence`, and only then
/// queries; the query's own result is asserted exactly as before.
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
        // Load shaping between status polls, not synchronization: the loop
        // synchronizes on the published frontier under TIMEOUT.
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

/// The first generation is still the published one, Ready and without a
/// recorded failure, applied through `sequence`.
async fn assert_first_generation_ready_at(
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    sequence: u64,
) {
    let status = status(client, writer).await;
    assert_eq!(
        status.lifecycle,
        v1::ProjectionLifecycle::Ready as i32,
        "{status:?}"
    );
    assert_eq!(status.failure, None);
    assert_eq!(status.candidate, None);
    let published = status.published.expect("published generation");
    assert_eq!(published.generation, 1);
    assert_eq!(
        published.frontier.and_then(|frontier| frontier.position),
        Some(v1::frontier_position::Position::AppliedThrough(sequence))
    );
}

/// Whether a public commit scan from the first commit is refused as pruned.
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

/// The watermark the fixture's retention step advanced to. The step removes
/// whole command rows, so under group commit it may stop short of its budget.
fn advanced_through(line: &str) -> u64 {
    line.strip_prefix("read\tcheckpoint=none\tstep=advanced:")
        .unwrap_or_else(|| panic!("the retention step did not advance: {line}"))
        .parse()
        .unwrap()
}

/// A retention step runs after validation read "no checkpoint" (nothing was
/// pruned yet) and before it scans from the first commit, which that step has
/// just pruned. The projection must stay Ready on its first generation: the
/// worker re-reads the checkpoint the step wrote and validates from it.
async fn retention_step_between_checkpoint_read_and_replay(profile: Profile) {
    let (database, mut process, writer) = bootstrap(profile).await;
    let mut client = database.fixture.client("primary").await;
    database.commit_prunable_prefix(&mut client, &writer).await;
    let head = allocate_all(&mut client, &writer).await;
    served_at(&mut client, &writer, head, 1).await;
    assert!(!first_commit_is_pruned(&mut client, &writer).await);
    drop(client);
    stop(&mut process);

    let mut process = database.start(Some("1:3"));
    let mut client = database.fixture.client("primary").await;
    database.validation_settled().await;
    assert!(first_commit_is_pruned(&mut client, &writer).await);
    served_at(&mut client, &writer, head, 1).await;
    assert_first_generation_ready_at(&mut client, &writer, head).await;
    let next = allocate(&mut client, &writer, ALLOCATIONS).await;
    assert_eq!(next, head + 1);
    served_at(&mut client, &writer, next, 1).await;
    assert_first_generation_ready_at(&mut client, &writer, next).await;
    drop(client);
    stop(&mut process);

    let evidence = database.evidence();
    assert!(advanced_through(&evidence[0]) < head, "{evidence:?}");
    let covering = format!("read\tcheckpoint={head}\tstep=none");
    let (last, rereads) = evidence[1..].split_last().unwrap();
    assert!(!rereads.is_empty(), "{evidence:?}");
    assert!(rereads.iter().all(|line| *line == covering), "{evidence:?}");
    assert_eq!(last, "validated", "{evidence:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_retention_step_between_checkpoint_read_and_replay_keeps_the_projection_ready() {
    retention_step_between_checkpoint_read_and_replay(Profile::Standard).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hardened_retention_step_between_checkpoint_read_and_replay_keeps_the_projection_ready() {
    retention_step_between_checkpoint_read_and_replay(Profile::Hardened).await;
}

/// The process is killed as soon as the retention step returns, before
/// validation continues and before any clean close. The restarted daemon
/// must find the watermark advanced together with a checkpoint that covers
/// it: validation neither meets pruned replay nor defers.
async fn abort_right_after_the_retention_step(profile: Profile) {
    let (database, mut process, writer) = bootstrap(profile).await;
    let mut client = database.fixture.client("primary").await;
    database.commit_prunable_prefix(&mut client, &writer).await;
    let head = allocate_all(&mut client, &writer).await;
    served_at(&mut client, &writer, head, 1).await;
    drop(client);
    stop(&mut process);

    let mut process = database.spawn(Some("1:3"), Some(1));
    assert!(!process.wait_for_exit(TIMEOUT).unwrap().status.success());
    let evidence = database.evidence();
    assert_eq!(evidence.len(), 1, "{evidence:?}");
    assert!(advanced_through(&evidence[0]) < head);
    std::fs::remove_file(database.evidence_path()).unwrap();

    let mut process = database.start(Some(""));
    let mut client = database.fixture.client("primary").await;
    database.validation_settled().await;
    assert!(first_commit_is_pruned(&mut client, &writer).await);
    served_at(&mut client, &writer, head, 1).await;
    assert_first_generation_ready_at(&mut client, &writer, head).await;
    drop(client);
    stop(&mut process);
    assert_eq!(
        database.evidence(),
        [
            format!("read\tcheckpoint={head}\tstep=none"),
            "validated".to_owned()
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_abort_right_after_the_retention_step_restarts_with_a_covering_checkpoint() {
    abort_right_after_the_retention_step(Profile::Standard).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hardened_abort_right_after_the_retention_step_restarts_with_a_covering_checkpoint() {
    abort_right_after_the_retention_step(Profile::Hardened).await;
}

/// The sidecar is put back to a copy older than the recovery checkpoint in
/// the primary store but not older than the retention watermark. No
/// checkpoint covers that generation and its replay is pruned, yet its next
/// commit is retained: validation is deferred, the projection applies forward
/// and is served throughout, and it validates once it reaches the checkpoint.
async fn sidecar_behind_the_recovery_checkpoint(profile: Profile) {
    let (database, mut process, writer) = bootstrap(profile).await;
    let mut client = database.fixture.client("primary").await;
    database.commit_prunable_prefix(&mut client, &writer).await;
    let head = allocate_all(&mut client, &writer).await;
    served_at(&mut client, &writer, head, 1).await;
    drop(client);
    stop(&mut process);

    // Prune the first commits; a clean stop leaves the checkpoint at the
    // head. The sidecar copied here is the one restored below.
    let mut process = database.start(Some("1:3"));
    database.validation_settled().await;
    stop(&mut process);
    assert!(advanced_through(&database.evidence()[0]) < head);
    std::fs::copy(database.sidecar(), database.saved_sidecar()).unwrap();

    // Commit further, so the next clean stop moves the checkpoint past it.
    let mut process = database.start(None);
    let mut client = database.fixture.client("primary").await;
    let mut top = head;
    for index in 0..4 {
        top = create(&mut client, &writer, 500 + index).await;
    }
    assert_eq!(top, head + 4);
    served_at(&mut client, &writer, top, 1).await;
    drop(client);
    stop(&mut process);

    std::fs::copy(database.saved_sidecar(), database.sidecar()).unwrap();
    std::fs::remove_file(database.evidence_path()).unwrap();
    let mut process = database.start(Some(""));
    let mut client = database.fixture.client("primary").await;
    database.validation_settled().await;
    served_at(&mut client, &writer, top, 1).await;
    assert_first_generation_ready_at(&mut client, &writer, top).await;
    let next = allocate(&mut client, &writer, ALLOCATIONS).await;
    assert_eq!(next, top + 1);
    served_at(&mut client, &writer, next, 1).await;
    assert_first_generation_ready_at(&mut client, &writer, next).await;
    drop(client);
    stop(&mut process);

    // The first pass read no covering checkpoint twice and deferred. Only a
    // projection that went on applying while deferred can reach the read that
    // returns the checkpoint at `top`, and only that read validates.
    let evidence = database.evidence();
    let uncovered = "read\tcheckpoint=none\tstep=none";
    assert_eq!(
        evidence[..3],
        [uncovered, uncovered, "deferred"],
        "{evidence:?}"
    );
    assert_eq!(
        evidence[evidence.len() - 2..],
        [
            format!("read\tcheckpoint={top}\tstep=none"),
            "validated".to_owned()
        ],
        "{evidence:?}"
    );
    assert!(
        evidence[3..evidence.len() - 2]
            .iter()
            .all(|line| line == uncovered || line == "deferred"),
        "{evidence:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_sidecar_behind_the_recovery_checkpoint_defers_validation_and_applies_forward() {
    sidecar_behind_the_recovery_checkpoint(Profile::Standard).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hardened_sidecar_behind_the_recovery_checkpoint_defers_validation_and_applies_forward() {
    sidecar_behind_the_recovery_checkpoint(Profile::Hardened).await;
}

/// The sidecar is put back to a copy older than the retention watermark: the
/// commit its published generation applies next is pruned, so nothing can
/// bring it forward. It must reach Invalid at once rather than stay deferred.
async fn sidecar_behind_the_retention_watermark(profile: Profile) {
    let (database, mut process, writer) = bootstrap(profile).await;
    let mut client = database.fixture.client("primary").await;
    let mut stale = 1;
    for index in 0..3 {
        stale = create(&mut client, &writer, index).await;
    }
    assert_eq!(stale, 4);
    // No event has produced a row yet; the projection is published through
    // the event-free prefix all the same.
    served_at(&mut client, &writer, stale, 0).await;
    assert_first_generation_ready_at(&mut client, &writer, stale).await;
    drop(client);
    stop(&mut process);
    std::fs::copy(database.sidecar(), database.saved_sidecar()).unwrap();

    let mut process = database.start(None);
    let mut client = database.fixture.client("primary").await;
    database.commit_prunable_prefix(&mut client, &writer).await;
    let head = allocate_all(&mut client, &writer).await;
    served_at(&mut client, &writer, head, 1).await;
    drop(client);
    stop(&mut process);

    let mut process = database.start(Some("1:256"));
    database.validation_settled().await;
    stop(&mut process);
    let watermark = advanced_through(&database.evidence()[0]);
    assert!(watermark > stale, "watermark {watermark}");

    std::fs::copy(database.saved_sidecar(), database.sidecar()).unwrap();
    std::fs::remove_file(database.evidence_path()).unwrap();
    let mut process = database.start(Some(""));
    let mut client = database.fixture.client("primary").await;
    let started = Instant::now();
    let invalid = loop {
        let status = status(&mut client, &writer).await;
        if status.lifecycle == v1::ProjectionLifecycle::Invalid as i32 {
            break status;
        }
        assert!(started.elapsed() < TIMEOUT, "never Invalid: {status:?}");
        tokio::task::yield_now().await;
    };
    assert_eq!(
        invalid.failure.map(|failure| failure.code),
        Some(v1::ProjectionFailureCode::MissingCommit as i32)
    );
    assert_eq!(
        query(&mut client, &writer, head).await,
        v1::query_projection_response::Result::Invalid(v1::QueryProjectionInvalid {
            reason: v1::ProjectionFailureCode::MissingCommit as i32,
        })
    );
    // The authoritative path is unaffected by the unusable projection.
    assert_eq!(create(&mut client, &writer, 900).await, head + 1);
    drop(client);
    stop(&mut process);

    // One uncovered read decided it; the worker never deferred or retried.
    let evidence = database.evidence();
    assert_eq!(
        evidence
            .iter()
            .filter(|line| line.starts_with("read\t"))
            .collect::<Vec<_>>(),
        ["read\tcheckpoint=none\tstep=none"],
        "{evidence:?}"
    );
    assert!(!evidence.iter().any(|line| line == "deferred"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_sidecar_behind_the_retention_watermark_reaches_invalid_without_deferring() {
    sidecar_behind_the_retention_watermark(Profile::Standard).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hardened_sidecar_behind_the_retention_watermark_reaches_invalid_without_deferring() {
    sidecar_behind_the_retention_watermark(Profile::Hardened).await;
}

/// Waits until the follower has durably applied through `sequence`.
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
/// follower as an ordinary changelog transaction: its watermark advances with
/// no local retention step and no local recovery checkpoint. The follower
/// must still restart, and must not hold its projection Invalid.
///
/// Only the Hardened profile runs here. A Standard primary must first commit
/// about 10,000 commands to seal an extent, and a follower's first start over
/// them takes well over the harness's start-up bound in a debug build; run by
/// hand it ends in the same refusal.
async fn follower_restarts_after_a_replicated_prune(profile: Profile) {
    let database = Database {
        fixture: Fixture::new(),
        profile,
    };
    let fixture = &database.fixture;
    let mut process = database.start(None);
    stop(&mut process);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = database.start(None);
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

    // Prune on the primary with the follower attached and acknowledged, then
    // commit once more: the follower applies the prune before that commit.
    drop(client);
    stop(&mut primary);
    let mut primary = database.start(Some("1:256"));
    let mut client = fixture.client("primary").await;
    database.validation_settled().await;
    let watermark = advanced_through(&database.evidence()[0]);
    let next = allocate(&mut client, &writer, ALLOCATIONS).await;
    assert_eq!(next, head + 1);
    follower_applied(&mut reader, &admin, next).await;
    drop(reader);
    stop(&mut follower);
    assert_eq!(
        riffdb_storage_redb::RedbOfflineRetention::bind(fixture.database("follower"))
            .status()
            .map(|status| status.watermark_sequence)
            .ok(),
        Some(watermark),
        "the prune was not replicated"
    );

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
#[ignore = "known defect: follower start-up validates each projection by full replay with no recovery checkpoint, meets the replicated watermark as HistoryPruned, and refuses to start (CorruptHistory)"]
async fn hardened_follower_restarts_after_a_replicated_retention_prune() {
    follower_restarts_after_a_replicated_prune(Profile::Hardened).await;
}
