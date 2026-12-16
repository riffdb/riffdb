#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! Public-boundary proofs for ADR-0392 / WP-991 & WP-992:
//! - `retention_is_held_without_authoritative_source_closure` (`prune-needs-source-closure`)
//! - `a_removed_sidecar_is_rebuilt_from_the_authoritative_source_after_a_prune` (`rebuild-after-prune-is-seeded`)
//! - `a_source_republished_after_a_prune_equals_a_full_evaluation_on_an_unpruned_twin` (`incremental-source-after-a-prune`)
//! - `a_source_above_one_seed_publishes_and_seeds_in_bounded_steps` (`large-source-in-bounded-steps`)
//! - `a_hand_copied_stale_sidecar_is_discarded_and_rebuilt` (`foreign-sidecar-is-discarded`)
//! - `a_pruned_store_reports_each_projection_and_holds_retention_for_the_unsourced` (`pruned-store-reports-each-projection`)

#[allow(dead_code)]
#[path = "replication_follower/support.rs"]
mod support;

#[path = "projection_sources_v3/follower_wp993.rs"]
mod follower_wp993;

use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, Amount, CONTRACT_LINEAGE, CreateBudget,
};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, CallMetadata, PublicErrorKind, RiffDbClient,
    generate_request_id, v1,
};
use riffdb_storage_api::{
    ProjectionSourceBudgetKind, ProjectionSourceTableUsageV1, RetentionFenceBinding,
};
use riffdb_storage_redb::RedbOfflineRetention;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use support::{Fixture, seed_primary, stop};

const BUDGET_CONTRACT: &str = include_str!("../contracts/examples/budget.riff");
const ORG: [u8; 16] = [0x41; 16];
const TIMEOUT: Duration = Duration::from_secs(120);
const POLL_INTERVAL: Duration = Duration::from_millis(25);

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

fn sidecar_path(database: &Path) -> PathBuf {
    let mut name = database.as_os_str().to_os_string();
    name.push(".derived");
    PathBuf::from(name)
}

fn configure_retention(fixture: &Fixture, name: &str, retained_sequences: u64, per_epoch: u64) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(fixture.config(name))
        .unwrap();
    writeln!(
        file,
        "\n[maintenance.retention]\nretained_sequences = {retained_sequences}\nsequences_per_epoch = {per_epoch}"
    )
    .unwrap();
}

fn spawn_daemon_with_env(
    fixture: &Fixture,
    name: &str,
    profile: Profile,
    extra_env: &[(&str, &str)],
) -> ChildProcessController {
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log(name))
        .arg("--config")
        .unwrap()
        .arg(fixture.config(name))
        .unwrap()
        .arg("--redb-commit-profile")
        .unwrap()
        .arg(profile.argument())
        .unwrap();
    for (key, value) in extra_env {
        spec = spec.env(*key, *value).unwrap();
    }
    ChildProcessController::spawn(&spec).unwrap()
}

fn start_daemon(fixture: &Fixture, name: &str, profile: Profile) -> ChildProcessController {
    start_daemon_with_env(fixture, name, profile, &[])
}

fn start_daemon_with_env(
    fixture: &Fixture,
    name: &str,
    profile: Profile,
    extra_env: &[(&str, &str)],
) -> ChildProcessController {
    let process = spawn_daemon_with_env(fixture, name, profile, extra_env);
    let readiness = process.wait_for_readiness("riffdbd-", TIMEOUT).unwrap();
    assert!(readiness.starts_with("riffdbd-ready-v1\t"), "{readiness}");
    process
}

async fn deploy_contract(client: &mut RiffDbClient, admin: &CallMetadata, source: &str) {
    deploy_contract_version(client, admin, source, None).await;
}

async fn deploy_contract_version(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    source: &str,
    expected_active_version: Option<u64>,
) {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: source.into(),
                expected_active_version,
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            deployed.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "expected Activated deployment, got {:?}",
        deployed.result
    );
}

async fn create_budget_writer(client: &mut RiffDbClient, admin: &CallMetadata) -> CallMetadata {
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
                capability_id: support::capability_id(11).as_bytes().to_vec(),
                principal_id: "source-v3-writer".into(),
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
                        Permission::QueryProjection(scoped(2)),
                        Permission::ReadProjectionStatus(scoped(1)),
                        Permission::ReadProjectionStatus(scoped(2)),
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
        panic!("normal capability required");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability required");
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

async fn create_budget(
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    key_suffix: &str,
    fiscal_year: i64,
) -> u64 {
    client
        .execute_generated(
            &CreateBudget {
                idempotency_key: format!("create-{key_suffix}"),
                organization_id: ORG,
                fiscal_year,
                approved_amount: Amount::from_minor_units(10_000_000).unwrap(),
            },
            AttemptBudget::new(1).unwrap(),
            writer,
        )
        .await
        .unwrap()
        .response()
        .commit_sequence
}

async fn allocate_budget(
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    key_suffix: &str,
    fiscal_year: i64,
    matter: u128,
    minor_units: i128,
) -> u64 {
    client
        .execute_generated(
            &AllocateBudget {
                idempotency_key: format!("alloc-{key_suffix}"),
                organization_id: ORG,
                fiscal_year,
                matter_id: matter.to_be_bytes(),
                amount: Amount::from_minor_units(minor_units).unwrap(),
            },
            AttemptBudget::new(1).unwrap(),
            writer,
        )
        .await
        .unwrap()
        .response()
        .commit_sequence
}

async fn query_projection_ready(
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    projection_id: u32,
    required_sequence: u64,
) -> Vec<v1::ProjectionRow> {
    let started = Instant::now();
    loop {
        let mut cursor = None;
        let mut rows = Vec::new();
        let mut ready = true;
        loop {
            let response = client
                .query_projection(
                    v1::QueryProjectionRequest {
                        request_id: request_id(),
                        contract: active_contract(),
                        projection_id,
                        leading_components: Vec::new(),
                        required_sequence: Some(required_sequence),
                        wait_nanos: 5_000_000_000,
                        page: Some(v1::PageRequest {
                            limit: Some(500),
                            cursor: cursor.clone(),
                        }),
                    },
                    writer,
                )
                .await
                .unwrap();
            match response.result {
                Some(v1::query_projection_response::Result::Ready(page)) => {
                    let data = page.data.expect("ready page data");
                    rows.extend(data.items);
                    if data.next_cursor.is_none() {
                        break;
                    }
                    cursor = data.next_cursor;
                }
                Some(v1::query_projection_response::Result::Invalid(invalid)) => {
                    panic!("projection unexpectedly became Invalid: {invalid:?}");
                }
                _ => {
                    ready = false;
                    break;
                }
            }
        }
        if ready {
            return rows;
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "projection {projection_id} did not become ready through {required_sequence}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn sealed_extent_in(directory: &Path) -> bool {
    fs::read_dir(directory).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".riffjournal.sealed.")
    })
}

async fn commit_until_sealed_if_standard(
    fixture: &Fixture,
    name: &str,
    profile: Profile,
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    prefix: &str,
    year_base: i64,
) -> u64 {
    match profile {
        Profile::Hardened => {
            let mut last = 0;
            for i in 0..8_i64 {
                last = create_budget(client, writer, &format!("{prefix}-{i}"), year_base + i).await;
            }
            last
        }
        Profile::Standard => {
            let dir = fixture.database(name).parent().unwrap().to_path_buf();
            let initial_sealed_count = fs::read_dir(&dir)
                .unwrap()
                .filter(|e| {
                    e.as_ref()
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .contains(".riffjournal.sealed.")
                })
                .count();
            let mut lanes = tokio::task::JoinSet::new();
            for lane in 0..12_i64 {
                let mut client = fixture.client(name).await;
                let writer = writer.clone();
                let dir = dir.clone();
                let prefix = prefix.to_owned();
                let _ = lanes.spawn(async move {
                    let mut last = 0_u64;
                    for index in 0..4_096_i64 {
                        last = create_budget(
                            &mut client,
                            &writer,
                            &format!("{prefix}-l{lane}-{index}"),
                            year_base + lane * 10_000 + index,
                        )
                        .await;
                        if index % 32 == 31 {
                            let count = fs::read_dir(&dir)
                                .unwrap()
                                .filter(|e| {
                                    e.as_ref()
                                        .unwrap()
                                        .file_name()
                                        .to_string_lossy()
                                        .contains(".riffjournal.sealed.")
                                })
                                .count();
                            if count > initial_sealed_count || sealed_extent_in(&dir) {
                                return last;
                            }
                        }
                    }
                    last
                });
            }
            let mut max_seq = 0;
            while let Some(res) = lanes.join_next().await {
                max_seq = max_seq.max(res.unwrap());
            }
            max_seq
        }
    }
}

async fn wait_for_watermark_above(
    database: &Path,
    min_watermark: u64,
    client: &mut RiffDbClient,
    writer: &CallMetadata,
) -> u64 {
    wait_for_watermark_above_with_timeout(database, min_watermark, client, writer, TIMEOUT).await
}

async fn wait_for_watermark_above_with_timeout(
    _database: &Path,
    min_watermark: u64,
    client: &mut RiffDbClient,
    writer: &CallMetadata,
    timeout: Duration,
) -> u64 {
    let started = Instant::now();
    loop {
        match client
            .get_commit(
                v1::GetCommitRequest {
                    request_id: request_id(),
                    commit_sequence: min_watermark,
                    observed_history_incarnation: None,
                },
                writer,
            )
            .await
        {
            Err(error)
                if error.public_error().map(|e| e.kind())
                    == Some(PublicErrorKind::HistoryPruned) =>
            {
                return min_watermark;
            }
            Ok(_) => {}
            Err(other) => panic!("unexpected get_commit({min_watermark}) error: {other:?}"),
        }
        assert!(
            started.elapsed() < timeout,
            "retention watermark never reached {min_watermark}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// req: REC-003, PRJ-004
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_is_held_without_authoritative_source_closure() {
    // Part 1: Real riffdbd without retention configured. Commit 1 triggers the
    // initial authoritative source publication (closure = 1), then commits 2..=6
    // advance both durable_application_head and the Ready sidecar projection
    // frontier to 6 while the authoritative source stays at 1.
    // Offline retention MUST hold at 1 with ProjectionSourceClosure (proving the
    // cache frontier at 6 is a fence and NEVER closure) and refuse prune_to(2).
    let fixture = Fixture::new();
    let mut init = start_daemon(&fixture, "primary", Profile::Hardened);
    stop(&mut init);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));

    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
    let writer = create_budget_writer(&mut client, &admin).await;
    let first_seq = create_budget(&mut client, &writer, "base", 2027).await;
    assert_eq!(first_seq, 1);
    let _ = query_projection_ready(&mut client, &writer, 1, first_seq).await;

    // Wait briefly so the source worker publishes the initial source at seq 1,
    // then commit 5 more event-free commands (seqs 2..=6) and wait for the
    // sidecar projection cache frontier to reach seq 6.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut head_before_prune = first_seq;
    for i in 0..5_i64 {
        head_before_prune = create_budget(&mut client, &writer, &format!("p-{i}"), 3000 + i).await;
    }
    let _ = query_projection_ready(&mut client, &writer, 1, head_before_prune).await;
    drop(client);
    stop(&mut primary);

    let db_path = fixture.database("primary");
    let status = RedbOfflineRetention::bind(&db_path).status().unwrap();
    let stderr_text = fs::read_to_string(fixture.stderr_log("primary")).unwrap_or_default();
    assert!(
        status.max_permissible_watermark.unwrap_or(0) >= 1,
        "initial source never published! status={status:?}\nstderr:\n{stderr_text}"
    );
    assert_eq!(
        status.fence_binding,
        RetentionFenceBinding::ProjectionSourceClosure,
        "retention must be held by ProjectionSourceClosure even when the Ready cache frontier is at {head_before_prune}, got: {status:?}"
    );
    let held_at = status
        .max_permissible_watermark
        .expect("max_permissible_watermark");
    assert!(
        held_at < head_before_prune,
        "source closure ({held_at}) must hold below Ready cache frontier ({head_before_prune})"
    );
    assert!(
        RedbOfflineRetention::bind(&db_path)
            .prune_to(held_at + 1)
            .is_err(),
        "prune_to({}) must refuse beyond authoritative source closure ({held_at})",
        held_at + 1
    );

    // Part 2: Restart real riffdbd with online retention enabled; the production
    // source worker republishes an authoritative source past held_at, projection
    // rolls over, and online retention advances past held_at + 1. Kill mid-run
    // with SIGKILL and restart cleanly.
    configure_retention(&fixture, "primary", 2, 64);
    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    let mut head = head_before_prune;
    for i in 0..4_u128 {
        head = allocate_budget(&mut client, &writer, &format!("a-{i}"), 2027, i, 100).await;
    }
    let _ = query_projection_ready(&mut client, &writer, 1, head).await;
    let watermark = wait_for_watermark_above(&db_path, held_at + 2, &mut client, &writer).await;
    assert!(watermark >= held_at + 2);

    // Trigger another write + SIGKILL, then restart and verify exact projection rows.
    let head2 = allocate_budget(&mut client, &writer, "after-prune", 2027, 99, 250).await;
    drop(client);
    primary.kill(TIMEOUT).unwrap();

    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    let rows = query_projection_ready(&mut client, &writer, 1, head2).await;
    assert_eq!(rows.len(), 1, "expected 1 fiscal-year group row");
    drop(client);
    stop(&mut primary);
}

// req: REC-003, PRJ-003, PRJ-004
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removed_sidecar_is_rebuilt_from_the_authoritative_source_after_a_prune() {
    for profile in [Profile::Hardened, Profile::Standard] {
        let fixture = Fixture::new();
        let mut init = start_daemon(&fixture, "primary", profile);
        stop(&mut init);
        let (_, admin, _) = seed_primary(&fixture.database("primary"));
        configure_retention(&fixture, "primary", 4, 256);

        let mut primary = start_daemon(&fixture, "primary", profile);
        let mut client = fixture.client("primary").await;
        deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
        let writer = create_budget_writer(&mut client, &admin).await;
        let _ = create_budget(&mut client, &writer, "base", 2027).await;
        let mut head = 0;
        for i in 0..3_u128 {
            head = allocate_budget(&mut client, &writer, &format!("alloc-{i}"), 2027, i, 50).await;
        }
        let _ = query_projection_ready(&mut client, &writer, 1, head).await;
        // Let the initial authoritative source publish over the early commits before
        // sealing a journal extent on Standard profile, so retention can prune commit 1
        // immediately once the extent seals and restart rebuilds from source + tail.
        tokio::time::sleep(Duration::from_millis(400)).await;
        let sealed_head = commit_until_sealed_if_standard(
            &fixture,
            "primary",
            profile,
            &mut client,
            &writer,
            "pre",
            3_000,
        )
        .await;
        head = head.max(sealed_head);
        let tail_alloc = allocate_budget(&mut client, &writer, "tail-alloc", 2027, 99, 75).await;
        head = head.max(tail_alloc);
        let before_rows = query_projection_ready(&mut client, &writer, 1, head).await;
        assert_eq!(before_rows.len(), 1);

        let db_path = fixture.database("primary");
        let watermark = wait_for_watermark_above_with_timeout(
            &db_path,
            1,
            &mut client,
            &writer,
            Duration::from_secs(360),
        )
        .await;
        assert!(watermark >= 1, "profile={profile:?} watermark={watermark}");

        drop(client);
        stop(&mut primary);

        // Delete the projection sidecar completely after commit 1 is pruned.
        let sidecar = sidecar_path(&db_path);
        assert!(sidecar.exists(), "sidecar must exist before removal");
        fs::remove_file(&sidecar).unwrap();

        // Restart: daemon must seed from the authoritative source + retained tail.
        let mut primary = start_daemon(&fixture, "primary", profile);
        let mut client = fixture.client("primary").await;
        let after_rows = query_projection_ready(&mut client, &writer, 1, head).await;
        assert_eq!(
            after_rows, before_rows,
            "rebuilt rows after sidecar removal must match pre-removal rows ({profile:?})"
        );
        let next = allocate_budget(&mut client, &writer, "post-rebuild", 2027, 500, 25).await;
        let updated_rows = query_projection_ready(&mut client, &writer, 1, next).await;
        assert_eq!(updated_rows.len(), 1);
        drop(client);
        stop(&mut primary);
    }
}

// req: PRJ-004
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_republished_after_a_prune_equals_a_full_evaluation_on_an_unpruned_twin() {
    let pruned_fixture = Fixture::new();
    let twin_fixture = Fixture::new();

    let mut p_init = start_daemon(&pruned_fixture, "primary", Profile::Hardened);
    stop(&mut p_init);
    let (_, p_admin, _) = seed_primary(&pruned_fixture.database("primary"));
    configure_retention(&pruned_fixture, "primary", 4, 256);

    let mut t_init = start_daemon(&twin_fixture, "primary", Profile::Hardened);
    stop(&mut t_init);
    let (_, t_admin, _) = seed_primary(&twin_fixture.database("primary"));

    let mut pruned_proc = start_daemon(&pruned_fixture, "primary", Profile::Hardened);
    let mut twin_proc = start_daemon(&twin_fixture, "primary", Profile::Hardened);
    let mut p_client = pruned_fixture.client("primary").await;
    let mut t_client = twin_fixture.client("primary").await;

    deploy_contract(&mut p_client, &p_admin, BUDGET_CONTRACT).await;
    deploy_contract(&mut t_client, &t_admin, BUDGET_CONTRACT).await;
    let p_writer = create_budget_writer(&mut p_client, &p_admin).await;
    let t_writer = create_budget_writer(&mut t_client, &t_admin).await;

    // Identical phase 1 workload on both stores.
    for year in [2027_i64, 2028_i64] {
        let _ = create_budget(&mut p_client, &p_writer, &format!("y-{year}"), year).await;
        let _ = create_budget(&mut t_client, &t_writer, &format!("y-{year}"), year).await;
    }
    for i in 0..8_u128 {
        let year = if i % 2 == 0 { 2027 } else { 2028 };
        let _ = allocate_budget(&mut p_client, &p_writer, &format!("p1-{i}"), year, i, 10).await;
        let _ = allocate_budget(&mut t_client, &t_writer, &format!("p1-{i}"), year, i, 10).await;
    }
    let p_db = pruned_fixture.database("primary");
    let w1 = wait_for_watermark_above(&p_db, 4, &mut p_client, &p_writer).await;

    // Identical phase 2 workload AFTER commit 1..=w1 is already pruned on primary.
    let mut final_seq = 0;
    for i in 8..20_u128 {
        let year = if i % 2 == 0 { 2027 } else { 2028 };
        final_seq =
            allocate_budget(&mut p_client, &p_writer, &format!("p2-{i}"), year, i, 25).await;
        let t_seq =
            allocate_budget(&mut t_client, &t_writer, &format!("p2-{i}"), year, i, 25).await;
        assert_eq!(final_seq, t_seq);
    }
    // Wait for a second prune past w1 (requires incremental source publication over w1 > 0!).
    let w2 = wait_for_watermark_above(&p_db, w1 + 6, &mut p_client, &p_writer).await;
    assert!(w2 >= w1 + 6);

    // Delete pruned primary's sidecar to force rebuild purely from the incrementally
    // republished authoritative source + retained tail, then compare with unpruned twin.
    drop(p_client);
    stop(&mut pruned_proc);
    fs::remove_file(sidecar_path(&p_db)).unwrap();
    let mut pruned_proc = start_daemon(&pruned_fixture, "primary", Profile::Hardened);
    let mut p_client = pruned_fixture.client("primary").await;

    let pruned_rows = query_projection_ready(&mut p_client, &p_writer, 1, final_seq).await;
    let twin_rows = query_projection_ready(&mut t_client, &t_writer, 1, final_seq).await;
    assert_eq!(
        pruned_rows, twin_rows,
        "rebuilt projection from incrementally republished source must equal unpruned twin"
    );

    drop(p_client);
    drop(t_client);
    stop(&mut pruned_proc);
    stop(&mut twin_proc);
}

// req: PRJ-004
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_above_one_seed_publishes_and_seeds_in_bounded_steps() {
    // 1) Admission layer allows > 65,536 rows within the 256 MiB selected budget,
    //    and refuses above the 256 MiB / 512 MiB charge budgets.
    let over_65k = ProjectionSourceTableUsageV1::empty().after_candidate_allocation(
        70_000,
        70_000 * 128,
        512,
        1024,
    );
    assert!(
        over_65k.is_ok(),
        "a source above 65,536 rows within the 256 MiB budget must be admitted: {over_65k:?}"
    );
    let over_budget = ProjectionSourceTableUsageV1::empty().candidate_budget_exceeded(
        70_000 * 128 + 256 * 1024 * 1024,
        512,
        1024,
    );
    assert_eq!(
        over_budget,
        Some(ProjectionSourceBudgetKind::SelectedSourceBytes),
        "a source exceeding the 256 MiB selected budget must report typed SelectedSourceBytes"
    );
    let over_total =
        ProjectionSourceTableUsageV1::new(2, 250 * 1024 * 1024, 500 * 1024 * 1024, None)
            .unwrap()
            .candidate_budget_exceeded(20 * 1024 * 1024, 512, 1024);
    assert_eq!(
        over_total,
        Some(ProjectionSourceBudgetKind::TotalSourceTableBytes),
        "exceeding the 512 MiB total source-table budget must report typed TotalSourceTableBytes"
    );

    // 2) End-to-end daemon proof: publish, prune, remove sidecar, and rebuild a
    //    projection with > 65,536 distinct groups.
    let mut emits = String::new();
    for offset in 0..64 {
        emits.push_str(&format!(
            "    emit ItemRecorded {{ group_id: base_group + {offset}, value: 1 }}\n"
        ));
    }
    let contract = format!(
        r#"contract BulkGroups version 1 {{
  entity Counter {{
    key (bucket: i64)
    field hits: i64
  }}

  event ItemRecorded {{
    group_id: i64
    value: i64
  }}

  aggregate CounterAgg {{
    root Counter
    partition_by bucket
    conflict_key (bucket)
  }}

  command RecordBatch {{
    input idempotency_key: string<128>
    input bucket: i64
    input base_group: i64

    idempotency_key idempotency_key
    create Counter(bucket) as c
      else CounterExists {{ bucket: bucket }}

    set c.hits = 1

{emits}
    return Recorded {{ bucket: bucket }}
  }}

  projection GroupTotals {{
    source event ItemRecorded
    key (group_id)
    measure total = sum(value)
    measure hits = count()
    frontier transactionally_ordered
  }}
}}
"#
    );
    let _ = riffdb_contract_compiler::compile_contract_source(&contract)
        .expect("BulkGroups contract must compile");

    let fixture = Fixture::new();
    let mut init = start_daemon(&fixture, "primary", Profile::Hardened);
    stop(&mut init);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));

    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    deploy_contract(&mut client, &admin, &contract).await;

    use v1::capability_permission::Permission;
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: "BulkGroups".into(),
        stable_id,
    };
    let cap_resp = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: support::capability_id(12).as_bytes().to_vec(),
                principal_id: "bulk-writer".into(),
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
                    max_scan_rows: 500,
                    ..Default::default()
                }),
            },
            &admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = cap_resp.result else {
        panic!("normal capability required");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability required");
    };
    let writer = CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap());

    // 1030 batches * 64 groups = 65,920 distinct groups (> 65,536).
    // Commit across 2 concurrent lanes with disjoint bucket conflict keys so
    // segments stay well inside the 64 MiB source working-memory budget.
    let batches: i64 = 1030;
    let lanes: i64 = 2;
    let mut join_set = tokio::task::JoinSet::new();
    for lane in 0..lanes {
        let mut lane_client = fixture.client("primary").await;
        let lane_writer = writer.clone();
        let _ = join_set.spawn(async move {
            let mut max_seq = 0_u64;
            let mut batch = lane;
            while batch < batches {
                let mut fields = std::collections::BTreeMap::new();
                fields.insert(
                    "idempotency_key".to_owned(),
                    riffdb_client_rust::ApplicationValue::String(format!("bulk-{batch}")),
                );
                fields.insert(
                    "bucket".to_owned(),
                    riffdb_client_rust::ApplicationValue::I64(batch),
                );
                fields.insert(
                    "base_group".to_owned(),
                    riffdb_client_rust::ApplicationValue::I64(batch * 64),
                );
                let command =
                    riffdb_client_rust::ApplicationCommand::new("RecordBatch", None, fields)
                        .unwrap();
                let resp = lane_client
                    .execute_application_command(
                        command,
                        AttemptBudget::new(1).unwrap(),
                        &lane_writer,
                    )
                    .await
                    .unwrap();
                max_seq = max_seq.max(resp.commit_sequence.unwrap());
                batch += lanes;
            }
            max_seq
        });
    }
    let mut head = 0_u64;
    while let Some(res) = join_set.join_next().await {
        head = head.max(res.unwrap());
    }
    drop(client);
    stop(&mut primary);

    // Enable retention and restart: source_worker publishes the complete
    // >65,536-row authoritative source in bounded 128-row/4 MiB steps,
    // projection_worker seeds from it, and online retention prunes past commit 1.
    let db_path = fixture.database("primary");
    configure_retention(&fixture, "primary", 4, 256);
    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    let watermark = wait_for_watermark_above_with_timeout(
        &db_path,
        1,
        &mut client,
        &writer,
        Duration::from_secs(360),
    )
    .await;
    assert!(watermark >= 1);

    // Remove sidecar, restart, rebuild all 65,920 groups from the authoritative source.
    drop(client);
    stop(&mut primary);
    fs::remove_file(sidecar_path(&db_path)).unwrap();

    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    let total_rows = query_projection_ready(&mut client, &writer, 1, head)
        .await
        .len();
    assert_eq!(total_rows, (batches * 64) as usize);

    drop(client);
    stop(&mut primary);

    // Part 2 (ADR-0392 Decision 3): a source whose charge exceeds the selected-source
    // budget cannot publish, reports a typed ProjectionSourceFinding naming the budget
    // in authenticated health (degrading health without withdrawing readiness), and
    // holds retention at ProjectionSourceClosure.
    let budget_fixture = Fixture::new();
    let mut b_init = start_daemon(&budget_fixture, "primary", Profile::Hardened);
    stop(&mut b_init);
    let (_, b_admin, _) = seed_primary(&budget_fixture.database("primary"));
    configure_retention(&budget_fixture, "primary", 4, 256);

    let budget_limit = 64_u64;
    let budget_limit_text = budget_limit.to_string();
    let mut budget_primary = start_daemon_with_env(
        &budget_fixture,
        "primary",
        Profile::Hardened,
        &[(
            "RIFFDB_TEST_SELECTED_SOURCE_BUDGET_BYTES",
            budget_limit_text.as_str(),
        )],
    );
    let mut budget_client = budget_fixture.client("primary").await;
    deploy_contract(&mut budget_client, &b_admin, BUDGET_CONTRACT).await;
    let b_writer = create_budget_writer(&mut budget_client, &b_admin).await;
    let _ = create_budget(&mut budget_client, &b_writer, "over-base", 2027).await;
    let first_alloc =
        allocate_budget(&mut budget_client, &b_writer, "over-alloc-0", 2027, 0, 50).await;
    let mut b_head = first_alloc;
    for i in 1..12_u128 {
        b_head = allocate_budget(
            &mut budget_client,
            &b_writer,
            &format!("over-alloc-{i}"),
            2027,
            i,
            50,
        )
        .await;
    }
    let _ = query_projection_ready(&mut budget_client, &b_writer, 1, b_head).await;

    let started_health = Instant::now();
    let finding = loop {
        let resp = budget_client
            .health(
                v1::HealthRequest {
                    request_id: Some(request_id()),
                },
                &b_admin,
            )
            .await
            .unwrap();
        if let Some(v1::health_response::Result::Authenticated(health)) = resp.result
            && let Some(found) = health.projection_source_findings.first().cloned()
        {
            assert_eq!(
                health.status,
                v1::HealthStatus::Degraded as i32,
                "budget-exceeded finding must degrade health while keeping readiness"
            );
            break found;
        }
        assert!(
            started_health.elapsed() < Duration::from_secs(30),
            "expected typed ProjectionSourceFinding in AuthenticatedHealth"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    };
    assert_eq!(finding.contract_lineage, CONTRACT_LINEAGE);
    assert_eq!(finding.projection_id, 1);
    assert_eq!(finding.projection_plan_hash.len(), 32);
    assert_eq!(
        finding.kind,
        v1::ProjectionSourceFindingKind::SelectedSourceBudgetExceeded as i32
    );
    assert_eq!(finding.budget_limit_bytes, budget_limit);

    // Retention must remain held at ProjectionSourceClosure (the first event-emitting
    // commit that exceeded the budget remains retained; watermark cannot reach it).
    let held_commit = budget_client
        .get_commit(
            v1::GetCommitRequest {
                request_id: request_id(),
                commit_sequence: first_alloc,
                observed_history_incarnation: None,
            },
            &b_writer,
        )
        .await;
    assert!(
        held_commit.is_ok(),
        "commit {first_alloc} must remain retained when source exceeds budget: {held_commit:?}"
    );
    drop(budget_client);
    stop(&mut budget_primary);

    let budget_status = RedbOfflineRetention::bind(budget_fixture.database("primary"))
        .status()
        .unwrap();
    assert!(
        budget_status.watermark_sequence < first_alloc,
        "watermark {} must stay below held commit {first_alloc}",
        budget_status.watermark_sequence
    );
    assert_eq!(
        budget_status.fence_binding,
        RetentionFenceBinding::ProjectionSourceClosure
    );
}

/// ADR-0392 Decision 9 (`foreign-sidecar-is-discarded`, WP-992):
/// A sidecar `<db>.derived` hand-copied from another database (different
/// `database_id`) or from an older/stale incarnation (`history_incarnation`
/// mismatch or controls ahead of the store) is discarded on open and rebuilt
/// cleanly from the authoritative source plus retained tail.
// req: PRJ-004, REC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hand_copied_stale_sidecar_is_discarded_and_rebuilt() {
    // 1. Primary A: deploy contract, commit 1000 minor units across 2027,
    //    let authoritative source publish and online retention prune commit 1.
    let fixture_a = Fixture::new();
    let mut init_a = start_daemon(&fixture_a, "primary", Profile::Hardened);
    stop(&mut init_a);
    let (_, admin_a, _) = seed_primary(&fixture_a.database("primary"));
    configure_retention(&fixture_a, "primary", 4, 256);

    let mut primary_a = start_daemon(&fixture_a, "primary", Profile::Hardened);
    let mut client_a = fixture_a.client("primary").await;
    deploy_contract(&mut client_a, &admin_a, BUDGET_CONTRACT).await;
    let writer_a = create_budget_writer(&mut client_a, &admin_a).await;

    let _ = create_budget(&mut client_a, &writer_a, "a-b1", 2027).await;
    let mut head_a = 0_u64;
    for i in 0..8_u128 {
        head_a = allocate_budget(
            &mut client_a,
            &writer_a,
            &format!("a-alloc-{i}"),
            2027,
            i + 1,
            100,
        )
        .await;
    }
    let expected_a = query_projection_ready(&mut client_a, &writer_a, 1, head_a).await;
    assert_eq!(expected_a.len(), 1);
    wait_for_watermark_above(&fixture_a.database("primary"), 1, &mut client_a, &writer_a).await;
    drop(client_a);
    stop(&mut primary_a);

    // 2. Primary B (distinct database_id): deploy same contract, commit a
    //    DIFFERENT total (9999 minor units) for the exact same group (ORG, 2027)
    //    at a HIGHER commit sequence so a naive sidecar check sees controls
    //    both foreign and ahead of Primary A!
    let fixture_b = Fixture::new();
    let mut init_b = start_daemon(&fixture_b, "primary", Profile::Hardened);
    stop(&mut init_b);
    let (_, admin_b, _) = seed_primary(&fixture_b.database("primary"));

    let mut primary_b = start_daemon(&fixture_b, "primary", Profile::Hardened);
    let mut client_b = fixture_b.client("primary").await;
    deploy_contract(&mut client_b, &admin_b, BUDGET_CONTRACT).await;
    let writer_b = create_budget_writer(&mut client_b, &admin_b).await;
    let _ = create_budget(&mut client_b, &writer_b, "b-b1", 2027).await;
    let mut head_b = 0_u64;
    for i in 0..12_u128 {
        head_b = allocate_budget(
            &mut client_b,
            &writer_b,
            &format!("b-alloc-{i}"),
            2027,
            i + 1,
            999,
        )
        .await;
    }
    let rows_b = query_projection_ready(&mut client_b, &writer_b, 1, head_b).await;
    assert_ne!(
        rows_b, expected_a,
        "Primary B projection rows must differ from Primary A"
    );
    drop(client_b);
    stop(&mut primary_b);

    // Hand-copy Primary B's sidecar over Primary A's sidecar!
    let sidecar_a = sidecar_path(&fixture_a.database("primary"));
    let sidecar_b = sidecar_path(&fixture_b.database("primary"));
    assert!(sidecar_a.exists() && sidecar_b.exists());
    // Also copy a backup of Primary A's valid sidecar at `head_a` for part 2.
    let saved_sidecar_a = fixture_a
        .database("primary")
        .with_extension("saved-derived");
    fs::copy(&sidecar_a, &saved_sidecar_a).unwrap();
    fs::copy(&sidecar_b, &sidecar_a).unwrap();

    // Restart Primary A: it MUST discard Primary B's foreign sidecar on open,
    // rebuild from Primary A's authoritative source + tail, and serve Primary A's
    // exact values (never Primary B's!).
    let mut primary_a = start_daemon(&fixture_a, "primary", Profile::Hardened);
    let mut client_a = fixture_a.client("primary").await;
    let rebuilt_a = query_projection_ready(&mut client_a, &writer_a, 1, head_a).await;
    assert_eq!(
        rebuilt_a, expected_a,
        "foreign sidecar must be discarded and rebuilt from Primary A's authoritative source"
    );

    // 3. Now advance Primary A with more commits, stop, and hand-copy Primary A's
    //    OLD stale sidecar (saved from `head_a`, whose generation lacks base+tail
    //    closure after a further prune OR whose incarnation mismatches) back over
    //    `<db>.derived`.
    for i in 8..16_u128 {
        head_a = allocate_budget(
            &mut client_a,
            &writer_a,
            &format!("a-alloc-{i}"),
            2027,
            i + 1,
            100,
        )
        .await;
    }
    let expected_a2 = query_projection_ready(&mut client_a, &writer_a, 1, head_a).await;
    assert_ne!(expected_a2, expected_a);
    wait_for_watermark_above(&fixture_a.database("primary"), 9, &mut client_a, &writer_a).await;
    drop(client_a);
    stop(&mut primary_a);

    // Copy the stale older sidecar back over `<db>.derived`! Its generation base
    // is behind the new watermark (closure broken) and it carries stale rows.
    fs::copy(&saved_sidecar_a, &sidecar_a).unwrap();

    let mut primary_a = start_daemon(&fixture_a, "primary", Profile::Hardened);
    let mut client_a = fixture_a.client("primary").await;
    let rebuilt_a2 = query_projection_ready(&mut client_a, &writer_a, 1, head_a).await;
    assert_eq!(
        rebuilt_a2, expected_a2,
        "stale hand-copied sidecar behind the retention watermark must be discarded and rebuilt"
    );
    drop(client_a);
    stop(&mut primary_a);

    // 4. Verify `<db>.derived` persists the sidecar binding record (`sidecar_binding/v1`)
    //    and that a sidecar whose binding carries a different `history_incarnation`
    //    is also discarded and rebuilt cleanly on open.
    let original_binding = {
        use redb::{ReadableDatabase as _, ReadableTable as _};
        let db = redb::Database::open(&sidecar_a).unwrap();
        let read = db.begin_read().unwrap();
        let meta = read
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
            .expect("sidecar must persist meta table with sidecar_binding/v1");
        let binding_bytes = meta
            .get("sidecar_binding/v1")
            .unwrap()
            .expect("sidecar must persist sidecar_binding/v1 record");
        riffdb_storage_api::decode_sidecar_binding_v1(binding_bytes.value())
            .expect("sidecar_binding/v1 must decode cleanly")
    };
    {
        // Rewrite the sidecar's binding to a mismatched history_incarnation and
        // confirm the next open discards and rebuilds `<db>.derived`.
        let mismatched = riffdb_storage_api::StoredSidecarBindingV1::new(
            original_binding.database_id(),
            original_binding.history_incarnation() + 1,
        )
        .unwrap();
        let encoded = riffdb_storage_api::encode_sidecar_binding_v1(mismatched);
        let db = redb::Database::open(&sidecar_a).unwrap();
        let write = db.begin_write().unwrap();
        write
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
            .unwrap()
            .insert("sidecar_binding/v1", encoded.as_slice())
            .unwrap();
        write.commit().unwrap();
    }
    let mut primary_a = start_daemon(&fixture_a, "primary", Profile::Hardened);
    let mut client_a = fixture_a.client("primary").await;
    let rebuilt_after_incarnation =
        query_projection_ready(&mut client_a, &writer_a, 1, head_a).await;
    assert_eq!(
        rebuilt_after_incarnation, expected_a2,
        "incarnation-mismatched sidecar must be discarded and rebuilt from authoritative source"
    );
    drop(client_a);
    stop(&mut primary_a);
    {
        use redb::{ReadableDatabase as _, ReadableTable as _};
        let db = redb::Database::open(&sidecar_a).unwrap();
        let read = db.begin_read().unwrap();
        let meta = read
            .open_table(redb::TableDefinition::<&str, &[u8]>::new("meta"))
            .unwrap();
        let binding_bytes = meta.get("sidecar_binding/v1").unwrap().unwrap();
        let decoded = riffdb_storage_api::decode_sidecar_binding_v1(binding_bytes.value()).unwrap();
        assert_eq!(
            decoded, original_binding,
            "rebuilt sidecar must carry Primary A's exact (database_id, history_incarnation)"
        );
    }

    // 5. Same (database_id, history_incarnation) but a projection frontier AHEAD
    //    of Primary A's application head must also discard `<db>.derived` on open
    //    and rebuild cleanly from the authoritative source.
    {
        use redb::{ReadableDatabase as _, ReadableTable as _};
        let db = redb::Database::open(&sidecar_a).unwrap();
        let updated: Vec<(Vec<u8>, Vec<u8>)> = {
            let read = db.begin_read().unwrap();
            let controls = read
                .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
                    "projection_frontier",
                ))
                .unwrap();
            controls
                .iter()
                .unwrap()
                .map(|entry| {
                    let (k, v) = entry.unwrap();
                    let control =
                        riffdb_storage_api::proto_codec::decode_projection_control_v1(v.value())
                            .unwrap()
                            .into_parts()
                            .0;
                    let published = control.published().expect("published generation required");
                    let ahead = riffdb_storage_api::ProjectionGenerationPosition::new(
                        published.generation(),
                        riffdb_types::FrontierPosition::AppliedThrough(
                            riffdb_types::CommitSequence::new(head_a + 100).unwrap(),
                        ),
                    );
                    let forged = riffdb_storage_api::StoredProjectionControlV1::new(
                        control.identity().clone(),
                        control.highest_allocated_generation(),
                        Some(ahead),
                        None,
                        control.published_apply_mode(),
                        control.lifecycle(),
                        control.failure().cloned(),
                    )
                    .unwrap();
                    let encoded =
                        riffdb_storage_api::proto_codec::encode_projection_control_v1(&forged)
                            .unwrap();
                    (k.value().to_vec(), encoded.as_bytes().to_vec())
                })
                .collect()
        };
        assert!(!updated.is_empty());
        let write = db.begin_write().unwrap();
        {
            let mut controls = write
                .open_table(redb::TableDefinition::<&[u8], &[u8]>::new(
                    "projection_frontier",
                ))
                .unwrap();
            for (k, v) in updated {
                controls.insert(k.as_slice(), v.as_slice()).unwrap();
            }
        }
        write.commit().unwrap();
    }
    let mut primary_a = start_daemon(&fixture_a, "primary", Profile::Hardened);
    let mut client_a = fixture_a.client("primary").await;
    let rebuilt_after_ahead = query_projection_ready(&mut client_a, &writer_a, 1, head_a).await;
    assert_eq!(
        rebuilt_after_ahead, expected_a2,
        "ahead-of-head sidecar with matching binding must be discarded and rebuilt"
    );
    drop(client_a);
    stop(&mut primary_a);
}

/// ADR-0392 Decision 7 (`pruned-store-reports-each-projection`, WP-992):
/// 1. On a pruned store where every pruned tombstone records `events_count == 0`,
///    a projection over that range gets an exact source, serves `Ready`, emits no
///    `SourceUnavailable` health finding, and lets retention advance.
/// 2. On a pruned store where pruned commits carried events and a projection has
///    no covering source, that projection is `Invalid` with `SourceUnavailable`
///    and the retained point (`watermark + 1`) in both status and queries, health
///    reports `Degraded` with one `SourceUnavailable` finding for that identity
///    (and none for a sourced sibling), and retention stays held at
///    `ProjectionSourceClosure` until a contract removes that projection.
// req: PRJ-003, PRJ-004, REC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pruned_store_reports_each_projection_and_holds_retention_for_the_unsourced() {
    let event_budget_note = "  event BudgetNoteRecorded {\n    organization_id: uuid\n    fiscal_year: i64\n  }\n\n  aggregate AnnualBudget {";
    let budget_v2_two_projections = BUDGET_CONTRACT
        .replace(
            "contract LegalSpend version 1",
            "contract LegalSpend version 2",
        )
        .replace("  aggregate AnnualBudget {", event_budget_note)
        .trim_end()
        .trim_end_matches('}')
        .to_owned()
        + "\n  projection BudgetNoteCount {\n    source event BudgetNoteRecorded\n    key (organization_id, fiscal_year)\n    measure notes = count()\n    frontier transactionally_ordered\n  }\n}\n";
    let budget_v3_retire_p2 = BUDGET_CONTRACT
        .replace(
            "contract LegalSpend version 1",
            "contract LegalSpend version 3",
        )
        .replace("  aggregate AnnualBudget {", event_budget_note);
    let migration_v2_to_v3 =
        "migration LegalSpend from 2 to 3 {\n  retire projection BudgetNoteCount\n}\n";

    // ── Part 1: Zero-event tombstone rule (ADR-0392 D7) ───────────────────────
    {
        let fixture = Fixture::new();
        let mut init = start_daemon(&fixture, "primary", Profile::Hardened);
        stop(&mut init);
        let (_, admin, _) = seed_primary(&fixture.database("primary"));

        // Commit 6 event-free CreateBudget commands with source worker disabled
        // so NO source exists when we prune commits 1..=4 (events_count == 0).
        let mut primary = start_daemon_with_env(
            &fixture,
            "primary",
            Profile::Hardened,
            &[("RIFFDB_TEST_DISABLE_SOURCE_WORKER", "1")],
        );
        let mut client = fixture.client("primary").await;
        deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
        let writer = create_budget_writer(&mut client, &admin).await;
        for year in 2020..2026_i64 {
            let _ = create_budget(&mut client, &writer, &format!("zf-{year}"), year).await;
        }
        drop(client);
        stop(&mut primary);

        // Detach projection 1, prune commits 1..=4 (all zero-event tombstones),
        // then remove the detach hold and delete `<db>.derived`.
        let retention = RedbOfflineRetention::bind(fixture.database("primary"));
        retention
            .detach_projection(
                riffdb_types::ProjectionId::new(1).unwrap(),
                "zero-event-prune-setup",
                riffdb_types::Timestamp::new(1_780_000_000, 0).unwrap(),
            )
            .unwrap();
        let pruned = retention.prune_to(4).unwrap();
        assert_eq!(pruned.watermark_sequence, 4);
        retention
            .reattach_projection(
                riffdb_types::ProjectionId::new(1).unwrap(),
                "zero-event-prune-reattach",
                riffdb_types::Timestamp::new(1_780_000_001, 0).unwrap(),
            )
            .unwrap();
        let sidecar = sidecar_path(&fixture.database("primary"));
        if sidecar.exists() {
            fs::remove_file(&sidecar).unwrap();
        }

        // Now enable online retention and restart with the source worker active:
        // every pruned tombstone in 1..=4 recorded `events_count == 0`, so the
        // source worker accepts the pruned prefix as read and publishes an exact source.
        configure_retention(&fixture, "primary", 2, 256);
        let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
        let mut client = fixture.client("primary").await;
        let head = allocate_budget(&mut client, &writer, "zf-alloc-1", 2025, 1, 250).await;
        let rows = query_projection_ready(&mut client, &writer, 1, head).await;
        assert_eq!(
            rows.len(),
            1,
            "exact source over zero-event pruned range must serve Ready"
        );

        // Health must report Ready with zero projection source findings.
        let health = authenticated_health(&mut client, &admin).await;
        assert_eq!(health.status, v1::HealthStatus::Ready as i32);
        assert!(
            health.projection_source_findings.is_empty(),
            "zero-event pruned range must not produce SourceUnavailable health findings: {:?}",
            health.projection_source_findings
        );

        // Retention must continue advancing past the new event-bearing commits once
        // the exact source covers them.
        for i in 2..=6_u128 {
            let _ =
                allocate_budget(&mut client, &writer, &format!("zf-alloc-{i}"), 2025, i, 100).await;
        }
        let wm_after =
            wait_for_watermark_above(&fixture.database("primary"), 7, &mut client, &writer).await;
        assert!(wm_after >= 7);

        drop(client);
        stop(&mut primary);
    }

    // ── Part 2: Unsourced projection over pruned event-bearing history ────────
    // Construct a store where Projection 1 has a covering authoritative source
    // across a pruned event-bearing range while Projection 2 has none (modeling
    // a pre-sources pruned store without violating ADR-0392 D22's refusal of
    // adding a brand-new projection after pruning).
    {
        let fixture = Fixture::new();
        let mut init = start_daemon(&fixture, "primary", Profile::Hardened);
        stop(&mut init);
        let (_, admin, _) = seed_primary(&fixture.database("primary"));
        let base_config = fs::read_to_string(fixture.config("primary")).unwrap();

        // Step 1: Hold retention at sequence 1 while enabling retention so
        // `source_worker` publishes Projection 1's authoritative source while
        // `watermark == 0`.
        let hold_id = "pre-sources-setup-hold";
        RedbOfflineRetention::bind(fixture.database("primary"))
            .add_hold(hold_id, 1, "publish-p1-source-before-prune")
            .unwrap();
        configure_retention(&fixture, "primary", 3, 256);

        let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
        let mut client = fixture.client("primary").await;
        deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
        let writer = create_budget_writer(&mut client, &admin).await;

        let _ = create_budget(&mut client, &writer, "su-b1", 2028).await;
        let mut head = 0_u64;
        for i in 1..=8_u128 {
            head =
                allocate_budget(&mut client, &writer, &format!("su-alloc-{i}"), 2028, i, 100).await;
        }
        let expected_p1 = query_projection_ready(&mut client, &writer, 1, head).await;
        assert_eq!(expected_p1.len(), 1);
        drop(client);
        // Bounded check loop so slow CI/parallel load never flakes waiting for
        // `source_worker`'s initial publication while `watermark == 0`. Wait
        // until Projection 1's published source actually covers sequence 4
        // (not just ordinal >= 1, which may have published midway through the
        // 8 allocations before commit 4).
        let mut p1_published = false;
        for attempt in 0..20 {
            if attempt > 0 {
                primary = start_daemon(&fixture, "primary", Profile::Hardened);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            stop(&mut primary);
            if max_published_source_applied_through(&fixture.database("primary")) >= 4 {
                p1_published = true;
                break;
            }
        }
        assert!(
            p1_published,
            "Projection 1 must have a published authoritative source covering >= 4 before deploying v2"
        );

        // Step 2: Disable retention and source worker, then deploy v2 while
        // `watermark == 0` (allowed by D22) so Projection 2 exists in the active
        // catalog with NO authoritative source.
        fs::write(fixture.config("primary"), &base_config).unwrap();
        let mut primary = start_daemon_with_env(
            &fixture,
            "primary",
            Profile::Hardened,
            &[("RIFFDB_TEST_DISABLE_SOURCE_WORKER", "1")],
        );
        let mut client = fixture.client("primary").await;
        deploy_contract_version(&mut client, &admin, &budget_v2_two_projections, Some(1)).await;
        drop(client);
        stop(&mut primary);

        // Step 3: Offline: release hold, detach Projection 2, remove unseeded
        // `<db>.derived`, prune event-bearing commits 1..=4 (covered by
        // Projection 1's source), and reattach Projection 2.
        let retention = RedbOfflineRetention::bind(fixture.database("primary"));
        retention.remove_hold(hold_id).unwrap();
        retention
            .detach_projection(
                riffdb_types::ProjectionId::new(2).unwrap(),
                "pre-sources-pruned-setup",
                riffdb_types::Timestamp::new(1_780_000_010, 0).unwrap(),
            )
            .unwrap();
        let sidecar = sidecar_path(&fixture.database("primary"));
        if sidecar.exists() {
            fs::remove_file(&sidecar).unwrap();
        }
        let pruned_wm = retention.prune_to(4).unwrap().watermark_sequence;
        assert_eq!(pruned_wm, 4);
        retention
            .reattach_projection(
                riffdb_types::ProjectionId::new(2).unwrap(),
                "pre-sources-pruned-reattach",
                riffdb_types::Timestamp::new(1_780_000_011, 0).unwrap(),
            )
            .unwrap();

        // Re-enable retention and restart: Projection 1 rebuilds from its source
        // and serves Ready; Projection 2 has no source over pruned event-bearing
        // commits 2..=4 and must report Invalid(SourceUnavailable, at_sequence = 5)
        // while holding retention at 4.
        configure_retention(&fixture, "primary", 3, 256);
        let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
        let mut client = fixture.client("primary").await;

        // Wait for Projection 2 status to settle as Invalid(SourceUnavailable, at_sequence = retained_point).
        // Online retention stays held at `held_wm` (`retained_point - 1`) because
        // Projection 2 lacks source closure over the pruned event-bearing range.
        let started = Instant::now();
        let expected_retained_point = loop {
            let status_resp = client
                .get_projection_status(
                    v1::GetProjectionStatusRequest {
                        request_id: request_id(),
                        contract: active_contract(),
                        projection_id: 2,
                    },
                    &writer,
                )
                .await
                .unwrap();
            if let Some(v1::get_projection_status_response::Result::Found(found)) =
                status_resp.result
                && found.lifecycle == v1::ProjectionLifecycle::Invalid as i32
            {
                let failure = found.failure.expect("Invalid status must carry failure");
                assert_eq!(
                    failure.code,
                    v1::ProjectionFailureCode::SourceUnavailable as i32,
                    "unsourced projection status must report SourceUnavailable"
                );
                let retained_point = failure.at_sequence.expect(
                    "unsourced projection status must report retained point (watermark + 1)",
                );
                assert!(
                    retained_point > pruned_wm,
                    "retained point {retained_point} must be past pruned_wm ({pruned_wm})",
                );
                break retained_point;
            }
            assert!(
                started.elapsed() < TIMEOUT,
                "timed out waiting for Projection 2 to report Invalid(SourceUnavailable)"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        };
        let held_wm = expected_retained_point - 1;

        // QueryProjection for Projection 2 must return Invalid(SourceUnavailable, retained_sequence).
        let query_p2 = client
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: request_id(),
                    contract: active_contract(),
                    projection_id: 2,
                    page: Some(v1::PageRequest {
                        limit: Some(16),
                        cursor: None,
                    }),
                    ..Default::default()
                },
                &writer,
            )
            .await
            .unwrap();
        match query_p2.result {
            Some(v1::query_projection_response::Result::Invalid(invalid)) => {
                assert_eq!(
                    invalid.reason,
                    v1::ProjectionFailureCode::SourceUnavailable as i32
                );
                assert_eq!(invalid.retained_sequence, Some(expected_retained_point));
            }
            other => panic!("expected QueryProjection Invalid(SourceUnavailable), got {other:?}"),
        }

        // Projection 1 must continue serving Ready unaffected.
        let p1_rows = query_projection_ready(&mut client, &writer, 1, head).await;
        assert_eq!(p1_rows, expected_p1);

        // Authenticated health must be Degraded with exactly one SourceUnavailable
        // finding for Projection 2 (and none for Projection 1).
        let started = Instant::now();
        loop {
            let health = authenticated_health(&mut client, &admin).await;
            if health.status == v1::HealthStatus::Degraded as i32
                && !health.projection_source_findings.is_empty()
            {
                assert_eq!(
                    health.projection_source_findings.len(),
                    1,
                    "health must carry exactly one finding for Projection 2: {:?}",
                    health.projection_source_findings
                );
                let finding = &health.projection_source_findings[0];
                assert_eq!(
                    finding.kind,
                    v1::ProjectionSourceFindingKind::SourceUnavailable as i32
                );
                assert_eq!(finding.budget_limit_bytes, 0);
                assert_eq!(finding.projection_id, 2);
                break;
            }
            assert!(
                started.elapsed() < TIMEOUT,
                "timed out waiting for SourceUnavailable health finding"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }

        // Commit more allocations; retention MUST stay held at `pruned_wm`
        // because Projection 2 lacks source closure.
        for i in 9..=16_u128 {
            head =
                allocate_budget(&mut client, &writer, &format!("su-alloc-{i}"), 2028, i, 100).await;
        }
        let p1_rows_after = query_projection_ready(&mut client, &writer, 1, head).await;
        assert_eq!(p1_rows_after.len(), 1);
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(client);
        stop(&mut primary);

        let offline_status = RedbOfflineRetention::bind(fixture.database("primary"))
            .status()
            .unwrap();
        assert_eq!(
            offline_status.watermark_sequence, held_wm,
            "retention must stay held while unsourced Projection 2 is active"
        );
        assert_eq!(
            offline_status.fence_binding,
            RetentionFenceBinding::ProjectionSourceClosure,
            "held retention must cite ProjectionSourceClosure"
        );
        assert!(
            RedbOfflineRetention::bind(fixture.database("primary"))
                .prune_to(held_wm + 1)
                .is_err(),
            "offline prune past held watermark must be refused while unsourced Projection 2 is active"
        );

        // Restart daemon: Projection 1 stays Ready, Projection 2 stays
        // Invalid(SourceUnavailable, retained_point), and health still carries
        // exactly one SourceUnavailable finding for Projection 2.
        let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
        let mut client = fixture.client("primary").await;
        assert_eq!(
            query_projection_ready(&mut client, &writer, 1, head).await,
            p1_rows_after
        );
        let started = Instant::now();
        loop {
            let query_p2 = client
                .query_projection(
                    v1::QueryProjectionRequest {
                        request_id: request_id(),
                        contract: active_contract(),
                        projection_id: 2,
                        page: Some(v1::PageRequest {
                            limit: Some(16),
                            cursor: None,
                        }),
                        ..Default::default()
                    },
                    &writer,
                )
                .await
                .unwrap();
            if let Some(v1::query_projection_response::Result::Invalid(invalid)) = query_p2.result {
                assert_eq!(
                    invalid.reason,
                    v1::ProjectionFailureCode::SourceUnavailable as i32
                );
                assert_eq!(invalid.retained_sequence, Some(expected_retained_point));
                break;
            }
            assert!(
                started.elapsed() < TIMEOUT,
                "timed out waiting for Projection 2 Invalid(SourceUnavailable) after restart"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }

        // Apply the ADR-0392 D7 remedy: retire Projection 2 via contract migration v2 -> v3.
        // Health must recover to Ready with zero findings, and retention must advance!
        let v1_bundle = riffdb_contract_compiler::compile_contract_source(BUDGET_CONTRACT).unwrap();
        let v2_bundle = riffdb_contract_compiler::compile_contract_successor(
            &budget_v2_two_projections,
            &v1_bundle,
        )
        .unwrap();
        let v3_bundle =
            riffdb_contract_compiler::compile_contract_successor(&budget_v3_retire_p2, &v2_bundle)
                .unwrap();
        let migration = riffdb_contract_compiler::compile_migration_source(
            migration_v2_to_v3,
            &v2_bundle,
            &v3_bundle,
        )
        .unwrap();
        let plan = riffdb_catalog::ValidatedMigrationPlan::from_artifacts(
            riffdb_catalog::ValidatedContractBundle::from_compiler_bundle(v2_bundle).unwrap(),
            riffdb_catalog::ValidatedContractBundle::from_compiler_bundle(v3_bundle.clone())
                .unwrap(),
            migration,
        )
        .unwrap();
        let mig_op = riffdb_types::ContractMigrationOperationId::from_unix_milliseconds_and_random(
            1_786_000_000_000,
            [0x92; 10],
        )
        .unwrap();
        let migrator_response = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: request_id(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: support::capability_id(12).as_bytes().to_vec(),
                    principal_id: "source-v3-migrator".into(),
                    actor_kind: v1::ActorKind::Human as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec!["replication-process-test".into()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(
                                v1::capability_permission::Permission::MigrateContract(
                                    CONTRACT_LINEAGE.into(),
                                ),
                            ),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &admin,
            )
            .await
            .unwrap();
        let Some(v1::create_capability_response::Result::Normal(normal)) = migrator_response.result
        else {
            panic!("normal capability required");
        };
        let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result
        else {
            panic!("created capability required");
        };
        let migrator = CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap());

        client
            .apply_contract_migration(
                v1::ApplyContractMigrationRequest {
                    request_id: request_id(),
                    operation_id: mig_op.as_bytes().to_vec(),
                    candidate_bundle: v3_bundle.canonical_bytes().to_vec(),
                    migration_bundle: plan.canonical_migration_bundle().to_vec(),
                    confirmation:
                        v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
                    confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                    offline: false,
                },
                &migrator,
            )
            .await
            .unwrap();
        let started = Instant::now();
        loop {
            let op_status = client
                .get_contract_migration_operation(
                    v1::GetContractMigrationOperationRequest {
                        request_id: request_id(),
                        operation_id: mig_op.as_bytes().to_vec(),
                    },
                    &migrator,
                )
                .await
                .unwrap();
            if let Some(v1::get_contract_migration_operation_response::Result::Found(found)) =
                op_status.result
            {
                match v1::ContractMigrationPhase::try_from(found.phase) {
                    Ok(v1::ContractMigrationPhase::Succeeded) => break,
                    Ok(
                        v1::ContractMigrationPhase::FailedClosed
                        | v1::ContractMigrationPhase::FailedRolledBack,
                    ) => panic!("v2 -> v3 projection-retirement migration failed: {found:?}"),
                    _ => {}
                }
            }
            assert!(
                started.elapsed() < TIMEOUT,
                "timed out waiting for v2 -> v3 projection-retirement migration"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        let started = Instant::now();
        loop {
            let health = authenticated_health(&mut client, &admin).await;
            if health.status == v1::HealthStatus::Ready as i32
                && health.projection_source_findings.is_empty()
            {
                break;
            }
            assert!(
                started.elapsed() < TIMEOUT,
                "timed out waiting for HealthStatus::Ready after removing unsourced projection; last={health:?}"
            );
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        let unblocked_wm = wait_for_watermark_above(
            &fixture.database("primary"),
            held_wm + 4,
            &mut client,
            &writer,
        )
        .await;
        assert!(unblocked_wm >= held_wm + 4);

        drop(client);
        stop(&mut primary);
    }
}

async fn authenticated_health(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> v1::AuthenticatedHealth {
    let response = client
        .health(
            v1::HealthRequest {
                request_id: Some(request_id()),
            },
            admin,
        )
        .await
        .unwrap();
    match response.result {
        Some(v1::health_response::Result::Authenticated(health)) => health,
        other => panic!("expected AuthenticatedHealth, got {other:?}"),
    }
}

/// Measurement harness invoked by `scripts/check-source-publication-interference --measure`
/// (ADR-0392 Decision 4). Runs counterbalanced idle vs active-publication cells on both
/// `Standard` and `Hardened` profiles and writes the specs-only JSON summary to
/// `RIFFDB_INTERFERENCE_EVIDENCE_OUT`.
#[ignore = "invoked by scripts/check-source-publication-interference --measure"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn measure_source_publication_interference() {
    use riffdb_storage_api::AuthoritativeNamespaceV3;

    let output_path = std::env::var("RIFFDB_INTERFERENCE_EVIDENCE_OUT")
        .expect("RIFFDB_INTERFERENCE_EVIDENCE_OUT must be set");
    let duration_secs: u64 = std::env::var("RIFFDB_INTERFERENCE_CELL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5);
    let lanes: usize = 8;
    let order = ["idle", "active", "active", "idle"];

    // Strip the projection block from BUDGET_CONTRACT for the idle arm so the
    // write workload, schema, commands, and events are identical while zero
    // authoritative projection sources are published.
    let proj_idx = BUDGET_CONTRACT
        .find("\n  projection ")
        .expect("BUDGET_CONTRACT must declare a projection");
    let proj_end = BUDGET_CONTRACT[proj_idx..]
        .find("\n  }")
        .map(|off| proj_idx + off + 4)
        .expect("projection block closing brace");
    let idle_contract = format!(
        "{}{}",
        &BUDGET_CONTRACT[..proj_idx],
        &BUDGET_CONTRACT[proj_end..]
    );
    let _ = riffdb_contract_compiler::compile_contract_source(&idle_contract)
        .expect("idle contract without projection must compile");

    let mut profiles_json = Vec::new();
    for (profile_name, profile) in [
        ("standard", Profile::Standard),
        ("hardened", Profile::Hardened),
    ] {
        let mut cells_json = Vec::new();
        let mut idle_throughputs = Vec::new();
        let mut active_throughputs = Vec::new();
        let mut idle_p99s = Vec::new();
        let mut active_p99s = Vec::new();
        let mut arm_reps = [0_u32; 2];

        for arm in order {
            let is_active = arm == "active";
            let rep_idx = usize::from(is_active);
            arm_reps[rep_idx] += 1;
            let rep = arm_reps[rep_idx];

            let fixture = Fixture::new();
            let mut init = start_daemon(&fixture, "primary", profile);
            stop(&mut init);
            let (_, admin, _) = seed_primary(&fixture.database("primary"));

            // Phase 1: deploy contract and seed 64 budgets before starting the
            // measured write window so active cells have immediate source work.
            let mut primary = start_daemon(&fixture, "primary", profile);
            let mut client = fixture.client("primary").await;
            let contract_src = if is_active {
                BUDGET_CONTRACT
            } else {
                idle_contract.as_str()
            };
            deploy_contract(&mut client, &admin, contract_src).await;
            let writer = create_budget_writer(&mut client, &admin).await;
            for yr in 2027..2059_i64 {
                let _ = create_budget(&mut client, &writer, &format!("seed-{yr}"), yr).await;
                let _ = allocate_budget(
                    &mut client,
                    &writer,
                    &format!("seed-a-{yr}"),
                    yr,
                    yr as u128,
                    10,
                )
                .await;
            }
            drop(client);
            stop(&mut primary);

            let db_path = fixture.database("primary");
            let before_published_ordinal = max_published_source_root_ordinal(&db_path);

            // Phase 2: enable retention so active arm continuously triggers
            // authoritative source publication and rollover under writer load.
            configure_retention(&fixture, "primary", 8, 256);
            let mut primary = start_daemon(&fixture, "primary", profile);

            // Warmup 1s, then measure for `duration_secs`.
            let warmup_end = Instant::now() + Duration::from_secs(1);
            let measure_end = warmup_end + Duration::from_secs(duration_secs);
            let mut join_set = tokio::task::JoinSet::new();
            for lane in 0..lanes {
                let mut lane_client = fixture.client("primary").await;
                let lane_writer = writer.clone();
                let _ = join_set.spawn(async move {
                    let mut latencies_us = Vec::with_capacity(4096);
                    let mut seq_idx = 0_u128;
                    let year = 2027 + (lane as i64 % 32);
                    loop {
                        let now = Instant::now();
                        if now >= measure_end {
                            break;
                        }
                        let t0 = Instant::now();
                        let _ = allocate_budget(
                            &mut lane_client,
                            &lane_writer,
                            &format!("m-{lane}-{seq_idx}"),
                            year,
                            (lane as u128) * 1_000_000 + seq_idx,
                            1,
                        )
                        .await;
                        let dt_us = t0.elapsed().as_micros() as u64;
                        if t0 >= warmup_end {
                            latencies_us.push(dt_us);
                        }
                        seq_idx += 1;
                    }
                    latencies_us
                });
            }
            let mut all_latencies = Vec::new();
            while let Some(res) = join_set.join_next().await {
                all_latencies.extend(res.unwrap());
            }
            all_latencies.sort_unstable();
            assert!(
                !all_latencies.is_empty(),
                "cell produced zero measured commits"
            );
            let commands_committed = all_latencies.len() as u64;
            let p50_us = all_latencies[all_latencies.len() / 2];
            let p99_idx = ((all_latencies.len() * 99) / 100).min(all_latencies.len() - 1);
            let p99_us = all_latencies[p99_idx];
            let throughput_ops_s = commands_committed as f64 / duration_secs as f64;

            stop(&mut primary);

            // Inspect the stopped authoritative store to prove whether any
            // brand-new authoritative projection source root was published
            // DURING the Phase 2 measured write window.
            let after_published_ordinal = max_published_source_root_ordinal(&db_path);
            let sources_published = if after_published_ordinal > before_published_ordinal {
                count_published_source_objects_after(
                    &db_path,
                    before_published_ordinal,
                    after_published_ordinal,
                )
                .max(1)
            } else {
                0
            };
            if is_active {
                assert!(
                    sources_published >= 1,
                    "active cell {profile_name} rep {rep} must publish at least one new source during Phase 2 (before_ordinal={before_published_ordinal}, after_ordinal={after_published_ordinal})"
                );
                active_throughputs.push(throughput_ops_s);
                active_p99s.push(p99_us as f64);
            } else {
                assert_eq!(
                    sources_published, 0,
                    "idle cell {profile_name} rep {rep} must publish zero sources"
                );
                assert_eq!(
                    after_published_ordinal, 0,
                    "idle cell {profile_name} rep {rep} must have zero published source roots"
                );
                idle_throughputs.push(throughput_ops_s);
                idle_p99s.push(p99_us as f64);
            }

            cells_json.push(format!(
                r#"        {{"arm":"{arm}","rep":{rep},"commands_committed":{commands_committed},"duration_secs":{duration_secs},"throughput_ops_s":{throughput_ops_s:.6},"p50_us":{p50_us},"p99_us":{p99_us},"sources_published":{sources_published}}}"#
            ));
        }

        let median = |mut v: Vec<f64>| -> f64 {
            v.sort_by(|a, b| a.total_cmp(b));
            let mid = v.len() / 2;
            if v.len().is_multiple_of(2) {
                (v[mid - 1] + v[mid]) / 2.0
            } else {
                v[mid]
            }
        };
        let idle_tp = median(idle_throughputs);
        let active_tp = median(active_throughputs);
        let tp_ratio = active_tp / idle_tp;
        let idle_p99 = median(idle_p99s);
        let active_p99 = median(active_p99s);
        let p99_ratio = active_p99 / idle_p99;

        profiles_json.push(format!(
            concat!(
                "    \"{profile}\": {{\n",
                "      \"order\": [\"idle\", \"active\", \"active\", \"idle\"],\n",
                "      \"clients\": {lanes},\n",
                "      \"duration_secs\": {duration_secs},\n",
                "      \"cells\": [\n",
                "{cells}\n",
                "      ],\n",
                "      \"comparison\": {{\n",
                "        \"idle_median_throughput_ops_s\": {idle_tp:.6},\n",
                "        \"active_median_throughput_ops_s\": {active_tp:.6},\n",
                "        \"throughput_ratio\": {tp_ratio:.6},\n",
                "        \"idle_median_p99_us\": {idle_p99:.6},\n",
                "        \"active_median_p99_us\": {active_p99:.6},\n",
                "        \"p99_ratio\": {p99_ratio:.6}\n",
                "      }},\n",
                "      \"bound\": {{\n",
                "        \"minimum_throughput_ratio\": 0.80,\n",
                "        \"maximum_p99_ratio\": 1.50\n",
                "      }}\n",
                "    }}"
            ),
            profile = profile_name,
            lanes = lanes,
            duration_secs = duration_secs,
            cells = cells_json.join(",\n"),
            idle_tp = idle_tp,
            active_tp = active_tp,
            tp_ratio = tp_ratio,
            idle_p99 = idle_p99,
            active_p99 = active_p99,
            p99_ratio = p99_ratio,
        ));
    }

    let logical_cpus = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    let cpu_model = read_cpu_model_specs_only();
    let _ = AuthoritativeNamespaceV3::ProjectionSourceObjects;
    let json = format!(
        concat!(
            "{{\n",
            "  \"schema\": \"riffdb.wp-991-source-publication-interference/v1\",\n",
            "  \"method\": {{\n",
            "    \"design\": \"counterbalanced_abba_idle_vs_active_publication\",\n",
            "    \"clients\": {lanes},\n",
            "    \"duration_secs\": {duration_secs},\n",
            "    \"warmup_secs\": 1,\n",
            "    \"pacing_duty_cycle_percent\": 5\n",
            "  }},\n",
            "  \"host\": {{\n",
            "    \"logical_cpus\": {logical_cpus},\n",
            "    \"cpu_model\": \"{cpu_model}\",\n",
            "    \"os\": \"{os}\",\n",
            "    \"arch\": \"{arch}\"\n",
            "  }},\n",
            "  \"profiles\": {{\n",
            "{profiles}\n",
            "  }}\n",
            "}}\n"
        ),
        lanes = lanes,
        duration_secs = duration_secs,
        logical_cpus = logical_cpus,
        cpu_model = cpu_model,
        os = std::env::consts::OS,
        arch = std::env::consts::ARCH,
        profiles = profiles_json.join(",\n"),
    );
    if let Some(parent) = Path::new(&output_path).parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&output_path, json).unwrap();
}

fn max_published_source_applied_through(database: &Path) -> u64 {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    use riffdb_storage_api::{
        AuthoritativeNamespaceV3, ProjectionSourceLifecycleV1,
        proto_codec::decode_projection_source_object_admitted_v1,
    };
    use riffdb_types::ProjectionSourceWorkingBudgetV1;

    let db = redb::Database::open(database).unwrap();
    let read = db.begin_read().unwrap();
    let def: redb::TableDefinition<'_, &[u8], &[u8]> =
        redb::TableDefinition::new(AuthoritativeNamespaceV3::ProjectionSourceObjects.table());
    let table = match read.open_table(def) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return 0,
        Err(other) => panic!("failed reading projection source objects table: {other:?}"),
    };
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let mut max_applied = 0_u64;
    for entry in table.iter().unwrap() {
        let (_, value) = entry.unwrap();
        let (object, _) = decode_projection_source_object_admitted_v1(value.value(), &budget)
            .unwrap()
            .into_parts();
        if object.lifecycle() == ProjectionSourceLifecycleV1::Published {
            max_applied = max_applied.max(object.descriptor().applied_through().get());
        }
    }
    max_applied
}

fn max_published_source_root_ordinal(database: &Path) -> u64 {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    use riffdb_storage_api::AuthoritativeNamespaceV3;

    let db = redb::Database::open(database).unwrap();
    let read = db.begin_read().unwrap();
    let def: redb::TableDefinition<'_, &[u8], &[u8]> =
        redb::TableDefinition::new(AuthoritativeNamespaceV3::ProjectionSourceRoots.table());
    let table = match read.open_table(def) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return 0,
        Err(other) => panic!("failed reading projection source roots table: {other:?}"),
    };
    let mut max_ordinal = 0_u64;
    for entry in table.iter().unwrap() {
        let (key, _) = entry.unwrap();
        let bytes = key.value();
        assert!(
            bytes.len() >= 16,
            "source root key shorter than 16-byte locator suffix"
        );
        let ordinal = u64::from_be_bytes(bytes[bytes.len() - 8..].try_into().unwrap());
        max_ordinal = max_ordinal.max(ordinal);
    }
    max_ordinal
}

fn count_published_source_objects_after(
    database: &Path,
    after_exclusive: u64,
    through_inclusive: u64,
) -> u64 {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    use riffdb_storage_api::AuthoritativeNamespaceV3;

    let db = redb::Database::open(database).unwrap();
    let read = db.begin_read().unwrap();
    let def: redb::TableDefinition<'_, &[u8], &[u8]> =
        redb::TableDefinition::new(AuthoritativeNamespaceV3::ProjectionSourceObjects.table());
    let table = match read.open_table(def) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return 0,
        Err(other) => panic!("failed reading projection source objects table: {other:?}"),
    };
    let mut count = 0_u64;
    for entry in table.iter().unwrap() {
        let (key, _) = entry.unwrap();
        let bytes = key.value();
        if bytes.len() >= 8 {
            let ordinal = u64::from_be_bytes(bytes[bytes.len() - 8..].try_into().unwrap());
            if ordinal > after_exclusive && ordinal <= through_inclusive {
                count += 1;
            }
        }
    }
    count
}

fn read_cpu_model_specs_only() -> String {
    #[cfg(target_os = "linux")]
    if let Ok(text) = fs::read_to_string("/proc/cpuinfo") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("model name")
                && let Some((_, val)) = rest.split_once(':')
            {
                return val.trim().replace('"', "");
            }
        }
    }
    "unknown".to_owned()
}
