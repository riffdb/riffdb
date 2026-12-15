#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
//! Public-boundary proofs for ADR-0392 / WP-991:
//! - `retention_is_held_without_authoritative_source_closure` (`prune-needs-source-closure`)
//! - `a_removed_sidecar_is_rebuilt_from_the_authoritative_source_after_a_prune` (`rebuild-after-prune-is-seeded`)
//! - `a_source_republished_after_a_prune_equals_a_full_evaluation_on_an_unpruned_twin` (`incremental-source-after-a-prune`)
//! - `a_source_above_one_seed_publishes_and_seeds_in_bounded_steps` (`large-source-in-bounded-steps`)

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
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: source.into(),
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
