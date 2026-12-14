//! Offline contract migration apply under quorum acknowledgement (`ADR-0380`
//! decision 20, `CQA-017`).
//!
//! After an offline apply publishes the successor under quorum acknowledgement,
//! the primary must admit no application request under the successor (live or
//! after a restart) until `min(K, |S|)` members of every counting set `S` hold
//! the cutover under the primary's epoch, while `StreamChangelog`,
//! `GetContractMigrationOperation`, and control operations stay available so
//! followers can fetch, apply, and acknowledge the offline cutover.
// req: CQA-017, MIG-022, MIG-023, REP-006

use super::*;

/// Enough rows (> `MAX_MIGRATION_BATCH_MUTATIONS = 64`) that an offline apply
/// emits multiple `ContractMigrationBatch` receipts before
/// `ContractMigrationCutover`, exercising multi-batch follower replay too.
const OFFLINE_ROWS: u64 = 70;
const OFFLINE_QUORUM_TIMEOUT_MS: u64 = 1_500;

fn append_quorum_config(path: &Path, required_followers: u32) {
    let mut document = fs::read_to_string(path).expect("read primary config");
    document.push_str(&format!(
        "\n[server.replication]\ncommit_acknowledgement = \"quorum\"\nquorum_ack_followers = {required_followers}\nquorum_ack_timeout_ms = {OFFLINE_QUORUM_TIMEOUT_MS}\n"
    ));
    fs::write(path, document).expect("write quorum config");
}

async fn assert_application_requests_refused(
    client: &mut RiffDbClient,
    app_meta: &CallMetadata,
    admin_meta: &CallMetadata,
) {
    let active = client
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: next_request_id(),
            },
            app_meta,
        )
        .await;
    assert!(
        active.is_err(),
        "GetActiveContract must be refused before offline cutover is quorum-held, got {active:?}"
    );

    let version = client
        .get_contract_version(
            v1::GetContractVersionRequest {
                request_id: next_request_id(),
                contract_lineage: GATE_A_LINEAGE.to_owned(),
                contract_version: 2,
            },
            admin_meta,
        )
        .await;
    assert!(
        version.is_err(),
        "GetContractVersion(2) must be refused before offline cutover is quorum-held, got {version:?}"
    );

    let tools = client
        .discover_command_tools(
            v1::DiscoverCommandToolsRequest {
                request_id: next_request_id(),
                ..Default::default()
            },
            app_meta,
        )
        .await;
    assert!(
        tools.is_err(),
        "DiscoverCommandTools must be refused before offline cutover is quorum-held, got {tools:?}"
    );

    let entity = client
        .get_entity(
            v1::GetEntityRequest {
                request_id: next_request_id(),
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                entity_type_id: 1,
                entity_key: u64_entity_key_bytes(1, 1),
                fields: Some(v1::FieldSelection {
                    field_ids: vec![2, 3],
                }),
            },
            app_meta,
        )
        .await;
    assert!(
        entity.is_err(),
        "GetEntity must be refused before offline cutover is quorum-held, got {entity:?}"
    );

    let write = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveRow".into(),
                expected_contract_version: Some(2),
                input: Some(record_val(vec![
                    ("idempotency_key", str_val("offline-hold-must-refuse-write")),
                    ("id", u64_val(999)),
                    ("value", i64_val(42)),
                ])),
            },
            app_meta,
        )
        .await;
    assert!(
        write.is_err(),
        "ExecuteCommand must be refused before offline cutover is quorum-held, got {write:?}"
    );
}

async fn wait_for_migration_phase(
    fixture: &ClusterFixture,
    app_meta: &CallMetadata,
    operation_id: ContractMigrationOperationId,
    accept: impl Fn(i32) -> bool,
) -> (RiffDbClient, i32) {
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        if let Ok(mut client) = fixture.try_client("primary").await
            && let Ok(response) = client
                .get_contract_migration_operation(
                    v1::GetContractMigrationOperationRequest {
                        request_id: next_request_id(),
                        operation_id: operation_id.as_bytes().to_vec(),
                    },
                    app_meta,
                )
                .await
            && let Some(v1::get_contract_migration_operation_response::Result::Found(op)) =
                response.result
            && accept(op.phase)
        {
            return (client, op.phase);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "offline migration never reached expected phase"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// req: CQA-017, MIG-022, MIG-023, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_apply_serves_the_successor_only_after_the_quorum_holds_it() {
    let fixture = ClusterFixture::new("cqa-017-offline-quorum");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
        migration,
    )
    .expect("plan");

    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
    let app_meta = create_union_capability(
        &mut client,
        &admin_meta,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        91,
    )
    .await;
    for id in 1..=OFFLINE_ROWS {
        exec_save_row(&mut client, &app_meta, Some(1), id, (id * 3) as i64).await;
    }

    let token = fixture
        .create_replication_capability(&mut client, &admin_meta)
        .await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: [1; 16].to_vec(),
    };
    let Some(v1::register_follower_response::Result::Receipt(_)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(target),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &admin_meta,
        )
        .await
        .expect("register follower")
        .result
    else {
        panic!("expected follower registration receipt");
    };

    // Bootstrap a real follower and prove it is streaming live v1 writes.
    fixture.configure_follower(lineage, &token);
    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        if read_row_i64_fields(&mut follower_client, &app_meta, OFFLINE_ROWS, &[2]).await
            == Some(vec![(OFFLINE_ROWS * 3) as i64])
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "follower never caught up to v1"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    drop(follower_client);
    fixture.stop(&mut follower);
    drop(client);
    fixture.stop(&mut primary);

    // Restart primary under quorum acknowledgement (K = 1) with follower still
    // stopped so the offline apply publishes before any follower holds C.
    append_quorum_config(&fixture.config("primary"), 1);
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    let op_id = operation_id(92);
    // Start offline apply; under quorum with follower stopped the start RPC's
    // audit quorum wait may return OutcomeUnknown after writing the durable
    // Accepted receipt and triggering the offline driver — either Ok or
    // OutcomeUnknown proceeds with offline publication.
    let _start = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: op_id.as_bytes().to_vec(),
                candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
                migration_bundle: plan.canonical_migration_bundle().to_vec(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: true,
            },
            &app_meta,
        )
        .await;
    drop(client);

    // Wait for the primary to finish offline publication and reopen gRPC:
    // either GetContractMigrationOperation reports ValidatingPublished/Succeeded
    // OR (in unpatched code) GetActiveContract already answers under v2.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    let mut client = loop {
        if let Ok(mut candidate) = fixture.try_client("primary").await {
            if let Ok(response) = candidate
                .get_contract_migration_operation(
                    v1::GetContractMigrationOperationRequest {
                        request_id: next_request_id(),
                        operation_id: op_id.as_bytes().to_vec(),
                    },
                    &app_meta,
                )
                .await
                && let Some(v1::get_contract_migration_operation_response::Result::Found(op)) =
                    response.result
                && (op.phase == v1::ContractMigrationPhase::ValidatingPublished as i32
                    || op.phase == v1::ContractMigrationPhase::Succeeded as i32)
            {
                assert_eq!(
                    op.phase,
                    v1::ContractMigrationPhase::ValidatingPublished as i32,
                    "offline apply must remain ValidatingPublished (not Succeeded) until required followers hold the cutover"
                );
                break candidate;
            }
            if let Ok(active) = candidate
                .get_active_contract(
                    v1::GetActiveContractRequest {
                        request_id: next_request_id(),
                    },
                    &app_meta,
                )
                .await
            {
                panic!(
                    "CQA-017 violation: primary admitted GetActiveContract under successor before required follower held the offline cutover: {active:?}"
                );
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "offline migration never reached ValidatingPublished"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    // CQA-017: no application request may be admitted under the successor
    // before the required follower holds the cutover.
    assert_application_requests_refused(&mut client, &app_meta, &admin_meta).await;

    // Crash/restart resilience: restarting the primary while the follower is
    // still stopped must keep the activation hold armed.
    drop(client);
    fixture.stop(&mut primary);
    let mut primary = fixture.start("primary", None);
    let (mut client, phase_after_restart) =
        wait_for_migration_phase(&fixture, &app_meta, op_id, |phase| {
            phase == v1::ContractMigrationPhase::ValidatingPublished as i32
                || phase == v1::ContractMigrationPhase::Succeeded as i32
        })
        .await;
    assert_eq!(
        phase_after_restart,
        v1::ContractMigrationPhase::ValidatingPublished as i32,
        "restarted primary must retain ValidatingPublished hold until required followers hold the cutover"
    );
    assert_application_requests_refused(&mut client, &app_meta, &admin_meta).await;

    // Now start the real follower daemon: it streams and applies the offline
    // ContractMigrationBatch + ContractMigrationCutover V3 frames, acknowledges
    // the cutover to the primary, and unblocks activation.
    let mut follower = fixture.start("follower", Some("follower"));
    let (mut client, final_phase) = wait_for_migration_phase(&fixture, &app_meta, op_id, |phase| {
        phase == v1::ContractMigrationPhase::Succeeded as i32
    })
    .await;
    assert_eq!(final_phase, v1::ContractMigrationPhase::Succeeded as i32);

    // Primary now serves the successor (v2) with migrated rows and accepts new
    // v2 writes.
    assert_eq!(active_contract_version(&mut client, &app_meta).await, 2);

    assert_eq!(
        read_row_i64_fields(&mut client, &app_meta, OFFLINE_ROWS, &[2, 3]).await,
        Some(vec![(OFFLINE_ROWS * 3) as i64, (OFFLINE_ROWS * 6) as i64,]),
        "primary must serve transformed v2 entity fields"
    );

    // Write a new v2 row after activation (quorum-acknowledged by the follower).
    let post_id = OFFLINE_ROWS + 1;
    exec_save_row(&mut client, &app_meta, Some(2), post_id, 555).await;

    // Verify the real follower daemon also serves v2 with both migrated rows
    // and the new post-cutover v2 write.
    let mut follower_client = fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        if read_row_i64_fields(&mut follower_client, &app_meta, post_id, &[2, 3]).await
            == Some(vec![555, 1110])
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "follower never served post-cutover v2 row"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        active_contract_version(&mut follower_client, &app_meta).await,
        2
    );
    assert_eq!(
        read_row_i64_fields(&mut follower_client, &app_meta, 1, &[2, 3]).await,
        Some(vec![3, 6]),
        "follower must hold migrated v2 row 1"
    );

    drop(follower_client);
    drop(client);
    fixture.stop(&mut follower);
    fixture.stop(&mut primary);
}

struct ExtraFollower {
    role: String,
    reserved: ReservedPort,
}

impl ExtraFollower {
    fn configure(
        fixture: &ClusterFixture,
        role: &str,
        lineage: ChangelogLineageV3,
        hold_hex: &str,
    ) -> Self {
        let reservation_root = fixture
            .root
            .path()
            .parent()
            .expect("scratch parent")
            .join(DAEMON_PORT_RESERVATIONS);
        let (listener, reserved) =
            reserve_non_ephemeral_listener(&reservation_root, Some(fixture.follower.port));
        let port = reserved.port;
        drop(listener);
        let root = fixture.root.path();
        fs::create_dir_all(root.join(role)).expect("extra follower data dir");
        fs::create_dir_all(fixture.backups(role)).expect("extra follower backups dir");
        fs::create_dir_all(fixture.projections(role)).expect("extra follower projections dir");
        let endpoint = format!("https://127.0.0.1:{port}");
        let config = format!(
            r#"[server]
database = {database:?}
environment = {ENVIRONMENT:?}
audience = {AUDIENCE:?}
capability_keys = {capability:?}
idempotency_keys = {idempotency:?}
[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = {endpoint:?}
certificate_chain = {certificate:?}
private_key = {key:?}
[maintenance]
backup_root = {backups:?}
projections_root = {projections:?}

[server.replication_source]
endpoint = {primary_endpoint:?}
trust_root = {trust:?}
server_name = "127.0.0.1"
credential_file = {credential:?}
database = "default"
database_id = "{database_id}"
history_incarnation = {incarnation}
leadership_epoch = {epoch}
hold_id = "{hold_hex}"
"#,
            database = fixture.database(role),
            capability = root.join("capability.keys"),
            idempotency = root.join("idempotency.keys"),
            certificate = root.join("tls.crt"),
            key = root.join("tls.key"),
            backups = fixture.backups(role),
            projections = fixture.projections(role),
            primary_endpoint = fixture.endpoint("primary"),
            trust = root.join("ca.crt"),
            credential = root.join("replication.token"),
            database_id = lineage.database_id(),
            incarnation = lineage.history_incarnation(),
            epoch = lineage.leadership_epoch().get(),
        );
        fs::write(fixture.config(role), config).expect("write extra follower config");
        Self {
            role: role.to_owned(),
            reserved,
        }
    }

    fn endpoint(&self) -> String {
        format!("https://127.0.0.1:{}", self.reserved.port)
    }

    async fn client(&self, fixture: &ClusterFixture) -> RiffDbClient {
        let tls = TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&self.endpoint()).expect("endpoint"),
            ProtectedFilePath::new(fixture.root.path().join("ca.crt")).expect("ca"),
            TlsServerIdentity::parse("127.0.0.1").expect("identity"),
            Duration::from_secs(5),
            RPC_TIMEOUT,
            NonZeroU32::MIN,
            NonZeroU32::MIN,
        )
        .expect("tls config");
        RiffDbClient::connect_verified_tls(&tls)
            .await
            .expect("connect extra follower")
    }
}

async fn register_follower(
    client: &mut RiffDbClient,
    admin_meta: &CallMetadata,
    lineage: ChangelogLineageV3,
    hold_id: [u8; 16],
) {
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: hold_id.to_vec(),
    };
    let Some(v1::register_follower_response::Result::Receipt(_)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(target),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            admin_meta,
        )
        .await
        .expect("register follower")
        .result
    else {
        panic!("expected follower registration receipt");
    };
}

// req: CQA-017, REP-006
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_apply_under_k2_waits_for_both_required_followers_before_serving() {
    let fixture = ClusterFixture::new("cqa-017-offline-k2");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
        migration,
    )
    .expect("plan");

    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
    let app_meta = create_union_capability(
        &mut client,
        &admin_meta,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        93,
    )
    .await;
    for id in 1..=10_u64 {
        exec_save_row(&mut client, &app_meta, Some(1), id, (id * 5) as i64).await;
    }

    let token = fixture
        .create_replication_capability(&mut client, &admin_meta)
        .await;
    register_follower(&mut client, &admin_meta, lineage, [1; 16]).await;
    register_follower(&mut client, &admin_meta, lineage, [2; 16]).await;

    fixture.configure_follower(lineage, &token);
    let follower_b_cfg = ExtraFollower::configure(
        &fixture,
        "follower-b",
        lineage,
        "02020202020202020202020202020202",
    );

    let mut follower_a = fixture.start("follower", Some("follower"));
    let mut follower_b = fixture.start(&follower_b_cfg.role, Some("follower"));
    let mut fa_client = fixture.client("follower").await;
    let mut fb_client = follower_b_cfg.client(&fixture).await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let a_ready =
            read_row_i64_fields(&mut fa_client, &app_meta, 10, &[2]).await == Some(vec![50]);
        let b_ready =
            read_row_i64_fields(&mut fb_client, &app_meta, 10, &[2]).await == Some(vec![50]);
        if a_ready && b_ready {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "both followers never caught up to v1"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    drop(fa_client);
    drop(fb_client);
    fixture.stop(&mut follower_a);
    fixture.stop(&mut follower_b);
    drop(client);
    fixture.stop(&mut primary);

    // Restart primary under K = 2 with both followers stopped.
    append_quorum_config(&fixture.config("primary"), 2);
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    let op_id = operation_id(94);
    let _start = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: op_id.as_bytes().to_vec(),
                candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
                migration_bundle: plan.canonical_migration_bundle().to_vec(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: true,
            },
            &app_meta,
        )
        .await;
    drop(client);

    let (mut client, phase) = wait_for_migration_phase(&fixture, &app_meta, op_id, |phase| {
        phase == v1::ContractMigrationPhase::ValidatingPublished as i32
            || phase == v1::ContractMigrationPhase::Succeeded as i32
    })
    .await;
    assert_eq!(
        phase,
        v1::ContractMigrationPhase::ValidatingPublished as i32,
        "K=2 primary must hold offline apply in ValidatingPublished while 0/2 followers hold it"
    );
    assert_application_requests_refused(&mut client, &app_meta, &admin_meta).await;

    // Start only follower A: once follower A serves v2 (having applied and
    // acknowledged the offline cutover), primary MUST STILL withhold admission
    // because only 1 < min(2, 2) followers hold the cutover.
    let mut follower_a = fixture.start("follower", Some("follower"));
    let mut fa_client = fixture.client("follower").await;
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        if active_contract_version(&mut fa_client, &app_meta).await == 2
            && read_row_i64_fields(&mut fa_client, &app_meta, 10, &[2, 3]).await
                == Some(vec![50, 100])
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "follower A never applied offline v2 cutover"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // Give the primary a full quiet acknowledgement cycle to process follower A's ack.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let status = client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: op_id.as_bytes().to_vec(),
            },
            &app_meta,
        )
        .await
        .expect("migration status while 1/2 followers hold cutover");
    let Some(v1::get_contract_migration_operation_response::Result::Found(op)) = status.result
    else {
        panic!("expected migration operation status");
    };
    assert_eq!(
        op.phase,
        v1::ContractMigrationPhase::ValidatingPublished as i32,
        "K=2 primary must remain ValidatingPublished when only 1/2 followers hold cutover"
    );
    assert_application_requests_refused(&mut client, &app_meta, &admin_meta).await;

    // Start follower B: once 2/2 hold the cutover, primary activates immediately.
    let mut follower_b = fixture.start(&follower_b_cfg.role, Some("follower"));
    let (mut client, final_phase) = wait_for_migration_phase(&fixture, &app_meta, op_id, |phase| {
        phase == v1::ContractMigrationPhase::Succeeded as i32
    })
    .await;
    assert_eq!(final_phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(active_contract_version(&mut client, &app_meta).await, 2);
    assert_eq!(
        read_row_i64_fields(&mut client, &app_meta, 10, &[2, 3]).await,
        Some(vec![50, 100])
    );

    drop(fa_client);
    drop(client);
    fixture.stop(&mut follower_b);
    fixture.stop(&mut follower_a);
    fixture.stop(&mut primary);
}

// req: CQA-017, MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_apply_under_local_acknowledgement_activates_without_followers() {
    let fixture = ClusterFixture::new("cqa-017-offline-local");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("v2"),
        migration,
    )
    .expect("plan");

    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
    let app_meta = create_union_capability(
        &mut client,
        &admin_meta,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        95,
    )
    .await;
    exec_save_row(&mut client, &app_meta, Some(1), 1, 7).await;
    // Register a follower that stays stopped; under local acknowledgement
    // Held(C) is immediate (`ADR-0380` decision 13).
    register_follower(&mut client, &admin_meta, lineage, [1; 16]).await;

    let op_id = operation_id(96);
    client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: op_id.as_bytes().to_vec(),
                candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
                migration_bundle: plan.canonical_migration_bundle().to_vec(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: true,
            },
            &app_meta,
        )
        .await
        .expect("start offline apply under local ack");
    drop(client);

    let (mut client, final_phase) = wait_for_migration_phase(&fixture, &app_meta, op_id, |phase| {
        phase == v1::ContractMigrationPhase::Succeeded as i32
    })
    .await;
    assert_eq!(final_phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(active_contract_version(&mut client, &app_meta).await, 2);
    assert_eq!(
        read_row_i64_fields(&mut client, &app_meta, 1, &[2, 3]).await,
        Some(vec![7, 14])
    );

    drop(client);
    fixture.stop(&mut primary);
}
