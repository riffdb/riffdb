//! Public-boundary proofs for ADR-0392 / WP-993 (Decisions 10–13, 15):
//! - `follower_rolls_over_before_applying_a_closure_breaking_prune` (`follower-prune-apply-rolls-over`)
//! - `a_fresh_follower_bootstraps_from_a_pruned_primary` (`bootstrap-from-a-pruned-source`)
//! - `a_stalled_follower_projection_never_delays_acknowledgement_outside_the_generation_swap`
//!   (`acknowledgement-independent-of-projections`)

use super::*;

fn spawn_follower_with_env(
    fixture: &Fixture,
    profile: Profile,
    extra_env: &[(&str, &str)],
) -> ChildProcessController {
    let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
        .unwrap()
        .clear_environment()
        .stderr_log(fixture.stderr_log("follower"))
        .arg("--config")
        .unwrap()
        .arg(fixture.config("follower"))
        .unwrap()
        .arg("--mode")
        .unwrap()
        .arg("follower")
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

fn start_follower_with_env(
    fixture: &Fixture,
    profile: Profile,
    extra_env: &[(&str, &str)],
) -> ChildProcessController {
    let process = spawn_follower_with_env(fixture, profile, extra_env);
    let readiness = process.wait_for_readiness("riffdbd-", TIMEOUT).unwrap();
    assert!(readiness.starts_with("riffdbd-ready-v1\t"), "{readiness}");
    process
}

async fn wait_for_follower_applied(reader: &mut RiffDbClient, admin: &CallMetadata, sequence: u64) {
    let started = Instant::now();
    loop {
        if let Ok(stats) = reader
            .stats(
                v1::StatsRequest {
                    request_id: request_id(),
                },
                admin,
            )
            .await
            && stats
                .last_commit_sequence
                .is_some_and(|applied| applied >= sequence)
        {
            return;
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "follower did not apply through sequence {sequence}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_follower_acknowledged(
    reader: &mut RiffDbClient,
    admin: &CallMetadata,
    sequence: u64,
) {
    let started = Instant::now();
    loop {
        if let Ok(stats) = reader
            .stats(
                v1::StatsRequest {
                    request_id: request_id(),
                },
                admin,
            )
            .await
        {
            let acked = stats
                .replication
                .and_then(|r| r.acknowledged_frontier)
                .and_then(|f| f.application)
                .and_then(|p| match p.position {
                    Some(v1::frontier_position::Position::AppliedThrough(seq)) => Some(seq),
                    _ => None,
                })
                .or(stats.last_commit_sequence)
                .unwrap_or(0);
            if acked >= sequence {
                return;
            }
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "follower did not acknowledge through sequence {sequence}"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn assert_zero_authoritative_projection_rows(db_path: &Path) {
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
            "ADR-0392 D10: follower authoritative .redb table `{table_name}` must hold zero rows"
        );
    }
}

fn assert_sidecar_has_binding(db_path: &Path) {
    use redb::{ReadableDatabase as _, ReadableTable as _};
    let sidecar = sidecar_path(db_path);
    assert!(
        sidecar.exists(),
        "follower `<db>.derived` sidecar must exist at {}",
        sidecar.display()
    );
    let db = redb::Database::open(&sidecar).expect("open follower sidecar");
    let read = db.begin_read().expect("sidecar read tx");
    let meta: redb::TableDefinition<'_, &str, &[u8]> = redb::TableDefinition::new("meta");
    let table = read.open_table(meta).expect("sidecar meta table");
    assert!(
        table.get("sidecar_binding/v1").unwrap().is_some(),
        "follower `<db>.derived` must carry `sidecar_binding/v1`"
    );
}

fn wait_for_exit_code_93(process: &mut ChildProcessController, edge: &str) {
    let exit = process
        .wait_for_exit(TIMEOUT)
        .unwrap_or_else(|err| panic!("follower never reached crash edge `{edge}`: {err:?}"));
    assert_eq!(
        exit.status.code(),
        Some(93),
        "expected follower crash edge `{edge}` exit 93, got {:?}",
        exit.status
    );
}

// req: PRJ-003, PRJ-004, REC-003, REP-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follower_rolls_over_before_applying_a_closure_breaking_prune() {
    // Exercise all three ADR-0392 Decision 11 follower rollover / prune edges:
    // 1. `follower-rollover-seeded` (killed after seeding candidate from replicated source)
    // 2. `follower-rollover-promoted` (killed after promoting seeded candidate, before prune)
    // 3. `follower-prune-applied` (killed immediately after prune commits on follower)
    for edge in [
        "follower-rollover-seeded",
        "follower-rollover-promoted",
        "follower-prune-applied",
    ] {
        let fixture = Fixture::new();
        let mut init = start_daemon(&fixture, "primary", Profile::Hardened);
        stop(&mut init);
        let (lineage, admin, _) = seed_primary(&fixture.database("primary"));

        // Start primary WITHOUT retention or source worker first so follower
        // builds an unseeded generation 1 at `head = 9` in `<follower>.redb.derived`
        // before any source is published (ensuring the subsequent covering source
        // publishes at `applied_through == head` for deterministic D19 rollover).
        let mut primary = start_daemon_with_env(
            &fixture,
            "primary",
            Profile::Hardened,
            &[("RIFFDB_TEST_DISABLE_SOURCE_WORKER", "1")],
        );
        let mut client = fixture.client("primary").await;
        let repl_token = support::create_replication_capability(&mut client, &admin).await;
        fixture.configure_follower(lineage, &repl_token);
        deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
        let writer = create_budget_writer(&mut client, &admin).await;

        let mut follower = start_follower_with_env(
            &fixture,
            Profile::Hardened,
            &[("RIFFDB_FOLLOWER_PRUNE_EDGE", edge)],
        );
        let mut reader = fixture.client("follower").await;

        let _ = create_budget(&mut client, &writer, "ro-b1", 2027).await;
        let mut head = 0_u64;
        for i in 1..=8_u128 {
            head = allocate_budget(&mut client, &writer, &format!("ro-a-{i}"), 2027, i, 25).await;
        }
        let primary_rows_before = query_projection_ready(&mut client, &writer, 1, head).await;
        wait_for_follower_applied(&mut reader, &admin, head).await;
        let follower_rows_before = query_projection_ready(&mut reader, &writer, 1, head).await;
        assert_eq!(follower_rows_before, primary_rows_before);
        drop(reader);

        // Enable retention on primary and restart primary: source_worker publishes
        // a covering authoritative source, streams it to the follower, then prunes
        // commit 1+. When the closure-breaking prune frame reaches the follower,
        // D19 rollover runs before the prune commits and hits `edge` (exit 93).
        drop(client);
        stop(&mut primary);
        configure_retention(&fixture, "primary", 4, 256);
        let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
        let mut client = fixture.client("primary").await;
        let wm =
            wait_for_watermark_above(&fixture.database("primary"), 1, &mut client, &writer).await;
        assert!(wm >= 1);

        wait_for_exit_code_93(&mut follower, edge);

        // Restart follower cleanly (without crash edge): it must recover from the
        // exact crash point, apply the replicated prune, serve Ready rows matching
        // primary, and keep zero projection rows in authoritative `.redb`.
        let mut follower = start_follower_with_env(&fixture, Profile::Hardened, &[]);
        let mut reader = fixture.client("follower").await;
        let post_head = allocate_budget(&mut client, &writer, "ro-post", 2027, 99, 50).await;
        let expected_rows = query_projection_ready(&mut client, &writer, 1, post_head).await;
        wait_for_follower_applied(&mut reader, &admin, post_head).await;
        let follower_rows = query_projection_ready(&mut reader, &writer, 1, post_head).await;
        assert_eq!(
            follower_rows, expected_rows,
            "follower rows after crash edge `{edge}` must match primary exactly"
        );

        drop(reader);
        drop(client);
        stop(&mut follower);
        stop(&mut primary);

        let follower_wm = RedbOfflineRetention::bind(fixture.database("follower"))
            .status()
            .unwrap()
            .watermark_sequence;
        assert!(
            follower_wm >= 1,
            "follower must have durably applied the replicated prune after `{edge}`"
        );
        assert_zero_authoritative_projection_rows(&fixture.database("follower"));
        assert_sidecar_has_binding(&fixture.database("follower"));
    }
}

// req: PRJ-003, PRJ-004, REC-003, REP-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fresh_follower_bootstraps_from_a_pruned_primary() {
    // Part A: Prune primary first, then attach a brand-new fresh follower and
    // verify V3 bootstrap carries authoritative sources, seeds `<follower>.redb.derived`,
    // and converges on exact Ready projection rows.
    let fixture = Fixture::new();
    let mut init = start_daemon(&fixture, "primary", Profile::Hardened);
    stop(&mut init);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    configure_retention(&fixture, "primary", 4, 256);

    let mut primary = start_daemon(&fixture, "primary", Profile::Hardened);
    let mut client = fixture.client("primary").await;
    let repl_token = support::create_replication_capability(&mut client, &admin).await;
    fixture.configure_follower(lineage, &repl_token);
    deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
    let writer = create_budget_writer(&mut client, &admin).await;

    let _ = create_budget(&mut client, &writer, "bp-b1", 2027).await;
    let _ = create_budget(&mut client, &writer, "bp-b2", 2028).await;
    let mut head = 0_u64;
    for i in 1..=10_u128 {
        let year = if i % 2 == 0 { 2027 } else { 2028 };
        head = allocate_budget(&mut client, &writer, &format!("bp-a-{i}"), year, i, 40).await;
    }
    let primary_rows = query_projection_ready(&mut client, &writer, 1, head).await;
    assert_eq!(primary_rows.len(), 2);
    let wm = wait_for_watermark_above(&fixture.database("primary"), 4, &mut client, &writer).await;
    assert!(wm >= 4);

    // Attach a brand-new fresh follower AFTER primary has pruned commits 1..=wm.
    let mut follower = start_follower_with_env(&fixture, Profile::Hardened, &[]);
    let mut reader = fixture.client("follower").await;
    wait_for_follower_applied(&mut reader, &admin, head).await;
    let follower_rows = query_projection_ready(&mut reader, &writer, 1, head).await;
    assert_eq!(
        follower_rows, primary_rows,
        "fresh follower bootstrapped from pruned primary must converge on exact projection rows"
    );

    // Commit more writes after bootstrap and verify live catch-up on follower.
    let after_boot = allocate_budget(&mut client, &writer, "bp-live-1", 2027, 99, 60).await;
    let primary_live = query_projection_ready(&mut client, &writer, 1, after_boot).await;
    wait_for_follower_applied(&mut reader, &admin, after_boot).await;
    let follower_live = query_projection_ready(&mut reader, &writer, 1, after_boot).await;
    assert_eq!(follower_live, primary_live);

    drop(reader);
    stop(&mut follower);
    assert_zero_authoritative_projection_rows(&fixture.database("follower"));
    assert_sidecar_has_binding(&fixture.database("follower"));

    // Part B (ADR-0392 Decision 15 / D22): Deploying a new unsourced projection
    // identity after an event-bearing prune MUST be refused BEFORE any catalog
    // mutation, while a contract update whose projection plan hash is unchanged
    // succeeds and reuses the existing covering authoritative source.
    let v2_new_projection = format!(
        "{}\n\
         projection BudgetNoteCount {{\n\
           source event BudgetAllocated\n\
           key (budget_id)\n\
           measure total_events = count()\n\
           frontier transactionally_ordered\n\
         }}\n\
         }}",
        BUDGET_CONTRACT
            .replace("version 1", "version 2")
            .trim_end()
            .strip_suffix('}')
            .expect("budget contract ends with closing brace")
    );
    let refused = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: v2_new_projection,
                expected_active_version: Some(1),
                ..Default::default()
            },
            &admin,
        )
        .await;
    match refused {
        Err(error) => {
            assert_eq!(
                error.public_error().map(|e| e.kind()),
                Some(PublicErrorKind::HistoryPruned),
                "D22 must refuse adding a new unsourced projection after prune with HistoryPruned, got {error:?}"
            );
        }
        Ok(resp) => {
            assert!(
                !matches!(
                    resp.result,
                    Some(v1::deploy_contract_response::Result::Activated(_))
                ),
                "D22 must never activate a new unsourced projection after prune: {resp:?}"
            );
        }
    }
    // Verify active catalog version remained v1 and Projection 1 still serves Ready.
    let still_ready = query_projection_ready(&mut client, &writer, 1, after_boot).await;
    assert_eq!(still_ready, primary_live);

    // Deploying v2 with the exact same Projection 1 plan hash (no new projection
    // identity) MUST succeed and reuse the existing authoritative source.
    let v2_unchanged_projection = BUDGET_CONTRACT.replace("version 1", "version 2");
    deploy_contract_version(&mut client, &admin, &v2_unchanged_projection, Some(1)).await;
    let after_v2 = allocate_budget(&mut client, &writer, "bp-v2-1", 2028, 100, 30).await;
    let v2_rows = query_projection_ready(&mut client, &writer, 1, after_v2).await;
    assert_eq!(v2_rows.len(), 2);

    // Part C (ADR-0392 Decision 13 / D21): Offline backup & restore of the pruned
    // primary preserves inherited authoritative sources from the prior incarnation,
    // discards any stale sidecar, and rebuilds Ready rows cleanly.
    // (`support::Fixture` already configures `backup_root` for `primary`.)
    let backup_op_id = generate_request_id().unwrap().into_bytes().to_vec();
    let backup_resp = client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: request_id(),
                operation_id: backup_op_id.clone(),
                backup_name: "pruned-source-backup".into(),
            },
            &admin,
        )
        .await
        .unwrap();
    assert!(
        backup_resp.operation.is_some(),
        "create_offline_backup returned no operation: {backup_resp:?}"
    );
    wait_for_offline_maintenance_succeeded(&mut client, &admin, &backup_op_id).await;

    // Commit one extra write AFTER the backup, then restore the backup so the
    // pre-restore sidecar is ahead of the restored backup (proving stale sidecar
    // discard + rebuild from inherited authoritative source across incarnation change).
    let _post_backup = allocate_budget(&mut client, &writer, "bp-post-bak", 2027, 101, 500).await;
    let _ = query_projection_ready(&mut client, &writer, 1, _post_backup).await;

    let restore_op_id = generate_request_id().unwrap().into_bytes().to_vec();
    let restore_resp =
        client
            .restore_offline_backup(
                v1::RestoreOfflineBackupRequest {
                    request_id: request_id(),
                    operation_id: restore_op_id.clone(),
                    backup_name: "pruned-source-backup".into(),
                    replacement_confirmation:
                        v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
                            as i32,
                },
                &admin,
            )
            .await
            .unwrap();
    assert!(
        restore_resp.operation.is_some(),
        "restore_offline_backup returned no operation: {restore_resp:?}"
    );
    wait_for_offline_maintenance_succeeded(&mut client, &admin, &restore_op_id).await;

    // Restored primary must serve the exact pre-backup rows from the inherited
    // authoritative source and accept further writes cleanly.
    let restored_rows = query_projection_ready(&mut client, &writer, 1, after_v2).await;
    assert_eq!(
        restored_rows, v2_rows,
        "restored pruned primary must rebuild exact projection rows from inherited authoritative source"
    );
    let after_restore = allocate_budget(&mut client, &writer, "bp-after-res", 2027, 102, 15).await;
    let after_restore_rows = query_projection_ready(&mut client, &writer, 1, after_restore).await;
    assert_eq!(after_restore_rows.len(), 2);

    drop(client);
    stop(&mut primary);
}

async fn wait_for_offline_maintenance_succeeded(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    operation_id: &[u8],
) {
    let started = Instant::now();
    loop {
        if let Ok(resp) = client
            .get_offline_maintenance_operation(
                v1::GetOfflineMaintenanceOperationRequest {
                    request_id: request_id(),
                    operation_id: operation_id.to_vec(),
                },
                admin,
            )
            .await
            && let Some(v1::get_offline_maintenance_operation_response::Result::Found(found)) =
                resp.result
        {
            if found.phase == v1::OfflineMaintenancePhase::Succeeded as i32 {
                return;
            }
            assert_eq!(found.failure, 0, "offline maintenance failed: {found:?}");
        }
        assert!(
            started.elapsed() < TIMEOUT,
            "timed out waiting for offline maintenance to succeed"
        );
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

// req: PRJ-004, REP-002, REC-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_follower_projection_never_delays_acknowledgement_outside_the_generation_swap() {
    // Prove ADR-0392 Decision 12 under BOTH Hardened and Standard profiles:
    // stalling the follower's background projection replay never delays frame
    // acknowledgement or authoritative durability; releasing the stall lets the
    // follower's projection catch up to Ready with exact rows matching primary.
    for profile in [Profile::Hardened, Profile::Standard] {
        let fixture = Fixture::new();
        let mut init = start_daemon(&fixture, "primary", profile);
        stop(&mut init);
        let (lineage, admin, _) = seed_primary(&fixture.database("primary"));

        let mut primary = start_daemon(&fixture, "primary", profile);
        let mut client = fixture.client("primary").await;
        let repl_token = support::create_replication_capability(&mut client, &admin).await;
        fixture.configure_follower(lineage, &repl_token);
        deploy_contract(&mut client, &admin, BUDGET_CONTRACT).await;
        let writer = create_budget_writer(&mut client, &admin).await;

        let stall_file = fixture
            .database("follower")
            .parent()
            .unwrap()
            .join("stall-follower-projection.flag");
        let stall_str = stall_file.to_string_lossy().into_owned();

        let mut follower = start_follower_with_env(
            &fixture,
            profile,
            &[(
                "RIFFDB_TEST_STALL_FOLLOWER_PROJECTION_REPLAY_FILE",
                stall_str.as_str(),
            )],
        );
        let mut reader = fixture.client("follower").await;

        let _ = create_budget(&mut client, &writer, "st-b1", 2027).await;
        let head0 = allocate_budget(&mut client, &writer, "st-a-0", 2027, 1, 50).await;
        let _ = query_projection_ready(&mut client, &writer, 1, head0).await;
        wait_for_follower_applied(&mut reader, &admin, head0).await;
        let _ = query_projection_ready(&mut reader, &writer, 1, head0).await;

        // Arm the stall marker so follower projection replay pauses.
        fs::write(&stall_file, b"stalled").unwrap();

        // Commit a burst of writes on primary while follower projection replay is stalled.
        let mut head1 = head0;
        for i in 2..=10_u128 {
            head1 = allocate_budget(&mut client, &writer, &format!("st-a-{i}"), 2027, i, 25).await;
        }
        let expected_rows = query_projection_ready(&mut client, &writer, 1, head1).await;

        // Follower MUST acknowledge durable frames through `head1` promptly while
        // the stall marker is still armed.
        wait_for_follower_acknowledged(&mut reader, &admin, head1).await;
        assert!(
            stall_file.exists(),
            "stall marker must still be armed when acknowledgement completes"
        );

        // Confirm follower projection replay actually lagged behind `head1` while stalled.
        let status_resp = reader
            .get_projection_status(
                v1::GetProjectionStatusRequest {
                    request_id: request_id(),
                    contract: active_contract(),
                    projection_id: 1,
                },
                &writer,
            )
            .await
            .unwrap();
        if let Some(v1::get_projection_status_response::Result::Found(found)) = status_resp.result {
            let published_seq = found
                .published
                .and_then(|p| p.frontier)
                .and_then(|f| match f.position {
                    Some(v1::frontier_position::Position::AppliedThrough(seq)) => Some(seq),
                    _ => None,
                })
                .unwrap_or(0);
            assert!(
                published_seq < head1,
                "profile={profile:?}: expected follower projection ({published_seq}) to lag behind acknowledged head ({head1}) while stalled"
            );
        }

        // Release the stall marker -> follower projection worker must catch up
        // to Ready at `head1` with exact rows matching primary.
        fs::remove_file(&stall_file).unwrap();
        let follower_rows = query_projection_ready(&mut reader, &writer, 1, head1).await;
        assert_eq!(
            follower_rows, expected_rows,
            "profile={profile:?}: follower projection must converge after stall release"
        );

        drop(reader);
        drop(client);
        stop(&mut follower);
        stop(&mut primary);
    }
}
