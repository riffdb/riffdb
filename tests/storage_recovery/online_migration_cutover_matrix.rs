#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
// req: MIG-015, MIG-022, MIG-023

//! Public-boundary integration matrix for `ADR-0352` (`WP-939`):
//! - Bounded FIFO `CutoverHoldGate` (`<= 4,096` waiters, `<= 3s` ceiling, zero sleeps).
//! - Iterative `Changelog V3` `MigrationDeltaCatchUpApplier` (`<= 64` commits/batch,
//!   `CatchUpLagging` saturation signal, live delta `rekey` collision `FailedClosed`,
//!   and `OnlineMigrationAbortV1` emission on `Changelog V3`).
//! - Real `riffdbd` (`CoordinatorDurability::Group`) Gate A online catch-up and
//!   `<500ms` `CutoverHoldGate` generation swap under continuous `v1` writes with
//!   zero failed foreground requests, `v1` forward-shim continuity (`MIG-015`), and
//!   synchronized parallel cutover on an attached `riffdbd --mode follower` (`MIG-023`).
//! - Real `riffdbd` Gate B/C `rekey` + `retire` online migration installing the
//!   durable retired-predecessor write fence (`v_floor == 2`) while preserving
//!   `GetOutcome` resolution (`MIG-015`).
//! - Real `riffdbd` + Follower live-delta constraint violation aborting cleanly to
//!   `FailedClosed` (`OnlineMigrationAbortV1`) without disrupting `v1` serving.
//! - Daemon restart reconciliation resuming an interrupted `CatchingUp` migration
//!   through `CuttingOver` to `v2` without offline drain.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::TcpListener;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use riffdb_api_grpc::CutoverPermitAttempt;
use riffdb_auth::{CapabilityDigestKeyProvider, SystemEntropy, issue_capability_token};
use riffdb_catalog::{
    CatalogHistoryOutcome, ValidatedContractBundle, ValidatedMigrationPlan, migration_finding_code,
    validate_catalog_history,
};
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient, v1};
use riffdb_commit::{
    MigrationBackfillStepOutcome, MigrationCoordinator, MigrationDeltaCatchUpApplier,
    MigrationDeltaCatchUpTracker, MigrationDeltaStepOutcome,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_contract_compiler::{
    compile_contract_source, compile_contract_successor, compile_migration_source,
};
use riffdb_errors::PublicErrorKind;
use riffdb_server::cutover_hold_gate::CutoverHoldGate;
use riffdb_storage_api::{
    AuditPrincipalV1, BackupBuildMetadataV1, BootstrapDigestCandidatesV1,
    BootstrapServiceAuditStartV1, CUTOVER_HOLD_MAX_DURATION_MS, CUTOVER_HOLD_MAX_WAITERS,
    CapabilityBootstrapAdministrationRepository, CapabilityBootstrapIntentV1,
    CapabilityBootstrapResult, CapabilityGrantV1, CapabilityPermissionKindV1,
    CapabilityPermissionV1, CapabilityPermissionsV1, CapabilityRequestedRecordV1,
    ChangelogLineageV3, ContractMigrationAdmissionV1, ContractMigrationArtifactsV1,
    ContractMigrationReceiptFailureV1, EvidencePageLimit, OnlineContractMigrationReceiptV1,
    OnlineMigrationDeltaStagePort, OnlineMigrationPhaseV1, OnlineMigrationReplicationEventV1,
    PartitionScopeV1, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, StartupValidationInputs, StructuralEvidenceCursor,
    StructuralEvidenceOpen, StructuralEvidencePage, StructuralEvidenceSession,
    StructuralOpenOutcome,
};
use riffdb_storage_redb::{
    RedbCommitProfile, RedbMaintenanceStorage, RedbOnlineMigrationController, RedbOperationalPorts,
    RedbStore, extract_online_migration_sync_events,
};
use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::{
    ActorId, ActorKind, ApprovalId, Audience, CapabilityId, ContractMigrationOperationId,
    DatabaseId, DigestKeyId, EntityKeyBuilder, EntityTypeId, Environment, RequestId,
    ServiceAuditTargetV1, ServiceAuditTargetsV1, ServiceIngressKindV1, TenantScope, Timestamp,
    hash_contract_migration_input,
};

const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const AUDIENCE: &str = "online-cutover-matrix-test";
const ENVIRONMENT: &str = "online-cutover-matrix";
const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(60);

const GATE_A_LINEAGE: &str = "OnlineCutoverEvolution";

const GATE_A_V1: &str = r#"
contract OnlineCutoverEvolution version 1 {
  entity Row {
    key (id: u64)
    field value: i64
    index ByValue(value)
    delete_policy no_inbound
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    return RowSavedOutcome { id: id }
  }

  command UpdateRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    mutate Row(id) as row
      else RowMissing { id: id }

    overwrite row.value = value
    return RowUpdatedOutcome { id: id }
  }

  command DeleteRow {
    input idempotency_key: string<128>
    input id: u64

    idempotency_key idempotency_key
    delete Row(id) as row
      else DeleteRowMissing { id: id }

    return RowDeletedOutcome { id: id }
  }
}
"#;

const GATE_A_V2: &str = r#"
contract OnlineCutoverEvolution version 2 {
  entity Row {
    key (id: u64)
    field value: i64
    field doubled: i64
    invariant bounded_value: value < 1000
    index ByValue(value)
    index ByDoubled(doubled)
    delete_policy no_inbound
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    set row.doubled = value + value
    return RowSavedOutcome { id: id }
  }

  command UpdateRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    mutate Row(id) as row
      else RowMissing { id: id }

    overwrite row.value = value
    overwrite row.doubled = value + value
    return RowUpdatedOutcome { id: id }
  }

  command DeleteRow {
    input idempotency_key: string<128>
    input id: u64

    idempotency_key idempotency_key
    delete Row(id) as row
      else DeleteRowMissing { id: id }

    return RowDeletedOutcome { id: id }
  }
}
"#;

const GATE_A_MIGRATION: &str = r#"
migration OnlineCutoverEvolution from 1 to 2 {
  transform Row {
    set doubled = old.value + old.value
  }
}
"#;

const GATE_BC_LINEAGE: &str = "DestructiveOnlineCutover";

const GATE_BC_V1: &str = r#"
contract DestructiveOnlineCutover version 1 {
  entity Item {
    key (id: u64)
    field next_id: u64
    field label: string<64>
  }

  entity LegacyNote {
    key (note_id: u64)
    field body: string<64>
  }

  aggregate Items {
    root Item
    partition_by id
    conflict_key (id)
  }

  aggregate LegacyNotes {
    root LegacyNote
    partition_by note_id
    conflict_key (note_id)
  }

  command SaveItem {
    input idempotency_key: string<128>
    input id: u64
    input next_id: u64
    input label: string<64>

    idempotency_key idempotency_key
    create Item(id) as item
      else ItemExists { id: id }

    set item.next_id = next_id
    set item.label = label
    return ItemSaved { id: id }
  }

  command SaveLegacyNote {
    input idempotency_key: string<128>
    input note_id: u64
    input body: string<64>

    idempotency_key idempotency_key
    create LegacyNote(note_id) as note
      else NoteExists { note_id: note_id }

    set note.body = body
    return NoteSaved { note_id: note_id }
  }
}
"#;

const GATE_BC_V2: &str = r#"
contract DestructiveOnlineCutover version 2 {
  entity Item {
    key (next_id: u64)
    field id: u64
    field label: string<64>
  }

  aggregate Items {
    root Item
    partition_by next_id
    conflict_key (next_id)
  }

  command SaveItem {
    input idempotency_key: string<128>
    input id: u64
    input next_id: u64
    input label: string<64>

    idempotency_key idempotency_key
    create Item(next_id) as item
      else ItemExists { id: next_id }

    set item.id = id
    set item.label = label
    return ItemSaved { id: next_id }
  }
}
"#;

const GATE_BC_MIGRATION: &str = r#"
migration DestructiveOnlineCutover from 1 to 2 {
  transform Item {
    rekey (old.next_id)
  }
  retire entity LegacyNote
  retire command SaveLegacyNote
  acknowledge repartition Items
  acknowledge conflict Items
}
"#;

#[cfg(feature = "test-fixtures")]
#[path = "online_migration_cutover_promotion.rs"]
mod promotion_mid_backfill;

#[allow(dead_code)]
#[path = "conversion_host_cli.rs"]
mod conversion_host_cli;

#[allow(dead_code)]
#[path = "previous_binaries.rs"]
mod previous_binaries;

// A start refused at the durable format preflight prints the typed
// RDB-FORMAT-0101 refusal even with operational logging on: the start failure
// record RDB-LOG-0004 carries the same refusal text, which names the binary's
// and the store's format identities and the next step, and no path.
// req: DX-003, END-007
#[test]
fn a_format_refusal_reaches_the_operational_log_start_failure_record() {
    let fixture = ClusterFixture::new("format-refusal-logged");
    let mut primary = fixture.start("primary", None);
    fixture.stop(&mut primary);
    // A store written by a later format writer than this binary reads.
    let database = fixture.database("primary");
    let current = riffdb_storage_api::current_durable_format_marker();
    let later = riffdb_storage_api::DurableFormatMarker::new(
        current.storage_epoch(),
        current.physical_layout_version(),
        riffdb_storage_api::DurableFormatReaderVersion::new(current.min_reader_version().get() + 1)
            .expect("nonzero reader"),
        riffdb_storage_api::DurableFormatWriter::new(current.active_writer_version().get() + 1),
    );
    fs::write(
        riffdb_storage_redb::durable_format_marker_path(&database),
        riffdb_storage_api::encode_durable_format_marker(later),
    )
    .expect("write a later writer's marker");

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_riffdbd"))
        .env_clear()
        .stdin(std::process::Stdio::null())
        .arg("--config")
        .arg(fixture.config("primary"))
        .args(["--log-format", "json"])
        .output()
        .expect("run riffdbd");
    assert!(
        !output.status.success(),
        "a later-format store must not start"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    let failure = stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|record| record["event_code"] == "RDB-LOG-0004")
        .unwrap_or_else(|| panic!("no RDB-LOG-0004 start failure record: {stderr}"));
    let refusal = failure["attributes"]["refusal"]
        .as_str()
        .unwrap_or_else(|| panic!("the start failure record omits the typed refusal: {failure}"));
    assert!(refusal.starts_with("RDB-FORMAT-0101: "), "{refusal}");
    let root = fixture.root.path().to_str().expect("utf-8 scratch path");
    assert!(
        !refusal.contains(root),
        "the refusal must name no path: {refusal}"
    );
    assert!(!stderr.contains(root), "the log must name no path");
}

#[cfg(feature = "test-fixtures")]
#[path = "online_migration_cutover_projection.rs"]
mod rebuilt_projection;

static NEXT_REQ_SEQ: AtomicU64 = AtomicU64::new(100);

fn next_request_id() -> Vec<u8> {
    let seq = NEXT_REQ_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut rand = [0x42_u8; 10];
    rand[..8].copy_from_slice(&seq.to_be_bytes());
    RequestId::from_unix_milliseconds_and_random(1_785_000_000_000 + seq, rand)
        .expect("request id")
        .as_bytes()
        .to_vec()
}

fn capability_id(seed: u8) -> CapabilityId {
    CapabilityId::from_unix_milliseconds_and_random(1_785_000_000_000, [seed; 10])
        .expect("capability id")
}

fn operation_id(seed: u8) -> ContractMigrationOperationId {
    ContractMigrationOperationId::from_unix_milliseconds_and_random(1_785_000_000_000, [seed; 10])
        .expect("migration operation id")
}

fn now_ts() -> Timestamp {
    Timestamp::new(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("unix epoch")
            .as_secs() as i64,
        0,
    )
    .expect("timestamp")
}

fn startup_inputs() -> StartupValidationInputs {
    let key = DigestKeyId::new(1).expect("digest key");
    StartupValidationInputs::new(
        now_ts(),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(key)])
            .expect("capability inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(key)])
            .expect("idempotency inventory"),
    )
}

fn build_metadata() -> BackupBuildMetadataV1 {
    BackupBuildMetadataV1::new("0.2.5", "abc1234", "1.88.0", 1, vec![]).expect("build metadata")
}

fn operator_principal() -> AuditPrincipalV1 {
    AuditPrincipalV1::new(
        ActorId::new("online-cutover-operator").expect("actor"),
        ActorKind::Human,
        capability_id(0x99),
        NonZeroU64::MIN,
    )
}

fn u64_entity_key_bytes(entity_type_id: u32, id: u64) -> Vec<u8> {
    let mut builder = EntityKeyBuilder::new(EntityTypeId::new(entity_type_id).expect("etype"));
    builder.push_u64(id).expect("push u64 key");
    builder.finish().expect("entity key").as_bytes().to_vec()
}

fn build_online_receipt(
    db_id: DatabaseId,
    op_id: ContractMigrationOperationId,
    plan: &ValidatedMigrationPlan,
    cand_bytes: &[u8],
    mig_bytes: &[u8],
) -> OnlineContractMigrationReceiptV1 {
    let op_artifacts =
        RedbMaintenanceStorage::contract_migration_operation_artifacts(cand_bytes, mig_bytes)
            .expect("op artifacts");
    let mut input_material = Vec::with_capacity(112);
    input_material.extend_from_slice(db_id.as_bytes());
    input_material.extend_from_slice(plan.parent_bundle_hash().as_bytes());
    input_material.extend_from_slice(plan.candidate_bundle_hash().as_bytes());
    input_material.extend_from_slice(plan.migration_bundle_hash().as_bytes());
    let input_hash = hash_contract_migration_input(&input_material);
    OnlineContractMigrationReceiptV1::accept(
        db_id,
        op_id,
        input_hash,
        ContractMigrationArtifactsV1::new(
            plan.parent_bundle_hash(),
            plan.candidate_bundle_hash(),
            plan.migration_bundle_hash(),
        ),
        op_artifacts,
        ContractMigrationAdmissionV1::new(
            operator_principal(),
            Some(ApprovalId::new("online-cutover-approval").expect("approval")),
            RequestId::from_bytes(next_request_id().try_into().expect("16")).expect("req id"),
            now_ts(),
            ServiceIngressKindV1::Grpc,
        ),
    )
}

// req: MIG-022
#[tokio::test(start_paused = true)]
async fn cutover_hold_gate_enforces_fifo_order_waiter_cap_and_timeout_ceiling() {
    assert_eq!(CUTOVER_HOLD_MAX_WAITERS, 4_096);
    assert_eq!(CUTOVER_HOLD_MAX_DURATION_MS, 3_000);

    let gate = Arc::new(CutoverHoldGate::with_bounds(
        3,
        Duration::from_millis(CUTOVER_HOLD_MAX_DURATION_MS),
    ));

    // 1. Open fast-path permit + non-sleeping `wait_for_in_flight_drain()` wakeup.
    let CutoverPermitAttempt::Immediate(in_flight_guard) = gate.try_acquire() else {
        panic!("open gate must grant Immediate permit");
    };
    assert_eq!(gate.in_flight_count(), 1);

    gate.begin_hold();
    assert!(gate.is_holding());

    let drain_gate = Arc::clone(&gate);
    let (drained_tx, mut drained_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        drain_gate.wait_for_in_flight_drain().await;
        let _ = drained_tx.send(());
    });
    tokio::task::yield_now().await;
    assert!(
        drained_rx.try_recv().is_err(),
        "drain must wait while pre-hold request is still in flight"
    );
    drop(in_flight_guard);
    drained_rx
        .await
        .expect("drain notified immediately on drop");
    assert_eq!(gate.in_flight_count(), 0);

    // 2. Park 3 callers up to `max_waiters = 3` and verify caller #4 is rejected immediately.
    let wake_order = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for idx in 1_u32..=3 {
        let CutoverPermitAttempt::Parked(fut) = gate.try_acquire() else {
            panic!("holding gate must park waiter {idx}");
        };
        let order = Arc::clone(&wake_order);
        handles.push(tokio::spawn(async move {
            let guard = fut.await.expect("released waiter must succeed");
            order.lock().expect("order lock").push(idx);
            guard
        }));
    }
    assert_eq!(gate.parked_waiter_count(), 3);

    match gate.try_acquire() {
        CutoverPermitAttempt::Rejected(err) => {
            assert_eq!(err.kind(), PublicErrorKind::StorageUnavailable);
            assert_eq!(
                err.kind().recovery_action(),
                riffdb_errors::RecoveryAction::Retry
            );
        }
        _ => panic!("waiter beyond max_waiters must be rejected with StorageUnavailable"),
    }

    // Release hold and assert exact FIFO order `[1, 2, 3]`.
    gate.release_hold();
    let mut guards = Vec::new();
    for h in handles {
        guards.push(h.await.expect("join waiter"));
    }
    assert_eq!(*wake_order.lock().expect("order lock"), vec![1, 2, 3]);
    assert_eq!(gate.in_flight_count(), 3);
    drop(guards);
    assert_eq!(gate.in_flight_count(), 0);

    // 3. Verify `max_hold_duration` (`3,000ms`) ceiling fails parked callers with retryable StorageUnavailable.
    gate.begin_hold();
    let CutoverPermitAttempt::Parked(timeout_fut) = gate.try_acquire() else {
        panic!("holding gate must park waiter");
    };
    let waiter_task = tokio::spawn(timeout_fut);
    tokio::task::yield_now().await;
    assert_eq!(gate.parked_waiter_count(), 1);

    tokio::time::advance(Duration::from_millis(CUTOVER_HOLD_MAX_DURATION_MS + 1)).await;
    let err = waiter_task
        .await
        .expect("join timed-out waiter")
        .expect_err("waiter exceeding hold ceiling must fail");
    assert_eq!(err.kind(), PublicErrorKind::StorageUnavailable);
    assert_eq!(
        err.kind().recovery_action(),
        riffdb_errors::RecoveryAction::Retry
    );
    assert_eq!(
        gate.parked_waiter_count(),
        0,
        "timed-out waiter must remove itself from the queue"
    );
}

// req: MIG-022, MIG-023
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delta_catch_up_coalesces_batches_tracks_lagging_warning_and_aborts_rekey_collision() {
    // Part A0: Verify `MigrationDeltaCatchUpTracker` surfaces `CatchUpLagging` after 4 non-converging
    // 64-commit batches and clears immediately once lag drops `<= 32`!
    {
        let mut sat_tracker = MigrationDeltaCatchUpTracker::new();
        assert!(!sat_tracker.observe_batch(64, 100));
        assert!(!sat_tracker.observe_batch(64, 105));
        assert!(!sat_tracker.observe_batch(64, 110));
        assert!(!sat_tracker.observe_batch(64, 115));
        assert!(
            sat_tracker.observe_batch(64, 120),
            "4th consecutive non-converging 64-commit slice must surface CatchUpLagging"
        );
        assert!(
            !sat_tracker.observe_batch(40, 20),
            "CatchUpLagging must clear once lag drops <= 32"
        );
    }

    // Part A: > 260 real Group-durability v1 commits across 5+ 64-commit slices with same-key coalescing!
    {
        let fixture = ClusterFixture::new("delta-lagging-matrix");
        let mut init_proc = fixture.start("primary", None);
        fixture.stop(&mut init_proc);
        let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
        let mut primary = fixture.start("primary", None);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;

        let parent_raw = compile_contract_source(GATE_A_V1).expect("v1");
        let cand_raw = compile_contract_successor(GATE_A_V2, &parent_raw).expect("v2");
        let mig_raw =
            compile_migration_source(GATE_A_MIGRATION, &parent_raw, &cand_raw).expect("mig");
        let cand_bytes = cand_raw.canonical_bytes().to_vec();
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(parent_raw).expect("val v1"),
            ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("val v2"),
            mig_raw,
        )
        .expect("plan");
        let mig_bytes = plan.canonical_migration_bundle().to_vec();

        let app_meta = create_app_and_migration_capability(
            &mut client,
            &admin_meta,
            GATE_A_LINEAGE,
            &cand_raw,
            0x31,
        )
        .await;
        for id in 1_u64..=10 {
            exec_save_row(&mut client, &app_meta, Some(1), id, (id as i64) * 3).await;
        }
        fixture.stop(&mut primary);

        // Pin online snapshot at anchor_seq = 10 and complete backfill!
        let op_id = operation_id(0x32);
        {
            let ports = open_primary_ports(&fixture.database("primary"));
            let shared_ports = ports.shared_ports();
            let (maintenance, _) = RedbMaintenanceStorage::open(
                fixture.database("primary"),
                fixture.backups("primary"),
            )
            .expect("open maintenance");
            let init_receipt =
                build_online_receipt(lineage.database_id(), op_id, &plan, &cand_bytes, &mig_bytes);
            RedbOnlineMigrationController::accept_and_snapshot(
                &maintenance,
                &shared_ports,
                &init_receipt,
                &cand_bytes,
                &mig_bytes,
                &build_metadata(),
            )
            .expect("accept_and_snapshot");
            let mut stage = RedbOnlineMigrationController::open_stage(
                &maintenance,
                op_id,
                RedbCommitProfile::Standard,
            )
            .expect("open stage");
            while let MigrationBackfillStepOutcome::BatchApplied { .. } =
                MigrationCoordinator::backfill_step(&plan, &mut stage).expect("backfill")
            {
            }
        }

        // Keep receipt in `Paused` while generating 300 real v1 commits so auto-worker doesn't race our step-by-step assertion!
        {
            let (maintenance, _) = RedbMaintenanceStorage::open(
                fixture.database("primary"),
                fixture.backups("primary"),
            )
            .expect("open maintenance");
            RedbOnlineMigrationController::transition_phase(
                &maintenance,
                op_id,
                OnlineMigrationPhaseV1::Paused,
            )
            .expect("pause for controlled step-by-step delta test");
        }

        let mut primary = fixture.start("primary", None);
        let mut client = fixture.client("primary").await;
        for id in 11_u64..=60 {
            exec_save_row(&mut client, &app_meta, Some(1), id, (id as i64) * 2).await;
        }
        for step in 0_u64..260 {
            let target_id = (step % 60) + 1;
            exec_update_row(
                &mut client,
                &app_meta,
                Some(1),
                target_id,
                ((step % 300) + 1) as i64,
            )
            .await;
        }
        fixture.stop(&mut primary);

        // Step `MigrationDeltaCatchUpApplier` across the 300 real V3 delta commits!
        {
            let ports = open_primary_ports(&fixture.database("primary"));
            let shared_ports = ports.shared_ports();
            let (maintenance, _) = RedbMaintenanceStorage::open(
                fixture.database("primary"),
                fixture.backups("primary"),
            )
            .expect("open maintenance");
            RedbOnlineMigrationController::transition_phase(
                &maintenance,
                op_id,
                OnlineMigrationPhaseV1::CatchingUp,
            )
            .expect("resume CatchingUp");
            let mut stage = RedbOnlineMigrationController::open_stage(
                &maintenance,
                op_id,
                RedbCommitProfile::Standard,
            )
            .expect("open stage");
            let mut tracker = MigrationDeltaCatchUpTracker::new();
            let mut slices_applied = 0_u32;
            let mut converged = false;
            for _ in 1..=12 {
                let point = stage.stage_delta_v3_point().expect("delta point");
                let slice = shared_ports
                    .read_online_migration_delta_slice(lineage, point)
                    .expect("read delta slice");
                slices_applied += 1;
                match MigrationDeltaCatchUpApplier::apply_slice(
                    &plan,
                    &mut stage,
                    slice,
                    &mut tracker,
                )
                .expect("apply delta slice")
                {
                    MigrationDeltaStepOutcome::CatchingUp { .. } => {}
                    MigrationDeltaStepOutcome::Converged { lag_commits, .. } => {
                        assert!(lag_commits <= 32);
                        converged = true;
                        break;
                    }
                }
            }
            assert!(
                slices_applied >= 5,
                "300 commits must be processed in >= 5 bounded <= 64-commit slices"
            );
            assert!(converged, "must converge once backlog drops <= 32");
        }
    }

    // Part B: Live delta `rekey` target collision aborts with `TARGET_COLLISION` (`RDB-M211`) and emits `OnlineMigrationAbortV1`!
    {
        let fixture = ClusterFixture::new("delta-rekey-collision");
        let mut init_proc = fixture.start("primary", None);
        fixture.stop(&mut init_proc);
        let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
        let mut primary = fixture.start("primary", None);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin_meta, GATE_BC_V1).await;

        let parent_raw = compile_contract_source(GATE_BC_V1).expect("bc v1");
        let cand_raw = compile_contract_successor(GATE_BC_V2, &parent_raw).expect("bc v2");
        let mig_raw =
            compile_migration_source(GATE_BC_MIGRATION, &parent_raw, &cand_raw).expect("bc mig");
        let cand_bytes = cand_raw.canonical_bytes().to_vec();
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(parent_raw.clone()).expect("val bc v1"),
            ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("val bc v2"),
            mig_raw,
        )
        .expect("bc plan");
        let mig_bytes = plan.canonical_migration_bundle().to_vec();

        let app_meta = create_union_capability(
            &mut client,
            &admin_meta,
            GATE_BC_LINEAGE,
            &parent_raw,
            &cand_raw,
            0x35,
        )
        .await;
        // Base row: Item(id=1, next_id=100)
        exec_save_bc_item(&mut client, &app_meta, Some(1), "col-1", 1, 100, "first").await;
        fixture.stop(&mut primary);

        let op_id = operation_id(0x36);
        let pre_abort_point = {
            let ports = open_primary_ports(&fixture.database("primary"));
            let shared_ports = ports.shared_ports();
            let (maintenance, _) = RedbMaintenanceStorage::open(
                fixture.database("primary"),
                fixture.backups("primary"),
            )
            .expect("open maintenance");
            let init_receipt =
                build_online_receipt(lineage.database_id(), op_id, &plan, &cand_bytes, &mig_bytes);
            let snapped = RedbOnlineMigrationController::accept_and_snapshot(
                &maintenance,
                &shared_ports,
                &init_receipt,
                &cand_bytes,
                &mig_bytes,
                &build_metadata(),
            )
            .expect("accept_and_snapshot bc");
            let mut stage = RedbOnlineMigrationController::open_stage(
                &maintenance,
                op_id,
                RedbCommitProfile::Standard,
            )
            .expect("open bc stage");
            while let MigrationBackfillStepOutcome::BatchApplied { .. } =
                MigrationCoordinator::backfill_step(&plan, &mut stage).expect("bc backfill")
            {
            }
            drop(stage);
            RedbOnlineMigrationController::transition_phase(
                &maintenance,
                op_id,
                OnlineMigrationPhaseV1::Paused,
            )
            .expect("pause bc");
            snapped.anchor_v3_point().expect("anchor point")
        };

        // Write live v1 colliding delta: Item(id=2, next_id=100) -> collides with Item(next_id=100)!
        let mut primary = fixture.start("primary", None);
        let mut client = fixture.client("primary").await;
        exec_save_bc_item(&mut client, &app_meta, Some(1), "col-2", 2, 100, "collide").await;
        fixture.stop(&mut primary);

        {
            let ports = open_primary_ports(&fixture.database("primary"));
            let shared_ports = ports.shared_ports();
            let (maintenance, _) = RedbMaintenanceStorage::open(
                fixture.database("primary"),
                fixture.backups("primary"),
            )
            .expect("open maintenance");
            RedbOnlineMigrationController::transition_phase(
                &maintenance,
                op_id,
                OnlineMigrationPhaseV1::CatchingUp,
            )
            .expect("resume CatchingUp bc");
            let mut stage = RedbOnlineMigrationController::open_stage(
                &maintenance,
                op_id,
                RedbCommitProfile::Standard,
            )
            .expect("open bc stage");
            let point = stage.stage_delta_v3_point().expect("delta point");
            let slice = shared_ports
                .read_online_migration_delta_slice(lineage, point)
                .expect("read collision slice");
            let mut tracker = MigrationDeltaCatchUpTracker::new();
            let finding =
                MigrationDeltaCatchUpApplier::apply_slice(&plan, &mut stage, slice, &mut tracker)
                    .expect_err("rekey target collision in live delta must fail closed");
            assert_eq!(finding.code(), migration_finding_code::TARGET_COLLISION);
            drop(stage);

            let failed = RedbOnlineMigrationController::fail_closed(
                &maintenance,
                &shared_ports,
                op_id,
                ContractMigrationReceiptFailureV1::InvalidPredecessor,
                Some(finding.code()),
            )
            .expect("fail_closed bc");
            assert_eq!(failed.current_phase(), OnlineMigrationPhaseV1::FailedClosed);
            assert!(
                !fixture
                    .root
                    .path()
                    .join("primary")
                    .join(format!(".primary.redb.migration-{op_id}.stage"))
                    .exists()
            );

            // Confirm `OnlineMigrationAbortV1` was emitted onto primary `Changelog V3`!
            let post_slice = shared_ports
                .read_online_migration_delta_slice(lineage, pre_abort_point)
                .expect("read post-abort v3 slice");
            let mut saw_abort_event = false;
            for tx in post_slice.transactions() {
                for ev in
                    extract_online_migration_sync_events(tx.receipt()).expect("extract sync events")
                {
                    if let OnlineMigrationReplicationEventV1::Abort(abort) = ev
                        && abort.operation_id() == op_id
                    {
                        saw_abort_event = true;
                    }
                }
            }
            assert!(
                saw_abort_event,
                "fail_closed must emit OnlineMigrationAbortV1 on Changelog V3 for followers"
            );
        }
    }
}

// req: MIG-015, MIG-022, MIG-023
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_daemon_gate_a_online_migration_and_attached_follower_cut_over_under_continuous_group_writes_with_zero_errors()
 {
    let fixture = ClusterFixture::new("gate-a-zero-error");
    let mut init_proc = fixture.start("primary", None);
    fixture.stop(&mut init_proc);

    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    // With fixtures, the primary is the real daemon plus the cutover barrier
    // probe: its first cutover attempt takes one in-flight permit and keeps it
    // until this test releases it, so no cutover can complete before the
    // mid-migration write below has committed. Without fixtures there is no
    // such schedule control, and the mid-migration leg is not attempted at all
    // rather than attempted only when a poll happens to land mid-migration.
    #[cfg(feature = "test-fixtures")]
    let barrier_dir = fixture.root.path().join("gate-a-barriers");
    #[cfg(feature = "test-fixtures")]
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    #[cfg(feature = "test-fixtures")]
    let mut primary =
        fixture.start_cutover_fixture(&barrier_dir, &[("RIFFDB_CUTOVER_HOLD_SLOW_PERMIT", "1")]);
    #[cfg(not(feature = "test-fixtures"))]
    let mut primary = fixture.start("primary", None);
    let mut admin_client = fixture.client("primary").await;

    deploy_contract_source(&mut admin_client, &admin_meta, GATE_A_V1).await;
    let repl_token = fixture
        .create_replication_capability(&mut admin_client, &admin_meta)
        .await;
    fixture.configure_follower(lineage, &repl_token);

    let parent_raw = compile_contract_source(GATE_A_V1).expect("compile v1");
    let cand_raw = compile_contract_successor(GATE_A_V2, &parent_raw).expect("compile v2");
    let mig_raw =
        compile_migration_source(GATE_A_MIGRATION, &parent_raw, &cand_raw).expect("compile mig");
    let cand_bytes = cand_raw.canonical_bytes().to_vec();
    let parent_val = ValidatedContractBundle::from_compiler_bundle(parent_raw.clone()).expect("v1");
    let cand_val = ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("v2");
    let plan = ValidatedMigrationPlan::from_artifacts(parent_val, cand_val, mig_raw).expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let app_meta = create_app_and_migration_capability(
        &mut admin_client,
        &admin_meta,
        GATE_A_LINEAGE,
        &cand_raw,
        0x41,
    )
    .await;

    // Seed 85 base rows (> 64 mutations per backfill batch).
    let mut app_client = fixture.client("primary").await;
    for id in 1_u64..=85 {
        exec_save_row(&mut app_client, &app_meta, Some(1), id, (id as i64) * 2).await;
    }

    // Boot attached follower and wait via RPC reads until follower replicates row 85 under v1.
    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app_meta, 1, 85, &[2]).await;
    assert_eq!(
        active_contract_version(&mut follower_client, &app_meta).await,
        1
    );

    // Launch continuous Group-durability foreground v1 writer + reader across the entire online migration!
    let stop_writer = Arc::new(AtomicBool::new(false));
    let writer_stop_clone = Arc::clone(&stop_writer);
    let writer_meta = app_meta.clone();
    let (first_delta_tx, first_delta_rx) = tokio::sync::oneshot::channel();
    let mut writer_client = fixture.client("primary").await;
    let writer_handle = tokio::spawn(async move {
        let mut next_id = 1_000_u64;
        let mut updated_base_id = 1_u64;
        let mut deleted_81 = false;
        let mut first_signaled = Some(first_delta_tx);
        let mut total_ops = 0_u64;
        while !writer_stop_clone.load(Ordering::Acquire) || total_ops < 40 {
            exec_save_row(
                &mut writer_client,
                &writer_meta,
                Some(1),
                next_id,
                (next_id % 300) as i64,
            )
            .await;
            exec_update_row(
                &mut writer_client,
                &writer_meta,
                Some(1),
                updated_base_id,
                ((updated_base_id * 5) % 400) as i64,
            )
            .await;
            if !deleted_81 {
                exec_delete_row(&mut writer_client, &writer_meta, Some(1), 81).await;
                deleted_81 = true;
            }
            let _ = read_row_i64_fields(&mut writer_client, &writer_meta, 1, &[2])
                .await
                .expect("foreground read must never fail across online migration");

            next_id += 1;
            // Row 1 is updated ONCE pre-snapshot (total_ops == 0) and never touched
            // again, so post-cutover row 1 MUST satisfy strict `doubled == value * 2`.
            // Rows 2..=80 continue mutating across cutover to exercise shimmed v1 writes.
            updated_base_id = if updated_base_id >= 80 {
                2
            } else {
                updated_base_id + 1
            };
            total_ops += 1;
            if total_ops >= 8
                && let Some(tx) = first_signaled.take()
            {
                let _ = tx.send(());
            }
            tokio::task::yield_now().await;
        }
        (next_id - 1, total_ops)
    });

    first_delta_rx.await.expect("foreground v1 writer active");

    // Trigger online `ApplyContractMigration` while foreground v1 writes & reads are actively running!
    let mig_op_id = operation_id(0x51);
    let apply_resp = admin_client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes.clone(),
                migration_bundle: mig_bytes.clone(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Row 84 is the catch-up delta proof: seeded before the snapshot, updated
    // exactly once after the snapshot and before cutover, never touched again.
    // The first cutover attempt is only reached once the stage has been
    // snapshotted, backfilled and caught up, and the permit it took keeps every
    // attempt deferring back to `CatchingUp` (v1 still serving) until released.
    #[cfg(feature = "test-fixtures")]
    {
        wait_for_barrier_file(&barrier_dir, "reached.SlowPermitAcquired").await;
        exec_update_row(&mut app_client, &app_meta, Some(1), 84, 777).await;
        assert_eq!(
            active_contract_version(&mut app_client, &app_meta).await,
            1,
            "row 84 must have been updated on v1, before any cutover"
        );
        assert!(
            !barrier_dir.join("reached.AfterFinalTailCapture").exists(),
            "no cutover attempt may have captured its final tail before row 84 committed"
        );
        release_barrier_file(&barrier_dir, "release.SlowPermit");
    }

    // The writer keeps hammering Primary until the migration is terminal.
    let final_op = wait_for_migration_terminal(&mut admin_client, &app_meta, mig_op_id).await;
    assert_eq!(
        final_op.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "online migration must cut over to Succeeded; got {final_op:?}"
    );

    stop_writer.store(true, Ordering::Release);
    let (max_written_id, total_ops) = writer_handle.await.expect(
        "continuous v1 writer/reader must complete with zero errors across CutoverHoldGate",
    );
    assert!(total_ops >= 40);

    // Primary is now at v2, and BOTH v1 (forward-shimmed, MIG-015) and v2 commands succeed!
    assert_eq!(active_contract_version(&mut app_client, &app_meta).await, 2);
    exec_save_row(&mut app_client, &app_meta, Some(1), 9_001, 123).await;
    exec_save_row(&mut app_client, &app_meta, Some(2), 9_002, 234).await;

    // Field 2 = `value`, Field 3 = `doubled`!
    assert!(
        read_row_i64_fields(&mut app_client, &app_meta, 81, &[2, 3])
            .await
            .is_none()
    );
    let mut primary_rows = std::collections::BTreeMap::new();
    for check_id in [1_u64, 50, 84, 85, 1_000, max_written_id, 9_001, 9_002] {
        let fields = read_row_i64_fields(&mut app_client, &app_meta, check_id, &[2, 3])
            .await
            .unwrap_or_else(|| panic!("row {check_id} must exist on v2 primary"));
        if check_id == 50 {
            // Rows 2..=80 are continuously mutated by the background v1 UpdateRow loop
            // across cutover; if a shimmed v1 mutate runs after cutover, D-15/F-151
            // preserves the existing v2 `doubled` value (`initial_doubled`).
            let initial_doubled = (check_id as i64) * 4;
            assert!(
                fields[1] == fields[0] * 2 || fields[1] == initial_doubled,
                "row 50 must have doubled == value * 2 or preserved pre-cutover value {initial_doubled}, got {fields:?}"
            );
        } else if check_id == 84 {
            // Updated after the snapshot and before cutover, never afterwards:
            // a lost catch-up delta leaves the snapshot image [168, 336] here.
            #[cfg(feature = "test-fixtures")]
            assert_eq!(
                fields,
                vec![777, 1_554],
                "mid-migration catch-up delta row 84 must have strict [777, 1554], got {fields:?}"
            );
            #[cfg(not(feature = "test-fixtures"))]
            assert_eq!(fields, vec![168, 336], "untouched row 84, got {fields:?}");
        } else {
            // Includes row 1 (mutated pre-snapshot only -> value=5, doubled=10),
            // row 85 (seeded pre-snapshot), 1_000/max_written_id (created via v1),
            // and 9_001/9_002 (post-cutover v1/v2).
            assert_eq!(
                fields[1],
                fields[0] * 2,
                "row {check_id} must have strict doubled == value * 2, got {fields:?}"
            );
        }
        primary_rows.insert(check_id, fields);
    }

    // Prove MIG-023: attached follower staged in parallel and cut over atomically to v2 without restart!
    wait_until_entity_present(&mut follower_client, &app_meta, 1, 9_002, &[2]).await;
    assert_eq!(
        active_contract_version(&mut follower_client, &app_meta).await,
        2,
        "attached follower must cut over atomically to contract v2"
    );
    assert!(
        read_row_i64_fields(&mut follower_client, &app_meta, 81, &[2, 3])
            .await
            .is_none()
    );
    for check_id in [1_u64, 50, 84, 85, 1_000, max_written_id, 9_001, 9_002] {
        let f_fields = read_row_i64_fields(&mut follower_client, &app_meta, check_id, &[2, 3])
            .await
            .unwrap_or_else(|| panic!("row {check_id} must exist on v2 follower"));
        assert_eq!(
            f_fields, primary_rows[&check_id],
            "follower row {check_id} must match primary exactly after MIG-023 cutover"
        );
    }

    // Cleanly stop follower and primary, then cold-restart primary to prove `locator.riffsnapshot` + startup validation!
    fixture.stop(&mut follower);
    fixture.stop(&mut primary);
    let mut restarted_primary = fixture.start("primary", None);
    let mut restarted_client = fixture.client("primary").await;
    assert_eq!(
        active_contract_version(&mut restarted_client, &app_meta).await,
        2
    );
    let fields_9002 = read_row_i64_fields(&mut restarted_client, &app_meta, 9_002, &[2, 3])
        .await
        .expect("row 9002 survives cold restart");
    assert_eq!(fields_9002, vec![234, 468]);
    fixture.stop(&mut restarted_primary);
}

// req: MIG-015, MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_daemon_gate_b_c_rekey_and_retire_fences_retired_predecessor_writes_while_preserving_outcomes()
 {
    let fixture = ClusterFixture::new("gate-bc-fence");
    let mut init_proc = fixture.start("primary", None);
    fixture.stop(&mut init_proc);

    let (_, admin_meta) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    deploy_contract_source(&mut client, &admin_meta, GATE_BC_V1).await;
    let parent_raw = compile_contract_source(GATE_BC_V1).expect("bc v1");
    let cand_raw = compile_contract_successor(GATE_BC_V2, &parent_raw).expect("bc v2");
    let mig_raw =
        compile_migration_source(GATE_BC_MIGRATION, &parent_raw, &cand_raw).expect("bc mig");
    let cand_bytes = cand_raw.canonical_bytes().to_vec();
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(parent_raw.clone()).expect("val v1"),
        ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("val v2"),
        mig_raw,
    )
    .expect("bc plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let app_meta = create_union_capability(
        &mut client,
        &admin_meta,
        GATE_BC_LINEAGE,
        &parent_raw,
        &cand_raw,
        0x61,
    )
    .await;

    exec_save_bc_item(
        &mut client,
        &app_meta,
        Some(1),
        "idem-item-10",
        10,
        510,
        "ten",
    )
    .await;
    exec_save_legacy_note(&mut client, &app_meta, "idem-note-77", 77, "retire-me").await;

    let mig_op_id = operation_id(0x62);
    let apply_resp = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration Gate B/C");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    let final_op = wait_for_migration_terminal(&mut client, &app_meta, mig_op_id).await;
    assert_eq!(final_op.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(active_contract_version(&mut client, &app_meta).await, 2);

    // MIG-015: Destructive Gate B/C advanced `v_floor = 2`, so new v1 writes MUST be rejected!
    let fenced_err = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveItem".into(),
                expected_contract_version: Some(1),
                input: Some(record_val(vec![
                    ("idempotency_key", str_val("idem-fenced-v1")),
                    ("id", u64_val(20)),
                    ("next_id", u64_val(520)),
                    ("label", str_val("blocked")),
                ])),
            },
            &app_meta,
        )
        .await
        .expect_err("retired v1 predecessor below v_floor must reject new writes");
    assert!(
        fenced_err.application_error().is_some() || fenced_err.public_error().is_some(),
        "retired predecessor write must return typed error: {fenced_err:?}"
    );

    // MIG-015: Historical outcome resolution for pre-cutover v1 commands MUST remain available!
    let resolved = client
        .get_outcome(
            v1::GetOutcomeRequest {
                request_id: next_request_id(),
                contract_lineage: GATE_BC_LINEAGE.into(),
                command_name: "SaveItem".into(),
                idempotency_key: "idem-item-10".into(),
                outcome_uri: None,
            },
            &app_meta,
        )
        .await
        .expect("GetOutcome for pre-cutover v1 command must succeed after destructive cutover");
    assert!(matches!(
        resolved.result,
        Some(v1::get_outcome_response::Result::Found(_))
    ));

    // Rekeyed Item(510) exists at new key `510` and old key `10` is absent; v2 writes succeed!
    let item_schema = &cand_raw.schema().entities()[0];
    let entity_type_id = item_schema.id().get();
    let non_pk_fields: Vec<u32> = item_schema
        .record()
        .fields()
        .iter()
        .map(|f| f.id())
        .filter(|fid| item_schema.primary_key_fields().binary_search(fid).is_err())
        .map(|fid| fid.get())
        .collect();
    assert!(
        get_entity_raw(&mut client, &app_meta, entity_type_id, 10, &non_pk_fields)
            .await
            .is_none(),
        "old key 10 must be removed after rekey"
    );
    assert!(
        get_entity_raw(&mut client, &app_meta, entity_type_id, 510, &non_pk_fields)
            .await
            .is_some(),
        "new rekeyed key 510 must exist on v2"
    );
    exec_save_bc_item(
        &mut client,
        &app_meta,
        Some(2),
        "idem-item-22",
        22,
        522,
        "v2-ok",
    )
    .await;

    fixture.stop(&mut primary);
}

// req: MIG-022, MIG-023
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_daemon_live_delta_violation_aborts_to_failed_closed_and_follower_discards_stage_without_disrupting_v1()
 {
    let fixture = ClusterFixture::new("delta-violation-abort");
    let mut init_proc = fixture.start("primary", None);
    fixture.stop(&mut init_proc);

    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
    let repl_token = fixture
        .create_replication_capability(&mut client, &admin_meta)
        .await;
    fixture.configure_follower(lineage, &repl_token);

    let parent_raw = compile_contract_source(GATE_A_V1).expect("v1");
    let cand_raw = compile_contract_successor(GATE_A_V2, &parent_raw).expect("v2");
    let mig_raw = compile_migration_source(GATE_A_MIGRATION, &parent_raw, &cand_raw).expect("mig");
    let cand_bytes = cand_raw.canonical_bytes().to_vec();
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(parent_raw).expect("val v1"),
        ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("val v2"),
        mig_raw,
    )
    .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let app_meta = create_app_and_migration_capability(
        &mut client,
        &admin_meta,
        GATE_A_LINEAGE,
        &cand_raw,
        0x71,
    )
    .await;

    for id in 1_u64..=10 {
        exec_save_row(&mut client, &app_meta, Some(1), id, 10).await;
    }
    let mut follower = fixture.start("follower", Some("follower"));
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app_meta, 1, 10, &[2]).await;

    // Row 99 violates v2 `invariant bounded_value: value < 1000`.
    exec_save_row(&mut client, &app_meta, Some(1), 99, 5_000).await;

    let mig_op_id = operation_id(0x72);
    client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("accept doomed migration");

    let terminal = wait_for_migration_terminal(&mut client, &app_meta, mig_op_id).await;
    assert_eq!(
        terminal.phase,
        v1::ContractMigrationPhase::FailedClosed as i32,
        "invariant violation must abort cleanly to FailedClosed"
    );

    // Primary AND Follower remain live on v1 and replicate subsequent v1 writes seamlessly!
    assert_eq!(active_contract_version(&mut client, &app_meta).await, 1);
    exec_save_row(&mut client, &app_meta, Some(1), 101, 42).await;
    wait_until_entity_present(&mut follower_client, &app_meta, 1, 101, &[2]).await;
    assert_eq!(
        active_contract_version(&mut follower_client, &app_meta).await,
        1
    );

    fixture.stop(&mut follower);
    fixture.stop(&mut primary);
}

// req: MIG-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_during_catching_up_resumes_online_migration_to_completion_on_daemon_restart() {
    let fixture = ClusterFixture::new("catching-up-restart");
    let mut init_proc = fixture.start("primary", None);
    fixture.stop(&mut init_proc);

    let (lineage, admin_meta) = fixture.seed_primary_bootstrap();
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;

    deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
    let parent_raw = compile_contract_source(GATE_A_V1).expect("v1");
    let cand_raw = compile_contract_successor(GATE_A_V2, &parent_raw).expect("v2");
    let mig_raw = compile_migration_source(GATE_A_MIGRATION, &parent_raw, &cand_raw).expect("mig");
    let cand_bytes = cand_raw.canonical_bytes().to_vec();
    let parent_val = ValidatedContractBundle::from_compiler_bundle(parent_raw).expect("val v1");
    let cand_val = ValidatedContractBundle::from_compiler_bundle(cand_raw.clone()).expect("val v2");
    let plan = ValidatedMigrationPlan::from_artifacts(parent_val, cand_val, mig_raw).expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let app_meta = create_app_and_migration_capability(
        &mut client,
        &admin_meta,
        GATE_A_LINEAGE,
        &cand_raw,
        0x81,
    )
    .await;

    for id in 1_u64..=20 {
        exec_save_row(&mut client, &app_meta, Some(1), id, (id as i64) * 4).await;
    }
    fixture.stop(&mut primary);

    // Stage online migration at anchor_seq = 20, backfill, pause while writing real delta commits!
    let mig_op_id = operation_id(0x82);
    {
        let ports = open_primary_ports(&fixture.database("primary"));
        let shared_ports = ports.shared_ports();
        let (maintenance, _) =
            RedbMaintenanceStorage::open(fixture.database("primary"), fixture.backups("primary"))
                .expect("open maintenance");
        let init_receipt = build_online_receipt(
            lineage.database_id(),
            mig_op_id,
            &plan,
            &cand_bytes,
            &mig_bytes,
        );
        RedbOnlineMigrationController::accept_and_snapshot(
            &maintenance,
            &shared_ports,
            &init_receipt,
            &cand_bytes,
            &mig_bytes,
            &build_metadata(),
        )
        .expect("accept_and_snapshot");
        let mut stage = RedbOnlineMigrationController::open_stage(
            &maintenance,
            mig_op_id,
            RedbCommitProfile::Standard,
        )
        .expect("open stage");
        while let MigrationBackfillStepOutcome::BatchApplied { .. } =
            MigrationCoordinator::backfill_step(&plan, &mut stage).expect("backfill")
        {}
        drop(stage);
        RedbOnlineMigrationController::transition_phase(
            &maintenance,
            mig_op_id,
            OnlineMigrationPhaseV1::Paused,
        )
        .expect("Paused");
    }

    // Boot primary to write post-anchor v1 delta commits (201, 202), then stop and mark receipt `CatchingUp`!
    let mut mid_primary = fixture.start("primary", None);
    let mut mid_client = fixture.client("primary").await;
    exec_save_row(&mut mid_client, &app_meta, Some(1), 201, 55).await;
    exec_save_row(&mut mid_client, &app_meta, Some(1), 202, 66).await;
    fixture.stop(&mut mid_primary);

    {
        let (maintenance, _) =
            RedbMaintenanceStorage::open(fixture.database("primary"), fixture.backups("primary"))
                .expect("open maintenance");
        RedbOnlineMigrationController::transition_phase(
            &maintenance,
            mig_op_id,
            OnlineMigrationPhaseV1::CatchingUp,
        )
        .expect("CatchingUp");
    }

    // Boot real `riffdbd`: `reconcile_and_spawn_online_migration_if_active` must resume CatchingUp -> CuttingOver -> Succeeded!
    let mut resumed_primary = fixture.start("primary", None);
    let mut resumed_client = fixture.client("primary").await;
    let final_op = wait_for_migration_terminal(&mut resumed_client, &app_meta, mig_op_id).await;
    assert_eq!(
        final_op.phase,
        v1::ContractMigrationPhase::Succeeded as i32,
        "resumed CatchingUp migration failed: {final_op:?}"
    );
    assert_eq!(
        active_contract_version(&mut resumed_client, &app_meta).await,
        2
    );

    assert_eq!(
        read_row_i64_fields(&mut resumed_client, &app_meta, 201, &[2, 3]).await,
        Some(vec![55, 110])
    );
    assert_eq!(
        read_row_i64_fields(&mut resumed_client, &app_meta, 202, &[2, 3]).await,
        Some(vec![66, 132])
    );
    fixture.stop(&mut resumed_primary);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006
/// WP-969, `ADR-0384` decision 8, on a store the pinned previous main build
/// writes: its online contract migration, parked in the snapshot stage by
/// that commit's online-cutover fixture daemon and then killed, is in flight.
/// The conversion host refuses the store, naming completion or abort on the
/// old binary, and changes no logical content and no other file. The previous
/// main build resumes the migration to completion; a completed migration does
/// not refuse, and the store is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn an_online_migration_in_flight_is_refused_until_the_previous_build_completes_it() {
    use conversion_host_cli::{
        assert_converted, assert_refused, assert_same_bytes, convert, repaired_logical_content,
        snapshot,
    };
    use previous_binaries::{Pinned, bootstrap_administrator};
    let fixture = ClusterFixture::new("conversion-migration-in-flight");
    let barrier_dir = fixture.root.path().join("cutover-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let cand_bytes = v2_bundle.canonical_bytes().to_vec();
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2"),
        migration,
    )
    .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let mut primary = fixture.start_binary(
        &Pinned::PreviousMain.fixture("riffdbd-online-cutover-fixture"),
        &[
            ("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_dir.as_path()),
            ("RIFFDB_CUTOVER_PAUSE_IN_SNAPSHOT", Path::new("1")),
        ],
    );
    let mut client = fixture.client("primary").await;
    let admin_meta = bootstrap_administrator(&mut client, fixture.root.path(), AUDIENCE)
        .await
        .metadata;
    deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
    let app_meta = create_union_capability(
        &mut client,
        &admin_meta,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        0x93,
    )
    .await;
    for id in 1..=10_u64 {
        exec_save_row(&mut client, &app_meta, Some(1), id, (id * 3) as i64).await;
    }
    let operation = operation_id(0x94);
    let apply = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: operation.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    wait_for_barrier_file(&barrier_dir, "reached.SnapshotStageCopy").await;
    drop(client);
    primary.kill(RPC_TIMEOUT).expect("kill the parked daemon");

    // The killed engine needs repair, which the intake's ordinary repairing
    // open may write; its logical content and every other file stay.
    let database = fixture.database("primary");
    let mut original = snapshot(fixture.root.path());
    original.remove(&database);
    let rows = repaired_logical_content(&database);
    let riffdbd = Path::new(env!("CARGO_BIN_EXE_riffdbd"));
    let text = assert_refused(
        &convert(riffdbd, &fixture.config("primary"), &[], &[]),
        "intake",
        "online_migration_in_flight",
    );
    assert!(text.contains("old binary"), "{text}");
    let mut after = snapshot(fixture.root.path());
    after.remove(&database);
    assert_same_bytes(&original, &after);
    assert!(
        rows == repaired_logical_content(&database),
        "logical content changed"
    );

    let mut resumed = fixture.start_binary(&Pinned::PreviousMain.binary(), &[]);
    let mut client = fixture.client("primary").await;
    let terminal = wait_for_migration_terminal(&mut client, &app_meta, operation).await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    drop(client);
    fixture.stop(&mut resumed);
    assert_converted(&convert(riffdbd, &fixture.config("primary"), &[], &[]));
}

/// The lineage of the cleanly stopped store at `database`, read only.
fn stopped_lineage(database: &Path) -> ChangelogLineageV3 {
    use redb::{ReadableDatabase as _, TableDefinition};
    let key = riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
        .metadata_key()
        .expect("history key");
    let engine = redb::Builder::new()
        .open_read_only(database)
        .expect("read-only open");
    let read = engine.begin_read().expect("read");
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .expect("meta");
    let row = meta.get(key).expect("history row").expect("history");
    riffdb_storage_api::decode_changelog_history_state_v3(row.value())
        .expect("decode history")
        .value()
        .lineage()
}

/// A registered follower attached to a primary, both the `pinned` build; with
/// `migrate` it applies the primary's completed online migration. With
/// `promote` the primary is then fenced and the follower promoted, and the
/// promoted store's configuration no longer names a source, as an operator
/// leaves a promoted primary. Both daemons are stopped.
#[cfg(feature = "test-fixtures")]
async fn previous_cluster(
    pinned: previous_binaries::Pinned,
    label: &str,
    migrate: bool,
    promote: bool,
) -> ClusterFixture {
    use previous_binaries::bootstrap_administrator;
    let fixture = ClusterFixture::new(label);
    let previous = pinned.binary();
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let cand_bytes = v2_bundle.canonical_bytes().to_vec();
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2"),
        migration,
    )
    .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let mut primary = fixture.start_binary(&previous, &[]);
    let mut client = fixture.client("primary").await;
    let admin = bootstrap_administrator(&mut client, fixture.root.path(), AUDIENCE)
        .await
        .metadata;
    deploy_contract_source(&mut client, &admin, GATE_A_V1).await;
    let replication = fixture
        .create_replication_capability(&mut client, &admin)
        .await;
    let fence = promotion_mid_backfill::create_fence_capability(&mut client, &admin).await;
    let app = create_union_capability(
        &mut client,
        &admin,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        0x95,
    )
    .await;
    for id in 1..=10_u64 {
        exec_save_row(&mut client, &app, Some(1), id, (id * 3) as i64).await;
    }
    drop(client);
    fixture.stop(&mut primary);
    let lineage = stopped_lineage(&fixture.database("primary"));
    let mut primary = fixture.start_binary(&previous, &[]);
    let mut client = fixture.client("primary").await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: next_request_id(),
                target: Some(target.clone()),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .expect("register follower")
        .result
    else {
        panic!("follower registration receipt");
    };
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start_binary_as(&previous, "follower", Some("follower"), &[]);
    let mut follower_client = fixture.client("follower").await;
    wait_until_entity_present(&mut follower_client, &app, 1, 10, &[2]).await;
    if migrate {
        apply_online_migration(
            &mut client,
            &mut follower_client,
            &app,
            cand_bytes,
            mig_bytes,
            &plan,
        )
        .await;
    }
    drop(follower_client);
    if !promote {
        drop(client);
        fixture.stop(&mut follower);
        fixture.stop(&mut primary);
        return fixture;
    }

    let fence_operation = next_request_id();
    let fenced = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: next_request_id(),
                operation_id: fence_operation.clone(),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &fence,
        )
        .await
        .expect("fence the primary");
    assert!(matches!(
        fenced.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    drop(client);
    let mut promoting = fixture.client("follower").await;
    promoting
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: next_request_id(),
                operation_id: next_request_id(),
                fence_operation_id: fence_operation,
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
            },
            &admin,
        )
        .await
        .expect("promote the follower")
        .receipt
        .expect("promotion receipt");
    drop(promoting);
    fixture.stop(&mut follower);
    fixture.stop(&mut primary);

    // The promoted store is a primary now: the operator drops its source.
    let config = fs::read_to_string(fixture.config("follower")).expect("follower config");
    let (primary_config, _) = config
        .split_once("\n[server.replication_source]")
        .expect("source section");
    fs::write(fixture.config("follower"), primary_config).expect("promoted config");
    fixture
}

/// Applies the online migration on `client`'s primary, waits until it
/// succeeds, and waits until a row written under the successor reaches the
/// follower, which it does only after the cutover frame did.
#[cfg(feature = "test-fixtures")]
async fn apply_online_migration(
    client: &mut RiffDbClient,
    follower_client: &mut RiffDbClient,
    app: &CallMetadata,
    cand_bytes: Vec<u8>,
    mig_bytes: Vec<u8>,
    plan: &ValidatedMigrationPlan,
) {
    let operation = operation_id(0x96);
    let apply = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: operation.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            app,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );
    let terminal = wait_for_migration_terminal(client, app, operation).await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    // A row written under contract v2 after the cutover reaches the follower
    // only after the cutover frame did.
    exec_save_row(client, app, Some(2), 100, 7).await;
    wait_until_entity_present(follower_client, app, 1, 100, &[2]).await;
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, MIG-023, REP-005
/// A follower attached to a primary, both the pinned previous main build,
/// applies the primary's completed online migration: its store holds the
/// replicated `Cutover` sync row, written in the same transaction as the
/// cutover's active catalog, and no local migration receipt. Once promoted it
/// is a primary whose migration is complete, so the host prepares it.
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_promoted_follower_that_applied_a_completed_migration_is_prepared() {
    use conversion_host_cli::{assert_converted, convert};
    let fixture = previous_cluster(
        previous_binaries::Pinned::PreviousMain,
        "conversion-promoted-after-migration",
        true,
        true,
    )
    .await;
    let riffdbd = Path::new(env!("CARGO_BIN_EXE_riffdbd"));
    assert_converted(&convert(riffdbd, &fixture.config("follower"), &[], &[]));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, REP-005
/// Two followers, each written by the pinned previous main build, are
/// promoted in two clusters. When one promoted store's backup root holds the
/// other's promotion receipts, which include no attempt of its own committed
/// promotion, the host refuses it as contradicting its promotion record,
/// naming the backup root that belongs to it, and changes no byte. With its
/// own receipts restored the store is prepared.
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_backup_root_from_another_promotion_contradicts_the_promotion_record() {
    use conversion_host_cli::{
        assert_converted, assert_refused, assert_same_bytes, convert, snapshot,
    };
    use previous_binaries::Pinned;
    let own = previous_cluster(Pinned::PreviousMain, "conversion-receipt-own", false, true).await;
    let other = previous_cluster(
        Pinned::PreviousMain,
        "conversion-receipt-other",
        false,
        true,
    )
    .await;
    let receipts = |fixture: &ClusterFixture| {
        fixture
            .backups("follower")
            .join(".maintenance")
            .join("replication_promotion")
    };
    let files = |directory: &Path| {
        let mut files = fs::read_dir(directory)
            .expect("promotion receipts")
            .map(|entry| entry.expect("receipt entry").path())
            .filter(|path| path.to_string_lossy().ends_with(".receipt-v1"))
            .map(|path| {
                let bytes = fs::read(&path).expect("read receipt");
                (path.file_name().expect("receipt name").to_owned(), bytes)
            })
            .collect::<Vec<_>>();
        files.sort();
        files
    };
    let mine = files(&receipts(&own));
    let theirs = files(&receipts(&other));
    assert_eq!((mine.len(), theirs.len()), (1, 1));
    assert_ne!(mine[0].0, theirs[0].0);
    let put = |set: &[(std::ffi::OsString, Vec<u8>)], unset: &[(std::ffi::OsString, Vec<u8>)]| {
        for (name, _) in unset {
            fs::remove_file(receipts(&own).join(name)).expect("remove receipt");
        }
        for (name, bytes) in set {
            fs::write(receipts(&own).join(name), bytes).expect("write receipt");
        }
    };
    put(&theirs, &mine);

    let riffdbd = Path::new(env!("CARGO_BIN_EXE_riffdbd"));
    let original = snapshot(own.root.path());
    let output = convert(riffdbd, &own.config("follower"), &[], &[]);
    let text = assert_refused(&output, "intake", "promotion_receipt_contradicts");
    assert!(
        text.contains("restore the backup root that belongs to this store"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(own.root.path()));

    put(&mine, &theirs);
    assert_converted(&convert(riffdbd, &own.config("follower"), &[], &[]));
}

/// A real daemon whose online migration worker is parked inside the
/// `Snapshotting` stage copy, where it cannot observe a stop request until the
/// test releases it.
#[cfg(feature = "test-fixtures")]
struct ParkedSnapshotMigration {
    fixture: ClusterFixture,
    barrier_dir: PathBuf,
    primary: ChildProcessController,
    client: RiffDbClient,
    app_meta: CallMetadata,
    operation_id: ContractMigrationOperationId,
}

#[cfg(feature = "test-fixtures")]
impl ParkedSnapshotMigration {
    async fn start(label: &str, seed: u8) -> Self {
        let fixture = ClusterFixture::new(label);
        let barrier_dir = fixture.root.path().join("cutover-barriers");
        fs::create_dir_all(&barrier_dir).expect("create barrier dir");
        let mut boot = fixture.start("primary", None);
        fixture.stop(&mut boot);
        let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();

        let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
        let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
        let migration = compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle)
            .expect("compile mig");
        let cand_bytes = v2_bundle.canonical_bytes().to_vec();
        let plan = ValidatedMigrationPlan::from_artifacts(
            ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1"),
            ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2"),
            migration,
        )
        .expect("plan");
        let mig_bytes = plan.canonical_migration_bundle().to_vec();

        let primary = fixture
            .start_cutover_fixture(&barrier_dir, &[("RIFFDB_CUTOVER_PAUSE_IN_SNAPSHOT", "1")]);
        let mut client = fixture.client("primary").await;
        deploy_contract_source(&mut client, &admin_meta, GATE_A_V1).await;
        let app_meta = create_union_capability(
            &mut client,
            &admin_meta,
            GATE_A_LINEAGE,
            &v1_bundle,
            &v2_bundle,
            seed,
        )
        .await;
        for id in 1..=10_u64 {
            exec_save_row(&mut client, &app_meta, Some(1), id, (id * 3) as i64).await;
        }

        let operation_id = operation_id(seed.wrapping_add(1));
        let apply = client
            .apply_contract_migration(
                v1::ApplyContractMigrationRequest {
                    request_id: next_request_id(),
                    operation_id: operation_id.as_bytes().to_vec(),
                    candidate_bundle: cand_bytes,
                    migration_bundle: mig_bytes,
                    confirmation:
                        v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
                    confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                    offline: false,
                },
                &app_meta,
            )
            .await
            .expect("ApplyContractMigration accepted online");
        assert_eq!(
            apply.disposition,
            v1::ContractMigrationStartDisposition::Accepted as i32
        );
        wait_for_barrier_file(&barrier_dir, "reached.SnapshotStageCopy").await;
        Self {
            fixture,
            barrier_dir,
            primary,
            client,
            app_meta,
            operation_id,
        }
    }

    async fn online_phase(&mut self) -> v1::OnlineContractMigrationPhase {
        let response = self
            .client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: next_request_id(),
                    operation_id: self.operation_id.as_bytes().to_vec(),
                },
                &self.app_meta,
            )
            .await
            .expect("GetContractMigrationOperation");
        let Some(v1::get_contract_migration_operation_response::Result::Found(operation)) =
            response.result
        else {
            panic!("the accepted online migration must be observable");
        };
        v1::OnlineContractMigrationPhase::try_from(operation.online_phase).expect("online phase")
    }

    async fn wait_for_online_phase(&mut self, expected: v1::OnlineContractMigrationPhase) {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            let phase = self.online_phase().await;
            if phase == expected {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "online migration stayed in {phase:?}, expected {expected:?}"
            );
            tokio::task::yield_now().await;
        }
    }

    fn release_worker(&self) {
        release_barrier_file(&self.barrier_dir, "release.SnapshotStageCopy");
    }
}

// req: MIG-021, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pause_that_outlives_the_worker_stop_wait_still_pauses_and_resume_completes() {
    let mut parked = ParkedSnapshotMigration::start("online-pause-stop-timeout", 0xA1).await;

    // The worker is parked mid-snapshot, so the stop wait expires.
    let pause = parked
        .client
        .pause_contract_migration(
            v1::PauseContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect_err("Pause cannot be confirmed while the worker is still running");
    assert_eq!(
        pause.public_error().map(|error| error.kind()),
        Some(PublicErrorKind::StorageUnavailable)
    );
    assert_eq!(
        parked.online_phase().await,
        v1::OnlineContractMigrationPhase::Snapshotting,
        "an unconfirmed Pause must not rewrite the receipt under the live worker"
    );

    // The Pause is still pending. A Resume now must not report success and
    // then be overridden by the stale request: it is refused, retryably.
    let early_resume = parked
        .client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect_err("Resume while a Pause is pending and unhonoured must not succeed");
    assert_eq!(
        early_resume.public_error().map(|error| error.kind()),
        Some(PublicErrorKind::StorageUnavailable)
    );

    // Once the worker runs again it observes the request and records it: the
    // receipt says Paused exactly when no worker is left.
    parked.release_worker();
    parked
        .wait_for_online_phase(v1::OnlineContractMigrationPhase::Paused)
        .await;

    let resume = parked
        .client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect("Resume after the late Pause");
    assert!(matches!(
        resume.result,
        Some(v1::resume_contract_migration_response::Result::Found(_))
    ));
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, parked.operation_id)
            .await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(
        active_contract_version(&mut parked.client, &parked.app_meta).await,
        2
    );
    parked.fixture.stop(&mut parked.primary);
}

// req: MIG-021, MIG-024
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_that_outlives_the_worker_stop_wait_keeps_the_claim_until_the_receipt_is_terminal() {
    let mut parked = ParkedSnapshotMigration::start("online-abort-stop-timeout", 0xB1).await;

    let abort = parked
        .client
        .abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect_err("Abort cannot be confirmed while the worker is still running");
    assert_eq!(
        abort.public_error().map(|error| error.kind()),
        Some(PublicErrorKind::StorageUnavailable)
    );
    assert_eq!(
        parked.online_phase().await,
        v1::OnlineContractMigrationPhase::Snapshotting
    );

    // The receipt is not terminal, so the migration claim must still be held:
    // a different migration operation is refused.
    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let plan = ValidatedMigrationPlan::from_artifacts(
        ValidatedContractBundle::from_compiler_bundle(v1_bundle).expect("validate v1"),
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2"),
        migration,
    )
    .expect("plan");
    let second_apply =
        |operation: ContractMigrationOperationId| v1::ApplyContractMigrationRequest {
            request_id: next_request_id(),
            operation_id: operation.as_bytes().to_vec(),
            candidate_bundle: v2_bundle.canonical_bytes().to_vec(),
            migration_bundle: plan.canonical_migration_bundle().to_vec(),
            confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                as i32,
            confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
            offline: false,
        };
    let refused = parked
        .client
        .apply_contract_migration(second_apply(operation_id(0xB7)), &parked.app_meta)
        .await;
    // The claim is held, so the second start is refused retryably, not
    // accepted, queued, or reported as already applied.
    assert_eq!(
        refused
            .as_ref()
            .err()
            .and_then(|error| error.public_error())
            .map(|error| error.kind()),
        Some(PublicErrorKind::StorageUnavailable),
        "a second migration must be refused while the first receipt is non-terminal: {refused:?}"
    );

    // A later Pause must not downgrade the pending Abort, and a Resume must
    // not silently withdraw it: both are refused while it is unhonoured.
    let late_pause = parked
        .client
        .pause_contract_migration(
            v1::PauseContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect_err("Pause cannot be confirmed while the worker is still running");
    assert_eq!(
        late_pause.public_error().map(|error| error.kind()),
        Some(PublicErrorKind::StorageUnavailable)
    );
    let late_resume = parked
        .client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect_err("Resume must not withdraw a pending Abort");
    assert_eq!(
        late_resume.public_error().map(|error| error.kind()),
        Some(PublicErrorKind::StorageUnavailable)
    );

    // The worker observes the request, records the abort (not the later
    // Pause), and only then is the claim released.
    parked.release_worker();
    parked
        .wait_for_online_phase(v1::OnlineContractMigrationPhase::Aborted)
        .await;
    // The exact terminal receipt: the operator abort, recorded as a
    // fail-closed apply that published nothing, and not the later Pause.
    let aborted = parked
        .client
        .get_contract_migration_operation(
            v1::GetContractMigrationOperationRequest {
                request_id: next_request_id(),
                operation_id: parked.operation_id.as_bytes().to_vec(),
            },
            &parked.app_meta,
        )
        .await
        .expect("GetContractMigrationOperation after the abort");
    let Some(v1::get_contract_migration_operation_response::Result::Found(aborted)) =
        aborted.result
    else {
        panic!("the aborted migration receipt must remain observable");
    };
    assert_eq!(
        aborted.operation_id,
        parked.operation_id.as_bytes().to_vec()
    );
    assert_eq!(
        aborted.kind,
        v1::ContractMigrationOperationKind::Apply as i32
    );
    assert_eq!(
        aborted.online_phase,
        v1::OnlineContractMigrationPhase::Aborted as i32
    );
    assert_eq!(
        aborted.phase,
        v1::ContractMigrationPhase::FailedClosed as i32,
        "an aborted online migration is terminal: {aborted:?}"
    );
    assert_eq!(
        aborted.failure,
        v1::ContractMigrationFailureClass::InvalidPredecessor as i32,
        "{aborted:?}"
    );
    assert!(
        aborted.backup_name.is_empty() && aborted.backup_manifest_hash.is_empty(),
        "an aborted online migration publishes no backup: {aborted:?}"
    );
    assert_eq!(
        active_contract_version(&mut parked.client, &parked.app_meta).await,
        1
    );
    // The claim is released for the terminal receipt. Until the worker has
    // let go of it, a start is refused exactly as while it ran.
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let accepted = parked
            .client
            .apply_contract_migration(second_apply(operation_id(0xB8)), &parked.app_meta)
            .await;
        match &accepted {
            Ok(response)
                if response.disposition
                    == v1::ContractMigrationStartDisposition::Accepted as i32 =>
            {
                break;
            }
            Err(error)
                if error.public_error().map(|public| public.kind())
                    == Some(PublicErrorKind::StorageUnavailable) => {}
            other => panic!("the claim release must end in acceptance, got {other:?}"),
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the claim must be released once the receipt is Aborted: {accepted:?}"
        );
        tokio::task::yield_now().await;
    }
    let terminal =
        wait_for_migration_terminal(&mut parked.client, &parked.app_meta, operation_id(0xB8)).await;
    assert_eq!(terminal.phase, v1::ContractMigrationPhase::Succeeded as i32);
    parked.fixture.stop(&mut parked.primary);
}

#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_cutover_quiesces_all_writers_and_gates_sessions_before_tail_capture() {
    let fixture = ClusterFixture::new("online-cutover-writer-quiesce");
    let barrier_dir = fixture.root.path().join("cutover-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");

    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v1_validated =
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let v2_validated =
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let cand_bytes = v2_bundle.canonical_bytes().to_vec();
    let plan =
        ValidatedMigrationPlan::from_artifacts(v1_validated.clone(), v2_validated, migration)
            .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let mut primary =
        fixture.start_cutover_fixture(&barrier_dir, &[("RIFFDB_CUTOVER_PAUSE_AFTER_TAIL", "1")]);
    let mut admin_client = fixture.client("primary").await;
    deploy_contract_source(&mut admin_client, &admin_meta, GATE_A_V1).await;
    let app_meta = create_union_capability(
        &mut admin_client,
        &admin_meta,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        31,
    )
    .await;

    for id in 1..=10_u64 {
        exec_save_row(&mut admin_client, &app_meta, Some(1), id, (id * 3) as i64).await;
    }

    // Open a persistent multiplexed `ApplicationSession` bound to `v1` BEFORE cutover begins.
    let mut session_client = fixture.stable_client("primary").await;
    let session_identity = riffdb_client_rust::ApplicationSessionIdentity::new(
        GATE_A_LINEAGE.to_owned(),
        1,
        *v1_validated.bundle_hash().as_bytes(),
        Vec::new(),
        [0x44; 32],
        8,
    )
    .expect("session identity");
    session_client
        .open_bounded_session(session_identity, &app_meta)
        .await
        .expect("open bounded session");
    assert!(session_client.bounded_session_enabled());

    let mig_op_id = operation_id(0x91);
    let apply_resp = admin_client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Deterministically pause `riffdbd` right after `finalize_online_stage_under_cutover_hold`
    // captures `final_point` (before stage swap).
    wait_for_barrier_file(&barrier_dir, "reached.AfterFinalTailCapture").await;

    // Submit a command over the already-open `ApplicationSession` while paused at `AfterFinalTailCapture`.
    let session_meta = app_meta.clone();
    let mut session_write = tokio::spawn(async move {
        let mut fields = std::collections::BTreeMap::new();
        fields.insert(
            "idempotency_key".to_owned(),
            riffdb_client_rust::ApplicationValue::String("session-post-tail-9001".to_owned()),
        );
        fields.insert(
            "id".to_owned(),
            riffdb_client_rust::ApplicationValue::U64(9_001),
        );
        fields.insert(
            "value".to_owned(),
            riffdb_client_rust::ApplicationValue::I64(41),
        );
        let cmd =
            riffdb_client_rust::ApplicationCommand::new("SaveRow", Some(1), fields).expect("cmd");
        session_client
            .execute_command(
                cmd,
                riffdb_client_rust::AttemptBudget::new(3).expect("attempts"),
                &session_meta,
            )
            .await
    });

    // Give the session write a deterministic check window before releasing `AfterFinalTailCapture`:
    // it MUST stay parked on `CutoverHoldGate` (never execute on `v1` after tail capture!).
    let bypassed_gate = tokio::time::timeout(Duration::from_millis(80), &mut session_write)
        .await
        .is_ok();

    release_barrier_file(&barrier_dir, "release.AfterFinalTailCapture");

    if !bypassed_gate {
        let res = session_write
            .await
            .expect("session task join")
            .expect("session SaveRow(9001) must succeed across cutover");
        assert!(res.commit_sequence > Some(0));
    }

    let final_op = wait_for_migration_terminal(&mut admin_client, &app_meta, mig_op_id).await;
    assert_eq!(final_op.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(
        active_contract_version(&mut admin_client, &app_meta).await,
        2
    );

    let post_cutover_row = read_row_i64_fields(&mut admin_client, &app_meta, 9_001, &[2, 3]).await;
    fixture.stop(&mut primary);

    assert_eq!(
        post_cutover_row,
        Some(vec![41, 82]),
        "acknowledged SaveRow(9001) committed during cutover must never be omitted on v2 (bypassed_gate={bypassed_gate})"
    );
    assert!(
        !bypassed_gate,
        "ApplicationSession command bypassed CutoverHoldGate while AfterFinalTailCapture was held"
    );
}

#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opening_streams_during_cutover_swap_parks_instead_of_returning_storage_unavailable() {
    const STREAM_LINEAGE: &str = "OnlineCutoverStreams";
    const STREAM_V1: &str = r#"
contract OnlineCutoverStreams version 1 {
  entity Row {
    key (id: u64)
    field value: i64
    delete_policy no_inbound
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  event RowSaved {
    partition_by (id)
    id: u64
    value: i64
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }
}
"#;
    const STREAM_V2: &str = r#"
contract OnlineCutoverStreams version 2 {
  entity Row {
    key (id: u64)
    field value: i64
    field doubled: i64
    delete_policy no_inbound
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  event RowSaved {
    partition_by (id)
    id: u64
    value: i64
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    set row.doubled = value + value
    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }
}
"#;
    const STREAM_MIGRATION: &str = r#"
migration OnlineCutoverStreams from 1 to 2 {
  transform Row {
    set doubled = old.value + old.value
  }
}
"#;
    const STREAM_REACTIVE: &str = r#"
reactive RowActivity version 1 {
  stream RowSaves($id: Row.id) {
    partition (id = $id);
    event RowSaved select (id, value);
  }
}
"#;

    let fixture = ClusterFixture::new("online-cutover-stream-open");
    let barrier_dir = fixture.root.path().join("stream-cutover-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");

    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(STREAM_V1).expect("compile v1");
    let v1_validated =
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1");
    let v2_bundle = compile_contract_successor(STREAM_V2, &v1_bundle).expect("compile v2");
    let v2_validated =
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2");
    let migration =
        compile_migration_source(STREAM_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let cand_bytes = v2_bundle.canonical_bytes().to_vec();
    let plan =
        ValidatedMigrationPlan::from_artifacts(v1_validated.clone(), v2_validated, migration)
            .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let mut primary =
        fixture.start_cutover_fixture(&barrier_dir, &[("RIFFDB_CUTOVER_PAUSE_AFTER_TAIL", "1")]);
    let mut admin_client = fixture.client("primary").await;
    deploy_contract_source(&mut admin_client, &admin_meta, STREAM_V1).await;

    let reactive_pub = admin_client
        .deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage: STREAM_LINEAGE.to_owned(),
                    version: 1,
                    bundle_hash: v1_validated.bundle_hash().as_bytes().to_vec(),
                }),
                source: STREAM_REACTIVE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: next_request_id(),
            },
            &admin_meta,
        )
        .await
        .expect("deploy reactive module");
    let reactive_hash = reactive_pub
        .module
        .expect("reactive module descriptor")
        .module_hash;

    // Mint an application capability granting ReadContract (2), InvokeCommand (5),
    // ReadEntity (6), ReadCommit (10), SubscribeCommits (12), MigrateContract (26),
    // and ConsumeEventStream (27) in canonical ascending tag order.
    let mut permissions = vec![v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadContract(
            v1::Unit {},
        )),
    }];
    for b in [&v1_bundle, &v2_bundle] {
        for c in b.commands() {
            permissions.push(v1::CapabilityPermission {
                permission: Some(v1::capability_permission::Permission::InvokeCommand(
                    v1::LineageScopedStableId {
                        contract_lineage: STREAM_LINEAGE.into(),
                        stable_id: c.command_id().get(),
                    },
                )),
            });
        }
    }
    permissions.dedup();
    let entity_id = v1_bundle.schema().entities()[0].id().get();
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadEntity(
            v1::LineageScopedStableId {
                contract_lineage: STREAM_LINEAGE.into(),
                stable_id: entity_id,
            },
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadCommit(
            v1::Unit {},
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::SubscribeCommits(
            v1::Unit {},
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::MigrateContract(
            STREAM_LINEAGE.into(),
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ConsumeEventStream(
            v1::ReactiveOperationPermission {
                contract_lineage: STREAM_LINEAGE.into(),
                reactive_module_hash: reactive_hash.clone(),
                operation_name: "RowSaves".into(),
            },
        )),
    });
    let mut fids = std::collections::BTreeSet::new();
    for b in [&v1_bundle, &v2_bundle] {
        for f in b.schema().entities()[0].record().fields() {
            fids.insert(f.id().get());
        }
    }
    let cap_resp = admin_client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: next_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(39).as_bytes().to_vec(),
                principal_id: "cutover-stream-open-app".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: STREAM_LINEAGE.into(),
                        entity_type_id: entity_id,
                        field_ids: fids.into_iter().collect(),
                        secret_field_ids: vec![],
                    }],
                    max_scan_rows: 500,
                    ..Default::default()
                }),
            },
            &admin_meta,
        )
        .await
        .expect("create stream capability");
    let Some(v1::create_capability_response::Result::Normal(normal)) = cap_resp.result else {
        panic!("expected normal capability");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created_cap)) = normal.result
    else {
        panic!("expected Created capability");
    };
    let app_meta =
        CallMetadata::authenticated(BearerCredential::new(&created_cap.token).expect("bearer"));

    exec_save_row(&mut admin_client, &app_meta, Some(1), 1, 30).await;

    let mut event_client = fixture.client("primary").await;
    let mut commit_client = fixture.client("primary").await;
    // Observe incarnation before swap so `subscribe_commits` supplies observed_history_incarnation.
    let _ = commit_client
        .get_commit(
            v1::GetCommitRequest {
                request_id: next_request_id(),
                commit_sequence: 1,
                observed_history_incarnation: None,
            },
            &app_meta,
        )
        .await
        .expect("get commit 1");
    let mut fresh_session_client = fixture.stable_client("primary").await;
    let fresh_session_identity = riffdb_client_rust::ApplicationSessionIdentity::new(
        STREAM_LINEAGE.to_owned(),
        1,
        *v1_validated.bundle_hash().as_bytes(),
        Vec::new(),
        [0x55; 32],
        8,
    )
    .expect("session identity");

    let mig_op_id = operation_id(0x95);
    let apply_resp = admin_client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Pause `riffdbd` right after `clear_active_for_swap()` + `final_point` capture (`daemon_online_migration.rs:174..191`).
    wait_for_barrier_file(&barrier_dir, "reached.AfterFinalTailCapture").await;

    // 1. Open `StreamEventConsumer` during the cleared-route generation swap (`MIG-022`).
    let event_meta = app_meta.clone();
    let mut open_event_stream = tokio::spawn(async move {
        let mut stream = event_client
            .stream_event_consumer(
                v1::ConsumeEventStreamRequest {
                    request_id: next_request_id(),
                    selection: Some(v1::EventConsumerSelection {
                        reactive_module_hash: reactive_hash,
                        operation_name: "RowSaves".to_owned(),
                        parameters: vec![v1::EventConsumerParameter {
                            name: "id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::U64Value(1)),
                            }),
                        }],
                        consumer_name: "cutover-swap-consumer".to_owned(),
                    }),
                    batch_limit: 4,
                    in_flight_limit: 4,
                    lease_seconds: 30,
                    maximum_wait_nanos: 500_000_000,
                    progress_cursor: Vec::new(),
                },
                &event_meta,
            )
            .await?;
        stream.message().await
    });

    // 2. Open `SubscribeCommits` during the cleared-route generation swap.
    let commit_meta = app_meta.clone();
    let mut open_commit_stream = tokio::spawn(async move {
        let mut stream = commit_client
            .subscribe_commits(
                v1::SubscribeCommitsRequest {
                    request_id: next_request_id(),
                    after_sequence: None,
                    observed_history_incarnation: None,
                    maximum_lifetime_nanos: 5_000_000_000,
                },
                &commit_meta,
            )
            .await?;
        stream.message().await
    });

    // 3. Open a fresh `ApplicationSession` during the cleared-route generation swap.
    let session_meta = app_meta.clone();
    let mut open_session = tokio::spawn(async move {
        fresh_session_client
            .open_bounded_session(fresh_session_identity, &session_meta)
            .await
            .map(|()| fresh_session_client)
    });

    // None of the three stream openings may complete or fail while `AfterFinalTailCapture` is held!
    let event_early = tokio::time::timeout(Duration::from_millis(80), &mut open_event_stream).await;
    let commit_early =
        tokio::time::timeout(Duration::from_millis(20), &mut open_commit_stream).await;
    let session_early = tokio::time::timeout(Duration::from_millis(20), &mut open_session).await;
    let parked_during_swap =
        event_early.is_err() && commit_early.is_err() && session_early.is_err();

    release_barrier_file(&barrier_dir, "release.AfterFinalTailCapture");

    let event_outcome = match event_early {
        Ok(done) => done.expect("event stream task join"),
        Err(_) => open_event_stream.await.expect("event stream task join"),
    };
    let commit_outcome = match commit_early {
        Ok(done) => done.expect("commit stream task join"),
        Err(_) => open_commit_stream.await.expect("commit stream task join"),
    };
    let session_outcome = match session_early {
        Ok(done) => done.expect("session open task join"),
        Err(_) => open_session.await.expect("session open task join"),
    };

    let mut opened_session_client = session_outcome.expect(
        "ApplicationSessionService/Open during cutover swap must park and succeed without StorageUnavailable",
    );
    assert!(opened_session_client.bounded_session_enabled());
    let mut session_fields = std::collections::BTreeMap::new();
    session_fields.insert(
        "idempotency_key".to_owned(),
        riffdb_client_rust::ApplicationValue::String("cutover-swap-session-9002".to_owned()),
    );
    session_fields.insert(
        "id".to_owned(),
        riffdb_client_rust::ApplicationValue::U64(9_002),
    );
    session_fields.insert(
        "value".to_owned(),
        riffdb_client_rust::ApplicationValue::I64(19),
    );
    let session_cmd =
        riffdb_client_rust::ApplicationCommand::new("SaveRow", Some(1), session_fields)
            .expect("session cmd");
    let session_exec = opened_session_client
        .execute_command(
            session_cmd,
            riffdb_client_rust::AttemptBudget::new(1).expect("single attempt"),
            &app_meta,
        )
        .await
        .expect("SaveRow(9002) over session opened during cutover swap must succeed on v2");
    assert!(session_exec.commit_sequence > Some(1));
    drop(opened_session_client);

    let final_op = wait_for_migration_terminal(&mut admin_client, &app_meta, mig_op_id).await;
    assert_eq!(final_op.phase, v1::ContractMigrationPhase::Succeeded as i32);
    let row_9002 = read_row_i64_fields(&mut admin_client, &app_meta, 9_002, &[2, 3]).await;
    drop(admin_client);
    fixture.stop(&mut primary);

    let event_frame = event_outcome
        .expect("StreamEventConsumer opened during cutover swap must park and succeed without StorageUnavailable")
        .expect("StreamEventConsumer must deliver leased RowSaved batch");
    assert_eq!(
        event_frame.events.len(),
        1,
        "expected RowSaved(1) on v2 after cutover release"
    );

    let commit_frame = commit_outcome
        .expect("SubscribeCommits opened during cutover swap must park and succeed without StorageUnavailable")
        .expect("SubscribeCommits must deliver commit notification");
    assert!(commit_frame.notification.is_some());
    assert_eq!(row_9002, Some(vec![19, 38]));
    assert!(
        parked_during_swap,
        "all 3 stream openings must stay parked on CutoverHoldGate while AfterFinalTailCapture is held"
    );
}

// req: MIG-022
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_30s_stream_event_consumer_pull_rebinds_without_deferring_online_cutover() {
    const STREAM_LINEAGE: &str = "OnlineCutoverIdlePull";
    const STREAM_V1: &str = r#"
contract OnlineCutoverIdlePull version 1 {
  entity Row {
    key (id: u64)
    field value: i64
    delete_policy no_inbound
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  event RowSaved {
    partition_by (id)
    id: u64
    value: i64
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }
}
"#;
    const STREAM_V2: &str = r#"
contract OnlineCutoverIdlePull version 2 {
  entity Row {
    key (id: u64)
    field value: i64
    field doubled: i64
    delete_policy no_inbound
  }

  aggregate Rows {
    root Row
    partition_by id
    conflict_key (id)
  }

  event RowSaved {
    partition_by (id)
    id: u64
    value: i64
  }

  command SaveRow {
    input idempotency_key: string<128>
    input id: u64
    input value: i64

    idempotency_key idempotency_key
    create Row(id) as row
      else RowAlreadyExists { id: id }

    set row.value = value
    set row.doubled = value + value
    emit RowSaved { id: id, value: value }
    return RowSavedOutcome { id: id }
  }
}
"#;
    const STREAM_MIGRATION: &str = r#"
migration OnlineCutoverIdlePull from 1 to 2 {
  transform Row {
    set doubled = old.value + old.value
  }
}
"#;
    const STREAM_REACTIVE: &str = r#"
reactive RowActivity version 1 {
  stream RowSaves($id: Row.id) {
    partition (id = $id);
    event RowSaved select (id, value);
  }
}
"#;

    let fixture = ClusterFixture::new("online-cutover-idle-30s-pull");
    let barrier_dir = fixture.root.path().join("idle-pull-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");
    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(STREAM_V1).expect("compile v1");
    let v1_validated =
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1");
    let v2_bundle = compile_contract_successor(STREAM_V2, &v1_bundle).expect("compile v2");
    let v2_validated =
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2");
    let migration =
        compile_migration_source(STREAM_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let cand_bytes = v2_bundle.canonical_bytes().to_vec();
    let plan =
        ValidatedMigrationPlan::from_artifacts(v1_validated.clone(), v2_validated, migration)
            .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let mut primary = fixture.start_cutover_fixture(&barrier_dir, &[]);
    let mut admin_client = fixture.client("primary").await;
    deploy_contract_source(&mut admin_client, &admin_meta, STREAM_V1).await;

    let reactive_pub = admin_client
        .deploy_reactive_module(
            riffdb_client_rust::app_v1::DeployReactiveModuleRequest {
                contract: Some(riffdb_client_rust::app_v1::ContractSelector {
                    lineage: STREAM_LINEAGE.to_owned(),
                    version: 1,
                    bundle_hash: v1_validated.bundle_hash().as_bytes().to_vec(),
                }),
                source: STREAM_REACTIVE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: next_request_id(),
            },
            &admin_meta,
        )
        .await
        .expect("deploy reactive module");
    let reactive_hash = reactive_pub
        .module
        .expect("reactive module descriptor")
        .module_hash;

    let mut permissions = vec![v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadContract(
            v1::Unit {},
        )),
    }];
    for b in [&v1_bundle, &v2_bundle] {
        for c in b.commands() {
            permissions.push(v1::CapabilityPermission {
                permission: Some(v1::capability_permission::Permission::InvokeCommand(
                    v1::LineageScopedStableId {
                        contract_lineage: STREAM_LINEAGE.into(),
                        stable_id: c.command_id().get(),
                    },
                )),
            });
        }
    }
    permissions.dedup();
    let entity_id = v1_bundle.schema().entities()[0].id().get();
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadEntity(
            v1::LineageScopedStableId {
                contract_lineage: STREAM_LINEAGE.into(),
                stable_id: entity_id,
            },
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::MigrateContract(
            STREAM_LINEAGE.into(),
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ConsumeEventStream(
            v1::ReactiveOperationPermission {
                contract_lineage: STREAM_LINEAGE.into(),
                reactive_module_hash: reactive_hash.clone(),
                operation_name: "RowSaves".into(),
            },
        )),
    });
    let mut fids = std::collections::BTreeSet::new();
    for b in [&v1_bundle, &v2_bundle] {
        for f in b.schema().entities()[0].record().fields() {
            fids.insert(f.id().get());
        }
    }
    let cap_resp = admin_client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: next_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(41).as_bytes().to_vec(),
                principal_id: "cutover-idle-pull-app".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: STREAM_LINEAGE.into(),
                        entity_type_id: entity_id,
                        field_ids: fids.into_iter().collect(),
                        secret_field_ids: vec![],
                    }],
                    max_scan_rows: 500,
                    ..Default::default()
                }),
            },
            &admin_meta,
        )
        .await
        .expect("create capability");
    let Some(v1::create_capability_response::Result::Normal(normal)) = cap_resp.result else {
        panic!("expected normal capability");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created_cap)) = normal.result
    else {
        panic!("expected Created capability");
    };
    let app_meta =
        CallMetadata::authenticated(BearerCredential::new(&created_cap.token).expect("bearer"));

    // Seed an unrelated partition (`id = 99`) so partition `id = 1` has zero events and will
    // park in its supported 30-second `wait_for_tail_notification` pull!
    exec_save_row(&mut admin_client, &app_meta, Some(1), 99, 10).await;

    let mut event_client = fixture.client("primary").await;
    let event_meta = app_meta.clone();
    let mut idle_pull_task = tokio::spawn(async move {
        let mut stream = event_client
            .stream_event_consumer(
                v1::ConsumeEventStreamRequest {
                    request_id: next_request_id(),
                    selection: Some(v1::EventConsumerSelection {
                        reactive_module_hash: reactive_hash,
                        operation_name: "RowSaves".to_owned(),
                        parameters: vec![v1::EventConsumerParameter {
                            name: "id".to_owned(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::U64Value(1)),
                            }),
                        }],
                        consumer_name: "idle-30s-cutover-consumer".to_owned(),
                    }),
                    batch_limit: 4,
                    in_flight_limit: 4,
                    lease_seconds: 30,
                    maximum_wait_nanos: 30_000_000_000,
                    progress_cursor: Vec::new(),
                },
                &event_meta,
            )
            .await?;
        stream.message().await
    });

    // Ensure the 30-second pull is actively parked on `v1` before starting online migration.
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut idle_pull_task)
            .await
            .is_err(),
        "idle 30s pull must remain pending while no partition-1 event has been emitted"
    );

    let mig_op_id = operation_id(0x96);
    let apply_resp = admin_client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Online cutover MUST converge without waiting out the 30-second pull or deferring to CatchingUp!
    let cutover_outcome = tokio::time::timeout(
        Duration::from_secs(12),
        wait_for_migration_terminal(&mut admin_client, &app_meta, mig_op_id),
    )
    .await;
    if cutover_outcome.is_err() {
        idle_pull_task.abort();
        drop(admin_client);
        fixture.stop(&mut primary);
        panic!(
            "idle 30s StreamEventConsumer pull blocked online cutover past 12s instead of waking/rebinding!"
        );
    }
    let final_op = cutover_outcome.unwrap();
    assert_eq!(final_op.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert!(
        !barrier_dir
            .join("reached.DeferredBackToCatchingUp")
            .exists(),
        "idle 30s StreamEventConsumer pull must release its permit within the first 250ms drain budget with zero cutover deferrals!"
    );
    assert_eq!(
        active_contract_version(&mut admin_client, &app_meta).await,
        2
    );

    // Emit a v2 event on partition `id = 1`: the ALREADY-OPEN 30s pull must rebind to v2 and deliver it!
    exec_save_row(&mut admin_client, &app_meta, Some(2), 1, 77).await;
    let delivered = tokio::time::timeout(Duration::from_secs(3), idle_pull_task)
        .await
        .expect("rebound 30s pull must wake promptly when v2 RowSaved(1) commits")
        .expect("idle pull join")
        .expect("rebound StreamEventConsumer pull must succeed without error")
        .expect("rebound StreamEventConsumer pull must yield v2 RowSaved batch");
    assert_eq!(
        delivered.events.len(),
        1,
        "rebound 30s pull must deliver the post-cutover v2 RowSaved(1) event without spurious empty frame"
    );
    assert_eq!(
        read_row_i64_fields(&mut admin_client, &app_meta, 1, &[2, 3]).await,
        Some(vec![77, 154])
    );

    drop(admin_client);
    fixture.stop(&mut primary);
}

#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_cutover_defers_to_catching_up_when_drain_exceeds_250ms_budget_with_zero_errors() {
    let fixture = ClusterFixture::new("online-cutover-250ms-deferral");
    let barrier_dir = fixture.root.path().join("deferral-barriers");
    fs::create_dir_all(&barrier_dir).expect("create barrier dir");

    let mut boot = fixture.start("primary", None);
    fixture.stop(&mut boot);
    let (_lineage, admin_meta) = fixture.seed_primary_bootstrap();

    let v1_bundle = compile_contract_source(GATE_A_V1).expect("compile v1");
    let v1_validated =
        ValidatedContractBundle::from_compiler_bundle(v1_bundle.clone()).expect("validate v1");
    let v2_bundle = compile_contract_successor(GATE_A_V2, &v1_bundle).expect("compile v2");
    let v2_validated =
        ValidatedContractBundle::from_compiler_bundle(v2_bundle.clone()).expect("validate v2");
    let migration =
        compile_migration_source(GATE_A_MIGRATION, &v1_bundle, &v2_bundle).expect("compile mig");
    let cand_bytes = v2_bundle.canonical_bytes().to_vec();
    let plan = ValidatedMigrationPlan::from_artifacts(v1_validated, v2_validated, migration)
        .expect("plan");
    let mig_bytes = plan.canonical_migration_bundle().to_vec();

    let mut primary =
        fixture.start_cutover_fixture(&barrier_dir, &[("RIFFDB_CUTOVER_HOLD_SLOW_PERMIT", "1")]);
    let mut admin_client = fixture.client("primary").await;
    deploy_contract_source(&mut admin_client, &admin_meta, GATE_A_V1).await;
    let app_meta = create_union_capability(
        &mut admin_client,
        &admin_meta,
        GATE_A_LINEAGE,
        &v1_bundle,
        &v2_bundle,
        32,
    )
    .await;

    for id in 1..=10_u64 {
        exec_save_row(&mut admin_client, &app_meta, Some(1), id, (id * 5) as i64).await;
    }

    let mig_op_id = operation_id(0x92);
    let apply_resp = admin_client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: next_request_id(),
                operation_id: mig_op_id.as_bytes().to_vec(),
                candidate_bundle: cand_bytes,
                migration_bundle: mig_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: plan.migration_bundle_hash().as_bytes().to_vec(),
                offline: false,
            },
            &app_meta,
        )
        .await
        .expect("ApplyContractMigration accepted online");
    assert_eq!(
        apply_resp.disposition,
        v1::ContractMigrationStartDisposition::Accepted as i32
    );

    // Wait until the first cutover attempt holds a slow in-flight permit and activates `CutoverHoldGate`.
    wait_for_barrier_file(&barrier_dir, "reached.SlowPermitAcquired").await;
    wait_for_barrier_file(&barrier_dir, "reached.HoldBegunBeforeDrain").await;

    // Submit a foreground `SaveRow(9101)` while the slow permit blocks in-flight drain.
    let mut fg_client = fixture.client("primary").await;
    let fg_meta = app_meta.clone();
    let parked_fg = tokio::spawn(async move {
        exec_save_row(&mut fg_client, &fg_meta, Some(1), 9_101, 77).await;
    });

    // Without releasing `SlowPermit`, `CuttingOver` MUST defer back to `CatchingUp`
    // after its 250ms budget and release `CutoverHoldGate` with zero failed requests!
    let deferred = tokio::time::timeout(
        Duration::from_millis(900),
        wait_for_barrier_file(&barrier_dir, "reached.DeferredBackToCatchingUp"),
    )
    .await
    .is_ok();

    if !deferred {
        // Unblock fixture cleanup before failing RED assertion.
        release_barrier_file(&barrier_dir, "release.SlowPermit");
        let _ = parked_fg.await;
        fixture.stop(&mut primary);
        panic!(
            "CuttingOver did not defer back to CatchingUp after exceeding the 250ms hold budget"
        );
    }

    // Because `CutoverHoldGate` released back onto `v1`, `SaveRow(9101)` completes on `v1`
    // with zero errors even BEFORE `SlowPermit` finishes!
    tokio::time::timeout(Duration::from_secs(2), parked_fg)
        .await
        .expect("parked foreground SaveRow(9101) must unpark onto v1 after 250ms deferral")
        .expect("SaveRow(9101) task must succeed with zero errors");

    // Now release the slow in-flight permit so the next CatchingUp -> CuttingOver pass converges!
    release_barrier_file(&barrier_dir, "release.SlowPermit");

    let final_op = wait_for_migration_terminal(&mut admin_client, &app_meta, mig_op_id).await;
    assert_eq!(final_op.phase, v1::ContractMigrationPhase::Succeeded as i32);
    assert_eq!(
        active_contract_version(&mut admin_client, &app_meta).await,
        2
    );
    assert_eq!(
        read_row_i64_fields(&mut admin_client, &app_meta, 9_101, &[2, 3]).await,
        Some(vec![77, 154]),
        "row written after 250ms deferral must be caught up and migrated into v2"
    );

    fixture.stop(&mut primary);
}

// ============================================================================
// Cluster & Storage Fixture Helpers
// ============================================================================

struct ReservedPort {
    port: u16,
    reservation: PathBuf,
}

impl Drop for ReservedPort {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.reservation);
    }
}

struct ClusterFixture {
    root: ScratchDir,
    primary: ReservedPort,
    follower: ReservedPort,
}

impl ClusterFixture {
    fn new(label: &str) -> Self {
        let root = ScratchDir::new(label).expect("scratch dir");
        let reservation_root = root
            .path()
            .parent()
            .expect("scratch parent")
            .join("online-cutover-port-reservations-v1");
        let (p_listener, primary) = reserve_non_ephemeral_listener(&reservation_root, None);
        let (f_listener, follower) =
            reserve_non_ephemeral_listener(&reservation_root, Some(primary.port));
        drop(p_listener);
        drop(f_listener);
        let fixture = Self {
            root,
            primary,
            follower,
        };
        for (name, bytes) in [
            ("capability.keys", CAPABILITY_KEYS),
            ("idempotency.keys", IDEMPOTENCY_KEYS),
            (
                "tls.key",
                include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-key.pem")
                    .as_slice(),
            ),
            (
                "tls.crt",
                include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-cert.pem")
                    .as_slice(),
            ),
            (
                "ca.crt",
                include_bytes!("../../crates/riffdb-server/tests/fixtures/test-ca.pem").as_slice(),
            ),
        ] {
            write_protected(&fixture.root.path().join(name), bytes);
        }
        for role in ["primary", "follower"] {
            // Each node owns its own data directory (`ADR-0353` decision 4).
            fs::create_dir_all(fixture.root.path().join(role)).expect("data directory");
            fs::create_dir_all(fixture.backups(role)).expect("backups dir");
            fs::create_dir_all(fixture.projections(role)).expect("projections dir");
            fs::write(fixture.config(role), fixture.render_config(role)).expect("write config");
        }
        fixture
    }

    fn database(&self, role: &str) -> PathBuf {
        self.root.path().join(role).join(format!("{role}.redb"))
    }

    fn backups(&self, role: &str) -> PathBuf {
        self.root.path().join(format!("{role}-backups"))
    }

    fn projections(&self, role: &str) -> PathBuf {
        self.root.path().join(format!("{role}-projections"))
    }

    fn config(&self, role: &str) -> PathBuf {
        self.root.path().join(format!("{role}.toml"))
    }

    fn endpoint(&self, role: &str) -> String {
        let port = if role == "primary" {
            self.primary.port
        } else {
            self.follower.port
        };
        format!("https://127.0.0.1:{port}")
    }

    fn render_config(&self, role: &str) -> String {
        let root = self.root.path();
        let port = if role == "primary" {
            self.primary.port
        } else {
            self.follower.port
        };
        // Uses production default `CoordinatorDurability::Group` (`RedbCommitProfile::Standard`).
        format!(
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
"#,
            database = self.database(role),
            capability = root.join("capability.keys"),
            idempotency = root.join("idempotency.keys"),
            endpoint = self.endpoint(role),
            certificate = root.join("tls.crt"),
            key = root.join("tls.key"),
            backups = self.backups(role),
            projections = self.projections(role),
        )
    }

    fn configure_follower(&self, lineage: ChangelogLineageV3, token: &str) {
        let root = self.root.path();
        write_protected(&root.join("replication.token"), token.as_bytes());
        let source = format!(
            r#"
[server.replication_source]
endpoint = {endpoint:?}
trust_root = {trust:?}
server_name = "127.0.0.1"
credential_file = {credential:?}
database = "default"
database_id = "{database}"
history_incarnation = {incarnation}
leadership_epoch = {epoch}
hold_id = "01010101010101010101010101010101"
"#,
            endpoint = self.endpoint("primary"),
            trust = root.join("ca.crt"),
            credential = root.join("replication.token"),
            database = lineage.database_id(),
            incarnation = lineage.history_incarnation(),
            epoch = lineage.leadership_epoch().get(),
        );
        fs::write(
            self.config("follower"),
            self.render_config("follower") + &source,
        )
        .expect("write follower config");
    }

    fn start(&self, role: &str, mode: Option<&str>) -> ChildProcessController {
        let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd"))
            .expect("riffdbd bin")
            .clear_environment()
            .arg("--config")
            .expect("arg")
            .arg(self.config(role))
            .expect("config arg");
        if let Some(mode) = mode {
            spec = spec
                .arg("--mode")
                .expect("mode")
                .arg(mode)
                .expect("mode val");
        }
        spec = spec
            .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
            .expect("failure evidence env");
        let proc = ChildProcessController::spawn(&spec).expect("spawn riffdbd");
        let ready = proc
            .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
            .expect("riffdbd ready");
        assert!(ready.starts_with("riffdbd-ready-v1\t"));
        proc
    }

    /// Starts `binary`, such as a pinned earlier build or its fixture daemon,
    /// as the primary with `envs`.
    fn start_binary(&self, binary: &Path, envs: &[(&str, &Path)]) -> ChildProcessController {
        self.start_binary_as(binary, "primary", None, envs)
    }

    /// [`Self::start_binary`] as `role` in `mode`.
    fn start_binary_as(
        &self,
        binary: &Path,
        role: &str,
        mode: Option<&str>,
        envs: &[(&str, &Path)],
    ) -> ChildProcessController {
        let mut spec = ChildProcessSpec::new(binary)
            .expect("pinned bin")
            .clear_environment()
            .arg("--config")
            .expect("arg")
            .arg(self.config(role))
            .expect("config arg");
        if let Some(mode) = mode {
            spec = spec
                .arg("--mode")
                .expect("mode")
                .arg(mode)
                .expect("mode val");
        }
        for (name, value) in envs {
            spec = spec.env(name, value).expect("env");
        }
        let proc = ChildProcessController::spawn(&spec).expect("spawn pinned riffdbd");
        let ready = proc
            .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
            .expect("pinned riffdbd ready");
        assert!(ready.starts_with("riffdbd-ready-v1\t"));
        proc
    }

    fn stop(&self, proc: &mut ChildProcessController) {
        let exit = proc
            .shutdown_cleanly(b"shutdown\n", RPC_TIMEOUT)
            .expect("clean daemon shutdown");
        assert!(exit.status.success());
    }

    async fn client(&self, role: &str) -> RiffDbClient {
        let tls = TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&self.endpoint(role)).expect("endpoint"),
            ProtectedFilePath::new(self.root.path().join("ca.crt")).expect("ca"),
            TlsServerIdentity::parse("127.0.0.1").expect("identity"),
            Duration::from_secs(5),
            RPC_TIMEOUT,
            NonZeroU32::MIN,
            NonZeroU32::MIN,
        )
        .expect("tls config");
        RiffDbClient::connect_verified_tls(&tls)
            .await
            .expect("connect riffdb client")
    }

    #[cfg(feature = "test-fixtures")]
    fn start_cutover_fixture(
        &self,
        barrier_dir: &Path,
        extra_envs: &[(&str, &str)],
    ) -> ChildProcessController {
        let mut spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-online-cutover-fixture"))
            .expect("cutover fixture bin")
            .clear_environment()
            .arg("--config")
            .expect("arg")
            .arg(self.config("primary"))
            .expect("config arg")
            .env("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE", "1")
            .expect("failure evidence env")
            .env("RIFFDB_ONLINE_CUTOVER_BARRIER_DIR", barrier_dir)
            .expect("barrier dir env");
        for (k, v) in extra_envs {
            spec = spec.env(k, v).expect("extra env");
        }
        let proc = ChildProcessController::spawn(&spec).expect("spawn cutover fixture");
        let ready = proc
            .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
            .expect("cutover fixture ready");
        assert!(ready.starts_with("riffdbd-ready-v1\t"));
        proc
    }

    #[cfg(feature = "test-fixtures")]
    async fn stable_client(&self, role: &str) -> riffdb_client_rust::StableApplicationClient {
        let tls = TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&self.endpoint(role)).expect("endpoint"),
            ProtectedFilePath::new(self.root.path().join("ca.crt")).expect("ca"),
            TlsServerIdentity::parse("127.0.0.1").expect("identity"),
            Duration::from_secs(5),
            RPC_TIMEOUT,
            NonZeroU32::MIN,
            NonZeroU32::MIN,
        )
        .expect("tls config");
        riffdb_client_rust::StableApplicationClient::connect_verified_tls(&tls)
            .await
            .expect("connect stable application client")
    }

    fn seed_primary_bootstrap(&self) -> (ChangelogLineageV3, CallMetadata) {
        let mut ports = open_primary_ports(&self.database("primary"));
        let lineage = ports
            .published_changelog_snapshot_v3()
            .expect("v3")
            .authoritative_state_v3()
            .expect("state")
            .history()
            .lineage();
        let keys = CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEYS).expect("keys");
        let issued = issue_capability_token(&SystemEntropy, &keys).expect("issue token");
        let token = std::str::from_utf8(issued.text().expose_secret())
            .expect("utf8")
            .to_owned();
        let cap_id = capability_id(1);
        let grant = CapabilityGrantV1::new(
            TenantScope::Global,
            PartitionScopeV1::All,
            CapabilityPermissionsV1::new(
                [
                    CapabilityPermissionKindV1::AdministerCapabilities,
                    CapabilityPermissionKindV1::DeployContract,
                    CapabilityPermissionKindV1::ReadContract,
                    CapabilityPermissionKindV1::ReadHealth,
                    CapabilityPermissionKindV1::ReadStatistics,
                ]
                .into_iter()
                .map(|k| CapabilityPermissionV1::unparameterized(k).expect("perm"))
                .collect(),
            )
            .expect("perms"),
            vec![],
            NonZeroU16::new(500).expect("scan rows"),
            vec![],
        )
        .expect("grant");
        let created = now_ts();
        let intent = CapabilityBootstrapIntentV1::new(
            cap_id,
            CapabilityRequestedRecordV1::new(
                lineage.database_id(),
                Environment::new(ENVIRONMENT).expect("env"),
                ActorId::new("cutover-matrix-admin").expect("actor"),
                ActorKind::Human,
                NonZeroU32::new(3600).expect("ttl"),
                vec![Audience::new(AUDIENCE).expect("aud")],
                grant,
            )
            .expect("req record"),
            BootstrapDigestCandidatesV1::new(vec![issued.digest()], issued.digest())
                .expect("digests"),
            created,
            Timestamp::new(created.seconds() + 3600, 0).expect("exp"),
            BootstrapServiceAuditStartV1::new(
                RequestId::from_bytes(next_request_id().try_into().expect("16")).expect("req id"),
                created,
                ServiceIngressKindV1::Grpc,
                ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(cap_id)])
                    .expect("targets"),
                None,
            )
            .expect("audit"),
        )
        .expect("bootstrap intent");
        assert!(matches!(
            ports.bootstrap_capability(&intent).expect("bootstrap"),
            CapabilityBootstrapResult::BootstrapCreated { .. }
        ));
        (
            lineage,
            CallMetadata::authenticated(BearerCredential::new(&token).expect("bearer")),
        )
    }

    async fn create_replication_capability(
        &self,
        client: &mut RiffDbClient,
        admin: &CallMetadata,
    ) -> String {
        let resp = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: next_request_id(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: capability_id(2).as_bytes().to_vec(),
                    principal_id: "cutover-matrix-follower".into(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.into()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(
                                v1::capability_permission::Permission::ReplicateChangelog(
                                    v1::Unit {},
                                ),
                            ),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                admin,
            )
            .await
            .expect("create replication capability");
        let Some(v1::create_capability_response::Result::Normal(normal)) = resp.result else {
            panic!("expected normal capability");
        };
        let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result
        else {
            panic!("expected created capability");
        };
        created.token
    }
}

fn open_primary_ports(path: &Path) -> RedbOperationalPorts {
    let store = RedbStore::open(path).expect("open store");
    let mut session = store
        .begin_structural_evidence(startup_inputs())
        .expect("begin structural");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session
            .read_structural_evidence(cursor, EvidencePageLimit::new(64).expect("limit"))
            .expect("page")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (history, history_end) = validate_catalog_history(&mut session)
        .expect("catalog history")
        .into_parts();
    assert!(matches!(history, CatalogHistoryOutcome::Ready(_)));
    let StructuralOpenOutcome::Clean(opened) = session.finish(end, history_end).expect("finish")
    else {
        panic!("expected clean structural open");
    };
    opened
        .into_parts()
        .3
        .into_operational_after_catalog_validation()
        .expect("operational ports")
}

async fn deploy_contract_source(client: &mut RiffDbClient, admin: &CallMetadata, source: &str) {
    let _ = compile_contract_source(source).expect("test contract must compile cleanly");
    let resp = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: next_request_id(),
                source: source.into(),
                expected_active_version: None,
                expected_active_bundle_hash: vec![],
                expected_candidate_bundle_hash: vec![],
                retire_serving_versions_before: None,
            },
            admin,
        )
        .await
        .expect("deploy contract");
    assert!(matches!(
        resp.result,
        Some(v1::deploy_contract_response::Result::Activated(_))
    ));
}

async fn create_app_and_migration_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    lineage: &str,
    candidate_bundle: &riffdb_contract_ir::ContractBundle,
    seed: u8,
) -> CallMetadata {
    create_union_capability(
        client,
        admin,
        lineage,
        candidate_bundle,
        candidate_bundle,
        seed,
    )
    .await
}

async fn create_union_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    lineage: &str,
    parent_bundle: &riffdb_contract_ir::ContractBundle,
    candidate_bundle: &riffdb_contract_ir::ContractBundle,
    seed: u8,
) -> CallMetadata {
    let mut cmd_ids = std::collections::BTreeSet::new();
    for b in [parent_bundle, candidate_bundle] {
        for c in b.commands() {
            cmd_ids.insert(c.command_id().get());
        }
    }
    let mut ent_fields: std::collections::BTreeMap<u32, std::collections::BTreeSet<u32>> =
        std::collections::BTreeMap::new();
    for b in [parent_bundle, candidate_bundle] {
        for e in b.schema().entities() {
            let set = ent_fields.entry(e.id().get()).or_default();
            for f in e.record().fields() {
                set.insert(f.id().get());
            }
        }
    }

    // Canonical ascending tag order required by public_validation:
    // 2 (ReadContract) < 5 (InvokeCommand) < 6 (ReadEntity) < 10 (ReadCommit) < 13 (ReadProvenance) < 26 (MigrateContract).
    let mut permissions = vec![v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadContract(
            v1::Unit {},
        )),
    }];
    for cid in cmd_ids {
        permissions.push(v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::InvokeCommand(
                v1::LineageScopedStableId {
                    contract_lineage: lineage.into(),
                    stable_id: cid,
                },
            )),
        });
    }
    for eid in ent_fields.keys() {
        permissions.push(v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::ReadEntity(
                v1::LineageScopedStableId {
                    contract_lineage: lineage.into(),
                    stable_id: *eid,
                },
            )),
        });
    }
    // 8 (QueryProjection) < 9 (ReadProjectionStatus) sit between ReadEntity and ReadCommit.
    let projection_ids = [parent_bundle, candidate_bundle]
        .into_iter()
        .flat_map(|bundle| bundle.projections())
        .map(|projection| projection.projection_id().get())
        .collect::<std::collections::BTreeSet<_>>();
    for projection_id in &projection_ids {
        permissions.push(v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::QueryProjection(
                v1::LineageScopedStableId {
                    contract_lineage: lineage.into(),
                    stable_id: *projection_id,
                },
            )),
        });
    }
    for projection_id in &projection_ids {
        permissions.push(v1::CapabilityPermission {
            permission: Some(v1::capability_permission::Permission::ReadProjectionStatus(
                v1::LineageScopedStableId {
                    contract_lineage: lineage.into(),
                    stable_id: *projection_id,
                },
            )),
        });
    }
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadCommit(
            v1::Unit {},
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::ReadProvenance(
            v1::Unit {},
        )),
    });
    permissions.push(v1::CapabilityPermission {
        permission: Some(v1::capability_permission::Permission::MigrateContract(
            lineage.into(),
        )),
    });
    let field_visibility = ent_fields
        .into_iter()
        .map(|(eid, fids)| v1::EntityFieldVisibility {
            contract_lineage: lineage.into(),
            entity_type_id: eid,
            field_ids: fids.into_iter().collect(),
            secret_field_ids: vec![],
        })
        .collect();

    let resp = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: next_request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(seed).as_bytes().to_vec(),
                principal_id: "cutover-matrix-operator-app".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    field_visibility,
                    max_scan_rows: 500,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .expect("create app+migration capability");
    let Some(v1::create_capability_response::Result::Normal(normal)) = resp.result else {
        panic!("expected normal capability");
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("expected created capability");
    };
    CallMetadata::authenticated(BearerCredential::new(&created.token).expect("bearer"))
}

fn u64_val(v: u64) -> v1::Value {
    v1::Value {
        kind: Some(v1::value::Kind::U64Value(v)),
    }
}

fn i64_val(v: i64) -> v1::Value {
    v1::Value {
        kind: Some(v1::value::Kind::I64Value(v)),
    }
}

fn str_val(v: &str) -> v1::Value {
    v1::Value {
        kind: Some(v1::value::Kind::StringValue(v.into())),
    }
}

fn record_val(mut fields: Vec<(&str, v1::Value)>) -> v1::Value {
    fields.sort_by(|a, b| a.0.cmp(b.0));
    v1::Value {
        kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
            fields: fields
                .into_iter()
                .map(|(name, value)| v1::ValueField {
                    field_id: None,
                    name: name.into(),
                    value: Some(value),
                })
                .collect(),
        })),
    }
}

async fn exec_save_row(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    expected_version: Option<u64>,
    id: u64,
    value: i64,
) {
    let idem = format!("save-row-{id}-{value}");
    let resp = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveRow".into(),
                expected_contract_version: expected_version,
                input: Some(record_val(vec![
                    ("idempotency_key", str_val(&idem)),
                    ("id", u64_val(id)),
                    ("value", i64_val(value)),
                ])),
            },
            meta,
        )
        .await
        .unwrap_or_else(|e| panic!("SaveRow({id}) failed during online migration: {e:?}"));
    assert!(resp.commit_sequence > 0);
}

async fn exec_update_row(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    expected_version: Option<u64>,
    id: u64,
    value: i64,
) {
    let seq = NEXT_REQ_SEQ.fetch_add(1, Ordering::Relaxed);
    let idem = format!("upd-row-{id}-{seq}");
    let resp = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "UpdateRow".into(),
                expected_contract_version: expected_version,
                input: Some(record_val(vec![
                    ("idempotency_key", str_val(&idem)),
                    ("id", u64_val(id)),
                    ("value", i64_val(value)),
                ])),
            },
            meta,
        )
        .await
        .unwrap_or_else(|e| panic!("UpdateRow({id}) failed during online migration: {e:?}"));
    assert!(resp.commit_sequence > 0);
}

async fn exec_delete_row(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    expected_version: Option<u64>,
    id: u64,
) {
    let idem = format!("del-row-{id}");
    let resp = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "DeleteRow".into(),
                expected_contract_version: expected_version,
                input: Some(record_val(vec![
                    ("idempotency_key", str_val(&idem)),
                    ("id", u64_val(id)),
                ])),
            },
            meta,
        )
        .await
        .unwrap_or_else(|e| panic!("DeleteRow({id}) failed during online migration: {e:?}"));
    assert!(resp.commit_sequence > 0);
}

async fn exec_save_bc_item(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    expected_version: Option<u64>,
    idem: &str,
    id: u64,
    next_id: u64,
    label: &str,
) {
    let resp = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveItem".into(),
                expected_contract_version: expected_version,
                input: Some(record_val(vec![
                    ("idempotency_key", str_val(idem)),
                    ("id", u64_val(id)),
                    ("next_id", u64_val(next_id)),
                    ("label", str_val(label)),
                ])),
            },
            meta,
        )
        .await
        .expect("SaveItem");
    assert!(resp.commit_sequence > 0);
}

async fn exec_save_legacy_note(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    idem: &str,
    note_id: u64,
    body: &str,
) {
    let resp = client
        .execute(
            v1::ExecuteCommandRequest {
                request_id: next_request_id(),
                command_name: "SaveLegacyNote".into(),
                expected_contract_version: Some(1),
                input: Some(record_val(vec![
                    ("idempotency_key", str_val(idem)),
                    ("note_id", u64_val(note_id)),
                    ("body", str_val(body)),
                ])),
            },
            meta,
        )
        .await
        .expect("SaveLegacyNote");
    assert!(resp.commit_sequence > 0);
}

async fn read_row_i64_fields(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    id: u64,
    field_ids: &[u32],
) -> Option<Vec<i64>> {
    let ent = get_entity_raw(client, meta, 1, id, field_ids).await?;
    let mut out = Vec::with_capacity(field_ids.len());
    let rec = ent.fields.expect("entity fields");
    for fid in field_ids {
        let vf = rec
            .fields
            .iter()
            .find(|f| f.field_id == Some(*fid))
            .unwrap_or_else(|| panic!("missing field_id {fid} on entity {id}: {rec:?}"));
        let Some(v1::value::Kind::I64Value(val)) = vf.value.as_ref().and_then(|v| v.kind.as_ref())
        else {
            panic!("expected i64 field {fid} on entity {id}: {vf:?}");
        };
        out.push(*val);
    }
    Some(out)
}

async fn get_entity_raw(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    entity_type_id: u32,
    id: u64,
    field_ids: &[u32],
) -> Option<v1::Entity> {
    let resp = client
        .get_entity(
            v1::GetEntityRequest {
                request_id: next_request_id(),
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                entity_type_id,
                entity_key: u64_entity_key_bytes(entity_type_id, id),
                fields: Some(v1::FieldSelection {
                    field_ids: field_ids.to_vec(),
                }),
            },
            meta,
        )
        .await
        .expect("GetEntity RPC must not fail");
    match resp.result {
        Some(v1::get_entity_response::Result::Found(ent)) => Some(ent),
        _ => None,
    }
}

async fn active_contract_version(client: &mut RiffDbClient, meta: &CallMetadata) -> u64 {
    let resp = client
        .get_active_contract(
            v1::GetActiveContractRequest {
                request_id: next_request_id(),
            },
            meta,
        )
        .await
        .expect("GetActiveContract");
    let Some(v1::get_active_contract_response::Result::Present(desc)) = resp.result else {
        panic!("expected active contract");
    };
    desc.contract_version
}

async fn wait_until_entity_present(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    entity_type_id: u32,
    id: u64,
    field_ids: &[u32],
) {
    let deadline = std::time::Instant::now() + RPC_TIMEOUT;
    loop {
        match client
            .get_entity(
                v1::GetEntityRequest {
                    request_id: next_request_id(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    entity_type_id,
                    entity_key: u64_entity_key_bytes(entity_type_id, id),
                    fields: Some(v1::FieldSelection {
                        field_ids: field_ids.to_vec(),
                    }),
                },
                meta,
            )
            .await
        {
            Ok(resp) => {
                if matches!(resp.result, Some(v1::get_entity_response::Result::Found(_))) {
                    return;
                }
            }
            Err(err)
                if err.public_error().map(|e| e.kind())
                    == Some(PublicErrorKind::StorageUnavailable) =>
            {
                // Cold follower emits `riffdbd-ready-v1` while initial bootstrap download is attaching.
            }
            Err(err) => panic!("unexpected follower GetEntity error: {err:?}"),
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for entity {id} to replicate"
        );
        tokio::task::yield_now().await;
    }
}

async fn wait_for_migration_terminal(
    client: &mut RiffDbClient,
    meta: &CallMetadata,
    op_id: ContractMigrationOperationId,
) -> v1::ContractMigrationOperation {
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        let resp = client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: next_request_id(),
                    operation_id: op_id.as_bytes().to_vec(),
                },
                meta,
            )
            .await
            .expect("GetContractMigrationOperation must succeed across online migration");
        if let Some(v1::get_contract_migration_operation_response::Result::Found(op)) = resp.result
            && matches!(
                v1::ContractMigrationPhase::try_from(op.phase),
                Ok(v1::ContractMigrationPhase::Succeeded
                    | v1::ContractMigrationPhase::FailedClosed
                    | v1::ContractMigrationPhase::FailedRolledBack)
            )
        {
            return op;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for online migration {op_id} to reach terminal phase"
        );
        tokio::task::yield_now().await;
    }
}

fn write_protected(path: &Path, bytes: &[u8]) {
    let mut f = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .expect("open protected file");
    f.write_all(bytes).expect("write protected file");
    f.sync_all().expect("sync protected file");
}

#[cfg(feature = "test-fixtures")]
async fn wait_for_barrier_file(dir: &Path, name: &str) {
    let target = dir.join(name);
    let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
    while !target.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for barrier file {}",
            target.display()
        );
        tokio::task::yield_now().await;
    }
}

#[cfg(feature = "test-fixtures")]
fn release_barrier_file(dir: &Path, name: &str) {
    let pending = dir.join(format!("{name}.pending"));
    let target = dir.join(name);
    fs::write(&pending, b"1").expect("write pending release marker");
    fs::rename(pending, target).expect("publish release marker");
}

fn reserve_non_ephemeral_listener(
    reservation_root: &Path,
    exclude: Option<u16>,
) -> (TcpListener, ReservedPort) {
    const BASE_PORT: u32 = 10_000;
    const PORT_SPAN: u32 = 22_000;
    fs::create_dir_all(reservation_root).expect("create reservation root");
    let pid_text = std::process::id().to_string();
    let random = riffdb_client_rust::generate_request_id()
        .expect("gen req id")
        .into_bytes();
    let seed = [random[12], random[13], random[14], random[15]];
    let start = u32::from_le_bytes(seed) % PORT_SPAN;
    for offset in 0..PORT_SPAN {
        let candidate = u16::try_from(BASE_PORT + ((start + offset) % PORT_SPAN)).expect("port");
        if Some(candidate) == exclude {
            continue;
        }
        let reservation = reservation_root.join(format!("port-{candidate}.pid"));
        let Ok(mut claim) = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&reservation)
        else {
            continue;
        };
        if claim.write_all(pid_text.as_bytes()).is_err() {
            let _ = fs::remove_file(&reservation);
            continue;
        }
        drop(claim);
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", candidate)) {
            return (
                listener,
                ReservedPort {
                    port: candidate,
                    reservation,
                },
            );
        }
        let _ = fs::remove_file(&reservation);
    }
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    let port = listener.local_addr().expect("addr").port();
    (
        listener,
        ReservedPort {
            port,
            reservation: reservation_root.join(format!("ephemeral-{port}-{}", std::process::id())),
        },
    )
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, REP-002, REP-005, PRT-006, CVT-010
/// v0.2.5 attaches, fences and promotes as main does, so its replicated
/// stores meet the same refusals. A registered follower attached to its
/// primary, both v0.2.5, is refused as an attached follower and the primary
/// for its live registration; once the primary is fenced and the follower
/// promoted, the fenced primary is refused as fenced (`ADR-0384` decisions 8
/// and 17) and the promoted store is converted, its promotion retired after
/// the cut even when the run is cut before the retirement. No refusal
/// changes a byte.
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn v025_attached_fenced_and_promoted_stores_meet_the_same_refusals() {
    use conversion_host_cli::{
        assert_converted, assert_refused, assert_same_bytes, convert, snapshot,
    };
    use previous_binaries::Pinned;
    let riffdbd = Path::new(env!("CARGO_BIN_EXE_riffdbd"));
    let refused = |fixture: &ClusterFixture, role: &str, arguments: &[&str], reason: &str| {
        let arguments = arguments
            .iter()
            .map(std::ffi::OsStr::new)
            .collect::<Vec<_>>();
        let original = snapshot(fixture.root.path());
        let output = convert(riffdbd, &fixture.config(role), &arguments, &[]);
        let text = assert_refused(&output, "intake", reason);
        assert_same_bytes(&original, &snapshot(fixture.root.path()));
        text
    };

    let attached = previous_cluster(Pinned::V025, "conversion-v025-attached", false, false).await;
    refused(
        &attached,
        "follower",
        &["--mode", "follower"],
        "attached_follower",
    );
    let text = refused(&attached, "primary", &[], "live_registrations");
    assert!(text.contains(" registrations=1:"), "{text}");

    let promoted = previous_cluster(Pinned::V025, "conversion-v025-promoted", false, true).await;
    refused(&promoted, "primary", &[], "fenced_store");
    // PRT-006: a process cut after the catalog cut and before the promotion
    // retirement leaves a store a rerun completes, joining the succeeded
    // receipt again and retiring the promotion after the cut.
    // Each rerun is cut at the next edge: before the retirement, right after
    // the retirement commits, and after the retirement step ends. Every cut
    // store is refused by both pinned binaries, and the last rerun completes.
    let config = promoted.config("follower");
    for edge in [
        "converted-validated",
        "promotion-retirement-committed",
        "promotion-retired",
    ] {
        let cut = convert(
            Path::new(env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture")),
            &config,
            &[],
            &[
                ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                ("RIFFDB_TEST_CONVERSION_CUT", edge),
            ],
        );
        assert!(
            !cut.status.success() && conversion_host_cli::stdout(&cut).is_empty(),
            "{edge}: {}",
            conversion_host_cli::stderr(&cut)
        );
        // Started as the promoted primary it now is, both refuse it as an
        // incompatible format and change no row. The previous main build
        // refuses at its format preflight or, earlier, when its maintenance
        // owner reconciles the converted promotion ledger.
        let database = promoted.database("follower");
        for pinned in [Pinned::V025, Pinned::PreviousMain] {
            let rows = conversion_host_cli::repaired_logical_content(&database);
            let text = previous_binaries::start_refused_with(&pinned.binary(), &config, &[]);
            assert!(
                text.contains("RDB-LOG-0004") && !text.contains("RDB-CONFIG-0001"),
                "{edge} {pinned:?}: {text}"
            );
            if pinned == Pinned::PreviousMain {
                assert!(
                    text.contains("RDB-FORMAT-0101")
                        || text.contains("\"class\":\"IncompatibleFormat\""),
                    "{edge} {pinned:?}: {text}"
                );
            }
            assert!(
                conversion_host_cli::repaired_logical_content(&database) == rows,
                "{edge} {pinned:?}"
            );
        }
    }
    assert_converted(&convert(riffdbd, &config, &[], &[]));
    let scratch = tempfile::tempdir().unwrap();
    let report = conversion_host_cli::stdout(&convert(
        riffdbd,
        &config,
        &[
            std::ffi::OsStr::new("--dry-run"),
            scratch.path().as_os_str(),
        ],
        &[],
    ));
    assert!(
        report.contains("\"retirement\":\"") && !report.contains("\"retirement\":null"),
        "{report}"
    );
}
