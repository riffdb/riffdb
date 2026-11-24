//! Conversion intake refusals of `riffdbd --convert-storage` (`ADR-0384`
//! decision 8, WP-969) over replication states only a running cluster
//! reaches. Every store here is written by this tree's `riffdbd`, which writes
//! the previous main build's format (epoch 2, writer 2, catalog V2): v0.2.5
//! cannot attach a follower to, fence, or promote a store under this harness.
// req: CVT-006
use super::conversion_host_cli::{
    assert_prepared, assert_refused, assert_same_bytes, convert, repaired_logical_content,
    snapshot, stderr, stdout,
};
use super::promoted_restart::{CutoverPending, cutover_pending_follower};
use super::{support::*, workload};
use riffdb_client_rust::v1;
use std::ffi::OsStr;
use std::fs;
use std::path::Path;

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");

/// One host run over `config`. A follower's configuration names its source,
/// which the daemon's own resolver admits only with `--mode follower`; the
/// host takes the same start arguments as the daemon.
fn host(config: &Path, arguments: &[&OsStr]) -> std::process::Output {
    let mut all = arguments.to_vec();
    if config.ends_with("follower.toml") {
        all.extend([OsStr::new("--mode"), OsStr::new("follower")]);
    }
    convert(Path::new(RIFFDBD), config, &all, &[])
}

fn dry_run(config: &Path, extra: &[&OsStr]) -> String {
    let scratch = tempfile::tempdir().unwrap();
    let mut arguments = vec![OsStr::new("--dry-run"), scratch.path().as_os_str()];
    arguments.extend_from_slice(extra);
    let output = host(config, &arguments);
    assert!(output.status.success(), "{}", stderr(&output));
    stdout(&output)
}

// req: REP-002, REP-003
/// An unregistered follower attached over the replication stream and applied
/// its frames. The host refuses the follower's store as an attached follower,
/// naming bootstrap from the converted primary, and the primary's, which keeps
/// the stream's legacy source hold, as holding one legacy hold, naming
/// `riffdb follower retire`; every byte of both stores is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attached_follower_and_its_primarys_legacy_hold_are_refused() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.configure_follower(lineage, &replication);
    workload::deploy(&mut client, &admin).await;
    let mut follower = fixture.start("follower", Some("follower"));
    // The follower applies the first workload commit live, then stops.
    workload::run_observed(&fixture, &mut client, &admin, async |count, commit| {
        if count == 1 {
            super::wait_for_commit(&fixture, &admin, commit).await;
            stop(&mut follower);
        }
    })
    .await;
    drop(client);
    stop(&mut primary);

    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("follower"), &[]),
        "intake",
        "attached_follower",
    );
    assert!(text.contains("bootstrap"), "{text}");
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "legacy_holds",
    );
    assert!(
        text.contains(" holds=1:") && text.contains("riffdb follower retire"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));
}

// req: REP-005, REC-001
/// A registered follower attached, its primary was fenced, and the follower's
/// offline promotion was cut over (`promoted_restart`'s real-daemon flow).
/// The host refuses the fenced primary as fenced and the promoted store, until
/// its daemon resolves the receipt, as an unresolved promotion; once resolved,
/// the dry run joins the promotion record to its receipt. With the receipt
/// gone the host refuses it as missing unless the operator accepts that with
/// `--accept-missing-promotion-receipt`, and then prepares it. Every refusal
/// leaves every byte unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fenced_and_promoted_stores_are_refused_until_their_receipts_resolve() {
    let fixture = Fixture::new();
    let CutoverPending {
        mut owner, record, ..
    } = cutover_pending_follower(&fixture).await;
    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "fenced_store",
    );
    assert!(!text.is_empty());
    assert_same_bytes(&original, &snapshot(fixture.root()));

    owner.apply_promotion_cutover(&record).unwrap();
    drop(owner);
    let original = snapshot(fixture.root());
    assert_refused(
        &host(&fixture.config("follower"), &[]),
        "intake",
        "unresolved_promotion",
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    let mut promoted = fixture.start("follower", Some("follower"));
    stop(&mut promoted);
    let report = dry_run(&fixture.config("follower"), &[]);
    assert!(
        report.contains("\"promotion_receipt\":\"joined\""),
        "{report}"
    );

    let receipts = fixture
        .root()
        .join("follower-backups")
        .join(".maintenance")
        .join("replication_promotion");
    let mut removed = 0;
    for entry in fs::read_dir(&receipts).unwrap() {
        let path = entry.unwrap().path();
        if path.to_string_lossy().ends_with(".receipt-v1") {
            fs::remove_file(path).unwrap();
            removed += 1;
        }
    }
    assert_eq!(removed, 1);
    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("follower"), &[]),
        "intake",
        "promotion_receipt_missing",
    );
    assert!(
        text.contains("--accept-missing-promotion-receipt"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));
    let accept = OsStr::new("--accept-missing-promotion-receipt");
    let report = dry_run(&fixture.config("follower"), &[accept]);
    assert!(
        report.contains("\"promotion_receipt\":\"accepted_missing\""),
        "{report}"
    );
    assert_prepared(&host(&fixture.config("follower"), &[accept]));
}

// req: REP-003
/// A follower registration that never attached is live and refused with its
/// count and the `riffdb follower retire` remedy, every byte unchanged; after
/// `RetireFollower` the retired registration no longer refuses, and the dry
/// run counts it among the registrations the cut removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_registration_is_refused_and_a_retired_one_is_not() {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![0x71; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(201),
                target: Some(target.clone()),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registration receipt");
    };
    drop(client);
    stop(&mut primary);
    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "live_registrations",
    );
    assert!(
        text.contains(" registrations=1:") && text.contains("riffdb follower retire"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let retired = client
        .retire_follower(
            v1::RetireFollowerRequest {
                request_id: request_id(202),
                target: Some(target),
                registration_generation: registered.registration_generation,
            },
            &admin,
        )
        .await
        .unwrap();
    assert!(matches!(
        retired.result,
        Some(v1::retire_follower_response::Result::Receipt(_))
    ));
    drop(client);
    stop(&mut primary);
    let report = dry_run(&fixture.config("primary"), &[]);
    assert!(report.contains("\"retired_registrations\":1,"), "{report}");
    assert_prepared(&host(&fixture.config("primary"), &[]));
}

// req: REC-001
/// The maintenance fixture aborts the daemon right after an offline backup's
/// drain, leaving a non-terminal maintenance receipt and a store whose engine
/// needs repair after the crash. The host repairs nothing it keeps: it refuses
/// the open receipt, naming the old binary, with every byte unchanged. A
/// restart of the writer finishes the backup, and the store is then prepared.
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_maintenance_receipt_left_by_a_crash_is_refused() {
    use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
    use std::os::unix::process::ExitStatusExt as _;
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));
    let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-maintenance-fixture"))
        .unwrap()
        .clear_environment()
        .env("RIFFDB_TEST_MAINTENANCE_POINT", "drain")
        .unwrap()
        .arg("--config")
        .unwrap()
        .arg(fixture.config("primary"))
        .unwrap();
    let mut armed = ChildProcessController::spawn(&spec).unwrap();
    armed
        .wait_for_readiness("riffdbd-ready-v1\t", std::time::Duration::from_secs(60))
        .unwrap();
    let mut client = fixture.client("primary").await;
    workload::deploy(&mut client, &admin).await;
    let operation_id = request_id(146);
    let _ = client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: request_id(147),
                operation_id: operation_id.clone(),
                backup_name: "interrupted".into(),
            },
            &admin,
        )
        .await;
    let exit = armed
        .wait_for_exit(std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(
        exit.status.signal(),
        Some(6),
        "armed maintenance must abort"
    );
    drop(client);

    // The intake's ordinary repairing engine open may rewrite the crashed
    // database file's allocator state; decision 8's "nothing changed" is its
    // markers and logical content, and every other file's bytes.
    let database = fixture.database("primary");
    let mut original = snapshot(fixture.root());
    original.remove(&database);
    let rows = repaired_logical_content(&database);
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "open_maintenance_receipt",
    );
    assert!(text.contains("old binary"), "{text}");
    let mut after = snapshot(fixture.root());
    after.remove(&database);
    assert_same_bytes(&original, &after);
    assert!(
        rows == repaired_logical_content(&database),
        "logical content changed"
    );

    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            if let Ok(response) = client
                .get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id: riffdb_client_rust::generate_request_id()
                            .unwrap()
                            .into_bytes()
                            .to_vec(),
                        operation_id: operation_id.clone(),
                    },
                    &admin,
                )
                .await
                && let Some(v1::get_offline_maintenance_operation_response::Result::Found(found)) =
                    response.result
                && (found.phase == v1::OfflineMaintenancePhase::Succeeded as i32
                    || found.phase == v1::OfflineMaintenancePhase::FailedClosed as i32)
            {
                return found;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.phase,
        v1::OfflineMaintenancePhase::Succeeded as i32
    );
    drop(client);
    stop(&mut primary);
    assert_prepared(&host(&fixture.config("primary"), &[]));
}

// req: CVT-006
/// The archive's shipped frontier is read from its `CURRENT` manifest: a
/// primary whose archive collector confirmed every commit after its base
/// backup is not refused for its archive, nor for any source hold the archive
/// owner might have written, and is prepared.
#[cfg(feature = "test-fixtures")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drained_archive_is_not_refused() {
    use riffdb_client_rust::{
        AttemptBudget, BackupNameV1, CreateOfflineBackup, generate_offline_maintenance_operation_id,
    };
    use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
    use std::os::unix::fs::DirBuilderExt as _;
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (_, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    workload::deploy(&mut client, &admin).await;
    let metadata = workload::authority_with_seed(&mut client, &admin, 4).await;
    let baseline = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new("baseline").unwrap(),
    );
    client
        .create_offline_backup_with_retry(&baseline, AttemptBudget::new(1).unwrap(), &admin)
        .await
        .unwrap();
    let terminal = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            if let Ok(response) = client
                .get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id: riffdb_client_rust::generate_request_id()
                            .unwrap()
                            .into_bytes()
                            .to_vec(),
                        operation_id: baseline.operation_id().into_bytes().to_vec(),
                    },
                    &admin,
                )
                .await
                && let Some(v1::get_offline_maintenance_operation_response::Result::Found(found)) =
                    response.result
                && (found.phase == v1::OfflineMaintenancePhase::Succeeded as i32
                    || found.phase == v1::OfflineMaintenancePhase::FailedClosed as i32)
            {
                return found;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        terminal.phase,
        v1::OfflineMaintenancePhase::Succeeded as i32
    );
    drop(client);
    stop(&mut primary);

    let archive = fixture.root().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&archive).unwrap();
    let config = fixture.config("primary");
    let mut document = fs::read_to_string(&config).unwrap();
    document.push_str(&format!(
        "\n[[maintenance.archives]]\nname = 'daily'\npath = '{}'\nencryption = 'unencrypted'\nbackup = 'baseline'\n",
        archive.display()
    ));
    fs::write(&config, document).unwrap();
    let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-archive-fixture"))
        .unwrap()
        .clear_environment()
        .arg("--config")
        .unwrap()
        .arg(&config)
        .unwrap();
    let mut collecting = ChildProcessController::spawn(&spec).unwrap();
    collecting
        .wait_for_readiness("riffdbd-ready-v1\t", std::time::Duration::from_secs(60))
        .unwrap();
    let mut app = riffdb_ticketdesk::TicketDeskClient::new(
        fixture.application_client().await,
        metadata,
        AttemptBudget::new(2).unwrap(),
    );
    for index in 1..=3 {
        let created = app
            .create_organization(riffdb_ticketdesk::CreateOrganizationInput {
                organization_id: format!("018f0000-0000-7000-8000-0000000000{index:02}"),
                name: format!("archived {index}"),
                idempotency_key: format!("archived-{index}"),
            })
            .await
            .unwrap();
        assert_eq!(created.commit_sequence, Some(index));
    }
    for commit in [2, 3] {
        collecting
            .wait_for_readiness(
                &format!("riffdb-archive-collected-v1\tcommit={commit}"),
                std::time::Duration::from_secs(60),
            )
            .unwrap();
    }
    drop(app);
    stop(&mut collecting);
    assert!(archive.join("CURRENT").exists());
    let report = dry_run(&config, &[]);
    assert!(report.contains("\"outcome\":\"prepared\""), "{report}");
    assert_prepared(&host(&config, &[]));
}

// req: CVT-006, PRJ-004
/// The document board projection (`columnar_reads`' contract) is built while
/// configured, then left behind the tail while the daemon runs without it:
/// the host refuses the store with its lagging derived-provider checkpoints'
/// count, naming the
/// old binary's start or the projection's removal, and changes no byte. Once
/// the writer has run with the projection again it catches up, and the store
/// is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lagging_derived_provider_is_refused_until_it_catches_up() {
    use super::columnar_reads::{authority, deploy, nearest, scalar, write};
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let config = fixture.config("primary");
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    write(
        &mut client,
        &caller,
        70,
        0x11,
        "first",
        [1.0, 0.0, 0.0, 0.0],
    )
    .await;
    drop(client);
    stop(&mut primary);
    let plain = fs::read_to_string(&config).unwrap();
    fixture.configure_document_projection("primary");
    let projected = fs::read_to_string(&config).unwrap();
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    write(
        &mut client,
        &caller,
        71,
        0x11,
        "second",
        [0.0, 1.0, 0.0, 0.0],
    )
    .await;
    drop(client);
    stop(&mut primary);

    fs::write(&config, &plain).unwrap();
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let head = write(
        &mut client,
        &caller,
        72,
        0x11,
        "third",
        [0.0, 0.0, 1.0, 0.0],
    )
    .await;
    drop(client);
    stop(&mut primary);
    fs::write(&config, &projected).unwrap();
    let original = snapshot(fixture.root());
    // The board's two columnar providers each hold a checkpoint behind the
    // tail.
    let reason = "derived_provider_behind";
    let text = assert_refused(&host(&config, &[]), "intake", reason);
    assert!(
        text.contains(" providers=2:") && text.contains("or remove that provider"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    // The writer catches both providers up: each query waits causally for
    // the last commit, and a candidate generation the start began may still
    // be building when the daemon stops, so the remedy is repeated.
    let token = riffdb_types::CommitToken::new_scoped(
        lineage.database_id(),
        lineage.history_incarnation(),
        riffdb_types::CommitSequence::new(head).unwrap(),
    );
    for _ in 0..8 {
        primary = fixture.start("primary", None);
        let mut queries = fixture.application_client().await;
        scalar(&mut queries, &caller, token.clone()).await;
        nearest(&mut queries, &caller, module, head).await;
        drop(queries);
        stop(&mut primary);
        let scratch = tempfile::tempdir().unwrap();
        let output = host(
            &config,
            &[OsStr::new("--dry-run"), scratch.path().as_os_str()],
        );
        if output.status.success() {
            assert_prepared(&host(&config, &[]));
            return;
        }
        assert_refused(&output, "intake", reason);
    }
    panic!("the derived providers never caught up under their writer");
}
