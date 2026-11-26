//! Conversion intake refusals of `riffdbd --convert-storage` (`ADR-0384`
//! decision 8, WP-969) over replication and maintenance states only a running
//! cluster reaches. Every store is written by the pinned previous main build
//! (epoch 2, writer 2, catalog V2, `scripts/build-previous-binaries`): its
//! `riffdbd`, or that commit's test-fixture daemons where a state needs a
//! deterministic abort or observation hook, which v0.2.5 has no pinned build
//! of. v0.2.5-written attached, fenced and promoted stores are converted in
//! `tests/storage_recovery/online_migration_cutover_matrix.rs`.
// req: CVT-006
use super::conversion_host_cli::{
    assert_converted, assert_refused, assert_same_bytes, convert, repaired_logical_content,
    snapshot, stderr, stdout,
};
use super::previous_binaries::{Pinned, bootstrap_administrator};
use super::{primary_fence, proxy, support::*, workload};
use riffdb_client_rust::{CallMetadata, v1};
use riffdb_storage_api::ChangelogLineageV3;
use riffdb_testkit_server::process::ChildProcessController;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

const RIFFDBD: &str = env!("CARGO_BIN_EXE_riffdbd");

fn previous_main() -> PathBuf {
    Pinned::PreviousMain.binary()
}

/// Starts the pinned previous main build as `name`.
fn start_previous(fixture: &Fixture, name: &str, mode: Option<&str>) -> ChildProcessController {
    fixture.start_binary(&previous_main(), name, mode)
}

/// The lineage of the cleanly stopped store at `database`.
fn lineage_of(database: &Path) -> ChangelogLineageV3 {
    use redb::{ReadableDatabase as _, TableDefinition};
    let key = riffdb_storage_api::AuthoritativeNamespaceV1::ChangelogHistoryState
        .metadata_key()
        .unwrap();
    let engine = redb::Builder::new().open_read_only(database).unwrap();
    let read = engine.begin_read().unwrap();
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    let row = meta.get(key).unwrap().unwrap();
    riffdb_storage_api::decode_changelog_history_state_v3(row.value())
        .unwrap()
        .value()
        .lineage()
}

/// A primary the pinned previous main build initialized and serves, with
/// its first capability bootstrapped over the public API.
async fn previous_primary(
    fixture: &Fixture,
) -> (ChildProcessController, ChangelogLineageV3, CallMetadata) {
    let mut primary = start_previous(fixture, "primary", None);
    stop(&mut primary);
    let lineage = lineage_of(&fixture.database("primary"));
    let primary = start_previous(fixture, "primary", None);
    let mut client = fixture.client("primary").await;
    let admin = bootstrap_administrator(&mut client, fixture.root(), "replication-process-test")
        .await
        .metadata;
    (primary, lineage, admin)
}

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

/// Both pinned binaries, started as the follower configuration requires,
/// refuse the promoted store at start-up as an incompatible format, and no
/// row changes. The previous main build refuses either at its durable-format
/// preflight or, earlier, when its maintenance owner reconciles the
/// converted promotion ledger.
fn assert_refused_by_pinned_binaries(config: &Path, database: &Path) {
    for pinned in [Pinned::V025, Pinned::PreviousMain] {
        let content = repaired_logical_content(database);
        let text = super::previous_binaries::start_refused_with(
            &pinned.binary(),
            config,
            &["--mode", "follower"],
        );
        assert!(
            text.contains("RDB-LOG-0004") && !text.contains("RDB-CONFIG-0001"),
            "{pinned:?}: {text}"
        );
        if pinned == Pinned::PreviousMain {
            assert!(
                text.contains("RDB-FORMAT-0101")
                    || text.contains("\"class\":\"IncompatibleFormat\""),
                "{pinned:?}: {text}"
            );
        }
        assert!(repaired_logical_content(database) == content, "{pinned:?}");
    }
}

fn dry_run(config: &Path, extra: &[&OsStr]) -> String {
    let scratch = tempfile::tempdir().unwrap();
    let mut arguments = vec![OsStr::new("--dry-run"), scratch.path().as_os_str()];
    arguments.extend_from_slice(extra);
    let output = host(config, &arguments);
    assert!(output.status.success(), "{}", stderr(&output));
    stdout(&output)
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: REP-002, REP-003
/// An unregistered follower attached over the replication stream and applied
/// its frames. The host refuses the follower's store as an attached follower,
/// naming bootstrap from the converted primary, and the primary's, which keeps
/// the stream's legacy source hold, as holding one legacy hold, naming
/// `riffdb follower retire`; every byte of both stores is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn an_attached_follower_and_its_primarys_legacy_hold_are_refused() {
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    fixture.configure_follower(lineage, &replication);
    workload::deploy(&mut client, &admin).await;
    let mut follower = start_previous(&fixture, "follower", Some("follower"));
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

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: REP-003
/// A follower registration that never attached is live and refused with its
/// count and the `riffdb follower retire` remedy, every byte unchanged; after
/// `RetireFollower` the retired registration no longer refuses, and the dry
/// run counts it among the registrations the cut removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_live_registration_is_refused_and_a_retired_one_is_not() {
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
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

    primary = start_previous(&fixture, "primary", None);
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
    assert_converted(&host(&fixture.config("primary"), &[]));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: REP-005, REC-001, PRT-006, PRT-007
/// A registered follower attached and its primary was fenced, all by the
/// pinned previous main build; the follower's public live promotion was
/// interrupted once its attempt was durable, and the host refuses that store
/// as an attached follower. A retry in the previous build's recovery mode
/// aborts right after its cutover commits, after a request of the same
/// operation that the retry host does not admit was denied: the host refuses
/// the promoted store as an unresolved promotion, naming the old binary's
/// retry, since a denied attempt decides nothing. The next retry of the same
/// operation succeeds, which resolves the earlier attempts that build leaves
/// open (`ADR-0384` decision 8): the host refuses the fenced primary as fenced, and the dry run joins the promoted store's record to the
/// succeeded receipt. With the receipt gone the host refuses it as missing
/// unless the operator accepts that with `--accept-missing-promotion-receipt`,
/// and then converts it, retiring the promotion after the cut as the dry run
/// predicted (`ADR-0384` decision 12); the joined dry run retires it too.
/// No refusal changes logical content or any other file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn fenced_and_promoted_stores_are_refused_until_their_receipts_resolve() {
    use riffdb_client_rust::BearerCredential;
    use riffdb_testkit_server::process::ChildProcessSpec;
    use std::os::unix::process::ExitStatusExt as _;
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    let fence_token = primary_fence::create_fence_capability(&mut client, &admin).await;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(220),
                target: Some(target.clone()),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("registered follower");
    };
    let relay = proxy::Proxy::start(fixture.channel("primary").await).await;
    let attached = relay.observe_attached_frame();
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    let mut follower = start_previous(&fixture, "follower", Some("follower"));
    tokio::time::timeout(std::time::Duration::from_secs(30), attached)
        .await
        .unwrap()
        .unwrap();
    let fenced = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(221),
                operation_id: request_id(222),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &CallMetadata::authenticated(BearerCredential::new(&fence_token).unwrap()),
        )
        .await
        .unwrap();
    assert!(matches!(
        fenced.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    drop(client);
    let request = |seed| v1::PromoteFollowerRequest {
        request_id: request_id(seed),
        operation_id: request_id(223),
        fence_operation_id: request_id(222),
        target: Some(target.clone()),
        registration_generation: registered.registration_generation,
        lossless_switchover: false,
    };

    // The relay holds the live promotion's fence proof, which it requests
    // only after its attempt is durable; the follower is killed there, so the
    // promotion is interrupted and its receipt is not terminal.
    let (held, release) = relay.hold_fence_evidence();
    let mut promoting = fixture.client("follower").await;
    let (first, caller) = (request(224), admin.clone());
    let interrupted = tokio::spawn(async move { promoting.promote_follower(first, &caller).await });
    tokio::time::timeout(std::time::Duration::from_secs(30), held)
        .await
        .unwrap()
        .unwrap();
    let receipts = fixture
        .root()
        .join("follower-backups")
        .join(".maintenance")
        .join("replication_promotion");
    let receipt_files = |receipts: &Path| {
        fs::read_dir(receipts).map_or(0, |entries| {
            entries
                .filter(|entry| {
                    entry
                        .as_ref()
                        .unwrap()
                        .path()
                        .to_string_lossy()
                        .ends_with(".receipt-v1")
                })
                .count()
        })
    };
    assert_eq!(receipt_files(&receipts), 1);
    follower.kill(std::time::Duration::from_secs(30)).unwrap();
    assert!(interrupted.await.unwrap().is_err());
    drop(release);
    relay.shutdown().await;

    // Before its cutover the interrupted store is still an attached follower.
    // The killed follower's engine needs repair, which the intake's ordinary
    // repairing open may write; its logical content and every other file stay.
    let database = fixture.database("follower");
    let unchanged_but_the_engine = |refusal: &str| {
        let mut original = snapshot(fixture.root());
        original.remove(&database);
        let rows = repaired_logical_content(&database);
        let text = assert_refused(&host(&fixture.config("follower"), &[]), "intake", refusal);
        let mut after = snapshot(fixture.root());
        after.remove(&database);
        assert_same_bytes(&original, &after);
        assert!(
            rows == repaired_logical_content(&database),
            "logical content changed"
        );
        text
    };
    unchanged_but_the_engine("attached_follower");

    // The previous main build restarts the follower in its restricted retry
    // mode against the real primary. A retry of the same operation that
    // aborts right after its cutover commits leaves a promoted store whose
    // receipt is not terminal.
    fixture.configure_follower(lineage, &replication);
    let retry = |abort: bool| {
        let spec = ChildProcessSpec::new(
            Pinned::PreviousMain.fixture("riffdbd-promotion-recovery-fixture"),
        )
        .unwrap()
        .clear_environment();
        let spec = if abort {
            spec.env("RIFFDB_PROMOTION_ABORT", "cutover-committed")
                .unwrap()
        } else {
            spec
        };
        let spec = spec
            .arg("--config")
            .unwrap()
            .arg(fixture.config("follower"))
            .unwrap()
            .arg("--mode")
            .unwrap()
            .arg("follower")
            .unwrap();
        let process = ChildProcessController::spawn(&spec).unwrap();
        let readiness = process
            .wait_for_readiness("riffdb", std::time::Duration::from_secs(60))
            .unwrap();
        (process, readiness)
    };
    let (mut aborted, _) = retry(true);
    let mut promoting = fixture.client("follower").await;
    // The retry host admits only the frozen request: another request of the
    // same operation is denied, and its receipt records the denial. A denied
    // attempt decides nothing, so it resolves no open sibling.
    let mut denied = request(230);
    denied.lossless_switchover = true;
    assert!(promoting.promote_follower(denied, &admin).await.is_err());
    assert_eq!(receipt_files(&receipts), 2);
    assert!(
        promoting
            .promote_follower(request(225), &admin)
            .await
            .is_err(),
        "an aborted cutover cannot claim a completed handoff"
    );
    drop(promoting);
    let exit = aborted
        .wait_for_exit(std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(exit.status.signal(), Some(6), "the cutover boundary aborts");

    let text = unchanged_but_the_engine("unresolved_promotion");
    assert!(
        text.contains("retry that operation with the old binary"),
        "{text}"
    );

    // The exact retry completes the promotion and serves the new lineage. Its
    // succeeded receipt resolves the operation's earlier attempts, which the
    // previous build leaves open (`ADR-0384` decision 8).
    let (mut promoted, readiness) = retry(false);
    let mut promoting = fixture.client("follower").await;
    let receipt = promoting
        .promote_follower(request(226), &admin)
        .await
        .unwrap()
        .receipt
        .unwrap();
    assert_eq!(
        receipt.history_incarnation,
        lineage.history_incarnation() + 1
    );
    if !readiness.starts_with("riffdbd-ready-v1\t") {
        promoted
            .wait_for_readiness("riffdbd-ready-v1\t", std::time::Duration::from_secs(60))
            .unwrap();
    }
    drop(promoting);
    stop(&mut promoted);
    stop(&mut primary);

    let original = snapshot(fixture.root());
    let text = assert_refused(
        &host(&fixture.config("primary"), &[]),
        "intake",
        "fenced_store",
    );
    assert!(!text.is_empty());
    assert_same_bytes(&original, &snapshot(fixture.root()));

    let report = dry_run(&fixture.config("follower"), &[]);
    assert!(
        report.contains("\"promotion_receipt\":\"joined\""),
        "{report}"
    );
    // PRT-006: the copy's run retires the joined promotion after the cut.
    assert!(!report.contains("\"retirement\":null"), "{report}");

    let mut removed = 0;
    for entry in fs::read_dir(&receipts).unwrap() {
        let path = entry.unwrap().path();
        if path.to_string_lossy().ends_with(".receipt-v1") {
            fs::remove_file(path).unwrap();
            removed += 1;
        }
    }
    assert_eq!(removed, 3);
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
    let retirement = |report: &str| {
        report
            .split("\"retirement\":")
            .nth(1)
            .and_then(|rest| rest.split('}').next())
            .unwrap()
            .to_owned()
    };
    let predicted = retirement(&report);
    assert_ne!(predicted, "null", "{report}");
    // PRT-006, PRT-007: the real run is cut right after the retirement
    // commits, before the receipt-loss acknowledgement is written; the crash
    // leaves the engine to repair. Running the same command again repairs it,
    // keeps the committed retirement and writes the acknowledgement the
    // retirement's accepted-missing evidence requires.
    let acknowledgement = fixture
        .root()
        .join("follower-backups/.maintenance/promotion-receipt-loss-acknowledgement.v1");
    // The abort hooks exist only in test-fixture builds.
    #[cfg(feature = "test-fixtures")]
    {
        let output = convert(
            Path::new(RIFFDBD),
            &fixture.config("follower"),
            &[accept, OsStr::new("--mode"), OsStr::new("follower")],
            &[("RIFFDB_PROMOTION_RETIREMENT_CRASH_EDGE", "committed")],
        );
        assert!(
            !output.status.success() && stdout(&output).is_empty(),
            "{}",
            stderr(&output)
        );
        assert!(!acknowledgement.exists());
        assert_refused_by_pinned_binaries(
            &fixture.config("follower"),
            &fixture.database("follower"),
        );
    }
    assert_converted(&host(&fixture.config("follower"), &[accept]));
    let acknowledged = fs::read(&acknowledgement).unwrap();
    assert_eq!(&acknowledged[..9], b"RIFF_PRA1");
    // A rerun cut at the host's last edge, after the retirement and its
    // acknowledgement, leaves a store both pinned binaries refuse.
    #[cfg(feature = "test-fixtures")]
    {
        let output = convert(
            Path::new(env!("CARGO_BIN_EXE_riffdbd-storage-conversion-fixture")),
            &fixture.config("follower"),
            &[OsStr::new("--mode"), OsStr::new("follower")],
            &[
                ("RIFFDB_TEST_CONVERSION_REGISTRY", "production"),
                ("RIFFDB_TEST_CONVERSION_CUT", "promotion-retired"),
            ],
        );
        assert!(
            !output.status.success() && stdout(&output).is_empty(),
            "{}",
            stderr(&output)
        );
        assert_refused_by_pinned_binaries(
            &fixture.config("follower"),
            &fixture.database("follower"),
        );
    }
    // The real run retired the promotion as the dry run predicted, and a
    // rerun of the converted store, which no longer needs the acceptance,
    // finds the same retirement and acknowledgement and changes nothing.
    let follower = fixture.database("follower");
    let converted = repaired_logical_content(&follower);
    assert_converted(&host(&fixture.config("follower"), &[]));
    assert_eq!(
        retirement(&dry_run(&fixture.config("follower"), &[])),
        predicted
    );
    assert!(converted == repaired_logical_content(&follower));
    assert_eq!(fs::read(&acknowledgement).unwrap(), acknowledged);
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: REC-001
/// The maintenance fixture aborts the daemon right after an offline backup's
/// drain, leaving a non-terminal maintenance receipt and a store whose engine
/// needs repair after the crash. The host repairs nothing it keeps: it refuses
/// the open receipt, naming the old binary, with every byte unchanged. A
/// restart of the writer finishes the backup, and the store is then prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn an_open_maintenance_receipt_left_by_a_crash_is_refused() {
    use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
    use std::os::unix::process::ExitStatusExt as _;
    let fixture = Fixture::new();
    let (mut primary, _, admin) = previous_primary(&fixture).await;
    stop(&mut primary);
    let spec = ChildProcessSpec::new(Pinned::PreviousMain.fixture("riffdbd-maintenance-fixture"))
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

    primary = start_previous(&fixture, "primary", None);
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
    assert_converted(&host(&fixture.config("primary"), &[]));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006
/// The archive's shipped frontier is read from its `CURRENT` manifest: a
/// primary whose archive collector confirmed every commit after its base
/// backup is not refused for its archive, nor for any source hold the archive
/// owner might have written, and is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_drained_archive_is_not_refused() {
    use riffdb_client_rust::{
        AttemptBudget, BackupNameV1, CreateOfflineBackup, generate_offline_maintenance_operation_id,
    };
    use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
    use std::os::unix::fs::DirBuilderExt as _;
    let fixture = Fixture::new();
    let (mut primary, _, admin) = previous_primary(&fixture).await;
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
    let spec = ChildProcessSpec::new(Pinned::PreviousMain.fixture("riffdbd-archive-fixture"))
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
    assert!(report.contains("\"outcome\":\"converted\""), "{report}");
    assert_converted(&host(&config, &[]));
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, PRJ-004
/// The document board projection (`columnar_reads`' contract) is built while
/// configured, then left behind the tail while the daemon runs without it:
/// the host refuses the store with its lagging derived-provider checkpoints'
/// count, naming the
/// old binary's start or the projection's removal, and changes no byte. Once
/// the writer has run with the projection again it catches up, and the store
/// is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_lagging_derived_provider_is_refused_until_it_catches_up() {
    use super::columnar_reads::{authority, deploy, nearest, scalar, write};
    let fixture = Fixture::new();
    let (mut primary, lineage, admin) = previous_primary(&fixture).await;
    let config = fixture.config("primary");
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
    primary = start_previous(&fixture, "primary", None);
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
    primary = start_previous(&fixture, "primary", None);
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
        text.contains(" providers=2:") && text.contains("with that provider configured"),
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
        primary = start_previous(&fixture, "primary", None);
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
            assert_converted(&host(&config, &[]));
            return;
        }
        assert_refused(&output, "intake", reason);
    }
    panic!("the derived providers never caught up under their writer");
}

const BUDGET_PROJECTION_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");

/// Deploys the budget contract (one `BudgetUtilizationDaily` projection,
/// projection 1), creates a writer that may invoke its commands and query the
/// projection, and commits the budget the allocations draw on.
async fn budget_projection_writer(
    client: &mut riffdb_client_rust::RiffDbClient,
    admin: &CallMetadata,
) -> CallMetadata {
    use riffdb_client_rust::generated::legal_spend::{Amount, CONTRACT_LINEAGE, CreateBudget};
    use riffdb_client_rust::{AttemptBudget, BearerCredential, generate_request_id};
    use v1::capability_permission::Permission;
    let request_id = || generate_request_id().unwrap().into_bytes().to_vec();
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(),
                source: BUDGET_PROJECTION_CONTRACT.into(),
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
    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.into(),
        stable_id,
    };
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(9).as_bytes().to_vec(),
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
    client
        .execute_generated(
            &CreateBudget {
                idempotency_key: "projection-base".into(),
                organization_id: [0x31; 16],
                fiscal_year: 2027,
                approved_amount: Amount::from_minor_units(1_000_000).unwrap(),
            },
            AttemptBudget::new(1).unwrap(),
            &writer,
        )
        .await
        .unwrap();
    writer
}

/// Commits one allocation, whose event the projection aggregates, and waits
/// until the projection has applied it. Returns its commit sequence.
async fn allocate_projected(
    client: &mut riffdb_client_rust::RiffDbClient,
    writer: &CallMetadata,
    index: u64,
) -> u64 {
    use riffdb_client_rust::generated::legal_spend::{AllocateBudget, Amount};
    use riffdb_client_rust::{AttemptBudget, generate_request_id};
    let sequence = client
        .execute_generated(
            &AllocateBudget {
                idempotency_key: format!("projection-allocate-{index}"),
                organization_id: [0x31; 16],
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
        .commit_sequence;
    let started = std::time::Instant::now();
    loop {
        let result = client
            .query_projection(
                v1::QueryProjectionRequest {
                    request_id: generate_request_id().unwrap().into_bytes().to_vec(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    projection_id: 1,
                    leading_components: Vec::new(),
                    required_sequence: Some(sequence),
                    wait_nanos: 5_000_000_000,
                    page: Some(v1::PageRequest {
                        limit: Some(10),
                        cursor: None,
                    }),
                },
                writer,
            )
            .await
            .unwrap()
            .result
            .expect("projection query result");
        match result {
            v1::query_projection_response::Result::Ready(_) => return sequence,
            v1::query_projection_response::Result::WaitTimedOut(_) => assert!(
                started.elapsed() < std::time::Duration::from_secs(60),
                "the projection never applied through {sequence}"
            ),
            other => panic!("the projection was not served at {sequence}: {other:?}"),
        }
    }
}

#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
// req: CVT-006, PRJ-004
/// The budget contract's projection applies the first allocation; its
/// `<database>.derived` sidecar is then put back to that copy after two more
/// allocations, as a writer killed before the sidecar caught up leaves it. The
/// host refuses the store with one lagging projection, naming the old
/// binary's `riffdb retention projection-detach`, and changes no byte. Once
/// the old CLI detaches the projection from the retention minimum, the host
/// skips it as retention does, and the store is prepared.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "ADR-0399: conversion/upgrade path removed by WP-998"]
async fn a_lagging_projection_is_refused_until_it_is_detached() {
    let fixture = Fixture::new();
    let (mut primary, _, admin) = previous_primary(&fixture).await;
    let config = fixture.config("primary");
    let mut client = fixture.client("primary").await;
    let writer = budget_projection_writer(&mut client, &admin).await;
    allocate_projected(&mut client, &writer, 0).await;
    drop(client);
    stop(&mut primary);
    let mut sidecar = fixture.database("primary").into_os_string();
    sidecar.push(".derived");
    let sidecar = PathBuf::from(sidecar);
    let behind = fs::read(&sidecar).expect("the projection keeps a derived sidecar");

    primary = start_previous(&fixture, "primary", None);
    let mut client = fixture.client("primary").await;
    for index in 1..3 {
        allocate_projected(&mut client, &writer, index).await;
    }
    drop(client);
    stop(&mut primary);
    fs::write(&sidecar, behind).unwrap();

    let original = snapshot(fixture.root());
    let text = assert_refused(&host(&config, &[]), "intake", "projection_behind");
    assert!(
        text.contains(" projections=1:") && text.contains("riffdb retention projection-detach"),
        "{text}"
    );
    assert_same_bytes(&original, &snapshot(fixture.root()));

    let detached = std::process::Command::new(Pinned::PreviousMain.cli())
        .args(["retention", "projection-detach", "--database-path"])
        .arg(fixture.database("primary"))
        .args([
            "--projection-id",
            "1",
            "--reason",
            "the conversion deletes its catch-up history",
        ])
        .output()
        .unwrap();
    assert!(detached.status.success(), "{}", stderr(&detached));
    assert_converted(&host(&config, &[]));
}
