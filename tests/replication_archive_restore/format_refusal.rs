//! `ADR-0404` Amendment 1: a backup another release wrote, met by an archive
//! replay, a recovery-mode restore, an archive worker or a retirement.
// req: AFC-016, AFC-009
use super::support::{Fixture, STARTUP_TIMEOUT, seed_primary, stop};
use super::{poll_until_terminal, terminal};
use riffdb_client_rust::{
    ArchiveNameV1, ArchiveRestoreStopV1, AttemptBudget, BackupNameV1, CallMetadata, ClientError,
    CreateOfflineBackup, OfflineMaintenanceReplacementConfirmation, RestoreArchivedBackup,
    RestoreOfflineBackup, RiffDbClient, generate_offline_maintenance_operation_id, v1,
};
use riffdb_storage_api::{
    AlphaFormatEpoch, DurableFormatIdentity, DurableFormatMarker, DurableFormatWriter,
    decode_durable_format_marker,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// One backup another release wrote, and the refusal it must produce.
pub(super) struct Foreign {
    pub(super) name: &'static str,
    retained: DurableFormatIdentity,
    action: v1::OfflineMaintenanceFormatAction,
    action_text: &'static str,
    fix: &'static str,
}

fn sibling(database: &Path, suffix: &str) -> PathBuf {
    let mut path = database.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

fn binary_identity(database: &Path) -> DurableFormatMarker {
    decode_durable_format_marker(&fs::read(sibling(database, ".riffdb-format-v2")).unwrap())
        .unwrap()
}

/// Writes a newer and an earlier backup of the stopped `database` into
/// `backups`, each carrying another release's format marker.
pub(super) fn foreign_backups(database: &Path, backups: &Path) -> [Foreign; 2] {
    let current = binary_identity(database);
    let binary = current.identity();
    let marker = |epoch: u32, writer: u32| {
        DurableFormatMarker::new(
            AlphaFormatEpoch::new(epoch).unwrap(),
            current.physical_layout_version(),
            current.min_reader_version(),
            DurableFormatWriter::new(writer),
        )
    };
    let build = riffdb_storage_api::BackupBuildMetadataV1::new(
        "0.4.0",
        "0123456789abcdef",
        "rustc",
        1,
        vec!["afc-016".to_owned()],
    )
    .unwrap();
    let cases = [
        Foreign {
            name: "newer",
            retained: marker(binary.epoch().get() + 1, 1).identity(),
            action: v1::OfflineMaintenanceFormatAction::UseNewerRelease,
            action_text: "use_newer_release",
            fix: "run_the_newer_release_that_wrote_this_database",
        },
        Foreign {
            name: "earlier",
            retained: marker(binary.epoch().get(), binary.writer().get() - 1).identity(),
            action: v1::OfflineMaintenanceFormatAction::CreateNewDatabase,
            action_text: "create_new_database",
            fix: "create_a_new_database_with_this_release",
        },
    ];
    fs::create_dir_all(backups).unwrap();
    for case in &cases {
        let retained = marker(case.retained.epoch().get(), case.retained.writer().get());
        riffdb_storage_redb::create_compatible_backup_fixture(
            database,
            &backups.join(case.name),
            &build,
            Some(retained),
        )
        .unwrap();
    }
    cases
}

/// Every file and directory under `root`, apart from the maintenance receipts
/// that record a refusal.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    if !root.exists() {
        return entries;
    }
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
            if relative.starts_with(".maintenance/receipts") {
                continue;
            }
            if fs::symlink_metadata(&path).unwrap().is_dir() {
                pending.push(path);
                entries.insert(relative, None);
            } else {
                entries.insert(relative, Some(fs::read(&path).unwrap()));
            }
        }
    }
    entries
}

fn assert_unchanged(
    what: &str,
    before: &BTreeMap<PathBuf, Option<Vec<u8>>>,
    after: &BTreeMap<PathBuf, Option<Vec<u8>>>,
) {
    let changed: Vec<String> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .map(|path| path.display().to_string())
        .collect();
    assert!(
        changed.is_empty(),
        "the refusal changed {what}: {changed:?}"
    );
}

/// The operation carries the unsupported-format class, both identities and
/// the action, and nothing else names a failure.
fn assert_refused(
    operation: &v1::OfflineMaintenanceOperation,
    case: &Foreign,
    binary: DurableFormatIdentity,
    archive: bool,
) {
    assert_eq!(
        operation.phase,
        v1::OfflineMaintenancePhase::FailedClosed as i32,
        "{}: {operation:?}",
        case.name
    );
    assert_eq!(
        operation.failure,
        v1::OfflineMaintenanceFailureClass::UnsupportedFormat as i32,
        "{}: {operation:?}",
        case.name
    );
    assert_eq!(
        operation.kind,
        v1::OfflineMaintenanceOperationKind::RestoreBackup as i32
    );
    let refusal = operation
        .format_refusal
        .as_ref()
        .unwrap_or_else(|| panic!("{}: no format_refusal: {operation:?}", case.name));
    assert_eq!(
        (
            refusal.retained_epoch,
            refusal.retained_writer,
            refusal.binary_epoch,
            refusal.binary_writer,
            refusal.action,
        ),
        (
            case.retained.epoch().get(),
            case.retained.writer().get(),
            binary.epoch().get(),
            binary.writer().get(),
            case.action as i32,
        ),
        "{}",
        case.name
    );
    assert_eq!(
        operation.archive_restore.is_some(),
        archive,
        "{operation:?}"
    );
}

pub(super) fn archive_binding(root: &Path, name: &str, backup: Option<&str>) -> String {
    let directory = root.join(format!("{name}-archive"));
    fs::create_dir_all(&directory).unwrap();
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let backup = backup.map_or_else(String::new, |backup| format!("backup = '{backup}'\n"));
    format!(
        "\n[[maintenance.archives]]\nname = '{name}'\npath = '{}'\nencryption = 'unencrypted'\n{backup}",
        directory.display()
    )
}

/// A seeded primary with an active contract, stopped, with its admin
/// credential and token.
async fn seeded(fixture: &Fixture) -> (CallMetadata, String) {
    let mut process = fixture.start("primary", None);
    stop(&mut process);
    let (_, admin, token) = seed_primary(&fixture.database("primary"));
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    super::workload::prepare(&mut client, &admin).await;
    drop(client);
    stop(&mut process);
    (admin, token)
}

fn archive_restore(name: &str) -> RestoreArchivedBackup {
    RestoreArchivedBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new(name).unwrap(),
        ArchiveNameV1::new("daily").unwrap(),
        ArchiveRestoreStopV1::LastArchived,
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    )
}

/// `ADR-0404` decision 4: archive replay over a backup another release wrote
/// is refused before anything is staged or replaced, and
/// `GetOfflineMaintenanceOperation` reports the class, both identities and the
/// action; the backup root and the archive are unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_replay_of_another_releases_backup_reports_the_unsupported_format() {
    archive_replay(false).await;
}

/// As above, through the CLI: `riffdb storage restore --archive` is accepted
/// and `riffdb backup operation` exits 1 with `RDB-FORMAT-0101`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real CLI binary; scripts/check-archive-cli runs this in ci-all"]
async fn cli_archive_restore_of_another_releases_backup_reports_the_unsupported_format() {
    archive_replay(true).await;
}

async fn archive_replay(use_cli: bool) {
    let fixture = Fixture::new();
    let (admin, token) = seeded(&fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
    let binary = binary_identity(&database).identity();
    let cases = foreign_backups(&database, &root.join("primary-backups"));
    let config = root.join("primary.toml");
    let original = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        original.clone() + &archive_binding(root, "daily", None),
    )
    .unwrap();
    let mut process = fixture.start("primary", None);
    let cli = use_cli.then(|| super::cli::Cli::new(root, &original, &token));
    for case in &cases {
        let backups = snapshot(&root.join("primary-backups"));
        let archive = snapshot(&root.join("daily-archive"));
        let mut client = fixture.client("primary").await;
        let id = match &cli {
            Some(cli) => cli.restore_named(case.name),
            None => {
                let restore = archive_restore(case.name);
                client
                    .restore_archived_backup_with_retry(
                        &restore,
                        AttemptBudget::new(1).unwrap(),
                        &admin,
                    )
                    .await
                    .unwrap();
                restore.operation_id()
            }
        };
        let operation = poll_until_terminal(&mut client, id, &admin).await;
        assert_refused(&operation, case, binary, true);
        if let Some(cli) = &cli {
            cli.format_refusal(id, case.retained, binary, case.action_text, case.fix);
        }
        assert_unchanged(
            "the backup root",
            &backups,
            &snapshot(&root.join("primary-backups")),
        );
        assert_unchanged(
            "the archive",
            &archive,
            &snapshot(&root.join("daily-archive")),
        );
    }
    stop(&mut process);
}

/// Waits until the recovery listener admits restores: before admission a
/// route answers `storage_unavailable` without reading the credential, after
/// it a restore without a credential is refused as unauthenticated. The probe
/// starts nothing.
async fn recovery_admitted(fixture: &Fixture) {
    let probe = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new("baseline").unwrap(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    let anonymous = CallMetadata::default();
    let answer = recovery_answer(fixture, async |client: &mut RiffDbClient| {
        loop {
            match client
                .restore_offline_backup_with_retry(
                    &probe,
                    AttemptBudget::new(1).unwrap(),
                    &anonymous,
                )
                .await
            {
                Err(ClientError::Public(error))
                    if error.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable =>
                {
                    tokio::task::yield_now().await;
                }
                answer => return answer,
            }
        }
    })
    .await;
    assert!(
        matches!(
            &answer,
            Err(ClientError::DetailsFree(
                riffdb_client_rust::DetailsFreeStatus::Unauthenticated
            ))
        ),
        "recovery admission probe: {answer:?}"
    );
}

/// Sends one recovery-mode request until the recovery listener answers it.
async fn recovery_answer<T, F>(fixture: &Fixture, mut call: F) -> Result<T, ClientError>
where
    F: AsyncFnMut(&mut RiffDbClient) -> Result<T, ClientError>,
{
    tokio::time::timeout(STARTUP_TIMEOUT, async {
        loop {
            let Ok(mut client) =
                RiffDbClient::connect_verified_tls(&fixture.tls_config("primary")).await
            else {
                tokio::task::yield_now().await;
                continue;
            };
            match call(&mut client).await {
                Err(
                    ClientError::ConnectionFailure
                    | ClientError::Tls(_)
                    | ClientError::DetailsFree(
                        riffdb_client_rust::DetailsFreeStatus::TransportUnavailable,
                    ),
                ) => {
                    tokio::task::yield_now().await;
                }
                answer => return answer,
            }
        }
    })
    .await
    .expect("the recovery listener did not answer")
}

/// Amendment 1 decision 2: in recovery mode a restore and an archive restore
/// of a backup another release wrote report the refusal with both identities
/// and the remedy, never as unavailable or as an authorization failure;
/// nothing is staged or replaced, and recovery stays open, so a restore of
/// this release's backup still recovers the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_mode_restore_of_another_releases_backup_reports_the_unsupported_format() {
    recovery(false).await;
}

/// As above, through the CLI, which exits 1 with `RDB-FORMAT-0101`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real CLI binary; scripts/check-archive-cli runs this in ci-all"]
async fn cli_archive_restore_in_recovery_mode_reports_the_unsupported_format() {
    recovery(true).await;
}

async fn recovery(use_cli: bool) {
    let fixture = Fixture::new();
    let (admin, token) = seeded(&fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
    let binary = binary_identity(&database).identity();
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let baseline = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new("baseline").unwrap(),
    );
    client
        .create_offline_backup_with_retry(&baseline, AttemptBudget::new(1).unwrap(), &admin)
        .await
        .unwrap();
    terminal(&mut client, baseline.operation_id(), &admin).await;
    drop(client);
    stop(&mut process);
    let cases = foreign_backups(&database, &root.join("primary-backups"));
    let config = root.join("primary.toml");
    let original = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        original.clone() + &archive_binding(root, "daily", None),
    )
    .unwrap();
    // The lost store sends the daemon into recovery mode.
    fs::remove_file(&database).unwrap();
    let mut process = fixture.spawn("primary", None);
    recovery_admitted(&fixture).await;
    let cli = use_cli.then(|| super::cli::Cli::new(root, &original, &token));
    for case in &cases {
        for archive in [false, true] {
            let backups = snapshot(&root.join("primary-backups"));
            let daily = snapshot(&root.join("daily-archive"));
            let operation = if archive {
                let restore = archive_restore(case.name);
                recovery_answer(&fixture, async |client: &mut RiffDbClient| {
                    client
                        .restore_archived_backup_with_retry(
                            &restore,
                            AttemptBudget::new(1).unwrap(),
                            &admin,
                        )
                        .await
                        .map(|response| (response.disposition, response.operation))
                })
                .await
            } else {
                let restore = RestoreOfflineBackup::new(
                    generate_offline_maintenance_operation_id().unwrap(),
                    BackupNameV1::new(case.name).unwrap(),
                    OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
                );
                recovery_answer(&fixture, async |client: &mut RiffDbClient| {
                    client
                        .restore_offline_backup_with_retry(
                            &restore,
                            AttemptBudget::new(1).unwrap(),
                            &admin,
                        )
                        .await
                        .map(|response| (response.disposition, response.operation))
                })
                .await
            };
            let (disposition, operation) = operation
                .unwrap_or_else(|error| panic!("{} (archive {archive}): {error:?}", case.name));
            assert_eq!(
                disposition,
                v1::OfflineMaintenanceStartDisposition::Terminal as i32
            );
            assert_refused(&operation.unwrap(), case, binary, archive);
            if let Some(cli) = &cli {
                cli.recovery_format_refusal(
                    case.name,
                    archive,
                    case.retained,
                    binary,
                    case.action_text,
                    case.fix,
                );
            }
            assert!(!database.exists(), "the refusal replaced the target");
            assert_unchanged(
                "the backup root",
                &backups,
                &snapshot(&root.join("primary-backups")),
            );
            assert_unchanged(
                "the archive",
                &daily,
                &snapshot(&root.join("daily-archive")),
            );
        }
    }
    // Recovery stayed open: this release's backup still recovers the store.
    let restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new("baseline").unwrap(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    recovery_answer(&fixture, async |client: &mut RiffDbClient| {
        client
            .restore_offline_backup_with_retry(&restore, AttemptBudget::new(1).unwrap(), &admin)
            .await
    })
    .await
    .unwrap();
    process
        .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
        .unwrap();
    stop(&mut process);
}

/// Amendment 1 decision 1: an archive worker whose backup another release
/// wrote stops extending the archive and changes nothing in it, and exactly
/// one `RDB-LOG-0004` record carries `RDB-FORMAT-0101`, both identities, the
/// action and the fix token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_worker_over_another_releases_backup_stops_and_logs_the_refusal() {
    use std::io::{BufRead as _, BufReader};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;

    let fixture = Fixture::new();
    let _ = seeded(&fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
    let binary = binary_identity(&database).identity();
    let [newer, _] = foreign_backups(&database, &root.join("primary-backups"));
    let config = root.join("primary.toml");
    let original = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        original + &archive_binding(root, "extended", Some(newer.name)),
    )
    .unwrap();
    let archive = snapshot(&root.join("extended-archive"));
    let backups = snapshot(&root.join("primary-backups"));

    let mut daemon = Command::new(env!("CARGO_BIN_EXE_riffdbd"))
        .env_clear()
        .arg("--config")
        .arg(&config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (lines, received) = mpsc::channel::<String>();
    let stdout = BufReader::new(daemon.stdout.take().unwrap());
    let stdout_lines = lines.clone();
    let stdout_reader = std::thread::spawn(move || {
        for line in stdout.lines().map_while(Result::ok) {
            let _ = stdout_lines.send(line);
        }
    });
    let stderr = BufReader::new(daemon.stderr.take().unwrap());
    let stderr_reader = std::thread::spawn(move || {
        for line in stderr.lines().map_while(Result::ok) {
            let _ = lines.send(line);
        }
    });
    let mut seen = Vec::new();
    let mut next_matching = |needle: &str| {
        let deadline = std::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            match received.recv_timeout(left) {
                Ok(line) if line.contains(needle) => {
                    seen.push(line.clone());
                    return line;
                }
                Ok(line) => seen.push(line),
                Err(_) => panic!("no {needle:?} line: {seen:#?}"),
            }
        }
    };
    next_matching("riffdbd-ready-v1\t");
    let event = next_matching("RDB-LOG-0004");
    let identity = |identity: DurableFormatIdentity| {
        format!(
            "alpha-{}.{}",
            identity.epoch().get(),
            identity.writer().get()
        )
    };
    for needle in [
        r#""archive":"extended""#.to_owned(),
        r#""code":"RDB-FORMAT-0101""#.to_owned(),
        r#""reason":"unsupported_format""#.to_owned(),
        format!(r#""retained":"{}""#, identity(newer.retained)),
        format!(r#""binary":"{}""#, identity(binary)),
        format!(r#""action":"{}""#, newer.action_text),
        format!(r#""fix":"{}""#, newer.fix),
    ] {
        assert!(event.contains(&needle), "missing {needle}: {event}");
    }
    assert!(
        !event.contains(&root.display().to_string()),
        "the record names a path: {event}"
    );

    assert_unchanged(
        "the archive",
        &archive,
        &snapshot(&root.join("extended-archive")),
    );
    assert_unchanged(
        "the backup root",
        &backups,
        &snapshot(&root.join("primary-backups")),
    );

    drop(daemon.stdin.take());
    let _ = daemon.kill();
    let _ = daemon.wait();
    stdout_reader.join().unwrap();
    stderr_reader.join().unwrap();
    seen.extend(received.try_iter());
    let records: Vec<&String> = seen
        .iter()
        .filter(|line| line.contains("RDB-LOG-0004") || line.contains("RDB-LOG-0301"))
        .collect();
    assert_eq!(records.len(), 1, "exactly one failure record: {records:#?}");
}

/// Amendment 1 limits the refusal to restore (decision 4 of `ADR-0404`
/// names restore, archive replay and extension): retiring a backup another
/// release overwrote keeps the integrity failure it always had, never the
/// restore's unsupported-format refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retiring_another_releases_backup_keeps_its_integrity_failure() {
    let fixture = Fixture::new();
    let (admin, _) = seeded(&fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
    let staging = root.join("foreign-backups");
    let [newer, _] = foreign_backups(&database, &staging);
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let create = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new("newer").unwrap(),
    );
    client
        .create_offline_backup_with_retry(&create, AttemptBudget::new(1).unwrap(), &admin)
        .await
        .unwrap();
    terminal(&mut client, create.operation_id(), &admin).await;
    // Another release's bytes now stand under the recorded backup name; a
    // daemon would refuse to start over them, so they replace it while it runs.
    fs::remove_dir_all(root.join("primary-backups").join(newer.name)).unwrap();
    fs::rename(
        staging.join(newer.name),
        root.join("primary-backups").join(newer.name),
    )
    .unwrap();
    let retire = riffdb_client_rust::RetireOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new(newer.name).unwrap(),
    );
    match client
        .retire_offline_backup_with_retry(&retire, AttemptBudget::new(1).unwrap(), &admin)
        .await
    {
        Err(ClientError::Public(error)) => assert_eq!(
            error.kind(),
            riffdb_errors::PublicErrorKind::InternalDefect,
            "{error:?}"
        ),
        other => panic!("retirement of another release's backup: {other:?}"),
    }
    drop(client);
    let _ = process.kill(STARTUP_TIMEOUT);
}
