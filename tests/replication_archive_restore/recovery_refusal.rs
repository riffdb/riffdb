//! `ADR-0404` Amendment 2: in recovery mode a restore or archive restore of a
//! backup another release wrote is authorized first. An authorized one is
//! refused with a durable receipt; one no authority can authorize receives the
//! uniform denial a missing backup name receives, writes nothing, and is
//! logged once.
// req: AFC-016, AFC-009
use super::format_refusal::{
    DaemonLines, Foreign, archive_binding, archive_restore, assert_refused, assert_unchanged,
    binary_identity, foreign_backups, recovery_admitted, recovery_answer, seeded, sibling,
    snapshot,
};
use super::poll_until_terminal;
use super::support::{Fixture, STARTUP_TIMEOUT, stop};
use riffdb_client_rust::{
    ArchiveNameV1, ArchiveRestoreStopV1, AttemptBudget, BackupNameV1, BearerCredential,
    CallMetadata, ClientError, CreateOfflineBackup, OfflineMaintenanceOperationId,
    OfflineMaintenanceReplacementConfirmation, RestoreArchivedBackup, RestoreOfflineBackup,
    RiffDbClient, generate_offline_maintenance_operation_id, v1,
};
use riffdb_storage_api::DurableFormatIdentity;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// A stopped seeded primary with a `baseline` backup of this release, a newer
/// and an earlier foreign backup and an archive binding, with its admin
/// credential and token.
async fn prepared(fixture: &Fixture) -> (CallMetadata, String, [Foreign; 2], String) {
    let (admin, token) = seeded(fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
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
    super::terminal(&mut client, baseline.operation_id(), &admin).await;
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
    (admin, token, cases, original)
}

/// One recovery-mode restore (or archive restore) of `name`.
async fn restore(
    fixture: &Fixture,
    name: &str,
    archive: bool,
    metadata: &CallMetadata,
) -> (
    OfflineMaintenanceOperationId,
    Result<(i32, Option<v1::OfflineMaintenanceOperation>), ClientError>,
) {
    if archive {
        let restore = archive_restore(name);
        let answer = recovery_answer(fixture, async |client: &mut RiffDbClient| {
            client
                .restore_archived_backup_with_retry(
                    &restore,
                    AttemptBudget::new(1).unwrap(),
                    metadata,
                )
                .await
                .map(|response| (response.disposition, response.operation))
        })
        .await;
        (restore.operation_id(), answer)
    } else {
        let restore = RestoreOfflineBackup::new(
            generate_offline_maintenance_operation_id().unwrap(),
            BackupNameV1::new(name).unwrap(),
            OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
        );
        let answer = recovery_answer(fixture, async |client: &mut RiffDbClient| {
            client
                .restore_offline_backup_with_retry(
                    &restore,
                    AttemptBudget::new(1).unwrap(),
                    metadata,
                )
                .await
                .map(|response| (response.disposition, response.operation))
        })
        .await;
        (restore.operation_id(), answer)
    }
}

/// Restores this release's `baseline` in recovery mode and waits for the
/// daemon to become ready.
async fn recover(fixture: &Fixture, admin: &CallMetadata) {
    let (_, answer) = restore(fixture, "baseline", false, admin).await;
    answer.unwrap();
}

/// Amendment 2 decision 1: an authorized recovery-mode restore and archive
/// restore of a backup another release wrote are refused with both
/// identities and the remedy and a terminal receipt carrying the real
/// admission; nothing is staged or replaced, recovery stays open, and once
/// this release's backup recovers the database a status read finds every
/// refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authorized_recovery_restore_of_another_releases_backup_is_refused_with_a_receipt() {
    authorized(false).await;
}

/// As above, through the CLI, which exits 1 with `RDB-FORMAT-0101`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real CLI binary; scripts/check-archive-cli runs this in ci-all"]
async fn cli_archive_restore_in_recovery_mode_reports_the_unsupported_format() {
    authorized(true).await;
}

async fn authorized(use_cli: bool) {
    let fixture = Fixture::new();
    let (admin, token, cases, original) = prepared(&fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
    let binary = binary_identity(&database).identity();
    // A damaged journal sends the daemon into recovery mode while the live
    // store's capability table stays readable: the live authority governs.
    let journal = sibling(&database, ".riffjournal");
    let intact = fs::read(&journal).ok();
    fs::write(&journal, b"not-a-valid-riffdb-journal").unwrap();
    let mut process = fixture.spawn("primary", None);
    recovery_admitted(&fixture).await;
    recovery_port_admitted(&fixture).await;
    // A replacement swaps the target's file; the live engine may still touch
    // its own header.
    let inode = |path: &Path| {
        use std::os::unix::fs::MetadataExt as _;
        fs::metadata(path).unwrap().ino()
    };
    let live = inode(&database);
    let cli = use_cli.then(|| super::cli::Cli::new(root, &original, &token));
    let mut refused = Vec::new();
    for case in &cases {
        for archive in [false, true] {
            let backups = snapshot(&root.join("primary-backups"));
            let daily = snapshot(&root.join("daily-archive"));
            if let Some(cli) = &cli {
                cli.recovery_format_refusal(
                    case.name,
                    archive,
                    case.retained,
                    binary,
                    case.action_text,
                    case.fix,
                );
            } else {
                let (id, answer) = restore(&fixture, case.name, archive, &admin).await;
                let (disposition, operation) = answer
                    .unwrap_or_else(|error| panic!("{} (archive {archive}): {error:?}", case.name));
                assert_eq!(
                    disposition,
                    v1::OfflineMaintenanceStartDisposition::Terminal as i32
                );
                assert_refused(&operation.unwrap(), case, binary, archive);
                refused.push((id, case, archive));
            }
            assert_eq!(inode(&database), live, "the refusal replaced the target");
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
    // Recovery stayed open across every refusal. Once the journal is repaired
    // the store starts, and a later status read finds each refusal's receipt.
    // A recovery-mode host has no clean-shutdown protocol to report.
    process.kill(STARTUP_TIMEOUT).unwrap();
    match intact {
        Some(intact) => fs::write(&journal, intact).unwrap(),
        None => fs::remove_file(&journal).unwrap(),
    }
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    for (id, case, archive) in refused {
        let operation = poll_until_terminal(&mut client, id, &admin).await;
        assert_refused(&operation, case, binary, archive);
    }
    drop(client);
    stop(&mut process);
}

/// Every file and directory under `root`, receipts included.
fn everything(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            let relative = path.strip_prefix(root).unwrap().to_path_buf();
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

/// The kind of a refused reply, without request-specific text.
fn kind(answer: &Result<(i32, Option<v1::OfflineMaintenanceOperation>), ClientError>) -> String {
    match answer {
        Ok(reply) => format!("accepted {reply:?}"),
        Err(ClientError::Public(error)) => format!("public {:?}", error.kind()),
        Err(error) => format!("{error:?}"),
    }
}

/// A bearer that parses but names no capability.
/// A normal-mode restore or archive restore refused for another release's
/// backup leaves a terminal receipt naming that backup; the daemon restarts
/// over it, and a status read after the restart still finds the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_daemon_restarts_over_a_normal_mode_format_refusal_receipt() {
    let fixture = Fixture::new();
    let (admin, _, cases, _) = prepared(&fixture).await;
    let binary = binary_identity(&fixture.database("primary")).identity();
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let mut refused = Vec::new();
    for case in &cases {
        for archive in [false, true] {
            let (id, answer) = restore(&fixture, case.name, archive, &admin).await;
            answer.unwrap_or_else(|error| panic!("{} (archive {archive}): {error:?}", case.name));
            let operation = poll_until_terminal(&mut client, id, &admin).await;
            assert_refused(&operation, case, binary, archive);
            refused.push((id, case, archive));
        }
    }
    drop(client);
    stop(&mut process);
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    for (id, case, archive) in refused {
        let operation = poll_until_terminal(&mut client, id, &admin).await;
        assert_refused(&operation, case, binary, archive);
    }
    drop(client);
    stop(&mut process);
}

/// More than the 256 keys the old per-name trace set held.
const JUNK_ARCHIVE_REQUESTS: usize = 300;

/// Waits until the recovery port itself answers. An anonymous probe is denied
/// before it reaches the port, which may still be unavailable; a syntactically
/// valid bearer for a missing name reaches it and is denied uniformly.
async fn recovery_port_admitted(fixture: &Fixture) {
    let unknown = unknown_bearer();
    let deadline = tokio::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the recovery port never answered"
        );
        let (_, answer) = restore(fixture, "absent", false, &unknown).await;
        match answer {
            Err(ClientError::Public(error))
                if error.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable =>
            {
                tokio::task::yield_now().await;
            }
            answer => {
                assert!(kind(&answer).contains("AuthorizationDenied"), "{answer:?}");
                return;
            }
        }
    }
}

fn unknown_bearer() -> CallMetadata {
    use riffdb_auth::{CapabilityDigestKeyProvider, SystemEntropy, issue_capability_token};
    let keys = CapabilityDigestKeyProvider::parse_document(
        b"riffdb-capability-digest-keys-v1\n1:1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100\n",
    )
    .unwrap();
    let issued = issue_capability_token(&SystemEntropy, &keys).unwrap();
    let token = std::str::from_utf8(issued.text().expose_secret()).unwrap();
    CallMetadata::authenticated(BearerCredential::new(token).unwrap())
}

/// Amendment 2 decision 2: with no readable authority (the live store is lost
/// and the only authority is a backup this release cannot read) a recovery
/// restore and archive restore of a foreign backup, with the operator's
/// bearer or a valid unknown one, receive exactly the denial a missing backup
/// name receives and write nothing to the data directory or the backup root;
/// the daemon logs one `RDB-LOG-0004` record per backup name and identity
/// pair, and recovery stays open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unauthorized_recovery_restore_of_another_releases_backup_is_denied_and_logged_once() {
    use std::io::{BufRead as _, BufReader};
    use std::process::{Command, Stdio};
    use std::sync::mpsc;

    let fixture = Fixture::new();
    let (admin, _, cases, _) = prepared(&fixture).await;
    let database = fixture.database("primary");
    let root = fixture.root();
    let binary = binary_identity(&database).identity();
    fs::remove_file(&database).unwrap();
    let mut daemon = Command::new(env!("CARGO_BIN_EXE_riffdbd"))
        .env_clear()
        .arg("--config")
        .arg(root.join("primary.toml"))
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
    recovery_admitted(&fixture).await;
    recovery_port_admitted(&fixture).await;

    let data = database.parent().unwrap().to_path_buf();
    let backups = root.join("primary-backups");
    let (data_before, backups_before) = (everything(&data), everything(&backups));
    let unknown = unknown_bearer();
    // More distinct caller-chosen names than any bound: none can silence the
    // trace of a genuine fault on a configured archive (below).
    for index in 0..JUNK_ARCHIVE_REQUESTS {
        let restore = RestoreArchivedBackup::new(
            generate_offline_maintenance_operation_id().unwrap(),
            BackupNameV1::new(format!("junk-{index}")).unwrap(),
            ArchiveNameV1::new(format!("junk-{index}")).unwrap(),
            ArchiveRestoreStopV1::LastArchived,
            OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
        );
        let answer = recovery_answer(&fixture, async |client: &mut RiffDbClient| {
            client
                .restore_archived_backup_with_retry(
                    &restore,
                    AttemptBudget::new(1).unwrap(),
                    &unknown,
                )
                .await
                .map(|response| (response.disposition, response.operation))
        })
        .await;
        assert!(
            kind(&answer).contains("AuthorizationDenied"),
            "junk-{index}: {answer:?}"
        );
    }
    for (who, metadata) in [("operator", &admin), ("unknown", &unknown)] {
        for archive in [false, true] {
            let (_, missing) = restore(&fixture, "absent", archive, metadata).await;
            let missing = kind(&missing);
            assert!(missing.contains("AuthorizationDenied"), "{who}: {missing}");
            for case in &cases {
                // Twice, so a repeated request is still logged only once.
                for _ in 0..2 {
                    let (_, answer) = restore(&fixture, case.name, archive, metadata).await;
                    assert_eq!(
                        kind(&answer),
                        missing,
                        "{who} {} (archive {archive})",
                        case.name
                    );
                }
            }
            if archive {
                // This release's backup with an archive no collector ever
                // wrote: the masked fault is the missing name's denial too.
                for _ in 0..2 {
                    let (_, answer) = restore(&fixture, "baseline", true, metadata).await;
                    assert_eq!(kind(&answer), missing, "{who} baseline (archive)");
                }
            }
        }
    }
    assert_unchanged("the data directory", &data_before, &everything(&data));
    assert_unchanged("the backup root", &backups_before, &everything(&backups));

    let mut output = DaemonLines::new(received);
    let mut next_matching = |needle: &str| output.next_matching(needle);
    let identity = |identity: DurableFormatIdentity| {
        format!(
            "alpha-{}.{}",
            identity.epoch().get(),
            identity.writer().get()
        )
    };
    for case in &cases {
        let event = next_matching(&format!(r#""backup":"{}""#, case.name));
        for needle in [
            "RDB-LOG-0004".to_owned(),
            r#""code":"RDB-FORMAT-0101""#.to_owned(),
            r#""reason":"unsupported_format""#.to_owned(),
            format!(r#""retained":"{}""#, identity(case.retained)),
            format!(r#""binary":"{}""#, identity(binary)),
            format!(r#""action":"{}""#, case.action_text),
            format!(r#""fix":"{}""#, case.fix),
        ] {
            assert!(event.contains(&needle), "missing {needle}: {event}");
        }
        assert!(
            !event.contains(&root.display().to_string()),
            "the record names a path: {event}"
        );
    }

    // Recovery stayed open: this release's backup still recovers the store.
    recover(&fixture, &admin).await;
    next_matching("riffdbd-ready-v1\t");
    drop(daemon.stdin.take());
    let _ = daemon.kill();
    let _ = daemon.wait();
    stdout_reader.join().unwrap();
    stderr_reader.join().unwrap();
    let seen = output.into_seen();
    for case in &cases {
        let records = seen
            .iter()
            .filter(|line| {
                line.contains("RDB-LOG-0004")
                    && line.contains(&format!(r#""backup":"{}""#, case.name))
            })
            .count();
        assert_eq!(
            records, 1,
            "{}: one record per backup and identity pair",
            case.name
        );
    }
    // The junk names share one unconfigured bucket: one record in all.
    let unconfigured = seen
        .iter()
        .filter(|line| line.contains("RDB-LOG-0308") && line.contains(r#""configured":false"#))
        .count();
    assert_eq!(
        unconfigured, 1,
        "one record for every unconfigured archive name"
    );
    // Every fault an archive restore met before its staged authorization was
    // answered with the denial, and is traced once per configured archive and
    // fault class: the missing name and the unreadable archive.
    for backup in ["absent", "baseline"] {
        let records: Vec<&String> = seen
            .iter()
            .filter(|line| {
                line.contains("RDB-LOG-0308") && line.contains(&format!(r#""backup":"{backup}""#))
            })
            .collect();
        assert_eq!(records.len(), 1, "{backup}: {records:#?}");
        let record = records[0];
        for field in [
            r#""archive":"daily""#,
            r#""configured":true"#,
            r#""outcome":"authorization_denied""#,
            r#""fault":""#,
        ] {
            assert!(record.contains(field), "{backup}: {field} in {record}");
        }
        assert!(
            !record.contains(&*root.to_string_lossy()),
            "a path: {record}"
        );
    }
}
