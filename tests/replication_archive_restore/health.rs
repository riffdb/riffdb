//! `ADR-0406`: archive collection reports its own health component.
// req: AFC-016
use super::support::{Fixture, seed_primary, stop};
use super::{TIMEOUT, terminal, workload};
use riffdb_client_rust::{
    AttemptBudget, BackupNameV1, CallMetadata, CreateOfflineBackup, RiffDbClient,
    generate_offline_maintenance_operation_id, generate_request_id, v1,
};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use std::fs;

const ARCHIVE: i32 = v1::HealthComponentKind::Archive as i32;

/// The authenticated health status, the archive component's status when it
/// is reported, and the authoritative storage component's status.
async fn health(client: &mut RiffDbClient, admin: &CallMetadata) -> (i32, Option<i32>, i32) {
    let response = client
        .health(
            v1::HealthRequest {
                request_id: Some(generate_request_id().unwrap().into_bytes().to_vec()),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::health_response::Result::Authenticated(health)) = response.result else {
        panic!("authenticated health");
    };
    let status = |kind: i32| {
        health
            .components
            .iter()
            .find(|component| component.component == kind)
            .map(|component| component.status)
    };
    let storage = status(v1::HealthComponentKind::AuthoritativeStorage as i32)
        .expect("authoritative storage component");
    (health.status, status(ARCHIVE), storage)
}

fn archive_fixture(config: &std::path::Path) -> ChildProcessController {
    let spec = ChildProcessSpec::new(env!("CARGO_BIN_EXE_riffdbd-archive-fixture"))
        .unwrap()
        .clear_environment()
        .arg("--config")
        .unwrap()
        .arg(config)
        .unwrap();
    let process = ChildProcessController::spawn(&spec).unwrap();
    process
        .wait_for_readiness("riffdbd-ready-v1\t", TIMEOUT)
        .unwrap();
    process
}

/// `ADR-0406`: with no archive configured the archive component is omitted;
/// a running collector reports it healthy, a lost sink and a backup another
/// release wrote report it degraded, and the aggregate with it, while serving
/// continues. Authoritative storage stays healthy throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_collection_reports_its_own_health_component() {
    let healthy = v1::HealthComponentStatus::Healthy as i32;
    let degraded = v1::HealthComponentStatus::Degraded as i32;
    let fixture = Fixture::new();
    let mut process = fixture.start("primary", None);
    stop(&mut process);
    let database = fixture.database("primary");
    let (_, admin, _) = seed_primary(&database);
    let mut process = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let writer = workload::prepare(&mut client, &admin).await;
    let baseline = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id().unwrap(),
        BackupNameV1::new("baseline").unwrap(),
    );
    client
        .create_offline_backup_with_retry(&baseline, AttemptBudget::new(1).unwrap(), &admin)
        .await
        .unwrap();
    terminal(&mut client, baseline.operation_id(), &admin).await;
    let (_, archive, storage) = health(&mut client, &admin).await;
    assert_eq!(archive, None, "no archive is configured");
    assert_eq!(storage, healthy);
    drop(client);
    stop(&mut process);

    // A running collector over this release's backup.
    let root = fixture.root();
    let config = root.join("primary.toml");
    let original = fs::read_to_string(&config).unwrap();
    fs::write(
        &config,
        original.clone() + &super::format_refusal::archive_binding(root, "daily", Some("baseline")),
    )
    .unwrap();
    let mut process = archive_fixture(&config);
    let mut client = fixture.client("primary").await;
    workload::allocate(&mut client, &writer, 2).await;
    process
        .wait_for_readiness("riffdb-archive-collected-v1\tcommit=2", TIMEOUT)
        .unwrap();
    let (_, archive, storage) = health(&mut client, &admin).await;
    assert_eq!(archive, Some(healthy), "a running collector");
    assert_eq!(storage, healthy);

    // Its sink is lost: degraded while writes continue.
    fs::rename(root.join("daily-archive"), root.join("withdrawn-archive")).unwrap();
    workload::allocate(&mut client, &writer, 3).await;
    process
        .wait_for_readiness("riffdb-archive-failed-v1\tclass=sink-unavailable", TIMEOUT)
        .unwrap();
    let (status, archive, storage) = health(&mut client, &admin).await;
    assert_eq!(archive, Some(degraded), "a lost sink");
    assert_eq!(status, v1::HealthStatus::Degraded as i32);
    assert_eq!(storage, healthy);
    workload::allocate(&mut client, &writer, 4).await;
    drop(client);
    stop(&mut process);

    // A collector over a backup another release wrote stops: degraded.
    let [newer, _] =
        super::format_refusal::foreign_backups(&database, &root.join("primary-backups"));
    fs::write(
        &config,
        original + &super::format_refusal::archive_binding(root, "extended", Some(newer.name)),
    )
    .unwrap();
    // The worker's refusal record is the synchronization point.
    let mut daemon = std::process::Command::new(env!("CARGO_BIN_EXE_riffdbd"))
        .env_clear()
        .arg("--config")
        .arg(&config)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let (lines, received) = std::sync::mpsc::channel::<String>();
    let stderr = std::io::BufReader::new(daemon.stderr.take().unwrap());
    let reader = std::thread::spawn(move || {
        use std::io::BufRead as _;
        for line in stderr.lines().map_while(Result::ok) {
            let _ = lines.send(line);
        }
    });
    let deadline = std::time::Instant::now() + TIMEOUT;
    loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        let line = received
            .recv_timeout(left)
            .expect("the archive worker's RDB-LOG-0004 record");
        if line.contains("RDB-LOG-0004") && line.contains(r#""cause":"archive_extension""#) {
            break;
        }
    }
    let mut client = fixture.client("primary").await;
    let (status, archive, storage) = health(&mut client, &admin).await;
    assert_eq!(archive, Some(degraded), "another release's backup");
    assert_eq!(status, v1::HealthStatus::Degraded as i32);
    assert_eq!(storage, healthy);
    drop(client);
    drop(daemon.stdin.take());
    let _ = daemon.kill();
    let _ = daemon.wait();
    reader.join().unwrap();
}
