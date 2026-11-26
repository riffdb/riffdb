//! One store per data directory (`ADR-0353` decision 4). The runtime role
//! state beside a store, `<data_dir>/replication-role-state-v1.json`, is that
//! store's alone. A daemon owns its data directory for its lifetime, so a
//! second daemon configured over the same directory is refused, and a role
//! state written for another store is refused rather than applied. Either
//! refusal happens before the daemon writes anything.
// req: REP-011
use super::refused_start::{assert_unchanged, snapshot, stopped_populated_primary};
use super::{primary_fence, proxy, support::*, workload};
use riffdb_client_rust::{BearerCredential, CallMetadata, v1};
use std::fs;
use std::path::Path;

const ROLE_STATE: &str = "replication-role-state-v1.json";

/// The closed startup refusal a test-fixtures daemon reports, then its exit.
fn assert_refused_with(
    child: &mut riffdb_testkit_server::process::ChildProcessController,
    reason: &str,
) {
    #[cfg(feature = "test-fixtures")]
    assert_eq!(
        child
            .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
            .unwrap(),
        format!("riffdbd-test-failure-v1\tkind=config reason={reason}"),
        "the daemon must refuse with the closed reason before it serves"
    );
    #[cfg(not(feature = "test-fixtures"))]
    let _ = reason;
    assert!(
        !child
            .wait_for_exit(STARTUP_TIMEOUT)
            .unwrap()
            .status
            .success(),
        "the daemon must refuse to start"
    );
}

/// Every entry under `directory` whose name starts with `prefix`.
fn entries_named(directory: &Path, prefix: &str) -> Vec<String> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(prefix))
        .collect()
}

// Two daemons whose database files share one directory: while the first runs,
// the second is refused before it creates its store, its role state or any
// sibling, and the first keeps serving. The first's lock ends with its process.
// req: REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_daemon_over_an_owned_data_directory_is_refused_and_writes_nothing() {
    let fixture = Fixture::with_shared_directory();
    assert_eq!(
        fixture.data_directory("primary"),
        fixture.data_directory("follower"),
        "both stores live in one data directory"
    );
    let directory = fixture.data_directory("primary");
    let mut primary = fixture.start("primary", None);

    let mut second = fixture.spawn("follower", None);
    assert_refused_with(&mut second, "data_directory_in_use");
    assert!(
        entries_named(&directory, "follower.redb").is_empty(),
        "the refused daemon must not create its store or any store sibling"
    );
    assert!(
        entries_named(&directory, "replication-").is_empty(),
        "the refused daemon must not write a role state or attachment intent"
    );
    assert!(
        fs::read_dir(directory.join("follower-backups"))
            .unwrap()
            .next()
            .is_none(),
        "the refused daemon must not take its maintenance owner"
    );
    assert!(!fixture.projections("follower").exists());

    // The owner is unaffected: it still accepts verified TLS connections and
    // then stops cleanly.
    drop(fixture.client("primary").await);
    stop(&mut primary);

    // Ownership is the process's: a restart of the owner takes it again.
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
}

// A role state a daemon wrote for one store (a promoted follower's `Primary`
// role), copied beside an unrelated store, is refused at startup and every
// byte of the store and its siblings is left as it was. Without the copied
// file the same store starts normally.
// req: REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn role_state_copied_from_another_store_is_refused_and_changes_nothing() {
    let written = promoted_follower_role_state().await;

    let fixture = Fixture::new();
    stopped_populated_primary(&fixture).await;
    let copied = fixture.data_directory("primary").join(ROLE_STATE);
    fs::write(&copied, &written).unwrap();
    let before = snapshot(fixture.root());

    let mut refused = fixture.spawn("primary", None);
    assert_refused_with(&mut refused, "role_state_of_another_store");
    assert_unchanged(&before, &snapshot(fixture.root()));

    fs::remove_file(&copied).unwrap();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
}

/// The role state file a real daemon persisted when its follower store was
/// promoted, read after both nodes stopped.
async fn promoted_follower_role_state() -> Vec<u8> {
    let fixture = Fixture::new();
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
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
                request_id: request_id(91),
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
        panic!("registered follower")
    };
    let relay = proxy::Proxy::start(fixture.channel("primary").await).await;
    let attached = relay.observe_attached_frame();
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    let mut follower = fixture.start("follower", Some("follower"));
    tokio::time::timeout(std::time::Duration::from_secs(30), attached)
        .await
        .unwrap()
        .unwrap();
    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(92),
                operation_id: request_id(93),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &CallMetadata::authenticated(BearerCredential::new(&fence_token).unwrap()),
        )
        .await
        .unwrap();
    assert!(matches!(
        fence.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    let mut promoted = fixture.client("follower").await;
    promoted
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(94),
                operation_id: request_id(95),
                fence_operation_id: request_id(93),
                target: Some(target),
                registration_generation: registered.registration_generation,
                lossless_switchover: false,
            },
            &admin,
        )
        .await
        .expect("authorized live promotion must complete");
    drop(promoted);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
    relay.shutdown().await;
    fs::read(fixture.data_directory("follower").join(ROLE_STATE))
        .expect("a promoted follower persists its runtime role")
}
