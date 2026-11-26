//! Each store carries its own instance identity, and the runtime role state
//! beside it records the identity of the store it was written for
//! (`ADR-0398`). Replicas of one database share its database id, so only the
//! instance identity tells two of them apart: a role state copied between two
//! followers of one database, or kept beside a store restored over the one it
//! was written for, is refused at startup without a byte changing. A follower
//! whose store was wiped re-bootstraps under its role state and takes that
//! role state's identity, so its own role state keeps binding it.
// req: REP-011
use super::data_directory::assert_refused_with;
use super::promoted_restart::maintenance_terminal;
use super::refused_cutover::{Role, crc32c, write_private};
use super::refused_start::{assert_unchanged, snapshot, stopped_populated_primary};
use super::{primary_fence, proxy, support::*, workload};
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient, v1};
use std::fs;
use std::path::Path;
use std::time::Duration;

const ROLE_STATE: &str = "replication-role-state-v1.json";
/// The role state schema a daemon writes and reads.
const ROLE_STATE_SCHEMA: &str = "riffdb.replication.role-state/v2";
const PRIMARY: &str = "primary";
const FOLLOWER: &str = "follower";
const THIRD: &str = "third";
/// The store instance identities the tests record.
pub(super) const FOLLOWER_IDENTITY: &str = "01936f2a-5b00-7c00-8a00-000000000001";
const OTHER_IDENTITY: &str = "01936f2a-5b00-7c00-8a00-000000000002";

fn target(
    lineage: riffdb_storage_api::ChangelogLineageV3,
    epoch: u64,
    hold: u8,
) -> v1::ReplicationFollowerTarget {
    v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: epoch,
        hold_id: vec![hold; 16],
    }
}

async fn register(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    target: v1::ReplicationFollowerTarget,
    request: u8,
) -> u64 {
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(request),
                target: Some(target),
                hold_budget_sequences: 4096,
                expires_at_application_sequence: None,
            },
            admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("follower registration receipt")
    };
    registered.registration_generation
}

/// Writes the role state a daemon persists for the store `identity`. The
/// checksum covers the compact encoding of the same object without it, in
/// declaration order, which is what the daemon recomputes.
pub(super) fn write_role_state(path: &Path, identity: &str, role: &Role) {
    let state = serde_json::to_string(role).unwrap();
    let canonical = format!(
        "{{\"schema\":\"{ROLE_STATE_SCHEMA}\",\"database_alias\":\"default\",\
         \"store_instance_id\":\"{identity}\",\"state\":{state}}}"
    );
    let file = format!(
        "{},\"crc32c_hex\":\"{:08x}\"}}",
        &canonical[..canonical.len() - 1],
        crc32c(canonical.as_bytes())
    );
    let _ = fs::remove_file(path);
    write_private(path, file.as_bytes());
}

/// A primary with two followers of its database. `follower` has no store and
/// an attached-follower role state recorded for `FOLLOWER_IDENTITY`, so it
/// bootstraps its store from the primary under that role state; `third` is
/// configured as a follower and bootstraps a store of its own. Both stores
/// share the database id, lineage and source, and differ only in their
/// instance identity. Every node is stopped on return.
async fn two_followers(fixture: &Fixture) -> Role {
    let (lineage, replication) = stopped_populated_primary(fixture).await;
    let mut primary = fixture.start(PRIMARY, None);
    let epoch = lineage.leadership_epoch().get();
    let credential = fixture.root().join("attached.token");
    write_private(&credential, replication.as_bytes());
    let role = || Role::AttachedFollower {
        endpoint: fixture.endpoint(PRIMARY),
        server_name: "127.0.0.1".to_owned(),
        trust_root: fixture.root().join("ca.crt").display().to_string(),
        credential_file: credential.display().to_string(),
        database: "default".to_owned(),
        database_id: lineage.database_id().to_string(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: epoch,
        hold_id: "01010101010101010101010101010101".to_owned(),
        demoted_from: None,
    };
    write_role_state(
        &fixture.data_directory(FOLLOWER).join(ROLE_STATE),
        FOLLOWER_IDENTITY,
        &role(),
    );
    fixture.configure_source_with_hold(
        THIRD,
        lineage,
        &replication,
        &fixture.endpoint(PRIMARY),
        "07070707070707070707070707070707",
    );
    assert!(!fixture.database(FOLLOWER).exists());
    let mut follower = fixture.start(FOLLOWER, None);
    let mut third = fixture.start(THIRD, Some("follower"));
    assert!(fixture.database(FOLLOWER).exists());
    assert!(fixture.database(THIRD).exists());
    stop(&mut third);
    stop(&mut follower);
    stop(&mut primary);
    role()
}

// An attached-follower role state, copied beside another follower of the same
// database: the two stores share the database id, lineage and source, and
// differ only in their instance identity. The copy is refused at startup and
// no byte of either data directory changes. The role state still binds the
// store it was written for, whose daemon restarts under it.
// req: REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn role_state_copied_between_followers_of_one_database_is_refused_and_changes_nothing() {
    let fixture = Fixture::with_peers(&[THIRD]);
    two_followers(&fixture).await;
    let written = fs::read(fixture.data_directory(FOLLOWER).join(ROLE_STATE)).unwrap();
    let copied = fixture.data_directory(THIRD).join(ROLE_STATE);
    assert!(!copied.exists(), "the other follower has no role state");
    fs::write(&copied, &written).unwrap();
    // The source both role states name is serving: only the copy's store
    // instance identity tells it apart from the one it was written for.
    let mut primary = fixture.start(PRIMARY, None);
    let directories = || [FOLLOWER, THIRD].map(|node| snapshot(&fixture.data_directory(node)));
    let before = directories();

    let mut refused = fixture.spawn(THIRD, Some("follower"));
    assert_refused_with(&mut refused, "role_state_of_another_store");
    for (before, after) in before.iter().zip(directories().iter()) {
        assert_unchanged(before, after);
    }

    fs::remove_file(&copied).unwrap();
    let mut follower = fixture.start(FOLLOWER, None);
    let mut third = fixture.start(THIRD, Some("follower"));
    stop(&mut third);
    stop(&mut follower);
    stop(&mut primary);
}

// A follower whose store was wiped re-bootstraps from its recorded source and
// takes its role state's identity: the role state is left as it was and keeps
// binding the new store at every later start, while the same role state
// recorded for any other identity is refused without a byte changing.
// req: REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wiped_follower_rebootstraps_with_its_role_state_identity() {
    let fixture = Fixture::with_peers(&[THIRD]);
    let role = two_followers(&fixture).await;
    let role_state = fixture.data_directory(FOLLOWER).join(ROLE_STATE);
    let written = fs::read(&role_state).unwrap();
    let mut primary = fixture.start(PRIMARY, None);
    let mut follower = fixture.start(FOLLOWER, None);
    stop(&mut follower);
    assert_eq!(
        fs::read(&role_state).unwrap(),
        written,
        "the bootstrap and the restart leave the role state as it was"
    );

    write_role_state(&role_state, OTHER_IDENTITY, &role);
    let directory = fixture.data_directory(FOLLOWER);
    let before = snapshot(&directory);
    let mut refused = fixture.spawn(FOLLOWER, None);
    assert_refused_with(&mut refused, "role_state_of_another_store");
    assert_unchanged(&before, &snapshot(&directory));

    write_role_state(&role_state, FOLLOWER_IDENTITY, &role);
    assert_eq!(fs::read(&role_state).unwrap(), written);
    let mut follower = fixture.start(FOLLOWER, None);
    stop(&mut follower);
    stop(&mut primary);
}

/// Creates the backup `name` and restores it over the store of the daemon
/// `client` reaches, through its public offline maintenance API.
async fn backup_and_restore(client: &mut RiffDbClient, admin: &CallMetadata, name: &str) {
    let backup = request_id(220);
    let started = client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: request_id(221),
                operation_id: backup.clone(),
                backup_name: name.into(),
            },
            admin,
        )
        .await
        .unwrap();
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    let created = maintenance_terminal(client, admin, &backup, 20_000).await;
    assert_eq!(
        created.failure,
        v1::OfflineMaintenanceFailureClass::Unspecified as i32
    );
    let restore = request_id(222);
    let started =
        client
            .restore_offline_backup(
                v1::RestoreOfflineBackupRequest {
                    request_id: request_id(223),
                    operation_id: restore.clone(),
                    backup_name: name.into(),
                    replacement_confirmation:
                        v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
                            as i32,
                },
                admin,
            )
            .await
            .unwrap();
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    let restored = maintenance_terminal(client, admin, &restore, 30_000).await;
    assert_eq!(
        restored.kind,
        v1::OfflineMaintenanceOperationKind::RestoreBackup as i32
    );
    assert_eq!(
        restored.failure,
        v1::OfflineMaintenanceFailureClass::Unspecified as i32
    );
}

/// A follower promoted live, which persists its `Primary` role state, and
/// stopped together with its former primary.
async fn promoted_live(fixture: &Fixture) -> CallMetadata {
    let mut primary = fixture.start(PRIMARY, None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database(PRIMARY));
    primary = fixture.start(PRIMARY, None);
    let mut client = fixture.client(PRIMARY).await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    let fence_token = primary_fence::create_fence_capability(&mut client, &admin).await;
    let current = target(lineage, lineage.leadership_epoch().get(), 1);
    let generation = register(&mut client, &admin, current.clone(), 210).await;
    let relay = proxy::Proxy::start(fixture.channel(PRIMARY).await).await;
    let attached = relay.observe_attached_frame();
    fixture.configure_follower_via(lineage, &replication, relay.endpoint());
    let mut follower = fixture.start(FOLLOWER, Some("follower"));
    tokio::time::timeout(Duration::from_secs(30), attached)
        .await
        .unwrap()
        .unwrap();
    let fence = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(211),
                operation_id: request_id(212),
                target: Some(current.clone()),
                registration_generation: generation,
            },
            &CallMetadata::authenticated(BearerCredential::new(&fence_token).unwrap()),
        )
        .await
        .unwrap();
    assert!(matches!(
        fence.result,
        Some(v1::fence_replication_primary_response::Result::Receipt(_))
    ));
    fixture
        .client(FOLLOWER)
        .await
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(213),
                operation_id: request_id(214),
                fence_operation_id: request_id(212),
                target: Some(current),
                registration_generation: generation,
                lossless_switchover: false,
            },
            &admin,
        )
        .await
        .expect("authorized live promotion must complete");
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
    relay.shutdown().await;
    admin
}

// A live-promoted follower keeps its `Primary` role state. Restoring its own
// backup over its store makes a different store, so at the next start the
// role state, written for the store the backup was taken from, is refused
// and no byte changes.
// req: REP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_store_refuses_the_role_state_of_its_source() {
    let fixture = Fixture::new();
    let admin = promoted_live(&fixture).await;
    let role_state = fixture.data_directory(FOLLOWER).join(ROLE_STATE);
    let written = fs::read(&role_state).expect("a promoted follower persists its role");
    let mut promoted = fixture.start(FOLLOWER, Some("follower"));
    let mut client = fixture.client(FOLLOWER).await;
    backup_and_restore(&mut client, &admin, "identity-backup").await;
    drop(client);
    stop(&mut promoted);
    assert_eq!(fs::read(&role_state).unwrap(), written);

    let before = snapshot(fixture.root());
    let mut refused = fixture.spawn(FOLLOWER, Some("follower"));
    assert_refused_with(&mut refused, "role_state_of_another_store");
    assert_unchanged(&before, &snapshot(fixture.root()));
}
