//! ADR-0417 decision 10: the journal rotates only when its extent is full, so
//! a backup usually copies a live extent holding many frames after its
//! anchor. A primary on compact extents fills and seals one extent, writes on
//! into the next, and takes an online backup there; the backup restores over
//! the primary, the restored primary serves its history, and a new follower
//! bootstraps from it to the primary's exact state. The follower's
//! checkpoint requests are served in place: the primary seals no extent
//! while the follower bootstraps and streams.
// req: STO-032, REC-001, REP-002
use super::promoted_restart::maintenance_terminal;
use super::support::*;
use super::{oracle, wait_for_commit, workload};
use riffdb_client_rust::{AttemptBudget, CallMetadata, RiffDbClient, v1};
use riffdb_ticketdesk::{CreateOrganizationInput, TicketDeskClient};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

/// Compact extents: 8 MiB, rotating at about 4 MiB of frames.
const COMPACT: &str = "[maintenance.limits]\nextent_profile = \"compact\"\n";
/// Bound on the writes that fill one compact extent.
const MAX_FILL_WRITES: u64 = 20_000;
/// Writes into the next extent before the backup: a fraction of it.
const MID_EXTENT_WRITES: u64 = 64;
/// Writes after the follower starts, which it streams rather than copies.
const STREAMED_WRITES: u64 = 16;

fn sealed_extents(database: &Path) -> BTreeSet<String> {
    let prefix = format!(
        "{}.riffjournal.sealed.",
        database.file_name().unwrap().to_string_lossy()
    );
    fs::read_dir(database.parent().unwrap())
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(&prefix))
        .collect()
}

async fn organization(app: &mut TicketDeskClient, index: u64) -> u64 {
    let result = app
        .create_organization(CreateOrganizationInput {
            organization_id: format!("018f0000-0000-7000-8000-{index:012x}"),
            name: format!("mid-extent {index}"),
            idempotency_key: format!("mid-extent-{index}"),
        })
        .await
        .unwrap();
    assert!(!result.replayed);
    result.commit_sequence.unwrap()
}

async fn backup_and_restore(client: &mut RiffDbClient, admin: &CallMetadata, name: &str) {
    let backup = request_id(230);
    let started = client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: request_id(231),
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
    let created = maintenance_terminal(client, admin, &backup, 30_000).await;
    assert_eq!(
        created.failure,
        v1::OfflineMaintenanceFailureClass::Unspecified as i32
    );
    let restore = request_id(232);
    let started =
        client
            .restore_offline_backup(
                v1::RestoreOfflineBackupRequest {
                    request_id: request_id(233),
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
    let restored = maintenance_terminal(client, admin, &restore, 40_000).await;
    assert_eq!(
        restored.failure,
        v1::OfflineMaintenanceFailureClass::Unspecified as i32
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mid_extent_backup_restores_and_bootstraps_a_follower() {
    let fixture = Fixture::new();
    let config = fixture.config("primary");
    let document = fs::read_to_string(&config).unwrap();
    fs::write(&config, document + COMPACT).unwrap();
    let database = fixture.database("primary");
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (_, metadata, _) = seed_primary(&database);
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    workload::deploy(&mut client, &metadata).await;
    let authority = workload::authority_with_seed(&mut client, &metadata, 40).await;
    let mut app = TicketDeskClient::new(
        fixture.application_client().await,
        authority.clone(),
        AttemptBudget::new(2).unwrap(),
    );

    // Fill the first compact extent until it seals, then write a fraction
    // of the next one: the active extent is part full at the backup.
    let mut index = 0;
    while sealed_extents(&database).is_empty() {
        assert!(index < MAX_FILL_WRITES, "no compact extent ever sealed");
        organization(&mut app, index).await;
        index += 1;
    }
    let sealed = sealed_extents(&database);
    let mut last = 0;
    for _ in 0..MID_EXTENT_WRITES {
        last = organization(&mut app, index).await;
        index += 1;
    }
    assert_eq!(
        sealed_extents(&database),
        sealed,
        "the mid-extent writes filled the next extent too"
    );
    drop(app);
    backup_and_restore(&mut client, &metadata, "mid-extent").await;
    drop(client);
    stop(&mut primary);

    // The restored primary holds the backed-up history; a follower
    // bootstraps from it and then streams later writes.
    let baseline = oracle::baseline(&database);
    let restored_lineage = baseline.lineage();
    let mut primary = fixture.start("primary", None);
    let sealed_before_follower = sealed_extents(&database);
    let mut client = fixture.client("primary").await;
    let token = create_replication_capability(&mut client, &metadata).await;
    fixture.configure_follower(restored_lineage, &token);
    let mut follower = fixture.start("follower", Some("follower"));
    wait_for_commit(&fixture, &metadata, last).await;
    let mut app = TicketDeskClient::new(
        fixture.application_client().await,
        authority,
        AttemptBudget::new(2).unwrap(),
    );
    for _ in 0..STREAMED_WRITES {
        last = organization(&mut app, index).await;
        index += 1;
    }
    wait_for_commit(&fixture, &metadata, last).await;
    assert_eq!(
        sealed_extents(&database),
        sealed_before_follower,
        "a follower checkpoint request rotated the primary's journal"
    );
    drop(app);
    drop(client);
    stop(&mut follower);
    stop(&mut primary);
    oracle::compare(baseline, &database, &fixture.database("follower"), last);
}
