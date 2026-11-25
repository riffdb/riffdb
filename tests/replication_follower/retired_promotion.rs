//! ADR-0379 over real catalog V3 daemons: a promotion reports completion and
//! readiness only once its retirement is durable, every process cut around
//! the retirement converges to one retired, ready primary, and a retired
//! store restarts, runs maintenance with its ledger intact or lost, stays
//! fenced on a contradictory receipt and seeds a new follower.
// req: PRT-001, PRT-002, PRT-004, CVT-005
use super::{
    primary_fence, promoted_restart::maintenance_terminal, support::*, switchover_lineage, workload,
};
use riffdb_client_rust::{AttemptBudget, BearerCredential, CallMetadata, v1};
use riffdb_storage_api::{
    ChangelogLineageV3, ReplicationPromotionReceiptV1, StoredAdministrationAuditRecordV1 as Audit,
};
use riffdb_storage_redb::{PromotionDiscoveryV1 as Found, RedbMaintenanceStorage};
use riffdb_testkit_server::process::ChildProcessController;
use std::os::unix::process::ExitStatusExt;

const RECONCILIATION: &str = "RIFFDB_PROMOTION_RECONCILIATION_CRASH_EDGE";
const RETIREMENT: &str = "RIFFDB_PROMOTION_RETIREMENT_CRASH_EDGE";

/// A fenced primary and its attached follower, ready for promotion.
struct Fenced {
    primary: ChildProcessController,
    follower: ChildProcessController,
    admin: CallMetadata,
    replication: String,
    lineage: ChangelogLineageV3,
    request: v1::PromoteFollowerRequest,
}

async fn fenced(fixture: &Fixture, environment: &[(&str, &str)]) -> Fenced {
    let mut primary = fixture.start("primary", None);
    stop(&mut primary);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    workload::deploy(&mut client, &admin).await;
    let fence = CallMetadata::authenticated(
        BearerCredential::new(&primary_fence::create_fence_capability(&mut client, &admin).await)
            .unwrap(),
    );
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id().as_bytes().to_vec(),
        history_incarnation: lineage.history_incarnation(),
        leadership_epoch: lineage.leadership_epoch().get(),
        hold_id: vec![1; 16],
    };
    let Some(v1::register_follower_response::Result::Receipt(registered)) = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(180),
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
    fixture.configure_follower(lineage, &replication);
    let follower = fixture.start_with_env("follower", Some("follower"), environment);
    let Some(v1::fence_replication_primary_response::Result::Receipt(_)) = client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(181),
                operation_id: request_id(182),
                target: Some(target.clone()),
                registration_generation: registered.registration_generation,
            },
            &fence,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("fence receipt")
    };
    Fenced {
        primary,
        follower,
        admin,
        replication,
        lineage,
        request: v1::PromoteFollowerRequest {
            request_id: request_id(183),
            operation_id: request_id(184),
            fence_operation_id: request_id(182),
            target: Some(target),
            registration_generation: registered.registration_generation,
            lossless_switchover: false,
        },
    }
}

fn owner(fixture: &Fixture) -> RedbMaintenanceStorage {
    let path = fixture.database("follower");
    RedbMaintenanceStorage::open_for_promotion_recovery(
        &path,
        fixture.root().join("follower-backups"),
    )
    .unwrap()
}

/// The one exact retirement of the current promotion, accepted at source
/// open and by the offline scrub (PRT-001).
fn assert_one_exact_retirement(fixture: &Fixture) {
    let record = current_promotion(&owner(fixture)).expect("a retired promotion");
    let path = fixture.database("follower");
    let retirements: Vec<_> = switchover_lineage::audit_rows(&path)
        .into_iter()
        .filter_map(|(_, row)| match row {
            Audit::PromotionRetirement(retirement) => Some(retirement),
            _ => None,
        })
        .collect();
    assert_eq!(retirements.len(), 1, "one retirement for one promotion");
    assert_eq!(
        retirements[0].control_sequence(),
        record.administration_sequence()
    );
    assert_eq!(
        retirements[0].lineage().history_incarnation(),
        record.attempt().request().target().history_incarnation() + 1
    );
    assert_eq!(
        switchover_lineage::source_open(&path),
        Ok((Vec::new(), true))
    );
    assert!(switchover_lineage::scrub_passes(&path));
}

async fn promote(
    fixture: &Fixture,
    admin: &CallMetadata,
    request: v1::PromoteFollowerRequest,
) -> v1::FollowerPromotionReceipt {
    fixture
        .client("follower")
        .await
        .promote_follower(request, admin)
        .await
        .expect("promotion completes")
        .receipt
        .unwrap()
}

// Each process cut of ADR-0379 decision 10: before the Succeeded receipt,
// between it and the retirement, and after the retirement. No cut reports
// completion; each restart converges to one retired, ready primary whose
// exact retry replays the original promotion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_cut_around_the_retirement_converges_to_one_retired_ready_primary() {
    for (variable, edge, retired) in [
        (RECONCILIATION, "validated-receipt", false),
        (RECONCILIATION, "succeeded-receipt", false),
        (RETIREMENT, "audit", false),
        (RETIREMENT, "committed", true),
        (RECONCILIATION, "retired", true),
    ] {
        let fixture = Fixture::with_node_directories(&[]);
        let Fenced {
            mut primary,
            mut follower,
            admin,
            lineage,
            mut request,
            ..
        } = fenced(&fixture, &[(variable, edge)]).await;
        let cut = fixture
            .client("follower")
            .await
            .promote_follower(request.clone(), &admin)
            .await;
        assert!(cut.is_err(), "{edge}: no completion before the cut");
        let exit = follower
            .wait_for_exit(std::time::Duration::from_secs(30))
            .unwrap();
        assert_eq!(exit.status.signal(), Some(6), "{edge}: the cut aborts");
        match owner(&fixture).discover_promotion().unwrap() {
            Found::Retired(_) => assert!(retired, "{edge}: retired only once durable"),
            Found::Unretired(_) => assert!(!retired, "{edge}: the retirement was durable"),
            Found::None => panic!("{edge}: the cutover is committed"),
        }
        if !retired {
            // PRT-002: readiness is absent until the retirement is durable.
            // A restart cut again just before the retirement commits never
            // reports readiness, and leaves the promotion unretired.
            let mut cut =
                fixture.spawn_with_env("follower", Some("follower"), &[(RETIREMENT, "audit")]);
            assert!(
                cut.wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
                    .is_err(),
                "{edge}: no readiness before the retirement is durable"
            );
            let exit = cut
                .wait_for_exit(std::time::Duration::from_secs(30))
                .unwrap();
            assert_eq!(exit.status.signal(), Some(6), "{edge}: the restart is cut");
            assert!(
                matches!(
                    owner(&fixture).discover_promotion().unwrap(),
                    Found::Unretired(_)
                ),
                "{edge}: still unretired"
            );
        }
        follower = fixture.start("follower", Some("follower"));
        request.request_id = request_id(185);
        let replay = promote(&fixture, &admin, request).await;
        assert!(replay.replayed, "{edge}");
        assert_eq!(
            replay.history_incarnation,
            lineage.history_incarnation() + 1
        );
        assert_eq!(
            replay.leadership_epoch,
            lineage.leadership_epoch().get() + 1
        );
        stop(&mut follower);
        stop(&mut primary);
        assert_one_exact_retirement(&fixture);
    }
}

async fn backup(fixture: &Fixture, admin: &CallMetadata, seed: u8) {
    let mut client = fixture.client("follower").await;
    let operation_id = request_id(seed);
    let started = client
        .create_offline_backup(
            v1::CreateOfflineBackupRequest {
                request_id: request_id(seed + 1),
                operation_id: operation_id.clone(),
                backup_name: format!("retired-{seed}"),
            },
            admin,
        )
        .await
        .unwrap();
    assert_eq!(
        started.disposition,
        v1::OfflineMaintenanceStartDisposition::Accepted as i32
    );
    let terminal = maintenance_terminal(
        &mut client,
        admin,
        &operation_id,
        20_000 + u64::from(seed) * 1_000,
    )
    .await;
    assert_eq!(
        terminal.kind,
        v1::OfflineMaintenanceOperationKind::CreateBackup as i32
    );
}

// A retired store restarts and runs maintenance with its ledger intact and
// with it lost, writes and seeds a new follower as a full primary, and stays
// fenced when its ledger holds a receipt contradicting the retirement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retired_store_maintains_with_or_without_its_ledger_and_stays_fenced_on_a_contradiction()
{
    let fixture = Fixture::with_node_directories(&["seeded"]);
    let Fenced {
        mut primary,
        mut follower,
        admin,
        replication,
        lineage,
        request,
    } = fenced(&fixture, &[]).await;
    let receipt = promote(&fixture, &admin, request).await;
    assert!(!receipt.replayed);
    stop(&mut primary);

    // Ledger intact: restart and maintain.
    stop(&mut follower);
    follower = fixture.start("follower", Some("follower"));
    backup(&fixture, &admin, 120).await;

    // A full primary: an application write, then a new follower seeded from it.
    let mut promoted = fixture.client("follower").await;
    let authority = workload::authority_with_seed(&mut promoted, &admin, 190).await;
    let mut app = riffdb_ticketdesk::TicketDeskClient::new(
        fixture.application_client_for("follower").await,
        authority,
        AttemptBudget::new(2).unwrap(),
    );
    let committed = app
        .create_organization(riffdb_ticketdesk::CreateOrganizationInput {
            organization_id: "018f0000-0000-7000-8000-000000000098".into(),
            name: "retired promotion".into(),
            idempotency_key: "retired-promotion-first-write".into(),
        })
        .await
        .unwrap();
    assert_eq!(committed.commit_sequence, Some(1));
    drop(app);
    let promoted_lineage = ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        receipt.history_incarnation,
        riffdb_storage_api::LeadershipEpochV1::new(receipt.leadership_epoch).unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    let Some(v1::register_follower_response::Result::Receipt(_)) = promoted
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id(130),
                target: Some(v1::ReplicationFollowerTarget {
                    database_id: lineage.database_id().as_bytes().to_vec(),
                    history_incarnation: receipt.history_incarnation,
                    leadership_epoch: receipt.leadership_epoch,
                    hold_id: vec![4; 16],
                }),
                hold_budget_sequences: 100,
                expires_at_application_sequence: None,
            },
            &admin,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("seeded follower registration")
    };
    drop(promoted);
    fixture.configure_source_with_hold(
        "seeded",
        promoted_lineage,
        &replication,
        &fixture.endpoint("follower"),
        "04040404040404040404040404040404",
    );
    let mut seeded = fixture.start("seeded", Some("follower"));
    let mut reader = fixture.client("seeded").await;
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            let stats = reader
                .stats(
                    v1::StatsRequest {
                        request_id: request_id(131),
                    },
                    &admin,
                )
                .await;
            if stats.is_ok_and(|stats| stats.last_commit_sequence >= Some(1)) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the seeded follower applies the promoted primary's write");
    drop(reader);
    stop(&mut seeded);
    stop(&mut follower);

    // Ledger lost: the retired store still restarts and maintains.
    std::fs::remove_dir_all(
        fixture
            .root()
            .join("follower-backups/.maintenance/replication_promotion"),
    )
    .unwrap();
    follower = fixture.start("follower", Some("follower"));
    backup(&fixture, &admin, 140).await;
    stop(&mut follower);
    assert_one_exact_retirement(&fixture);

    // A contradictory receipt, the same operation still only attempted,
    // keeps the store fenced.
    let mut owner = owner(&fixture);
    let record = current_promotion(&owner).unwrap();
    let attempt = record.attempt();
    owner
        .persist_promotion_receipt(&ReplicationPromotionReceiptV1::attempted(
            attempt.request(),
            attempt.request_id(),
            attempt.principal().clone(),
            attempt.approval_id().cloned(),
            attempt.timestamp(),
        ))
        .unwrap();
    drop(owner);
    let refused = fixture.spawn("follower", Some("follower"));
    let readiness = refused
        .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
        .unwrap();
    assert!(
        readiness.starts_with("riffdbd-test-failure-v1\t"),
        "a contradictory receipt fences the retired store: {readiness}"
    );
}
