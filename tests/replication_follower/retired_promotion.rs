//! ADR-0379 over real catalog V3 daemons: a promotion reports completion and
//! readiness only once its retirement is durable, every process cut around
//! the retirement converges to one retired, ready primary, and a retired
//! store restarts, runs maintenance with its ledger intact or lost, stays
//! fenced on a contradictory receipt and seeds a new follower. A retired store
//! whose receipt is lost stays ready with a standing finding that only the
//! exact receipt or an audited acknowledgement clears.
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
use riffdb_types::{ServiceAuditPhaseV1, ServiceOperationV1};
use std::os::unix::process::ExitStatusExt;

const RECONCILIATION: &str = "RIFFDB_PROMOTION_RECONCILIATION_CRASH_EDGE";
const RETIREMENT: &str = "RIFFDB_PROMOTION_RETIREMENT_CRASH_EDGE";
const EDGE: &str = "RIFFDB_PROMOTION_ACKNOWLEDGEMENT_EDGE";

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
            accept_cutover_loss_operation_id: Vec::new(),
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
        let fixture = Fixture::with_peers(&[]);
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

async fn authenticated_health(
    fixture: &Fixture,
    admin: &CallMetadata,
    seed: u8,
) -> v1::AuthenticatedHealth {
    let health = fixture
        .client("follower")
        .await
        .health(
            v1::HealthRequest {
                request_id: Some(request_id(seed)),
            },
            admin,
        )
        .await
        .expect("authenticated health");
    let Some(v1::health_response::Result::Authenticated(health)) = health.result else {
        panic!("authenticated health expected: {health:?}")
    };
    health
}

const LEDGER: &str = "follower-backups/.maintenance/replication_promotion";
const ACKNOWLEDGEMENT: &str =
    "follower-backups/.maintenance/promotion-receipt-loss-acknowledgement.v1";

/// The promotion-receipt component, if health reports one: its status and
/// finding.
fn promotion_receipt(
    health: &v1::AuthenticatedHealth,
) -> Option<(v1::HealthComponentStatus, v1::PromotionReceiptFinding)> {
    let mut found = health.components.iter().filter(|component| {
        component.component == v1::HealthComponentKind::PromotionReceipt as i32
    });
    let component = found.next()?;
    assert!(found.next().is_none(), "one component: {health:?}");
    Some((
        v1::HealthComponentStatus::try_from(component.status).unwrap(),
        v1::PromotionReceiptFinding::try_from(component.promotion_receipt.unwrap()).unwrap(),
    ))
}

/// The finding never lowers readiness: every core component stays healthy.
fn assert_ready_core(health: &v1::AuthenticatedHealth) {
    for kind in [
        v1::HealthComponentKind::AuthoritativeStorage,
        v1::HealthComponentKind::Catalog,
        v1::HealthComponentKind::CommitCoordinator,
    ] {
        assert!(
            health
                .components
                .iter()
                .any(|component| component.component == kind as i32
                    && component.status == v1::HealthComponentStatus::Healthy as i32),
            "{kind:?} stays healthy: {health:?}"
        );
    }
    assert_ne!(
        health.status,
        v1::HealthStatus::NotReady as i32,
        "{health:?}"
    );
}

async fn acknowledge(
    fixture: &Fixture,
    metadata: &CallMetadata,
    seed: u8,
) -> Result<v1::PromotionReceiptLossAcknowledgement, riffdb_client_rust::ClientError> {
    fixture
        .client("follower")
        .await
        .acknowledge_promotion_receipt_loss(
            v1::AcknowledgePromotionReceiptLossRequest {
                request_id: request_id(seed),
            },
            metadata,
        )
        .await
        .map(|response| {
            v1::PromotionReceiptLossAcknowledgement::try_from(response.outcome).unwrap()
        })
}

/// Copies the flat receipt ledger with its owner-only permissions, as an
/// operator restoring it from a backup would.
fn copy_ledger(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir(to).unwrap();
    std::fs::set_permissions(to, std::fs::metadata(from).unwrap().permissions()).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        assert!(
            entry.file_type().unwrap().is_file(),
            "a flat receipt ledger"
        );
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

type AcknowledgementAuditRow = (ServiceAuditPhaseV1, Vec<u8>, Option<String>);

/// The acknowledgement's service-audit rows, in order: phase, request and
/// principal, read from the stopped store.
fn acknowledgement_audit(fixture: &Fixture) -> Vec<AcknowledgementAuditRow> {
    switchover_lineage::audit_rows(&fixture.database("follower"))
        .into_iter()
        .filter_map(|(_, row)| match row {
            Audit::Service(record)
                if record.operation() == ServiceOperationV1::AcknowledgePromotionReceiptLoss =>
            {
                assert!(record.targets().is_empty(), "the command names no target");
                Some((
                    record.phase(),
                    record.request_id().as_bytes().to_vec(),
                    record
                        .principal()
                        .map(|principal| principal.principal_id().as_str().to_owned()),
                ))
            }
            _ => None,
        })
        .collect()
}

// PRT-005 over real catalog V3 daemons: a retired store whose receipt is
// absent stays ready and reports the degraded promotion_receipt component;
// restoring the exact receipt clears it; the audited acknowledgement reports
// it acknowledged across restarts and is denied without administration
// authority; an acknowledgement of another promotion is ignored; and an
// acknowledgement beside a contradictory receipt does not lift the fence.
// req: PRT-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retired_store_without_its_receipt_stays_ready_and_reports_the_finding() {
    use v1::PromotionReceiptFinding as Finding;
    use v1::PromotionReceiptLossAcknowledgement as Outcome;
    let fixture = Fixture::with_peers(&[]);
    let Fenced {
        mut primary,
        mut follower,
        admin,
        request,
        ..
    } = fenced(&fixture, &[]).await;
    promote(&fixture, &admin, request).await;
    stop(&mut primary);
    let health = authenticated_health(&fixture, &admin, 149).await;
    assert_eq!(
        promotion_receipt(&health),
        None,
        "a joined receipt: {health:?}"
    );
    stop(&mut follower);
    let ledger = fixture.root().join(LEDGER);
    let saved = fixture.root().join("saved-promotion-ledger");
    copy_ledger(&ledger, &saved);

    // The receipt is lost: ready, degraded, with the standing finding.
    std::fs::remove_dir_all(&ledger).unwrap();
    follower = fixture.start("follower", Some("follower"));
    let health = authenticated_health(&fixture, &admin, 150).await;
    assert_eq!(
        health.status,
        v1::HealthStatus::Degraded as i32,
        "ready and degraded: {health:?}"
    );
    assert_ready_core(&health);
    assert_eq!(
        promotion_receipt(&health),
        Some((
            v1::HealthComponentStatus::Degraded,
            Finding::PromotionReceiptMissing
        ))
    );
    // Still a ready primary: offline maintenance runs.
    backup(&fixture, &admin, 151).await;
    stop(&mut follower);

    // Restoring the exact receipt clears the finding.
    assert!(!ledger.exists(), "no receipt was rewritten while lost");
    copy_ledger(&saved, &ledger);
    follower = fixture.start("follower", Some("follower"));
    let health = authenticated_health(&fixture, &admin, 153).await;
    assert_eq!(promotion_receipt(&health), None, "restored: {health:?}");
    assert_eq!(
        acknowledge(&fixture, &admin, 154).await.unwrap(),
        Outcome::ReceiptPresent
    );
    stop(&mut follower);
    let acknowledgement = fixture.root().join(ACKNOWLEDGEMENT);
    assert!(!acknowledgement.exists(), "nothing was lost");

    // Lost again. Authority without capability administration is denied,
    // audited, and acknowledges nothing.
    std::fs::remove_dir_all(&ledger).unwrap();
    follower = fixture.start("follower", Some("follower"));
    let fence = CallMetadata::authenticated(
        BearerCredential::new(
            &primary_fence::create_fence_capability_with_seed(
                &mut fixture.client("follower").await,
                &admin,
                155,
            )
            .await,
        )
        .unwrap(),
    );
    let denied = acknowledge(&fixture, &fence, 156).await;
    assert!(
        matches!(&denied, Err(riffdb_client_rust::ClientError::Public(public))
            if public.kind() == riffdb_errors::PublicErrorKind::AuthorizationDenied),
        "{denied:?}"
    );
    assert!(!acknowledgement.exists(), "a denial writes nothing");
    let health = authenticated_health(&fixture, &admin, 157).await;
    assert_eq!(
        promotion_receipt(&health),
        Some((
            v1::HealthComponentStatus::Degraded,
            Finding::PromotionReceiptMissing
        ))
    );

    // The audited acknowledgement: acknowledged, healthy and ready again,
    // and a retry is idempotent.
    assert_eq!(
        acknowledge(&fixture, &admin, 158).await.unwrap(),
        Outcome::Acknowledged
    );
    let health = authenticated_health(&fixture, &admin, 159).await;
    assert_eq!(
        promotion_receipt(&health),
        Some((v1::HealthComponentStatus::Healthy, Finding::Acknowledged))
    );
    assert_ready_core(&health);
    assert_eq!(
        acknowledge(&fixture, &admin, 160).await.unwrap(),
        Outcome::AlreadyAcknowledged
    );
    stop(&mut follower);
    let audit = acknowledgement_audit(&fixture);
    let rows = |seed: u8| {
        audit
            .iter()
            .filter(|(_, request, _)| *request == request_id(seed))
            .map(|(phase, _, principal)| (*phase, principal.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows(156),
        [(
            ServiceAuditPhaseV1::Denied,
            Some("replication-test-fence-operator".to_owned())
        )],
        "the denial is audited: {audit:?}"
    );
    for seed in [154, 158, 160] {
        let rows = rows(seed);
        assert_eq!(
            rows.iter().map(|(phase, _)| *phase).collect::<Vec<_>>(),
            [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
            "audited before and after: {audit:?}"
        );
        assert!(
            rows.iter()
                .all(|(_, principal)| principal.is_some() && *principal == rows[0].1),
            "one authenticated principal: {audit:?}"
        );
    }

    // The acknowledgement is durable across a restart.
    follower = fixture.start("follower", Some("follower"));
    let health = authenticated_health(&fixture, &admin, 161).await;
    assert_eq!(
        promotion_receipt(&health),
        Some((v1::HealthComponentStatus::Healthy, Finding::Acknowledged))
    );
    stop(&mut follower);

    // An acknowledgement of another promotion is ignored.
    let original = std::fs::read(&acknowledgement).unwrap();
    let record = current_promotion(&owner(&fixture)).unwrap();
    let other = riffdb_storage_redb::rebind_receipt_loss_acknowledgement_fixture(
        &original,
        record.administration_sequence().get() + 1,
    )
    .unwrap();
    std::fs::write(&acknowledgement, other).unwrap();
    follower = fixture.start("follower", Some("follower"));
    let health = authenticated_health(&fixture, &admin, 162).await;
    assert_eq!(
        promotion_receipt(&health),
        Some((
            v1::HealthComponentStatus::Degraded,
            Finding::PromotionReceiptMissing
        )),
        "another promotion's acknowledgement: {health:?}"
    );
    assert_eq!(
        acknowledge(&fixture, &admin, 163).await.unwrap(),
        Outcome::Acknowledged
    );
    stop(&mut follower);
    assert_eq!(std::fs::read(&acknowledgement).unwrap(), original);

    // An acknowledgement beside a contradictory receipt does not lift the
    // fence: the same operation still only attempted refuses the start.
    let mut owner = owner(&fixture);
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
    assert!(acknowledgement.exists());
    let refused = fixture.spawn("follower", Some("follower"));
    let readiness = refused
        .wait_for_readiness("riffdbd-", STARTUP_TIMEOUT)
        .unwrap();
    assert!(
        readiness.starts_with("riffdbd-test-failure-v1\t"),
        "an acknowledged loss beside a contradictory receipt stays fenced: {readiness}"
    );
}

// PRT-005 at runtime: the acknowledgement re-joins the receipt ledger as it
// stands while the daemon runs. A ledger restored after start is taken into
// custody and reported as receipt_present; a ledger that cannot be joined is
// a typed refusal that leaves readiness and the standing finding unchanged,
// and a retry acknowledges once the ledger is joinable again.
// req: PRT-005
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_runtime_acknowledgement_rejoins_the_ledger_without_lowering_readiness() {
    use v1::PromotionReceiptFinding as Finding;
    use v1::PromotionReceiptLossAcknowledgement as Outcome;
    let fixture = Fixture::with_peers(&[]);
    let Fenced {
        mut primary,
        mut follower,
        admin,
        request,
        ..
    } = fenced(&fixture, &[]).await;
    promote(&fixture, &admin, request).await;
    stop(&mut primary);
    stop(&mut follower);
    let ledger = fixture.root().join(LEDGER);
    let saved = fixture.root().join("saved-promotion-ledger");
    copy_ledger(&ledger, &saved);
    let missing = Some((
        v1::HealthComponentStatus::Degraded,
        Finding::PromotionReceiptMissing,
    ));

    // The ledger is lost before start and restored while the daemon runs.
    std::fs::remove_dir_all(&ledger).unwrap();
    follower = fixture.start("follower", Some("follower"));
    let health = authenticated_health(&fixture, &admin, 200).await;
    assert_eq!(promotion_receipt(&health), missing);
    copy_ledger(&saved, &ledger);
    assert_eq!(
        acknowledge(&fixture, &admin, 201).await.unwrap(),
        Outcome::ReceiptPresent,
        "a ledger restored at runtime is joined"
    );
    let health = authenticated_health(&fixture, &admin, 202).await;
    assert_eq!(promotion_receipt(&health), None, "restored: {health:?}");
    assert_ready_core(&health);
    backup(&fixture, &admin, 203).await;
    stop(&mut follower);
    let acknowledgement = fixture.root().join(ACKNOWLEDGEMENT);
    assert!(!acknowledgement.exists());

    // A contradictory ledger, the same operation still only attempted, kept
    // aside to plant while the daemon runs.
    std::fs::remove_dir_all(&ledger).unwrap();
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
    let contradictory = fixture.root().join("contradictory-promotion-ledger");
    copy_ledger(&ledger, &contradictory);
    std::fs::remove_dir_all(&ledger).unwrap();
    follower = fixture.start("follower", Some("follower"));
    let standing = |health: &v1::AuthenticatedHealth| {
        assert_eq!(
            health.status,
            v1::HealthStatus::Degraded as i32,
            "readiness is unchanged: {health:?}"
        );
        assert_ready_core(health);
        assert_eq!(promotion_receipt(health), missing, "the finding stands");
    };
    standing(&authenticated_health(&fixture, &admin, 205).await);

    // A ledger directory that fails custody refuses the re-join: typed,
    // nothing written, readiness and the finding unchanged.
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir(&ledger).unwrap();
        std::fs::set_permissions(&ledger, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    assert_eq!(
        acknowledge(&fixture, &admin, 206).await.unwrap(),
        Outcome::RefusedLedgerConflict
    );
    assert!(!acknowledgement.exists(), "a refusal writes nothing");
    standing(&authenticated_health(&fixture, &admin, 207).await);
    std::fs::remove_dir(&ledger).unwrap();

    // A contradictory receipt planted at runtime refuses the same way and
    // does not lift its fence; the next start applies it.
    copy_ledger(&contradictory, &ledger);
    assert_eq!(
        acknowledge(&fixture, &admin, 208).await.unwrap(),
        Outcome::RefusedLedgerConflict
    );
    assert!(!acknowledgement.exists(), "a refusal writes nothing");
    standing(&authenticated_health(&fixture, &admin, 209).await);
    std::fs::remove_dir_all(&ledger).unwrap();

    // The refusals left the standing finding in place, so the retried
    // acknowledgement still binds the retired promotion. Two concurrent
    // retries serialize on the exclusive maintenance owner: exactly one
    // writes the record, and the other either finds it already present or
    // finds the owner busy and writes nothing (storage_unavailable, safe to
    // retry).
    let (first, second) = tokio::join!(
        acknowledge(&fixture, &admin, 210),
        acknowledge(&fixture, &admin, 213)
    );
    let outcomes = [&first, &second];
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Ok(Outcome::Acknowledged)))
            .count(),
        1,
        "exactly one concurrent acknowledgement writes: {first:?} {second:?}"
    );
    assert!(
        outcomes.iter().all(|outcome| match outcome {
            Ok(outcome) => matches!(
                outcome,
                Outcome::Acknowledged | Outcome::AlreadyAcknowledged
            ),
            Err(riffdb_client_rust::ClientError::Public(public)) => {
                public.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable
            }
            Err(_) => false,
        }),
        "{first:?} {second:?}"
    );
    let written = std::fs::read(&acknowledgement).unwrap();
    let health = authenticated_health(&fixture, &admin, 211).await;
    assert_eq!(
        promotion_receipt(&health),
        Some((v1::HealthComponentStatus::Healthy, Finding::Acknowledged))
    );
    assert_ready_core(&health);
    // The maintenance the join admits still runs.
    backup(&fixture, &admin, 216).await;

    // The writer's request identity replayed returns its outcome under its
    // existing audit start, writing no record and no second terminal row.
    let writer = if matches!(first, Ok(Outcome::Acknowledged)) {
        210
    } else {
        213
    };
    assert_eq!(
        acknowledge(&fixture, &admin, writer).await.unwrap(),
        Outcome::Acknowledged
    );
    assert_eq!(std::fs::read(&acknowledgement).unwrap(), written);
    stop(&mut follower);

    // A crash after the record is durable and before its terminal audit row:
    // the same request identity replayed after restart returns the original
    // outcome and closes the orphaned start exactly once.
    std::fs::remove_file(&acknowledgement).unwrap();
    let mut cut = fixture.start_with_env("follower", Some("follower"), &[(EDGE, "abort-synced")]);
    assert!(acknowledge(&fixture, &admin, 220).await.is_err());
    let exit = cut
        .wait_for_exit(std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(exit.status.signal(), Some(6), "the cut aborts");
    assert!(
        acknowledgement.exists(),
        "the record was durable before the cut"
    );
    follower = fixture.start("follower", Some("follower"));
    for _ in 0..2 {
        assert_eq!(
            acknowledge(&fixture, &admin, 220).await.unwrap(),
            Outcome::Acknowledged,
            "a replay returns the original outcome"
        );
    }
    stop(&mut follower);

    // A failure after the record was renamed into place is an unknown
    // outcome, audited as uncertain; a new request finds the record.
    std::fs::remove_file(&acknowledgement).unwrap();
    follower = fixture.start_with_env("follower", Some("follower"), &[(EDGE, "fail-renamed")]);
    let uncertain = acknowledge(&fixture, &admin, 222).await;
    assert!(
        matches!(&uncertain, Err(riffdb_client_rust::ClientError::Public(public))
            if public.kind() == riffdb_errors::PublicErrorKind::OutcomeUnknown),
        "{uncertain:?}"
    );
    assert!(acknowledgement.exists());
    assert_eq!(
        acknowledge(&fixture, &admin, 223).await.unwrap(),
        Outcome::AlreadyAcknowledged
    );
    stop(&mut follower);

    let audit = acknowledgement_audit(&fixture);
    let phases = |seed: u8| {
        audit
            .iter()
            .filter(|(_, request, _)| *request == request_id(seed))
            .map(|(phase, _, _)| *phase)
            .collect::<Vec<_>>()
    };
    for seed in [206, 208] {
        assert_eq!(
            phases(seed),
            [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Failed],
            "a refusal is audited as failed: {audit:?}"
        );
    }
    assert_eq!(
        phases(201),
        [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
        "{audit:?}"
    );
    for (seed, terminal) in [
        (220, ServiceAuditPhaseV1::Succeeded),
        (222, ServiceAuditPhaseV1::OutcomeUncertain),
        (223, ServiceAuditPhaseV1::Succeeded),
    ] {
        assert_eq!(
            phases(seed),
            [ServiceAuditPhaseV1::Started, terminal],
            "exactly one terminal row: {audit:?}"
        );
    }
    for (seed, outcome) in [(210, &first), (213, &second)] {
        let terminal = if outcome.is_ok() {
            ServiceAuditPhaseV1::Succeeded
        } else {
            ServiceAuditPhaseV1::Failed
        };
        assert_eq!(
            phases(seed),
            [ServiceAuditPhaseV1::Started, terminal],
            "one start and one terminal row, the replay adding none: {audit:?}"
        );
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
    let fixture = Fixture::with_peers(&["seeded"]);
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
