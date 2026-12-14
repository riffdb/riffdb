//! Catalog V3 promotion layouts over real daemons (ADR-0395, ADR-0326
//! decision 15): two lossless switchovers keep the incarnation and write only
//! start, control and success, each control record naming the fact that
//! minted the incarnation; a later failover writes its inheritance fact.
//! Every switchover demotes the former primary in place and re-attaches it.
// req: CVT-015, CVT-003, REP-011, REP-005, PRT-001, PRT-004
use super::{primary_fence, support::*, workload};
use riffdb_client_rust::{BearerCredential, CallMetadata, RiffDbClient, v1};
use riffdb_storage_api::{
    AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
    AuthoritativeNamespaceV1, AuthoritativeTransactionV3, ChangelogAttributionV3,
    SourceInheritanceCauseV1, StorageScanLimit, StoredAdministrationAuditRecordV1 as Audit,
    StoredPromotionAdministrationV1,
};
use riffdb_storage_api::{
    EvidencePageLimit, HistoricalEvidenceCursor, HistoricalEvidencePage, StorageErrorKind,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession, StructuralFindingCode,
};
use riffdb_types::AdministrationSequence;

pub(super) const PRIMARY: &str = "primary";
pub(super) const FOLLOWER: &str = "follower";

pub(super) fn target(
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

pub(super) async fn register(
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

/// A primary `A` with one registered, attached follower `B`, both started
/// with their own process environment.
pub(super) struct Pair {
    pub(super) a: riffdb_testkit_server::process::ChildProcessController,
    pub(super) b: riffdb_testkit_server::process::ChildProcessController,
    pub(super) lineage: riffdb_storage_api::ChangelogLineageV3,
    pub(super) admin: CallMetadata,
    pub(super) fence: CallMetadata,
    pub(super) replication: String,
    pub(super) generation: u64,
}

pub(super) async fn pair(
    fixture: &Fixture,
    a_environment: &[(&str, &str)],
    b_environment: &[(&str, &str)],
) -> Pair {
    let mut a = fixture.start(PRIMARY, None);
    stop(&mut a);
    let (lineage, admin, _) = seed_primary(&fixture.database(PRIMARY));
    let a = fixture.start_with_env(PRIMARY, None, a_environment);
    let mut control = fixture.client(PRIMARY).await;
    let replication = create_replication_capability(&mut control, &admin).await;
    workload::deploy(&mut control, &admin).await;
    let fence = CallMetadata::authenticated(
        BearerCredential::new(&primary_fence::create_fence_capability(&mut control, &admin).await)
            .unwrap(),
    );
    let first = target(lineage, lineage.leadership_epoch().get(), 1);
    let generation = register(&mut control, &admin, first, 40).await;
    drop(control);
    fixture.configure_follower(lineage, &replication);
    let b = fixture.start_with_env(FOLLOWER, Some("follower"), b_environment);
    caught_up(fixture, PRIMARY, FOLLOWER, &admin).await;
    Pair {
        a,
        b,
        lineage,
        admin,
        fence,
        replication,
        generation,
    }
}

/// Waits until `follower` has applied every commit `primary` reports.
pub(super) async fn caught_up(
    fixture: &Fixture,
    primary: &str,
    follower: &str,
    admin: &CallMetadata,
) {
    let request = || v1::StatsRequest {
        request_id: request_id(251),
    };
    let target = fixture
        .client(primary)
        .await
        .stats(request(), admin)
        .await
        .unwrap()
        .last_commit_sequence;
    let mut reader = fixture.client(follower).await;
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            if reader
                .stats(request(), admin)
                .await
                .is_ok_and(|stats| stats.last_commit_sequence >= target)
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the follower applies the primary's commits");
}

/// Phase 1 of a switchover: drain and demote `from` to a fenced standby.
pub(super) async fn prepare(
    fixture: &Fixture,
    from: &str,
    fence: &CallMetadata,
    current: v1::ReplicationFollowerTarget,
    generation: u64,
    seed: u8,
) -> v1::DemotePrimaryToFollowerRequest {
    let prepare = v1::DemotePrimaryToFollowerRequest {
        request_id: request_id(seed),
        fence_operation_id: request_id(seed + 1),
        target: Some(current),
        registration_generation: generation,
        ..Default::default()
    };
    let Some(v1::demote_primary_to_follower_response::Result::Receipt(handoff)) = fixture
        .client(from)
        .await
        .demote_primary_to_follower(prepare.clone(), fence)
        .await
        .unwrap()
        .result
    else {
        panic!("demotion handoff receipt")
    };
    assert!(!handoff.attached_as_follower);
    prepare
}

/// The lossless promotion of a switchover begun by [`prepare`] at `seed`.
pub(super) fn promotion(
    current: v1::ReplicationFollowerTarget,
    generation: u64,
    seed: u8,
) -> v1::PromoteFollowerRequest {
    v1::PromoteFollowerRequest {
        request_id: request_id(seed + 2),
        operation_id: request_id(seed + 3),
        fence_operation_id: request_id(seed + 1),
        target: Some(current),
        registration_generation: generation,
        lossless_switchover: true,
        accept_cutover_loss_operation_id: Vec::new(),
    }
}

/// The attachment of the demoted primary to `to` at the anchor of `receipt`.
pub(super) fn attachment(
    fixture: &Fixture,
    to: &str,
    prepare: v1::DemotePrimaryToFollowerRequest,
    receipt: &v1::FollowerPromotionReceipt,
    reattach_hold: u8,
    seed: u8,
) -> v1::DemotePrimaryToFollowerRequest {
    v1::DemotePrimaryToFollowerRequest {
        request_id: request_id(seed + 5),
        new_source_endpoint: fixture.endpoint(to),
        new_source_server_name: "127.0.0.1".into(),
        new_follower_hold_id: vec![reattach_hold; 16],
        new_leadership_epoch: receipt.leadership_epoch,
        handoff_promotion_receipt: receipt.handoff_promotion_receipt.clone(),
        new_source_trust_root_path: fixture.root().join("ca.crt").display().to_string(),
        new_source_credential_path: fixture
            .root()
            .join("replication.token")
            .display()
            .to_string(),
        ..prepare
    }
}

/// Sends phase 2 to `from` and requires it to report itself attached.
pub(super) async fn attach(
    fixture: &Fixture,
    from: &str,
    fence: &CallMetadata,
    request: v1::DemotePrimaryToFollowerRequest,
) {
    let Some(v1::demote_primary_to_follower_response::Result::Receipt(attached)) = fixture
        .client(from)
        .await
        .demote_primary_to_follower(request, fence)
        .await
        .unwrap()
        .result
    else {
        panic!("demotion attachment receipt")
    };
    assert!(attached.attached_as_follower);
}

/// One `riffdb follower switchover`: drain and demote `from`, promote `to`
/// losslessly, register `from` on `to` and attach it at `S_handoff + 1`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn switchover(
    fixture: &Fixture,
    from: &str,
    to: &str,
    admin: &CallMetadata,
    fence: &CallMetadata,
    current: v1::ReplicationFollowerTarget,
    generation: u64,
    reattach_hold: u8,
    seed: u8,
) -> (v1::FollowerPromotionReceipt, u64) {
    let prepared = prepare(fixture, from, fence, current.clone(), generation, seed).await;
    let mut promoted = fixture.client(to).await;
    let receipt = promoted
        .promote_follower(promotion(current.clone(), generation, seed), admin)
        .await
        .unwrap()
        .receipt
        .unwrap();
    let reattached = v1::ReplicationFollowerTarget {
        leadership_epoch: receipt.leadership_epoch,
        hold_id: vec![reattach_hold; 16],
        ..current
    };
    let next_generation = register(&mut promoted, admin, reattached, seed + 4).await;
    attach(
        fixture,
        from,
        fence,
        attachment(fixture, to, prepared, &receipt, reattach_hold, seed),
    )
    .await;
    (receipt, next_generation)
}

/// The replication role node `name` reports.
pub(super) async fn role(
    fixture: &Fixture,
    name: &str,
    admin: &CallMetadata,
) -> v1::ReplicationRole {
    let stats = fixture
        .client(name)
        .await
        .stats(
            v1::StatsRequest {
                request_id: request_id(250),
            },
            admin,
        )
        .await
        .unwrap();
    v1::ReplicationRole::try_from(stats.replication.expect("replication statistics").role).unwrap()
}

/// The lossless anchor: one continuous Promotion transaction at
/// `S_handoff + 1` with exactly three Audit puts and no stamp of a new
/// incarnation (no source allocator, incarnation or watermark mutation).
fn assert_switchover_anchor(receipt: &v1::FollowerPromotionReceipt, incarnation: u64) {
    assert_eq!(receipt.history_incarnation, incarnation);
    assert_eq!(receipt.application_rpo, 0);
    let anchor = AuthoritativeTransactionV3::decode(&receipt.handoff_promotion_receipt).unwrap();
    assert_eq!(anchor.attribution(), ChangelogAttributionV3::Promotion);
    let binding = anchor.binding();
    assert_eq!(binding.history_incarnation, incarnation);
    let predecessor = binding.predecessor.expect("a continuous anchor");
    assert_eq!(predecessor.get() + 1, binding.sequence.get());
    let audits = anchor
        .mutations()
        .iter()
        .filter(|mutation| mutation.namespace() == AuthoritativeNamespaceV1::Audit)
        .count();
    assert_eq!(audits, 3, "start, control and success only");
    assert!(
        anchor.mutations().iter().all(|mutation| {
            [
                AuthoritativeNamespaceV1::Audit,
                AuthoritativeNamespaceV1::AuditByRequest,
                AuthoritativeNamespaceV1::NextAdministrationSequence,
            ]
            .into_iter()
            .any(|namespace| mutation.namespace() == namespace)
        }),
        "a switchover changes no lineage stamp"
    );
    let applied = binding.predecessor_frontier.administration().unwrap().get();
    assert_eq!(
        binding.covered_frontier.administration().unwrap().get(),
        applied + 3
    );
}

pub(super) fn audit_rows(path: &std::path::Path) -> Vec<(AdministrationSequence, Audit)> {
    let ports = open_primary(path);
    let mut rows = Vec::new();
    let mut after = None;
    // Bounded pages to the exact end; the drill writes far fewer pages.
    for _ in 0..16 {
        let scan = ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(
                after,
                StorageScanLimit::new(256).unwrap(),
            ))
            .unwrap();
        let (records, next) = match scan {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
            AdministrationAuditScan::ExactEnd { records } => (records, None),
        };
        rows.extend(records.into_iter().map(|row| {
            let value = row.value().clone();
            (value.administration_sequence(), value)
        }));
        match next {
            Some(next) => after = Some(next),
            None => return rows,
        }
    }
    panic!("bounded audit inventory must end");
}

/// What the ordinary source open's complete start-up validation decided: a
/// refusal before any evidence page, or the structural findings it reported
/// and whether it finished clean.
pub(super) fn source_open(
    path: &std::path::Path,
) -> Result<(Vec<StructuralFindingCode>, bool), StorageErrorKind> {
    let store = riffdb_storage_redb::RedbStore::open(path).map_err(|error| error.kind())?;
    let mut session = store
        .begin_structural_evidence(startup_inputs())
        .map_err(|error| error.kind())?;
    let database_id = session.database_id();
    let session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).unwrap();
    let mut findings = Vec::new();
    let mut structural = StructuralEvidenceCursor::start(database_id, session_id);
    let structural_end = loop {
        match session.read_structural_evidence(structural, limit).unwrap() {
            StructuralEvidencePage::Page {
                findings: page,
                next,
                ..
            } => {
                findings.extend(page.iter().map(|finding| finding.code()));
                structural = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let mut historical = HistoricalEvidenceCursor::start(database_id, session_id);
    let historical_end = loop {
        match session.read_historical_evidence(historical, limit).unwrap() {
            HistoricalEvidencePage::Page { next, .. } => historical = next,
            HistoricalEvidencePage::ExactEnd(end) => break end,
        }
    };
    let clean = session.finish(structural_end, historical_end).is_ok();
    Ok((findings, clean))
}

/// The offline integrity scrub of a stopped store.
pub(super) fn scrub_passes(path: &std::path::Path) -> bool {
    riffdb_storage_redb::RedbOfflineIntegrityScrub::from_inputs(path, startup_inputs())
        .run()
        .is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_v3_switchover_writes_no_inheritance_fact_and_failover_does() {
    let fixture = Fixture::with_peers(&[]);
    let Pair {
        mut a,
        mut b,
        lineage,
        admin,
        fence,
        generation,
        ..
    } = pair(&fixture, &[], &[]).await;
    let epoch = lineage.leadership_epoch().get();
    let first = target(lineage, epoch, 1);

    // A to B, then B back to A: the same incarnation at two later epochs.
    let (one, generation) = switchover(
        &fixture, PRIMARY, FOLLOWER, &admin, &fence, first, generation, 2, 50,
    )
    .await;
    assert_switchover_anchor(&one, lineage.history_incarnation());
    assert_eq!(one.leadership_epoch, epoch + 1);
    // REP-011: the swapped roles are persisted. Both nodes restart under
    // their original configuration, A's a primary's and B's a follower's,
    // and come back as B the primary and A its follower.
    assert_eq!(
        role(&fixture, PRIMARY, &admin).await,
        v1::ReplicationRole::Follower
    );
    stop(&mut a);
    stop(&mut b);
    b = fixture.start(FOLLOWER, Some("follower"));
    a = fixture.start(PRIMARY, None);
    assert_eq!(
        role(&fixture, FOLLOWER, &admin).await,
        v1::ReplicationRole::Primary
    );
    assert_eq!(
        role(&fixture, PRIMARY, &admin).await,
        v1::ReplicationRole::Follower
    );
    let (two, generation) = switchover(
        &fixture,
        FOLLOWER,
        PRIMARY,
        &admin,
        &fence,
        target(lineage, epoch + 1, 2),
        generation,
        3,
        60,
    )
    .await;
    assert_switchover_anchor(&two, lineage.history_incarnation());
    assert_eq!(two.leadership_epoch, epoch + 2);

    // Both switchover stores restart and pass cold validation: A is the
    // primary of the second switchover, B its re-attached follower.
    stop(&mut b);
    stop(&mut a);
    // PRT-001's accepted chain (ADR-0379 decision 5): A's one retained chain
    // holds B's retirement at (N, e+1), replicated, then its own at (N, e+2),
    // each exactly matching its control row, and both are accepted at source
    // open and by the offline scrub.
    let rows = audit_rows(&fixture.database(PRIMARY));
    let retirements: Vec<_> = rows
        .iter()
        .filter_map(|(_, row)| match row {
            Audit::PromotionRetirement(retirement) => Some(retirement),
            _ => None,
        })
        .collect();
    let controls: Vec<_> = rows
        .iter()
        .filter_map(|(_, row)| match row {
            Audit::Promotion(record) => Some(record.administration_sequence()),
            _ => None,
        })
        .collect();
    assert_eq!(
        retirements
            .iter()
            .map(|retirement| (
                retirement.lineage().history_incarnation(),
                retirement.lineage().leadership_epoch().get(),
                retirement.control_sequence()
            ))
            .collect::<Vec<_>>(),
        vec![
            (lineage.history_incarnation(), epoch + 1, controls[0]),
            (lineage.history_incarnation(), epoch + 2, controls[1]),
        ]
    );
    assert_eq!(
        source_open(&fixture.database(PRIMARY)),
        Ok((Vec::new(), true))
    );
    assert!(scrub_passes(&fixture.database(PRIMARY)));
    a = fixture.start(PRIMARY, None);
    b = fixture.start(FOLLOWER, Some("follower"));

    // A failover of the same store: fence A, promote B with a new incarnation.
    let current = target(lineage, epoch + 2, 3);
    let mut fenced = fixture.client(PRIMARY).await;
    let Some(v1::fence_replication_primary_response::Result::Receipt(_)) = fenced
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(70),
                operation_id: request_id(71),
                target: Some(current.clone()),
                registration_generation: generation,
            },
            &fence,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("fence receipt")
    };
    drop(fenced);
    let failover = fixture
        .client(FOLLOWER)
        .await
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(72),
                operation_id: request_id(73),
                fence_operation_id: request_id(71),
                target: Some(current),
                registration_generation: generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &admin,
        )
        .await
        .unwrap()
        .receipt
        .unwrap();
    assert_eq!(
        failover.history_incarnation,
        lineage.history_incarnation() + 1
    );
    assert_eq!(failover.leadership_epoch, epoch + 3);
    assert!(failover.handoff_promotion_receipt.is_empty());
    stop(&mut a);
    // The failover store restarts and passes cold validation too.
    stop(&mut b);
    b = fixture.start(FOLLOWER, Some("follower"));
    stop(&mut b);

    // B's store holds all three promotions as history.
    let rows = audit_rows(&fixture.database(FOLLOWER));
    let origin = rows
        .iter()
        .find_map(|(sequence, row)| {
            matches!(row, Audit::NativeCatalogTransition(_)).then_some(*sequence)
        })
        .expect("the catalog origin fact");
    let promotions: Vec<&StoredPromotionAdministrationV1> = rows
        .iter()
        .filter_map(|(_, row)| match row {
            Audit::Promotion(record) => Some(record.as_ref()),
            _ => None,
        })
        .collect();
    assert_eq!(promotions.len(), 3);
    let administration = |sequence: u64| AdministrationSequence::new(sequence).unwrap();
    let mut minted_by = None;
    for (record, receipt) in promotions[..2].iter().zip([&one, &two]) {
        let applied = record
            .attempt()
            .selection()
            .unwrap()
            .applied()
            .frontier()
            .administration()
            .unwrap()
            .get();
        assert_eq!(record.inheritance_sequence(), None);
        assert_eq!(record.started_sequence(), administration(applied + 1));
        assert_eq!(
            record.administration_sequence(),
            administration(applied + 2)
        );
        assert_eq!(record.succeeded_sequence(), administration(applied + 3));
        assert_eq!(
            record.administration_sequence().get(),
            receipt.administration_sequence
        );
        let reference = record.incarnation_fact().expect("field 17");
        // The incarnation began at the catalog origin, and both switchovers
        // name the same minting fact.
        assert_eq!(reference.administration_sequence(), origin);
        assert_eq!(*minted_by.get_or_insert(reference), reference);
        assert!(
            !rows
                .iter()
                .any(|(sequence, row)| *sequence == administration(applied + 1)
                    && matches!(row, Audit::SourceInheritance(_))),
            "a switchover writes no inheritance fact"
        );
    }
    // B held both switchover retirements as history while it followed, and
    // its failover promotion wrote its own (PRT-004).
    assert_eq!(
        rows.iter()
            .filter_map(|(_, row)| match row {
                Audit::PromotionRetirement(retirement) => Some((
                    retirement.lineage().history_incarnation(),
                    retirement.lineage().leadership_epoch().get(),
                    retirement.control_sequence(),
                )),
                _ => None,
            })
            .collect::<Vec<_>>(),
        promotions
            .iter()
            .zip([
                (lineage.history_incarnation(), epoch + 1),
                (lineage.history_incarnation(), epoch + 2),
                (lineage.history_incarnation() + 1, epoch + 3),
            ])
            .map(|(record, (incarnation, at))| (incarnation, at, record.administration_sequence()))
            .collect::<Vec<_>>()
    );
    let failed_over = promotions[2];
    assert_eq!(failed_over.incarnation_fact(), None);
    let inheritance = failed_over.inheritance_sequence().expect("four items");
    assert_eq!(failed_over.started_sequence().get(), inheritance.get() + 1);
    assert_eq!(
        failed_over.succeeded_sequence().get(),
        inheritance.get() + 3
    );
    let fact = rows
        .iter()
        .find_map(|(sequence, row)| match row {
            Audit::SourceInheritance(fact) if *sequence == inheritance => Some(fact),
            _ => None,
        })
        .expect("the failover's inheritance fact");
    let parts = fact.value().parts();
    assert_eq!(parts.cause, SourceInheritanceCauseV1::Promotion);
    assert_eq!(parts.original_origin.administration_sequence(), origin);
    assert_eq!(
        parts.original_origin.digest().as_bytes(),
        &minted_by.unwrap().canonical_envelope_digest(),
        "field 17 and the inheritance fact name the same origin bytes"
    );
    assert_eq!(
        parts.successor_lineage.history_incarnation(),
        lineage.history_incarnation() + 1
    );
    assert_eq!(
        parts.predecessor_history.lineage().history_incarnation(),
        lineage.history_incarnation()
    );
}
