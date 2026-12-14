//! ADR-0395 over real catalog V3 daemons, with process cuts and forgeries
//! from test fixtures: every cut around a switchover's cutover commit and
//! its demotion commit converges on restart with an exact retry that
//! replays, and a forged field-17 reference is refused at the cutover
//! commit, at the demotion and at the cold source open, as is a control
//! record whose stored sequence implies the other item count.
// req: CVT-015, REP-011, REC-001
use super::{
    support::*,
    switchover_lineage::{
        FOLLOWER, PRIMARY, Pair, attach, attachment, pair, prepare, promotion, register, target,
    },
};
use riffdb_client_rust::v1;
use riffdb_storage_api::{
    AuthoritativeTransactionV3, ChangelogHistoryPointV3, ChangelogLineageV3, LeadershipEpochV1,
    PromotionIncarnationFactReferenceV1, ReplicationSourceHoldIdV1, StorageErrorKind,
    StoredPromotionAdministrationV1,
};
use riffdb_storage_redb::{
    PromotionDiscoveryV1 as Found, RedbMaintenanceStorage, SwitchoverControlForgeryV1 as Forgery,
    audit_row_digest_fixture, forge_switchover_anchor_receipt_fixture,
    resolve_anchor_control_fixture,
};
use riffdb_types::{AdministrationSequence, ServiceIngressKindV1};
use std::os::unix::process::ExitStatusExt;
use std::time::Duration;

const CUTOVER: &str = "RIFFDB_PROMOTION_CUTOVER_CRASH_EDGE";
const DEMOTION: &str = "RIFFDB_DEMOTION_CUTOVER_CRASH_EDGE";

fn owner(fixture: &Fixture, name: &str) -> RedbMaintenanceStorage {
    RedbMaintenanceStorage::open_for_promotion_recovery(
        fixture.database(name),
        fixture.root().join(format!("{name}-backups")),
    )
    .unwrap()
}

fn aborted(child: &mut riffdb_testkit_server::process::ChildProcessController, edge: &str) {
    let exit = child.wait_for_exit(Duration::from_secs(30)).unwrap();
    assert_eq!(exit.status.signal(), Some(6), "{edge}: the cut aborts");
}

/// Three forged references beside the honest one: its sequence with another
/// digest, its digest at another sequence, and a retained row that mints
/// nothing, named by its own exact digest.
fn forgeries(
    path: &std::path::Path,
    honest: PromotionIncarnationFactReferenceV1,
) -> [(&'static str, PromotionIncarnationFactReferenceV1); 3] {
    let minted = honest.administration_sequence();
    let other = AdministrationSequence::new(minted.get() + 1).unwrap();
    let mut digest = honest.canonical_envelope_digest();
    digest[0] ^= 1;
    let unminting = audit_row_digest_fixture(path, other)
        .unwrap()
        .expect("a retained row after the minting fact");
    [
        (
            "wrong digest",
            PromotionIncarnationFactReferenceV1::new(minted, digest),
        ),
        (
            "wrong sequence",
            PromotionIncarnationFactReferenceV1::new(other, honest.canonical_envelope_digest()),
        ),
        (
            "non-minting row",
            PromotionIncarnationFactReferenceV1::new(other, unminting),
        ),
    ]
}

// A forged field-17 reference is refused at each place ADR-0395 decision 3
// checks it, each on its own: the cutover commit, the demotion of the former
// primary, and the cold source open's anchor walk. None writes a byte, and
// the honest switchover then completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forged_field_17_references_are_refused_at_the_cutover_the_demotion_and_the_cold_open() {
    let fixture = Fixture::with_peers(&[]);
    let Pair {
        mut a,
        mut b,
        lineage,
        admin,
        fence,
        generation,
        ..
    } = pair(&fixture, &[], &[(CUTOVER, "anchor")]).await;
    let epoch = lineage.leadership_epoch().get();
    let current = target(lineage, epoch, 1);
    let prepared = prepare(&fixture, PRIMARY, &fence, current.clone(), generation, 50).await;
    let request = promotion(current, generation, 50);
    assert!(
        fixture
            .client(FOLLOWER)
            .await
            .promote_follower(request.clone(), &admin)
            .await
            .is_err()
    );
    aborted(&mut b, "anchor");

    // The cutover commit, at the attempt the daemon left CutoverPending.
    let mut promoting = owner(&fixture, FOLLOWER);
    let attempt = promoting
        .promotion_receipts()
        .unwrap()
        .receipts()
        .iter()
        .find(|receipt| !receipt.is_terminal())
        .cloned()
        .expect("the pending attempt");
    let ingress = ServiceIngressKindV1::Grpc;
    let honest = promoting
        .promotion_record(attempt.clone(), now(), ingress)
        .unwrap()
        .incarnation_fact()
        .expect("field 17");
    let forged = forgeries(&fixture.database(FOLLOWER), honest);
    for (name, reference) in forged {
        let record = StoredPromotionAdministrationV1::new_catalog_bound(
            attempt.clone(),
            now(),
            ingress,
            Some(reference),
        )
        .unwrap();
        assert_eq!(
            promoting
                .apply_promotion_cutover(&record)
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData,
            "the cutover refuses a {name}"
        );
        assert!(
            matches!(promoting.discover_promotion().unwrap(), Found::None),
            "{name}: nothing is committed"
        );
    }
    drop(promoting);
    // Uncommitted, the attempt restarts restricted to its exact retry, and
    // ordinary readiness follows only the retry's completion.
    b = super::promotion_retry::restricted(&fixture, None);
    let mut retry = request;
    retry.request_id = request_id(90);
    let receipt = fixture
        .client(FOLLOWER)
        .await
        .promote_follower(retry, &admin)
        .await
        .unwrap()
        .receipt
        .unwrap();
    b.wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
        .unwrap();
    assert_eq!(receipt.history_incarnation, lineage.history_incarnation());
    assert_eq!(receipt.leadership_epoch, epoch + 1);
    register(
        &mut fixture.client(FOLLOWER).await,
        &admin,
        target(lineage, epoch + 1, 2),
        54,
    )
    .await;

    // The demotion, through the storage owner the daemon drives: the forged
    // anchor receipts are self-consistent, so only the minting-fact check
    // can refuse them.
    stop(&mut a);
    let anchor = AuthoritativeTransactionV3::decode(&receipt.handoff_promotion_receipt).unwrap();
    let binding = anchor.binding();
    let handoff = ChangelogHistoryPointV3::new(
        binding.predecessor.unwrap(),
        binding.prior_history_hash,
        binding.predecessor_frontier,
    );
    let successor = ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        lineage.history_incarnation(),
        LeadershipEpochV1::new(epoch + 1).unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap();
    let mut demoting = RedbMaintenanceStorage::acquire_for_startup_recovery(
        fixture.database(PRIMARY),
        fixture.root().join("primary-backups"),
    )
    .unwrap();
    for (name, reference) in forged {
        let forged_receipt =
            forge_switchover_anchor_receipt_fixture(&receipt.handoff_promotion_receipt, reference)
                .unwrap();
        assert_ne!(forged_receipt, receipt.handoff_promotion_receipt);
        assert_eq!(
            demoting
                .apply_demotion_to_attached_follower(
                    handoff,
                    successor,
                    ReplicationSourceHoldIdV1::new([2; 16]).unwrap(),
                    &forged_receipt,
                )
                .unwrap_err()
                .kind(),
            StorageErrorKind::CorruptData,
            "the demotion refuses a {name}"
        );
        assert_eq!(
            demoting.read_attached_follower_history_state().unwrap(),
            None,
            "{name}: the former primary stays unattached"
        );
    }
    drop(demoting);
    a = fixture.start(PRIMARY, None);
    attach(
        &fixture,
        PRIMARY,
        &fence,
        attachment(&fixture, FOLLOWER, prepared, &receipt, 2, 50),
    )
    .await;

    // The cold source open's anchor walk over both stopped stores, the
    // promoted primary and its re-attached follower: the honest rows pass,
    // and each forged control row is refused, as is one whose stored control
    // sequence implies four items.
    stop(&mut a);
    stop(&mut b);
    for name in [FOLLOWER, PRIMARY] {
        let path = fixture.database(name);
        resolve_anchor_control_fixture(&path, None).unwrap();
        for (forgery, reference) in forged {
            assert!(
                resolve_anchor_control_fixture(&path, Some(Forgery::Reference(reference))).is_err(),
                "{name}: the cold open refuses a {forgery}"
            );
        }
        assert!(
            resolve_anchor_control_fixture(&path, Some(Forgery::ShiftedControlSequence)).is_err(),
            "{name}: a stored control sequence implying four items refuses"
        );
    }
}

// Every process cut around a switchover's two commits: the cutover on the
// promoted node and the demotion on the former primary, each just before and
// just after its commit. The cut reports no completion; the restart
// converges, an exact retry replays, and the former primary ends attached to
// the promoted one at the switchover anchor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_cut_around_the_switchover_cutover_and_demotion_commits_converges() {
    for (variable, edge, committed) in [
        (CUTOVER, "anchor", false),
        (CUTOVER, "committed", true),
        (DEMOTION, "before-commit", false),
        (DEMOTION, "committed", true),
    ] {
        let fixture = Fixture::with_peers(&[]);
        let cut = [(variable, edge)];
        let (a_environment, b_environment) = if variable == CUTOVER {
            (&[][..], &cut[..])
        } else {
            (&cut[..], &[][..])
        };
        let Pair {
            mut a,
            mut b,
            lineage,
            admin,
            fence,
            generation,
            ..
        } = pair(&fixture, a_environment, b_environment).await;
        let epoch = lineage.leadership_epoch().get();
        let current = target(lineage, epoch, 1);
        let prepared = prepare(&fixture, PRIMARY, &fence, current.clone(), generation, 50).await;
        let request = promotion(current, generation, 50);
        let promote = |request: v1::PromoteFollowerRequest| {
            let fixture = &fixture;
            let admin = &admin;
            async move {
                fixture
                    .client(FOLLOWER)
                    .await
                    .promote_follower(request, admin)
                    .await
            }
        };
        let first = if variable == CUTOVER {
            assert!(promote(request.clone()).await.is_err(), "{edge}");
            aborted(&mut b, edge);
            match owner(&fixture, FOLLOWER).discover_promotion().unwrap() {
                Found::None => assert!(!committed, "{edge}: the cutover was durable"),
                Found::Unretired(_) => assert!(committed, "{edge}: committed only once durable"),
                Found::Retired(_) => panic!("{edge}: retired before its receipt"),
            }
            let mut retry = request.clone();
            retry.request_id = request_id(90);
            if committed {
                b = fixture.start(FOLLOWER, Some("follower"));
                promote(retry).await.unwrap().receipt.unwrap()
            } else {
                // Uncommitted, the attempt restarts restricted to its exact
                // retry; ordinary readiness follows only its completion.
                b = super::promotion_retry::restricted(&fixture, None);
                let receipt = promote(retry).await.unwrap().receipt.unwrap();
                b.wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
                    .unwrap();
                receipt
            }
        } else {
            promote(request.clone()).await.unwrap().receipt.unwrap()
        };
        assert_eq!(
            first.history_incarnation,
            lineage.history_incarnation(),
            "{edge}"
        );
        assert_eq!(first.leadership_epoch, epoch + 1, "{edge}");
        // The exact retry replays the one promotion.
        let mut replay = request;
        replay.request_id = request_id(91);
        let replayed = promote(replay).await.unwrap().receipt.unwrap();
        assert!(replayed.replayed, "{edge}");
        assert_eq!(
            replayed.administration_sequence, first.administration_sequence,
            "{edge}"
        );
        assert_eq!(
            replayed.handoff_promotion_receipt, first.handoff_promotion_receipt,
            "{edge}"
        );

        register(
            &mut fixture.client(FOLLOWER).await,
            &admin,
            target(lineage, epoch + 1, 2),
            54,
        )
        .await;
        let complete = attachment(&fixture, FOLLOWER, prepared, &first, 2, 50);
        if variable == DEMOTION {
            assert!(
                fixture
                    .client(PRIMARY)
                    .await
                    .demote_primary_to_follower(complete.clone(), &fence)
                    .await
                    .is_err(),
                "{edge}"
            );
            aborted(&mut a, edge);
            let demoted = RedbMaintenanceStorage::acquire_for_startup_recovery(
                fixture.database(PRIMARY),
                fixture.root().join("primary-backups"),
            )
            .unwrap()
            .read_attached_follower_history_state()
            .unwrap();
            assert_eq!(demoted.is_some(), committed, "{edge}");
            // The restart finishes the persisted attachment.
            a = fixture.start(PRIMARY, None);
        }
        attach(&fixture, PRIMARY, &fence, complete.clone()).await;
        // The exact retry of the attachment replays it.
        attach(&fixture, PRIMARY, &fence, complete).await;
        stop(&mut a);
        stop(&mut b);
        let attached = RedbMaintenanceStorage::acquire_for_startup_recovery(
            fixture.database(PRIMARY),
            fixture.root().join("primary-backups"),
        )
        .unwrap()
        .read_attached_follower_history_state()
        .unwrap()
        .expect("the former primary is attached");
        assert_eq!(
            attached.lineage().leadership_epoch().get(),
            epoch + 1,
            "{edge}"
        );
        assert_eq!(
            attached.anchor(),
            ChangelogHistoryPointV3::from_receipt(
                &AuthoritativeTransactionV3::decode(&first.handoff_promotion_receipt).unwrap()
            )
            .unwrap(),
            "{edge}: attached at the switchover anchor"
        );
    }
}

/// A failover of `from` to `to`: fence `from`, then promote `to` to a new
/// incarnation.
#[allow(clippy::too_many_arguments)]
async fn failover(
    fixture: &Fixture,
    from: &str,
    to: &str,
    admin: &riffdb_client_rust::CallMetadata,
    fence: &riffdb_client_rust::CallMetadata,
    current: v1::ReplicationFollowerTarget,
    generation: u64,
    seed: u8,
) -> v1::FollowerPromotionReceipt {
    let Some(v1::fence_replication_primary_response::Result::Receipt(_)) = fixture
        .client(from)
        .await
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id(seed),
                operation_id: request_id(seed + 1),
                target: Some(current.clone()),
                registration_generation: generation,
            },
            fence,
        )
        .await
        .unwrap()
        .result
    else {
        panic!("fence receipt")
    };
    let receipt = fixture
        .client(to)
        .await
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id(seed + 2),
                operation_id: request_id(seed + 3),
                fence_operation_id: request_id(seed + 1),
                target: Some(current),
                registration_generation: generation,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            admin,
        )
        .await
        .unwrap()
        .receipt
        .unwrap();
    assert!(!receipt.replayed);
    receipt
}

fn lineage_at(lineage: ChangelogLineageV3, incarnation: u64, epoch: u64) -> ChangelogLineageV3 {
    ChangelogLineageV3::new_with_catalog(
        lineage.database_id(),
        incarnation,
        LeadershipEpochV1::new(epoch).unwrap(),
        lineage.catalog_digest(),
    )
    .unwrap()
}

// ADR-0395 decision 3 across a failover, a switchover and a failover: the
// switchover's field 17 names the first failover's inheritance fact, which
// minted its incarnation, and the second failover reaches the catalog origin
// through it, so its inheritance fact carries the first fact's original
// origin. The store holding all three passes its cold source open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failover_switchover_failover_chain_takes_the_origin_from_the_minting_inheritance_fact() {
    use riffdb_storage_api::StoredAdministrationAuditRecordV1 as Audit;
    const SEEDED: &str = "seeded";
    let fixture = Fixture::with_peers(&[SEEDED]);
    let Pair {
        mut a,
        mut b,
        lineage,
        admin,
        fence,
        replication,
        generation,
    } = pair(&fixture, &[], &[]).await;
    let (incarnation, epoch) = (
        lineage.history_incarnation(),
        lineage.leadership_epoch().get(),
    );

    // Failover A to B: a new incarnation minted by B's inheritance fact.
    let first = failover(
        &fixture,
        PRIMARY,
        FOLLOWER,
        &admin,
        &fence,
        target(lineage, epoch, 1),
        generation,
        100,
    )
    .await;
    assert_eq!(first.history_incarnation, incarnation + 1);
    stop(&mut a);
    let minted = lineage_at(lineage, incarnation + 1, epoch + 1);
    let generation = register(
        &mut fixture.client(FOLLOWER).await,
        &admin,
        target(minted, epoch + 1, 4),
        50,
    )
    .await;
    fixture.configure_source_with_hold(
        SEEDED,
        minted,
        &replication,
        &fixture.endpoint(FOLLOWER),
        "04040404040404040404040404040404",
    );
    let mut c = fixture.start(SEEDED, Some("follower"));

    // Switchover B to C, keeping the minted incarnation.
    let (switched, generation) = super::switchover_lineage::switchover(
        &fixture,
        FOLLOWER,
        SEEDED,
        &admin,
        &fence,
        target(minted, epoch + 1, 4),
        generation,
        5,
        60,
    )
    .await;
    assert_eq!(switched.history_incarnation, incarnation + 1);
    assert_eq!(switched.leadership_epoch, epoch + 2);

    // Failover C to B: B mints the next incarnation from a switchover anchor.
    let last = failover(
        &fixture,
        SEEDED,
        FOLLOWER,
        &admin,
        &fence,
        target(minted, epoch + 2, 5),
        generation,
        70,
    )
    .await;
    assert_eq!(last.history_incarnation, incarnation + 2);
    assert_eq!(last.leadership_epoch, epoch + 3);
    stop(&mut c);
    stop(&mut b);

    let path = fixture.database(FOLLOWER);
    let rows = super::switchover_lineage::audit_rows(&path);
    let origin = rows
        .iter()
        .find_map(|(sequence, row)| {
            matches!(row, Audit::NativeCatalogTransition(_)).then_some(*sequence)
        })
        .expect("the catalog origin fact");
    let facts: Vec<_> = rows
        .iter()
        .filter_map(|(sequence, row)| match row {
            Audit::SourceInheritance(fact) => Some((*sequence, fact.value().parts())),
            _ => None,
        })
        .collect();
    assert_eq!(facts.len(), 2, "one inheritance fact per failover");
    let (first_fact, first_parts) = &facts[0];
    let (_, last_parts) = &facts[1];
    assert_eq!(
        first_parts.successor_lineage.history_incarnation(),
        incarnation + 1
    );
    assert_eq!(
        last_parts.successor_lineage.history_incarnation(),
        incarnation + 2
    );
    assert_eq!(
        last_parts
            .predecessor_history
            .lineage()
            .history_incarnation(),
        incarnation + 1
    );
    assert_eq!(
        first_parts.original_origin.administration_sequence(),
        origin
    );
    assert_eq!(
        last_parts.original_origin, first_parts.original_origin,
        "the second failover takes the origin from the minting inheritance fact"
    );
    // The switchover names the first failover's inheritance fact by its
    // exact canonical bytes.
    let switchovers: Vec<_> = rows
        .iter()
        .filter_map(|(_, row)| match row {
            Audit::Promotion(record) => record.incarnation_fact(),
            _ => None,
        })
        .collect();
    assert_eq!(switchovers.len(), 1);
    assert_eq!(switchovers[0].administration_sequence(), *first_fact);
    assert_eq!(
        Some(switchovers[0].canonical_envelope_digest()),
        audit_row_digest_fixture(&path, *first_fact).unwrap()
    );
    assert_eq!(
        super::switchover_lineage::source_open(&path),
        Ok((Vec::new(), true))
    );
    assert!(super::switchover_lineage::scrub_passes(&path));
}
