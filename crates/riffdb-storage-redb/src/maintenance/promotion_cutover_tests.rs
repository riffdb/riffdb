//! Physical cutover over a normally materialized and fully validated V2 follower.
//! Fence values here are isolated storage evidence, not authenticated peer proof.
// req: REP-003, REP-005, REC-001
use super::*;
use redb::ReadableDatabase;
use riffdb_types::*;
use std::num::NonZeroU64;

#[path = "promotion_cutover_crash_tests.rs"]
mod crashes;

#[path = "promotion_reconciliation_tests.rs"]
mod reconciliation;

fn pending(history: ChangelogHistoryStateV3) -> ReplicationPromotionReceiptV1 {
    let lineage = history.lineage();
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap(),
    )
    .unwrap();
    let principal = AuditPrincipalV1::new(
        ActorId::new("promotion-operator").unwrap(),
        ActorKind::Human,
        CapabilityId::from_unix_milliseconds_and_random(1234, [8; 10]).unwrap(),
        NonZeroU64::new(1).unwrap(),
    );
    let observed = ChangelogHistoryPointV3::new(
        history.tail().sequence().checked_next().unwrap(),
        [9; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(AdministrationSequence::first()),
        ),
    );
    // The fence binds the store's own catalog: V2 on the default leg, V3 on
    // the catalog V3 leg.
    macro_rules! fence {
        ($constructor:path $(, $lineage:expr)?) => {
            $constructor(
                $($lineage,)?
                AdministrationSequence::new(2).unwrap(),
                Timestamp::new(1234, 0).unwrap(),
                ReplicationFenceOperationId::from_unix_milliseconds_and_random(1234, [3; 10])
                    .unwrap(),
                RequestId::from_unix_milliseconds_and_random(1234, [4; 10]).unwrap(),
                principal.clone(),
                None,
                target,
                history.anchor().sequence(),
                observed,
            )
            .unwrap()
        };
    }
    let fence = if lineage.catalog_digest() == AuthoritativeStateCatalogV3.digest() {
        fence!(
            StoredPrimaryFenceAdministrationV1::new_catalog_bound,
            lineage
        )
    } else {
        fence!(StoredPrimaryFenceAdministrationV1::new)
    };
    let fenced = ChangelogHistoryPointV3::new(
        observed.sequence().checked_next().unwrap(),
        [5; 32],
        DualFrontier::new(
            history.tail().frontier().application(),
            Some(fence.administration_sequence()),
        ),
    );
    let source = ChangelogHistoryStateV3::new_unstepped_for_test(
        lineage,
        history.anchor(),
        fenced,
        history.minimum_resume(),
    )
    .unwrap();
    let request = ReplicationPromotionRequestV1::new(
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [6; 10]).unwrap(),
        fence.operation_id(),
        target,
        fence.generation(),
    );
    let selection = ReplicationPromotionSelectionV1::new_at_next_epoch(
        request,
        ReplicationFollowerStateV3::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage,
            history.tail(),
            Some(history.anchor()),
        )
        .unwrap(),
        PrimaryFenceSourceEvidenceV1::new(fence, history.tail(), source).unwrap(),
    )
    .unwrap();
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        request,
        RequestId::from_unix_milliseconds_and_random(1234, [7; 10]).unwrap(),
        principal,
        None,
        Timestamp::new(1234, 1).unwrap(),
    );
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
    }
    attempt.record_selection(selection).unwrap();
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .unwrap();
    attempt
}

fn fixture(
    scope: &crate::test_path::ScopedDirectory,
) -> (
    std::path::PathBuf,
    RedbMaintenanceStorage,
    StoredPromotionAdministrationV1,
    ChangelogHistoryStateV3,
) {
    fixture_with(scope, pending, ServiceIngressKindV1::Grpc)
}

fn fixture_with(
    scope: &crate::test_path::ScopedDirectory,
    pending: fn(ChangelogHistoryStateV3) -> ReplicationPromotionReceiptV1,
    ingress: ServiceIngressKindV1,
) -> (
    std::path::PathBuf,
    RedbMaintenanceStorage,
    StoredPromotionAdministrationV1,
    ChangelogHistoryStateV3,
) {
    let mut source = crate::RedbStore::open(scope.join("source.redb")).unwrap();
    let id = DatabaseId::from_unix_milliseconds_and_random(1234, [1; 10]).unwrap();
    source.initialize_database(id).unwrap();
    let transfer = transfer_from_ports(
        scope,
        crate::RedbOperationalPorts {
            shared: source.shared,
        },
    );
    let history = transfer.manifest().fence().history();
    let path = scope.join("candidate");
    let mut materializer = RedbBootstrapMaterializer::create(&path, transfer).unwrap();
    while materializer.copy_next_page().unwrap().is_some() {}
    drop(
        materializer
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap()
            .validate(inputs())
            .unwrap(),
    );
    let database_path = path.join("follower.redb");
    let mut owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&database_path, scope.join("backups"))
            .unwrap();
    let attempt = pending(history);
    // Persist the ordinary sequence of external publications before cutover.
    let mut published = ReplicationPromotionReceiptV1::attempted(
        attempt.request(),
        attempt.request_id(),
        attempt.principal().clone(),
        attempt.approval_id().cloned(),
        attempt.timestamp(),
    );
    owner.persist_promotion_receipt(&published).unwrap();
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        published
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
        owner.persist_promotion_receipt(&published).unwrap();
    }
    published
        .record_selection(attempt.selection().unwrap().clone())
        .unwrap();
    owner.persist_promotion_receipt(&published).unwrap();
    published
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .unwrap();
    owner.persist_promotion_receipt(&published).unwrap();
    let record = StoredPromotionAdministrationV1::new_catalog_bound(
        attempt,
        Timestamp::new(1234, 2).unwrap(),
        ingress,
        None,
    )
    .unwrap();
    (database_path, owner, record, history)
}

#[test]
fn promotion_cutover_atomically_stamps_lineage_audit_and_complete_anchor() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-v2");
    let (database_path, mut owner, record, history) = fixture(&scope);
    owner.apply_promotion_cutover(&record).unwrap();
    let database = redb::Database::open(&database_path).unwrap();
    crate::changelog_v3_retained_validation::assert_full_pinned_oracle(
        database.begin_read().unwrap(),
    );
    let read = database.begin_read().unwrap();
    let after = crate::changelog_v3_roots::validate_retained_history(&read)
        .unwrap()
        .unwrap();
    // ADR-0398 decision 3: promotion detaches the store and keeps the instance
    // identity its bootstrap gave it.
    assert!(!crate::follower_lifecycle::is_attached(&read).unwrap());
    assert_eq!(
        crate::follower_lifecycle::required_store_instance(&read).unwrap(),
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap()
    );
    assert_eq!(
        after.lineage().history_incarnation(),
        history.lineage().history_incarnation() + 1
    );
    assert_eq!(
        after.lineage().leadership_epoch(),
        history.lineage().leadership_epoch().checked_next().unwrap()
    );
    assert_eq!(after.tail().frontier(), record.covered_frontier());
    assert_eq!(after.anchor(), after.tail());
    assert_eq!(after.tail().sequence().get(), 1);
    let receipt = read
        .open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap();
    let receipt = receipt.get(1u64.to_be_bytes().as_slice()).unwrap().unwrap();
    let receipt = AuthoritativeTransactionV3::decode(receipt.value()).unwrap();
    assert_eq!(receipt.attribution(), ChangelogAttributionV3::Promotion);
    assert_eq!(
        receipt
            .mutations()
            .iter()
            .filter(|m| m.namespace() == AuthoritativeNamespaceV1::Audit)
            .count(),
        // A catalog V3 failover also writes its inheritance fact first.
        if record.inheritance_sequence().is_some() {
            4
        } else {
            3
        }
    );
    let audit = read.open_table(crate::layout::AUDIT).unwrap();
    let control = audit
        .get(crate::keys::encode_audit_key(record.administration_sequence()).as_slice())
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::codec::decode_administration_audit_record_v1(control.value())
            .unwrap()
            .value(),
        &StoredAdministrationAuditRecordV1::Promotion(Box::new(record.clone()))
    );
    // A committed stamp alone cannot publish primary readiness or discard the ledger.
    assert!(owner.reconcile().is_err());
    drop(control);
    drop(audit);
    drop(read);
    drop(database);
    assert!(owner.apply_promotion_cutover(&record).is_err());
    assert!(crate::RedbStore::open(&database_path).is_err());
    assert!(crate::RedbFollowerStore::open(&database_path).is_err());
    let database = redb::Database::open(&database_path).unwrap();
    assert_eq!(
        crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
            .unwrap(),
        Some(after)
    );
}

/// A designation attempt (ADR-0405) over the fixture's attached follower at
/// its tail: designee node 2 at the anchor, node 1 one frame behind, at
/// epoch E three above the source's.
fn pending_designated(history: ChangelogHistoryStateV3) -> ReplicationPromotionReceiptV1 {
    use riffdb_storage_api::control_store::{
        ControlClusterIdV1, ControlNodeIdV1, ControlReportDigestInputV1,
    };
    let lineage = history.lineage();
    let tail = history.tail();
    let report = ControlReportDigestInputV1 {
        vote_term: 4,
        leadership_epoch: lineage.leadership_epoch().get(),
        transaction_sequence: tail.sequence().get(),
        history_incarnation: lineage.history_incarnation(),
        history_hash: tail.history_hash(),
        prepared_cutover: None,
        handed_off: false,
    };
    let behind = ControlReportDigestInputV1 {
        transaction_sequence: tail.sequence().get() - 1,
        history_hash: [0x11; 32],
        ..report
    };
    let epoch = LeadershipEpochV1::new(lineage.leadership_epoch().get() + 3).unwrap();
    let evidence = DesignationFenceEvidenceV1::new(
        ControlClusterIdV1::new([0xc1; 16]).unwrap(),
        ControlNodeIdV1::new(2).unwrap(),
        epoch,
        ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap(),
        [
            (ControlNodeIdV1::new(1).unwrap(), behind),
            (ControlNodeIdV1::new(2).unwrap(), report),
        ]
        .into(),
        history,
    )
    .unwrap();
    let request = ReplicationPromotionRequestV1::for_designation(
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [6; 10]).unwrap(),
        &evidence,
    )
    .unwrap();
    let selection = ReplicationPromotionSelectionV1::new_designated(
        request,
        ReplicationFollowerStateV3::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage,
            tail,
            Some(history.anchor()),
        )
        .unwrap(),
        evidence,
    )
    .unwrap();
    let mut attempt = ReplicationPromotionReceiptV1::attempted(
        request,
        RequestId::from_unix_milliseconds_and_random(1234, [7; 10]).unwrap(),
        AuditPrincipalV1::new(
            ActorId::new("riffdb-control-plane").unwrap(),
            ActorKind::Service,
            CapabilityId::from_unix_milliseconds_and_random(1234, [8; 10]).unwrap(),
            NonZeroU64::new(1).unwrap(),
        ),
        None,
        Timestamp::new(1234, 1).unwrap(),
    );
    for phase in [
        ReplicationPromotionPhaseV1::Draining,
        ReplicationPromotionPhaseV1::Offline,
    ] {
        attempt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
    }
    attempt.record_selection(selection).unwrap();
    attempt
        .advance(ReplicationPromotionStepV1::Phase(
            ReplicationPromotionPhaseV1::CutoverPending,
        ))
        .unwrap();
    attempt
}

/// ADR-0405 decisions 2, 5 and 6: a designation promotion's cutover stamps
/// exactly the designation's epoch with a new incarnation from the drained
/// anchor, writes no epoch step, and its record, frozen with the cluster id,
/// designee and reports, validates cold from the store alone (no control
/// store exists here).
// req: CPC-028
#[test]
fn a_designation_promotion_cutover_stamps_exactly_e_and_validates_cold() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-designation");
    let (database_path, mut owner, record, history) = fixture_with(
        &scope,
        pending_designated,
        ServiceIngressKindV1::ControlPlane,
    );
    // A designation is carried only by the control plane or, for an
    // operator's `cluster promote`, by gRPC (ADR-0387 Amendment 3 item 6):
    // never by another ingress.
    assert!(
        StoredPromotionAdministrationV1::new_catalog_bound(
            record.attempt().clone(),
            Timestamp::new(1234, 2).unwrap(),
            ServiceIngressKindV1::McpHttp,
            None,
        )
        .is_err()
    );
    owner.apply_promotion_cutover(&record).unwrap();
    drop(owner);
    let database = redb::Database::open(&database_path).unwrap();
    let read = database.begin_read().unwrap();
    let after = crate::changelog_v3_roots::validate_retained_history(&read)
        .unwrap()
        .unwrap();
    assert_eq!(
        after.lineage().leadership_epoch().get(),
        history.lineage().leadership_epoch().get() + 3,
        "exactly E, never the source's plus one"
    );
    assert_eq!(
        after.lineage().history_incarnation(),
        history.lineage().history_incarnation() + 1
    );
    assert_eq!(after.anchor(), after.tail());
    let audit = read.open_table(crate::layout::AUDIT).unwrap();
    let control = audit
        .get(crate::keys::encode_audit_key(record.administration_sequence()).as_slice())
        .unwrap()
        .unwrap();
    let StoredAdministrationAuditRecordV1::Promotion(decoded) =
        crate::codec::decode_administration_audit_record_v1(control.value())
            .unwrap()
            .value()
            .clone()
    else {
        panic!("the control row is the promotion record");
    };
    assert_eq!(*decoded, record);
    let designation = decoded
        .attempt()
        .selection()
        .unwrap()
        .evidence()
        .designation()
        .unwrap()
        .clone();
    assert_eq!(designation.reports().len(), 2);
    assert_eq!(designation.designee().get(), 2);
    crate::changelog_v3_retained_validation::assert_full_pinned_oracle(
        database.begin_read().unwrap(),
    );
}

/// Probe of ADR-0387 premise U6 ("a prefix follower resumes across a `Fork`
/// through the inheritance fact"), answered by WP-984. A Fork designee is a
/// former follower, which keeps no changelog history rows and no source
/// holds; its promotion starts a new incarnation whose history begins at the
/// anchor, at sequence 1, with no predecessor sequence in the anchor's
/// binding. So the designee can stream no frame of the predecessor
/// incarnation: only a follower whose durable tail equals the designee's
/// drained head (the inheritance fact's predecessor tail) could cross the
/// anchor, and a follower strictly behind it has no source for the frames it
/// lacks. The promoted store also holds no registration of any member (U5).
#[test]
fn u6_a_fork_designee_serves_nothing_below_its_anchor_and_holds_no_registration() {
    use redb::ReadableTableMetadata as _;
    let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-u6-probe");
    let (database_path, mut owner, record, history) = fixture_with(
        &scope,
        pending_designated,
        ServiceIngressKindV1::ControlPlane,
    );
    // Before the cutover the designee is a follower holding no history row
    // and no registration.
    {
        let database = redb::Database::open(&database_path).unwrap();
        let read = database.begin_read().unwrap();
        for table in [
            crate::changelog_v3_activation::HISTORY,
            crate::changelog_v3_activation::SOURCE_HOLDS,
        ] {
            assert!(read.open_table(table).unwrap().is_empty().unwrap());
        }
    }
    owner.apply_promotion_cutover(&record).unwrap();
    drop(owner);
    let database = redb::Database::open(&database_path).unwrap();
    let read = database.begin_read().unwrap();
    let after = crate::changelog_v3_roots::validate_retained_history(&read)
        .unwrap()
        .unwrap();
    assert_eq!(
        after.lineage().history_incarnation(),
        history.lineage().history_incarnation() + 1
    );
    // The new history's resumable window is exactly its anchor.
    assert_eq!(after.minimum_resume(), after.anchor());
    assert_eq!(after.anchor(), after.tail());
    assert_eq!(after.tail().sequence().get(), 1);
    let rows = read
        .open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap();
    assert_eq!(rows.len().unwrap(), 1, "only the anchor is history");
    let anchor = rows.get(1u64.to_be_bytes().as_slice()).unwrap().unwrap();
    let anchor = AuthoritativeTransactionV3::decode(anchor.value()).unwrap();
    assert_eq!(anchor.attribution(), ChangelogAttributionV3::Promotion);
    assert_eq!(
        anchor.binding().predecessor,
        None,
        "the anchor chains to no predecessor sequence"
    );
    assert!(
        read.open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
            .unwrap()
            .is_empty()
            .unwrap(),
        "no registration survives the promotion"
    );
}

/// ADR-0403 decisions 1, 3, 9 and 10: a Fork promotion's anchor is a
/// boundary at its designated epoch E, so the next term's `Continue`
/// designation of the promoted node steps from E to E2 at that anchor, and
/// the stepped store validates cold.
// req: CPC-027, CPC-028
#[test]
fn a_continue_after_a_fork_promotion_steps_from_the_promotion_anchor() {
    use riffdb_storage_api::{EpochStepOutcomeV1, EpochStepRequestV1};
    let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-then-step");
    let (database_path, mut owner, record, _) = fixture_with(
        &scope,
        pending_designated,
        ServiceIngressKindV1::ControlPlane,
    );
    owner.apply_promotion_cutover(&record).unwrap();
    // The promoted node reconciles its committed promotion (catalog V3
    // retires it one receipt past the anchor) and opens as the primary.
    let store = owner
        .reconcile_committed_promotion(
            &record,
            inputs(),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            crate::RedbCommitProfile::Standard,
            std::sync::Arc::new(riffdb_storage_api::NoChangelogPublicationPort),
        )
        .unwrap();
    drop(owner);
    let ports = crate::RedbOperationalPorts {
        shared: store.shared,
    };
    let promoted = ports
        .shared_ports()
        .observe_replication_source_progress_v3()
        .unwrap()
        .history();
    assert_eq!(
        promoted.lineage().leadership_epoch(),
        record
            .attempt()
            .selection()
            .unwrap()
            .evidence()
            .designation()
            .unwrap()
            .epoch(),
        "the promotion lineage is at the designated epoch"
    );
    let epoch = promoted.lineage().leadership_epoch();
    let stepped_to = LeadershipEpochV1::new(epoch.get() + 1).unwrap();
    let outcome = ports
        .step_epoch(EpochStepRequestV1 {
            to_epoch: stepped_to,
            history_incarnation: promoted.lineage().history_incarnation(),
            anchor_sequence: promoted.tail().sequence(),
            anchor_hash: promoted.tail().history_hash(),
            designation_digest: [0x44; 32],
        })
        .expect("a step from the promotion anchor at E is valid");
    assert!(
        matches!(outcome, EpochStepOutcomeV1::Stepped(_)),
        "{outcome:?}"
    );
    drop(ports);
    let database = redb::Database::open(&database_path).unwrap();
    let after =
        crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
            .unwrap()
            .unwrap();
    assert_eq!(after.lineage().leadership_epoch(), stepped_to);
    assert_eq!(
        after.lineage().history_incarnation(),
        promoted.lineage().history_incarnation()
    );
    assert_eq!(after.anchor(), promoted.anchor(), "a step moves no anchor");
    crate::changelog_v3_retained_validation::assert_full_pinned_oracle(
        database.begin_read().unwrap(),
    );
    drop(database);
    // Restart: the stepped promoted store reopens as a source, and the
    // retained step answers the same request as already written.
    let ports = crate::RedbOperationalPorts {
        shared: crate::RedbStore::open(&database_path)
            .expect("the stepped promoted store reopens")
            .shared,
    };
    assert!(matches!(
        ports
            .step_epoch(EpochStepRequestV1 {
                to_epoch: stepped_to,
                history_incarnation: promoted.lineage().history_incarnation(),
                anchor_sequence: promoted.tail().sequence(),
                anchor_hash: promoted.tail().history_hash(),
                designation_digest: [0x44; 32],
            })
            .unwrap(),
        EpochStepOutcomeV1::AlreadyStepped(_)
    ));
    drop(ports);
    // A restart's role recovery still finds the promotion, retired, under
    // the stepped lineage, and the store validates cold.
    let owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&database_path, scope.join("backups"))
            .unwrap();
    match owner.discover_promotion().unwrap() {
        crate::PromotionDiscoveryV1::Retired(retired) => {
            assert_eq!(retired.control(), &record);
        }
        crate::PromotionDiscoveryV1::Unretired(_) => panic!("found unretired"),
        crate::PromotionDiscoveryV1::None => panic!("the stepped store's promotion is not found"),
    }
    drop(owner);
    let database = redb::Database::open(&database_path).unwrap();
    crate::changelog_v3_retained_validation::assert_full_pinned_oracle(
        database.begin_read().unwrap(),
    );
}

fn copy_dir_recursive(source: &std::path::Path, target: &std::path::Path) {
    std::fs::create_dir_all(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let dst = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir_recursive(&entry.path(), &dst);
        } else {
            std::fs::copy(entry.path(), dst).unwrap();
        }
    }
}

#[test]
fn promotion_cutover_refuses_missing_audit_indexes_or_substituted_anchor() {
    use redb::ReadableTable;
    let base_scope = crate::test_path::ScopedDirectory::new("promotion-cutover-corruption-base");
    let (base_path, mut base_owner, record, _) = fixture(&base_scope);
    base_owner.apply_promotion_cutover(&record).unwrap();
    drop(base_owner);
    for damage in 0..8 {
        let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-corruption");
        let path = scope.join("follower.redb");
        std::fs::copy(&base_path, &path).unwrap();
        let database = redb::Database::open(&path).unwrap();
        let write = database.begin_write().unwrap();
        match damage {
            0..=2 => {
                let sequence = [
                    record.started_sequence(),
                    record.administration_sequence(),
                    record.succeeded_sequence(),
                ][damage];
                write
                    .open_table(crate::layout::AUDIT)
                    .unwrap()
                    .remove(crate::keys::encode_audit_key(sequence).as_slice())
                    .unwrap();
            }
            3..=4 => {
                let sequence = [record.started_sequence(), record.succeeded_sequence()][damage - 3];
                write
                    .open_table(crate::layout::AUDIT_BY_REQUEST)
                    .unwrap()
                    .remove(
                        crate::keys::encode_audit_by_request_key(
                            record.attempt().request_id(),
                            sequence,
                        )
                        .as_slice(),
                    )
                    .unwrap();
            }
            5 => {
                write
                    .open_table(crate::changelog_v3_activation::HISTORY)
                    .unwrap()
                    .remove(1u64.to_be_bytes().as_slice())
                    .unwrap();
            }
            6 => {
                let mut meta = write.open_table(crate::layout::META).unwrap();
                let encoded =
                    proto_codec::encode_leadership_epoch_v1(LeadershipEpochV1::initial()).unwrap();
                meta.insert(
                    AuthoritativeNamespaceV1::LeadershipEpoch
                        .metadata_key()
                        .unwrap(),
                    encoded.as_bytes(),
                )
                .unwrap();
            }
            7 => {
                let mut table = write
                    .open_table(crate::changelog_v3_activation::HISTORY)
                    .unwrap();
                let original = {
                    let row = table.get(1u64.to_be_bytes().as_slice()).unwrap().unwrap();
                    AuthoritativeTransactionV3::decode(row.value()).unwrap()
                };
                let false_receipt = AuthoritativeTransactionV3::new_for_catalog(
                    original.binding(),
                    ChangelogAttributionV3::Promotion,
                    vec![],
                    AuthoritativeStateCatalogV2.digest(),
                )
                .unwrap();
                table
                    .insert(
                        1u64.to_be_bytes().as_slice(),
                        false_receipt.encode().unwrap().as_slice(),
                    )
                    .unwrap();
            }
            _ => unreachable!(),
        }
        write.commit().unwrap();
        assert!(
            crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
                .is_err(),
            "damage {damage}"
        );
    }
}

#[test]
fn promotion_cutover_refuses_live_readers_missing_ledger_and_incompatible_marker() {
    let base_scope = crate::test_path::ScopedDirectory::new("promotion-cutover-preflight-base");
    let (_base_path, base_owner, record, before) = fixture(&base_scope);
    drop(base_owner);
    for damage in 0..4 {
        let scope = crate::test_path::ScopedDirectory::new("promotion-cutover-preflight");
        copy_dir_recursive(&base_scope.join("candidate"), &scope.join("candidate"));
        copy_dir_recursive(&base_scope.join("backups"), &scope.join("backups"));
        let path = scope.join("candidate/follower.redb");
        let mut owner =
            RedbMaintenanceStorage::open_for_promotion_recovery(&path, scope.join("backups"))
                .unwrap();
        let live = if damage == 0 {
            Some(crate::RedbFollowerStore::open(&path).unwrap())
        } else {
            None
        };
        if damage == 1 {
            let receipt = scope
                .join("backups/.maintenance/replication_promotion")
                .join(format!("{}.receipt-v1", record.attempt().request_id()));
            std::fs::remove_file(receipt).unwrap();
        }
        if damage == 2 {
            std::fs::write(crate::durable_format_marker_path(&path), b"invalid marker").unwrap();
        }
        if damage == 3 {
            std::fs::write(
                crate::journal::journal_path(&path),
                b"unreconciled source journal",
            )
            .unwrap();
        }
        let expected_kind = if damage == 0 {
            riffdb_storage_api::StorageErrorKind::Unavailable
        } else {
            riffdb_storage_api::StorageErrorKind::CorruptData
        };
        let err = owner
            .apply_promotion_cutover(&record)
            .expect_err(&format!("damage {damage} must fail closed"));
        assert_eq!(
            err.kind(),
            expected_kind,
            "damage {damage} expected {expected_kind:?}, got {:?}",
            err.kind()
        );
        drop(live);
        let database = redb::Database::open(&path).unwrap();
        assert_eq!(
            crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
                .unwrap(),
            Some(before)
        );
    }
}

#[test]
fn promotion_audit_binding_survives_physical_anchor_reclamation() {
    let scope = crate::test_path::ScopedDirectory::new("promotion-reclaimed-anchor");
    let (path, mut owner, record, _) = fixture(&scope);
    owner.apply_promotion_cutover(&record).unwrap();
    let database = redb::Database::open(&path).unwrap();
    let original =
        crate::promotion_cutover::stored_history(&database.begin_read().unwrap(), &record);
    // An isolated valid later no-op receipt and reclamation preserve the original
    // anchor hash. Production reclamation still has its independent hold checks.
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            database_id: original.lineage().database_id(),
            history_incarnation: original.lineage().history_incarnation(),
            predecessor: Some(original.tail().sequence()),
            sequence: original.tail().sequence().checked_next().unwrap(),
            predecessor_frontier: original.tail().frontier(),
            covered_frontier: original.tail().frontier(),
            prior_history_hash: original.tail().history_hash(),
        },
        ChangelogAttributionV3::ReplicationSourceHold,
        vec![],
        original.lineage().catalog_digest(),
    )
    .unwrap();
    let advanced = original.advance(&receipt).unwrap();
    let retained = ChangelogHistoryStateV3::new_unstepped_for_test(
        advanced.lineage(),
        advanced.anchor(),
        advanced.tail(),
        advanced.tail(),
    )
    .unwrap();
    let write = database.begin_write().unwrap();
    {
        let mut table = write
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap();
        table.remove(1u64.to_be_bytes().as_slice()).unwrap();
        table
            .insert(
                2u64.to_be_bytes().as_slice(),
                receipt.encode().unwrap().as_slice(),
            )
            .unwrap();
        let mut meta = write.open_table(crate::layout::META).unwrap();
        meta.insert(
            AuthoritativeNamespaceV1::ChangelogHistoryState
                .metadata_key()
                .unwrap(),
            proto_codec::encode_changelog_history_state_v3(retained)
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
        meta.insert(
            AuthoritativeNamespaceV1::NextChangelogTransaction
                .metadata_key()
                .unwrap(),
            proto_codec::encode_changelog_transaction_allocator_v3(retained.expected_allocator())
                .unwrap()
                .as_bytes(),
        )
        .unwrap();
    }
    write.commit().unwrap();
    assert_eq!(
        crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
            .unwrap(),
        Some(retained)
    );
    drop(database);
    assert!(crate::RedbStore::open(&path).is_err());
    let database = redb::Database::open(&path).unwrap();
    // Even a self-consistent, freshly checksummed replacement of the whole audit
    // pair/control cannot claim the original immutable anchor's identity.
    let changed = StoredPromotionAdministrationV1::new(
        record.attempt().clone(),
        Timestamp::new(1235, 0).unwrap(),
        record.ingress(),
    )
    .unwrap();
    let write = database.begin_write().unwrap();
    {
        let mut audit = write.open_table(crate::layout::AUDIT).unwrap();
        audit
            .insert(
                crate::keys::encode_audit_key(changed.administration_sequence()).as_slice(),
                proto_codec::encode_promotion_administration(&changed)
                    .unwrap()
                    .as_bytes(),
            )
            .unwrap();
        for row in changed.service_audits().unwrap() {
            audit
                .insert(
                    crate::keys::encode_audit_key(row.administration_sequence()).as_slice(),
                    proto_codec::encode_service_audit_record_v3(&row)
                        .unwrap()
                        .as_bytes(),
                )
                .unwrap();
        }
    }
    write.commit().unwrap();
    assert!(
        crate::changelog_v3_roots::validate_retained_history(&database.begin_read().unwrap())
            .is_err()
    );
}

/// A promotion is the store's current one only when its anchor history is
/// the store's anchor, as validation (`observe`, `validate_record`) requires:
/// a store whose retained anchor names the same administration frontier but
/// another history hash does not discover the promotion whose control row
/// sits at that frontier.
// req: CPC-028
#[test]
fn discovery_requires_the_promotion_anchor_to_be_the_store_anchor() {
    use redb::ReadableTable as _;
    use riffdb_storage_api::{AuthoritativeNamespaceV1 as N, ChangelogHistoryPointV3};
    let scope = crate::test_path::ScopedDirectory::new("promotion-discovery-anchor");
    let (database_path, mut owner, record, _) = fixture_with(
        &scope,
        pending_designated,
        ServiceIngressKindV1::ControlPlane,
    );
    owner.apply_promotion_cutover(&record).unwrap();
    drop(owner);
    let database = redb::Database::open(&database_path).unwrap();
    assert!(
        crate::promotion_cutover::current_record(&database.begin_read().unwrap()).unwrap()
            == Some(record.clone()),
        "the promotion is current at its own anchor"
    );
    let key = N::ChangelogHistoryState.metadata_key().unwrap();
    let write = database.begin_write().unwrap();
    {
        let mut meta = write.open_table(crate::layout::META).unwrap();
        let current = *riffdb_storage_api::decode_changelog_history_state_v3(
            meta.get(key).unwrap().unwrap().value(),
        )
        .unwrap()
        .value();
        let anchor = current.anchor();
        let mut hash = anchor.history_hash();
        hash[0] ^= 0xff;
        let forged_anchor =
            ChangelogHistoryPointV3::new(anchor.sequence(), hash, anchor.frontier());
        let forge = |point: ChangelogHistoryPointV3| {
            if point == anchor {
                forged_anchor
            } else {
                point
            }
        };
        let forged = ChangelogHistoryStateV3::new(
            current.lineage(),
            forged_anchor,
            forge(current.tail()),
            forge(current.minimum_resume()),
            current.minimum_resume_epoch(),
        )
        .unwrap();
        let encoded = riffdb_storage_api::encode_changelog_history_state_v3(forged).unwrap();
        meta.insert(key, encoded.as_bytes()).unwrap();
    }
    write.commit().unwrap();
    assert!(
        crate::promotion_cutover::current_record(&database.begin_read().unwrap())
            .unwrap()
            .is_none(),
        "a promotion whose anchor is not the store's is not current"
    );
}

/// A store's role, lineage relative to `base`, history points and source
/// population, as the deposed-primary golden records it.
fn fork_demotion_summary(path: &std::path::Path, base: ChangelogHistoryStateV3) -> String {
    use redb::{ReadableTable as _, ReadableTableMetadata as _};
    let database = redb::Database::open(path).unwrap();
    let read = database.begin_read().unwrap();
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&read)
        .unwrap()
        .unwrap();
    let mut lines = vec![
        format!(
            "role: {}",
            if crate::follower_lifecycle::is_attached(&read).unwrap() {
                "attached follower"
            } else {
                "primary"
            }
        ),
        format!(
            "incarnation: base+{}",
            history.lineage().history_incarnation() - base.lineage().history_incarnation()
        ),
        format!(
            "epoch: base+{}",
            history.lineage().leadership_epoch().get() - base.lineage().leadership_epoch().get()
        ),
        format!("anchor: {}", history.anchor().sequence().get()),
        format!(
            "minimum_resume: {}",
            history.minimum_resume().sequence().get()
        ),
        format!("tail: {}", history.tail().sequence().get()),
        format!("tail_is_base_tail: {}", history.tail() == base.tail()),
    ];
    for (name, table) in [
        ("history", crate::changelog_v3_activation::HISTORY),
        ("source_holds", crate::changelog_v3_activation::SOURCE_HOLDS),
        ("audit", crate::layout::AUDIT),
        ("commits", crate::layout::COMMITS),
    ] {
        let rows = read
            .open_table(table)
            .map_or(0, |table| table.len().unwrap());
        lines.push(format!("rows {name}: {rows}"));
    }
    let meta = read.open_table(crate::layout::META).unwrap();
    for entry in meta.iter().unwrap() {
        lines.push(format!("meta: {}", entry.unwrap().0.value()));
    }
    lines.join("\n") + "\n"
}

/// ADR-0410 Amendment 10 decisions 2, 3 and 8 (and Amendment 9 decision 3):
/// the golden of a deposed primary's store before and after its conversion
/// across a `Fork` anchor whose predecessor point T it holds, with a
/// source-only suffix above T (a hold record) under a suffix receipt whose
/// range ends at its tail. Before: a primary store past T with its history
/// rows. After: an attached follower in the successor incarnation at the
/// designated epoch, anchored, resumable and tailed at the anchor, with no
/// history row and no source hold, and its instance identity kept. A
/// damaged anchor, no range (a tail other than T), a range end other than
/// the tail, and a range end not past T are each refused with the store
/// unchanged, and a converted store is no longer a primary a second
/// conversion admits.
// req: CPC-011, CPC-019
#[test]
fn a_deposed_primary_store_converts_over_a_source_only_suffix() {
    use redb::ReadableTableMetadata as _;
    let scope = crate::test_path::ScopedDirectory::new("deposed-primary-fork-demotion");
    let (database_path, mut owner, record, history) = fixture_with(
        &scope,
        pending_designated,
        ServiceIngressKindV1::ControlPlane,
    );
    owner.apply_promotion_cutover(&record).unwrap();
    drop(owner);
    let anchor = {
        let database = redb::Database::open(&database_path).unwrap();
        let read = database.begin_read().unwrap();
        let rows = read
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap();
        assert_eq!(rows.len().unwrap(), 1);
        let row = rows.get(1u64.to_be_bytes().as_slice()).unwrap().unwrap();
        crate::history_stub::resolve_history_value(row.value())
            .unwrap()
            .into_owned()
    };
    let source = scope.join("source.redb");
    let identity = || {
        crate::probe_store_identity(&source)
            .unwrap()
            .unwrap()
            .store_instance
    };
    let instance = identity();
    let before = fork_demotion_summary(&source, history);
    let mut demoter =
        RedbMaintenanceStorage::acquire_for_startup_recovery(&source, scope.join("source-backups"))
            .unwrap();
    // The source-only suffix past T, read as the member reads it.
    let suffix = demoter
        .read_primary_suffix(history.tail().sequence())
        .unwrap()
        .expect("a primary store past T");
    assert_eq!(suffix.fork_point, Some(history.tail()), "T is retained");
    assert!(suffix.tail.sequence() > history.tail().sequence());
    assert_eq!(
        suffix.first_not_source_only, None,
        "a hold record is source-only"
    );
    let range_end = suffix.tail;
    let mut damaged = anchor.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    for (refused, end) in [
        (&damaged, Some(range_end)),
        (&anchor, None),
        (&anchor, Some(history.tail())),
    ] {
        assert!(
            demoter
                .demote_primary_across_fork_anchor(refused, end)
                .is_err()
        );
        assert_eq!(fork_demotion_summary(&source, history), before);
    }
    let lineage = demoter
        .demote_primary_across_fork_anchor(&anchor, Some(range_end))
        .unwrap();
    assert!(
        demoter
            .demote_primary_across_fork_anchor(&anchor, Some(range_end))
            .is_err()
    );
    drop(demoter);
    assert_eq!(
        lineage.history_incarnation(),
        history.lineage().history_incarnation() + 1
    );
    let after = fork_demotion_summary(&source, history);
    assert_eq!(
        identity(),
        instance,
        "the store keeps its instance identity"
    );
    let golden = format!("# before\n{before}# after\n{after}");
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/deposed-primary-fork-demotion-v1.txt");
    if std::env::var_os("RIFFDB_UPDATE_FORK_DEMOTION_FIXTURE").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &golden).unwrap();
    }
    assert_eq!(golden, std::fs::read_to_string(&path).unwrap());
}

/// ADR-0410 Amendment 11: the `Fork` conversion keeps the store's replicated
/// authoritative validated prefix, which the designee holds identically at
/// T, so the designee's next validated-prefix receipt finds the prior it
/// names; it drops only source-only state. RED before Amendment 11: the
/// conversion removed the checkpoint meta row and the entity-head rows, and a
/// converted node failed the designee's next validated-prefix receipt as
/// corrupt history.
// req: CPC-011, CPC-019
#[test]
fn a_deposed_primary_conversion_keeps_its_replicated_validated_prefix() {
    use redb::ReadableTable as _;
    let scope = crate::test_path::ScopedDirectory::new("deposed-primary-keeps-validated-prefix");
    let (database_path, mut owner, record, history) = fixture_with(
        &scope,
        pending_designated,
        ServiceIngressKindV1::ControlPlane,
    );
    owner.apply_promotion_cutover(&record).unwrap();
    drop(owner);
    let anchor = {
        let database = redb::Database::open(&database_path).unwrap();
        let read = database.begin_read().unwrap();
        let rows = read
            .open_table(crate::changelog_v3_activation::HISTORY)
            .unwrap();
        let row = rows.get(1u64.to_be_bytes().as_slice()).unwrap().unwrap();
        crate::history_stub::resolve_history_value(row.value())
            .unwrap()
            .into_owned()
    };
    let source = scope.join("source.redb");
    let (checkpoint, head) = (
        b"replicated checkpoint".to_vec(),
        b"replicated head".to_vec(),
    );
    {
        let database = redb::Database::open(&source).unwrap();
        let write = database.begin_write().unwrap();
        write
            .open_table(crate::layout::META)
            .unwrap()
            .insert(
                crate::layout::META_VALIDATED_PREFIX_CHECKPOINT,
                checkpoint.as_slice(),
            )
            .unwrap();
        write
            .open_table(crate::layout::VALIDATED_PREFIX_ENTITY_HEADS)
            .unwrap()
            .insert(b"entity".as_slice(), head.as_slice())
            .unwrap();
        write.commit().unwrap();
    }
    let mut demoter =
        RedbMaintenanceStorage::acquire_for_startup_recovery(&source, scope.join("source-backups"))
            .unwrap();
    let range_end = demoter
        .read_primary_suffix(history.tail().sequence())
        .unwrap()
        .expect("a primary store past T")
        .tail;
    demoter
        .demote_primary_across_fork_anchor(&anchor, Some(range_end))
        .unwrap();
    drop(demoter);
    let database = redb::Database::open(&source).unwrap();
    let read = database.begin_read().unwrap();
    assert!(crate::follower_lifecycle::is_attached(&read).unwrap());
    assert_eq!(
        read.open_table(crate::layout::META)
            .unwrap()
            .get(crate::layout::META_VALIDATED_PREFIX_CHECKPOINT)
            .unwrap()
            .map(|row| row.value().to_vec()),
        Some(checkpoint),
        "the replicated checkpoint row is kept"
    );
    assert_eq!(
        read.open_table(crate::layout::VALIDATED_PREFIX_ENTITY_HEADS)
            .unwrap()
            .get(b"entity".as_slice())
            .unwrap()
            .map(|row| row.value().to_vec()),
        Some(head),
        "the replicated entity heads are kept"
    );
    for (name, table) in [
        ("history", crate::changelog_v3_activation::HISTORY),
        ("source_holds", crate::changelog_v3_activation::SOURCE_HOLDS),
    ] {
        assert_eq!(
            read.open_table(table).unwrap().iter().unwrap().count(),
            0,
            "the source-only {name} rows are dropped"
        );
    }
}
