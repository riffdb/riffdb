//! The retired ledger join's receipt matrix and the receipt-loss
//! acknowledgement frame (ADR-0379 decisions 8 and 11), driven on the
//! exclusive owner without a catalog V3 promotion: the join reads only the
//! external ledger and the acknowledgement beside it.
// req: REP-005, REC-001
use super::*;
use riffdb_storage_api::proto_codec::encode_promotion_administration;
use riffdb_storage_api::{PromotionReceiptEvidenceV1, StoredPromotionRetirementAdministrationV1};

/// A committed, reconciled promotion whose ledger receipt is `Succeeded`, and
/// the exact retirement of its control row at the observed tail.
fn retired(
    scope: &crate::test_path::ScopedDirectory,
) -> (
    RedbMaintenanceStorage,
    StoredPromotionAdministrationV1,
    StoredPromotionRetirementAdministrationV1,
) {
    let (path, mut owner, record, _) = fixture(scope);
    owner.apply_promotion_cutover(&record).unwrap();
    drop(reconcile(&mut owner, &record).unwrap());
    let observed = {
        let database = redb::Database::open(&path).unwrap();
        let read = database.begin_read().unwrap();
        crate::changelog_v3_roots::validate_retained_history(&read)
            .unwrap()
            .unwrap()
            .tail()
    };
    let encoded = encode_promotion_administration(&record).unwrap();
    let retirement = StoredPromotionRetirementAdministrationV1::for_control(
        &record,
        encoded.as_bytes(),
        observed,
        PromotionReceiptEvidenceV1::Joined,
    )
    .unwrap();
    (owner, record, retirement)
}

fn promotion(
    record: &StoredPromotionAdministrationV1,
    retirement: &StoredPromotionRetirementAdministrationV1,
) -> RetiredPromotionV1 {
    RetiredPromotionV1 {
        control: record.clone(),
        retirement: *retirement,
    }
}

fn altered(
    retirement: &StoredPromotionRetirementAdministrationV1,
    digest: [u8; 32],
    timestamp: riffdb_types::Timestamp,
) -> StoredPromotionRetirementAdministrationV1 {
    StoredPromotionRetirementAdministrationV1::from_canonical_parts(
        retirement.administration_sequence(),
        retirement.lineage(),
        retirement.observed(),
        retirement.control_sequence(),
        digest,
        retirement.operation_id(),
        retirement.request_id(),
        timestamp,
        retirement.receipt_evidence(),
    )
    .unwrap()
}

fn ledger_receipt(
    scope: &crate::test_path::ScopedDirectory,
    record: &StoredPromotionAdministrationV1,
) -> std::path::PathBuf {
    scope
        .join("backups/.maintenance/replication_promotion")
        .join(format!("{}.receipt-v1", record.attempt().request_id()))
}

fn acknowledgement(scope: &crate::test_path::ScopedDirectory) -> std::path::PathBuf {
    scope.join("backups/.maintenance/promotion-receipt-loss-acknowledgement.v1")
}

#[test]
fn retired_join_reports_present_missing_and_acknowledged_receipts() {
    let scope = crate::test_path::ScopedDirectory::new("retired-join-matrix");
    let (mut owner, record, retirement) = retired(&scope);

    let joined = owner.join_retired(promotion(&record, &retirement)).unwrap();
    assert_eq!(joined.receipt(), RetiredPromotionReceiptV1::Present);
    assert_eq!(joined.promotion().retirement(), &retirement);
    assert!(owner.reconcile().is_ok(), "a present receipt is joined");

    std::fs::remove_file(ledger_receipt(&scope, &record)).unwrap();
    let joined = owner.join_retired(promotion(&record, &retirement)).unwrap();
    assert_eq!(joined.receipt(), RetiredPromotionReceiptV1::Missing);
    assert!(
        owner.reconcile().is_ok(),
        "an absent receipt is tolerated: the retirement is the authority"
    );

    // Another promotion's acknowledgement is ignored.
    let other = altered(&retirement, [0x5a; 32], retirement.timestamp());
    owner.write_receipt_loss_acknowledgement(&other).unwrap();
    assert_eq!(
        owner
            .join_retired(promotion(&record, &retirement))
            .unwrap()
            .receipt(),
        RetiredPromotionReceiptV1::Missing
    );

    owner
        .write_receipt_loss_acknowledgement(&retirement)
        .unwrap();
    assert_eq!(
        owner
            .join_retired(promotion(&record, &retirement))
            .unwrap()
            .receipt(),
        RetiredPromotionReceiptV1::Acknowledged
    );
}

#[test]
fn retired_join_refuses_a_contradictory_receipt_and_revokes_the_join() {
    let scope = crate::test_path::ScopedDirectory::new("retired-join-contradiction");
    let (mut owner, record, retirement) = retired(&scope);
    assert!(owner.reconcile().is_ok());
    let later = riffdb_types::Timestamp::new(
        retirement.timestamp().seconds() + 1,
        retirement.timestamp().nanoseconds(),
    )
    .unwrap();
    let contradicted = altered(&retirement, *retirement.control_record_sha256(), later);
    assert_eq!(
        owner
            .join_retired(promotion(&record, &contradicted))
            .err()
            .map(|error| error.kind()),
        Some(StorageErrorKind::CorruptData),
        "a present receipt that is not this retirement's Succeeded receipt"
    );
    assert!(
        owner.reconcile().is_err(),
        "a refused join revokes the owner's prior join"
    );
    // An acknowledgement never lifts the refusal.
    owner
        .write_receipt_loss_acknowledgement(&contradicted)
        .unwrap();
    assert!(
        owner
            .join_retired(promotion(&record, &contradicted))
            .is_err()
    );
    assert!(owner.reconcile().is_err());
}

#[test]
fn retired_join_probe_keeps_an_existing_committed_join() {
    let scope = crate::test_path::ScopedDirectory::new("retired-join-keeps");
    let (mut owner, _, _) = retired(&scope);
    assert!(owner.reconcile().is_ok());
    // The store holds an unretired promotion: the probe takes no join and
    // must leave the committed promotion's reconciliation in place.
    assert!(owner.join_retired_promotion().unwrap().is_none());
    assert!(owner.reconcile().is_ok());
    assert_eq!(
        owner.acknowledge_promotion_receipt_loss().unwrap(),
        PromotionReceiptLossAcknowledgementV1::NoRetiredPromotion
    );
    assert!(owner.reconcile().is_ok());
}

#[test]
fn conversion_receipt_evidence_refuses_another_requests_success() {
    let scope = crate::test_path::ScopedDirectory::new("conversion-other-success");
    let (mut owner, record, _) = retired(&scope);
    assert_eq!(
        owner.conversion_receipt_evidence(&record, false).unwrap(),
        PromotionReceiptEvidenceV1::Joined
    );
    assert!(
        owner.conversion_receipt_evidence(&record, true).is_err(),
        "a present receipt is never waived"
    );
    let original = record.attempt();
    let initial = ReplicationPromotionReceiptV1::attempted(
        original.request(),
        RequestId::from_unix_milliseconds_and_random(1234, [0x68; 10]).unwrap(),
        original.principal().clone(),
        original.approval_id().cloned(),
        original.timestamp(),
    );
    owner.persist_promotion_receipt(&initial).unwrap();
    let mut other = ReplicationPromotionReceiptV1::from_canonical_parts(
        initial.request(),
        initial.request_id(),
        initial.principal().clone(),
        initial.approval_id().cloned(),
        initial.timestamp(),
        original.selection().cloned(),
        original.steps().to_vec(),
    )
    .unwrap();
    for phase in [
        ReplicationPromotionPhaseV1::CutoverCommitted,
        ReplicationPromotionPhaseV1::Validated,
        ReplicationPromotionPhaseV1::Succeeded,
    ] {
        other
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
    }
    owner.persist_promotion_receipt(&other).unwrap();
    assert_eq!(other.phase(), ReplicationPromotionPhaseV1::Succeeded);
    assert_eq!(
        owner
            .conversion_receipt_evidence(&record, false)
            .err()
            .map(|error| error.kind()),
        Some(StorageErrorKind::CorruptData),
        "another request's success is unreconciled against this store"
    );
}

#[test]
fn receipt_loss_acknowledgement_frame_round_trips_and_refuses_torn_or_foreign_files() {
    let scope = crate::test_path::ScopedDirectory::new("receipt-loss-acknowledgement");
    let (owner, _, retirement) = retired(&scope);
    assert!(!owner.receipt_loss_acknowledged(&retirement).unwrap());

    owner
        .write_receipt_loss_acknowledgement(&retirement)
        .unwrap();
    let frame = std::fs::read(acknowledgement(&scope)).unwrap();
    assert_eq!(frame.len(), 145);
    assert_eq!(&frame[..9], b"RIFF_PRA1");
    assert_eq!(
        &frame[9..25],
        retirement.lineage().database_id().as_bytes().as_slice()
    );
    assert_eq!(
        &frame[81..113],
        retirement.control_record_sha256().as_slice()
    );
    assert!(owner.receipt_loss_acknowledged(&retirement).unwrap());
    // Rewriting the identical record is idempotent.
    owner
        .write_receipt_loss_acknowledgement(&retirement)
        .unwrap();
    assert!(owner.receipt_loss_acknowledged(&retirement).unwrap());

    // Torn: a truncated frame is corruption, never an absent acknowledgement.
    std::fs::write(acknowledgement(&scope), &frame[..100]).unwrap();
    assert_eq!(
        owner
            .receipt_loss_acknowledged(&retirement)
            .unwrap_err()
            .kind(),
        StorageErrorKind::CorruptData
    );
    // A flipped body byte fails the checksum.
    let mut flipped = frame.clone();
    flipped[20] ^= 1;
    std::fs::write(acknowledgement(&scope), &flipped).unwrap();
    assert!(owner.receipt_loss_acknowledged(&retirement).is_err());
    // An overlong frame is refused.
    let mut longer = frame.clone();
    longer.push(0);
    std::fs::write(acknowledgement(&scope), &longer).unwrap();
    assert!(owner.receipt_loss_acknowledged(&retirement).is_err());

    // Foreign: a directory in its place is never read as an acknowledgement.
    std::fs::remove_file(acknowledgement(&scope)).unwrap();
    std::fs::create_dir(acknowledgement(&scope)).unwrap();
    assert!(owner.receipt_loss_acknowledged(&retirement).is_err());
}
