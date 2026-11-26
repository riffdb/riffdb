//! The retired ledger join's receipt matrix, the receipt-loss acknowledgement
//! frame and the conversion's receipt evidence (ADR-0379 decisions 8, 11 and
//! 13). These read only the external ledger and the acknowledgement beside
//! it, so the retired promotion is a synthetic control row planted in a
//! genuine store of either test leg and handed to `join_retired` as
//! discovered, with its `Succeeded` receipt written to the ledger directly.
// req: REP-005, REC-001
use super::*;
use riffdb_storage_api::proto_codec::encode_promotion_administration;
use riffdb_storage_api::{PromotionReceiptEvidenceV1, StoredPromotionRetirementAdministrationV1};

/// `attempt` advanced through the committed phases to `Succeeded`.
fn succeeded(attempt: &ReplicationPromotionReceiptV1) -> ReplicationPromotionReceiptV1 {
    let mut receipt = attempt.clone();
    for phase in [
        ReplicationPromotionPhaseV1::CutoverCommitted,
        ReplicationPromotionPhaseV1::Validated,
        ReplicationPromotionPhaseV1::Succeeded,
    ] {
        receipt
            .advance(ReplicationPromotionStepV1::Phase(phase))
            .unwrap();
    }
    receipt
}

/// A promotion's control row in a genuine store, its `Succeeded` ledger
/// receipt, and the exact retirement of that control row.
fn retired(
    scope: &crate::test_path::ScopedDirectory,
) -> (
    RedbMaintenanceStorage,
    StoredPromotionAdministrationV1,
    StoredPromotionRetirementAdministrationV1,
) {
    let path = scope.join("source.redb");
    {
        let mut store = crate::RedbStore::open(&path).unwrap();
        let id = DatabaseId::from_unix_milliseconds_and_random(1234, [3; 10]).unwrap();
        crate::initialize_projection_source_database_fixture(&mut store, id).unwrap();
    }
    crate::stamp_history_incarnation(
        &path,
        3,
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
    )
    .unwrap();
    let record = crate::plant_promotion_retirement_fixture(
        &path,
        crate::PromotionRetirementPlantFixture::None,
    )
    .unwrap();
    let mut owner =
        RedbMaintenanceStorage::open_for_promotion_recovery(&path, scope.join("backups")).unwrap();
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
    owner
        .persist_promotion_receipt(&succeeded(attempt))
        .unwrap();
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
    assert!(
        owner.reconcile().is_err(),
        "a Succeeded receipt with no join fences"
    );
    owner.join_retired(promotion(&record, &retirement)).unwrap();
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

/// The running server's acknowledgement over a retired join whose receipt
/// is missing.
fn missing(
    scope: &crate::test_path::ScopedDirectory,
) -> (
    RedbMaintenanceStorage,
    StoredPromotionAdministrationV1,
    StoredPromotionRetirementAdministrationV1,
) {
    let (mut owner, record, retirement) = retired(scope);
    std::fs::remove_file(ledger_receipt(scope, &record)).unwrap();
    owner.join_retired(promotion(&record, &retirement)).unwrap();
    assert_eq!(
        owner.promotion_receipt_finding().receipt(),
        Some(RetiredPromotionReceiptV1::Missing)
    );
    (owner, record, retirement)
}

#[test]
fn a_transient_rejoin_failure_keeps_the_join_and_the_finding() {
    let scope = crate::test_path::ScopedDirectory::new("ack-transient-join");
    let (mut owner, _, _) = missing(&scope);
    owner.arm_promotion_test_controller(RedbMaintenanceTestController::return_at(
        RedbMaintenanceFailpoint::BeforeRetiredLedgerJoin,
    ));
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Acknowledge
        ),
        Err(PromotionReceiptLossAcknowledgementFailureV1::Unavailable)
    );
    assert!(!acknowledgement(&scope).exists(), "nothing was written");
    assert!(
        owner.reconcile().is_ok(),
        "the earlier join still admits maintenance"
    );
    assert_eq!(
        owner.promotion_receipt_finding().receipt(),
        Some(RetiredPromotionReceiptV1::Missing),
        "the finding survives"
    );
    // The failpoint fires once: the retry acknowledges.
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Acknowledge
        ),
        Ok(PromotionReceiptLossAcknowledgementV1::Acknowledged)
    );
    assert_eq!(
        owner.promotion_receipt_finding().receipt(),
        Some(RetiredPromotionReceiptV1::Acknowledged)
    );
}

#[test]
fn a_failure_after_the_rename_is_an_unknown_outcome() {
    let scope = crate::test_path::ScopedDirectory::new("ack-after-rename");
    let (mut owner, _, _) = missing(&scope);
    owner.arm_promotion_test_controller(RedbMaintenanceTestController::return_at(
        RedbMaintenanceFailpoint::AfterAcknowledgementRename,
    ));
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Acknowledge
        ),
        Err(PromotionReceiptLossAcknowledgementFailureV1::OutcomeUnknown),
        "neither unavailable nor a ledger conflict: the record may be durable"
    );
    assert!(
        acknowledgement(&scope).exists(),
        "the record was renamed into place"
    );
    // A replay reports the record without writing; a new request finds it.
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Replay
        ),
        Ok(PromotionReceiptLossAcknowledgementV1::Acknowledged)
    );
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Acknowledge
        ),
        Ok(PromotionReceiptLossAcknowledgementV1::AlreadyAcknowledged)
    );
}

#[test]
fn a_replay_never_writes_and_a_ledger_conflict_keeps_the_finding() {
    let scope = crate::test_path::ScopedDirectory::new("ack-replay-conflict");
    let (mut owner, record, retirement) = missing(&scope);
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Replay
        ),
        Ok(PromotionReceiptLossAcknowledgementV1::NotRecorded)
    );
    assert!(!acknowledgement(&scope).exists(), "a replay writes nothing");

    // A ledger receipt that cannot be joined is a ledger conflict.
    let _ = retirement;
    std::fs::write(ledger_receipt(&scope, &record), b"not a receipt").unwrap();
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Acknowledge
        ),
        Err(PromotionReceiptLossAcknowledgementFailureV1::LedgerConflict)
    );
    assert!(!acknowledgement(&scope).exists());
    assert_eq!(
        owner.promotion_receipt_finding().receipt(),
        Some(RetiredPromotionReceiptV1::Missing),
        "a refusal leaves the finding"
    );
}

#[test]
fn a_replay_changes_no_custody_join_or_finding() {
    let scope = crate::test_path::ScopedDirectory::new("ack-replay-read-only");
    let (mut owner, record, _) = missing(&scope);
    // A ledger receipt that cannot be joined: an acknowledgement would refuse
    // and revoke the join, but a replay never re-joins.
    std::fs::write(ledger_receipt(&scope, &record), b"not a receipt").unwrap();
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Replay
        ),
        Ok(PromotionReceiptLossAcknowledgementV1::NotRecorded)
    );
    assert_eq!(
        owner.promotion_receipt_finding().receipt(),
        Some(RetiredPromotionReceiptV1::Missing)
    );
    assert!(!acknowledgement(&scope).exists(), "a replay writes nothing");
    std::fs::remove_file(ledger_receipt(&scope, &record)).unwrap();
    assert!(
        owner.reconcile().is_ok(),
        "the join was not revoked: maintenance is still admitted"
    );

    // A recorded acknowledgement is reported, and the finding reports it
    // (ADR-0379 decision 11), still without a re-join.
    owner.arm_promotion_test_controller(RedbMaintenanceTestController::return_at(
        RedbMaintenanceFailpoint::AfterAcknowledgementRename,
    ));
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Acknowledge
        ),
        Err(PromotionReceiptLossAcknowledgementFailureV1::OutcomeUnknown)
    );
    assert_eq!(
        owner.acknowledge_joined_promotion_receipt_loss(
            PromotionReceiptLossAcknowledgementModeV1::Replay
        ),
        Ok(PromotionReceiptLossAcknowledgementV1::Acknowledged)
    );
    assert_eq!(
        owner.promotion_receipt_finding().receipt(),
        Some(RetiredPromotionReceiptV1::Acknowledged),
        "a matching record marks the finding acknowledged"
    );
    assert!(owner.reconcile().is_ok());
}
