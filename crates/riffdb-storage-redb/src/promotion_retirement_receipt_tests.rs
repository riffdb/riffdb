//! The retained walk's retirement-receipt rules (ADR-0379 decisions 3 and 7),
//! on canonical receipts without a store: a store that can hold a valid
//! retirement needs a catalog V3 promotion, which WP-968 builds.
// req: PRT-001
use super::*;
use crate::changelog_v3_roots::RetirementLineages;
use riffdb_storage_api::{
    AuthoritativeStateCatalogV3, ChangelogLineageV3, PromotionReceiptEvidenceV1,
};
use riffdb_types::{
    AdministrationSequence, DatabaseId, DualFrontier, LeadershipEpochV1,
    ReplicationPromotionOperationId, RequestId, Timestamp,
};

fn database() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [7; 10]).unwrap()
}

fn lineage(incarnation: u64, epoch: u64) -> ChangelogLineageV3 {
    ChangelogLineageV3::new_with_catalog(
        database(),
        incarnation,
        LeadershipEpochV1::new(epoch).unwrap(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap()
}

fn point(sequence: u64, administration: u64) -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(sequence).unwrap(),
        [sequence as u8; 32],
        DualFrontier::new(None, AdministrationSequence::new(administration)),
    )
}

/// A retained chain of `lineage` whose tail is the retirement's observed point.
fn chain(lineage: ChangelogLineageV3) -> ChangelogHistoryStateV3 {
    let tail = point(20, 7);
    ChangelogHistoryStateV3::new_unstepped_for_test(lineage, tail, tail, tail).unwrap()
}

/// The retirement of a promotion published in `lineage`.
fn retirement(lineage: ChangelogLineageV3) -> Retirement {
    Retirement::from_canonical_parts(
        AdministrationSequence::new(8).unwrap(),
        lineage,
        point(20, 7),
        AdministrationSequence::new(5).unwrap(),
        [0x42; 32],
        ReplicationPromotionOperationId::from_bytes([
            0x01, 0x9b, 0xf6, 0xaa, 0xa6, 0x40, 0x7d, 0xe6, 0x89, 0xc9, 0x8a, 0x7f, 0x70, 0xbb,
            0xbd, 0x55,
        ])
        .unwrap(),
        RequestId::from_unix_milliseconds_and_random(1234, [0x56; 10]).unwrap(),
        Timestamp::new(1234, 5).unwrap(),
        PromotionReceiptEvidenceV1::Joined,
    )
    .unwrap()
}

/// `receipt` carried in another incarnation's chain, every other field kept.
fn rebound(receipt: &AuthoritativeTransactionV3, incarnation: u64) -> AuthoritativeTransactionV3 {
    AuthoritativeTransactionV3::new_for_catalog(
        AuthoritativeTransactionBindingV3 {
            history_incarnation: incarnation,
            ..receipt.binding()
        },
        ChangelogAttributionV3::PromotionRetirement,
        receipt.mutations().to_vec(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap()
}

#[test]
fn a_retirement_receipt_is_of_the_chains_incarnation_at_no_later_epoch() {
    let retired = lineage(3, 2);
    let receipt = retirement_receipt(&retirement(retired)).unwrap();
    assert_eq!(
        validate_retirement_receipt(&receipt, chain(retired)).unwrap(),
        retired,
        "the promotion's own lineage"
    );
    assert_eq!(
        validate_retirement_receipt(&receipt, chain(lineage(3, 3))).unwrap(),
        retired,
        "a later epoch of the same incarnation: a switchover and back"
    );
    assert_eq!(
        validate_retirement_receipt(&receipt, chain(lineage(3, 1)))
            .err()
            .map(|error| error.kind()),
        Some(StorageErrorKind::CorruptData),
        "a retirement of a future epoch"
    );
    assert_eq!(
        validate_retirement_receipt(&rebound(&receipt, 4), chain(lineage(4, 3)))
            .err()
            .map(|error| error.kind()),
        Some(StorageErrorKind::CorruptData),
        "an earlier incarnation's retirement rebound into this chain"
    );
}

#[test]
fn the_walk_takes_one_retirement_per_rising_lineage() {
    // A to B, then B to A: one incarnation, each promotion one epoch up.
    let mut walk = RetirementLineages::default();
    walk.observe(lineage(3, 2)).unwrap();
    walk.observe(lineage(3, 3)).unwrap();
    assert_eq!(
        walk.observe(lineage(3, 3)).err().map(|error| error.kind()),
        Some(StorageErrorKind::CorruptData),
        "a second retirement of one lineage"
    );
    let mut walk = RetirementLineages::default();
    walk.observe(lineage(3, 3)).unwrap();
    assert_eq!(
        walk.observe(lineage(3, 2)).err().map(|error| error.kind()),
        Some(StorageErrorKind::CorruptData),
        "a retirement of an earlier lineage after a later one"
    );
}
