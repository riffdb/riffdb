#![forbid(unsafe_code)]
//! Probes of ADR-0387's open premises U5 and U9 (annex section 6), answered
//! by WP-984 before it builds on them. Each test pins the fact the answer
//! rests on; none proves a requirement.

use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N, AuthoritativeTransactionBindingV3,
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogTransactionSequence,
    ReplicationAuthorityClassV1, ReplicationTransferV1,
};
use sha2::{Digest, Sha256};

fn binding() -> AuthoritativeTransactionBindingV3 {
    use riffdb_types::{CommitSequence, DatabaseId, DualFrontier};
    AuthoritativeTransactionBindingV3 {
        database_id: DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x75; 10])
            .unwrap(),
        history_incarnation: 1,
        predecessor: None,
        sequence: ChangelogTransactionSequence::new(1).unwrap(),
        predecessor_frontier: DualFrontier::INITIAL,
        covered_frontier: DualFrontier::new(CommitSequence::new(1), None),
        prior_history_hash: [0; 32],
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// U9 ("V3 receipts carry enough to invert a suffix in place") is false: a
/// replacement and a deletion carry the prior value only as its SHA-256, so
/// no suffix receipt can be inverted to the state before it. ADR-0387
/// decision 10 and annex 4.6 then select the sibling store: a node rebuilds
/// to its fork point by bootstrapping a sibling store and swapping it in.
#[test]
fn u9_a_v3_receipt_carries_no_prior_value_to_invert() {
    let before = b"u9-prior-value-that-no-receipt-carries";
    let after = b"u9-replacement";
    let replace = AuthoritativeMutationV3::replace(N::Entities, b"k1", before, after).unwrap();
    let delete = AuthoritativeMutationV3::delete_matching(N::Entities, b"k2", before).unwrap();
    for mutation in [&replace, &delete] {
        assert_eq!(
            mutation.expected_hash(),
            Some(Sha256::digest(before).into())
        );
        assert_ne!(mutation.value(), Some(before.as_slice()));
    }
    assert_eq!(delete.value(), None, "a deletion carries no value at all");
    let receipt = AuthoritativeTransactionV3::new(
        binding(),
        ChangelogAttributionV3::JournaledApplicationGroup,
        vec![replace, delete],
    )
    .unwrap();
    let encoded = receipt.encode().unwrap();
    assert!(contains(&encoded, after), "the post-image is carried");
    assert!(
        !contains(&encoded, before),
        "the prior value never enters a receipt"
    );
    let decoded = AuthoritativeTransactionV3::decode(&encoded).unwrap();
    assert!(
        decoded
            .mutations()
            .iter()
            .all(|mutation| mutation.value() != Some(before.as_slice()))
    );
}

/// U5 ("replicated registrations survive promotion as usable holds") is
/// false: follower registrations live in the source holds namespace and the
/// changelog history in its own, and both are source-only replication
/// control, never replicated. A follower holds neither (riffdb-storage-redb
/// `follower_never_copies_or_materializes_source_history_rows`), so a node
/// promoted from a follower starts with no registration of any member.
#[test]
fn u5_registrations_and_history_are_source_only_and_never_replicated() {
    for namespace in [N::ReplicationSourceHolds, N::ChangelogHistory] {
        assert_eq!(
            namespace.class(),
            ReplicationAuthorityClassV1::ReplicationControl(ReplicationTransferV1::SourceOnly),
            "{namespace:?}"
        );
    }
}
