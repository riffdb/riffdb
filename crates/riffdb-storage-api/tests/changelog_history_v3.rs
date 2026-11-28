#![forbid(unsafe_code)]
//! Fixed roots are consistency evidence, never a caller-minted durability permit.
// req: REP-003, REC-001, STO-012

use riffdb_storage_api::{
    AuthoritativeTransactionBindingV3, AuthoritativeTransactionV3, ChangelogAttributionV3,
    ChangelogHistoryPointV3 as Point, ChangelogHistoryStateV3 as History,
    ChangelogLineageV3 as Lineage, ChangelogTransactionSequence as Sequence, LeadershipEpochV1,
    ReplicationFollowerStateV3 as Follower,
};
use riffdb_types::{CommitSequence, DatabaseId, DualFrontier};

fn lineage() -> Lineage {
    Lineage::new_frozen_catalog_v1(
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x71; 10]).unwrap(),
        1,
        LeadershipEpochV1::initial(),
    )
    .unwrap()
}

/// A history whose retained chain starts at its lineage epoch: no step has
/// been applied since its minimum resume point.
fn unstepped(
    lineage: Lineage,
    anchor: Point,
    tail: Point,
    minimum_resume: Point,
) -> Result<History, riffdb_storage_api::ChangelogV3Error> {
    History::new(
        lineage,
        anchor,
        tail,
        minimum_resume,
        lineage.leadership_epoch(),
    )
}

fn point(sequence: u64) -> Point {
    Point::new(
        Sequence::new(sequence).unwrap(),
        [sequence as u8; 32],
        DualFrontier::INITIAL,
    )
}

#[test]
fn history_roots_require_ordered_exact_positions_and_nonregressing_dual_frontiers() {
    assert!(unstepped(lineage(), point(1), point(3), point(2)).is_ok());
    for (anchor, tail, minimum) in [
        (point(2), point(1), point(2)),
        (point(1), point(3), point(4)),
        (point(2), point(3), point(1)),
    ] {
        assert!(unstepped(lineage(), anchor, tail, minimum).is_err());
    }
    let divergent = Point::new(point(1).sequence(), [0xff; 32], DualFrontier::INITIAL);
    assert!(unstepped(lineage(), point(1), divergent, point(1)).is_err());
    let ahead = Point::new(
        point(1).sequence(),
        [1; 32],
        DualFrontier::new(CommitSequence::new(1), None),
    );
    assert!(unstepped(lineage(), ahead, point(2), ahead).is_err());
    assert!(
        Lineage::new_frozen_catalog_v1(lineage().database_id(), 0, LeadershipEpochV1::initial())
            .is_err()
    );
}

// req: REP-003
#[test]
fn a_history_names_a_minimum_resume_epoch_no_higher_than_its_lineage() {
    // ADR-0403 decision 9: the retained step chain starts at the boundary
    // epoch and must reach the lineage epoch, so it cannot start above it.
    let raised = Lineage::new_frozen_catalog_v1(
        lineage().database_id(),
        1,
        LeadershipEpochV1::new(3).unwrap(),
    )
    .unwrap();
    for epoch in [1, 2, 3] {
        let history = History::new(
            raised,
            point(1),
            point(1),
            point(1),
            LeadershipEpochV1::new(epoch).unwrap(),
        )
        .unwrap();
        assert_eq!(history.minimum_resume_epoch().get(), epoch);
    }
    assert!(
        History::new(
            raised,
            point(1),
            point(1),
            point(1),
            LeadershipEpochV1::new(4).unwrap(),
        )
        .is_err()
    );
}

#[test]
fn history_advancement_checks_the_original_receipt_and_allocator_without_mutating_on_refusal() {
    let initial = unstepped(lineage(), point(1), point(1), point(1)).unwrap();
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: lineage().database_id(),
        history_incarnation: 1,
        predecessor: Some(point(1).sequence()),
        sequence: point(2).sequence(),
        predecessor_frontier: DualFrontier::INITIAL,
        covered_frontier: DualFrontier::INITIAL,
        prior_history_hash: point(1).history_hash(),
    };
    let receipt =
        AuthoritativeTransactionV3::new(binding, ChangelogAttributionV3::CleanClose, vec![])
            .unwrap();
    let next = initial.advance(&receipt).unwrap();
    assert_eq!(initial.tail(), point(1));
    assert_eq!(next.tail(), Point::from_receipt(&receipt).unwrap());
    assert_eq!(next.minimum_resume(), point(1));
    assert!(next.validate_terminal_receipt(&receipt).is_ok());
    assert!(initial.validate_terminal_receipt(&receipt).is_err());
    assert!(next.validate_allocator(next.expected_allocator()).is_ok());
    assert!(
        initial
            .validate_allocator(next.expected_allocator())
            .is_err()
    );
    assert!(next.advance(&receipt).is_err());
    for changed in [
        AuthoritativeTransactionBindingV3 {
            prior_history_hash: [0xff; 32],
            ..binding
        },
        AuthoritativeTransactionBindingV3 {
            history_incarnation: 2,
            ..binding
        },
    ] {
        let bad =
            AuthoritativeTransactionV3::new(changed, ChangelogAttributionV3::CleanClose, vec![])
                .unwrap();
        assert!(initial.advance(&bad).is_err());
    }
    let exhausted = unstepped(lineage(), point(1), point(u64::MAX), point(1)).unwrap();
    assert_eq!(
        exhausted.expected_allocator(),
        riffdb_storage_api::ChangelogTransactionAllocator::Exhausted
    );
}

#[test]
fn advance_and_encode_is_exactly_advance_plus_one_canonical_encoding() {
    use riffdb_storage_api::{AuthoritativeMutationV3 as M, AuthoritativeNamespaceV1 as N};
    let initial = unstepped(lineage(), point(1), point(1), point(1)).unwrap();
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: lineage().database_id(),
        history_incarnation: 1,
        predecessor: Some(point(1).sequence()),
        sequence: point(2).sequence(),
        predecessor_frontier: DualFrontier::INITIAL,
        covered_frontier: DualFrontier::INITIAL,
        prior_history_hash: point(1).history_hash(),
    };
    for (attribution, mutations) in [
        (ChangelogAttributionV3::CleanClose, vec![]),
        (
            // Admission advances no frontier and must carry mutations.
            ChangelogAttributionV3::CommandAdmission,
            vec![
                M::put(N::Entities, b"a", None, b"inserted").unwrap(),
                M::put(N::Entities, b"b", Some([0x22; 32]), &[0x5a; 4096]).unwrap(),
            ],
        ),
    ] {
        let receipt = AuthoritativeTransactionV3::new(binding, attribution, mutations).unwrap();
        let (next, encoded) = initial.advance_and_encode(&receipt).unwrap();
        assert!(next == initial.advance(&receipt).unwrap());
        assert_eq!(encoded, receipt.encode().unwrap());
        assert_eq!(next.tail().history_hash(), receipt.history_hash().unwrap());
        // A refused successor is refused identically and encodes nothing.
        assert!(next.advance_and_encode(&receipt).is_err());
        let foreign = AuthoritativeTransactionV3::new(
            AuthoritativeTransactionBindingV3 {
                prior_history_hash: [0xff; 32],
                ..binding
            },
            ChangelogAttributionV3::CleanClose,
            vec![],
        )
        .unwrap();
        assert!(initial.advance_and_encode(&foreign).is_err());
    }
}

#[test]
fn follower_acknowledgement_cannot_lead_or_substitute_its_applied_position() {
    assert!(
        Follower::detached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap()
        )
        .attached_state()
        .is_none()
    );
    assert!(
        Follower::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage(),
            point(2),
            None
        )
        .is_ok()
    );
    let follower = Follower::attached(
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
        lineage(),
        point(2),
        Some(point(1)),
    )
    .unwrap();
    let (actual, applied, ack) = follower.attached_state().unwrap();
    assert_eq!(
        (actual, applied, ack),
        (lineage(), point(2), Some(point(1)))
    );
    assert!(
        Follower::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage(),
            point(2),
            Some(point(3))
        )
        .is_err()
    );
    let substituted = Point::new(point(2).sequence(), [0xff; 32], DualFrontier::INITIAL);
    assert!(
        Follower::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage(),
            point(2),
            Some(substituted)
        )
        .is_err()
    );
    assert!(!format!("{follower:?}").contains("717171"));
}

#[test]
fn retained_history_and_follower_envelopes_roundtrip_and_refuse_every_corrupt_byte() {
    use riffdb_storage_api::proto_codec::{
        decode_changelog_history_state_v3 as decode_history,
        decode_replication_follower_state_v3 as decode_follower,
        encode_changelog_history_state_v3 as encode_history,
        encode_replication_follower_state_v3 as encode_follower,
    };
    let history = unstepped(lineage(), point(1), point(3), point(2)).unwrap();
    let encoded_history = encode_history(history).unwrap();
    assert_eq!(
        *decode_history(encoded_history.as_bytes()).unwrap().value(),
        history
    );
    for follower in [
        Follower::detached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        ),
        Follower::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage(),
            point(3),
            None,
        )
        .unwrap(),
        Follower::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage(),
            point(3),
            Some(point(2)),
        )
        .unwrap(),
    ] {
        let encoded = encode_follower(follower).unwrap();
        assert_eq!(
            *decode_follower(encoded.as_bytes()).unwrap().value(),
            follower
        );
        assert!(decode_history(encoded.as_bytes()).is_err());
        assert!(decode_follower(encoded_history.as_bytes()).is_err());
        for (bytes, is_history) in [
            (encoded.as_bytes(), false),
            (encoded_history.as_bytes(), true),
        ] {
            let refuses = |bytes: &[u8]| {
                if is_history {
                    decode_history(bytes).is_err()
                } else {
                    decode_follower(bytes).is_err()
                }
            };
            for offset in 0..bytes.len() {
                assert!(refuses(&bytes[..offset]));
                let mut corrupt = bytes.to_vec();
                corrupt[offset] ^= 0x80;
                assert!(refuses(&corrupt));
            }
            let mut trailing = bytes.to_vec();
            trailing.push(0);
            assert!(refuses(&trailing));
        }
    }
}

#[test]
fn valid_checksums_do_not_authorize_missing_or_substituted_history_roots() {
    use riffdb_proto::{durable::encode_current_message, storage::v1 as wire};
    use riffdb_storage_api::proto_codec::{
        decode_changelog_history_state_v3, decode_replication_follower_state_v3,
    };
    let position = wire::stored_changelog_history_state_v3::Position {
        transaction_sequence: 1,
        history_hash: vec![1; 32],
        application_sequence: 0,
        administration_sequence: 0,
    };
    let valid = wire::StoredChangelogHistoryStateV3 {
        database_id: lineage().database_id().as_bytes().to_vec(),
        history_incarnation: 1,
        leadership_epoch: 1,
        catalog_digest: lineage().catalog_digest().to_vec(),
        anchor: Some(position.clone()),
        tail: Some(position.clone()),
        minimum_resume: Some(position),
        minimum_resume_epoch: 1,
    };
    assert!(decode_changelog_history_state_v3(&encode_current_message(&valid).unwrap()).is_ok());
    for arm in 0..12 {
        let mut corrupt = valid.clone();
        match arm {
            0 => corrupt.history_incarnation = 0,
            1 => corrupt.leadership_epoch = 0,
            2 => corrupt.catalog_digest = vec![0xff; 32],
            3 => corrupt.anchor = None,
            4 => corrupt.tail = None,
            5 => corrupt.minimum_resume = None,
            6 => corrupt.tail.as_mut().unwrap().transaction_sequence = 0,
            7 => {
                corrupt
                    .minimum_resume
                    .as_mut()
                    .unwrap()
                    .transaction_sequence = 2
            }
            8 => corrupt.tail.as_mut().unwrap().history_hash = vec![0xff; 32],
            9 => corrupt.anchor.as_mut().unwrap().application_sequence = 1,
            // ADR-0403 decision 9: an absent boundary epoch, or one above the
            // lineage epoch, names no retained step chain.
            10 => corrupt.minimum_resume_epoch = 0,
            11 => corrupt.minimum_resume_epoch = 2,
            _ => unreachable!(),
        }
        let encoded = encode_current_message(&corrupt).unwrap();
        assert!(
            decode_changelog_history_state_v3(&encoded).is_err(),
            "accepted arm {arm}"
        );
    }
    use wire::stored_replication_follower_state_v3::{Attached, Detached, State};
    let identity = riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
        .unwrap()
        .as_bytes()
        .to_vec();
    let absent = encode_current_message(&wire::StoredReplicationFollowerStateV3 {
        state: None,
        store_instance_id: identity.clone(),
    })
    .unwrap();
    assert!(decode_replication_follower_state_v3(&absent).is_err());
    // ADR-0398 decision 2: the instance identity is required, sixteen bytes,
    // a UUIDv7, and never zero.
    let mut not_v7 = identity.clone();
    not_v7[6] = 0x40 | (not_v7[6] & 0x0f);
    for store_instance_id in [Vec::new(), vec![0; 16], identity[..15].to_vec(), not_v7] {
        let encoded = encode_current_message(&wire::StoredReplicationFollowerStateV3 {
            state: Some(State::Detached(Detached {})),
            store_instance_id,
        })
        .unwrap();
        assert!(decode_replication_follower_state_v3(&encoded).is_err());
    }
    let detached = encode_current_message(&wire::StoredReplicationFollowerStateV3 {
        state: Some(State::Detached(Detached {})),
        store_instance_id: identity.clone(),
    })
    .unwrap();
    assert_eq!(
        decode_replication_follower_state_v3(&detached)
            .unwrap()
            .value()
            .store_instance_id()
            .as_bytes()
            .as_slice(),
        identity.as_slice()
    );
    let attached = Attached {
        database_id: valid.database_id,
        history_incarnation: 1,
        leadership_epoch: 1,
        catalog_digest: valid.catalog_digest,
        applied: valid.tail,
        acknowledged: None,
    };
    for arm in 0..4 {
        let mut corrupt = attached.clone();
        match arm {
            0 => corrupt.applied = None,
            1 => corrupt.catalog_digest = vec![0xff; 32],
            2 => {
                corrupt.acknowledged = corrupt.applied.clone();
                corrupt.acknowledged.as_mut().unwrap().transaction_sequence = 2;
            }
            3 => {
                corrupt.acknowledged = corrupt.applied.clone();
                corrupt.acknowledged.as_mut().unwrap().history_hash = vec![0xff; 32];
            }
            _ => unreachable!(),
        }
        let encoded = encode_current_message(&wire::StoredReplicationFollowerStateV3 {
            state: Some(State::Attached(corrupt)),
            store_instance_id: identity.clone(),
        })
        .unwrap();
        assert!(decode_replication_follower_state_v3(&encoded).is_err());
    }
}

#[test]
fn history_and_follower_maximum_field_widths_fit_their_registered_payload_bounds() {
    use riffdb_storage_api::proto_codec::{
        encode_changelog_history_state_v3, encode_replication_follower_state_v3,
    };
    use riffdb_types::AdministrationSequence;
    let lineage = Lineage::new_frozen_catalog_v1(
        lineage().database_id(),
        u64::MAX,
        LeadershipEpochV1::new(u64::MAX).unwrap(),
    )
    .unwrap();
    let maximum = Point::new(
        Sequence::new(u64::MAX).unwrap(),
        [0xff; 32],
        DualFrontier::new(
            CommitSequence::new(u64::MAX),
            AdministrationSequence::new(u64::MAX),
        ),
    );
    let history =
        encode_changelog_history_state_v3(unstepped(lineage, maximum, maximum, maximum).unwrap())
            .unwrap();
    let follower = encode_replication_follower_state_v3(
        Follower::attached(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
            lineage,
            maximum,
            Some(maximum),
        )
        .unwrap(),
    )
    .unwrap();
    // Current compact envelope header is 16 bytes; every payload varint is maximal.
    assert_eq!(history.as_bytes().len(), 16 + 292);
    // The follower record carries its store's 16-byte instance identity.
    assert_eq!(follower.as_bytes().len(), 16 + 233);
}

#[test]
fn complete_history_and_follower_envelope_vectors_are_frozen() {
    use riffdb_storage_api::proto_codec::{
        encode_changelog_history_state_v3, encode_replication_follower_state_v3,
    };
    use sha2::{Digest, Sha256};
    let point = Point::new(
        Sequence::new(1).unwrap(),
        [0x77; 32],
        DualFrontier::new(CommitSequence::new(1), None),
    );
    for (encoded, fixture, digest) in [
        (
            encode_changelog_history_state_v3(unstepped(lineage(), point, point, point).unwrap())
                .unwrap(),
            include_str!("../../../fixtures/replication/changelog-history-state-v3.hex"),
            "647cd795d40afc3ab311ca02158c5e9222d4ae606a633a26e06344a7b4ba37c4",
        ),
        (
            encode_replication_follower_state_v3(Follower::detached(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            ))
            .unwrap(),
            include_str!(
                "../../../fixtures/replication/replication-follower-state-v3-detached.hex"
            ),
            "efcf69143dedd9eb35e2e78a6c2cbab351ad3f1a1c01a92d49da4a0d83896b8c",
        ),
        (
            encode_replication_follower_state_v3(
                Follower::attached(
                    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                        .unwrap(),
                    lineage(),
                    point,
                    Some(point),
                )
                .unwrap(),
            )
            .unwrap(),
            include_str!(
                "../../../fixtures/replication/replication-follower-state-v3-attached.hex"
            ),
            "518a15a55d647f3d6e705f7b2505cd8e0e6594ba6d35c9021513f535a5cbba23",
        ),
    ] {
        let hex = encoded
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
            + "\n";
        assert_eq!(hex, fixture);
        assert_eq!(
            Sha256::digest(fixture.as_bytes())
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
            digest
        );
    }
}

// req: REC-001, STO-030, STO-032, REP-003
#[test]
fn borrowed_history_validation_matches_owned_canonical_and_semantic_refusals() {
    use riffdb_storage_api::{AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N};
    use sha2::{Digest, Sha256};
    let initial = unstepped(lineage(), point(1), point(1), point(1)).unwrap();
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: lineage().database_id(),
        history_incarnation: 1,
        predecessor: Some(point(1).sequence()),
        sequence: point(2).sequence(),
        predecessor_frontier: DualFrontier::INITIAL,
        covered_frontier: DualFrontier::new(CommitSequence::new(1), None),
        prior_history_hash: point(1).history_hash(),
    };
    let receipt = AuthoritativeTransactionV3::new(
        binding,
        ChangelogAttributionV3::JournaledApplicationGroup,
        vec![
            Mutation::put(N::Entities, b"a", None, b"first").unwrap(),
            Mutation::delete(N::Entities, b"b", [0x73; 32]).unwrap(),
        ],
    )
    .unwrap();
    let bytes = receipt.encode().unwrap();
    let owned = initial.advance(&receipt).unwrap();
    assert_eq!(initial.advance_canonical_v1(&bytes).unwrap(), owned);
    owned.validate_terminal_canonical_v1(&bytes).unwrap();
    let compare = |candidate: &[u8]| {
        let owned = AuthoritativeTransactionV3::decode(candidate)
            .and_then(|receipt| initial.advance(&receipt));
        let borrowed = initial.advance_canonical_v1(candidate);
        assert_eq!(borrowed.is_ok(), owned.is_ok());
        if let (Ok(left), Ok(right)) = (owned, borrowed) {
            assert_eq!(left, right);
        }
    };
    for offset in 0..bytes.len() {
        compare(&bytes[..offset]);
        let mut corrupt = bytes.clone();
        corrupt[offset] ^= 0x80;
        compare(&corrupt);
        // An attacker with a valid checksum still cannot bypass shape,
        // namespace, canonical order, or exact history-chain checks.
        let end = corrupt.len() - 32;
        let checksum: [u8; 32] = Sha256::digest(&corrupt[..end]).into();
        corrupt[end..].copy_from_slice(&checksum);
        compare(&corrupt);
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    compare(&trailing);
    assert!(initial.validate_terminal_canonical_v1(&bytes).is_err());
}

// req: REC-005, STO-030, STO-032, REP-003
#[test]
fn borrowed_history_validation_accepts_the_exact_catalog_maximum_receipt() {
    use riffdb_storage_api::{
        AuthoritativeMutationV3 as Mutation, AuthoritativeNamespaceV1 as N,
        AuthoritativeStateCatalogV2, MAX_CHANGELOG_FRAME_BYTES,
    };
    let lineage = Lineage::new_with_catalog(
        lineage().database_id(),
        1,
        LeadershipEpochV1::initial(),
        AuthoritativeStateCatalogV2.digest(),
    )
    .unwrap();
    let initial = unstepped(lineage, point(1), point(1), point(1)).unwrap();
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: lineage.database_id(),
        history_incarnation: 1,
        predecessor: Some(point(1).sequence()),
        sequence: point(2).sequence(),
        predecessor_frontier: DualFrontier::INITIAL,
        covered_frontier: DualFrontier::new(CommitSequence::new(1), None),
        prior_history_hash: point(1).history_hash(),
    };
    // V2 catalog: 166 + 4*34 frame header, 48 footer, 4 row length;
    // receipt: 160 fixed bytes and 44 mutation bytes plus a one-byte key.
    let maximum = MAX_CHANGELOG_FRAME_BYTES - (166 + 4 * 34 + 48 + 4);
    let receipt = AuthoritativeTransactionV3::new_for_catalog(
        binding,
        ChangelogAttributionV3::JournaledApplicationGroup,
        vec![Mutation::put(N::Entities, b"a", None, &vec![0x71; maximum - 160 - 44 - 1]).unwrap()],
        lineage.catalog_digest(),
    )
    .unwrap();
    let bytes = receipt.encode().unwrap();
    let expected = initial.advance(&receipt).unwrap();
    drop(receipt);
    assert_eq!(bytes.len(), maximum);
    assert_eq!(initial.advance_canonical_v1(&bytes).unwrap(), expected);
    expected.validate_terminal_canonical_v1(&bytes).unwrap();
    let mut corrupt = bytes;
    let last = corrupt.len() - 1;
    corrupt[last] ^= 1;
    assert!(initial.advance_canonical_v1(&corrupt).is_err());
}
