//! ADR-0422 decision 2: `ReceivedReceipts` (kind 8, version 8) frame codec,
//! closed version/kind/shape refusals, and frozen vector verification.
// req: REP-002

use super::*;
use crate::journal::{
    FRAME_VERSION_V5, JournalFrame, JournalFrameKind, SAGA_JOURNAL_FRAME_VERSION,
    TRANSITION_JOURNAL_FRAME_VERSION,
};
use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1, AuthoritativeTransactionBindingV3,
    AuthoritativeTransactionV3, ChangelogAttributionV3, ChangelogTransactionSequence,
};
use riffdb_types::{AdministrationSequence, CommitSequence, DatabaseId, DualFrontier};

const FIXTURE: &str =
    include_str!("../../../../fixtures/compatibility/journal-frame-v8-received-receipts.hex");

fn sample_database_id() -> DatabaseId {
    DatabaseId::from_bytes([
        0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x42,
    ])
    .expect("valid database id")
}

fn sample_receipt_bytes() -> Box<[u8]> {
    let binding = AuthoritativeTransactionBindingV3 {
        database_id: sample_database_id(),
        history_incarnation: 1,
        predecessor: None,
        sequence: ChangelogTransactionSequence::new(1).expect("nonzero"),
        predecessor_frontier: DualFrontier::new(None, None),
        covered_frontier: DualFrontier::new(CommitSequence::new(1), None),
        prior_history_hash: [0x11; 32],
    };
    let mutation = AuthoritativeMutationV3::put(
        AuthoritativeNamespaceV1::Entities,
        b"entity-1",
        None,
        &1_u64.to_be_bytes(),
    )
    .expect("valid mutation");
    let receipt = AuthoritativeTransactionV3::new(
        binding,
        ChangelogAttributionV3::JournaledApplicationGroup,
        vec![mutation],
    )
    .expect("valid receipt");
    receipt.encode().expect("encode receipt").into_boxed_slice()
}

fn sample_frame() -> JournalFrame {
    let receipt = sample_receipt_bytes();
    JournalFrame::received_receipts_frame(
        sample_database_id(),
        None,
        CommitSequence::new(1),
        None,
        None,
        1,
        [0x33; 32],
        vec![receipt],
    )
    .expect("valid ReceivedReceipts frame")
}

fn decode_hex_lines(raw: &str) -> Vec<u8> {
    let hex: String = raw
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    assert_eq!(hex.len() % 2, 0, "even hex length");
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex byte"))
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[test]
// req: REP-002
fn received_receipts_frame_round_trips_and_matches_frozen_vector() {
    let frame = sample_frame();
    let encoded = frame.encode().expect("encode frame");
    assert_eq!(encoded.kind(), JournalFrameKind::ReceivedReceipts);
    assert_eq!(
        u16::from_be_bytes([encoded.as_bytes()[8], encoded.as_bytes()[9]]),
        RECEIVED_RECEIPTS_JOURNAL_FRAME_VERSION
    );
    assert_eq!(
        encoded.as_bytes()[26],
        JournalFrameKind::ReceivedReceipts as u8
    );

    let (decoded, hash) = JournalFrame::decode(encoded.as_bytes()).expect("decode frame");
    assert_eq!(hash, encoded.frame_hash());
    assert_eq!(decoded, frame);
    assert_eq!(decoded.received_receipts().len(), 1);
    assert_eq!(decoded.received_receipts()[0], sample_receipt_bytes());

    let frozen = decode_hex_lines(FIXTURE);
    assert_eq!(
        encode_hex(encoded.as_bytes()),
        encode_hex(&frozen),
        "frozen vector mismatch for journal-frame-v8-received-receipts.hex"
    );
}

#[test]
// req: REP-002
fn received_receipts_frame_refuses_wrong_version_kind_empty_and_mutations() {
    // Empty receipts list refused.
    assert_eq!(
        JournalFrame::received_receipts_frame(
            sample_database_id(),
            None,
            CommitSequence::new(1),
            None,
            None,
            1,
            [0x33; 32],
            Vec::new(),
        ),
        Err(JournalCodecError::InvalidValue)
    );

    // Non-monotonic frontier refused.
    assert_eq!(
        JournalFrame::received_receipts_frame(
            sample_database_id(),
            CommitSequence::new(2),
            CommitSequence::new(1),
            None,
            None,
            1,
            [0x33; 32],
            vec![sample_receipt_bytes()],
        ),
        Err(JournalCodecError::InvalidValue)
    );
    assert_eq!(
        JournalFrame::received_receipts_frame(
            sample_database_id(),
            None,
            CommitSequence::new(1),
            AdministrationSequence::new(2),
            AdministrationSequence::new(1),
            1,
            [0x33; 32],
            vec![sample_receipt_bytes()],
        ),
        Err(JournalCodecError::InvalidValue)
    );

    // Wrong frame version carrying kind 8 is refused after re-signing checksum.
    let encoded = sample_frame().encode().expect("encode");
    for wrong_version in [
        FRAME_VERSION_V5,
        SAGA_JOURNAL_FRAME_VERSION,
        TRANSITION_JOURNAL_FRAME_VERSION,
    ] {
        let mut bytes = encoded.as_bytes().to_vec();
        bytes[8..10].copy_from_slice(&wrong_version.to_be_bytes());
        let footer = bytes.len() - FRAME_FOOTER_BYTES;
        let digest = crate::journal::content_digest(&bytes[..footer]);
        bytes[footer + 16..].copy_from_slice(&digest);
        assert_eq!(
            JournalFrame::decode(&bytes),
            Err(JournalCodecError::UnknownVersion),
            "version {wrong_version} must not be admitted for ReceivedReceipts"
        );
    }

    // Version 8 carrying non-ReceivedReceipts kind is refused.
    for wrong_kind in [
        JournalFrameKind::Command,
        JournalFrameKind::ServiceAudit,
        JournalFrameKind::SagaTransition,
        JournalFrameKind::OutboxTransition,
        JournalFrameKind::EventConsumerTransition,
    ] {
        let mut bytes = encoded.as_bytes().to_vec();
        bytes[26] = wrong_kind as u8;
        let footer = bytes.len() - FRAME_FOOTER_BYTES;
        let digest = crate::journal::content_digest(&bytes[..footer]);
        bytes[footer + 16..].copy_from_slice(&digest);
        assert_eq!(
            JournalFrame::decode(&bytes),
            Err(JournalCodecError::UnknownVersion),
            "kind {wrong_kind:?} must not be admitted at version 8"
        );
    }
}
