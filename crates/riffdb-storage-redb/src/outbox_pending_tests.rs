use std::num::NonZeroU32;

use redb::ReadableDatabase;
use riffdb_storage_api::{OutboxDestinationIdV1, OutboxRetryMetadataV1, StoredOutboxStatusV1};
use riffdb_types::{CommitSequence, Timestamp};

use super::*;

const REGENERATE: &str = "RIFFDB_REGENERATE_OUTBOX_PENDING_VECTORS";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn event(sequence: u64, index: u32) -> EventId {
    EventId::new(CommitSequence::new(sequence).unwrap(), index)
}

fn destination() -> OutboxDestinationIdV1 {
    OutboxDestinationIdV1::new("fixture-destination").unwrap()
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).unwrap()
}

fn encoded(status: &StoredOutboxStatusV1) -> Vec<u8> {
    crate::codec::encode_outbox_status_v1(status)
        .unwrap()
        .as_bytes()
        .to_vec()
}

fn pending(event_id: EventId) -> Vec<u8> {
    encoded(&StoredOutboxStatusV1::pending(
        event_id,
        OutboxRetryMetadataV1::new(
            NonZeroU32::MIN,
            at(1_700_000_000),
            None,
            destination(),
            None,
        ),
    ))
}

fn delivering(event_id: EventId) -> Vec<u8> {
    encoded(&StoredOutboxStatusV1::delivering(
        event_id,
        NonZeroU32::MIN,
        destination(),
        at(1_700_000_000),
        at(1_700_000_060),
    ))
}

fn delivered(event_id: EventId) -> Vec<u8> {
    encoded(&StoredOutboxStatusV1::delivered(
        event_id,
        NonZeroU32::MIN,
        destination(),
        at(1_700_000_001),
    ))
}

fn dead_letter(event_id: EventId) -> Vec<u8> {
    encoded(&StoredOutboxStatusV1::dead_letter(
        event_id,
        3,
        destination(),
        at(1_700_000_002),
        None,
    ))
}

// req: STO-031, TXN-042
// Frozen ADR-0420 Amendment 1 vectors: a key of each state and the value.
#[test]
fn outbox_pending_key_and_value_encodings_are_frozen() {
    let cases = [
        ("pending", encode_event(STATE_PENDING, event(1, 0))),
        (
            "delivering",
            encode_event(STATE_DELIVERING, event(0x0102_0304_0506_0708, 9)),
        ),
        (
            "dead_letter",
            encode_event(STATE_DEAD_LETTER, event(u64::MAX, u32::MAX)),
        ),
        ("value", VALUE.to_vec()),
    ];
    let actual = cases
        .iter()
        .map(|(case, bytes)| format!("{case} {}\n", hex(bytes)))
        .collect::<String>();
    let name = "outbox-pending-v1.hex";
    if std::env::var_os(REGENERATE).is_some() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/compatibility")
            .join(name);
        std::fs::write(path, &actual).unwrap();
        return;
    }
    assert_eq!(
        actual,
        include_str!("../../../fixtures/compatibility/outbox-pending-v1.hex"),
        "{name} changed"
    );
    for (case, bytes) in &cases[..3] {
        let (state, _) = decode_key(bytes).unwrap();
        assert_eq!(
            encode_event(state, decode_key(bytes).unwrap().1),
            *bytes,
            "{case}"
        );
    }
    decode_value(&VALUE).unwrap();
}

// req: STO-031
#[test]
fn malformed_keys_and_values_are_typed_corruption() {
    let event_key = encode_event_key(event(1, 0));
    for state in [0_u8, 4, 0xff] {
        let error = decode_key(&encode_key(state, &event_key)).unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::CorruptData);
    }
    for key in [
        Vec::new(),
        vec![STATE_PENDING],
        encode_key(STATE_PENDING, &[0; 11]),
    ] {
        assert_eq!(
            decode_key(&key).unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
    }
    for value in [&[][..], &[0][..], &[2][..], &[1, 0][..]] {
        assert_eq!(
            decode_value(value).unwrap_err().kind(),
            StorageErrorKind::CorruptData
        );
    }
    assert_eq!(
        state_of(b"not-a-status").unwrap_err().kind(),
        StorageErrorKind::CorruptData
    );
}

// req: STO-031, TXN-042
#[test]
fn every_status_names_one_state_and_delivered_names_none() {
    let id = event(7, 2);
    assert_eq!(state_of(&pending(id)).unwrap(), Some(STATE_PENDING));
    assert_eq!(state_of(&delivering(id)).unwrap(), Some(STATE_DELIVERING));
    assert_eq!(state_of(&dead_letter(id)).unwrap(), Some(STATE_DEAD_LETTER));
    assert_eq!(state_of(&delivered(id)).unwrap(), None);

    // Absence names state 1; a claim moves 1 to 2, success 2 to nothing, a
    // retry 2 to 1, dead letter 2 to 3 and a redrive 3 to 1.
    let claim = delivering(id);
    assert_eq!(
        status_change(None, Some(&claim)).unwrap(),
        (Some(STATE_PENDING), Some(STATE_DELIVERING))
    );
    assert_eq!(
        status_change(Some(&claim), Some(&delivered(id))).unwrap(),
        (Some(STATE_DELIVERING), None)
    );
    assert_eq!(
        status_change(Some(&claim), Some(&pending(id))).unwrap(),
        (Some(STATE_DELIVERING), Some(STATE_PENDING))
    );
    assert_eq!(
        status_change(Some(&claim), Some(&dead_letter(id))).unwrap(),
        (Some(STATE_DELIVERING), Some(STATE_DEAD_LETTER))
    );
    assert_eq!(
        status_change(Some(&dead_letter(id)), Some(&pending(id))).unwrap(),
        (Some(STATE_DEAD_LETTER), Some(STATE_PENDING))
    );
    // A status delete (a prune) derives nothing.
    assert_eq!(status_change(Some(&claim), None).unwrap(), (None, None));
}

fn rows(database: &redb::Database) -> Vec<(u8, EventId)> {
    let read = database.begin_read().unwrap();
    let table = read.open_table(crate::layout::OUTBOX_PENDING).unwrap();
    table
        .iter()
        .unwrap()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            decode_value(value.value()).unwrap();
            decode_key(key.value()).unwrap()
        })
        .collect()
}

// req: STO-031, TXN-042
#[test]
fn materialized_transitions_keep_exactly_one_row_per_undelivered_event() {
    let database = redb::Database::builder()
        .create_with_backend(redb::backends::InMemoryBackend::new())
        .unwrap();
    let (first, second) = (event(1, 0), event(1, 1));
    let keys = [first, second].map(|id| encode_event_key(id).to_vec());
    let write = database.begin_write().unwrap();
    insert_pending(&write, &keys).unwrap();
    // A repeated derivation is the same row.
    insert_pending(&write, &keys[..1]).unwrap();
    apply_status_change(&write, &keys[0], None, Some(&delivering(first))).unwrap();
    write.commit().unwrap();
    assert_eq!(
        rows(&database),
        vec![(STATE_PENDING, second), (STATE_DELIVERING, first)]
    );

    let write = database.begin_write().unwrap();
    apply_status_change(
        &write,
        &keys[0],
        Some(&delivering(first)),
        Some(&delivered(first)),
    )
    .unwrap();
    write.commit().unwrap();
    assert_eq!(rows(&database), vec![(STATE_PENDING, second)]);

    // A status naming a row that is absent is corruption, never a skip.
    let write = database.begin_write().unwrap();
    let error = apply_status_change(
        &write,
        &keys[0],
        Some(&delivering(first)),
        Some(&pending(first)),
    )
    .unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::CorruptData);
    drop(write);

    let write = database.begin_write().unwrap();
    assert_eq!(remove_sequence_range(&write, 1, 1).unwrap(), 1);
    write.commit().unwrap();
    assert!(rows(&database).is_empty());
}
