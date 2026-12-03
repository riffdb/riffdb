//! Frozen vectors and closed-shape refusals for ADR-0418 transition frames.

use std::num::NonZeroU32;

use riffdb_storage_api::proto_codec::encode_changelog_transaction_allocator_v3;
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, ChangelogTransactionAllocator, ChangelogTransactionSequence,
    ConsumerDeliveryStateV1, EventConsumerIdentityV1, OutboxDestinationIdV1,
    StoredEventConsumerDeliveryV1, StoredEventConsumerV1, StoredOutboxStatusV1,
};
use riffdb_types::{
    CommitSequence, DatabaseId, EventConsumerName, EventDeliveryAttempt, EventId, EventLeaseToken,
    PartitionKeyHash, QueryParameterHash, ReactiveModuleHash, ReactiveOperationName, Timestamp,
};

use super::super::{
    COMPACT_MAX_JOURNAL_FRAME_BYTES, FRAME_FOOTER_BYTES, FRAME_VERSION_V5, FrameChangelogBinding,
    HASH_BYTES, JournalCodecError, JournalFrame, JournalFrameKind, JournalMutation,
    JournalMutationBuffer, JournalTable, logical_frame_digest,
};
use super::{MAX_OUTBOX_COMBINED_GROUP_ENTRIES, MAX_OUTBOX_FRAME_TRANSITIONS};
use crate::keys::{encode_event_consumer_delivery_key, encode_event_consumer_key};

const REGENERATE: &str = "RIFFDB_REGENERATE_TRANSITION_FRAME_VECTORS";

fn database_id() -> DatabaseId {
    DatabaseId::from_unix_milliseconds_and_random(1, [0x77; 10]).unwrap()
}

fn binding() -> FrameChangelogBinding {
    FrameChangelogBinding {
        history_incarnation: 7,
        predecessor: ChangelogTransactionSequence::new(41),
        sequence: ChangelogTransactionSequence::new(42).unwrap(),
        prior_history_hash: [0x5a; HASH_BYTES],
        catalog_digest: [0xc3; HASH_BYTES],
    }
}

fn allocator() -> JournalMutation {
    let before = ChangelogTransactionAllocator::Next(binding().sequence);
    let after = before.allocate_one().unwrap().1;
    JournalMutation::replace(
        JournalTable::Meta,
        N::NextChangelogTransaction
            .metadata_key()
            .unwrap()
            .as_bytes(),
        encode_changelog_transaction_allocator_v3(before)
            .unwrap()
            .as_bytes(),
        encode_changelog_transaction_allocator_v3(after)
            .unwrap()
            .into_bytes(),
    )
    .unwrap()
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::new(seconds, 0).unwrap()
}

fn event(sequence: u64) -> EventId {
    EventId::new(CommitSequence::new(sequence).unwrap(), 0)
}

fn delivering(event_id: EventId) -> StoredOutboxStatusV1 {
    StoredOutboxStatusV1::delivering(
        event_id,
        NonZeroU32::MIN,
        OutboxDestinationIdV1::new("primary").unwrap(),
        at(1_800_000_000),
        at(1_800_000_030),
    )
}

fn status_put(event_id: EventId, prior: Option<&StoredOutboxStatusV1>) -> JournalMutation {
    let key = crate::keys::encode_event_key(event_id).to_vec();
    let value = crate::codec::encode_outbox_status_v1(&delivering(event_id))
        .unwrap()
        .into_bytes();
    match prior {
        None => JournalMutation::put(JournalTable::OutboxStatus, key, value),
        Some(prior) => JournalMutation::replace(
            JournalTable::OutboxStatus,
            key,
            crate::codec::encode_outbox_status_v1(prior)
                .unwrap()
                .as_bytes(),
            value,
        ),
    }
    .unwrap()
}

fn delivered(event_id: EventId) -> StoredOutboxStatusV1 {
    StoredOutboxStatusV1::delivered(
        event_id,
        NonZeroU32::MIN,
        OutboxDestinationIdV1::new("primary").unwrap(),
        at(1_800_000_010),
    )
}

/// A put of `updated` over its event's Delivering row (a success).
fn success_put(event_id: EventId) -> JournalMutation {
    JournalMutation::replace(
        JournalTable::OutboxStatus,
        crate::keys::encode_event_key(event_id).to_vec(),
        crate::codec::encode_outbox_status_v1(&delivering(event_id))
            .unwrap()
            .as_bytes(),
        crate::codec::encode_outbox_status_v1(&delivered(event_id))
            .unwrap()
            .into_bytes(),
    )
    .unwrap()
}

/// `successes` success puts then `claims` claim puts on disjoint events
/// (ADR-0418 Amendment 2's combined frame).
fn combined_mutations(successes: usize, claims: usize) -> Vec<JournalMutation> {
    let mut mutations = Vec::with_capacity(1 + successes + claims);
    for ordinal in 0..successes {
        mutations.push(success_put(event(1_000 + u64::try_from(ordinal).unwrap())));
    }
    for ordinal in 0..claims {
        mutations.push(status_put(
            event(2_000 + u64::try_from(ordinal).unwrap()),
            None,
        ));
    }
    mutations.push(allocator());
    mutations
}

/// `count` claim puts on distinct events, the largest plain outbox frame.
fn plain_mutations(count: usize) -> Vec<JournalMutation> {
    let mut mutations = vec![allocator()];
    for ordinal in 0..count {
        mutations.push(status_put(
            event(3_000 + u64::try_from(ordinal).unwrap()),
            None,
        ));
    }
    mutations
}

fn identity(seed: u8) -> EventConsumerIdentityV1 {
    EventConsumerIdentityV1::new(
        database_id(),
        ReactiveModuleHash::from_bytes([seed; 32]),
        ReactiveOperationName::new("BudgetAllocations").unwrap(),
        QueryParameterHash::from_bytes([2; 32]),
        EventConsumerName::new("journaled-consumer").unwrap(),
    )
}

fn consumer_put(seed: u8) -> JournalMutation {
    let identity = identity(seed);
    let hash = identity.identity_hash();
    let consumer =
        StoredEventConsumerV1::initial(identity, PartitionKeyHash::from_bytes([3; 32]), 1).unwrap();
    JournalMutation::put(
        JournalTable::EventConsumers,
        encode_event_consumer_key(hash).to_vec(),
        crate::codec::encode_event_consumer_v1(&consumer)
            .unwrap()
            .into_bytes(),
    )
    .unwrap()
}

fn leased(seed: u8, event_id: EventId) -> Vec<u8> {
    let delivery = StoredEventConsumerDeliveryV1::new(
        identity(seed).identity_hash(),
        event_id,
        1,
        ConsumerDeliveryStateV1::Leased {
            attempt: EventDeliveryAttempt::first(),
            token: EventLeaseToken::from_bytes([0x4c; 32]),
            expires_at: at(1_800_000_600),
        },
    )
    .unwrap();
    crate::codec::encode_event_consumer_delivery_v1(&delivery)
        .unwrap()
        .into_bytes()
}

fn delivery_put(seed: u8, event_id: EventId) -> JournalMutation {
    JournalMutation::put(
        JournalTable::EventConsumerDeliveries,
        encode_event_consumer_delivery_key(identity(seed).identity_hash(), event_id).to_vec(),
        leased(seed, event_id),
    )
    .unwrap()
}

fn delivery_delete(seed: u8, event_id: EventId) -> JournalMutation {
    JournalMutation::delete_matching(
        JournalTable::EventConsumerDeliveries,
        encode_event_consumer_delivery_key(identity(seed).identity_hash(), event_id).to_vec(),
        &leased(seed, event_id),
    )
    .unwrap()
}

fn encode(
    kind: JournalFrameKind,
    transitions: u16,
    mutations: Vec<JournalMutation>,
) -> Result<Vec<u8>, JournalCodecError> {
    encode_with(kind, transitions, mutations, false)
}

/// Encodes a transition frame, with `unchecked` outside its closed shape.
fn encode_with(
    kind: JournalFrameKind,
    transitions: u16,
    mutations: Vec<JournalMutation>,
    unchecked: bool,
) -> Result<Vec<u8>, JournalCodecError> {
    let mut buffer = JournalMutationBuffer::default();
    if unchecked {
        buffer.skip_transition_shape_check();
    }
    buffer.extend(mutations)?;
    JournalFrame::encode_buffered_transition(
        kind,
        database_id(),
        CommitSequence::new(9),
        None,
        transitions,
        [0x11; HASH_BYTES],
        buffer,
        binding(),
    )
    .map(|frame| frame.as_bytes().to_vec())
}

fn outbox_mutations() -> Vec<JournalMutation> {
    vec![
        allocator(),
        status_put(event(5), None),
        status_put(event(6), Some(&delivering(event(6)))),
    ]
}

fn consumer_mutations() -> Vec<JournalMutation> {
    vec![
        allocator(),
        consumer_put(1),
        delivery_put(1, event(5)),
        delivery_delete(1, event(4)),
    ]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn frozen(name: &str, actual: &[u8], golden: &str) {
    if std::env::var_os(REGENERATE).is_some() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/compatibility")
            .join(name);
        std::fs::write(path, format!("{}\n", hex(actual))).unwrap();
        return;
    }
    assert_eq!(hex(actual), golden.trim(), "{name} changed");
}

/// Like [`frozen`], for a fixture of `case hex` lines.
fn frozen_lines(name: &str, actual: &str, golden: &str) {
    if std::env::var_os(REGENERATE).is_some() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/compatibility")
            .join(name);
        std::fs::write(path, actual).unwrap();
        return;
    }
    assert!(actual == golden, "{name} changed");
}

fn reseal(mut bytes: Vec<u8>, offset: usize, replacement: u8) -> Vec<u8> {
    bytes[offset] = replacement;
    let footer = bytes.len() - FRAME_FOOTER_BYTES;
    let checksum = logical_frame_digest(&bytes[..footer]);
    bytes[footer + 16..].copy_from_slice(&checksum);
    bytes
}

// req: CON-004, REC-001
#[test]
fn transition_v7_vectors_are_frozen_with_closed_versions_and_kinds() {
    for (kind, transitions, mutations, name, golden) in [
        (
            JournalFrameKind::OutboxTransition,
            2,
            outbox_mutations(),
            "journal-frame-v7-outbox-transition.hex",
            include_str!(
                "../../../../fixtures/compatibility/journal-frame-v7-outbox-transition.hex"
            ),
        ),
        (
            JournalFrameKind::OutboxTransition,
            64,
            plain_mutations(MAX_OUTBOX_FRAME_TRANSITIONS),
            "journal-frame-v7-outbox-transition-64.hex",
            include_str!(
                "../../../../fixtures/compatibility/journal-frame-v7-outbox-transition-64.hex"
            ),
        ),
        (
            JournalFrameKind::OutboxTransition,
            128,
            combined_mutations(64, 64),
            "journal-frame-v7-outbox-success-and-claim.hex",
            include_str!(
                "../../../../fixtures/compatibility/journal-frame-v7-outbox-success-and-claim.hex"
            ),
        ),
        (
            JournalFrameKind::EventConsumerTransition,
            1,
            consumer_mutations(),
            "journal-frame-v7-event-consumer-transition.hex",
            include_str!(
                "../../../../fixtures/compatibility/journal-frame-v7-event-consumer-transition.hex"
            ),
        ),
    ] {
        let bytes = encode(kind, transitions, mutations.clone()).unwrap();
        frozen(name, &bytes, golden);
        let (frame, _) = JournalFrame::decode(&bytes).unwrap();
        assert_eq!(frame.kind(), kind);
        assert_eq!(frame.mutations(), mutations.as_slice());
        assert_eq!(frame.encode().unwrap().as_bytes(), bytes);
        // No application or administration sequence is assigned (CON-004).
        assert_eq!(frame.predecessor_sequence(), frame.covered_sequence());
        assert_eq!(
            frame.predecessor_administration_sequence(),
            frame.covered_administration_sequence()
        );
        // Version 7 belongs to exactly these kinds, and these kinds to it.
        for (offset, replacement) in [
            (9, u8::try_from(FRAME_VERSION_V5).unwrap()),
            (9, 6),
            (26, JournalFrameKind::Command as u8),
            (26, JournalFrameKind::SagaTransition as u8),
        ] {
            assert_eq!(
                JournalFrame::decode(&reseal(bytes.clone(), offset, replacement)).unwrap_err(),
                JournalCodecError::UnknownVersion,
                "{kind:?} relabelled at byte {offset}"
            );
        }
        // Relabelled as the other transition kind, the closed shape refuses it.
        let other = if kind == JournalFrameKind::OutboxTransition {
            JournalFrameKind::EventConsumerTransition
        } else {
            JournalFrameKind::OutboxTransition
        };
        assert!(JournalFrame::decode(&reseal(bytes.clone(), 26, other as u8)).is_err());
    }
}

// req: CON-004
#[test]
fn transition_frames_refuse_every_shape_outside_the_closed_one() {
    use JournalFrameKind::{EventConsumerTransition as Consumer, OutboxTransition as Outbox};
    let foreign = JournalMutation::put(JournalTable::Entities, vec![1; 8], vec![2; 8]).unwrap();
    let status_for_other_event = JournalMutation::put(
        JournalTable::OutboxStatus,
        crate::keys::encode_event_key(event(5)).to_vec(),
        crate::codec::encode_outbox_status_v1(&delivering(event(6)))
            .unwrap()
            .into_bytes(),
    )
    .unwrap();
    let status_delete = JournalMutation::delete_matching(
        JournalTable::OutboxStatus,
        crate::keys::encode_event_key(event(5)).to_vec(),
        b"prior",
    )
    .unwrap();
    let refused: Vec<(&str, JournalFrameKind, u16, Vec<JournalMutation>)> = vec![
        ("no allocator", Outbox, 1, vec![status_put(event(5), None)]),
        (
            "two allocators",
            Outbox,
            1,
            vec![allocator(), allocator(), status_put(event(5), None)],
        ),
        ("no status", Outbox, 1, vec![allocator()]),
        (
            "count mismatch",
            Outbox,
            1,
            vec![
                allocator(),
                status_put(event(5), None),
                status_put(event(6), None),
            ],
        ),
        (
            "duplicate key",
            Outbox,
            2,
            vec![
                allocator(),
                status_put(event(5), None),
                status_put(event(5), None),
            ],
        ),
        (
            "foreign table",
            Outbox,
            1,
            vec![allocator(), status_put(event(5), None), foreign.clone()],
        ),
        (
            "status for another event",
            Outbox,
            1,
            vec![allocator(), status_for_other_event],
        ),
        ("status delete", Outbox, 1, vec![allocator(), status_delete]),
        (
            "consumer row in an outbox frame",
            Outbox,
            1,
            vec![allocator(), status_put(event(5), None), consumer_put(1)],
        ),
        (
            "no consumer row",
            Consumer,
            1,
            vec![allocator(), delivery_put(1, event(5))],
        ),
        (
            "two consumers",
            Consumer,
            1,
            vec![allocator(), consumer_put(1), delivery_put(2, event(5))],
        ),
        (
            "two transitions",
            Consumer,
            2,
            vec![allocator(), consumer_put(1)],
        ),
        (
            "outbox status in a consumer frame",
            Consumer,
            1,
            vec![allocator(), consumer_put(1), status_put(event(5), None)],
        ),
        (
            "foreign table in a consumer frame",
            Consumer,
            1,
            vec![allocator(), consumer_put(1), foreign],
        ),
    ];
    for (case, kind, transitions, mutations) in refused {
        assert_eq!(
            encode(kind, transitions, mutations).unwrap_err(),
            JournalCodecError::InvalidValue,
            "{case} was encoded"
        );
    }
    // Only the two transition kinds use this encoder.
    for kind in [JournalFrameKind::Command, JournalFrameKind::SagaTransition] {
        assert_eq!(
            encode(kind, 1, vec![allocator(), consumer_put(1)]).unwrap_err(),
            JournalCodecError::InvalidValue
        );
    }
}

// req: CON-004, EFF-002
#[test]
fn the_largest_consumer_frame_fits_the_compact_frame_bound() {
    let maximum = riffdb_storage_api::MAX_CONSUMER_DELIVERY_RECORDS;
    let mut mutations = vec![allocator(), consumer_put(1)];
    // A net change may replace every live delivery row with a disjoint set.
    for ordinal in 0..maximum {
        let ordinal = u64::try_from(ordinal).unwrap();
        mutations.push(delivery_put(1, event(1_000_000 + ordinal)));
        mutations.push(delivery_delete(1, event(1 + ordinal)));
    }
    let bytes = encode(JournalFrameKind::EventConsumerTransition, 1, mutations).unwrap();
    assert!(
        bytes.len() <= COMPACT_MAX_JOURNAL_FRAME_BYTES,
        "{} bytes exceed the compact frame bound",
        bytes.len()
    );
    let (frame, _) = JournalFrame::decode(&bytes).unwrap();
    assert_eq!(frame.mutations().len(), 2 + 2 * maximum);

    // One delivery row past the bound is refused.
    let mut over = vec![allocator(), consumer_put(1)];
    for ordinal in 0..=maximum {
        over.push(delivery_put(
            1,
            event(1_000_000 + u64::try_from(ordinal).unwrap()),
        ));
    }
    assert_eq!(
        encode(JournalFrameKind::EventConsumerTransition, 1, over).unwrap_err(),
        JournalCodecError::InvalidValue
    );

    // An outbox frame holds at most one group of statuses.
    let mut statuses = vec![allocator()];
    for ordinal in 0..=MAX_OUTBOX_FRAME_TRANSITIONS {
        statuses.push(status_put(
            event(100 + u64::try_from(ordinal).unwrap()),
            None,
        ));
    }
    let count = u16::try_from(MAX_OUTBOX_FRAME_TRANSITIONS + 1).unwrap();
    assert_eq!(
        encode(JournalFrameKind::OutboxTransition, count, statuses).unwrap_err(),
        JournalCodecError::InvalidValue
    );
}

// req: CON-004, EFF-002
#[test]
fn outbox_frames_take_exactly_the_two_amended_shapes() {
    use JournalFrameKind::OutboxTransition as Outbox;
    let count = |mutations: &[JournalMutation]| u16::try_from(mutations.len() - 1).unwrap();
    // Accepted: 1 to 64 puts of any states, and 1 to 64 successes followed
    // by 1 to 64 claims (ADR-0418 Amendment 2 decision 2).
    for mutations in [
        plain_mutations(1),
        plain_mutations(MAX_OUTBOX_FRAME_TRANSITIONS),
        combined_mutations(1, 0),
        combined_mutations(64, 0),
        combined_mutations(1, 1),
        combined_mutations(1, 64),
        combined_mutations(64, 1),
        combined_mutations(64, 64),
    ] {
        let bytes = encode(Outbox, count(&mutations), mutations.clone()).unwrap();
        let (frame, _) = JournalFrame::decode(&bytes).unwrap();
        assert_eq!(frame.mutations(), mutations.as_slice());
    }
    assert_eq!(MAX_OUTBOX_FRAME_TRANSITIONS, 64);
    assert_eq!(MAX_OUTBOX_COMBINED_GROUP_ENTRIES, 64);

    let mut claims_then_successes = combined_mutations(0, 40);
    claims_then_successes.pop();
    for ordinal in 0..40 {
        claims_then_successes.push(success_put(event(1_000 + ordinal)));
    }
    claims_then_successes.push(allocator());
    let mut interleaved = combined_mutations(40, 0);
    interleaved.pop();
    interleaved.push(status_put(event(2_000), None));
    for ordinal in 40..80 {
        interleaved.push(success_put(event(1_000 + ordinal)));
    }
    interleaved.push(allocator());
    let mut retry_in_combined = combined_mutations(40, 40);
    let retry = StoredOutboxStatusV1::pending(
        event(9_000),
        riffdb_storage_api::OutboxRetryMetadataV1::new(
            NonZeroU32::MIN,
            at(1_800_000_000),
            Some(at(1_800_000_100)),
            OutboxDestinationIdV1::new("primary").unwrap(),
            None,
        ),
    );
    retry_in_combined.insert(
        0,
        JournalMutation::replace(
            JournalTable::OutboxStatus,
            crate::keys::encode_event_key(event(9_000)).to_vec(),
            crate::codec::encode_outbox_status_v1(&delivering(event(9_000)))
                .unwrap()
                .as_bytes(),
            crate::codec::encode_outbox_status_v1(&retry)
                .unwrap()
                .into_bytes(),
        )
        .unwrap(),
    );
    let mut duplicate_across_groups = combined_mutations(40, 0);
    duplicate_across_groups.pop();
    duplicate_across_groups.push(status_put(event(1_000), None));
    for ordinal in 0..25 {
        duplicate_across_groups.push(status_put(event(2_000 + ordinal), None));
    }
    duplicate_across_groups.push(allocator());
    let refused: Vec<(&str, u16, Vec<JournalMutation>)> = vec![
        (
            "65 puts of one state",
            65,
            plain_mutations(MAX_OUTBOX_FRAME_TRANSITIONS + 1),
        ),
        ("65 successes", 65, combined_mutations(65, 0)),
        ("65 successes then a claim", 66, combined_mutations(65, 1)),
        ("a success then 65 claims", 66, combined_mutations(1, 65)),
        (
            "64 successes then 65 claims",
            129,
            combined_mutations(64, 65),
        ),
        ("claims before successes", 80, claims_then_successes),
        ("a claim between successes", 81, interleaved),
        ("a retry in a combined frame", 81, retry_in_combined),
        ("an event in both groups", 66, duplicate_across_groups),
        ("count below the puts", 127, combined_mutations(64, 64)),
        ("count above the puts", 129, combined_mutations(64, 64)),
    ];

    // The decoder refuses what the encoder would: each refused shape,
    // encoded past the encoder's check, is frozen and refused on decode.
    let mut vectors = String::new();
    for (case, transitions, mutations) in refused {
        assert_eq!(
            encode(Outbox, transitions, mutations.clone()).unwrap_err(),
            JournalCodecError::InvalidValue,
            "{case} was encoded"
        );
        let bytes = encode_with(Outbox, transitions, mutations, true).unwrap();
        vectors.push_str(&format!("{} {}\n", case.replace(' ', "-"), hex(&bytes)));
    }
    frozen_lines(
        "journal-frame-v7-outbox-refusals.hex",
        &vectors,
        include_str!("../../../../fixtures/compatibility/journal-frame-v7-outbox-refusals.hex"),
    );
    let golden =
        include_str!("../../../../fixtures/compatibility/journal-frame-v7-outbox-refusals.hex");
    assert_eq!(golden.lines().count(), 11);
    for line in golden.lines() {
        let (case, hex_bytes) = line.split_once(' ').unwrap();
        let bytes = (0..hex_bytes.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex_bytes[at..at + 2], 16).unwrap())
            .collect::<Vec<_>>();
        assert!(
            matches!(
                JournalFrame::decode(&bytes),
                Err(JournalCodecError::InvalidValue)
            ),
            "the frozen {case} vector was not refused as invalid"
        );
    }

    // A frozen combined frame whose header count is altered no longer
    // decodes.
    let bytes = encode(Outbox, 128, combined_mutations(64, 64)).unwrap();
    // The header's transition count is the big-endian u16 at bytes 60..62.
    assert_eq!(&bytes[60..62], &128_u16.to_be_bytes());
    let altered = reseal(bytes, 61, 0x7f);
    assert!(JournalFrame::decode(&altered).is_err());
}
