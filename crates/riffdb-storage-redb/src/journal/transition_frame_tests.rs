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

fn encode_fused_with(
    kind: JournalFrameKind,
    predecessor_admin: Option<riffdb_types::AdministrationSequence>,
    covered_admin: Option<riffdb_types::AdministrationSequence>,
    transitions: u16,
    audit_count: u16,
    mutations: Vec<JournalMutation>,
    unchecked: bool,
) -> Result<Vec<u8>, JournalCodecError> {
    let mut buffer = JournalMutationBuffer::default();
    if unchecked {
        buffer.skip_transition_shape_check();
    }
    buffer.extend(mutations)?;
    JournalFrame::encode_buffered_transition_with_audits(
        kind,
        database_id(),
        CommitSequence::new(9),
        predecessor_admin,
        covered_admin,
        transitions,
        audit_count,
        [0x11; HASH_BYTES],
        buffer,
        binding(),
    )
    .map(|frame| frame.as_bytes().to_vec())
}

fn admin_seq(n: u64) -> riffdb_types::AdministrationSequence {
    riffdb_types::AdministrationSequence::new(n).unwrap()
}

fn uuid_v7_bytes(seed: u8) -> [u8; 16] {
    let mut bytes = [seed; 16];
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}

fn fused_audit_record(
    sequence: u64,
    request_byte: u8,
    operation: riffdb_types::ServiceOperationV1,
    phase: riffdb_types::ServiceAuditPhaseV1,
    consumer_seed: u8,
) -> riffdb_storage_api::StoredServiceAuditRecordV1 {
    let id = identity(consumer_seed);
    let target_hash = riffdb_types::event_consumer_identity_hash(
        id.database_id(),
        id.reactive_module_hash(),
        id.operation_name(),
        id.parameter_hash(),
        id.consumer_name(),
    );
    let principal = riffdb_storage_api::AuditPrincipalV1::new(
        riffdb_types::ActorId::new("fused-consumer-actor").unwrap(),
        riffdb_types::ActorKind::Human,
        riffdb_types::CapabilityId::from_bytes(uuid_v7_bytes(0x61)).unwrap(),
        std::num::NonZeroU64::MIN,
    );
    let targets = riffdb_types::ServiceAuditTargetsV1::new(vec![
        riffdb_types::ServiceAuditTargetV1::EventConsumer {
            lineage: riffdb_types::ContractLineage::new("legal_spend").unwrap(),
            module_hash: id.reactive_module_hash(),
            operation_name: id.operation_name().clone(),
            consumer_identity_hash: target_hash,
        },
    ])
    .unwrap();
    let intent = riffdb_storage_api::ServiceAuditAppendIntentV1::new(
        riffdb_types::RequestId::from_bytes(uuid_v7_bytes(request_byte)).unwrap(),
        at(1_800_000_050),
        operation,
        phase,
        principal,
        riffdb_types::ServiceIngressKindV1::Grpc,
        targets,
        None,
        riffdb_types::ServiceAuditLinkV1::None,
    )
    .unwrap();
    riffdb_storage_api::StoredServiceAuditRecordV1::from_intent(admin_seq(sequence), &intent)
}

fn audit_put(record: &riffdb_storage_api::StoredServiceAuditRecordV1) -> JournalMutation {
    let encoded = crate::codec::encode_administration_audit_record_v1(
        &riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(record.clone()),
    )
    .unwrap();
    JournalMutation::put(
        JournalTable::Audit,
        crate::keys::encode_audit_key(record.administration_sequence()).to_vec(),
        encoded.into_bytes(),
    )
    .unwrap()
}

fn audit_index_put(request_byte: u8, sequence: u64) -> JournalMutation {
    let req = riffdb_types::RequestId::from_bytes(uuid_v7_bytes(request_byte)).unwrap();
    let seq = admin_seq(sequence);
    let encoded = crate::codec::encode_service_audit_request_index_v1(
        riffdb_storage_api::StoredServiceAuditRequestIndexV1::new(req, seq),
    )
    .unwrap();
    JournalMutation::put(
        JournalTable::AuditByRequest,
        crate::keys::encode_audit_by_request_key(req, seq).to_vec(),
        encoded.into_bytes(),
    )
    .unwrap()
}

fn admin_allocator_replace(before_next: u64, after_next: u64) -> JournalMutation {
    let before = riffdb_storage_api::AdministrationSequenceAllocator::Next(admin_seq(before_next));
    let after = riffdb_storage_api::AdministrationSequenceAllocator::Next(admin_seq(after_next));
    JournalMutation::replace(
        JournalTable::Meta,
        crate::layout::META_ADMINISTRATION_SEQUENCE.as_bytes(),
        crate::codec::encode_administration_sequence_allocator_v1(before)
            .unwrap()
            .as_bytes(),
        crate::codec::encode_administration_sequence_allocator_v1(after)
            .unwrap()
            .into_bytes(),
    )
    .unwrap()
}

fn fused_consumer_mutations(deletes: usize) -> Vec<JournalMutation> {
    let started = fused_audit_record(
        11,
        0x33,
        riffdb_types::ServiceOperationV1::AcknowledgeEventStream,
        riffdb_types::ServiceAuditPhaseV1::Started,
        1,
    );
    let succeeded = fused_audit_record(
        12,
        0x33,
        riffdb_types::ServiceOperationV1::AcknowledgeEventStream,
        riffdb_types::ServiceAuditPhaseV1::Succeeded,
        1,
    );
    let mut mutations = vec![
        audit_put(&started),
        audit_index_put(0x33, 11),
        consumer_put(1),
    ];
    for ordinal in 0..deletes {
        mutations.push(delivery_delete(
            1,
            event(4 + u64::try_from(ordinal).unwrap()),
        ));
    }
    mutations.push(audit_put(&succeeded));
    mutations.push(audit_index_put(0x33, 12));
    mutations.push(admin_allocator_replace(11, 13));
    mutations.push(allocator());
    mutations
}

// req: CON-002, CON-003, CON-004, CON-005, CON-007, CON-008
#[test]
fn fused_consumer_acknowledgement_v7_vector_is_frozen_and_advances_two_admin_sequences() {
    let mutations = fused_consumer_mutations(2);
    let bytes = encode_fused_with(
        JournalFrameKind::EventConsumerTransition,
        Some(admin_seq(10)),
        Some(admin_seq(12)),
        1,
        2,
        mutations.clone(),
        false,
    )
    .unwrap();
    frozen(
        "journal-frame-v7-fused-event-consumer-transition.hex",
        &bytes,
        include_str!(
            "../../../../fixtures/compatibility/journal-frame-v7-fused-event-consumer-transition.hex"
        ),
    );
    let (frame, _) = JournalFrame::decode(&bytes).unwrap();
    assert_eq!(frame.kind(), JournalFrameKind::EventConsumerTransition);
    assert_eq!(frame.mutations(), mutations.as_slice());
    assert_eq!(frame.encode().unwrap().as_bytes(), bytes);
    assert_eq!(frame.predecessor_sequence(), CommitSequence::new(9));
    assert_eq!(frame.covered_sequence(), CommitSequence::new(9));
    assert_eq!(
        frame.predecessor_administration_sequence(),
        Some(admin_seq(10))
    );
    assert_eq!(frame.covered_administration_sequence(), Some(admin_seq(12)));
    assert_eq!(frame.transition_count(), 1);
    assert_eq!(frame.command_count(), 0);
    assert_eq!(frame.audit_count(), 2);

    for (offset, replacement) in [
        (26, JournalFrameKind::OutboxTransition as u8),
        (26, JournalFrameKind::ServiceAudit as u8),
    ] {
        assert!(JournalFrame::decode(&reseal(bytes.clone(), offset, replacement)).is_err());
    }
}

// req: CON-004, CON-005
#[test]
fn fused_consumer_acknowledgement_refuses_every_audit_shape_outside_the_closed_pair() {
    use JournalFrameKind::{EventConsumerTransition as Consumer, OutboxTransition as Outbox};
    use riffdb_types::{ServiceAuditPhaseV1 as Phase, ServiceOperationV1 as Op};

    let started_11 = fused_audit_record(11, 0x33, Op::AcknowledgeEventStream, Phase::Started, 1);
    let succeeded_12 =
        fused_audit_record(12, 0x33, Op::AcknowledgeEventStream, Phase::Succeeded, 1);
    let succeeded_13 =
        fused_audit_record(13, 0x33, Op::AcknowledgeEventStream, Phase::Succeeded, 1);

    let single_audit = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        admin_allocator_replace(11, 12),
        allocator(),
    ];
    let three_audits = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        audit_put(&succeeded_13),
        audit_index_put(0x33, 13),
        admin_allocator_replace(11, 14),
        allocator(),
    ];
    let wrong_operation = vec![
        audit_put(&fused_audit_record(
            11,
            0x33,
            Op::ConsumeEventStream,
            Phase::Started,
            1,
        )),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&fused_audit_record(
            12,
            0x33,
            Op::ConsumeEventStream,
            Phase::Succeeded,
            1,
        )),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let failed_terminal = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&fused_audit_record(
            12,
            0x33,
            Op::AcknowledgeEventStream,
            Phase::Failed,
            1,
        )),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let mismatched_request = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&fused_audit_record(
            12,
            0x44,
            Op::AcknowledgeEventStream,
            Phase::Succeeded,
            1,
        )),
        audit_index_put(0x44, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let mismatched_target = vec![
        audit_put(&fused_audit_record(
            11,
            0x33,
            Op::AcknowledgeEventStream,
            Phase::Started,
            2,
        )),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&fused_audit_record(
            12,
            0x33,
            Op::AcknowledgeEventStream,
            Phase::Succeeded,
            2,
        )),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let both_before = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        consumer_put(1),
        delivery_delete(1, event(4)),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let both_after = vec![
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let missing_index = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&succeeded_12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let missing_admin_allocator = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        allocator(),
    ];
    let wrong_admin_allocator = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_delete(1, event(4)),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 14),
        allocator(),
    ];
    let zero_deletes = fused_consumer_mutations(0);
    let sixty_five_deletes = fused_consumer_mutations(65);
    let delivery_put_in_fused = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        consumer_put(1),
        delivery_put(1, event(5)),
        delivery_delete(1, event(4)),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];
    let consumer_delete = {
        let prior = consumer_put(1);
        let del = JournalMutation::delete_matching(
            JournalTable::EventConsumers,
            prior.key().to_vec(),
            prior.value().unwrap(),
        )
        .unwrap();
        vec![
            audit_put(&started_11),
            audit_index_put(0x33, 11),
            del,
            delivery_delete(1, event(4)),
            audit_put(&succeeded_12),
            audit_index_put(0x33, 12),
            admin_allocator_replace(11, 13),
            allocator(),
        ]
    };
    let outbox_with_audits = vec![
        audit_put(&started_11),
        audit_index_put(0x33, 11),
        status_put(event(5), None),
        audit_put(&succeeded_12),
        audit_index_put(0x33, 12),
        admin_allocator_replace(11, 13),
        allocator(),
    ];

    let refused = vec![
        ("single-audit-row", Consumer, 10, 11, 1, 1, single_audit),
        ("three-audit-rows", Consumer, 10, 13, 1, 3, three_audits),
        (
            "wrong-audit-operation",
            Consumer,
            10,
            12,
            1,
            2,
            wrong_operation,
        ),
        (
            "failed-terminal-phase",
            Consumer,
            10,
            12,
            1,
            2,
            failed_terminal,
        ),
        (
            "mismatched-request-id",
            Consumer,
            10,
            12,
            1,
            2,
            mismatched_request,
        ),
        (
            "mismatched-consumer-target",
            Consumer,
            10,
            12,
            1,
            2,
            mismatched_target,
        ),
        (
            "both-audits-before-transition",
            Consumer,
            10,
            12,
            1,
            2,
            both_before,
        ),
        (
            "both-audits-after-transition",
            Consumer,
            10,
            12,
            1,
            2,
            both_after,
        ),
        (
            "missing-request-index",
            Consumer,
            10,
            12,
            1,
            2,
            missing_index,
        ),
        (
            "missing-admin-allocator",
            Consumer,
            10,
            12,
            1,
            2,
            missing_admin_allocator,
        ),
        (
            "wrong-admin-allocator-next",
            Consumer,
            10,
            12,
            1,
            2,
            wrong_admin_allocator,
        ),
        (
            "zero-delivery-deletes",
            Consumer,
            10,
            12,
            1,
            2,
            zero_deletes,
        ),
        (
            "sixty-five-delivery-deletes",
            Consumer,
            10,
            12,
            1,
            2,
            sixty_five_deletes,
        ),
        (
            "delivery-put-in-fused-frame",
            Consumer,
            10,
            12,
            1,
            2,
            delivery_put_in_fused,
        ),
        (
            "consumer-delete-in-fused-frame",
            Consumer,
            10,
            12,
            1,
            2,
            consumer_delete,
        ),
        (
            "audit-in-outbox-frame",
            Outbox,
            10,
            12,
            1,
            2,
            outbox_with_audits,
        ),
    ];

    let mut vectors = String::new();
    for (case, kind, before, after, transitions, audits, mutations) in refused {
        assert_eq!(
            encode_fused_with(
                kind,
                Some(admin_seq(before)),
                Some(admin_seq(after)),
                transitions,
                audits,
                mutations.clone(),
                false,
            )
            .unwrap_err(),
            JournalCodecError::InvalidValue,
            "{case} was accepted by encoder"
        );
        let raw = encode_fused_with(
            kind,
            Some(admin_seq(before)),
            Some(admin_seq(after)),
            transitions,
            audits,
            mutations,
            true,
        )
        .unwrap();
        vectors.push_str(&format!("{case} {}\n", hex(&raw)));
    }
    frozen_lines(
        "journal-frame-v7-consumer-audit-refusals.hex",
        &vectors,
        include_str!(
            "../../../../fixtures/compatibility/journal-frame-v7-consumer-audit-refusals.hex"
        ),
    );
    let golden = include_str!(
        "../../../../fixtures/compatibility/journal-frame-v7-consumer-audit-refusals.hex"
    );
    assert_eq!(golden.lines().count(), 16);
    for line in golden.lines() {
        let (case, hex_bytes) = line.split_once(' ').unwrap();
        let bytes = (0..hex_bytes.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&hex_bytes[at..at + 2], 16).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            JournalFrame::decode(&bytes).unwrap_err(),
            JournalCodecError::InvalidValue,
            "frozen refusal vector {case} was not refused on decode"
        );
    }
}

// req: CON-004, CON-007, EFF-002
#[test]
fn the_largest_fused_consumer_acknowledgement_frame_fits_the_compact_frame_bound() {
    use riffdb_storage_api::{
        ConsumerCheckpointV1, MAX_CONSUMER_BATCH_ITEMS, MAX_CONSUMER_SPARSE_RESOLUTIONS,
        SparseConsumerResolutionV1, SparseResolutionKindV1,
    };
    let max_op = "A".repeat(ReactiveOperationName::MAX_BYTES);
    let max_consumer_name = "c".repeat(riffdb_types::MAX_EVENT_CONSUMER_NAME_BYTES);
    let max_lineage = "l".repeat(riffdb_types::MAX_CONTRACT_LINEAGE_BYTES);
    let max_actor = "p".repeat(riffdb_types::MAX_ACTOR_ID_BYTES);
    let max_approval = "a".repeat(riffdb_types::MAX_APPROVAL_ID_BYTES);
    let scope = riffdb_types::EventConsumerPrincipalScopeV1::new(
        riffdb_types::ActorId::new(max_actor.clone()).unwrap(),
        riffdb_types::ActorKind::Agent,
    );
    let id = EventConsumerIdentityV1::new_for_principal(
        database_id(),
        ReactiveModuleHash::from_bytes([0xee; 32]),
        ReactiveOperationName::new(max_op).unwrap(),
        QueryParameterHash::from_bytes([0xdd; 32]),
        EventConsumerName::new(max_consumer_name).unwrap(),
        scope,
    );
    let sparse = (0..MAX_CONSUMER_SPARSE_RESOLUTIONS)
        .map(|i| {
            SparseConsumerResolutionV1::new(
                event(10_000 + u64::try_from(i).unwrap()),
                SparseResolutionKindV1::Acknowledged,
            )
        })
        .collect::<Vec<_>>();
    let consumer = StoredEventConsumerV1::checked(
        id.clone(),
        PartitionKeyHash::from_bytes([0xcc; 32]),
        u64::MAX,
        riffdb_types::EventConsumerRevision::new(u64::MAX).unwrap(),
        ConsumerCheckpointV1::After(event(9_999)),
        sparse,
    )
    .unwrap();
    let consumer_mutation = JournalMutation::put(
        JournalTable::EventConsumers,
        encode_event_consumer_key(id.identity_hash()).to_vec(),
        crate::codec::encode_event_consumer_v1(&consumer)
            .unwrap()
            .into_bytes(),
    )
    .unwrap();

    let target_hash = riffdb_types::event_consumer_identity_hash(
        id.database_id(),
        id.reactive_module_hash(),
        id.operation_name(),
        id.parameter_hash(),
        id.consumer_name(),
    );
    let principal = riffdb_storage_api::AuditPrincipalV1::new(
        riffdb_types::ActorId::new(max_actor).unwrap(),
        riffdb_types::ActorKind::Agent,
        riffdb_types::CapabilityId::from_bytes(uuid_v7_bytes(0xff)).unwrap(),
        std::num::NonZeroU64::MAX,
    );
    let targets = riffdb_types::ServiceAuditTargetsV1::new(vec![
        riffdb_types::ServiceAuditTargetV1::EventConsumer {
            lineage: riffdb_types::ContractLineage::new(max_lineage).unwrap(),
            module_hash: id.reactive_module_hash(),
            operation_name: id.operation_name().clone(),
            consumer_identity_hash: target_hash,
        },
    ])
    .unwrap();
    let approval = Some(riffdb_types::ApprovalId::new(max_approval).unwrap());
    let req = riffdb_types::RequestId::from_bytes(uuid_v7_bytes(0xab)).unwrap();
    let started_intent = riffdb_storage_api::ServiceAuditAppendIntentV1::new(
        req,
        at(1_800_000_100),
        riffdb_types::ServiceOperationV1::AcknowledgeEventStream,
        riffdb_types::ServiceAuditPhaseV1::Started,
        principal.clone(),
        riffdb_types::ServiceIngressKindV1::McpHttp,
        targets.clone(),
        approval.clone(),
        riffdb_types::ServiceAuditLinkV1::None,
    )
    .unwrap();
    let succeeded_intent = riffdb_storage_api::ServiceAuditAppendIntentV1::new(
        req,
        at(1_800_000_101),
        riffdb_types::ServiceOperationV1::AcknowledgeEventStream,
        riffdb_types::ServiceAuditPhaseV1::Succeeded,
        principal,
        riffdb_types::ServiceIngressKindV1::McpHttp,
        targets,
        approval,
        riffdb_types::ServiceAuditLinkV1::None,
    )
    .unwrap();
    let started =
        riffdb_storage_api::StoredServiceAuditRecordV1::from_intent(admin_seq(11), &started_intent);
    let succeeded = riffdb_storage_api::StoredServiceAuditRecordV1::from_intent(
        admin_seq(12),
        &succeeded_intent,
    );

    let mut mutations = vec![
        audit_put(&started),
        audit_index_put(0xab, 11),
        consumer_mutation,
    ];
    for ordinal in 0..MAX_CONSUMER_BATCH_ITEMS {
        let eid = event(1 + u64::try_from(ordinal).unwrap());
        let delivery = StoredEventConsumerDeliveryV1::new(
            id.identity_hash(),
            eid,
            u64::MAX,
            ConsumerDeliveryStateV1::Leased {
                attempt: EventDeliveryAttempt::first(),
                token: EventLeaseToken::from_bytes([0x4c; 32]),
                expires_at: at(1_800_000_600),
            },
        )
        .unwrap();
        let prior = crate::codec::encode_event_consumer_delivery_v1(&delivery)
            .unwrap()
            .into_bytes();
        mutations.push(
            JournalMutation::delete_matching(
                JournalTable::EventConsumerDeliveries,
                encode_event_consumer_delivery_key(id.identity_hash(), eid).to_vec(),
                &prior,
            )
            .unwrap(),
        );
    }
    mutations.push(audit_put(&succeeded));
    mutations.push(audit_index_put(0xab, 12));
    mutations.push(admin_allocator_replace(11, 13));
    mutations.push(allocator());

    let bytes = encode_fused_with(
        JournalFrameKind::EventConsumerTransition,
        Some(admin_seq(10)),
        Some(admin_seq(12)),
        1,
        2,
        mutations,
        false,
    )
    .unwrap();
    assert!(
        bytes.len() <= COMPACT_MAX_JOURNAL_FRAME_BYTES,
        "maximal fused consumer frame ({} bytes) exceeds COMPACT_MAX_JOURNAL_FRAME_BYTES ({})",
        bytes.len(),
        COMPACT_MAX_JOURNAL_FRAME_BYTES
    );
    let (decoded, _) = JournalFrame::decode(&bytes).unwrap();
    assert_eq!(decoded.audit_count(), 2);
}
