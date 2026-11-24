//! `ADR-0381` decision 10: the compensation audit discriminator rides only in
//! the V8 capsule and V7 segment successors; every other capsule keeps its
//! earlier identity and bytes.
// req: WF-015

use super::*;
use crate::proto_codec::command_segment::{
    CommandCapsuleWireVersionV1, command_capsule_wire_version_v1,
    prepare_command_segment_capsule_v1,
};
use crate::{
    StoredCommandCapsuleV1, StoredCommandCapsuleV2, StoredCommandSegmentV1,
    StoredServiceAuditRecordV1,
};
use riffdb_types::{
    CapabilityId, SagaCompensationAuditTargetV1, SagaId, ServiceAuditTargetV1,
    ServiceAuditTargetsV1,
};

const CAPSULE_V8: &str = "riffdb.storage.v1.StoredCommandCapsuleV8";
const SEGMENT_V7: &str = "riffdb.storage.v1.StoredCommandSegmentV7";

fn capsule(sequence: u64) -> StoredCommandCapsuleV2 {
    let atomic = sample::atomic_record_set_at(
        CommitSequence::new(sequence).unwrap(),
        riffdb_types::RequestId::from_bytes(sample::uuid_v7(sequence as u8 + 40)).unwrap(),
        riffdb_types::ProvenanceId::from_bytes(sample::uuid_v7(sequence as u8 + 80)).unwrap(),
    );
    StoredCommandCapsuleV2::from_base(
        sample_command_capsule_v1_from_atomic(
            &atomic,
            AdministrationSequence::new(sequence * 2 - 1).unwrap(),
        ),
        atomic.index_epochs().to_vec(),
    )
    .unwrap()
}

fn discriminator() -> SagaCompensationAuditTargetV1 {
    SagaCompensationAuditTargetV1::new(
        SagaId::from_bytes(sample::uuid_v7(7)).unwrap(),
        1,
        CapabilityId::from_bytes(sample::uuid_v7(9)).unwrap(),
        std::num::NonZeroU64::new(3).unwrap(),
    )
}

fn with_targets(
    audit: &StoredServiceAuditRecordV1,
    extra: ServiceAuditTargetV1,
) -> StoredServiceAuditRecordV1 {
    StoredServiceAuditRecordV1::from_stored_parts(
        audit.administration_sequence(),
        audit.request_id(),
        audit.timestamp(),
        audit.operation(),
        audit.phase(),
        audit.principal().cloned(),
        audit.ingress(),
        ServiceAuditTargetsV1::new(
            audit
                .targets()
                .as_slice()
                .iter()
                .cloned()
                .chain(std::iter::once(extra)),
        )
        .unwrap(),
        audit.approval_id().cloned(),
        audit.link(),
    )
    .unwrap()
}

fn base_with(
    capsule: &StoredCommandCapsuleV2,
    extra: ServiceAuditTargetV1,
) -> Result<StoredCommandCapsuleV1, crate::StorageValueError> {
    let (outcome, provenance, commit, started, terminal) = capsule.base().clone().into_parts();
    StoredCommandCapsuleV1::new(
        outcome,
        provenance,
        commit,
        with_targets(&started, extra.clone()),
        with_targets(&terminal, extra),
    )
}

fn compensating(sequence: u64) -> StoredCommandCapsuleV2 {
    let plain = capsule(sequence);
    let base = base_with(
        &plain,
        ServiceAuditTargetV1::SagaCompensation(discriminator()),
    )
    .unwrap();
    StoredCommandCapsuleV2::from_base_with_entity_transitions(
        base,
        plain.index_generation_transitions().to_vec(),
        plain.entity_transitions().to_vec(),
    )
    .unwrap()
}

fn draft(
    commands: Vec<StoredCommandCapsuleV2>,
) -> Result<StoredCommandSegmentV1, crate::StorageValueError> {
    let first = commands[0].commit_sequence();
    let manifest = crate::CommandSegmentManifestV1::new(vec![
        crate::CommandDerivedIndexManifestEntryV1::new(
            crate::CommandDerivedIndexKindV1::EventRoute,
            crate::CommandDerivedMemberV1::Event,
            vec![0x31],
            0,
            0,
            first,
        )
        .unwrap(),
    ])
    .unwrap();
    StoredCommandSegmentV1::new(
        sample::database_id(),
        1,
        None,
        commands,
        manifest,
        crate::CommandSegmentDigestV1::from_bytes([0; 32]),
    )
}

fn record_type(bytes: &[u8]) -> String {
    riffdb_proto::durable::readable_record_registry()
        .decode(bytes)
        .unwrap()
        .record_type()
        .to_owned()
}

#[test]
fn compensating_capsule_selects_v8_and_reconstructs_the_discriminator_in_both_audit_views() {
    let plain = capsule(1);
    let plain_bytes = encode_command_capsule_v2(&plain).unwrap();
    let value = compensating(1);
    assert_eq!(
        command_capsule_wire_version_v1(&value),
        CommandCapsuleWireVersionV1::V8
    );
    let encoded = assert_round_trip(
        value.clone(),
        encode_command_capsule_v2,
        decode_command_capsule_v2,
    );
    assert_eq!(record_type(encoded.as_bytes()), CAPSULE_V8);
    let decoded = decode_command_capsule_v2(encoded.as_bytes())
        .unwrap()
        .value()
        .clone();
    for audit in [
        decoded.base().started_audit(),
        decoded.base().terminal_audit(),
    ] {
        assert!(
            audit
                .targets()
                .as_slice()
                .contains(&ServiceAuditTargetV1::SagaCompensation(discriminator()))
        );
    }
    assert_eq!(
        decoded.base().saga_compensation_audit_target(),
        Some(&discriminator())
    );
    // The same command without the discriminator keeps its earlier identity
    // and its exact bytes: catalog V2 capsules are unchanged.
    assert_ne!(record_type(plain_bytes.as_bytes()), CAPSULE_V8);
    assert_eq!(encode_command_capsule_v2(&plain).unwrap(), plain_bytes);
    assert_eq!(
        command_capsule_wire_version_v1(&plain),
        CommandCapsuleWireVersionV1::V4
    );
}

#[test]
fn a_segment_holding_a_compensating_capsule_is_v7_and_round_trips_every_member() {
    let segment = draft(vec![capsule(1), compensating(2)]).unwrap();
    let (sealed, encoded) = seal_and_encode_command_segment_v1(segment).unwrap();
    assert_eq!(record_type(encoded.as_bytes()), SEGMENT_V7);
    let decoded = decode_command_segment_v1(encoded.as_bytes())
        .unwrap()
        .value()
        .clone();
    assert_eq!(decoded, sealed);
    assert_eq!(
        decoded.commands()[0]
            .base()
            .saga_compensation_audit_target(),
        None
    );
    assert_eq!(
        decoded.commands()[1]
            .base()
            .saga_compensation_audit_target(),
        Some(&discriminator())
    );
    assert_eq!(encode_command_segment_v1(&decoded).unwrap(), encoded);
}

#[test]
fn earlier_identities_never_carry_or_silently_drop_the_discriminator() {
    let value = compensating(1);
    assert!(encode_command_capsule_v1(value.base()).is_err());
    for version in [
        CommandCapsuleWireVersionV1::V4,
        CommandCapsuleWireVersionV1::V5,
        CommandCapsuleWireVersionV1::V6,
        CommandCapsuleWireVersionV1::V7,
    ] {
        assert!(prepare_command_segment_capsule_v1(&value, version).is_err());
    }
    assert!(prepare_command_segment_capsule_v1(&value, CommandCapsuleWireVersionV1::V8).is_ok());
    // At most one discriminator, and never an abandon target, in a capsule.
    let second = SagaCompensationAuditTargetV1::new(
        SagaId::from_bytes(sample::uuid_v7(8)).unwrap(),
        0,
        CapabilityId::from_bytes(sample::uuid_v7(9)).unwrap(),
        std::num::NonZeroU64::new(3).unwrap(),
    );
    assert!(base_with(&value, ServiceAuditTargetV1::SagaCompensation(second)).is_err());
    let abandon = riffdb_types::SagaAbandonAuditTargetV1::new(
        SagaId::from_bytes(sample::uuid_v7(7)).unwrap(),
        "operator",
        vec![1],
    )
    .unwrap();
    assert!(base_with(&capsule(1), ServiceAuditTargetV1::SagaAbandon(abandon)).is_err());
}

#[test]
fn a_v8_capsule_without_its_discriminator_or_with_an_unknown_revision_is_refused() {
    use prost::Message;
    let encoded = encode_command_capsule_v2(&compensating(1)).unwrap();
    let decoded = riffdb_proto::durable::readable_record_registry()
        .decode(encoded.as_bytes())
        .unwrap();
    let wire =
        riffdb_proto::storage::v1::StoredCommandCapsuleV8::decode(decoded.payload()).unwrap();

    let missing = riffdb_proto::storage::v1::StoredCommandCapsuleV8 {
        saga_compensation: None,
        ..wire.clone()
    };
    let missing = encode_message(CAPSULE_V8, &missing).unwrap();
    assert!(decode_command_capsule_v2(missing.as_bytes()).is_err());

    let mut zero_revision = wire.clone();
    if let Some(target) = zero_revision.saga_compensation.as_mut() {
        target.capability_revision = 0;
    }
    let zero_revision = encode_message(CAPSULE_V8, &zero_revision).unwrap();
    assert!(decode_command_capsule_v2(zero_revision.as_bytes()).is_err());

    // A later target revision (an unknown field) is refused rather than
    // ignored: the registry admits only the canonical encoding.
    let mut unknown = decoded.payload().to_vec();
    unknown.extend_from_slice(&[0x42, 0x01, 0x00]);
    let schema = riffdb_proto::durable::readable_record_schema(CAPSULE_V8).unwrap();
    assert!(riffdb_proto::envelope::encode(schema, &unknown).is_err());
}

#[test]
fn saga_compensation_successor_wire_vectors_are_exact() {
    let capsule_bytes = encode_command_capsule_v2(&compensating(1)).unwrap();
    let (_, segment_bytes) =
        seal_and_encode_command_segment_v1(draft(vec![capsule(1), compensating(2)]).unwrap())
            .unwrap();
    let mut output =
        String::from("riffdb-saga-compensation-command-authority-v8-wire-vectors\nrecords\t2\n");
    for (name, bytes) in [(CAPSULE_V8, capsule_bytes), (SEGMENT_V7, segment_bytes)] {
        use std::fmt::Write as _;
        write!(output, "{name}\t").unwrap();
        for byte in bytes.as_bytes() {
            write!(output, "{byte:02x}").unwrap();
        }
        output.push('\n');
    }
    if let Some(path) = std::env::var_os("RIFFDB_SAGA_COMPENSATION_V8_VECTOR_OUTPUT") {
        std::fs::write(path, output).unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/proto/durable-saga-compensation-v8-wire-vectors.txt");
        assert_eq!(std::fs::read_to_string(path).unwrap(), output);
    }
}
