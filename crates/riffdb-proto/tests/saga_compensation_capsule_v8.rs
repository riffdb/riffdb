#![forbid(unsafe_code)]
//! Immutable successor identities for the compensation audit discriminator
//! (`ADR-0381` decision 10).
// req: WF-015

use riffdb_proto::durable::{readable_record_schema, writable_record_schema};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn compensation_successors_have_distinct_compact_identities_and_freeze_their_predecessors() {
    for (new, old, tag, frozen_prior_hash, frozen_hash) in [
        (
            "StoredCommandCapsuleV8",
            "StoredCommandCapsuleV7",
            54,
            "60e4309b8e6fb1d82d3a561c68e84ae2ccaac9dd32071aa55b7553b2b9f649e4",
            "d92b574f523ef06b55c7f304dda404e8dc7a715042905c0c71cb2d637b6a7400",
        ),
        (
            "StoredCommandSegmentV7",
            "StoredCommandSegmentV6",
            55,
            "88bdb1e78b982d5a422d464d0a1c650f59c637f349388dae61a8bfc6b487ded7",
            "8c866a0c4b9358957d1837f29b3a0bc1c0ae0fa50bc3146072db2e8bc0988703",
        ),
    ] {
        let new = format!("riffdb.storage.v1.{new}");
        let old = format!("riffdb.storage.v1.{old}");
        let successor = readable_record_schema(&new).expect("successor is readable");
        let prior = readable_record_schema(&old).expect("earlier bytes remain readable");
        assert_eq!(successor.compact_tag(), tag);
        assert_eq!(successor.schema_revision(), 7);
        assert_eq!(prior.compact_tag(), tag);
        assert_eq!(prior.schema_revision(), 6);
        assert_eq!(hex(prior.schema_hash().as_bytes()), frozen_prior_hash);
        assert_eq!(hex(successor.schema_hash().as_bytes()), frozen_hash);
        assert!(writable_record_schema(&new).is_some());
        // The predecessor stays writable: every capsule without the
        // discriminator keeps its least-sufficient earlier identity.
        assert!(writable_record_schema(&old).is_some());
    }
}

#[test]
fn the_saga_audit_record_is_registered_at_its_own_compact_identity() {
    let record = readable_record_schema("riffdb.storage.v1.ServiceAuditRecordV5")
        .expect("saga audit record is readable");
    assert_eq!((record.compact_tag(), record.schema_revision()), (22, 5));
    assert_eq!(
        hex(record.schema_hash().as_bytes()),
        "5d790ccec01b03916067d95b3ae64add4b0b762fea881b2ffd402bccfdf5bf94"
    );
}
