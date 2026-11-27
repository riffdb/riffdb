// req: CPC-027
//! ADR-0403 decisions 2 and 11: the family 88 epoch-step record and its
//! frozen vectors, and the catalog V3 frame carrying attribution 37.
use riffdb_proto::durable::{READABLE_RECORD_SCHEMAS, readable_record_schema};
use riffdb_proto::envelope::RecordRegistry;
use riffdb_storage_api::{
    AuthoritativeStateCatalogV2, AuthoritativeStateCatalogV3, ChangelogAttributionV3,
    ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogLineageV3, ChangelogTransactionSequence,
    StoredEpochStepAdministrationV1 as Step,
    control_store::{ControlClusterIdV1, ControlDesignationAnchorV1},
    epoch_step_designation_digest_v1,
    proto_codec::{
        decode_epoch_step_administration_v1 as decode,
        encode_epoch_step_administration_v1 as encode,
    },
};
use riffdb_types::{
    AdministrationSequence, CommitSequence, DatabaseId, DualFrontier, LeadershipEpochV1,
};

const RECORD: &str = "riffdb.storage.v1.StoredEpochStepAdministrationV1";

fn epoch(value: u64) -> LeadershipEpochV1 {
    LeadershipEpochV1::new(value).unwrap()
}

fn lineage() -> ChangelogLineageV3 {
    ChangelogLineageV3::new_with_catalog(
        DatabaseId::from_unix_milliseconds_and_random(1234, [1; 10]).unwrap(),
        2,
        epoch(3),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap()
}

fn anchor() -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(9).unwrap(),
        [0x5a; 32],
        DualFrontier::new(CommitSequence::new(4), AdministrationSequence::new(6)),
    )
}

fn step() -> Step {
    let anchor = anchor();
    let digest = epoch_step_designation_digest_v1(
        ControlClusterIdV1::new([0x42; 16]).unwrap(),
        epoch(8),
        &ControlDesignationAnchorV1 {
            leadership_epoch: 3,
            transaction_sequence: anchor.sequence().get(),
            history_incarnation: 2,
            history_hash: anchor.history_hash(),
        },
        &[0x24; 32],
    );
    Step::at_anchor(lineage(), anchor, epoch(8), digest).unwrap()
}

#[test]
fn epoch_step_vectors_are_frozen_and_refused_by_a_registry_without_the_role() {
    let old_schemas = READABLE_RECORD_SCHEMAS
        .iter()
        .copied()
        .filter(|schema| schema.record_type() != RECORD)
        .collect::<Vec<_>>();
    let old = RecordRegistry::new(&old_schemas).unwrap();
    let schema = readable_record_schema(RECORD).unwrap();
    assert_eq!((schema.compact_tag(), schema.schema_revision()), (88, 1));
    assert_eq!(schema.max_envelope_bytes(), 512);
    let original = step();
    let encoded = encode(&original).unwrap();
    assert!(encoded.as_bytes().len() <= 512);
    assert!(old.decode(encoded.as_bytes()).is_err());
    let decoded = decode(encoded.as_bytes()).unwrap();
    assert_eq!(decoded.value(), &original);
    assert_eq!(decoded.value().administration_sequence().get(), 7);
    assert_eq!(
        encode(decoded.value()).unwrap().as_bytes(),
        encoded.as_bytes()
    );
    for offset in 0..encoded.as_bytes().len() {
        assert!(decode(&encoded.as_bytes()[..offset]).is_err());
        let mut changed = encoded.as_bytes().to_vec();
        changed[offset] ^= 0x80;
        assert!(decode(&changed).is_err());
    }
    let mut vectors = String::from("step ");
    for byte in encoded.as_bytes() {
        use std::fmt::Write;
        write!(vectors, "{byte:02x}").unwrap();
    }
    vectors.push('\n');
    if let Some(path) = std::env::var_os("RIFFDB_EPOCH_STEP_VECTOR_OUTPUT") {
        std::fs::write(path, vectors).unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/replication/epoch-step-administration-v1.hex");
        assert_eq!(std::fs::read_to_string(path).unwrap(), vectors);
    }
}

#[test]
fn a_step_never_moves_down_never_stays_and_never_leaves_catalog_v3() {
    let base = lineage();
    for to in [1, 3] {
        assert!(Step::at_anchor(base, anchor(), epoch(to), [0; 32]).is_err());
    }
    let v2 = ChangelogLineageV3::new_with_catalog(
        base.database_id(),
        base.history_incarnation(),
        base.leadership_epoch(),
        AuthoritativeStateCatalogV2.digest(),
    )
    .unwrap();
    assert!(Step::at_anchor(v2, anchor(), epoch(8), [0; 32]).is_err());
    // Any epoch above the source's is accepted: a designation's epoch is the
    // base plus its term, never the source's epoch plus one (decision 8).
    let far = Step::at_anchor(base, anchor(), epoch(1_000), [0; 32]).unwrap();
    assert_eq!(
        far.successor_lineage(base).unwrap().leadership_epoch(),
        epoch(1_000)
    );
    // An administration sequence other than the anchor's successor is refused.
    assert!(
        Step::from_canonical_parts(
            AdministrationSequence::new(8).unwrap(),
            base.database_id(),
            2,
            epoch(3),
            epoch(8),
            anchor(),
            [0; 32],
        )
        .is_err()
    );
}

/// The frozen catalog V3 frame of one epoch step: its header names the
/// stepped-to epoch, above the epoch its receipts were written under
/// (decision 6), under the 37-counter catalog V3 header.
#[test]
fn catalog_v3_frame_carries_attribution_37_under_the_widened_header() {
    let bytes = hex(include_str!(
        "../../../fixtures/replication/changelog-frame-v3-catalog-v3-epoch-step.hex"
    ));
    let frame = ChangelogFrameV3::decode(&bytes).unwrap();
    assert_eq!(frame.encode().unwrap(), bytes);
    assert_eq!(frame.binding().leadership_epoch(), 2);
    // The receiver gates on the header epoch before the full decode.
    assert_eq!(ChangelogFrameV3::peek_leadership_epoch(&bytes), Some(2));
    assert_eq!(ChangelogFrameV3::peek_leadership_epoch(&bytes[..41]), None);
    assert_eq!(ChangelogFrameV3::peek_leadership_epoch(&bytes[1..]), None);
    let [receipt] = frame.receipts() else {
        panic!("one epoch-step receipt");
    };
    assert_eq!(receipt.attribution(), ChangelogAttributionV3::EpochStep);
    assert_eq!(ChangelogAttributionV3::EpochStep as u16, 37);
}

fn hex(source: &str) -> Vec<u8> {
    let source = source.trim();
    (0..source.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&source[at..at + 2], 16).unwrap())
        .collect()
}
