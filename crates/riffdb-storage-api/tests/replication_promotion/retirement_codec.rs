// req: PRT-001, REP-005, STO-012
//! ADR-0379 decisions 2 and 12: the family 87 retirement record, its frozen
//! vectors, and its binding to exactly one promotion control row.
use super::*;
use prost::Message;
use riffdb_proto::{
    durable::{READABLE_RECORD_SCHEMAS, readable_record_registry, readable_record_schema},
    envelope::{RecordRegistry, STORAGE_FORMAT_VERSION_V1, payload_crc32c},
    storage::v1 as wire,
};
use riffdb_storage_api::{
    AuthoritativeStateCatalogV3, ChangelogHistoryPointV3, ChangelogTransactionSequence,
    PrimaryFenceSourceEvidenceV1 as Evidence3, PromotionReceiptEvidenceV1 as Evidence,
    StoredPromotionRetirementAdministrationV1 as Retirement,
    proto_codec::{
        decode_promotion_retirement_administration_v1 as decode,
        encode_promotion_administration as encode_control,
        encode_promotion_retirement_administration_v1 as encode,
    },
};
const RECORD: &str = "riffdb.storage.v1.StoredPromotionRetirementAdministrationV1";

/// A catalog V3 promotion attempt at `CutoverPending`, the only kind a
/// running server retires (ADR-0379 decision 1).
fn pending_v3() -> Receipt {
    let lineage = Lineage::new_with_catalog(
        DatabaseId::from_unix_milliseconds_and_random(1234, [1; 10]).unwrap(),
        2,
        LeadershipEpochV1::new(7).unwrap(),
        AuthoritativeStateCatalogV3.digest(),
    )
    .unwrap();
    let target = ReplicationFollowerAuditTargetV1::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch(),
        ReplicationSourceHoldIdV1::new([2; 16]).unwrap(),
    )
    .unwrap();
    let fence_id =
        ReplicationFenceOperationId::from_unix_milliseconds_and_random(1234, [3; 10]).unwrap();
    let generation = Sequence::new(4).unwrap();
    let fence = Fence::new_catalog_bound(
        lineage,
        AdministrationSequence::new(6).unwrap(),
        Timestamp::new(1234, 0).unwrap(),
        fence_id,
        RequestId::from_unix_milliseconds_and_random(1234, [4; 10]).unwrap(),
        AuditPrincipalV1::new(
            ActorId::new("fence-operator").unwrap(),
            ActorKind::Human,
            CapabilityId::from_unix_milliseconds_and_random(1234, [5; 10]).unwrap(),
            NonZeroU64::new(1).unwrap(),
        ),
        None,
        target,
        generation,
        point(9, 11, 5),
    )
    .unwrap();
    let anchor = point(1, 0, 0);
    let evidence = Evidence3::new(
        fence,
        point(8, 3, 4),
        History::new(lineage, anchor, point(10, 11, 6), anchor).unwrap(),
    )
    .unwrap();
    let request = Request::new(
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [6; 10]).unwrap(),
        fence_id,
        target,
        generation,
    );
    let follower = Follower::attached(
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
        lineage,
        evidence.applied(),
        Some(anchor),
    )
    .unwrap();
    let mut attempt = Receipt::attempted(
        request,
        RequestId::from_unix_milliseconds_and_random(1234, [7; 10]).unwrap(),
        evidence.fence().principal().clone(),
        None,
        Timestamp::new(1234, 5).unwrap(),
    );
    attempt.advance(Step::Phase(Phase::Draining)).unwrap();
    attempt.advance(Step::Phase(Phase::Offline)).unwrap();
    attempt
        .record_selection(Selection::new(request, follower, evidence).unwrap())
        .unwrap();
    attempt.advance(Step::Phase(Phase::CutoverPending)).unwrap();
    attempt
}

fn control() -> Administration {
    Administration::new(
        pending_v3(),
        Timestamp::new(1235, 0).unwrap(),
        ServiceIngressKindV1::Grpc,
    )
    .unwrap()
}

/// The history point directly after the promotion anchor: its administration
/// head is the promotion's terminal service audit.
fn observed(control: &Administration) -> ChangelogHistoryPointV3 {
    ChangelogHistoryPointV3::new(
        ChangelogTransactionSequence::new(9).unwrap(),
        [0x5a; 32],
        control.covered_frontier(),
    )
}

fn retirement(evidence: Evidence) -> Retirement {
    let control = control();
    let stored = encode_control(&control).unwrap();
    Retirement::for_control(&control, stored.as_bytes(), observed(&control), evidence).unwrap()
}

fn raw(payload: Vec<u8>) -> Vec<u8> {
    wire::StoredEnvelope {
        storage_format_version: STORAGE_FORMAT_VERSION_V1,
        record_type: RECORD.to_owned(),
        schema_hash: readable_record_schema(RECORD)
            .unwrap()
            .schema_hash()
            .as_bytes()
            .to_vec(),
        payload_crc32c: payload_crc32c(&payload),
        payload,
    }
    .encode_to_vec()
}

fn wire_record() -> wire::StoredPromotionRetirementAdministrationV1 {
    let encoded = encode(&retirement(Evidence::Joined)).unwrap();
    let envelope = readable_record_registry()
        .decode(encoded.as_bytes())
        .unwrap();
    wire::StoredPromotionRetirementAdministrationV1::decode(envelope.payload()).unwrap()
}

// req: PRT-009
#[test]
fn promotion_retirement_vectors_are_frozen_and_refused_by_a_registry_without_the_role() {
    // A reader built before this role was registered has no entry for it and
    // must refuse the bytes rather than decode them as another record.
    let old_schemas = READABLE_RECORD_SCHEMAS
        .iter()
        .copied()
        .filter(|schema| schema.record_type() != RECORD)
        .collect::<Vec<_>>();
    let old = RecordRegistry::new(&old_schemas).unwrap();
    let schema = readable_record_schema(RECORD).unwrap();
    assert_eq!((schema.compact_tag(), schema.schema_revision()), (87, 1));
    assert_eq!(schema.max_envelope_bytes(), 512);
    let mut vectors = String::new();
    for (name, evidence) in [
        ("joined", Evidence::Joined),
        ("absent-accepted", Evidence::AbsentAccepted),
    ] {
        let original = retirement(evidence);
        let encoded = encode(&original).unwrap();
        assert!(encoded.as_bytes().len() <= 512);
        assert!(old.decode(encoded.as_bytes()).is_err());
        let decoded = decode(encoded.as_bytes()).unwrap();
        assert_eq!(decoded.value(), &original);
        assert_eq!(decoded.value().receipt_evidence(), evidence);
        assert_eq!(
            encode(decoded.value()).unwrap().as_bytes(),
            encoded.as_bytes()
        );
        vectors.push_str(name);
        vectors.push(' ');
        for byte in encoded.as_bytes() {
            use std::fmt::Write;
            write!(vectors, "{byte:02x}").unwrap();
        }
        vectors.push('\n');
        for offset in 0..encoded.as_bytes().len() {
            assert!(decode(&encoded.as_bytes()[..offset]).is_err());
            let mut changed = encoded.as_bytes().to_vec();
            changed[offset] ^= 0x80;
            assert!(decode(&changed).is_err());
        }
    }
    if let Some(path) = std::env::var_os("RIFFDB_PROMOTION_RETIREMENT_VECTOR_OUTPUT") {
        std::fs::write(path, vectors).unwrap();
    } else {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/replication/promotion-retirement-administration-v1.hex");
        assert_eq!(std::fs::read_to_string(path).unwrap(), vectors);
    }
}

#[test]
fn a_retirement_binds_exactly_its_control_row_and_its_position() {
    let control = control();
    let stored = encode_control(&control).unwrap();
    let retirement = retirement(Evidence::Joined);
    assert!(retirement.retires(&control, stored.as_bytes()));
    assert_eq!(
        retirement.administration_sequence(),
        control.succeeded_sequence().checked_next().unwrap()
    );
    assert_eq!(
        retirement.control_sequence(),
        control.administration_sequence()
    );
    assert_eq!(retirement.request_id(), control.attempt().request_id());
    assert_eq!(retirement.timestamp(), control.attempt().timestamp());
    assert_eq!(
        retirement.lineage(),
        control.attempt().selection().unwrap().published_lineage()
    );

    // Any other stored control bytes are another control row.
    let mut other = stored.as_bytes().to_vec();
    *other.last_mut().unwrap() ^= 1;
    assert!(!retirement.retires(&control, &other));

    // A retirement cannot precede or coincide with the promotion's terminal audit.
    for administration in [
        control.started_sequence(),
        control.administration_sequence(),
        control.succeeded_sequence(),
    ] {
        let early = ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(9).unwrap(),
            [0x5a; 32],
            DualFrontier::new(
                control.covered_frontier().application(),
                AdministrationSequence::new(administration.get() - 1),
            ),
        );
        assert!(
            Retirement::for_control(&control, stored.as_bytes(), early, Evidence::Joined).is_err()
        );
    }
}

#[test]
fn a_catalog_v2_promotion_is_retired_only_under_its_catalog_v3_lineage() {
    // ADR-0384 decision 12: the offline conversion retires an earlier-release
    // promotion at the tail after the cut, under the V3 lineage that differs
    // from the control row's only in the catalog digest.
    let control = Administration::new(
        pending(),
        Timestamp::new(1235, 0).unwrap(),
        ServiceIngressKindV1::Grpc,
    )
    .unwrap();
    let v2 = control.attempt().selection().unwrap().published_lineage();
    let stored = encode_control(&control).unwrap();
    let retirement = Retirement::for_control(
        &control,
        stored.as_bytes(),
        observed(&control),
        Evidence::AbsentAccepted,
    )
    .unwrap();
    assert_eq!(
        retirement.lineage().catalog_digest(),
        AuthoritativeStateCatalogV3.digest()
    );
    assert_eq!(retirement.lineage().database_id(), v2.database_id());
    assert_eq!(
        retirement.lineage().history_incarnation(),
        v2.history_incarnation()
    );
    assert_eq!(
        retirement.lineage().leadership_epoch(),
        v2.leadership_epoch()
    );
    assert!(retirement.retires(&control, stored.as_bytes()));

    // No retirement exists on catalog V2 (ADR-0379 decision 1).
    assert!(
        Retirement::from_canonical_parts(
            retirement.administration_sequence(),
            v2,
            retirement.observed(),
            retirement.control_sequence(),
            *retirement.control_record_sha256(),
            retirement.operation_id(),
            retirement.request_id(),
            retirement.timestamp(),
            retirement.receipt_evidence(),
        )
        .is_err()
    );
    let mut value = wire_record();
    value.catalog_digest = v2.catalog_digest().to_vec();
    assert!(decode(&raw(value.encode_to_vec())).is_err());

    // Another lineage never retires this control row.
    let native = self::retirement(Evidence::Joined);
    assert!(!native.retires(&control, stored.as_bytes()));
}

#[test]
fn checksum_correct_retirement_corruption_is_refused() {
    for case in 0..12 {
        let mut value = wire_record();
        match case {
            0 => value.administration_sequence = 0,
            1 => value.administration_sequence += 1,
            2 => value.database_id = vec![0; 15],
            3 => value.history_incarnation = 0,
            4 => value.leadership_epoch = 0,
            5 => value.catalog_digest = vec![0; 32],
            6 => value.observed = None,
            7 => value.control_administration_sequence = value.administration_sequence,
            8 => value.control_record_sha256 = vec![0; 31],
            9 => value.operation_id = vec![0; 16],
            10 => value.timestamp = None,
            _ => value.receipt_evidence = 0,
        }
        assert!(
            decode(&raw(value.encode_to_vec())).is_err(),
            "accepted corruption case {case}"
        );
    }
    assert!(decode(&raw(wire_record().encode_to_vec())).is_ok());
}
