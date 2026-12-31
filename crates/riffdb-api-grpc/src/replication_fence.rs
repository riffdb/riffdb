//! Checked wire observations. No constructor here authenticates a remote peer.
use riffdb_auth::{ChangelogHistoryPointV3 as Point, ChangelogTransactionSequence as Sequence};
use riffdb_proto::v1;
#[cfg(any(test, feature = "client"))]
use riffdb_service::PrimaryFenceSourceEvidenceV1 as EvidenceV1;
use riffdb_service::{
    PrimaryFenceRequestV1, PrimaryFenceSourceEvidenceV2 as Evidence, ReplicationFailure as Failure,
    ReplicationStreamErrorV3 as Error,
};
use riffdb_types::{
    DatabaseId, LeadershipEpochV1, ReplicationFenceOperationId, ReplicationFollowerAuditTargetV1,
    ReplicationSourceHoldIdV1, RequestId,
};

pub(crate) fn selection(
    id: &[u8],
    database: DatabaseId,
    incarnation: u64,
    epoch: u64,
    value: &v1::ReplicationFenceEvidenceRequest,
) -> Result<PrimaryFenceRequestV1, Failure> {
    let invalid = || Failure::Source(Error::InvalidPosition);
    Ok(PrimaryFenceRequestV1::new(
        RequestId::from_bytes(id.try_into().map_err(|_| invalid())?).map_err(|_| invalid())?,
        ReplicationFenceOperationId::from_bytes(
            value
                .operation_id
                .as_slice()
                .try_into()
                .map_err(|_| invalid())?,
        )
        .map_err(|_| invalid())?,
        ReplicationFollowerAuditTargetV1::new(
            database,
            incarnation,
            LeadershipEpochV1::new(epoch).ok_or_else(invalid)?,
            ReplicationSourceHoldIdV1::new(
                value.hold_id.as_slice().try_into().map_err(|_| invalid())?,
            )
            .ok_or_else(invalid)?,
        )
        .ok_or_else(invalid)?,
        Sequence::new(value.registration_generation).ok_or_else(invalid)?,
    ))
}
fn point(value: Point) -> v1::ReplicationPosition {
    let frontier = |value: Option<u64>| {
        Some(v1::FrontierPosition {
            position: Some(match value {
                Some(value) => v1::frontier_position::Position::AppliedThrough(value),
                None => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
            }),
        })
    };
    v1::ReplicationPosition {
        transaction_sequence: value.sequence().get(),
        history_hash: value.history_hash().to_vec(),
        application_frontier: frontier(value.frontier().application().map(|v| v.get())),
        administration_frontier: frontier(value.frontier().administration().map(|v| v.get())),
    }
}
pub(crate) fn encode(value: &Evidence) -> Result<v1::ReplicationFenceEvidence, Failure> {
    let inner = value.evidence();
    let history = inner.source_history();
    let result = v1::ReplicationFenceEvidence {
        fence_record: inner.encode_fence_record().map_err(|_| corrupt())?,
        applied: Some(point(inner.applied())),
        anchor: Some(point(history.anchor())),
        tail: Some(point(history.tail())),
        minimum_resume: Some(point(history.minimum_resume())),
        held_cutover_envelope: value
            .encode_held_cutover_envelope()
            .map_err(|_| corrupt())?,
    };
    validate(&result)?;
    Ok(result)
}
fn validate(value: &v1::ReplicationFenceEvidence) -> Result<(), Failure> {
    riffdb_proto::validate_public_message(&v1::StreamChangelogResponse {
        replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
        item: Some(v1::stream_changelog_response::Item::FenceEvidence(
            value.clone(),
        )),
        source_head: None,
        sender_lineage: None,
        designee_node_id: 0,
    })
    .map_err(|_| corrupt())
}
#[cfg(feature = "client")]
pub(crate) fn decode(value: v1::ReplicationFenceEvidence) -> Result<Evidence, Failure> {
    validate(&value)?;
    let inner = EvidenceV1::from_fence_record(
        &value.fence_record,
        decode_point(value.applied)?,
        decode_point(value.anchor)?,
        decode_point(value.tail)?,
        decode_point(value.minimum_resume)?,
    )
    .map_err(|_| corrupt())?;
    if value.held_cutover_envelope.is_empty() {
        return Evidence::new(inner, None).map_err(|_| corrupt());
    }
    Evidence::from_held_cutover_envelope(inner, &value.held_cutover_envelope).map_err(|_| corrupt())
}
#[cfg(feature = "client")]
fn decode_point(value: Option<v1::ReplicationPosition>) -> Result<Point, Failure> {
    let value = value.ok_or_else(corrupt)?;
    let frontier = |value: Option<v1::FrontierPosition>| match value.and_then(|v| v.position) {
        Some(v1::frontier_position::Position::BeforeFirst(_)) => Ok(None),
        Some(v1::frontier_position::Position::AppliedThrough(v)) if v > 0 => Ok(Some(v)),
        _ => Err(corrupt()),
    };
    Ok(Point::new(
        Sequence::new(value.transaction_sequence).ok_or_else(corrupt)?,
        value
            .history_hash
            .as_slice()
            .try_into()
            .map_err(|_| corrupt())?,
        riffdb_types::DualFrontier::new(
            frontier(value.application_frontier)?
                .map(|v| riffdb_types::CommitSequence::new(v).ok_or_else(corrupt))
                .transpose()?,
            frontier(value.administration_frontier)?
                .map(|v| riffdb_types::AdministrationSequence::new(v).ok_or_else(corrupt))
                .transpose()?,
        ),
    ))
}
fn corrupt() -> Failure {
    Failure::Source(Error::CorruptHistory)
}

#[cfg(all(test, feature = "client"))]
mod tests {
    use super::*;
    use riffdb_types::{AdministrationSequence, CommitSequence, DualFrontier};
    #[test]
    // req: REP-003, REP-005
    fn fence_wire_round_trip_preserves_existing_receipt_and_refuses_damage_or_contradiction() {
        fn bytes(hex: &str) -> Vec<u8> {
            hex.as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect()
        }
        let point = |seq: u64, app, admin| {
            Point::new(
                Sequence::new(seq).unwrap(),
                [seq.to_be_bytes()[7]; 32],
                DualFrontier::new(CommitSequence::new(app), AdministrationSequence::new(admin)),
            )
        };
        let anchor = point(1, 0, 0);
        // WP-978 (ADR-0399): the frozen revision-1 receipt names reserved
        // catalog V2 and is refused; the carried record is the registered
        // catalog V3 fence vector (family 77, revision 2).
        let frozen = bytes(
            include_str!("../../../fixtures/replication/primary-fence-v1.hex")
                .lines()
                .find_map(|line| line.strip_prefix("receipt "))
                .unwrap(),
        );
        assert!(
            EvidenceV1::from_fence_record(&frozen, point(8, 3, 2), anchor, point(10, 5, 3), anchor)
                .is_err()
        );
        let record = bytes(
            include_str!(
                "../../../fixtures/proto/durable-catalog-bound-fencing-v2-wire-vectors.txt"
            )
            .lines()
            .find_map(|line| line.strip_prefix("fence\t"))
            .unwrap()
            .split('\t')
            .nth(2)
            .unwrap(),
        );
        let evidence = Evidence::new(
            EvidenceV1::from_fence_record(
                &record,
                point(8, 3, 4),
                anchor,
                point(10, 11, 6),
                anchor,
            )
            .unwrap(),
            None,
        )
        .unwrap();
        let encoded = encode(&evidence).unwrap();
        assert_eq!(encoded.fence_record, record);
        assert_eq!(decode(encoded.clone()).unwrap(), evidence);
        assert_eq!(evidence.evidence().application_rpo(), 8);
        for length in 0..record.len() {
            let mut damaged = encoded.clone();
            damaged.fence_record.truncate(length);
            assert!(decode(damaged).is_err());
        }
        for change in 0..5 {
            let mut damaged = encoded.clone();
            match change {
                0 => *damaged.fence_record.last_mut().unwrap() ^= 1,
                1 => damaged.fence_record.push(0),
                2 => damaged.applied = Some(super::point(point(8, 12, 4))),
                3 => damaged.tail = Some(super::point(point(10, 12, 6))),
                _ => damaged.minimum_resume = Some(super::point(point(9, 11, 5))),
            }
            assert!(decode(damaged).is_err());
        }
    }
}
