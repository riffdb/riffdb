// req: CPC-028, REP-005
//! ADR-0405 decisions 1, 2 and 10: designation evidence, its selection and
//! its revision-2 record.
use super::*;
use crate::control_store::{ControlClusterIdV1, ControlNodeIdV1, MAX_CONTROL_MEMBERS_V1};
use crate::{
    DesignationFenceEvidenceV1 as Designation, ReplicationPromotionEvidenceV1 as Evidence,
};
use wire::stored_promotion_administration_v2::FenceEvidence;

fn parts(
    evidence: &Designation,
) -> (
    ControlClusterIdV1,
    ControlNodeIdV1,
    LeadershipEpochV1,
    ReplicationSourceHoldIdV1,
    std::collections::BTreeMap<ControlNodeIdV1, crate::control_store::ControlReportDigestInputV1>,
    crate::ChangelogHistoryStateV3,
) {
    (
        evidence.cluster_id(),
        evidence.designee(),
        evidence.epoch(),
        evidence.hold_id(),
        evidence.reports().clone(),
        evidence.source_history(),
    )
}

fn node(id: u64) -> ControlNodeIdV1 {
    ControlNodeIdV1::new(id).unwrap()
}

#[test]
fn designation_evidence_refuses_a_wrong_anchor_epoch_designee_report_or_outranking_report() {
    let (_, evidence) = designation_evidence(false, 9);
    let (cluster, designee, epoch, hold, reports, history) = parts(&evidence);
    let rebuild = |designee, epoch, reports, history| {
        Designation::new(cluster, designee, epoch, hold, reports, history)
    };
    assert!(rebuild(designee, epoch, reports.clone(), history).is_ok());
    // E must be above the lineage epoch (7).
    for at in [7, 6] {
        let epoch = LeadershipEpochV1::new(at).unwrap();
        assert!(rebuild(designee, epoch, reports.clone(), history).is_err());
    }
    // The designee's report must exist and equal the anchor.
    assert!(rebuild(node(3), epoch, reports.clone(), history).is_err());
    let mut moved = reports.clone();
    moved.get_mut(&designee).unwrap().history_hash = [0xee; 32];
    assert!(rebuild(designee, epoch, moved, history).is_err());
    let mut moved = reports.clone();
    moved.get_mut(&designee).unwrap().history_incarnation += 1;
    assert!(rebuild(designee, epoch, moved, history).is_err());
    // A tail other than the reported anchor.
    let other = crate::ChangelogHistoryStateV3::new_unstepped_for_test(
        history.lineage(),
        history.anchor(),
        point(9, 11, 5),
        history.minimum_resume(),
    )
    .unwrap();
    assert!(rebuild(designee, epoch, reports.clone(), other).is_err());
    // No report may rank above the anchor by (epoch, sequence).
    let mut ahead = reports.clone();
    ahead.get_mut(&node(1)).unwrap().transaction_sequence = 11;
    assert!(rebuild(designee, epoch, ahead, history).is_err());
    let mut ahead = reports.clone();
    ahead.get_mut(&node(1)).unwrap().leadership_epoch = 8;
    assert!(rebuild(designee, epoch, ahead, history).is_err());
    // Bounded: none, or more than the membership maximum, is refused.
    assert!(rebuild(designee, epoch, Default::default(), history).is_err());
    let mut many = reports.clone();
    let behind = *many.get(&node(1)).unwrap();
    for id in 3..=(MAX_CONTROL_MEMBERS_V1 as u64 + 1) {
        many.insert(node(id), behind);
    }
    assert!(rebuild(designee, epoch, many, history).is_err());
    // Catalog V3 only.
    let v2 = crate::ChangelogLineageV3::new_with_catalog(
        history.lineage().database_id(),
        history.lineage().history_incarnation(),
        history.lineage().leadership_epoch(),
        crate::AuthoritativeStateCatalogV2.digest(),
    )
    .unwrap();
    let v2 = crate::ChangelogHistoryStateV3::new_unstepped_for_test(
        v2,
        history.anchor(),
        history.tail(),
        history.minimum_resume(),
    )
    .unwrap();
    assert!(rebuild(designee, epoch, reports, v2).is_err());
}

#[test]
fn a_designation_selection_publishes_exactly_e_with_a_new_incarnation_and_rpo_zero() {
    let (follower, evidence) = designation_evidence(false, 9);
    let operation =
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [6; 10]).unwrap();
    let request = Request::for_designation(operation, &evidence).unwrap();
    let selection = Selection::new_designated(request, follower, evidence.clone()).unwrap();
    let published = selection.published_lineage();
    assert_eq!(published.leadership_epoch().get(), 9, "exactly E, never +1");
    assert_eq!(published.history_incarnation(), 3);
    assert_eq!(selection.application_rpo(), 0);
    assert!(selection.is_designated());
    assert_eq!(selection.applied(), evidence.applied());
    let designated = Evidence::Designation(Box::new(evidence.clone()));
    // Lossless mode, a fence operation id other than its own, another
    // target, generation, epoch or RPO are all refused.
    let fence =
        ReplicationFenceOperationId::from_unix_milliseconds_and_random(1234, [3; 10]).unwrap();
    let lossless = Request::new_with_mode(
        operation,
        request.fence_operation_id(),
        request.target(),
        request.generation(),
        true,
    );
    let foreign_fence = Request::new(operation, fence, request.target(), request.generation());
    let other_generation = Request::new(
        operation,
        request.fence_operation_id(),
        request.target(),
        ChangelogTransactionSequence::new(9).unwrap(),
    );
    let other_target = Request::new(
        operation,
        request.fence_operation_id(),
        ReplicationFollowerAuditTargetV1::new(
            published.database_id(),
            2,
            LeadershipEpochV1::new(7).unwrap(),
            ReplicationSourceHoldIdV1::new([9; 16]).unwrap(),
        )
        .unwrap(),
        request.generation(),
    );
    for wrong in [lossless, foreign_fence, other_generation, other_target] {
        assert!(Selection::from_canonical_parts(wrong, designated.clone(), published, 0).is_err());
    }
    assert!(Selection::from_canonical_parts(request, designated.clone(), published, 1).is_err());
    let at_next = crate::ChangelogLineageV3::new_with_catalog(
        published.database_id(),
        3,
        LeadershipEpochV1::new(8).unwrap(),
        published.catalog_digest(),
    )
    .unwrap();
    assert!(Selection::from_canonical_parts(request, designated.clone(), at_next, 0).is_err());
    assert!(Selection::from_canonical_parts(request, designated, published, 0).is_ok());
    // A follower drained anywhere but the anchor is refused.
    let (_, _, fenced) = evidence_for(2, 7, false, false);
    let (moved, _) = {
        let source = fenced.source_history().lineage();
        (
            crate::ReplicationFollowerStateV3::attached(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
                source,
                point(9, 11, 5),
                Some(point(1, 0, 0)),
            )
            .unwrap(),
            (),
        )
    };
    assert!(Selection::new_designated(request, moved, evidence).is_err());
}

#[test]
fn a_designation_record_round_trips_and_keeps_the_fence_record_byte_identical() {
    for wide in [false, true] {
        let value = designated(wide);
        let encoded = encode_promotion_administration_v2(&value).unwrap();
        assert!(
            encoded.as_bytes().len() <= 8192,
            "the widest record fits 8 KiB"
        );
        let decoded = decode_promotion_administration_v2(encoded.as_bytes()).unwrap();
        assert_eq!(decoded.value(), &value);
        let selection = decoded.value().attempt().selection().unwrap();
        let reports = selection.evidence().designation().unwrap().reports().len();
        assert_eq!(reports, if wide { MAX_CONTROL_MEMBERS_V1 } else { 2 });
        assert!(decoded.value().inheritance_sequence().is_some());
    }
    // The fence variant encodes field 8 exactly as before the oneof.
    let fenced = wire_promotion();
    assert!(matches!(
        fenced.fence_evidence,
        Some(FenceEvidence::Fence(_))
    ));
}

#[test]
fn a_designation_record_refuses_both_neither_field_17_and_a_wrong_ingress() {
    let encoded = encode_promotion_administration_v2(&designated(false)).unwrap();
    let outer = readable_record_registry()
        .decode(encoded.as_bytes())
        .unwrap();
    let value = wire::StoredPromotionAdministrationV2::decode(outer.payload()).unwrap();
    let decode = |value: &wire::StoredPromotionAdministrationV2| {
        decode_promotion_administration_v2(&raw(PROMOTION_V2, value.encode_to_vec()))
    };
    assert!(decode(&value).is_ok());
    let mut neither = value.clone();
    neither.fence_evidence = None;
    assert!(decode(&neither).is_err());
    // Both: a payload carrying field 8 and field 18 decodes the last one
    // under proto3 oneof rules; it must still be refused unless it is
    // exactly the designation record re-encoded.
    let mut both = value.encode_to_vec();
    let fence = match wire_promotion().fence_evidence {
        Some(FenceEvidence::Fence(fence)) => fence,
        _ => unreachable!(),
    };
    let mut field8 = Vec::new();
    prost::encoding::message::encode(8, &fence, &mut field8);
    both.splice(0..0, field8);
    assert!(
        decode_promotion_administration_v2(&raw(PROMOTION_V2, both)).is_err(),
        "both fence proofs are refused"
    );
    let mut with_fact = value.clone();
    with_fact.incarnation_fact = Some(
        wire::stored_source_inheritance_administration_v1::OriginReference {
            administration_sequence: 1,
            canonical_envelope_digest: vec![0x5a; 32],
        },
    );
    assert!(decode(&with_fact).is_err(), "field 17 is refused beside 18");
    let mut reordered = value.clone();
    if let Some(FenceEvidence::DesignationFence(fence)) = reordered.fence_evidence.as_mut() {
        fence.reports.reverse();
    }
    assert!(decode(&reordered).is_err(), "reports are in node id order");
    // ADR-0387 Amendment 3 item 6: an operator's `cluster promote` records
    // its designation's promotion with the request's own gRPC ingress.
    let mut ingress = value.clone();
    ingress.ingress = i32::from(ServiceIngressKindV1::Grpc.tag());
    assert!(
        decode(&ingress).is_ok(),
        "an operator's cluster promote arrives by gRPC"
    );
    ingress.ingress = i32::from(ServiceIngressKindV1::InProcessTestComparison.tag());
    assert!(
        decode(&ingress).is_err(),
        "a designation arrives by the control plane or an operator's gRPC request"
    );
    let mut fence_ingress = wire_promotion();
    fence_ingress.ingress = i32::from(ServiceIngressKindV1::ControlPlane.tag());
    assert!(decode(&fence_ingress).is_err());
    // Revision 1 has no designation variant.
    assert!(crate::proto_codec::encode_promotion_administration_v1(&designated(false)).is_err());
}

/// ADR-0387 Amendment 2 item 3: the `Continue` a switchover hands a follower
/// is a lossless designation selection, publishing the source incarnation at
/// exactly E with RPO 0; it refuses the successor incarnation, and a minting
/// designation refuses the source incarnation.
// req: CPC-013, REP-011
#[test]
fn a_switchover_designation_selection_keeps_the_incarnation() {
    let (follower, evidence) = designation_evidence(false, 9);
    let operation =
        ReplicationPromotionOperationId::from_unix_milliseconds_and_random(1234, [7; 10]).unwrap();
    let request = Request::for_designation_with_mode(operation, &evidence, true).unwrap();
    assert!(request.lossless_switchover() && request.is_designation());
    let selection = Selection::new_designated(request, follower, evidence.clone()).unwrap();
    let published = selection.published_lineage();
    let source = evidence.source_history().lineage();
    assert_eq!(published.leadership_epoch().get(), 9);
    assert_eq!(
        published.history_incarnation(),
        source.history_incarnation()
    );
    assert!(selection.is_lossless_switchover() && selection.is_designated());
    let designated = Evidence::Designation(Box::new(evidence.clone()));
    assert!(Selection::from_canonical_parts(request, designated.clone(), published, 0).is_ok());
    let minted = Request::for_designation(operation, &evidence).unwrap();
    assert!(Selection::from_canonical_parts(minted, designated, published, 0).is_err());
}

/// ADR-0405 Amendment 1 item 4: a switchover's `Continue` record carries
/// field 17 beside field 18 and round trips; without field 17 it is refused,
/// as a minting designation record with it is.
// req: CPC-013, REP-011
#[test]
fn a_switchover_designation_record_carries_field_17_beside_18() {
    for wide in [false, true] {
        let value = designated_switchover(wide);
        assert!(value.inheritance_sequence().is_none());
        assert!(value.incarnation_fact().is_some());
        let encoded = encode_promotion_administration_v2(&value).unwrap();
        let decoded = decode_promotion_administration_v2(encoded.as_bytes()).unwrap();
        assert_eq!(decoded.value(), &value);
    }
    let encoded = encode_promotion_administration_v2(&designated_switchover(false)).unwrap();
    let outer = readable_record_registry()
        .decode(encoded.as_bytes())
        .unwrap();
    let mut value = wire::StoredPromotionAdministrationV2::decode(outer.payload()).unwrap();
    value.incarnation_fact = None;
    assert!(
        decode_promotion_administration_v2(&raw(PROMOTION_V2, value.encode_to_vec())).is_err(),
        "a kept incarnation needs field 17"
    );
}
