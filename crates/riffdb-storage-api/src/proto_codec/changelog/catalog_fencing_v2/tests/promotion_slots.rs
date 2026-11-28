use super::*;
use riffdb_types::{ServiceAuditLinkV1, ServiceAuditPhaseV1};

// req: REP-007, REC-005, STO-012
#[test]
fn catalog_bound_promotion_reserves_inheritance_before_service_start() {
    let value = promotion(false);
    let selection = value.attempt().selection().unwrap();
    assert_eq!(
        selection.published_lineage().catalog_digest(),
        AuthoritativeStateCatalogV3.digest()
    );
    assert_eq!(
        selection
            .applied()
            .frontier()
            .administration()
            .unwrap()
            .get(),
        4
    );
    // Administration5 belongs to the separately persisted inheritance fact.
    assert_eq!(
        value.started_sequence().get(),
        6,
        "explicit V3 inheritance administration must precede Started"
    );
    assert_eq!(value.administration_sequence().get(), 7);
    assert_eq!(value.succeeded_sequence().get(), 8);
    assert_eq!(
        value.covered_frontier().application(),
        selection.applied().frontier().application()
    );
    assert_eq!(value.covered_frontier().administration().unwrap().get(), 8);
    assert_eq!(
        value.next_administration(),
        crate::AdministrationSequenceAllocator::next(AdministrationSequence::new(9).unwrap())
    );
    let [started, succeeded] = value.service_audits().unwrap();
    assert_eq!(started.administration_sequence().get(), 6);
    assert_eq!(started.phase(), ServiceAuditPhaseV1::Started);
    assert_eq!(started.link(), ServiceAuditLinkV1::None);
    assert_eq!(succeeded.administration_sequence().get(), 8);
    assert_eq!(succeeded.phase(), ServiceAuditPhaseV1::Succeeded);
    assert_eq!(
        succeeded.link(),
        ServiceAuditLinkV1::ControlPlane {
            administration_sequence: AdministrationSequence::new(7).unwrap()
        }
    );
    let reconstructed = Promotion::from_canonical_parts(
        AdministrationSequence::new(7).unwrap(),
        value.attempt().clone(),
        value.timestamp(),
        value.ingress(),
    )
    .unwrap();
    assert_eq!(reconstructed, value);
}

// req: REP-007, REC-005, STO-012
#[test]
fn catalog_bound_promotion_preflights_four_counters_and_exact_exhaustion() {
    let value = promotion(true);
    assert_eq!(value.inheritance_sequence().unwrap().get(), u64::MAX - 3);
    assert_eq!(value.started_sequence().get(), u64::MAX - 2);
    assert_eq!(value.administration_sequence().get(), u64::MAX - 1);
    assert_eq!(value.succeeded_sequence().get(), u64::MAX);
    assert_eq!(
        value.next_administration(),
        crate::AdministrationSequenceAllocator::Exhausted
    );
    let (request, _, source) = evidence(u64::MAX - 1, u64::MAX - 1, true);
    let original_applied = source.applied();
    // This independently valid frozen selection has only three counters left.
    let applied = crate::ChangelogHistoryPointV3::new(
        original_applied.sequence(),
        original_applied.history_hash(),
        riffdb_types::DualFrontier::new(
            original_applied.frontier().application(),
            AdministrationSequence::new(u64::MAX - 3),
        ),
    );
    let source =
        PrimaryFenceSourceEvidenceV1::new(source.fence().clone(), applied, source.source_history())
            .unwrap();
    let follower = crate::ReplicationFollowerStateV3::attached(
        riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap(),
        source.source_history().lineage(),
        applied,
        None,
    )
    .unwrap();
    let selection = Selection::new_at_next_epoch(request, follower, source).unwrap();
    let original = value.attempt();
    let mut attempt = Receipt::attempted(
        request,
        original.request_id(),
        original.principal().clone(),
        original.approval_id().cloned(),
        original.timestamp(),
    );
    attempt.advance(Step::Phase(Phase::Draining)).unwrap();
    attempt.advance(Step::Phase(Phase::Offline)).unwrap();
    attempt.record_selection(selection).unwrap();
    attempt.advance(Step::Phase(Phase::CutoverPending)).unwrap();
    assert_eq!(
        Promotion::new(attempt.clone(), value.timestamp(), value.ingress()).unwrap_err(),
        crate::StorageValueError::SizeOverflow,
    );
    assert_eq!(
        Promotion::new_catalog_bound(attempt, value.timestamp(), value.ingress(), None)
            .unwrap_err(),
        crate::StorageValueError::SizeOverflow,
    );
}

// req: REP-007, REC-005, STO-012
#[test]
fn catalog_bound_promotion_reconstruction_refuses_old_three_slot_assignment() {
    let value = promotion(false);
    assert_eq!(value.inheritance_sequence().unwrap().get(), 5);
    let forged_control = AdministrationSequence::new(6).unwrap();
    for reconstructed in [
        Promotion::from_canonical_parts(
            forged_control,
            value.attempt().clone(),
            value.timestamp(),
            value.ingress(),
        ),
        Promotion::from_catalog_bound_canonical_parts(
            forged_control,
            value.attempt().clone(),
            value.timestamp(),
            value.ingress(),
            None,
        ),
    ] {
        assert_eq!(
            reconstructed.unwrap_err(),
            crate::StorageValueError::IdentityMismatch
        );
    }
    let mut wire = wire_promotion();
    wire.administration_sequence = forged_control.get();
    assert!(decode_promotion_administration_v2(&raw(PROMOTION_V2, wire.encode_to_vec())).is_err());
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, wire.encode_to_vec())).is_err());
}

// req: CVT-015, REP-011
/// ADR-0395 decision 2: a catalog V3 lossless switchover allocates start,
/// control and success at the three administration sequences after the
/// applied head, writes no inheritance item and carries field 17.
#[test]
fn catalog_v3_switchover_allocates_three_items_and_references_its_minting_fact() {
    let value = switchover(false);
    let selection = value.attempt().selection().unwrap();
    assert!(selection.is_lossless_switchover());
    assert_eq!(
        selection.published_lineage().history_incarnation(),
        selection
            .evidence()
            .source_history()
            .lineage()
            .history_incarnation()
    );
    let applied = selection
        .applied()
        .frontier()
        .administration()
        .unwrap()
        .get();
    assert_eq!(value.inheritance_sequence(), None);
    assert_eq!(value.incarnation_fact(), Some(incarnation_fact(false)));
    assert_eq!(value.started_sequence().get(), applied + 1);
    assert_eq!(value.administration_sequence().get(), applied + 2);
    assert_eq!(value.succeeded_sequence().get(), applied + 3);
    assert_eq!(
        value.covered_frontier().administration().unwrap().get(),
        applied + 3
    );
    let [_, succeeded] = value.service_audits().unwrap();
    assert_eq!(
        succeeded.link(),
        ServiceAuditLinkV1::ControlPlane {
            administration_sequence: value.administration_sequence()
        }
    );
    let encoded = encode_promotion_administration_v2(&value).unwrap();
    assert_eq!(
        decode_promotion_administration(encoded.as_bytes())
            .unwrap()
            .value(),
        &value
    );
    // The failover fixture keeps its four items and has no field 17.
    let failover = promotion(false);
    assert!(failover.inheritance_sequence().is_some());
    assert_eq!(failover.incarnation_fact(), None);
    assert_eq!(wire_promotion().incarnation_fact, None);
}

// req: CVT-015
/// ADR-0395 decision 3: the presence of field 17 is a pure function of the
/// checked selection; no caller supplies or drops it, and a record whose
/// stored control sequence implies the other count refuses as corrupt.
#[test]
fn catalog_v3_field_17_presence_follows_the_lineage_and_the_count_is_rechecked() {
    let switching = pending(false, true);
    let failing = pending(false, false);
    let at = riffdb_types::Timestamp::new(1235, 0).unwrap();
    let grpc = ServiceIngressKindV1::Grpc;
    assert_eq!(
        Promotion::new_catalog_bound(switching.clone(), at, grpc, None).unwrap_err(),
        crate::StorageValueError::InvalidShape
    );
    assert_eq!(
        Promotion::new(switching, at, grpc).unwrap_err(),
        crate::StorageValueError::InvalidShape,
        "only the native owner derives a switchover's reference"
    );
    assert_eq!(
        Promotion::new_catalog_bound(failing, at, grpc, Some(incarnation_fact(false))).unwrap_err(),
        crate::StorageValueError::InvalidShape
    );
    // The decoder refuses an absent field 17 on the same incarnation and a
    // present one on the next.
    let switch_wire = || {
        let encoded = encode_promotion_administration_v2(&switchover(false)).unwrap();
        let outer = readable_record_registry()
            .decode(encoded.as_bytes())
            .unwrap();
        wire::StoredPromotionAdministrationV2::decode(outer.payload()).unwrap()
    };
    let mut absent = switch_wire();
    absent.incarnation_fact = None;
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, absent.encode_to_vec())).is_err());
    let mut present = wire_promotion();
    present.incarnation_fact = switch_wire().incarnation_fact;
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, present.encode_to_vec())).is_err());
    let mut short = switch_wire();
    short
        .incarnation_fact
        .as_mut()
        .unwrap()
        .canonical_envelope_digest
        .pop();
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, short.encode_to_vec())).is_err());
    let mut zero = switch_wire();
    zero.incarnation_fact
        .as_mut()
        .unwrap()
        .administration_sequence = 0;
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, zero.encode_to_vec())).is_err());
    // A stored control sequence implying four items on a switchover, or
    // three on a failover, refuses.
    let mut four = switch_wire();
    four.administration_sequence += 1;
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, four.encode_to_vec())).is_err());
    let value = switchover(false);
    assert_eq!(
        Promotion::from_catalog_bound_canonical_parts(
            value.administration_sequence().checked_next().unwrap(),
            value.attempt().clone(),
            value.timestamp(),
            value.ingress(),
            value.incarnation_fact(),
        )
        .unwrap_err(),
        crate::StorageValueError::IdentityMismatch
    );
    let mut three = wire_promotion();
    three.administration_sequence -= 1;
    assert!(decode_promotion_administration(&raw(PROMOTION_V2, three.encode_to_vec())).is_err());
}

// req: CVT-015
/// ADR-0395's widest switchover fits the unchanged 8 KiB payload cap and
/// reaches exact exhaustion with its three items.
#[test]
fn catalog_v3_widest_switchover_fits_the_payload_cap_and_exhausts_exactly() {
    let value = switchover(true);
    assert_eq!(value.started_sequence().get(), u64::MAX - 2);
    assert_eq!(value.succeeded_sequence().get(), u64::MAX);
    assert_eq!(
        value.next_administration(),
        crate::AdministrationSequenceAllocator::Exhausted
    );
    let encoded = encode_promotion_administration_v2(&value).unwrap();
    let outer = readable_record_registry()
        .decode(encoded.as_bytes())
        .unwrap();
    assert!(outer.payload().len() <= 8192);
    assert_eq!(
        decode_promotion_administration(encoded.as_bytes())
            .unwrap()
            .value(),
        &value
    );
}
