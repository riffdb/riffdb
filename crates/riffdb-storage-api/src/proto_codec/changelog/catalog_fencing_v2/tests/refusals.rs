// req: REP-005, STO-012, REC-001
use super::*;
use crate::AuthoritativeStateCatalogV2;

#[test]
fn catalog_bound_constructors_refuse_foreign_catalog_and_target() {
    let (_, _, source) = evidence(2, 7, false);
    let fence = source.fence();
    for catalog in [
        AuthoritativeStateCatalogV2.digest(),
        crate::AuthoritativeStateCatalogV1.digest(),
    ] {
        let old = ChangelogLineageV3::new_with_catalog(
            fence.target().database_id(),
            2,
            LeadershipEpochV1::new(7).unwrap(),
            catalog,
        )
        .unwrap();
        assert!(Admission::active_catalog_bound(old).is_err());
        assert!(
            Fence::new_catalog_bound(
                old,
                fence.administration_sequence(),
                fence.timestamp(),
                fence.operation_id(),
                fence.request_id(),
                fence.principal().clone(),
                fence.approval_id().cloned(),
                fence.target(),
                fence.generation(),
                fence.observed(),
            )
            .is_err()
        );
    }
    for changed in [lineage(3, 7), lineage(2, 8)] {
        assert!(
            Fence::new_catalog_bound(
                changed,
                fence.administration_sequence(),
                fence.timestamp(),
                fence.operation_id(),
                fence.request_id(),
                fence.principal().clone(),
                fence.approval_id().cloned(),
                fence.target(),
                fence.generation(),
                fence.observed(),
            )
            .is_err()
        );
    }
}

#[test]
fn checksum_correct_active_and_fence_catalog_substitutions_refuse() {
    use wire::replication_primary_admission_v2::{Active, State};
    for digest in [
        vec![],
        vec![3; 31],
        vec![3; 33],
        vec![3; 32],
        AuthoritativeStateCatalogV2.digest().to_vec(),
    ] {
        let source = lineage(2, 7);
        let active = wire::ReplicationPrimaryAdmissionV2 {
            state: Some(State::Active(Active {
                database_id: source.database_id().as_bytes().to_vec(),
                history_incarnation: 2,
                leadership_epoch: 7,
                catalog_digest: digest.clone(),
                accepted_loss_permissions: Vec::new(),
            })),
        };
        assert!(
            decode_replication_primary_admission(&raw(ADMISSION_V2, active.encode_to_vec()))
                .is_err()
        );
        let (_, _, source) = evidence(2, 7, false);
        let mut fence = catalog_fencing_v2_to_wire(source.fence());
        fence.catalog_digest = digest;
        assert!(
            decode_primary_fence_administration(&raw(FENCE_V2, fence.encode_to_vec())).is_err()
        );
        let admission = wire::ReplicationPrimaryAdmissionV2 {
            state: Some(State::Fenced(Box::new(fence))),
        };
        assert!(
            decode_replication_primary_admission(&raw(ADMISSION_V2, admission.encode_to_vec()))
                .is_err()
        );
    }
}

// req: CPC-011
#[test]
fn admission_permissions_refuse_disorder_duplicates_another_epoch_and_the_bound() {
    use wire::replication_primary_admission_v2::{Active, State};
    use wire::stored_replication_administration_v1::AcceptedLossPermission as Permission;
    let source = lineage(2, 7);
    let permission = |node_id, primary_epoch| Permission {
        node_id,
        predecessor_incarnation: Some(1),
        primary_epoch,
    };
    let encode = |permissions: Vec<Permission>| {
        raw(
            ADMISSION_V2,
            wire::ReplicationPrimaryAdmissionV2 {
                state: Some(State::Active(Active {
                    database_id: source.database_id().as_bytes().to_vec(),
                    history_incarnation: 2,
                    leadership_epoch: 7,
                    catalog_digest: source.catalog_digest().to_vec(),
                    accepted_loss_permissions: permissions,
                })),
            }
            .encode_to_vec(),
        )
    };
    // Ascending, unique and at the row's epoch decodes and round-trips.
    let decoded =
        decode_replication_primary_admission(&encode(vec![permission(3, 7), permission(9, 7)]))
            .unwrap();
    let nodes: Vec<u64> = decoded
        .value()
        .accepted_loss_permissions()
        .iter()
        .map(|permission| permission.node_id().get())
        .collect();
    assert_eq!(nodes, [3, 9]);
    assert_eq!(
        decode_replication_primary_admission(
            encode_replication_primary_admission(decoded.value())
                .unwrap()
                .as_bytes()
        )
        .unwrap()
        .value(),
        decoded.value()
    );
    let bound = crate::MAX_ACCEPTED_LOSS_PERMISSIONS_V1 as u64;
    for (case, permissions) in [
        ("out of order", vec![permission(9, 7), permission(3, 7)]),
        ("duplicate", vec![permission(3, 7), permission(3, 7)]),
        ("another epoch", vec![permission(3, 6)]),
        ("node 0", vec![permission(0, 7)]),
        (
            "over the bound",
            (1..=bound + 1).map(|node| permission(node, 7)).collect(),
        ),
    ] {
        assert!(
            decode_replication_primary_admission(&encode(permissions)).is_err(),
            "{case}"
        );
    }
    // The constructor refuses exactly what the decoder refuses.
    let value = |node| {
        crate::AcceptedLossPermissionV1::new(
            std::num::NonZeroU64::new(node).unwrap(),
            None,
            LeadershipEpochV1::new(7).unwrap(),
        )
    };
    assert!(Admission::active_with_permissions(source, vec![value(9), value(3)]).is_err());
    assert!(Admission::active_with_permissions(source, vec![value(3), value(3)]).is_err());
    assert!(Admission::active_with_permissions(lineage(2, 8), vec![value(3)]).is_err());
}

/// ADR-0387 Amendment 7 items 1 and 4: `handed_off` records its entries under
/// `Active`'s rules; they round-trip, and the decoder and constructor refuse
/// disorder, duplicates, another epoch and the bound alike.
// req: CPC-029
#[test]
fn handed_off_permissions_round_trip_and_refuse_as_active_does() {
    use wire::replication_primary_admission_v2::State;
    use wire::stored_replication_administration_v1::AcceptedLossPermission as Permission;
    let source = lineage(2, 7);
    let (_, _, evidence) = evidence(2, 7, false);
    let point = evidence.source_history().tail();
    let permission = |node_id, primary_epoch| Permission {
        node_id,
        predecessor_incarnation: Some(1),
        primary_epoch,
    };
    let encode = |permissions: Vec<Permission>| {
        raw(
            ADMISSION_V2,
            wire::ReplicationPrimaryAdmissionV2 {
                state: Some(State::HandedOff(wire::ControlHandoffV1 {
                    database_id: source.database_id().as_bytes().to_vec(),
                    history_incarnation: 2,
                    catalog_digest: source.catalog_digest().to_vec(),
                    designation_epoch: 7,
                    handoff: Some(encode_position(point)),
                    accepted_loss_permissions: permissions,
                })),
            }
            .encode_to_vec(),
        )
    };
    let decoded =
        decode_replication_primary_admission(&encode(vec![permission(3, 7), permission(9, 7)]))
            .unwrap();
    let handoff = decoded.value().handoff().expect("handed off");
    let nodes: Vec<u64> = handoff
        .accepted_loss_permissions()
        .iter()
        .map(|permission| permission.node_id().get())
        .collect();
    assert_eq!(nodes, [3, 9]);
    // Recorded, carried by a `Continue`, but not consumable while handed off.
    assert_eq!(
        decoded.value().recorded_accepted_loss_permissions().len(),
        2
    );
    assert!(decoded.value().accepted_loss_permissions().is_empty());
    assert_eq!(
        decode_replication_primary_admission(
            encode_replication_primary_admission(decoded.value())
                .unwrap()
                .as_bytes()
        )
        .unwrap()
        .value(),
        decoded.value()
    );
    let bound = crate::MAX_ACCEPTED_LOSS_PERMISSIONS_V1 as u64;
    for (case, permissions) in [
        ("out of order", vec![permission(9, 7), permission(3, 7)]),
        ("duplicate", vec![permission(3, 7), permission(3, 7)]),
        ("another epoch", vec![permission(3, 6)]),
        ("node 0", vec![permission(0, 7)]),
        (
            "over the bound",
            (1..=bound + 1).map(|node| permission(node, 7)).collect(),
        ),
    ] {
        assert!(
            decode_replication_primary_admission(&encode(permissions)).is_err(),
            "{case}"
        );
    }
    let value = |node| {
        crate::AcceptedLossPermissionV1::new(
            std::num::NonZeroU64::new(node).unwrap(),
            None,
            LeadershipEpochV1::new(7).unwrap(),
        )
    };
    assert!(crate::ControlHandoffV1::new(source, point, vec![value(9), value(3)]).is_err());
    assert!(crate::ControlHandoffV1::new(source, point, vec![value(3), value(3)]).is_err());
    assert!(crate::ControlHandoffV1::new(lineage(2, 8), point, vec![value(3)]).is_err());
}

#[test]
fn checksum_correct_promotion_catalog_identity_and_result_substitutions_refuse() {
    for case in 0..17 {
        let mut value = wire_promotion();
        match case {
            0 => value.published_catalog_digest.clear(),
            1 => value.published_catalog_digest = AuthoritativeStateCatalogV2.digest().to_vec(),
            2 => {
                fence_mut(&mut value).catalog_digest = AuthoritativeStateCatalogV2.digest().to_vec()
            }
            3 => {
                value.source_history.as_mut().unwrap().catalog_digest =
                    AuthoritativeStateCatalogV2.digest().to_vec()
            }
            4 => value.published_incarnation += 1,
            // The designated epoch may be any above the source's, never its own.
            5 => {
                value.published_epoch = fence_mut(&mut value)
                    .target
                    .as_ref()
                    .unwrap()
                    .leadership_epoch
            }
            6 => value.application_rpo += 1,
            7 => value.source_history.as_mut().unwrap().history_incarnation += 1,
            8 => fence_mut(&mut value).registration_generation = 0,
            9 => {
                fence_mut(&mut value)
                    .target
                    .as_mut()
                    .unwrap()
                    .leadership_epoch += 1
            }
            10 => value.applied.as_mut().unwrap().application_sequence = 12,
            11 => value.attempt_steps.push(255),
            12 => value.attempt_steps = vec![1; MAX_REPLICATION_PROMOTION_STEPS_V1 + 1],
            13 => value.ingress = i32::from(ServiceIngressKindV1::McpHttp.tag()),
            14 => value.administration_sequence += 1,
            15 => fence_mut(&mut value).administration_sequence += 1,
            16 => value.fence_evidence = None,
            _ => unreachable!(),
        }
        let encoded = raw(PROMOTION_V2, value.encode_to_vec());
        assert!(
            decode_promotion_administration(&encoded).is_err(),
            "case {case}"
        );
        assert!(
            decode_promotion_administration_v2(&encoded).is_err(),
            "case {case}"
        );
    }
}

#[test]
fn known_role_corruption_never_falls_back_and_old_catalog_encoders_stay_closed() {
    let (_, _, source) = evidence(2, 7, false);
    let active = Admission::active_catalog_bound(lineage(2, 7)).unwrap();
    let promotion = promotion(false);
    let values = [
        encode_replication_primary_admission_v2(&active).unwrap(),
        encode_primary_fence_administration_v2(source.fence()).unwrap(),
        encode_promotion_administration_v2(&promotion).unwrap(),
    ];
    for encoded in values {
        let mut corrupted = encoded.as_bytes().to_vec();
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0x80;
        assert!(decode_replication_primary_admission(&corrupted).is_err());
        assert!(decode_primary_fence_administration(&corrupted).is_err());
        assert!(decode_promotion_administration(&corrupted).is_err());
        let mut trailing = encoded.as_bytes().to_vec();
        trailing.push(0);
        assert!(decode_replication_primary_admission(&trailing).is_err());
        assert!(decode_primary_fence_administration(&trailing).is_err());
        assert!(decode_promotion_administration(&trailing).is_err());
    }
    let mut malformed = wire_promotion();
    malformed.published_catalog_digest = vec![0; 32];
    let encoded = raw(PROMOTION_V2, malformed.encode_to_vec());
    assert_eq!(
        decode_promotion_administration(&encoded)
            .unwrap_err()
            .kind(),
        decode_promotion_administration_v2(&encoded)
            .unwrap_err()
            .kind()
    );
}

#[test]
fn catalog_bound_promotion_refuses_incarnation_or_epoch_exhaustion() {
    for (incarnation, epoch) in [(u64::MAX, 7), (2, u64::MAX)] {
        let (request, follower, source) = evidence(incarnation, epoch, false);
        assert!(Selection::new_at_next_epoch(request, follower, source).is_err());
    }
}

fn fence_mut(
    value: &mut wire::StoredPromotionAdministrationV2,
) -> &mut wire::StoredPrimaryFenceAdministrationV2 {
    match value.fence_evidence.as_mut() {
        Some(wire::stored_promotion_administration_v2::FenceEvidence::Fence(fence)) => fence,
        _ => panic!("a fence-variant record"),
    }
}
