//! Catalog-bound promotion persistence through the existing semantic owner.
use super::{
    AdministrationSequence, ApprovalId, CanonicalStoredEnvelopeV1, ChangelogLineageV3,
    DurableCodecError, EncodedPageItem, Failure, LeadershipEpochV1,
    MAX_REPLICATION_PROMOTION_STEPS_V1, PROMOTION_V2, Phase, PrimaryFenceSourceEvidenceV1,
    Promotion, PromotionIncarnationFactReferenceV1, Receipt, ReplicationPromotionOperationId,
    Request, RequestId, Selection, ServiceIngressKindV1, Step, audit_principal_from_proto,
    audit_principal_to_proto, catalog_fencing_require_v3, catalog_fencing_v2_from_wire,
    catalog_fencing_v2_to_wire, catalog_fencing_v3_digest, decode_message, decode_position,
    encode_message, encode_position, fixed, history_from_wire, history_to_wire, require,
    timestamp_from_proto, timestamp_to_proto, wire,
};

use crate::ReplicationPromotionEvidenceV1 as Evidence;
use crate::control_store::{
    ControlClusterIdV1, ControlNodeIdV1, ControlReportDigestInputV1, MAX_CONTROL_MEMBERS_V1,
};
use crate::{DesignationFenceEvidenceV1, ReplicationSourceHoldIdV1};
use riffdb_proto::storage::v1::stored_promotion_administration_v2 as wire_promotion;
use wire_promotion::FenceEvidence;

/// Encodes a complete catalog-V3 cutover, preserving all prior semantic checks.
pub fn encode_promotion_administration_v2(
    value: &Promotion,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    encode_message(PROMOTION_V2, &promotion_wire(value)?)
}

/// Test evidence only: the revision-2 promotion record `encoded` with its
/// stored control sequence moved one row later, so that it implies the other
/// item count. Every reader must refuse it (ADR-0395 decision 3).
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn shift_promotion_control_sequence_v2_fixture(
    encoded: &[u8],
) -> Result<Vec<u8>, DurableCodecError> {
    let mut value = promotion_wire(decode_promotion_administration_v2(encoded)?.value())?;
    value.administration_sequence = value
        .administration_sequence
        .checked_add(1)
        .ok_or_else(DurableCodecError::corrupt)?;
    Ok(encode_message(PROMOTION_V2, &value)?.as_bytes().to_vec())
}

/// The checked revision-2 wire form of `value`.
fn promotion_wire(
    value: &Promotion,
) -> Result<wire::StoredPromotionAdministrationV2, DurableCodecError> {
    let attempt = value.attempt();
    let selection = attempt.selection().ok_or_else(DurableCodecError::corrupt)?;
    let published = selection.published_lineage();
    // ADR-0395 decision 3: an inheritance item exactly when the incarnation
    // changes, and the minting-fact reference exactly when it does not.
    let keeps_incarnation = published.history_incarnation()
        == selection
            .evidence()
            .source_history()
            .lineage()
            .history_incarnation();
    if value.inheritance_sequence().is_some() == keeps_incarnation
        || value.incarnation_fact().is_some() != keeps_incarnation
    {
        return Err(DurableCodecError::corrupt());
    }
    catalog_fencing_require_v3(published)?;
    catalog_fencing_require_v3(selection.evidence().source_history().lineage())?;
    let fence_evidence = match selection.evidence() {
        Evidence::PrimaryFence(fenced) => {
            catalog_fencing_require_v3(fenced.fence().lineage())?;
            FenceEvidence::Fence(Box::new(catalog_fencing_v2_to_wire(fenced.fence())))
        }
        // ADR-0405 decision 10 and Amendment 1 item 4: a designation fence
        // carries field 17 exactly when it keeps the incarnation, which the
        // check above already binds.
        Evidence::Designation(designated) => {
            FenceEvidence::DesignationFence(designation_to_wire(designated))
        }
    };
    let steps = attempt
        .steps()
        .iter()
        .map(|step| match step {
            Step::Phase(Phase::Attempted) => Ok(1),
            Step::Phase(Phase::Draining) => Ok(2),
            Step::Phase(Phase::Offline) => Ok(3),
            Step::Phase(Phase::Selected) => Ok(4),
            Step::Phase(Phase::CutoverPending) => Ok(5),
            Step::Uncertain(Failure::StorageUnavailable) => Ok(129),
            Step::Uncertain(Failure::ValidationFailed) => Ok(130),
            _ => Err(DurableCodecError::corrupt()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(wire::StoredPromotionAdministrationV2 {
        administration_sequence: value.administration_sequence().get(),
        timestamp: Some(timestamp_to_proto(value.timestamp())),
        promotion_operation_id: attempt.request().operation_id().as_bytes().to_vec(),
        request_id: attempt.request_id().as_bytes().to_vec(),
        principal: Some(audit_principal_to_proto(attempt.principal())),
        approval_id: attempt.approval_id().map(|id| id.as_str().to_owned()),
        attempted_at: Some(timestamp_to_proto(attempt.timestamp())),
        fence_evidence: Some(fence_evidence),
        applied: Some(encode_position(selection.applied())),
        source_history: Some(history_to_wire(selection.evidence().source_history())),
        published_incarnation: published.history_incarnation(),
        published_epoch: published.leadership_epoch().get(),
        application_rpo: selection.application_rpo(),
        attempt_steps: steps,
        ingress: i32::from(value.ingress().tag()),
        published_catalog_digest: published.catalog_digest().to_vec(),
        incarnation_fact: value.incarnation_fact().map(|reference| {
            wire::stored_source_inheritance_administration_v1::OriginReference {
                administration_sequence: reference.administration_sequence().get(),
                canonical_envelope_digest: reference.canonical_envelope_digest().to_vec(),
            }
        }),
        dropped_cutover_operation_id: value
            .dropped_cutover_operation_id()
            .map(|id| id.as_bytes().to_vec())
            .unwrap_or_default(),
        dropped_cutover_candidate_bundle_hash: value
            .dropped_cutover_candidate_bundle_hash()
            .map(|hash| hash.as_bytes().to_vec())
            .unwrap_or_default(),
    })
}
fn designation_to_wire(value: &DesignationFenceEvidenceV1) -> wire_promotion::DesignationFence {
    wire_promotion::DesignationFence {
        cluster_id: value.cluster_id().as_bytes().to_vec(),
        designee: value.designee().get(),
        hold_id: value.hold_id().as_bytes().to_vec(),
        reports: value
            .reports()
            .iter()
            .map(|(node, report)| wire_promotion::Report {
                node_id: node.get(),
                vote_term: report.vote_term,
                leadership_epoch: report.leadership_epoch,
                transaction_sequence: report.transaction_sequence,
                history_incarnation: report.history_incarnation,
                history_hash: report.history_hash.to_vec(),
                prepared_cutover: report.prepared_cutover.map(|(attempt, hash)| {
                    wire_promotion::PreparedCutover {
                        attempt,
                        cutover_hash: hash.to_vec(),
                    }
                }),
                handed_off: report.handed_off,
            })
            .collect(),
    }
}

/// Decodes the designation fence; reports must be in strictly ascending node
/// id order, at most the membership maximum, and every check of
/// `DesignationFenceEvidenceV1::new` reruns.
fn designation_from_wire(
    value: wire_promotion::DesignationFence,
    epoch: LeadershipEpochV1,
    source_history: crate::ChangelogHistoryStateV3,
) -> Result<DesignationFenceEvidenceV1, DurableCodecError> {
    if value.reports.len() > MAX_CONTROL_MEMBERS_V1 {
        return Err(DurableCodecError::corrupt());
    }
    let mut reports = std::collections::BTreeMap::new();
    let mut previous = None;
    for report in value.reports {
        let node = ControlNodeIdV1::new(report.node_id).ok_or_else(DurableCodecError::corrupt)?;
        if previous.is_some_and(|before| before >= node) {
            return Err(DurableCodecError::corrupt());
        }
        previous = Some(node);
        let prepared_cutover = report
            .prepared_cutover
            .map(|rank| Ok::<_, DurableCodecError>((rank.attempt, fixed(rank.cutover_hash)?)))
            .transpose()?;
        reports.insert(
            node,
            ControlReportDigestInputV1 {
                vote_term: report.vote_term,
                leadership_epoch: report.leadership_epoch,
                transaction_sequence: report.transaction_sequence,
                history_incarnation: report.history_incarnation,
                history_hash: fixed(report.history_hash)?,
                prepared_cutover,
                handed_off: report.handed_off,
            },
        );
    }
    DesignationFenceEvidenceV1::new(
        ControlClusterIdV1::new(fixed(value.cluster_id)?).ok_or_else(DurableCodecError::corrupt)?,
        ControlNodeIdV1::new(value.designee).ok_or_else(DurableCodecError::corrupt)?,
        epoch,
        ReplicationSourceHoldIdV1::new(fixed(value.hold_id)?)
            .ok_or_else(DurableCodecError::corrupt)?,
        reports,
        source_history,
    )
    .map_err(|_| DurableCodecError::corrupt())
}

/// Revalidates exact catalog/lineage/RPO/phases and checked successor allocation.
pub fn decode_promotion_administration_v2(
    encoded: &[u8],
) -> Result<EncodedPageItem<Promotion>, DurableCodecError> {
    decode_message::<wire::StoredPromotionAdministrationV2, _, _>(PROMOTION_V2, encoded, |value| {
        let published_catalog = catalog_fencing_v3_digest(value.published_catalog_digest)?;
        if value.attempt_steps.len() > MAX_REPLICATION_PROMOTION_STEPS_V1 {
            return Err(DurableCodecError::corrupt());
        }
        let steps = value
            .attempt_steps
            .into_iter()
            .map(|tag| match tag {
                1 => Ok(Step::Phase(Phase::Attempted)),
                2 => Ok(Step::Phase(Phase::Draining)),
                3 => Ok(Step::Phase(Phase::Offline)),
                4 => Ok(Step::Phase(Phase::Selected)),
                5 => Ok(Step::Phase(Phase::CutoverPending)),
                129 => Ok(Step::Uncertain(Failure::StorageUnavailable)),
                130 => Ok(Step::Uncertain(Failure::ValidationFailed)),
                _ => Err(DurableCodecError::corrupt()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let applied = decode_position(require(value.applied)?)?;
        let source_history = history_from_wire(require(value.source_history)?)?;
        let operation_id =
            ReplicationPromotionOperationId::from_bytes(fixed(value.promotion_operation_id)?)
                .map_err(|_| DurableCodecError::corrupt())?;
        let dropped_cutover_operation_id = if value.dropped_cutover_operation_id.is_empty() {
            None
        } else {
            Some(
                riffdb_types::ContractMigrationOperationId::from_bytes(fixed(
                    value.dropped_cutover_operation_id,
                )?)
                .map_err(|_| DurableCodecError::corrupt())?,
            )
        };
        let dropped_cutover_candidate_bundle_hash =
            if value.dropped_cutover_candidate_bundle_hash.is_empty() {
                None
            } else {
                if dropped_cutover_operation_id.is_none() {
                    return Err(DurableCodecError::corrupt());
                }
                Some(riffdb_types::ContractBundleHash::from_bytes(fixed(
                    value.dropped_cutover_candidate_bundle_hash,
                )?))
            };
        let (evidence, request) = match require(value.fence_evidence)? {
            FenceEvidence::Fence(fence) => {
                let fence = catalog_fencing_v2_from_wire(*fence)?;
                let evidence =
                    PrimaryFenceSourceEvidenceV1::new(fence.clone(), applied, source_history)
                        .map_err(|_| DurableCodecError::corrupt())?;
                let lossless_switchover = value.published_incarnation
                    == evidence.source_history().lineage().history_incarnation();
                let request = Request::new_with_mode(
                    operation_id,
                    fence.operation_id(),
                    fence.target(),
                    fence.generation(),
                    lossless_switchover,
                )
                .with_accept_cutover_loss(dropped_cutover_operation_id);
                (Evidence::PrimaryFence(Box::new(evidence)), request)
            }
            FenceEvidence::DesignationFence(designated) => {
                // Field 17 beside field 18 only when the incarnation is
                // kept (ADR-0405 decision 10, Amendment 1 item 4), which the
                // record's own construction checks below.
                let epoch = LeadershipEpochV1::new(value.published_epoch)
                    .ok_or_else(DurableCodecError::corrupt)?;
                let evidence = designation_from_wire(designated, epoch, source_history)?;
                if evidence.applied() != applied {
                    return Err(DurableCodecError::corrupt());
                }
                // A switchover's `Continue` keeps the source incarnation
                // (ADR-0387 Amendment 2 item 3, ADR-0405 Amendment 1).
                let lossless = value.published_incarnation
                    == evidence.source_history().lineage().history_incarnation();
                let request = Request::for_designation_with_mode(operation_id, &evidence, lossless)
                    .map_err(|_| DurableCodecError::corrupt())?;
                (Evidence::Designation(Box::new(evidence)), request)
            }
        };
        let source = evidence.source_history().lineage();
        catalog_fencing_require_v3(source)?;
        if published_catalog != source.catalog_digest() {
            return Err(DurableCodecError::corrupt());
        }
        let published = ChangelogLineageV3::new_with_catalog(
            source.database_id(),
            value.published_incarnation,
            LeadershipEpochV1::new(value.published_epoch).ok_or_else(DurableCodecError::corrupt)?,
            published_catalog,
        )
        .map_err(|_| DurableCodecError::corrupt())?;
        let selection =
            Selection::from_canonical_parts(request, evidence, published, value.application_rpo)
                .map_err(|_| DurableCodecError::corrupt())?;
        let attempt = Receipt::from_canonical_parts(
            request,
            RequestId::from_bytes(fixed(value.request_id)?)
                .map_err(|_| DurableCodecError::corrupt())?,
            audit_principal_from_proto(require(value.principal)?)?,
            value
                .approval_id
                .map(ApprovalId::new)
                .transpose()
                .map_err(|_| DurableCodecError::corrupt())?,
            timestamp_from_proto(require(value.attempted_at)?)?,
            Some(selection),
            steps,
        )
        .map_err(|_| DurableCodecError::corrupt())?;
        let ingress = u8::try_from(value.ingress)
            .ok()
            .and_then(ServiceIngressKindV1::from_tag)
            .ok_or_else(DurableCodecError::corrupt)?;
        let incarnation_fact = value
            .incarnation_fact
            .map(|reference| {
                Ok::<_, DurableCodecError>(PromotionIncarnationFactReferenceV1::new(
                    AdministrationSequence::new(reference.administration_sequence)
                        .ok_or_else(DurableCodecError::corrupt)?,
                    fixed(reference.canonical_envelope_digest)?,
                ))
            })
            .transpose()?;
        let mut decoded = Promotion::from_catalog_bound_canonical_parts(
            AdministrationSequence::new(value.administration_sequence)
                .ok_or_else(DurableCodecError::corrupt)?,
            attempt,
            timestamp_from_proto(require(value.timestamp)?)?,
            ingress,
            incarnation_fact,
        )
        .map_err(|_| DurableCodecError::corrupt())?;
        if let Some(op_id) = dropped_cutover_operation_id {
            decoded = decoded.with_dropped_cutover(op_id, dropped_cutover_candidate_bundle_hash);
        }
        Ok(decoded)
    })
}
