//! Service-audit record carrying a saga target (`ADR-0381` decisions 9 and
//! 10), which only a catalog V3 store writes, or a cluster-change target
//! (`ADR-0387` Amendment 6). V1..V4 keep their frozen identities and refuse
//! both.

use super::audit::{
    ingress_from_proto_v2, link_from_proto, link_to_proto, operation_from_proto, phase_from_proto,
};
use super::audit_v3::{target_from_proto_v3, target_to_proto_v3};
use super::{
    CanonicalStoredEnvelopeV1, DurableCodecError, audit_principal_from_proto,
    audit_principal_to_proto, decode_message, encode_message, fixed, require, storage_result,
    timestamp_from_proto, timestamp_to_proto,
};
use crate::{EncodedPageItem, StoredServiceAuditRecordV1};
use riffdb_proto::storage::v1 as wire;
use riffdb_types::{
    AdministrationSequence, ApprovalId, CapabilityId, ClusterChangeAuditTargetV1, RequestId,
    SagaAbandonAuditTargetV1, SagaCompensationAuditTargetV1, SagaId, ServiceAuditTargetV1,
    ServiceAuditTargetsV1,
};

pub(super) const AUDIT_V5: &str = "riffdb.storage.v1.ServiceAuditRecordV5";

/// Whether `target` needs the V5 record: a saga or cluster-change target.
#[must_use]
pub const fn is_v5_audit_target(target: &ServiceAuditTargetV1) -> bool {
    matches!(
        target,
        ServiceAuditTargetV1::SagaCompensation(_)
            | ServiceAuditTargetV1::SagaAbandon(_)
            | ServiceAuditTargetV1::ClusterChange(_)
    )
}

/// Encodes the compensation discriminator shared by the V5 audit record and
/// the V8 command capsule (`ADR-0381` decision 10).
pub(super) fn saga_compensation_to_proto(
    value: &SagaCompensationAuditTargetV1,
) -> wire::SagaCompensationAuditTargetV1 {
    wire::SagaCompensationAuditTargetV1 {
        saga_id: value.saga_id().as_bytes().to_vec(),
        step_index: u32::from(value.step_index()),
        capability_id: value.capability_id().as_bytes().to_vec(),
        capability_revision: value.capability_revision().get(),
    }
}

/// Decodes the compensation discriminator, refusing an out-of-range step, a
/// malformed identity or a zero revision.
pub(super) fn saga_compensation_from_proto(
    value: wire::SagaCompensationAuditTargetV1,
) -> Result<SagaCompensationAuditTargetV1, DurableCodecError> {
    let saga_id =
        SagaId::from_bytes(fixed(value.saga_id)?).map_err(|_| DurableCodecError::corrupt())?;
    let step_index = u16::try_from(value.step_index).map_err(|_| DurableCodecError::corrupt())?;
    if usize::from(step_index) >= riffdb_types::MAX_SAGA_STEPS_V1 {
        return Err(DurableCodecError::corrupt());
    }
    let capability_id = CapabilityId::from_bytes(fixed(value.capability_id)?)
        .map_err(|_| DurableCodecError::corrupt())?;
    let revision = std::num::NonZeroU64::new(value.capability_revision)
        .ok_or_else(DurableCodecError::corrupt)?;
    Ok(SagaCompensationAuditTargetV1::new(
        saga_id,
        step_index,
        capability_id,
        revision,
    ))
}

fn target_to_proto_v4(
    value: &ServiceAuditTargetV1,
) -> Result<wire::ServiceAuditTargetV4, DurableCodecError> {
    use wire::service_audit_target_v3::Target as Old;
    use wire::service_audit_target_v4::Target as New;
    let target = match value {
        ServiceAuditTargetV1::SagaCompensation(value) => {
            New::SagaCompensation(saga_compensation_to_proto(value))
        }
        ServiceAuditTargetV1::SagaAbandon(value) => {
            New::SagaAbandon(wire::SagaAbandonAuditTargetV1 {
                saga_id: value.saga_id().as_bytes().to_vec(),
                reason: value.reason().to_owned(),
                uncompensated_steps: value
                    .uncompensated_steps()
                    .iter()
                    .copied()
                    .map(u32::from)
                    .collect(),
            })
        }
        ServiceAuditTargetV1::ClusterChange(value) => {
            New::ClusterChange(wire::ClusterChangeAuditTargetV1 {
                arm: value.arm(),
                node_id: value.node_id(),
                second_node_id: value.second_node_id(),
                accept_loss: value.accept_loss(),
            })
        }
        other => match require(target_to_proto_v3(other)?.target)? {
            Old::ContractLineage(value) => New::ContractLineage(value),
            Old::ContractVersion(value) => New::ContractVersion(value),
            Old::EntityType(value) => New::EntityType(value),
            Old::Command(value) => New::Command(value),
            Old::Projection(value) => New::Projection(value),
            Old::Index(value) => New::Index(value),
            Old::CommitSequence(value) => New::CommitSequence(value),
            Old::ProvenanceId(value) => New::ProvenanceId(value),
            Old::CapabilityId(value) => New::CapabilityId(value),
            Old::EventConsumer(value) => New::EventConsumer(value),
            Old::ReplicationFollower(value) => New::ReplicationFollower(value),
        },
    };
    Ok(wire::ServiceAuditTargetV4 {
        target: Some(target),
    })
}

fn target_from_proto_v4(
    value: wire::ServiceAuditTargetV4,
) -> Result<ServiceAuditTargetV1, DurableCodecError> {
    use wire::service_audit_target_v3::Target as Old;
    use wire::service_audit_target_v4::Target as New;
    let old = match require(value.target)? {
        New::SagaCompensation(value) => {
            return saga_compensation_from_proto(value).map(ServiceAuditTargetV1::SagaCompensation);
        }
        New::SagaAbandon(value) => {
            let saga_id = SagaId::from_bytes(fixed(value.saga_id)?)
                .map_err(|_| DurableCodecError::corrupt())?;
            let steps = value
                .uncompensated_steps
                .into_iter()
                .map(|step| u16::try_from(step).map_err(|_| DurableCodecError::corrupt()))
                .collect::<Result<Vec<_>, _>>()?;
            return SagaAbandonAuditTargetV1::new(saga_id, value.reason, steps)
                .map(ServiceAuditTargetV1::SagaAbandon)
                .map_err(|_| DurableCodecError::corrupt());
        }
        New::ClusterChange(value) => {
            return ClusterChangeAuditTargetV1::new(
                value.arm,
                value.node_id,
                value.second_node_id,
                value.accept_loss,
            )
            .map(ServiceAuditTargetV1::ClusterChange)
            .map_err(|_| DurableCodecError::corrupt());
        }
        New::ContractLineage(value) => Old::ContractLineage(value),
        New::ContractVersion(value) => Old::ContractVersion(value),
        New::EntityType(value) => Old::EntityType(value),
        New::Command(value) => Old::Command(value),
        New::Projection(value) => Old::Projection(value),
        New::Index(value) => Old::Index(value),
        New::CommitSequence(value) => Old::CommitSequence(value),
        New::ProvenanceId(value) => Old::ProvenanceId(value),
        New::CapabilityId(value) => Old::CapabilityId(value),
        New::EventConsumer(value) => Old::EventConsumer(value),
        New::ReplicationFollower(value) => Old::ReplicationFollower(value),
    };
    target_from_proto_v3(wire::ServiceAuditTargetV3 { target: Some(old) })
}

/// Encodes one V5 service-audit record; it must carry a saga or
/// cluster-change target.
pub fn encode_service_audit_record_v5(
    value: &StoredServiceAuditRecordV1,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    if !value.targets().as_slice().iter().any(is_v5_audit_target) {
        return Err(DurableCodecError::invariant());
    }
    encode_message(
        AUDIT_V5,
        &wire::ServiceAuditRecordV5 {
            administration_sequence: value.administration_sequence().get(),
            request_id: value.request_id().as_bytes().to_vec(),
            timestamp: Some(timestamp_to_proto(value.timestamp())),
            operation: i32::from(value.operation().tag()),
            phase: i32::from(value.phase().tag()),
            principal: value.principal().map(audit_principal_to_proto),
            ingress: i32::from(value.ingress().tag()),
            targets: value
                .targets()
                .as_slice()
                .iter()
                .map(target_to_proto_v4)
                .collect::<Result<Vec<_>, _>>()?,
            approval_id: value.approval_id().map(|value| value.as_str().to_owned()),
            link: Some(link_to_proto(value.link())),
        },
    )
}

/// Decodes one V5 service-audit record.
pub fn decode_service_audit_record_v5(
    encoded: &[u8],
) -> Result<EncodedPageItem<StoredServiceAuditRecordV1>, DurableCodecError> {
    decode_message::<wire::ServiceAuditRecordV5, _, _>(AUDIT_V5, encoded, |value| {
        let raw_targets = value
            .targets
            .into_iter()
            .map(target_from_proto_v4)
            .collect::<Result<Vec<_>, _>>()?;
        if !raw_targets.iter().any(is_v5_audit_target) {
            return Err(DurableCodecError::corrupt());
        }
        let targets = ServiceAuditTargetsV1::new(raw_targets.clone())
            .map_err(|_| DurableCodecError::corrupt())?;
        if targets.as_slice() != raw_targets {
            return Err(DurableCodecError::corrupt());
        }
        storage_result(StoredServiceAuditRecordV1::from_stored_parts(
            AdministrationSequence::new(value.administration_sequence)
                .ok_or_else(DurableCodecError::corrupt)?,
            RequestId::from_bytes(fixed(value.request_id)?)
                .map_err(|_| DurableCodecError::corrupt())?,
            timestamp_from_proto(require(value.timestamp)?)?,
            operation_from_proto(value.operation)?,
            phase_from_proto(value.phase)?,
            value
                .principal
                .map(audit_principal_from_proto)
                .transpose()?,
            ingress_from_proto_v2(value.ingress)?,
            targets,
            value
                .approval_id
                .map(ApprovalId::new)
                .transpose()
                .map_err(|_| DurableCodecError::corrupt())?,
            link_from_proto(require(value.link)?)?,
        ))
    })
}
