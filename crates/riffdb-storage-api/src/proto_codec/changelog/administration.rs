//! Exact lifecycle evidence, distinct from frozen projection retention records.
use super::super::{
    audit_principal_from_proto, audit_principal_to_proto, timestamp_from_proto, timestamp_to_proto,
};
use super::*;
use crate::{
    ReplicationAdministrationActionV1 as Action, ReplicationAdministrationOriginV1 as Origin,
    ReplicationSourceHoldStateV1 as State, StoredReplicationAdministrationV1 as Record,
};
use riffdb_types::{ApprovalId, ReplicationFollowerAuditTargetV1 as Target, RequestId};
use wire::stored_replication_administration_v1 as fields;

const RECORD: &str = "riffdb.storage.v1.StoredReplicationAdministrationV1";

/// Encodes checked evidence at tag75/1; this does not authorize a transition.
pub fn encode_replication_administration_v1(
    value: &Record,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    let target = value.target();
    let before = match value.before() {
        None => fields::Before::Absent(wire::UnitV1 {}),
        Some(State::Legacy(v)) => fields::Before::Legacy(source_hold_to_wire(v)),
        Some(State::Registered(v)) => fields::Before::Registered(source_hold_v2::to_wire(v)),
    };
    let origin = match value.origin() {
        Origin::Explicit {
            request_id,
            principal,
            approval_id,
        } => fields::Origin::Explicit(fields::Explicit {
            request_id: request_id.as_bytes().to_vec(),
            principal: Some(audit_principal_to_proto(principal)),
            approval_id: approval_id.as_ref().map(|v| v.as_str().to_owned()),
        }),
        Origin::ConfiguredExpiry { registration } => {
            fields::Origin::ConfiguredExpiry(fields::ConfiguredExpiry {
                registration_administration_sequence: registration.get(),
            })
        }
        Origin::ControlPlane {
            principal,
            designation_epoch,
        } => fields::Origin::ControlPlane(fields::ControlPlane {
            principal: Some(audit_principal_to_proto(principal)),
            designation_epoch: designation_epoch.get(),
        }),
    };
    encode_message(
        RECORD,
        &wire::StoredReplicationAdministrationV1 {
            administration_sequence: value.administration_sequence().get(),
            timestamp: Some(timestamp_to_proto(value.timestamp())),
            action: match value.action() {
                Action::RegisterFollower => 1,
                Action::RetireFollower => 2,
                Action::ExpireFollower => 3,
                Action::DiscardSuffix => 4,
                Action::PermitAcceptedLoss => 5,
            },
            target: Some(wire::ReplicationFollowerAuditTargetV3 {
                database_id: target.database_id().as_bytes().to_vec(),
                history_incarnation: target.history_incarnation(),
                leadership_epoch: target.leadership_epoch().get(),
                hold_id: target.hold_id().as_bytes().to_vec(),
            }),
            registration_generation: value.generation().get(),
            observed: Some(encode_position(value.observed())),
            before: Some(before),
            after: Some(source_hold_v2::to_wire(value.after())),
            origin: Some(origin),
            suffix_discard: value.suffix_discard().map(|discard| fields::SuffixDiscard {
                node_id: discard.node_id().get(),
                predecessor_incarnation: discard.predecessor_incarnation().get(),
                lineage_epoch: discard.lineage_epoch().get(),
                fork_point: Some(encode_position(discard.fork_point())),
                range_end: Some(encode_position(discard.range_end())),
                accepted_loss: discard.accepted_loss(),
            }),
            accepted_loss_permission: value.accepted_loss_permission().map(|permission| {
                fields::AcceptedLossPermission {
                    node_id: permission.node_id().get(),
                    predecessor_incarnation: permission
                        .predecessor_incarnation()
                        .map(std::num::NonZeroU64::get),
                    primary_epoch: permission.primary_epoch().get(),
                }
            }),
        },
    )
}

/// Checks complete typed target, generation, origin and before/after transition.
/// Storage must still verify exact retained receipt and current authorization.
pub fn decode_replication_administration_v1(
    encoded: &[u8],
) -> Result<EncodedPageItem<Record>, DurableCodecError> {
    decode_message::<wire::StoredReplicationAdministrationV1, _, _>(RECORD, encoded, |v| {
        let target = require(v.target)?;
        let target = Target::new(
            DatabaseId::from_bytes(fixed(target.database_id)?)
                .map_err(|_| DurableCodecError::corrupt())?,
            target.history_incarnation,
            LeadershipEpochV1::new(target.leadership_epoch)
                .ok_or_else(DurableCodecError::corrupt)?,
            ReplicationSourceHoldIdV1::new(fixed(target.hold_id)?)
                .ok_or_else(DurableCodecError::corrupt)?,
        )
        .ok_or_else(DurableCodecError::corrupt)?;
        let before = match require(v.before)? {
            fields::Before::Absent(_) => None,
            fields::Before::Legacy(value) => Some(State::Legacy(source_hold_from_wire(value)?)),
            fields::Before::Registered(value) => {
                Some(State::Registered(source_hold_v2::from_wire(value)?))
            }
        };
        let origin = match require(v.origin)? {
            fields::Origin::Explicit(value) => Origin::Explicit {
                request_id: RequestId::from_bytes(fixed(value.request_id)?)
                    .map_err(|_| DurableCodecError::corrupt())?,
                principal: audit_principal_from_proto(require(value.principal)?)?,
                approval_id: value
                    .approval_id
                    .map(ApprovalId::new)
                    .transpose()
                    .map_err(|_| DurableCodecError::corrupt())?,
            },
            fields::Origin::ConfiguredExpiry(value) => Origin::ConfiguredExpiry {
                registration: AdministrationSequence::new(
                    value.registration_administration_sequence,
                )
                .ok_or_else(DurableCodecError::corrupt)?,
            },
            fields::Origin::ControlPlane(value) => Origin::ControlPlane {
                principal: audit_principal_from_proto(require(value.principal)?)?,
                designation_epoch: LeadershipEpochV1::new(value.designation_epoch)
                    .ok_or_else(DurableCodecError::corrupt)?,
            },
        };
        let after = source_hold_v2::from_wire(require(v.after)?)?;
        if after.generation().get() != v.registration_generation {
            return Err(DurableCodecError::corrupt());
        }
        let administration_sequence = AdministrationSequence::new(v.administration_sequence)
            .ok_or_else(DurableCodecError::corrupt)?;
        // ADR-0410 Amendment 8 decision 3: a suffix receipt carries its
        // discard, and only it does.
        // ADR-0410 Amendment 8 decision 10.1: a permission record carries its
        // permission, and only it does.
        if v.action == 5 {
            let permission = require(v.accepted_loss_permission)?;
            if v.suffix_discard.is_some() {
                return Err(DurableCodecError::corrupt());
            }
            let permission = crate::AcceptedLossPermissionV1::new(
                std::num::NonZeroU64::new(permission.node_id)
                    .ok_or_else(DurableCodecError::corrupt)?,
                permission
                    .predecessor_incarnation
                    .map(|value| {
                        std::num::NonZeroU64::new(value).ok_or_else(DurableCodecError::corrupt)
                    })
                    .transpose()?,
                LeadershipEpochV1::new(permission.primary_epoch)
                    .ok_or_else(DurableCodecError::corrupt)?,
            );
            let (
                Some(State::Registered(registration)),
                Origin::Explicit {
                    request_id,
                    principal,
                    approval_id: None,
                },
            ) = (before, origin)
            else {
                return Err(DurableCodecError::corrupt());
            };
            if registration != after {
                return Err(DurableCodecError::corrupt());
            }
            return Record::new_accepted_loss_permission(
                administration_sequence,
                timestamp_from_proto(require(v.timestamp)?)?,
                target,
                registration,
                decode_position(require(v.observed)?)?,
                request_id,
                principal,
                permission,
            )
            .map_err(|_| DurableCodecError::corrupt());
        }
        if v.accepted_loss_permission.is_some() {
            return Err(DurableCodecError::corrupt());
        }
        if v.action == 4 {
            let discard = require(v.suffix_discard)?;
            let nonzero =
                |value| std::num::NonZeroU64::new(value).ok_or_else(DurableCodecError::corrupt);
            let discard = crate::StoredSuffixDiscardV1::new(
                nonzero(discard.node_id)?,
                nonzero(discard.predecessor_incarnation)?,
                LeadershipEpochV1::new(discard.lineage_epoch)
                    .ok_or_else(DurableCodecError::corrupt)?,
                decode_position(require(discard.fork_point)?)?,
                decode_position(require(discard.range_end)?)?,
                discard.accepted_loss,
            )
            .map_err(|_| DurableCodecError::corrupt())?;
            let (
                Some(State::Registered(registration)),
                Origin::ControlPlane {
                    principal,
                    designation_epoch,
                },
            ) = (before, origin)
            else {
                return Err(DurableCodecError::corrupt());
            };
            if registration != after {
                return Err(DurableCodecError::corrupt());
            }
            return Record::new_suffix_discard(
                administration_sequence,
                timestamp_from_proto(require(v.timestamp)?)?,
                target,
                registration,
                decode_position(require(v.observed)?)?,
                principal,
                designation_epoch,
                discard,
            )
            .map_err(|_| DurableCodecError::corrupt());
        }
        if v.suffix_discard.is_some() {
            return Err(DurableCodecError::corrupt());
        }
        Record::new(
            administration_sequence,
            timestamp_from_proto(require(v.timestamp)?)?,
            match v.action {
                1 => Action::RegisterFollower,
                2 => Action::RetireFollower,
                3 => Action::ExpireFollower,
                _ => return Err(DurableCodecError::corrupt()),
            },
            target,
            before,
            after,
            decode_position(require(v.observed)?)?,
            origin,
        )
        .map_err(|_| DurableCodecError::corrupt())
    })
}

/// Reads both accepted source-hold generations while preserving the checked charge.
/// Registered tombstones remain explicit; callers must not treat them as live pins.
pub fn decode_replication_source_hold(
    encoded: &[u8],
) -> Result<EncodedPageItem<State>, DurableCodecError> {
    let envelope = riffdb_proto::durable::readable_record_registry()
        .decode(encoded)
        .map_err(DurableCodecError::from_decode_envelope)?;
    let (value, charge) = match envelope.record_type() {
        SOURCE_HOLD => {
            let (v, c) = decode_replication_source_hold_v1(encoded)?.into_parts();
            (State::Legacy(v), c)
        }
        "riffdb.storage.v1.StoredReplicationSourceHoldV2" => {
            let (v, c) = source_hold_v2::decode_replication_source_hold_v2(encoded)?.into_parts();
            (State::Registered(v), c)
        }
        _ => {
            return Err(DurableCodecError::new(
                DurableCodecErrorKind::UnexpectedRecordType,
            ));
        }
    };
    Ok(EncodedPageItem::new(value, charge))
}
