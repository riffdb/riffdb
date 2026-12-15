use riffdb_proto::storage::v1 as wire;
use riffdb_types::{
    CanonicalValue, CommitSequence, ContractLineage, CurrencyCode, FieldId, FrontierPosition,
    ProjectionApplyHash, ProjectionApplyKey, ProjectionGeneration, ProjectionId,
    ProjectionIdentity, ProjectionPlanHash, decode_canonical_value, encode_canonical_record,
    encode_canonical_value,
};

use crate::{
    CheckedProjectionSchema, EncodedPageItem, MEAN_TOTAL_I192_BYTES, MeanTotalI192V1,
    ProjectionFailureCodeV1, ProjectionFailureV1, ProjectionGenerationPosition,
    ProjectionLifecycleV1, ProjectionMeanAccumulatorV1, ProjectionMeanDomainV1,
    PublishedApplyModeV1, StoredProjectionApplyV1, StoredProjectionControlV1,
    StoredProjectionStateV1, StructurallyDecodedProjectionStateV1,
};

use super::{
    CanonicalStoredEnvelopeV1, DurableCodecError, canonical_record_from_bytes, decode_message,
    encode_message, fixed, require, storage_result,
};

const STATE: &str = "riffdb.storage.v1.StoredProjectionStateV1";
const STATE_V2: &str = "riffdb.storage.v1.StoredProjectionStateV2";
const APPLY: &str = "riffdb.storage.v1.StoredProjectionApplyV1";
const CONTROL: &str = "riffdb.storage.v1.StoredProjectionControlV1";
const CONTROL_V2: &str = "riffdb.storage.v1.StoredProjectionControlV2";

pub(super) fn projection_identity_to_proto(
    value: &ProjectionIdentity,
) -> wire::ProjectionIdentityV1 {
    wire::ProjectionIdentityV1 {
        contract_lineage: value.contract_lineage().as_str().to_owned(),
        projection_id: value.projection_id().get(),
        projection_plan_hash: value.plan_hash().as_bytes().to_vec(),
    }
}

pub(super) fn projection_identity_from_proto(
    value: wire::ProjectionIdentityV1,
) -> Result<ProjectionIdentity, DurableCodecError> {
    Ok(ProjectionIdentity::new(
        ContractLineage::new(value.contract_lineage).map_err(|_| DurableCodecError::corrupt())?,
        ProjectionId::new(value.projection_id).ok_or_else(DurableCodecError::corrupt)?,
        ProjectionPlanHash::from_bytes(fixed(value.projection_plan_hash)?),
    ))
}

fn frontier_to_proto(value: FrontierPosition) -> wire::FrontierPositionV1 {
    use wire::frontier_position_v1::Position;
    let position = match value {
        FrontierPosition::BeforeFirst => Position::BeforeFirst(wire::UnitV1 {}),
        FrontierPosition::AppliedThrough(sequence) => Position::AppliedThrough(sequence.get()),
    };
    wire::FrontierPositionV1 {
        position: Some(position),
    }
}

fn frontier_from_proto(
    value: wire::FrontierPositionV1,
) -> Result<FrontierPosition, DurableCodecError> {
    use wire::frontier_position_v1::Position;
    match require(value.position)? {
        Position::BeforeFirst(_) => Ok(FrontierPosition::BeforeFirst),
        Position::AppliedThrough(value) => CommitSequence::new(value)
            .map(FrontierPosition::AppliedThrough)
            .ok_or_else(DurableCodecError::corrupt),
    }
}

fn position_to_proto(value: ProjectionGenerationPosition) -> wire::ProjectionGenerationPositionV1 {
    wire::ProjectionGenerationPositionV1 {
        generation: value.generation().get(),
        frontier: Some(frontier_to_proto(value.frontier())),
    }
}

fn position_from_proto(
    value: wire::ProjectionGenerationPositionV1,
) -> Result<ProjectionGenerationPosition, DurableCodecError> {
    Ok(ProjectionGenerationPosition::new(
        ProjectionGeneration::new(value.generation).ok_or_else(DurableCodecError::corrupt)?,
        frontier_from_proto(require(value.frontier)?)?,
    ))
}

fn failure_to_proto(value: &ProjectionFailureV1) -> wire::ProjectionFailureV1 {
    wire::ProjectionFailureV1 {
        generation: value.generation().get(),
        code: i32::from(value.code().tag()),
        at_sequence: value.at_sequence().map(CommitSequence::get),
    }
}

fn failure_from_proto(
    value: wire::ProjectionFailureV1,
) -> Result<ProjectionFailureV1, DurableCodecError> {
    let code = u8::try_from(value.code)
        .ok()
        .and_then(ProjectionFailureCodeV1::from_tag)
        .filter(|code| *code != ProjectionFailureCodeV1::SourceUnavailable)
        .ok_or_else(DurableCodecError::corrupt)?;
    Ok(ProjectionFailureV1::new(
        ProjectionGeneration::new(value.generation).ok_or_else(DurableCodecError::corrupt)?,
        code,
        value
            .at_sequence
            .map(|value| CommitSequence::new(value).ok_or_else(DurableCodecError::corrupt))
            .transpose()?,
    ))
}

fn failure_v2_to_proto(value: &ProjectionFailureV1) -> wire::ProjectionFailureV2 {
    wire::ProjectionFailureV2 {
        generation: value.generation().get(),
        code: i32::from(value.code().tag()),
        at_sequence: value.at_sequence().map(CommitSequence::get),
    }
}

fn failure_v2_from_proto(
    value: wire::ProjectionFailureV2,
) -> Result<ProjectionFailureV1, DurableCodecError> {
    Ok(ProjectionFailureV1::new(
        ProjectionGeneration::new(value.generation).ok_or_else(DurableCodecError::corrupt)?,
        u8::try_from(value.code)
            .ok()
            .and_then(ProjectionFailureCodeV1::from_tag)
            .ok_or_else(DurableCodecError::corrupt)?,
        value
            .at_sequence
            .map(|value| CommitSequence::new(value).ok_or_else(DurableCodecError::corrupt))
            .transpose()?,
    ))
}

fn state_to_proto(
    value: &StoredProjectionStateV1,
) -> Result<wire::StoredProjectionStateV1, DurableCodecError> {
    Ok(wire::StoredProjectionStateV1 {
        identity: Some(projection_identity_to_proto(value.identity())),
        generation: value.generation().get(),
        canonical_group_values: value
            .group_values()
            .iter()
            .map(|value| encode_canonical_value(value).map_err(|_| DurableCodecError::invariant()))
            .collect::<Result<Vec<_>, _>>()?,
        canonical_measures: encode_canonical_record(value.measures())
            .map_err(|_| DurableCodecError::invariant())?,
        last_changed_sequence: value.last_changed_sequence().get(),
    })
}

fn mean_accumulator_to_proto(
    acc: &ProjectionMeanAccumulatorV1,
) -> wire::ProjectionMeanAccumulatorV1 {
    let (decimal_scale, currency) = match acc.domain() {
        ProjectionMeanDomainV1::I64 | ProjectionMeanDomainV1::U64 => (0, None),
        ProjectionMeanDomainV1::Decimal { scale } => (u32::from(scale), None),
        ProjectionMeanDomainV1::Money { currency, scale } => {
            (u32::from(scale), Some(currency.to_string()))
        }
    };
    wire::ProjectionMeanAccumulatorV1 {
        measure_field_id: acc.measure_field_id().get(),
        domain: acc.domain().wire_tag(),
        decimal_scale,
        currency,
        total_be_signed: acc.total().to_be_signed_bytes().to_vec(),
        count: acc.count(),
    }
}

fn mean_accumulator_from_proto(
    value: wire::ProjectionMeanAccumulatorV1,
) -> Result<ProjectionMeanAccumulatorV1, DurableCodecError> {
    let measure_field_id =
        FieldId::new(value.measure_field_id).ok_or_else(DurableCodecError::corrupt)?;
    let domain = match value.domain {
        1 => {
            if value.decimal_scale != 0 || value.currency.is_some() {
                return Err(DurableCodecError::corrupt());
            }
            ProjectionMeanDomainV1::I64
        }
        2 => {
            if value.decimal_scale != 0 || value.currency.is_some() {
                return Err(DurableCodecError::corrupt());
            }
            ProjectionMeanDomainV1::U64
        }
        5 => {
            if value.currency.is_some() {
                return Err(DurableCodecError::corrupt());
            }
            let scale =
                u8::try_from(value.decimal_scale).map_err(|_| DurableCodecError::corrupt())?;
            ProjectionMeanDomainV1::Decimal { scale }
        }
        6 => {
            let scale =
                u8::try_from(value.decimal_scale).map_err(|_| DurableCodecError::corrupt())?;
            let raw_currency = require(value.currency)?;
            let currency =
                CurrencyCode::new(&raw_currency).map_err(|_| DurableCodecError::corrupt())?;
            ProjectionMeanDomainV1::Money { currency, scale }
        }
        _ => return Err(DurableCodecError::corrupt()),
    };
    let total_bytes: [u8; MEAN_TOTAL_I192_BYTES] = fixed(value.total_be_signed)?;
    let total = MeanTotalI192V1::from_be_signed_bytes(total_bytes);
    storage_result(ProjectionMeanAccumulatorV1::new(
        measure_field_id,
        domain,
        total,
        value.count,
    ))
}

fn structural_state_from_proto_with_means(
    value: wire::StoredProjectionStateV1,
    mean_accumulators: Vec<ProjectionMeanAccumulatorV1>,
) -> Result<StructurallyDecodedProjectionStateV1, DurableCodecError> {
    let group_values = value
        .canonical_group_values
        .into_iter()
        .map(|bytes| {
            let decoded =
                decode_canonical_value(&bytes).map_err(|_| DurableCodecError::corrupt())?;
            if encode_canonical_value(&decoded).map_err(|_| DurableCodecError::corrupt())? != bytes
            {
                return Err(DurableCodecError::corrupt());
            }
            Ok(decoded)
        })
        .collect::<Result<Vec<CanonicalValue>, _>>()?;
    storage_result(
        StructurallyDecodedProjectionStateV1::from_stored_parts_with_mean_accumulators(
            projection_identity_from_proto(require(value.identity)?)?,
            ProjectionGeneration::new(value.generation).ok_or_else(DurableCodecError::corrupt)?,
            group_values,
            canonical_record_from_bytes(&value.canonical_measures)?,
            CommitSequence::new(value.last_changed_sequence)
                .ok_or_else(DurableCodecError::corrupt)?,
            mean_accumulators,
        ),
    )
}

fn structural_state_from_proto(
    value: wire::StoredProjectionStateV1,
) -> Result<StructurallyDecodedProjectionStateV1, DurableCodecError> {
    structural_state_from_proto_with_means(value, Vec::new())
}

fn structural_state_v2_from_proto(
    value: wire::StoredProjectionStateV2,
) -> Result<StructurallyDecodedProjectionStateV1, DurableCodecError> {
    if value.mean_accumulators.is_empty() {
        return Err(DurableCodecError::corrupt());
    }
    let state = require(value.state)?;
    let accumulators = value
        .mean_accumulators
        .into_iter()
        .map(mean_accumulator_from_proto)
        .collect::<Result<Vec<_>, _>>()?;
    structural_state_from_proto_with_means(state, accumulators)
}

/// Encodes one schema-checked projection group-state row.
///
/// Non-mean rows keep the exact frozen `StoredProjectionStateV1` wire record;
/// mean-bearing rows encode as `StoredProjectionStateV2` (`ADR-0360`).
pub fn encode_projection_state_v1(
    value: &StoredProjectionStateV1,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    let base = state_to_proto(value)?;
    if value.mean_accumulators().is_empty() {
        encode_message(STATE, &base)
    } else {
        encode_message(
            STATE_V2,
            &wire::StoredProjectionStateV2 {
                state: Some(base),
                mean_accumulators: value
                    .mean_accumulators()
                    .iter()
                    .map(mean_accumulator_to_proto)
                    .collect(),
            },
        )
    }
}

/// Encodes one structurally decoded projection group-state row.
pub fn encode_projection_state_structural_v1(
    value: &StructurallyDecodedProjectionStateV1,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    let base = wire::StoredProjectionStateV1 {
        identity: Some(projection_identity_to_proto(value.identity())),
        generation: value.generation().get(),
        canonical_group_values: value
            .group_values()
            .iter()
            .map(|value| encode_canonical_value(value).map_err(|_| DurableCodecError::invariant()))
            .collect::<Result<Vec<_>, _>>()?,
        canonical_measures: encode_canonical_record(value.measures())
            .map_err(|_| DurableCodecError::invariant())?,
        last_changed_sequence: value.last_changed_sequence().get(),
    };
    if value.mean_accumulators().is_empty() {
        encode_message(STATE, &base)
    } else {
        encode_message(
            STATE_V2,
            &wire::StoredProjectionStateV2 {
                state: Some(base),
                mean_accumulators: value
                    .mean_accumulators()
                    .iter()
                    .map(mean_accumulator_to_proto)
                    .collect(),
            },
        )
    }
}

/// Structurally decodes one V1 or V2 projection row without claiming schema validity.
pub fn decode_projection_state_structural_v1(
    encoded: &[u8],
) -> Result<EncodedPageItem<StructurallyDecodedProjectionStateV1>, DurableCodecError> {
    let decoded = riffdb_proto::durable::readable_record_registry()
        .decode(encoded)
        .map_err(DurableCodecError::from_decode_envelope)?;
    match decoded.record_type() {
        STATE => decode_message::<wire::StoredProjectionStateV1, _, _>(
            STATE,
            encoded,
            structural_state_from_proto,
        ),
        STATE_V2 => decode_message::<wire::StoredProjectionStateV2, _, _>(
            STATE_V2,
            encoded,
            structural_state_v2_from_proto,
        ),
        _ => Err(DurableCodecError::new(
            super::DurableCodecErrorKind::UnexpectedRecordType,
        )),
    }
}

/// Decodes and validates one projection row against its exact compiled schema.
pub fn decode_projection_state_v1(
    encoded: &[u8],
    schema: &CheckedProjectionSchema,
) -> Result<EncodedPageItem<StoredProjectionStateV1>, DurableCodecError> {
    let (structural, charge) = decode_projection_state_structural_v1(encoded)?.into_parts();
    let checked = structural
        .into_checked(schema)
        .map_err(DurableCodecError::from_storage_value)?;
    Ok(EncodedPageItem::new(checked, charge))
}

/// Encodes one projection application marker.
pub fn encode_projection_apply_v1(
    value: &StoredProjectionApplyV1,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    encode_message(
        APPLY,
        &wire::StoredProjectionApplyV1 {
            identity: Some(projection_identity_to_proto(value.key().identity())),
            generation: value.key().generation().get(),
            commit_sequence: value.key().commit_sequence().get(),
            projection_apply_hash: value.canonical_hash().as_bytes().to_vec(),
        },
    )
}

/// Decodes one projection application marker.
pub fn decode_projection_apply_v1(
    encoded: &[u8],
) -> Result<EncodedPageItem<StoredProjectionApplyV1>, DurableCodecError> {
    decode_message::<wire::StoredProjectionApplyV1, _, _>(APPLY, encoded, |value| {
        Ok(StoredProjectionApplyV1::new(
            ProjectionApplyKey::new(
                projection_identity_from_proto(require(value.identity)?)?,
                ProjectionGeneration::new(value.generation)
                    .ok_or_else(DurableCodecError::corrupt)?,
                CommitSequence::new(value.commit_sequence)
                    .ok_or_else(DurableCodecError::corrupt)?,
            ),
            ProjectionApplyHash::from_bytes(fixed(value.projection_apply_hash)?),
        ))
    })
}

/// Encodes one projection lifecycle and frontier control record.
///
/// Failures other than `SourceUnavailable` keep the exact frozen
/// `StoredProjectionControlV1` wire record; `SourceUnavailable` controls
/// (`ADR-0392` D7) encode as `StoredProjectionControlV2`.
pub fn encode_projection_control_v1(
    value: &StoredProjectionControlV1,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    let uses_v2 = value
        .failure()
        .is_some_and(|failure| failure.code() == ProjectionFailureCodeV1::SourceUnavailable);
    if uses_v2 {
        encode_message(
            CONTROL_V2,
            &wire::StoredProjectionControlV2 {
                identity: Some(projection_identity_to_proto(value.identity())),
                highest_allocated_generation: value.highest_allocated_generation().get(),
                published: value.published().map(position_to_proto),
                candidate: value.candidate().map(position_to_proto),
                published_apply_mode: value
                    .published_apply_mode()
                    .map(|value| i32::from(value.tag())),
                lifecycle: i32::from(value.lifecycle().tag()),
                failure: value.failure().map(failure_v2_to_proto),
            },
        )
    } else {
        encode_message(
            CONTROL,
            &wire::StoredProjectionControlV1 {
                identity: Some(projection_identity_to_proto(value.identity())),
                highest_allocated_generation: value.highest_allocated_generation().get(),
                published: value.published().map(position_to_proto),
                candidate: value.candidate().map(position_to_proto),
                published_apply_mode: value
                    .published_apply_mode()
                    .map(|value| i32::from(value.tag())),
                lifecycle: i32::from(value.lifecycle().tag()),
                failure: value.failure().map(failure_to_proto),
            },
        )
    }
}

/// Decodes one V1 or V2 projection lifecycle and frontier control record.
pub fn decode_projection_control_v1(
    encoded: &[u8],
) -> Result<EncodedPageItem<StoredProjectionControlV1>, DurableCodecError> {
    let decoded = riffdb_proto::durable::readable_record_registry()
        .decode(encoded)
        .map_err(DurableCodecError::from_decode_envelope)?;
    match decoded.record_type() {
        CONTROL => {
            decode_message::<wire::StoredProjectionControlV1, _, _>(CONTROL, encoded, |value| {
                storage_result(StoredProjectionControlV1::new(
                    projection_identity_from_proto(require(value.identity)?)?,
                    ProjectionGeneration::new(value.highest_allocated_generation)
                        .ok_or_else(DurableCodecError::corrupt)?,
                    value.published.map(position_from_proto).transpose()?,
                    value.candidate.map(position_from_proto).transpose()?,
                    value
                        .published_apply_mode
                        .map(|value| {
                            u8::try_from(value)
                                .ok()
                                .and_then(PublishedApplyModeV1::from_tag)
                                .ok_or_else(DurableCodecError::corrupt)
                        })
                        .transpose()?,
                    u8::try_from(value.lifecycle)
                        .ok()
                        .and_then(ProjectionLifecycleV1::from_tag)
                        .ok_or_else(DurableCodecError::corrupt)?,
                    value.failure.map(failure_from_proto).transpose()?,
                ))
            })
        }
        CONTROL_V2 => {
            decode_message::<wire::StoredProjectionControlV2, _, _>(CONTROL_V2, encoded, |value| {
                let failure = value.failure.map(failure_v2_from_proto).transpose()?;
                if failure
                    .as_ref()
                    .is_none_or(|f| f.code() != ProjectionFailureCodeV1::SourceUnavailable)
                {
                    return Err(DurableCodecError::corrupt());
                }
                storage_result(StoredProjectionControlV1::new(
                    projection_identity_from_proto(require(value.identity)?)?,
                    ProjectionGeneration::new(value.highest_allocated_generation)
                        .ok_or_else(DurableCodecError::corrupt)?,
                    value.published.map(position_from_proto).transpose()?,
                    value.candidate.map(position_from_proto).transpose()?,
                    value
                        .published_apply_mode
                        .map(|value| {
                            u8::try_from(value)
                                .ok()
                                .and_then(PublishedApplyModeV1::from_tag)
                                .ok_or_else(DurableCodecError::corrupt)
                        })
                        .transpose()?,
                    u8::try_from(value.lifecycle)
                        .ok()
                        .and_then(ProjectionLifecycleV1::from_tag)
                        .ok_or_else(DurableCodecError::corrupt)?,
                    failure,
                ))
            })
        }
        _ => Err(DurableCodecError::corrupt()),
    }
}
