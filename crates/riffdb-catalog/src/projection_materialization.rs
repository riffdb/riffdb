//! Catalog-resolved, process-local projection event materialization.

#[path = "projection_materialization_capacity.rs"]
mod capacity;

use std::error::Error;
use std::fmt;

use riffdb_contract_ir::{Instruction, ProjectionPlan, RecordSchema, SchemaIr};
use riffdb_storage_api::{DurableKeySchemaBindingV1, ExecutablePlanRef, StoredDurableEventV1};
use riffdb_types::{CanonicalRecord, CanonicalValue, ProjectionIdentity, encode_canonical_record};

use crate::lineage::{LineageMaterializationProof, RecordOwnerV1, WriterRelation};
use crate::materialization::validate_static_value;
use crate::{
    ActiveCatalogSnapshot, CatalogError, CatalogErrorKind, MigrationFinding,
    ValidatedContractBundle, ValidatedMigrationPlan,
};

/// Stable classification for projection event-materialization failures.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ProjectionEventMaterializationErrorKind {
    /// Event, writer, lineage, schema, or proof evidence was inconsistent.
    Integrity,
    /// Proof-authorized normalization exceeded the canonical document ceiling.
    HardLimit,
}

impl ProjectionEventMaterializationErrorKind {
    /// Returns fixed safe text without event, plan, field, or payload details.
    #[must_use]
    pub const fn safe_message(self) -> &'static str {
        match self {
            Self::Integrity => "projection event materialization integrity failure",
            Self::HardLimit => "projection event materialization exceeds the hard limit",
        }
    }
}

/// A typed, redaction-safe projection event-materialization failure.
#[derive(Clone, Eq, PartialEq)]
pub struct ProjectionEventMaterializationError {
    kind: ProjectionEventMaterializationErrorKind,
}

impl ProjectionEventMaterializationError {
    const fn integrity() -> Self {
        Self {
            kind: ProjectionEventMaterializationErrorKind::Integrity,
        }
    }

    const fn hard_limit() -> Self {
        Self {
            kind: ProjectionEventMaterializationErrorKind::HardLimit,
        }
    }

    /// Returns the stable failure classification.
    #[must_use]
    pub const fn kind(&self) -> ProjectionEventMaterializationErrorKind {
        self.kind
    }
}

impl fmt::Debug for ProjectionEventMaterializationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProjectionEventMaterializationError")
            .field("kind", &self.kind)
            .finish()
    }
}

impl fmt::Display for ProjectionEventMaterializationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.kind.safe_message())
    }
}

impl Error for ProjectionEventMaterializationError {}

/// One exact checked projection plan resolved through the active lineage.
#[derive(Clone)]
pub struct ResolvedProjectionPlan {
    identity: ProjectionIdentity,
    plan: ProjectionPlan,
    bundle: ValidatedContractBundle,
    lineage_proof: riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
    projection_ordinal: u16,
}

riffdb_types::inspect_owned_capacity_struct_v1!(ResolvedProjectionPlan {
    owned: [identity, plan, bundle, lineage_proof],
    inline: [projection_ordinal]
});

impl ResolvedProjectionPlan {
    /// Returns the exact lineage, projection ID, and semantic plan hash.
    #[must_use]
    pub const fn identity(&self) -> &ProjectionIdentity {
        &self.identity
    }

    /// Borrows the exact checked projection plan selected by the identity.
    #[must_use]
    pub const fn projection_plan(&self) -> &ProjectionPlan {
        &self.plan
    }

    /// Returns the checked group schema bound to this exact resolved plan.
    pub fn checked_group_schema(
        &self,
    ) -> Result<riffdb_storage_api::CheckedProjectionSchema, CatalogError> {
        self.bundle
            .bundle()
            .bound_projection_group_schema(self.plan.projection_id())
            .map(riffdb_storage_api::CheckedProjectionSchema::new)
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))
    }

    /// Validates one immutable event and exposes only its normalized known fields.
    pub fn materialize_event<'plan, 'event>(
        &'plan self,
        writer: &ExecutablePlanRef,
        event: &'event StoredDurableEventV1,
    ) -> Result<
        ProjectionEventMaterializationView<'plan, 'event>,
        ProjectionEventMaterializationError,
    > {
        let (writer_ordinal, writer_bundle) = self
            .lineage_proof
            .exact_member(writer.contract_version(), writer.contract_bundle_hash())
            .filter(|(_, bundle)| bundle.lineage() == writer.contract_lineage())
            .ok_or_else(ProjectionEventMaterializationError::integrity)?;
        let writer_plan = writer_bundle
            .resolve_plan_with_proof(writer, self.lineage_proof.clone(), writer_ordinal)
            .map_err(|_| ProjectionEventMaterializationError::integrity())?;

        if event.event_type_id() != self.plan.source_event()
            || !writer_plan.plan().instructions().iter().any(|instruction| {
                matches!(
                    instruction,
                    Instruction::EmitEvent(construction)
                        if construction.event_type() == event.event_type_id()
                )
            })
        {
            return Err(ProjectionEventMaterializationError::integrity());
        }

        let writer_schema = writer_bundle
            .bundle()
            .schema()
            .event(event.event_type_id())
            .ok_or_else(ProjectionEventMaterializationError::integrity)?;
        validate_complete_payload(
            writer_bundle.bundle().schema(),
            writer_schema.payload(),
            event.payload(),
        )?;

        let projection_schema = self
            .bundle
            .bundle()
            .schema()
            .event(self.plan.source_event())
            .ok_or_else(ProjectionEventMaterializationError::integrity)?;
        let writer_binding = DurableKeySchemaBindingV1::from_plan(writer);
        let (relation, null_fill) = self
            .lineage_proof
            .writer_materialization(
                RecordOwnerV1::Event(event.event_type_id()),
                &writer_binding,
                self.projection_ordinal,
            )
            .map_err(|_| ProjectionEventMaterializationError::integrity())?;
        if null_fill.as_ref().is_some_and(|mask| {
            !mask.has_canonical_shape(projection_schema.payload().fields().len())
        }) {
            return Err(ProjectionEventMaterializationError::integrity());
        }

        let requested_ids: Vec<riffdb_types::FieldId> = projection_schema
            .payload()
            .fields()
            .iter()
            .map(riffdb_contract_ir::FieldSchema::id)
            .collect();
        let null_fill_ids: Vec<riffdb_types::FieldId> = if relation == WriterRelation::Ancestor {
            projection_schema
                .payload()
                .fields()
                .iter()
                .enumerate()
                .filter(|(position, field)| {
                    null_fill
                        .as_ref()
                        .is_some_and(|mask| mask.allows(*position))
                        && field.value_type().is_optional()
                })
                .map(|(_, field)| field.id())
                .collect()
        } else {
            Vec::new()
        };
        let known_fields = riffdb_query_ir::normalize_absent_fields_v1(
            event.payload().fields(),
            &requested_ids,
            &null_fill_ids,
        )
        .map_err(|_| ProjectionEventMaterializationError::integrity())?;
        for (field, (_, value)) in projection_schema
            .payload()
            .fields()
            .iter()
            .zip(&known_fields)
        {
            validate_static_value(self.bundle.bundle().schema(), field.value_type(), value)
                .map_err(|_| ProjectionEventMaterializationError::integrity())?;
        }

        let known_payload = CanonicalRecord::new(known_fields)
            .map_err(|_| ProjectionEventMaterializationError::integrity())?;
        encode_canonical_record(&known_payload)
            .map_err(|_| ProjectionEventMaterializationError::hard_limit())?;
        Ok(ProjectionEventMaterializationView {
            resolved: self,
            _source_event: event,
            known_payload,
        })
    }
}

impl fmt::Debug for ResolvedProjectionPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedProjectionPlan")
            .field("identity", &"[REDACTED]")
            .field("plan", &"[CHECKED]")
            .field("bundle", &"[CHECKED]")
            .field("lineage_proof", &"[CHECKED]")
            .field("lineage_bundle_count", &self.lineage_proof.bundle_count())
            .field("projection_ordinal", &self.projection_ordinal)
            .finish()
    }
}

/// Move-only process-local view presented to projection expression evaluation.
///
/// The source event borrow privately retains every unknown field unchanged. The
/// only payload accessor returns a distinct record containing fields known to
/// the exact resolved plan plus proof-authorized canonical nulls.
///
/// ```compile_fail
/// use riffdb_catalog::ProjectionEventMaterializationView;
///
/// fn require_clone<T: Clone>() {}
///
/// require_clone::<ProjectionEventMaterializationView<'static, 'static>>();
/// ```
pub struct ProjectionEventMaterializationView<'plan, 'event> {
    resolved: &'plan ResolvedProjectionPlan,
    _source_event: &'event StoredDurableEventV1,
    known_payload: CanonicalRecord,
}

impl ProjectionEventMaterializationView<'_, '_> {
    /// Borrows the exact checked projection plan for this view.
    #[must_use]
    pub const fn projection_plan(&self) -> &ProjectionPlan {
        self.resolved.projection_plan()
    }

    /// Borrows only the normalized fields visible to the resolved plan.
    #[must_use]
    pub const fn known_payload(&self) -> &CanonicalRecord {
        &self.known_payload
    }
}

impl fmt::Debug for ProjectionEventMaterializationView<'_, '_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProjectionEventMaterializationView([REDACTED])")
    }
}

impl ActiveCatalogSnapshot {
    /// Resolves one exact active-lineage projection identity.
    ///
    /// Projection identity intentionally excludes application version. When an
    /// unchanged plan appears in multiple compatible bundles, the latest exact
    /// active-lineage member is selected.
    pub fn resolve_projection(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ResolvedProjectionPlan, CatalogError> {
        resolve_projection_from_lineage(self.lineage_proof(), identity)
    }
}

pub(crate) fn resolve_projection_from_lineage(
    proof: &riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
    identity: &ProjectionIdentity,
) -> Result<ResolvedProjectionPlan, CatalogError> {
    let (projection_ordinal, bundle, plan) = select_projection_from_lineage(proof, identity)?;
    Ok(ResolvedProjectionPlan {
        identity: identity.clone(),
        plan: plan.clone(),
        bundle: bundle.clone(),
        lineage_proof: (proof).clone(),
        projection_ordinal,
    })
}

pub(crate) fn select_projection_from_lineage<'proof>(
    proof: &'proof riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
    identity: &ProjectionIdentity,
) -> Result<(u16, &'proof ValidatedContractBundle, &'proof ProjectionPlan), CatalogError> {
    if identity.contract_lineage() != proof.terminal().lineage() {
        return Err(CatalogError::new(CatalogErrorKind::UnknownExecutablePlan));
    }
    let (index, bundle, plan) = proof
        .bundles()
        .iter()
        .enumerate()
        .rev()
        .find_map(|(index, bundle)| {
            bundle
                .bundle()
                .projection(identity.projection_id())
                .filter(|plan| plan.plan_hash() == identity.plan_hash())
                .map(|plan| (index, bundle, plan))
        })
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
    let projection_ordinal = u16::try_from(index)
        .map_err(|_| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
    Ok((projection_ordinal, bundle, plan))
}

impl ValidatedMigrationPlan {
    /// Resolves one required successor projection without activating its catalog.
    pub fn resolve_candidate_projection(
        &self,
        projection_id: riffdb_types::ProjectionId,
    ) -> Result<ResolvedProjectionPlan, MigrationFinding> {
        if !self.rebuilt_projections().contains(&projection_id) {
            return Err(MigrationFinding::from_stage_error(
                riffdb_storage_api::MigrationStageError::Integrity,
            ));
        }
        let proof = self.candidate_lineage_proof()?;
        let ordinal = u16::try_from(proof.bundle_count().saturating_sub(1)).map_err(|_| {
            MigrationFinding::from_stage_error(riffdb_storage_api::MigrationStageError::Integrity)
        })?;
        let bundle = proof.terminal().clone();
        let plan = bundle
            .bundle()
            .projection(projection_id)
            .ok_or_else(|| {
                MigrationFinding::from_stage_error(
                    riffdb_storage_api::MigrationStageError::Integrity,
                )
            })?
            .clone();
        Ok(ResolvedProjectionPlan {
            identity: ProjectionIdentity::new(
                bundle.lineage().clone(),
                projection_id,
                plan.plan_hash(),
            ),
            plan,
            bundle,
            lineage_proof: proof,
            projection_ordinal: ordinal,
        })
    }
}

fn validate_complete_payload(
    schema: &SchemaIr,
    record_schema: &RecordSchema,
    payload: &CanonicalRecord,
) -> Result<(), ProjectionEventMaterializationError> {
    if record_schema.fields().len() != payload.fields().len() {
        return Err(ProjectionEventMaterializationError::integrity());
    }
    for (schema_field, (field_id, value)) in record_schema.fields().iter().zip(payload.fields()) {
        if schema_field.id() != *field_id {
            return Err(ProjectionEventMaterializationError::integrity());
        }
        validate_static_value(schema, schema_field.value_type(), value)
            .map_err(|_| ProjectionEventMaterializationError::integrity())?;
    }
    Ok(())
}

#[cfg(test)]
mod bootstrap_replay_tests {
    use super::*;

    // req: REP-002, REP-003
    #[test]
    fn projection_replay_uses_latest_exact_plan_in_a_validated_lineage() {
        let source = "contract ReplayVersions version 1 { event Added { group: i64 } projection Totals { source event Added key (group) measure n = count() frontier transactionally_ordered } }";
        let first = ValidatedContractBundle::from_compiler_bundle(
            riffdb_contract_compiler::compile_contract_source(source).unwrap(),
        )
        .unwrap();
        let next = source.replace("version 1", "version 2");
        let second = ValidatedContractBundle::from_compiler_bundle(
            riffdb_contract_compiler::compile_contract_successor(&next, first.bundle()).unwrap(),
        )
        .unwrap();
        let proof = LineageMaterializationProof::from_historical_bundles(
            vec![first.clone(), second.clone()],
            &std::collections::BTreeMap::new(),
            &mut &std::collections::BTreeMap::new(),
        )
        .unwrap();
        for bundle in [&first, &second] {
            let plan = &bundle.bundle().projections()[0];
            let identity = ProjectionIdentity::new(
                bundle.lineage().clone(),
                plan.projection_id(),
                plan.plan_hash(),
            );
            let resolved = resolve_projection_from_lineage(&proof, &identity).unwrap();
            assert_eq!(resolved.projection_plan(), plan);
            assert_eq!(
                resolved.bundle.contract_version(),
                second.contract_version()
            );
            assert_eq!(
                resolved.checked_group_schema().unwrap().identity(),
                &identity
            );
        }
    }
}
