//! Compiler-synthesized forward entity and command shims (`ForwardEntityShimV1` / `ForwardCommandShimV1`).

use std::collections::BTreeMap;
use std::fmt;

pub use riffdb_contract_ir::migration_bundle_preserves_serving_floor;
use riffdb_contract_ir::{
    CommandPlan, ExprId, ExpressionArena, MigrationBundleV1, MigrationStepKindV1,
};
use riffdb_invariant::{
    EvaluationError, ExpressionValueSource, evaluate_expression, evaluate_predicate,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, DeclaredOutcome, DurableKeySchemaBindingV1, EntityMutation,
    EntityPostImage, EvaluatedCommand, EvaluationBudget, StorageValueError, StoredEntityRecordV1,
};
use riffdb_types::{CanonicalRecord, CanonicalValue, ContractVersion, EntityTypeId, FieldId};

use crate::{
    CatalogError, CatalogErrorKind, ValidatedContractBundle, transition_preserves_serving_floor,
};

/// Closed deterministic or structural failure while applying a forward shim.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ForwardShimError {
    /// A `.riffm` `RequireEntity` predicate rejected the row.
    PredicateRejected,
    /// Checked arithmetic overflowed or divided by zero in a `.riffm` expression.
    Arithmetic,
    /// Post-image or evaluation semantic byte budget was exceeded.
    LimitExceeded,
    /// Schema or mutation shape violated a catalog invariant.
    Integrity,
}

/// One row-local checked expression retained inside a forward entity shim.
#[derive(Clone, Eq, PartialEq)]
pub struct ForwardShimExpressionV1 {
    arena: ExpressionArena,
    result: ExprId,
}

impl ForwardShimExpressionV1 {
    /// Retains one checked expression arena and result node ID.
    #[must_use]
    pub const fn new(arena: ExpressionArena, result: ExprId) -> Self {
        Self { arena, result }
    }
}

impl fmt::Debug for ForwardShimExpressionV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ForwardShimExpressionV1([CHECKED])")
    }
}

/// One entity's deterministic forward row lift across one `v_k -> v_{k+1}` hop.
#[derive(Clone, Eq, PartialEq)]
pub struct ForwardEntityShimV1 {
    entity: EntityTypeId,
    target_version: ContractVersion,
    requirements: Vec<ForwardShimExpressionV1>,
    set_fields: Vec<(FieldId, ForwardShimExpressionV1)>,
    null_fill_fields: Vec<FieldId>,
}

impl ForwardEntityShimV1 {
    /// Target entity identifier.
    #[must_use]
    pub const fn entity(&self) -> EntityTypeId {
        self.entity
    }

    /// Successor contract version produced by this hop.
    #[must_use]
    pub const fn target_version(&self) -> ContractVersion {
        self.target_version
    }

    fn apply_to_fields(
        &self,
        fields: &mut BTreeMap<FieldId, CanonicalValue>,
        enforce_requirements: bool,
    ) -> Result<(), ForwardShimError> {
        let snapshot = CanonicalRecord::new(
            fields
                .iter()
                .map(|(field, value)| (*field, value.clone()))
                .collect(),
        )
        .map_err(|_| ForwardShimError::Integrity)?;
        let values = ShimRowValues { row: &snapshot };

        if enforce_requirements {
            for requirement in &self.requirements {
                match evaluate_predicate(&requirement.arena, requirement.result, &values) {
                    Ok(true) => {}
                    Ok(false) => {
                        return Err(ForwardShimError::PredicateRejected);
                    }
                    Err(EvaluationError::Arithmetic) => {
                        return Err(ForwardShimError::Arithmetic);
                    }
                    Err(EvaluationError::Integrity | EvaluationError::InvalidInput) => {
                        return Err(ForwardShimError::Integrity);
                    }
                }
            }
        }

        for (field_id, expression) in &self.set_fields {
            if !fields.contains_key(field_id) {
                let value = match evaluate_expression(&expression.arena, expression.result, &values)
                {
                    Ok(value) => value,
                    Err(EvaluationError::Arithmetic) => {
                        return Err(ForwardShimError::Arithmetic);
                    }
                    Err(EvaluationError::Integrity | EvaluationError::InvalidInput) => {
                        return Err(ForwardShimError::Integrity);
                    }
                };
                fields.insert(*field_id, value);
            }
        }

        for field_id in &self.null_fill_fields {
            fields.entry(*field_id).or_insert(CanonicalValue::Null);
        }
        Ok(())
    }
}

impl fmt::Debug for ForwardEntityShimV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ForwardEntityShimV1")
            .field("entity", &self.entity)
            .field("target_version", &self.target_version)
            .finish()
    }
}

/// Complete entity shim table for one `v_k -> v_{k+1}` serving-window hop.
#[derive(Clone, Eq, PartialEq)]
pub struct ForwardStepTableV1 {
    source_version: ContractVersion,
    target_version: ContractVersion,
    entities: BTreeMap<EntityTypeId, ForwardEntityShimV1>,
}

impl ForwardStepTableV1 {
    /// Synthesizes one hop's forward entity shims when `parent -> candidate`
    /// preserves the serving floor and every newly added required field has a
    /// retained `.riffm` `SetField` transform.
    #[must_use]
    pub fn from_hop(
        parent: &ValidatedContractBundle,
        candidate: &ValidatedContractBundle,
        migration: Option<&MigrationBundleV1>,
    ) -> Option<Self> {
        if !transition_preserves_serving_floor(parent, candidate) {
            return None;
        }
        if let Some(migration) = migration
            && (migration.lineage() != parent.lineage()
                || migration.parent_version() != parent.contract_version()
                || migration.parent_bundle_hash() != parent.bundle_hash()
                || migration.candidate_version() != candidate.contract_version()
                || migration.candidate_bundle_hash() != candidate.bundle_hash()
                || !migration_bundle_preserves_serving_floor(migration))
        {
            return None;
        }

        let mut requirements_by_entity: BTreeMap<EntityTypeId, Vec<ForwardShimExpressionV1>> =
            BTreeMap::new();
        let mut set_fields_by_entity: BTreeMap<
            EntityTypeId,
            Vec<(FieldId, ForwardShimExpressionV1)>,
        > = BTreeMap::new();

        if let Some(migration) = migration {
            for step in migration.steps() {
                match step.kind() {
                    MigrationStepKindV1::RequireEntity { entity, predicate } => {
                        requirements_by_entity.entry(*entity).or_default().push(
                            ForwardShimExpressionV1::new(
                                predicate.arena().clone(),
                                predicate.result(),
                            ),
                        );
                    }
                    MigrationStepKindV1::SetField {
                        entity,
                        field,
                        expression,
                    } => {
                        set_fields_by_entity.entry(*entity).or_default().push((
                            *field,
                            ForwardShimExpressionV1::new(
                                expression.arena().clone(),
                                expression.result(),
                            ),
                        ));
                    }
                    _ => {}
                }
            }
        }

        let parent_schema = parent.bundle().schema();
        let candidate_schema = candidate.bundle().schema();
        let mut entities = BTreeMap::new();
        for old_entity in parent_schema.entities() {
            let next_entity = candidate_schema.entity(old_entity.id())?;
            let requirements = requirements_by_entity
                .remove(&old_entity.id())
                .unwrap_or_default();
            let set_fields = set_fields_by_entity
                .remove(&old_entity.id())
                .unwrap_or_default();
            let mut null_fill_fields = Vec::new();
            for next_field in next_entity.record().fields() {
                if old_entity.record().field(next_field.id()).is_some()
                    || set_fields
                        .iter()
                        .any(|(set_id, _)| *set_id == next_field.id())
                {
                    continue;
                }
                if !next_field.value_type().is_optional() {
                    return None;
                }
                null_fill_fields.push(next_field.id());
            }
            entities.insert(
                old_entity.id(),
                ForwardEntityShimV1 {
                    entity: old_entity.id(),
                    target_version: candidate.contract_version(),
                    requirements,
                    set_fields,
                    null_fill_fields,
                },
            );
        }

        Some(Self {
            source_version: parent.contract_version(),
            target_version: candidate.contract_version(),
            entities,
        })
    }

    /// Target contract version produced by this hop.
    #[must_use]
    pub const fn target_version(&self) -> ContractVersion {
        self.target_version
    }

    /// Borrows the forward entity shim for `entity` in this hop, if present.
    #[must_use]
    pub fn entity(&self, entity: EntityTypeId) -> Option<&ForwardEntityShimV1> {
        self.entities.get(&entity)
    }
}

impl fmt::Debug for ForwardStepTableV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ForwardStepTableV1")
            .field("source_version", &self.source_version)
            .field("target_version", &self.target_version)
            .field("entity_count", &self.entities.len())
            .finish()
    }
}

/// Composed `v_old -> ... -> v_active` forward command shim chain.
#[derive(Clone, Eq, PartialEq)]
pub struct ForwardCommandShimV1 {
    executing_version: ContractVersion,
    active_pointer: ActiveCatalogPointerV1,
    hops: Vec<ForwardStepTableV1>,
    lifecycle: riffdb_types::OwnedCapacityLifecycleV1,
}

impl ForwardCommandShimV1 {
    /// Constructs a composed forward command shim over `1..=7` consecutive hops.
    #[must_use]
    pub fn new(
        executing_version: ContractVersion,
        active_binding: DurableKeySchemaBindingV1,
        hops: Vec<ForwardStepTableV1>,
    ) -> Self {
        Self {
            executing_version,
            active_pointer: ActiveCatalogPointerV1::new(
                active_binding.lineage().clone(),
                active_binding.contract_version(),
                active_binding.bundle_hash(),
            ),
            hops,
            lifecycle: riffdb_types::OwnedCapacityLifecycleV1::default(),
        }
    }

    /// Executing predecessor contract version (`v_old`).
    #[must_use]
    pub const fn executing_version(&self) -> ContractVersion {
        self.executing_version
    }

    /// Active target schema binding (`v_active`).
    #[must_use]
    pub fn active_binding(&self) -> DurableKeySchemaBindingV1 {
        DurableKeySchemaBindingV1::new(
            self.active_pointer.lineage().clone(),
            self.active_pointer.contract_version(),
            self.active_pointer.bundle_hash(),
        )
    }

    /// Consecutive hop tables in ascending version order.
    #[must_use]
    pub fn hops(&self) -> &[ForwardStepTableV1] {
        &self.hops
    }

    /// Lifts every entity post-image in `evaluated` from `v_old` to `v_active`,
    /// preserving any unknown `v_active` fields carried from mutated rows while
    /// populating newly added optional (`Null`) and `.riffm` `SetField` fields.
    pub fn apply_to_evaluated(
        &self,
        active_bundle: &ValidatedContractBundle,
        evaluated: EvaluatedCommand,
        budget: EvaluationBudget,
    ) -> Result<EvaluatedCommand, ForwardShimError> {
        if evaluated.mutations().is_empty() {
            return evaluated
                .with_shimmed_post_images(self.active_binding(), Vec::new(), budget)
                .map_err(map_storage_value_error);
        }
        let active_schema = active_bundle.bundle().schema();
        let mut shimmed_mutations = Vec::with_capacity(evaluated.mutations().len());
        for mutation in evaluated.mutations() {
            let entity_id = mutation.target().entity_type_id();
            let active_entity = active_schema
                .entity(entity_id)
                .ok_or(ForwardShimError::Integrity)?;
            let enforce_requirements = !mutation.is_delete();
            let mut fields: BTreeMap<FieldId, CanonicalValue> = mutation
                .post_image()
                .fields()
                .fields()
                .iter()
                .cloned()
                .collect();
            for hop in &self.hops {
                let step = hop.entity(entity_id).ok_or(ForwardShimError::Integrity)?;
                step.apply_to_fields(&mut fields, enforce_requirements)?;
            }
            let record = CanonicalRecord::new(fields.into_iter().collect())
                .map_err(|_| ForwardShimError::Integrity)?;
            crate::command_prefix_entity::validate_fields(
                active_schema,
                active_entity.record(),
                &record,
            )
            .map_err(|_| ForwardShimError::Integrity)?;
            let post_image = EntityPostImage::new(
                mutation.target().clone(),
                self.active_pointer.contract_version(),
                record,
            )
            .map_err(map_storage_value_error)?;
            let shimmed = match mutation {
                EntityMutation::Create(_) => EntityMutation::Create(post_image),
                EntityMutation::Replace {
                    expected_version, ..
                } => EntityMutation::Replace {
                    expected_version: *expected_version,
                    post_image,
                },
                EntityMutation::Delete {
                    expected_version, ..
                } => EntityMutation::Delete {
                    expected_version: *expected_version,
                    prior_image: post_image,
                },
            };
            shimmed_mutations.push(shimmed);
        }
        evaluated
            .with_shimmed_post_images(self.active_binding(), shimmed_mutations, budget)
            .map_err(map_storage_value_error)
    }

    /// Normalizes a historical stored entity record up to `v_active`'s field set
    /// so `v_active` index derivation can compare old and new index keys/covers.
    pub fn normalize_stored_record_to_active(
        &self,
        active_bundle: &ValidatedContractBundle,
        record: &StoredEntityRecordV1,
    ) -> Result<StoredEntityRecordV1, ForwardShimError> {
        if record.written_by_contract() == self.active_pointer.contract_version() {
            return Ok(record.clone());
        }
        let entity_id = record.target().entity_type_id();
        let active_schema = active_bundle.bundle().schema();
        let active_entity = active_schema
            .entity(entity_id)
            .ok_or(ForwardShimError::Integrity)?;
        let mut fields: BTreeMap<FieldId, CanonicalValue> =
            record.fields().fields().iter().cloned().collect();
        for hop in &self.hops {
            if hop.target_version <= record.written_by_contract() {
                continue;
            }
            if let Some(step) = hop.entity(entity_id) {
                step.apply_to_fields(&mut fields, false)?;
            }
        }
        let present: Vec<(FieldId, CanonicalValue)> = fields.into_iter().collect();
        let requested: Vec<FieldId> = active_entity
            .record()
            .fields()
            .iter()
            .map(|declared| declared.id())
            .collect();
        let null_fill: Vec<FieldId> = active_entity
            .record()
            .fields()
            .iter()
            .filter(|declared| declared.value_type().is_optional())
            .map(|declared| declared.id())
            .collect();
        let normalized =
            riffdb_query_ir::normalize_absent_fields_record_v1(&present, &requested, &null_fill)
                .map_err(|_| ForwardShimError::Integrity)?;
        crate::command_prefix_entity::validate_fields(
            active_schema,
            active_entity.record(),
            &normalized,
        )
        .map_err(|_| ForwardShimError::Integrity)?;
        StoredEntityRecordV1::new(
            record.target().clone(),
            record.entity_version(),
            record.written_by_contract(),
            record.schema_binding().clone(),
            normalized,
        )
        .map_err(map_storage_value_error)
    }
}

impl fmt::Debug for ForwardCommandShimV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ForwardCommandShimV1")
            .field("executing_version", &self.executing_version)
            .field("hop_count", &self.hops.len())
            .finish()
    }
}

/// Projects a `DeclaredOutcome` produced under `source_plan` to `target_plan`'s
/// `OutcomeSchema` by numeric `StableIdentity` (`OutcomeId` and `FieldId`),
/// null-filling newly added optional fields, applying `forward_shim` when lifting
/// nested entity records to a newer caller, and omitting fields unknown to an
/// older caller.
pub fn project_declared_outcome(
    target_bundle: &ValidatedContractBundle,
    source_plan: &CommandPlan,
    target_plan: &CommandPlan,
    forward_shim: Option<&ForwardCommandShimV1>,
    outcome: &DeclaredOutcome,
) -> Result<DeclaredOutcome, CatalogError> {
    if source_plan.plan_hash() == target_plan.plan_hash() {
        return Ok(outcome.clone());
    }
    let target_outcome = target_plan
        .outcomes()
        .iter()
        .find(|candidate| candidate.id() == outcome.outcome_id())
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
    let record = project_record_to_schema(
        target_bundle.bundle().schema(),
        target_outcome.payload(),
        None,
        forward_shim,
        outcome.value(),
    )?;
    DeclaredOutcome::new(outcome.outcome_id(), record)
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))
}

fn project_record_to_schema(
    target_schema: &riffdb_contract_ir::SchemaIr,
    declared_record: &riffdb_contract_ir::RecordSchema,
    entity_context: Option<EntityTypeId>,
    forward_shim: Option<&ForwardCommandShimV1>,
    source_record: &CanonicalRecord,
) -> Result<CanonicalRecord, CatalogError> {
    let mut source_fields: BTreeMap<FieldId, CanonicalValue> =
        source_record.fields().iter().cloned().collect();
    if let (Some(entity_id), Some(shim)) = (entity_context, forward_shim) {
        for hop in &shim.hops {
            if let Some(step) = hop.entity(entity_id) {
                step.apply_to_fields(&mut source_fields, false)
                    .map_err(|_| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
            }
        }
    }
    let mut projected = Vec::with_capacity(declared_record.fields().len());
    for declared in declared_record.fields() {
        if let Some(value) = source_fields.remove(&declared.id()) {
            let projected_value =
                project_value_to_type(target_schema, declared.value_type(), forward_shim, value)?;
            projected.push((declared.id(), projected_value));
        } else if declared.value_type().is_optional() {
            projected.push((declared.id(), CanonicalValue::Null));
        } else {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        }
    }
    CanonicalRecord::new(projected).map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))
}

fn project_value_to_type(
    target_schema: &riffdb_contract_ir::SchemaIr,
    value_type: &riffdb_contract_ir::ValueType,
    forward_shim: Option<&ForwardCommandShimV1>,
    value: CanonicalValue,
) -> Result<CanonicalValue, CatalogError> {
    if matches!(value, CanonicalValue::Null) {
        return Ok(CanonicalValue::Null);
    }
    if let Some(inner) = value_type.optional_inner() {
        return project_value_to_type(target_schema, inner, forward_shim, value);
    }
    if let Some((element_type, _)) = value_type.list_parts() {
        let CanonicalValue::List(list) = value else {
            return Err(CatalogError::new(CatalogErrorKind::InvalidBundle));
        };
        let mut projected_items = Vec::with_capacity(list.len());
        for item in list.values() {
            projected_items.push(project_value_to_type(
                target_schema,
                element_type,
                forward_shim,
                item.clone(),
            )?);
        }
        let list = riffdb_types::CanonicalList::new(projected_items)
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
        return Ok(CanonicalValue::List(list));
    }
    if let Some(record_ref) = value_type.record_ref() {
        let CanonicalValue::Record(nested) = value else {
            return Err(CatalogError::new(CatalogErrorKind::InvalidBundle));
        };
        let (declared, entity_ctx) = match record_ref {
            riffdb_contract_ir::RecordTypeRef::Entity(id) => (
                target_schema
                    .entity(*id)
                    .map(riffdb_contract_ir::EntitySchema::record)
                    .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?,
                Some(*id),
            ),
            riffdb_contract_ir::RecordTypeRef::Event(id) => (
                target_schema
                    .event(*id)
                    .map(riffdb_contract_ir::EventSchema::payload)
                    .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?,
                None,
            ),
            riffdb_contract_ir::RecordTypeRef::CommandInput(_)
            | riffdb_contract_ir::RecordTypeRef::CommandOutcome { .. }
            | riffdb_contract_ir::RecordTypeRef::ProjectionResult(_) => {
                return Err(CatalogError::new(CatalogErrorKind::InvalidBundle));
            }
        };
        let projected_nested =
            project_record_to_schema(target_schema, declared, entity_ctx, forward_shim, &nested)?;
        return Ok(CanonicalValue::Record(projected_nested));
    }
    Ok(value)
}

fn map_storage_value_error(error: StorageValueError) -> ForwardShimError {
    match error {
        StorageValueError::LimitExceeded | StorageValueError::SizeOverflow => {
            ForwardShimError::LimitExceeded
        }
        _ => ForwardShimError::Integrity,
    }
}

struct ShimRowValues<'a> {
    row: &'a CanonicalRecord,
}

impl ExpressionValueSource for ShimRowValues<'_> {
    fn schema_field(&self, _entity_type: EntityTypeId, field: FieldId) -> Option<CanonicalValue> {
        self.row
            .fields()
            .binary_search_by_key(&field, |(id, _)| *id)
            .ok()
            .map(|index| self.row.fields()[index].1.clone())
    }
}

riffdb_types::inspect_owned_capacity_struct_v1!(ForwardShimExpressionV1 {
    owned: [arena],
    inline: [result]
});
riffdb_types::inspect_owned_capacity_struct_v1!(ForwardEntityShimV1 {
    owned: [requirements, set_fields, null_fill_fields],
    inline: [entity, target_version]
});
riffdb_types::inspect_owned_capacity_struct_v1!(ForwardStepTableV1 {
    owned: [entities],
    inline: [source_version, target_version]
});
riffdb_types::inspect_owned_capacity_struct_v1!(ForwardCommandShimV1 {
    owned: [active_pointer, hops],
    inline: [executing_version],
    lifecycle: lifecycle
});
