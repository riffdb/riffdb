//! Pure IR-level serving-floor preservation checks across contract and migration transitions.

use crate::{
    AggregateKeyPlan, AggregateSchema, ContractBundle, EntitySchema, EventPartitionSchema,
    IndexSchema, KeySchema, MigrationBundleV1, MigrationStepKindV1, SchemaIr,
};

/// Returns `true` when `migration` contains only Gate A additive / validation
/// steps or Gate B symbolic renames preserving numeric `StableIdentity`, and
/// `false` on any destructive Gate B or Gate C step (`retire`, `replace`,
/// variant-remapping `map enum`, `rekey`, `repartition`, `aggregate` move, or
/// `conflict` domain change).
#[must_use]
pub fn migration_bundle_preserves_serving_floor(migration: &MigrationBundleV1) -> bool {
    migration.steps().iter().all(|step| match step.kind() {
        MigrationStepKindV1::RenameIdentity { .. }
        | MigrationStepKindV1::SetField { .. }
        | MigrationStepKindV1::RequireEntity { .. }
        | MigrationStepKindV1::RebuildIndex { .. }
        | MigrationStepKindV1::ValidateRelationship { .. }
        | MigrationStepKindV1::ValidateUnique { .. }
        | MigrationStepKindV1::ValidateInvariant { .. }
        | MigrationStepKindV1::RebuildProjection { .. } => true,
        MigrationStepKindV1::MapEnum { mappings, .. } => mappings
            .iter()
            .all(|mapping| mapping.from() == mapping.to()),
        MigrationStepKindV1::RetireIdentity { .. }
        | MigrationStepKindV1::ReplaceField { .. }
        | MigrationStepKindV1::RekeyEntity { .. }
        | MigrationStepKindV1::AcknowledgeRepartition { .. }
        | MigrationStepKindV1::AcknowledgeAggregate { .. }
        | MigrationStepKindV1::AcknowledgeConflict { .. }
        | MigrationStepKindV1::AcknowledgeRole { .. }
        | MigrationStepKindV1::AcknowledgeRowPolicy { .. } => false,
    })
}

/// Returns `true` when advancing `parent -> candidate` (optionally with
/// `migration`) preserves `v_floor` across `Compatible`, `RequiresExplicitVersion`,
/// Gate A additive migrations, and Gate B symbolic renames preserving numeric
/// `StableIdentity`, and `false` on destructive Gate B/C steps.
#[must_use]
pub fn contract_transition_preserves_serving_floor(
    parent: &ContractBundle,
    candidate: &ContractBundle,
    migration: Option<&MigrationBundleV1>,
) -> bool {
    if migration.is_some_and(|bundle| !migration_bundle_preserves_serving_floor(bundle)) {
        return false;
    }
    let Some(parent_ref) = candidate.parent() else {
        return false;
    };
    if parent.lineage() != candidate.lineage()
        || parent_ref.contract_version() != parent.contract_version()
        || parent_ref.bundle_hash() != parent.bundle_hash()
        || candidate.contract_version() <= parent.contract_version()
    {
        return false;
    }

    let parent_schema = parent.schema();
    let candidate_schema = candidate.schema();

    // Row-level security policies must remain identical across an open serving window
    // so older clients never evaluate under stale row-policy obligations.
    if parent.row_policies() != candidate.row_policies() {
        return false;
    }

    // Every existing enum and enum variant ID must remain present (no retire or
    // variant-collapsing `map enum`; pure Gate B symbolic renames preserve IDs).
    for old_enum in parent_schema.enums() {
        let Some(next_enum) = candidate_schema.enumeration(old_enum.id()) else {
            return false;
        };
        for old_variant in old_enum.variants() {
            if !next_enum
                .variants()
                .iter()
                .any(|variant| variant.id() == old_variant.id())
            {
                return false;
            }
        }
    }

    // Every existing entity, its primary-key layout, its aggregate ownership,
    // and every existing field ID + ValueType + secret visibility must remain intact.
    for old_entity in parent_schema.entities() {
        let Some(next_entity) = candidate_schema.entity(old_entity.id()) else {
            return false;
        };
        if !entity_key_layout_compatible(old_entity, next_entity) {
            return false;
        }
        if parent_schema
            .aggregate_for_entity(old_entity.id())
            .map(AggregateSchema::id)
            != candidate_schema
                .aggregate_for_entity(old_entity.id())
                .map(AggregateSchema::id)
        {
            return false;
        }
        for old_field in old_entity.record().fields() {
            let Some(next_field) = next_entity.record().field(old_field.id()) else {
                return false;
            };
            if old_field.value_type() != next_field.value_type()
                || parent_schema.is_secret_field(old_entity.id(), old_field.id())
                    != candidate_schema.is_secret_field(old_entity.id(), old_field.id())
            {
                return false;
            }
        }
        for old_index in old_entity.indexes() {
            let Some(next_index) = next_entity
                .indexes()
                .iter()
                .find(|candidate_index| candidate_index.id() == old_index.id())
            else {
                return false;
            };
            if !index_key_layout_compatible(
                parent_schema,
                old_entity,
                old_index,
                candidate_schema,
                next_entity,
                next_index,
            ) || !index_cover_superset_compatible(old_entity, old_index, next_entity, next_index)
            {
                return false;
            }
        }
    }

    // Every existing aggregate must preserve root, existing children, partition
    // derivation, and conflict derivation (no repartition or conflict change).
    for old_aggregate in parent_schema.aggregates() {
        let Some(next_aggregate) = candidate_schema.aggregate(old_aggregate.id()) else {
            return false;
        };
        if old_aggregate.root() != next_aggregate.root()
            || old_aggregate
                .children()
                .iter()
                .any(|child| !next_aggregate.children().contains(child))
            || !aggregate_keys_compatible(old_aggregate.keys(), next_aggregate.keys())
        {
            return false;
        }
    }

    // Every existing event and payload field ID + ValueType must remain intact.
    for old_event in parent_schema.events() {
        let Some(next_event) = candidate_schema.event(old_event.id()) else {
            return false;
        };
        if !event_partition_compatible(old_event.partition(), next_event.partition())
            || old_event.policy_anchor() != next_event.policy_anchor()
        {
            return false;
        }
        for old_field in old_event.payload().fields() {
            let Some(next_field) = next_event.payload().field(old_field.id()) else {
                return false;
            };
            if old_field.value_type() != next_field.value_type() {
                return false;
            }
        }
    }

    // Every existing application command and declared outcome ID + field types
    // must remain intact (no retired command/outcome or incompatible input/outcome).
    for old_command in parent.commands() {
        if old_command.is_reimport() {
            continue;
        }
        let Some(next_command) = candidate.command(old_command.command_id()) else {
            return false;
        };
        if next_command.is_reimport()
            || old_command.idempotency_input() != next_command.idempotency_input()
            || old_command.success_outcome() != next_command.success_outcome()
            || old_command.required_capability() != next_command.required_capability()
        {
            return false;
        }
        for old_input in old_command.input().record().fields() {
            let Some(next_input) = next_command.input().record().field(old_input.id()) else {
                return false;
            };
            if old_input.value_type() != next_input.value_type() {
                return false;
            }
        }
        for old_outcome in old_command.outcomes() {
            let Some(next_outcome) = next_command
                .outcomes()
                .iter()
                .find(|outcome| outcome.id() == old_outcome.id())
            else {
                return false;
            };
            for old_field in old_outcome.payload().fields() {
                let Some(next_field) = next_outcome.payload().field(old_field.id()) else {
                    return false;
                };
                if old_field.value_type() != next_field.value_type() {
                    return false;
                }
            }
        }
    }

    // Every existing projection ID and its group/measure layout must remain intact
    // (replacement projections allocate a new ID and retire the old ID -> false).
    let next_projections = candidate.projections();
    for old_projection in parent.projections() {
        let Some(next_projection) = next_projections
            .iter()
            .find(|projection| projection.projection_id() == old_projection.projection_id())
        else {
            return false;
        };
        let old_group = old_projection.group_schema();
        let next_group = next_projection.group_schema();
        if old_group.codec_version() != next_group.codec_version()
            || old_group.group_components().len() != next_group.group_components().len()
            || old_group
                .group_components()
                .iter()
                .zip(next_group.group_components())
                .any(|(left, right)| {
                    left.value_type() != right.value_type()
                        || left.maximum_framed_bytes() != right.maximum_framed_bytes()
                        || left
                            .enum_variants()
                            .iter()
                            .any(|variant| !right.enum_variants().contains(variant))
                })
        {
            return false;
        }
        for old_measure in old_group.measures().fields() {
            let Some(next_measure) = next_group.measures().field(old_measure.id()) else {
                return false;
            };
            if old_measure.value_type() != next_measure.value_type() {
                return false;
            }
        }
    }

    true
}

/// Returns `true` when `old` and `next` have identical durable primary-key layouts.
#[must_use]
pub fn entity_key_layout_compatible(old: &EntitySchema, next: &EntitySchema) -> bool {
    old.primary_key_fields() == next.primary_key_fields()
        && key_schema_layout_compatible(old.primary_key(), next.primary_key())
}

/// Returns `true` when `old_index` and `next_index` have byte-compatible physical
/// index key layouts, entity primary-key layouts, and partition derivations.
#[must_use]
pub fn index_key_layout_compatible(
    old_schema: &SchemaIr,
    old_entity: &EntitySchema,
    old_index: &IndexSchema,
    next_schema: &SchemaIr,
    next_entity: &EntitySchema,
    next_index: &IndexSchema,
) -> bool {
    if old_entity.id() != next_entity.id()
        || old_index.id() != next_index.id()
        || !entity_key_layout_compatible(old_entity, next_entity)
        || old_index.fields() != next_index.fields()
        || old_index.encodings() != next_index.encodings()
        || !key_schema_layout_compatible(old_index.key_schema(), next_index.key_schema())
    {
        return false;
    }
    match (
        old_schema.aggregate_for_entity(old_entity.id()),
        next_schema.aggregate_for_entity(next_entity.id()),
    ) {
        (None, None) => true,
        (Some(old_agg), Some(next_agg)) => {
            old_agg.id() == next_agg.id()
                && old_agg.root() == next_agg.root()
                && aggregate_keys_compatible(old_agg.keys(), next_agg.keys())
                && old_schema.partition_route_fields(old_entity.id()).ok()
                    == next_schema.partition_route_fields(next_entity.id()).ok()
        }
        _ => false,
    }
}

/// Returns `true` when `next_index` covers a type-compatible superset of
/// `old_index.cover_fields()`.
#[must_use]
pub fn index_cover_superset_compatible(
    old_entity: &EntitySchema,
    old_index: &IndexSchema,
    next_entity: &EntitySchema,
    next_index: &IndexSchema,
) -> bool {
    for field_id in old_index.cover_fields() {
        if !next_index.cover_fields().contains(field_id) {
            return false;
        }
        let Some(old_field) = old_entity.record().field(*field_id) else {
            return false;
        };
        let Some(next_field) = next_entity.record().field(*field_id) else {
            return false;
        };
        if old_field.value_type() != next_field.value_type() {
            return false;
        }
    }
    true
}

/// Returns `true` when `old` and `next` produce byte-compatible durable keys.
#[must_use]
pub fn key_schema_layout_compatible(old: &KeySchema, next: &KeySchema) -> bool {
    if old.purpose() != next.purpose()
        || old.codec_version() != next.codec_version()
        || old.maximum_encoded_bytes() != next.maximum_encoded_bytes()
        || old.components().len() != next.components().len()
    {
        return false;
    }
    for (left, right) in old.components().iter().zip(next.components()) {
        if left.value_type() != right.value_type()
            || left.codec() != right.codec()
            || left.maximum_payload_bytes() != right.maximum_payload_bytes()
            || left
                .enum_variants()
                .iter()
                .any(|variant| !right.enum_variants().contains(variant))
        {
            return false;
        }
    }
    match (old.entity_key_schema(), next.entity_key_schema()) {
        (None, None) => true,
        (Some(left), Some(right)) => key_schema_layout_compatible(left, right),
        _ => false,
    }
}

fn aggregate_keys_compatible(old: &AggregateKeyPlan, next: &AggregateKeyPlan) -> bool {
    key_schema_layout_compatible(old.partition_schema(), next.partition_schema())
        && key_schema_layout_compatible(old.conflict_schema(), next.conflict_schema())
        && old.expressions() == next.expressions()
        && old.partition_expression() == next.partition_expression()
        && old.conflict_expressions() == next.conflict_expressions()
}

fn event_partition_compatible(
    old: Option<&EventPartitionSchema>,
    next: Option<&EventPartitionSchema>,
) -> bool {
    match (old, next) {
        (None, None | Some(_)) => true,
        (Some(_), None) => false,
        (Some(left), Some(right)) => {
            left.fields() == right.fields()
                && key_schema_layout_compatible(left.key_schema(), right.key_schema())
        }
    }
}
