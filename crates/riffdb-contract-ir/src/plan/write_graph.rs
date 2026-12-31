//! Constant-literal and collection-element field byte accounting for static
//! command write-graph and collection-graph budgets (`ADR-0039`, `ADR-0448`).

use std::collections::BTreeMap;

use riffdb_types::FieldId;

use super::{
    BindingMode, BindingPlan, Instruction, checked_index_derivation_add, maximum_typed_value_bytes,
};
use crate::{
    EntitySchema, ExprId, ExpressionArena, ExpressionKind, IrValidationError, RecordSchema,
    SchemaIr,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum AggregateElementSource {
    Whole,
    Field(FieldId),
}

pub(super) fn direct_aggregate_source(
    expressions: &ExpressionArena,
    expression: ExprId,
) -> Option<AggregateElementSource> {
    match expressions.get(expression)?.kind() {
        ExpressionKind::CollectionElement => Some(AggregateElementSource::Whole),
        ExpressionKind::CollectionElementField(field) => {
            Some(AggregateElementSource::Field(*field))
        }
        _ => None,
    }
}

pub(super) fn direct_constant_bytes(
    expressions: &ExpressionArena,
    expression: ExprId,
) -> Result<Option<usize>, IrValidationError> {
    match expressions
        .get(expression)
        .map(crate::TypedExpression::kind)
    {
        Some(ExpressionKind::Constant(value)) => riffdb_types::canonical_value_encoded_len(value)
            .map(Some)
            .map_err(|_| IrValidationError::SizeOverflow {
                kind: "command write graph constant",
            }),
        _ => Ok(None),
    }
}

pub(super) fn binding_field_expression_maps(
    entity: &EntitySchema,
    binding: &BindingPlan,
    instructions: &[Instruction],
    include_initializer_for_aggregate: bool,
) -> (BTreeMap<FieldId, ExprId>, BTreeMap<FieldId, ExprId>) {
    let mut expressions_by_field = entity
        .primary_key_fields()
        .iter()
        .copied()
        .zip(binding.key_expressions().iter().copied())
        .collect::<BTreeMap<_, _>>();
    let mut unconditional = expressions_by_field.clone();
    if include_initializer_for_aggregate {
        expressions_by_field.extend(
            binding
                .initializer()
                .iter()
                .map(|field| (field.field_id(), field.expression())),
        );
    }
    if binding.mode() == BindingMode::Create {
        unconditional.extend(
            binding
                .initializer()
                .iter()
                .map(|field| (field.field_id(), field.expression())),
        );
    }
    for instruction in instructions {
        match instruction {
            Instruction::SetField {
                binding: target,
                field,
                value,
                ..
            }
            | Instruction::SetEmbedding {
                binding: target,
                field,
                value,
                ..
            } if *target == binding.id() => {
                expressions_by_field.insert(*field, *value);
                unconditional.insert(*field, *value);
            }
            _ => {}
        }
    }
    (expressions_by_field, unconditional)
}

pub(super) fn charge_record_fields_with_constants(
    record: &RecordSchema,
    expressions: &ExpressionArena,
    aggregate_expressions: &BTreeMap<FieldId, ExprId>,
    unconditional_expressions: &BTreeMap<FieldId, ExprId>,
    schema: &SchemaIr,
) -> Result<(usize, Vec<AggregateElementSource>), IrValidationError> {
    let mut sources = Vec::new();
    let mut per_record_fixed = 6usize;
    for field in record.fields() {
        per_record_fixed = checked_index_derivation_add(per_record_fixed, 4)?;
        if let Some(source) = aggregate_expressions
            .get(&field.id())
            .and_then(|expression| direct_aggregate_source(expressions, *expression))
        {
            sources.push(source);
        } else if let Some(constant_bytes) = unconditional_expressions
            .get(&field.id())
            .map(|expression| direct_constant_bytes(expressions, *expression))
            .transpose()?
            .flatten()
        {
            per_record_fixed = checked_index_derivation_add(per_record_fixed, constant_bytes)?;
        } else {
            per_record_fixed = checked_index_derivation_add(
                per_record_fixed,
                maximum_typed_value_bytes(field.value_type(), schema, 1)?,
            )?;
        }
    }
    Ok((per_record_fixed, sources))
}
