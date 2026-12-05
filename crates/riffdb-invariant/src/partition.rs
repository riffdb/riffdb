//! The one derivation of an aggregate row's logical partition.
//!
//! An aggregate's `partition_by` expression reads the root entity's key
//! fields. Every entity of the aggregate begins its key with the root key's
//! name and type sequence (validated by `SchemaIr`), so the leading values of
//! any row's key are the root key values, whatever field IDs a child gives
//! them. Evaluating the expression against a child's own field IDs would read
//! unrelated fields, and the partition key may be narrower than the root key.

use riffdb_contract_ir::{AggregateKeyPlan, SchemaIr};
use riffdb_types::{CanonicalValue, EntityTypeId, FieldId, PartitionKey};

use crate::{EvaluationError, ExpressionValueSource, evaluate_expression};

/// Why an aggregate row's partition could not be derived.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartitionDerivationError {
    /// The entity, its aggregate, or the aggregate's root is not in the schema.
    UnknownAggregate,
    /// Fewer key values than the root key has fields.
    IncompleteRootKey,
    /// The partition expression failed over the root key values.
    Evaluation(EvaluationError),
    /// The expression's value does not encode under the partition schema.
    Encoding,
}

/// Derives the partition of a row of `entity` from its primary-key values, in
/// key order. Values beyond the root key are ignored.
pub fn derive_aggregate_partition(
    schema: &SchemaIr,
    entity: EntityTypeId,
    key_values: &[CanonicalValue],
) -> Result<PartitionKey, PartitionDerivationError> {
    let aggregate = schema
        .aggregate_for_entity(entity)
        .ok_or(PartitionDerivationError::UnknownAggregate)?;
    let root = schema
        .entity(aggregate.root())
        .ok_or(PartitionDerivationError::UnknownAggregate)?;
    derive_partition_from_root_key(
        aggregate.keys(),
        root.id(),
        root.primary_key_fields(),
        key_values,
    )
}

/// Derives a partition from an aggregate's key plan and the leading root-key
/// values of a row's key (or of a probe that binds that root key).
pub fn derive_partition_from_root_key(
    keys: &AggregateKeyPlan,
    root: EntityTypeId,
    root_key_fields: &[FieldId],
    key_values: &[CanonicalValue],
) -> Result<PartitionKey, PartitionDerivationError> {
    let values = key_values
        .get(..root_key_fields.len())
        .ok_or(PartitionDerivationError::IncompleteRootKey)?;
    let component = evaluate_expression(
        keys.expressions(),
        keys.partition_expression(),
        &RootKeyValues {
            root,
            fields: root_key_fields,
            values,
        },
    )
    .map_err(PartitionDerivationError::Evaluation)?;
    keys.partition_schema()
        .encode_partition(&[component])
        .map_err(|_| PartitionDerivationError::Encoding)
}

struct RootKeyValues<'a> {
    root: EntityTypeId,
    fields: &'a [FieldId],
    values: &'a [CanonicalValue],
}

impl ExpressionValueSource for RootKeyValues<'_> {
    fn schema_field(&self, entity_type: EntityTypeId, field: FieldId) -> Option<CanonicalValue> {
        if entity_type != self.root {
            return None;
        }
        self.fields
            .iter()
            .position(|candidate| *candidate == field)
            .and_then(|position| self.values.get(position))
            .cloned()
    }
}
