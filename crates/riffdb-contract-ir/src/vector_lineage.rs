//! Lineage bounds on vector productions (ADR-0039 Amendment 3 item 5).
//!
//! A vector observation row records one entry per model revision its field
//! has declared, and its bounded encoding is what lets a command charge the
//! row at a fixed maximum. So the contract, not a command, bounds the
//! revisions: one vector field declares at most
//! [`riffdb_types::EmbeddingMetadata::MAX_MODEL_REVISIONS_PER_FIELD`] distinct
//! (model identity, model version) pairs over its lineage's activated
//! history, and one lineage declares at most
//! [`riffdb_types::EmbeddingMetadata::MAX_PRODUCTION_FIELDS_PER_LINEAGE`]
//! distinct (entity type, vector field) pairs.

use std::collections::{BTreeMap, BTreeSet};

use riffdb_types::{EmbeddingMetadata, EntityTypeId, FieldId};

use crate::SchemaIr;

/// Which lineage bound a candidate's vector productions exceed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VectorLineageBound {
    /// Distinct declared model revisions of one vector field.
    ModelRevisions,
    /// Distinct declared (entity type, vector field) production pairs.
    ProductionFields,
}

/// The first candidate vector production that takes its lineage past a
/// bound, with the count it would reach.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VectorLineageBoundExceeded {
    /// Owning entity type of the production.
    pub entity: EntityTypeId,
    /// Vector field of the production.
    pub field: FieldId,
    /// The bound exceeded.
    pub bound: VectorLineageBound,
    /// The count the candidate would reach.
    pub actual: usize,
    /// The bound's maximum.
    pub maximum: usize,
}

/// Counts `candidate`'s vector productions together with every schema in
/// `history` (the lineage's activated bundles), and refuses the first
/// production that exceeds a lineage bound. Stable IDs identify a field
/// across a lineage, so a revision re-declared in a later bundle counts once.
pub fn check_vector_lineage_bounds<'a>(
    history: impl IntoIterator<Item = &'a SchemaIr>,
    candidate: &SchemaIr,
) -> Result<(), VectorLineageBoundExceeded> {
    let mut revisions: BTreeMap<(EntityTypeId, FieldId), BTreeSet<(&str, &str)>> = BTreeMap::new();
    for schema in history {
        for spec in schema.vector_production_specs() {
            revisions
                .entry((spec.entity(), spec.field()))
                .or_default()
                .insert((
                    spec.metadata().model_identity(),
                    spec.metadata().model_version(),
                ));
        }
    }
    for spec in candidate.vector_production_specs() {
        let (entity, field) = (spec.entity(), spec.field());
        let declared = revisions.entry((entity, field)).or_default();
        declared.insert((
            spec.metadata().model_identity(),
            spec.metadata().model_version(),
        ));
        let revision_count = declared.len();
        let exceeded = if revision_count > EmbeddingMetadata::MAX_MODEL_REVISIONS_PER_FIELD {
            Some((
                VectorLineageBound::ModelRevisions,
                revision_count,
                EmbeddingMetadata::MAX_MODEL_REVISIONS_PER_FIELD,
            ))
        } else if revisions.len() > EmbeddingMetadata::MAX_PRODUCTION_FIELDS_PER_LINEAGE {
            Some((
                VectorLineageBound::ProductionFields,
                revisions.len(),
                EmbeddingMetadata::MAX_PRODUCTION_FIELDS_PER_LINEAGE,
            ))
        } else {
            None
        };
        if let Some((bound, actual, maximum)) = exceeded {
            return Err(VectorLineageBoundExceeded {
                entity,
                field,
                bound,
                actual,
                maximum,
            });
        }
    }
    Ok(())
}
