//! Command conflict-key derivations counted after canonical deduplication.
//!
//! ADR-0177 decision 2 bounds a command at 256 conflict-key derivations after
//! canonical deduplication. Every mutating binding derives its aggregate's
//! conflict key and every unique-key capability derives its own, so a command
//! routinely declares the same derivation many times: two bindings that derive
//! one key schema from structurally equal expressions always produce the same
//! key and are one derivation. The plan keeps one derivation per owner, so
//! ownership and the plan bytes are unchanged; only the ceiling counts the
//! distinct derivations.
//!
//! Two bounds apply:
//!
//! - **Declared keys.** At runtime a command declares one key per derivation
//!   instance: once for a derivation owned by a top-level binding, once per
//!   element for one owned by a binding repeated in the collection template.
//!   That count is at most `MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1`, so a
//!   conflict acquisition never sorts an unbounded vector.
//! - **Distinct derivations.** At most `MAX_COMMAND_CONFLICT_KEYS_V1` distinct
//!   derivations, and for a collection command at most that many distinct
//!   derivation instances (an element-dependent derivation counts once per
//!   declared maximum element).
//!
//! Either refusal names the binding whose derivation crosses the bound, so the
//! compiler can locate it.
// req: BLK-026
use std::collections::HashMap;

use riffdb_types::{
    CanonicalValue, MAX_COMMAND_CONFLICT_KEYS_V1, MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1,
};

use super::{
    BindingMode, BindingPlan, CollectionExpansionPlanV1, LocalityPlan, UniqueConflictPlan,
    validate_collection_conflict_instances,
};
use crate::{BindingId, ExprId, ExpressionArena, ExpressionKind, IrValidationError, KeySchema};

/// One node's shape with its operands replaced by their structural identities.
#[derive(Eq, Hash, PartialEq)]
enum NodeShape<'a> {
    Constant(&'a CanonicalValue),
    Leaf { tag: u8, first: u32, second: u32 },
    Unary { operator: u8, operand: u32 },
    Binary { operator: u8, left: u32, right: u32 },
}

/// Structural identity of every node: two nodes share an identity exactly when
/// their trees are equal (kinds, constants, references, operators and result
/// types). Operands precede their users in a checked arena, so one forward
/// pass suffices; the map is only looked up, never iterated, so identities
/// are deterministic.
fn structural_identities(arena: &ExpressionArena) -> Result<Vec<u32>, IrValidationError> {
    let mut interned: HashMap<(&crate::ValueType, NodeShape<'_>), u32> = HashMap::new();
    let mut identities = Vec::with_capacity(arena.len());
    let operand = |identities: &[u32], id: ExprId| {
        identities
            .get(id.get() as usize)
            .copied()
            .ok_or(IrValidationError::NonForwardExpression)
    };
    for node in arena.nodes() {
        let tag = node.kind().tag();
        let leaf = |first: u32, second: u32| NodeShape::Leaf { tag, first, second };
        let shape = match node.kind() {
            ExpressionKind::Constant(value) => NodeShape::Constant(value),
            ExpressionKind::InputField(field)
            | ExpressionKind::ServiceValue(field)
            | ExpressionKind::CollectionElementField(field)
            | ExpressionKind::SourceEventField(field) => leaf(field.get(), 0),
            ExpressionKind::CollectionElement
            | ExpressionKind::TransactionTime
            | ExpressionKind::TransactionDate => leaf(0, 0),
            ExpressionKind::CompleteBinding(binding) => leaf(binding.get(), 0),
            ExpressionKind::BoundField { binding, field } => leaf(binding.get(), field.get()),
            ExpressionKind::SchemaField { entity_type, field } => {
                leaf(entity_type.get(), field.get())
            }
            ExpressionKind::RootValidationField { read, field } => leaf(read.get(), field.get()),
            ExpressionKind::Unary {
                operator,
                operand: id,
            } => NodeShape::Unary {
                operator: *operator as u8,
                operand: operand(&identities, *id)?,
            },
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => NodeShape::Binary {
                operator: *operator as u8,
                left: operand(&identities, *left)?,
                right: operand(&identities, *right)?,
            },
        };
        let next = u32::try_from(interned.len()).map_err(|_| IrValidationError::SizeOverflow {
            kind: "expression structural identities",
        })?;
        identities.push(*interned.entry((node.result_type(), shape)).or_insert(next));
    }
    Ok(identities)
}

/// One declared conflict derivation and the binding that owns it.
struct OwnedDerivation<'a> {
    owner: BindingId,
    repeated: bool,
    schema: &'a KeySchema,
    expressions: &'a [ExprId],
}

/// Whether each locality and then each unique-conflict derivation, in plan
/// order, is owned by a binding repeated once per collection element.
pub(super) fn derivations_repeat_per_element(
    bindings: &[BindingPlan],
    expansion: Option<&CollectionExpansionPlanV1>,
    locality: &LocalityPlan,
    unique_conflicts: &[UniqueConflictPlan],
) -> Result<Vec<bool>, IrValidationError> {
    Ok(
        owned_derivations(bindings, expansion, locality, unique_conflicts)?
            .iter()
            .map(|derivation| derivation.repeated)
            .collect(),
    )
}

fn owned_derivations<'a>(
    bindings: &[BindingPlan],
    expansion: Option<&CollectionExpansionPlanV1>,
    locality: &'a LocalityPlan,
    unique_conflicts: &'a [UniqueConflictPlan],
) -> Result<Vec<OwnedDerivation<'a>>, IrValidationError> {
    let repeated = |binding: BindingId| {
        expansion.is_some_and(|expansion| {
            let first = expansion.first_binding().get() as usize;
            (first..first.saturating_add(expansion.binding_count()))
                .contains(&(binding.get() as usize))
        })
    };
    // The compiler derives one locality conflict key per mutating binding, in
    // binding order; that pairing is what names a derivation's owner.
    let owners = bindings
        .iter()
        .filter(|binding| {
            matches!(
                binding.mode(),
                BindingMode::Mutate
                    | BindingMode::Create
                    | BindingMode::InitOrMutate
                    | BindingMode::ObserveOrInitialize
                    | BindingMode::Delete
            )
        })
        .map(BindingPlan::id)
        .collect::<Vec<_>>();
    if owners.len() != locality.conflict_keys().len() {
        return Err(IrValidationError::InvalidDependency {
            reason: "conflict derivations do not pair with mutating bindings",
        });
    }
    Ok(locality
        .conflict_keys()
        .iter()
        .zip(owners)
        .map(|(derivation, owner)| OwnedDerivation {
            owner,
            repeated: repeated(owner),
            schema: derivation.schema(),
            expressions: derivation.expressions(),
        })
        .chain(unique_conflicts.iter().map(|derivation| OwnedDerivation {
            owner: derivation.source_binding(),
            repeated: repeated(derivation.source_binding()),
            schema: derivation.schema(),
            expressions: derivation.expressions(),
        }))
        .collect())
}

/// Checks the declared-key and distinct-derivation ceilings and returns the
/// number of distinct derivations.
pub(super) fn validate_conflict_derivations(
    expressions: &ExpressionArena,
    bindings: &[BindingPlan],
    expansion: Option<&CollectionExpansionPlanV1>,
    locality: &LocalityPlan,
    unique_conflicts: &[UniqueConflictPlan],
) -> Result<usize, IrValidationError> {
    let derivations = owned_derivations(bindings, expansion, locality, unique_conflicts)?;
    let elements = expansion.map_or(1, CollectionExpansionPlanV1::maximum_elements);

    let mut declared = 0usize;
    let mut declared_crossing = None;
    for derivation in &derivations {
        declared = declared
            .checked_add(if derivation.repeated { elements } else { 1 })
            .ok_or(IrValidationError::SizeOverflow {
                kind: "command declared conflict keys",
            })?;
        if declared > MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1 && declared_crossing.is_none() {
            declared_crossing = Some(derivation.owner);
        }
    }
    if let Some(binding) = declared_crossing {
        return Err(IrValidationError::ConflictKeysExceeded {
            binding,
            actual: declared,
            maximum: MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1,
        });
    }

    let identities = structural_identities(expressions)?;
    let mut distinct: HashMap<Vec<u32>, Vec<&KeySchema>> = HashMap::new();
    let mut unique_derivations = Vec::new();
    let mut distinct_crossing = None;
    for derivation in &derivations {
        let key = derivation
            .expressions
            .iter()
            .map(|expression| {
                identities.get(expression.get() as usize).copied().ok_or(
                    IrValidationError::InvalidReference {
                        kind: "conflict derivation expression",
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schemas = distinct.entry(key).or_default();
        if schemas.contains(&derivation.schema) {
            continue;
        }
        schemas.push(derivation.schema);
        unique_derivations.push(derivation.expressions);
        if unique_derivations.len() > MAX_COMMAND_CONFLICT_KEYS_V1 && distinct_crossing.is_none() {
            distinct_crossing = Some(derivation.owner);
        }
    }
    if let Some(binding) = distinct_crossing {
        return Err(IrValidationError::ConflictKeysExceeded {
            binding,
            actual: unique_derivations.len(),
            maximum: MAX_COMMAND_CONFLICT_KEYS_V1,
        });
    }
    if let Some(expansion) = expansion {
        validate_collection_conflict_instances(
            expansion,
            expressions,
            locality,
            &unique_derivations,
        )?;
    }
    Ok(unique_derivations.len())
}
