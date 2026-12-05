//! Command conflict-key derivations counted after canonical deduplication.
//!
//! ADR-0177 decision 2 bounds a command at 256 conflict-key derivations after
//! canonical deduplication. Every mutating binding derives its aggregate's
//! conflict key and every unique-key capability derives its own, so a command
//! routinely declares the same derivation many times: two derivations of one
//! key schema from structurally equal expressions always produce the same key
//! and are one derivation. The plan keeps one derivation per owner, so
//! ownership and the plan bytes are unchanged; only the ceiling counts the
//! distinct derivations.
//!
//! A derivation is evaluated **per element** when its owner binding is
//! repeated in the collection template or any of its expressions reads the
//! collection element (a top-level binding's unique key can depend on a value
//! written inside the loop). Every other derivation is evaluated once. Two
//! bounds apply:
//!
//! - **Declared keys.** A command declares one key per derivation instance:
//!   once, or once per declared maximum element for a per-element derivation.
//!   That count is at most `MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1`, so a
//!   conflict acquisition never sorts an unbounded vector.
//! - **Distinct derivations.** At most `MAX_COMMAND_CONFLICT_KEYS_V1` distinct
//!   derivations, and for a collection command at most that many distinct
//!   derivation instances (an element-dependent derivation counts once per
//!   declared maximum element).
//!
//! Either refusal names the binding whose derivation crosses the bound, so the
//! compiler can locate it. Every scratch vector is sized exactly up front and
//! priced by [`conflict_derivation_heap_bound`].
// req: BLK-026
use riffdb_types::{MAX_COMMAND_CONFLICT_KEYS_V1, MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1};

use super::{
    BindingMode, BindingPlan, CollectionExpansionPlanV1, LocalityPlan, UniqueConflictPlan,
    expression_tuples_equal, validate_collection_conflict_instances,
};
use crate::{BindingId, ExprId, ExpressionArena, IrValidationError, KeySchema};

/// One declared conflict derivation and the binding that owns it.
pub(super) struct OwnedDerivation<'a> {
    owner: BindingId,
    per_element: bool,
    schema: &'a KeySchema,
    expressions: &'a [ExprId],
}

/// The checked conflict derivations of one command.
pub(super) struct ConflictDerivations {
    /// Distinct derivations after canonical deduplication.
    pub(super) distinct: usize,
    /// Whether each locality and then each unique-conflict derivation, in plan
    /// order, is evaluated once per collection element.
    pub(super) per_element: Vec<bool>,
}

/// One scratch vector whose exact capacity the heap-bound proof measures.
#[derive(Clone, Copy, Debug)]
pub(super) enum Scratch {
    Owners,
    Derivations,
    Distinct,
    PerElement,
}

fn is_mutating(binding: &BindingPlan) -> bool {
    matches!(
        binding.mode(),
        BindingMode::Mutate
            | BindingMode::Create
            | BindingMode::InitOrMutate
            | BindingMode::ObserveOrInitialize
            | BindingMode::Delete
    )
}

/// Checks the declared-key and distinct-derivation ceilings.
pub(super) fn validate_conflict_derivations(
    expressions: &ExpressionArena,
    bindings: &[BindingPlan],
    expansion: Option<&CollectionExpansionPlanV1>,
    locality: &LocalityPlan,
    unique_conflicts: &[UniqueConflictPlan],
) -> Result<ConflictDerivations, IrValidationError> {
    validate_measured(
        expressions,
        bindings,
        expansion,
        locality,
        unique_conflicts,
        &mut |_, _| {},
    )
}

fn validate_measured(
    expressions: &ExpressionArena,
    bindings: &[BindingPlan],
    expansion: Option<&CollectionExpansionPlanV1>,
    locality: &LocalityPlan,
    unique_conflicts: &[UniqueConflictPlan],
    record: &mut dyn FnMut(Scratch, usize),
) -> Result<ConflictDerivations, IrValidationError> {
    let element_dependent = |derivation: &[ExprId]| -> Result<bool, IrValidationError> {
        if expansion.is_none() {
            return Ok(false);
        }
        for expression in derivation {
            let dependencies = expressions.dependencies(*expression)?;
            if dependencies.uses_collection_element()
                || !dependencies.collection_element_fields().is_empty()
            {
                return Ok(true);
            }
        }
        Ok(false)
    };
    let repeated = |binding: BindingId| {
        expansion.is_some_and(|expansion| {
            let first = expansion.first_binding().get() as usize;
            (first..first.saturating_add(expansion.binding_count()))
                .contains(&(binding.get() as usize))
        })
    };

    // The compiler derives one locality conflict key per mutating binding, in
    // binding order; that pairing is what names a derivation's owner.
    let mut owners = Vec::with_capacity(bindings.len());
    owners.extend(
        bindings
            .iter()
            .filter(|binding| is_mutating(binding))
            .map(BindingPlan::id),
    );
    if owners.len() != locality.conflict_keys().len() {
        return Err(IrValidationError::InvalidDependency {
            reason: "conflict derivations do not pair with mutating bindings",
        });
    }
    let total = owners.len().checked_add(unique_conflicts.len()).ok_or(
        IrValidationError::SizeOverflow {
            kind: "command declared conflict keys",
        },
    )?;
    let mut derivations = Vec::with_capacity(total);
    for (derivation, owner) in locality.conflict_keys().iter().zip(&owners) {
        derivations.push(OwnedDerivation {
            owner: *owner,
            per_element: repeated(*owner) || element_dependent(derivation.expressions())?,
            schema: derivation.schema(),
            expressions: derivation.expressions(),
        });
    }
    record(Scratch::Owners, owners.capacity());
    drop(owners);
    for derivation in unique_conflicts {
        derivations.push(OwnedDerivation {
            owner: derivation.source_binding(),
            per_element: repeated(derivation.source_binding())
                || element_dependent(derivation.expressions())?,
            schema: derivation.schema(),
            expressions: derivation.expressions(),
        });
    }
    record(Scratch::Derivations, derivations.capacity());

    let elements = expansion.map_or(1, CollectionExpansionPlanV1::maximum_elements);
    let mut declared = 0usize;
    let mut declared_crossing = None;
    for derivation in &derivations {
        declared = declared
            .checked_add(if derivation.per_element { elements } else { 1 })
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

    // Each derivation is compared with the distinct ones found so far, of
    // which there are at most MAX + 1: the first one past the ceiling is
    // refused at its owner.
    let mut distinct: Vec<(&KeySchema, &[ExprId])> =
        Vec::with_capacity(total.min(MAX_COMMAND_CONFLICT_KEYS_V1 + 1));
    for derivation in &derivations {
        let mut seen = false;
        for (schema, known) in &distinct {
            if *schema == derivation.schema
                && expression_tuples_equal(expressions, known, expressions, derivation.expressions)?
            {
                seen = true;
                break;
            }
        }
        if seen {
            continue;
        }
        distinct.push((derivation.schema, derivation.expressions));
        if distinct.len() > MAX_COMMAND_CONFLICT_KEYS_V1 {
            return Err(IrValidationError::ConflictKeysExceeded {
                binding: derivation.owner,
                actual: distinct.len(),
                maximum: MAX_COMMAND_CONFLICT_KEYS_V1,
            });
        }
    }
    record(Scratch::Distinct, distinct.capacity());
    if let Some(expansion) = expansion {
        validate_collection_conflict_instances(
            expansion,
            expressions,
            locality,
            distinct.iter().map(|(_, expressions)| *expressions),
        )?;
    }
    let mut per_element = Vec::with_capacity(derivations.len());
    per_element.extend(derivations.iter().map(|derivation| derivation.per_element));
    record(Scratch::PerElement, per_element.capacity());
    Ok(ConflictDerivations {
        distinct: distinct.len(),
        per_element,
    })
}

/// Heap bound of [`validate_conflict_derivations`] for a command with
/// `bindings` bindings and `derivations` locality plus unique-conflict
/// derivations: the retained per-element flags, and the scratch alive at once
/// (owners, owned derivations and the distinct list). Expression dependency
/// and comparison work is one leaf at a time, priced by the caller's shared
/// expression leaf bound.
pub(super) fn conflict_derivation_heap_bound(
    bindings: usize,
    derivations: usize,
) -> Result<(u64, u64), riffdb_types::exact_provider_budget_v1::BudgetUnavailable> {
    use crate::bundle::source_decode_sink::source_fixed_vector_bound;
    use riffdb_types::exact_provider_budget_v1::BudgetUnavailable;
    let retained = source_fixed_vector_bound::<bool>(derivations)?;
    let workspace = [
        source_fixed_vector_bound::<BindingId>(bindings)?,
        source_fixed_vector_bound::<OwnedDerivation<'static>>(derivations)?,
        source_fixed_vector_bound::<(&'static KeySchema, &'static [ExprId])>(
            derivations.min(MAX_COMMAND_CONFLICT_KEYS_V1 + 1),
        )?,
    ]
    .into_iter()
    .try_fold(0u64, |total, bytes| {
        total.checked_add(bytes).ok_or(BudgetUnavailable)
    })?;
    Ok((retained, workspace))
}

/// Runs the validation and reports the exact allocation it made, priced by
/// the same formula as [`conflict_derivation_heap_bound`].
#[cfg(test)]
pub(super) fn validate_with_allocation(
    expressions: &ExpressionArena,
    bindings: &[BindingPlan],
    expansion: Option<&CollectionExpansionPlanV1>,
    locality: &LocalityPlan,
    unique_conflicts: &[UniqueConflictPlan],
) -> (Result<ConflictDerivations, IrValidationError>, (u64, u64)) {
    use crate::bundle::source_decode_sink::source_fixed_vector_bound;
    let mut retained = 0u64;
    let mut workspace = 0u64;
    let result = validate_measured(
        expressions,
        bindings,
        expansion,
        locality,
        unique_conflicts,
        &mut |scratch, capacity| {
            let bytes = match scratch {
                Scratch::Owners => source_fixed_vector_bound::<BindingId>(capacity),
                Scratch::Derivations => {
                    source_fixed_vector_bound::<OwnedDerivation<'static>>(capacity)
                }
                Scratch::Distinct => {
                    source_fixed_vector_bound::<(&'static KeySchema, &'static [ExprId])>(capacity)
                }
                Scratch::PerElement => source_fixed_vector_bound::<bool>(capacity),
            }
            .expect("bounded");
            if matches!(scratch, Scratch::PerElement) {
                retained += bytes;
            } else {
                workspace += bytes;
            }
        },
    );
    (result, (retained, workspace))
}

#[cfg(test)]
mod tests {
    use riffdb_types::{AggregateTypeId, CommandId, EntityTypeId, FieldId, OutcomeId};

    use super::*;
    use crate::plan::{ConflictDerivationPlan, OutcomeConstruction, OutcomeSchema};
    use crate::{KeyPurpose, RecordSchema, RecordTypeRef, ValueType};

    /// `bindings` creates whose conflict derivations read `distinct` input
    /// fields round-robin, and the plan pieces the validation reads.
    fn command(
        bindings: usize,
        distinct: usize,
    ) -> (ExpressionArena, Vec<BindingPlan>, LocalityPlan) {
        let entity = EntityTypeId::first();
        let aggregate = AggregateTypeId::first();
        let command = CommandId::first();
        let component =
            crate::KeyComponentSchema::new(ValueType::u64(), vec![]).expect("component");
        let entity_key = KeySchema::new(KeyPurpose::Entity(entity), vec![component.clone()])
            .expect("entity key");
        let conflict = KeySchema::new(KeyPurpose::Conflict(aggregate), vec![component.clone()])
            .expect("conflict");
        let partition =
            KeySchema::new(KeyPurpose::Partition(aggregate), vec![component]).expect("partition");
        let arena = ExpressionArena::new(
            (0..distinct)
                .map(|field| {
                    (
                        crate::ExpressionKind::InputField(
                            FieldId::new(u32::try_from(field + 1).expect("field")).expect("field"),
                        ),
                        ValueType::u64(),
                    )
                })
                .collect(),
        )
        .expect("arena");
        let failure = OutcomeSchema::new(
            command,
            OutcomeId::first(),
            "Exists",
            RecordSchema::new(
                RecordTypeRef::CommandOutcome {
                    command_id: command,
                    outcome_id: OutcomeId::first(),
                },
                vec![],
            )
            .expect("record"),
        )
        .expect("failure");
        let expression = |index: usize| ExprId::new(u32::try_from(index % distinct).expect("id"));
        let plans = (0..bindings)
            .map(|index| {
                BindingPlan::new(
                    BindingId::new(u32::try_from(index).expect("binding")),
                    format!("created_{index}"),
                    BindingMode::Create,
                    entity,
                    entity_key.clone(),
                    vec![expression(index)],
                    vec![],
                    false,
                    OutcomeConstruction::new(&failure, vec![], &arena).expect("failure"),
                )
                .expect("binding")
            })
            .collect();
        let locality = LocalityPlan::new(
            aggregate,
            partition,
            ExprId::new(0),
            (0..bindings)
                .map(|index| {
                    ConflictDerivationPlan::new(conflict.clone(), vec![expression(index)])
                        .expect("derivation")
                })
                .collect(),
        )
        .expect("locality");
        (arena, plans, locality)
    }

    // The provider decode admission prices the derivation validation through
    // conflict_derivation_heap_bound (ADR-0130): every vector it allocates,
    // retained or scratch, fits that bound, at the item-limit binding count
    // with duplicates, at the distinct ceiling, and on the refusal past it.
    // req: BLK-026
    #[test]
    fn the_heap_bound_covers_every_allocation_of_the_derivation_validation() {
        let ceiling = MAX_COMMAND_CONFLICT_KEYS_V1;
        for (bindings, distinct, refused) in [
            (crate::MAX_COMMAND_ITEMS, 1, false),
            (crate::MAX_COMMAND_ITEMS, ceiling, false),
            (crate::MAX_COMMAND_ITEMS, ceiling + 1, true),
            (ceiling + 1, ceiling + 1, true),
        ] {
            let (arena, plans, locality) = command(bindings, distinct);
            let (result, (retained, workspace)) =
                validate_with_allocation(&arena, &plans, None, &locality, &[]);
            match result {
                Ok(derivations) => {
                    assert!(!refused);
                    assert_eq!(derivations.distinct, distinct);
                    assert_eq!(derivations.per_element, vec![false; bindings]);
                }
                Err(IrValidationError::ConflictKeysExceeded {
                    binding,
                    actual,
                    maximum,
                }) => {
                    assert!(refused);
                    assert_eq!(binding.get() as usize, ceiling);
                    assert_eq!((actual, maximum), (ceiling + 1, ceiling));
                }
                Err(error) => panic!("unexpected refusal {error:?}"),
            }
            let (retained_bound, workspace_bound) =
                conflict_derivation_heap_bound(bindings, bindings).expect("priced");
            assert!(
                retained <= retained_bound,
                "{bindings}/{distinct}: retained {retained} > {retained_bound}"
            );
            assert!(
                workspace <= workspace_bound,
                "{bindings}/{distinct}: workspace {workspace} > {workspace_bound}"
            );
            assert!(workspace > 0);
        }
    }
}
