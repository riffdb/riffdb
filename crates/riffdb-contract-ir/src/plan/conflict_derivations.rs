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
//! compiler can locate it. Structural equality is decided on canonical node
//! ids from the arena's O(N log N) hash-consing, so a shared expression DAG is
//! walked once, not once per comparison. Every scratch vector is sized
//! exactly up front and, with the hash-consing, priced by
//! [`conflict_derivation_heap_bound`].
// req: BLK-026
use riffdb_types::{MAX_COMMAND_CONFLICT_KEYS_V1, MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1};

use super::commit_coverage::{canonicalization_heap_bound, canonicalize_arena_expressions};
use super::{
    BindingMode, BindingPlan, CollectionExpansionPlanV1, LocalityPlan, UniqueConflictPlan,
    validate_collection_conflict_instances,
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
    Canonical,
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
    // refused at its owner. Expressions compare by canonical node id, which
    // is equal exactly when the trees are structurally equal.
    let canonical = canonicalize_arena_expressions(expressions)?;
    record(Scratch::Canonical, canonical.capacity());
    let canonical_id = |expression: &ExprId| {
        canonical.get(expression.get() as usize).copied().ok_or(
            IrValidationError::InvalidReference {
                kind: "conflict derivation expression",
            },
        )
    };
    let tuples_equal = |left: &[ExprId], right: &[ExprId]| -> Result<bool, IrValidationError> {
        if left == right {
            return Ok(true);
        }
        if left.len() != right.len() {
            return Ok(false);
        }
        for (left, right) in left.iter().zip(right) {
            if left != right && canonical_id(left)? != canonical_id(right)? {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let mut distinct: Vec<(&KeySchema, &[ExprId])> =
        Vec::with_capacity(total.min(MAX_COMMAND_CONFLICT_KEYS_V1 + 1));
    for derivation in &derivations {
        let mut seen = false;
        for (schema, known) in &distinct {
            if *schema == derivation.schema && tuples_equal(known, derivation.expressions)? {
                seen = true;
                break;
            }
        }
        if seen {
            continue;
        }
        distinct.push((derivation.schema, derivation.expressions));
        if distinct.len() > MAX_COMMAND_CONFLICT_KEYS_V1 {
            record(Scratch::Distinct, distinct.capacity());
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

/// Heap bound of [`validate_conflict_derivations`] over `arena` for a
/// command with `bindings` bindings and `derivations` locality plus
/// unique-conflict derivations: the retained per-element flags, and the
/// scratch counted as alive at once (the arena hash-consing, owners, owned
/// derivations and the distinct list). Expression dependency work is one leaf
/// at a time, priced by the caller's shared expression leaf bound.
pub(super) fn conflict_derivation_heap_bound(
    arena: &ExpressionArena,
    bindings: usize,
    derivations: usize,
) -> Result<(u64, u64), riffdb_types::exact_provider_budget_v1::BudgetUnavailable> {
    use crate::bundle::source_decode_sink::source_fixed_vector_bound;
    use riffdb_types::exact_provider_budget_v1::BudgetUnavailable;
    let retained = source_fixed_vector_bound::<bool>(derivations)?;
    let workspace = [
        canonicalization_heap_bound(arena)?,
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
                Scratch::Canonical => source_fixed_vector_bound::<u32>(capacity),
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

/// Expression arenas shared by the plan validation cost tests.
#[cfg(test)]
pub(super) mod test_dag {
    use riffdb_types::FieldId;

    use crate::{BinaryOperator, ExprId, ExpressionArena, ExpressionKind, ValueType};

    /// An unsigned input field node reading field `field + 1`.
    pub(in crate::plan) fn input(field: usize) -> (ExpressionKind, ValueType) {
        (
            ExpressionKind::InputField(
                FieldId::new(u32::try_from(field + 1).expect("field")).expect("field"),
            ),
            ValueType::u64(),
        )
    }

    /// Two structurally equal copies of one wide shared DAG of `levels`
    /// levels, each level `width` nodes whose operands are two nodes of the
    /// level below, so every top node's tree reaches most of the copy. Returns
    /// the arena and the top-level roots of both copies, copy one first.
    pub(in crate::plan) fn shared_dag(
        width: usize,
        levels: usize,
    ) -> (ExpressionArena, Vec<ExprId>, Vec<ExprId>) {
        let mut nodes = Vec::new();
        let mut tops = Vec::new();
        for _copy in 0..2 {
            let base = nodes.len();
            nodes.extend((0..width).map(|index| input(index % 512)));
            for level in 1..levels {
                let below = base + (level - 1) * width;
                for index in 0..width {
                    let left = below + (2 * index) % width;
                    let right = below + (2 * index + 1) % width;
                    nodes.push((
                        ExpressionKind::Binary {
                            operator: BinaryOperator::Add,
                            left: ExprId::new(u32::try_from(left).expect("id")),
                            right: ExprId::new(u32::try_from(right).expect("id")),
                        },
                        ValueType::u64(),
                    ));
                }
            }
            let top = base + (levels - 1) * width;
            tops.push(
                (top..top + width)
                    .map(|index| ExprId::new(u32::try_from(index).expect("id")))
                    .collect::<Vec<_>>(),
            );
        }
        let second = tops.pop().expect("second copy");
        let first = tops.pop().expect("first copy");
        (
            ExpressionArena::new(nodes).expect("shared DAG"),
            first,
            second,
        )
    }
}

#[cfg(test)]
mod tests {
    use riffdb_types::{AggregateTypeId, CommandId, EntityTypeId, OutcomeId};

    use super::test_dag::{input, shared_dag};
    use super::*;
    use crate::plan::{ConflictDerivationPlan, OutcomeConstruction, OutcomeSchema};
    use crate::{KeyPurpose, RecordSchema, RecordTypeRef, ValueType};

    /// `bindings` creates over `arena` whose conflict derivations are `roots`
    /// round-robin, and the plan pieces the validation reads.
    fn command_over(
        arena: ExpressionArena,
        roots: &[ExprId],
        bindings: usize,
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
        let root = |index: usize| roots[index % roots.len()];
        let plans = (0..bindings)
            .map(|index| {
                BindingPlan::new(
                    BindingId::new(u32::try_from(index).expect("binding")),
                    format!("created_{index}"),
                    BindingMode::Create,
                    entity,
                    entity_key.clone(),
                    vec![root(index)],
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
                    ConflictDerivationPlan::new(conflict.clone(), vec![root(index)])
                        .expect("derivation")
                })
                .collect(),
        )
        .expect("locality");
        (arena, plans, locality)
    }

    /// `bindings` creates whose conflict derivations read `distinct` input
    /// fields round-robin.
    fn command(
        bindings: usize,
        distinct: usize,
    ) -> (ExpressionArena, Vec<BindingPlan>, LocalityPlan) {
        let arena = ExpressionArena::new((0..distinct).map(input).collect()).expect("arena");
        let roots = (0..distinct)
            .map(|index| ExprId::new(u32::try_from(index).expect("id")))
            .collect::<Vec<_>>();
        command_over(arena, &roots, bindings)
    }

    fn assert_within_bound(
        arena: &ExpressionArena,
        bindings: usize,
        (retained, workspace): (u64, u64),
    ) {
        let (retained_bound, workspace_bound) =
            conflict_derivation_heap_bound(arena, bindings, bindings).expect("priced");
        assert!(
            retained <= retained_bound,
            "{bindings}: retained {retained} > {retained_bound}"
        );
        assert!(
            workspace <= workspace_bound,
            "{bindings}: workspace {workspace} > {workspace_bound}"
        );
        assert!(workspace > 0);
        // The arena hash-consing is charged in full, not only its id vector.
        assert!(
            workspace_bound >= canonicalization_heap_bound(arena).expect("priced"),
            "{bindings}: the hash-consing is not charged"
        );
    }

    // The provider decode admission prices the derivation validation through
    // conflict_derivation_heap_bound (ADR-0130). Every vector the validation
    // allocates is measured by its exact capacity on each path it takes,
    // the refusals included, and fits that bound: at the item-limit binding
    // count with duplicates, at the distinct ceiling, and past it.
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
            let (result, allocated) =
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
            assert_within_bound(&arena, bindings, allocated);
        }
    }

    // A crafted plan whose 4,096 derivations are distinct ids over a shared
    // DAG of about 124,000 nodes, in 256 structural classes each present in
    // two copies, is decided by one O(N log N) hash-consing of the arena, not
    // by re-walking the DAG per comparison, and its work is charged.
    // req: BLK-026
    #[test]
    fn a_large_shared_dag_is_deduplicated_in_bounded_time_and_charged() {
        let ceiling = MAX_COMMAND_CONFLICT_KEYS_V1;
        let (arena, first, second) = shared_dag(1_940, crate::MAX_EXPRESSION_NESTING);
        assert!(arena.len() > 124_000, "{}", arena.len());
        // Bindings alternate between the two copies of each class.
        let roots = first[..ceiling]
            .iter()
            .zip(&second[..ceiling])
            .flat_map(|(first, second)| [*first, *second])
            .collect::<Vec<_>>();
        let (arena, plans, locality) = command_over(arena, &roots, crate::MAX_COMMAND_ITEMS);
        let started = std::time::Instant::now();
        let (result, allocated) = validate_with_allocation(&arena, &plans, None, &locality, &[]);
        let elapsed = started.elapsed();
        let derivations = result.expect("256 structural classes are within the ceiling");
        assert_eq!(derivations.distinct, ceiling);
        assert!(
            elapsed < std::time::Duration::from_secs(30),
            "deduplication took {elapsed:?}"
        );
        assert_within_bound(&arena, crate::MAX_COMMAND_ITEMS, allocated);
    }
}
