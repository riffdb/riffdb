//! Coverage proofs for what a command enforces at commit.
//!
//! Both proofs are derived from the aggregates a command writes (ADR-0252). An
//! earlier form derived them from the locality anchor -- the first mutating
//! binding's aggregate -- which made them blind to exactly the omission they
//! exist to catch.

use super::*;
use crate::{BinaryOperator, UnaryOperator};

#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum CanonicalExprKind {
    Constant(Vec<u8>),
    InputField(FieldId),
    ServiceValue(FieldId),
    CollectionElement,
    CollectionElementField(FieldId),
    CompleteBinding(BindingId),
    BoundField(BindingId, FieldId),
    SchemaField(EntityTypeId, FieldId),
    RootValidationField(RootValidationReadId, FieldId),
    SourceEventField(FieldId),
    TransactionTime,
    TransactionDate,
    Unary(UnaryOperator, u32),
    Binary(BinaryOperator, u32, u32),
}

/// Heap bound of one [`canonicalize_arena_expressions`] call: the canonical id
/// vector, the interning tree over every node, and the heap each interned key
/// owns (boxed nested value types and encoded constants). A duplicate node's
/// temporary key is itself one of the nodes summed, so the sum over all nodes
/// covers the interned set plus the one temporary alive at a time.
pub(super) fn canonicalization_heap_bound(
    arena: &ExpressionArena,
) -> Result<u64, riffdb_types::exact_provider_budget_v1::BudgetUnavailable> {
    use crate::bundle::source_decode_sink::{source_fixed_vector_bound, source_tree_layout_bound};
    use riffdb_types::exact_provider_budget_v1::BudgetUnavailable;
    let add = |left: u64, right: u64| left.checked_add(right).ok_or(BudgetUnavailable);
    let nodes = arena.nodes();
    let mut bytes = add(
        source_fixed_vector_bound::<u32>(nodes.len())?,
        source_tree_layout_bound::<(ValueType, CanonicalExprKind), u32>(nodes.len())?,
    )?;
    let boxed = source_fixed_vector_bound::<ValueType>(1)?;
    for node in nodes {
        let boxes =
            u64::try_from(node.result_type().owned_box_count()).map_err(|_| BudgetUnavailable)?;
        bytes = add(bytes, boxed.checked_mul(boxes).ok_or(BudgetUnavailable)?)?;
        if let ExpressionKind::Constant(value) = node.kind() {
            // encode_canonical_value reserves exactly the encoded length; a
            // constant that does not encode fails before any key is kept.
            let length = riffdb_types::canonical_value_encoded_len(value).unwrap_or(0);
            bytes = add(bytes, source_fixed_vector_bound::<u8>(length)?)?;
        }
    }
    Ok(bytes)
}

/// Bottom-up DAG hash-consing of an [`ExpressionArena`] into canonical node IDs
/// matching [`expression_trees_equal`] semantics in O(N log N) total time.
pub(super) fn canonicalize_arena_expressions(
    arena: &ExpressionArena,
) -> Result<Vec<u32>, IrValidationError> {
    let nodes = arena.nodes();
    let mut canonical_ids = Vec::with_capacity(nodes.len());
    let mut interned: BTreeMap<(ValueType, CanonicalExprKind), u32> = BTreeMap::new();
    for (index, node) in nodes.iter().enumerate() {
        let kind = match node.kind() {
            ExpressionKind::Constant(value) => {
                CanonicalExprKind::Constant(riffdb_types::encode_canonical_value(value).map_err(
                    |_| IrValidationError::InvalidReference {
                        kind: "expression comparison",
                    },
                )?)
            }
            ExpressionKind::InputField(field) => CanonicalExprKind::InputField(*field),
            ExpressionKind::ServiceValue(field) => CanonicalExprKind::ServiceValue(*field),
            ExpressionKind::CollectionElement => CanonicalExprKind::CollectionElement,
            ExpressionKind::CollectionElementField(field) => {
                CanonicalExprKind::CollectionElementField(*field)
            }
            ExpressionKind::CompleteBinding(binding) => {
                CanonicalExprKind::CompleteBinding(*binding)
            }
            ExpressionKind::BoundField { binding, field } => {
                CanonicalExprKind::BoundField(*binding, *field)
            }
            ExpressionKind::SchemaField { entity_type, field } => {
                CanonicalExprKind::SchemaField(*entity_type, *field)
            }
            ExpressionKind::RootValidationField { read, field } => {
                CanonicalExprKind::RootValidationField(*read, *field)
            }
            ExpressionKind::SourceEventField(field) => CanonicalExprKind::SourceEventField(*field),
            ExpressionKind::TransactionTime => CanonicalExprKind::TransactionTime,
            ExpressionKind::TransactionDate => CanonicalExprKind::TransactionDate,
            ExpressionKind::Unary { operator, operand } => {
                let child = operand.get() as usize;
                if child >= index {
                    return Err(IrValidationError::InvalidReference {
                        kind: "expression comparison",
                    });
                }
                CanonicalExprKind::Unary(*operator, canonical_ids[child])
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let left_idx = left.get() as usize;
                let right_idx = right.get() as usize;
                if left_idx >= index || right_idx >= index {
                    return Err(IrValidationError::InvalidReference {
                        kind: "expression comparison",
                    });
                }
                CanonicalExprKind::Binary(
                    *operator,
                    canonical_ids[left_idx],
                    canonical_ids[right_idx],
                )
            }
        };
        let key = (node.result_type().clone(), kind);
        let next_id =
            u32::try_from(interned.len()).map_err(|_| IrValidationError::SizeOverflow {
                kind: "expression canonicalization",
            })?;
        let id = *interned.entry(key).or_insert(next_id);
        canonical_ids.push(id);
    }
    Ok(canonical_ids)
}

fn canonical_tuple(
    canonical_ids: &[u32],
    expressions: &[ExprId],
) -> Result<Vec<u32>, IrValidationError> {
    expressions
        .iter()
        .map(|expr| {
            canonical_ids.get(expr.get() as usize).copied().ok_or(
                IrValidationError::InvalidReference {
                    kind: "expression comparison",
                },
            )
        })
        .collect()
}

pub(super) fn validate_root_validation_reads(
    arena: &ExpressionArena,
    bindings: &[BindingPlan],
    reads: &[RootValidationReadPlan],
    schema: &SchemaIr,
) -> Result<(), IrValidationError> {
    if bindings
        .len()
        .checked_add(reads.len())
        .is_none_or(|count| count > MAX_COMMAND_ITEMS)
    {
        return Err(IrValidationError::LimitExceeded {
            kind: "source-binding and root-validation targets",
            actual: bindings.len().saturating_add(reads.len()),
            maximum: MAX_COMMAND_ITEMS,
        });
    }
    // One command may write more than one aggregate (ADR-0170). Every aggregate
    // it writes owes its own root-validation reads, in the same canonical
    // aggregate order the compiler lowers them in.
    let mut written_aggregates = BTreeSet::new();
    for binding in bindings.iter().filter(|binding| {
        matches!(
            binding.mode,
            BindingMode::Mutate
                | BindingMode::Create
                | BindingMode::InitOrMutate
                | BindingMode::ObserveOrInitialize
                | BindingMode::Delete
        )
    }) {
        if let Some(aggregate) = schema.aggregate_for_entity(binding.entity_type) {
            written_aggregates.insert(aggregate.id());
        }
    }

    let canonical_ids = canonicalize_arena_expressions(arena)?;
    let mut binding_keys_by_entity: BTreeSet<(EntityTypeId, Vec<u32>)> = BTreeSet::new();
    for candidate in bindings {
        binding_keys_by_entity.insert((
            candidate.entity_type,
            canonical_tuple(&canonical_ids, &candidate.key_expressions)?,
        ));
    }

    let mut required = Vec::<(BindingId, Vec<ExprId>, EntityTypeId)>::new();
    let mut grouped_keys: BTreeSet<(EntityTypeId, Vec<u32>)> = BTreeSet::new();
    for aggregate_id in written_aggregates {
        let aggregate =
            schema
                .aggregate(aggregate_id)
                .ok_or(IrValidationError::InvalidReference {
                    kind: "root-validation aggregate",
                })?;
        if aggregate.invariants().is_empty() {
            continue;
        }
        let root = schema
            .entity(aggregate.root())
            .ok_or(IrValidationError::InvalidReference {
                kind: "root-validation entity",
            })?;
        for binding in bindings.iter().filter(|binding| {
            matches!(
                binding.mode,
                BindingMode::Mutate
                    | BindingMode::Create
                    | BindingMode::InitOrMutate
                    | BindingMode::ObserveOrInitialize
                    | BindingMode::Delete
            ) && aggregate.owns(binding.entity_type)
                && binding.entity_type != root.id()
        }) {
            let prefix = binding
                .key_expressions
                .iter()
                .take(root.primary_key_fields().len())
                .copied()
                .collect::<Vec<_>>();
            if prefix.len() != root.primary_key_fields().len() {
                return Err(IrValidationError::InvalidDependency {
                    reason: "child binding does not contain the complete aggregate-root key prefix",
                });
            }
            let prefix_key = (root.id(), canonical_tuple(&canonical_ids, &prefix)?);
            if binding_keys_by_entity.contains(&prefix_key) {
                continue;
            }
            if grouped_keys.insert(prefix_key) {
                required.push((binding.id, prefix, root.id()));
            }
        }
    }

    if reads.len() != required.len() {
        return Err(IrValidationError::InvalidDependency {
            reason: "root-validation reads do not exactly cover mutable child root requirements",
        });
    }
    for (read, (expected_source, expected_expressions, expected_root)) in
        reads.iter().zip(&required)
    {
        let root = schema
            .entity(*expected_root)
            .ok_or(IrValidationError::InvalidReference {
                kind: "root-validation entity",
            })?;
        let source = bindings.get(read.source_binding.get() as usize).ok_or(
            IrValidationError::InvalidReference {
                kind: "root-validation source binding",
            },
        )?;
        if !matches!(
            source.mode,
            BindingMode::Mutate
                | BindingMode::Create
                | BindingMode::InitOrMutate
                | BindingMode::ObserveOrInitialize
                | BindingMode::Delete
        ) || source.entity_type == root.id()
            || read.entity_type != root.id()
            || read.key_schema != *root.primary_key()
            || read.key_expressions.len() != root.primary_key_fields().len()
            || read
                .accessed_fields
                .iter()
                .any(|field| root.record().field(*field).is_none())
        {
            return Err(IrValidationError::InvalidDependency {
                reason: "root-validation read does not identify the exact aggregate root",
            });
        }
        for (expression, component) in read
            .key_expressions
            .iter()
            .zip(read.key_schema.components())
        {
            if arena
                .get(*expression)
                .is_none_or(|node| node.result_type() != component.value_type())
                || (!arena.dependencies(*expression)?.is_input_computable()
                    && !source
                        .indexed_selection()
                        .is_some_and(|_| source.key_expressions().contains(expression)))
            {
                return Err(IrValidationError::InvalidDependency {
                    reason: "root-validation key is not input/constant-computable with the declared type",
                });
            }
        }
        if read.source_binding != *expected_source
            || !expression_tuples_equal(arena, &read.key_expressions, arena, expected_expressions)?
        {
            return Err(IrValidationError::InvalidDependency {
                reason: "root-validation reads are not canonically ordered by their lowest source binding or use a different checked root-key derivation",
            });
        }
    }
    Ok(())
}

pub(super) fn validate_commit_checks(
    arena: &ExpressionArena,
    checks: &[CommitCheckPlan],
    bindings: &[BindingPlan],
    root_validation_reads: &[RootValidationReadPlan],
    schema: &SchemaIr,
) -> Result<(), IrValidationError> {
    for check in checks {
        if arena
            .get(check.predicate)
            .is_none_or(|node| node.result_type().tag() != ValueTypeTag::Bool)
            || check
                .source_bindings
                .iter()
                .any(|binding| binding.get() as usize >= bindings.len())
            || check
                .root_validation_reads
                .iter()
                .any(|read| read.get() as usize >= root_validation_reads.len())
        {
            return Err(IrValidationError::InvalidReference {
                kind: "commit check",
            });
        }
        let dependencies = arena.dependencies(check.predicate)?;
        if dependencies
            .bindings()
            .iter()
            .any(|binding| check.source_bindings.binary_search(binding).is_err())
            || dependencies
                .root_validation_reads()
                .iter()
                .any(|read| check.root_validation_reads.binary_search(read).is_err())
        {
            return Err(IrValidationError::InvalidDependency {
                reason: "commit-check predicate references a record outside its application subjects",
            });
        }
    }

    let postimage_bindings = bindings
        .iter()
        .filter(|binding| {
            matches!(
                binding.mode,
                BindingMode::Mutate
                    | BindingMode::Create
                    | BindingMode::InitOrMutate
                    | BindingMode::ObserveOrInitialize
            )
        })
        .collect::<Vec<_>>();
    let mut expected = Vec::new();
    for binding in &postimage_bindings {
        let entity =
            schema
                .entity(binding.entity_type)
                .ok_or(IrValidationError::InvalidReference {
                    kind: "commit-check entity",
                })?;
        for invariant in entity.invariants() {
            expected.push((
                invariant.id(),
                vec![binding.id],
                Vec::new(),
                invariant,
                binding.entity_type,
            ));
        }
    }

    let mut written_aggregates = BTreeSet::new();
    for binding in bindings.iter().filter(|binding| {
        matches!(
            binding.mode,
            BindingMode::Mutate
                | BindingMode::Create
                | BindingMode::InitOrMutate
                | BindingMode::ObserveOrInitialize
                | BindingMode::Delete
        )
    }) {
        if let Some(aggregate) = schema.aggregate_for_entity(binding.entity_type) {
            written_aggregates.insert(aggregate.id());
        }
    }
    let canonical_ids = canonicalize_arena_expressions(arena)?;
    let mut bindings_by_key: BTreeMap<(EntityTypeId, Vec<u32>), Vec<BindingId>> = BTreeMap::new();
    for candidate in bindings {
        bindings_by_key
            .entry((
                candidate.entity_type,
                canonical_tuple(&canonical_ids, &candidate.key_expressions)?,
            ))
            .or_default()
            .push(candidate.id());
    }
    let mut reads_by_key: BTreeMap<(EntityTypeId, Vec<u32>), Vec<RootValidationReadId>> =
        BTreeMap::new();
    for read in root_validation_reads {
        reads_by_key
            .entry((
                read.entity_type,
                canonical_tuple(&canonical_ids, &read.key_expressions)?,
            ))
            .or_default()
            .push(read.id());
    }
    for aggregate_id in written_aggregates {
        let aggregate =
            schema
                .aggregate(aggregate_id)
                .ok_or(IrValidationError::InvalidReference {
                    kind: "commit-check aggregate",
                })?;
        if aggregate.invariants().is_empty() {
            continue;
        }
        let root = schema
            .entity(aggregate.root())
            .ok_or(IrValidationError::InvalidReference {
                kind: "aggregate root entity",
            })?;
        let mut root_subjects = BTreeSet::new();
        for binding in bindings.iter().filter(|binding| {
            matches!(
                binding.mode,
                BindingMode::Mutate
                    | BindingMode::Create
                    | BindingMode::InitOrMutate
                    | BindingMode::ObserveOrInitialize
                    | BindingMode::Delete
            )
        }) {
            // Only this aggregate's own writes reach its root.
            if !aggregate.owns(binding.entity_type) {
                continue;
            }
            if binding.mode == BindingMode::Delete && binding.entity_type == aggregate.root() {
                continue;
            }
            if binding.entity_type == aggregate.root() {
                root_subjects.insert((Some(binding.id), None));
                continue;
            }
            let prefix = &binding.key_expressions[..root
                .primary_key_fields()
                .len()
                .min(binding.key_expressions.len())];
            let lookup_key = (aggregate.root(), canonical_tuple(&canonical_ids, prefix)?);
            if let Some(matching) = bindings_by_key.get(&lookup_key) {
                if matching.len() > 1 {
                    return Err(IrValidationError::InvalidDependency {
                        reason: "child mutation has multiple exact source aggregate-root bindings",
                    });
                }
                root_subjects.insert((Some(matching[0]), None));
                continue;
            }
            let matching_reads = reads_by_key
                .get(&lookup_key)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            if matching_reads.len() != 1 {
                return Err(IrValidationError::InvalidDependency {
                    reason: "child mutation requires one exact aggregate-root validation read",
                });
            }
            root_subjects.insert((None, Some(matching_reads[0])));
        }
        for (binding_id, read_id) in root_subjects {
            for invariant in aggregate.invariants() {
                expected.push((
                    invariant.id(),
                    binding_id.into_iter().collect::<Vec<_>>(),
                    read_id.into_iter().collect::<Vec<_>>(),
                    invariant,
                    aggregate.root(),
                ));
            }
        }
    }
    expected.sort_unstable_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| left.1.cmp(&right.1))
            .then_with(|| left.2.cmp(&right.2))
    });
    if checks.len() != expected.len() {
        return Err(IrValidationError::InvalidDependency {
            reason: "commit checks do not exactly cover applicable invariants",
        });
    }
    for (check, (invariant_id, invariant_bindings, invariant_reads, invariant, expected_entity)) in
        checks.iter().zip(expected)
    {
        let exact_template = if let Some(binding) = invariant_bindings.first() {
            matches_invariant_template(
                invariant.expressions(),
                invariant.predicate(),
                arena,
                check.predicate,
                *binding,
                expected_entity,
            )?
        } else if let Some(read) = invariant_reads.first() {
            matches_root_invariant_template(
                invariant.expressions(),
                invariant.predicate(),
                arena,
                check.predicate,
                *read,
                expected_entity,
            )?
        } else {
            false
        };
        if check.invariant_id != invariant_id
            || check.source_bindings != invariant_bindings
            || check.root_validation_reads != invariant_reads
            || !exact_template
        {
            return Err(IrValidationError::InvalidDependency {
                reason: "commit check is not the exact instantiated invariant template",
            });
        }
    }
    Ok(())
}
