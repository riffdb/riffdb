//! Proof-bearing derivation of command facts available before admission.

use std::collections::BTreeSet;
use std::fmt;

use riffdb_contract_ir::{CommandPlan, ExprId, KeySchema};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, ConflictKey, EntityKey, PartitionKey, PlanHash,
    encode_canonical_value,
};

use crate::{EvaluationError, ExpressionEvaluator, ExpressionValueSource};

/// Move-only evidence derived from one exact checked plan and normalized input.
///
/// This value binds the complete normalized input to its plan hash and to every
/// input-computable locality and snapshot-target value produced by the shared
/// expression evaluator. Conflict keys remain in declared `LocalityPlan` order;
/// entity keys remain in their separate dense binding and root-validation-read
/// orders. Acquisition sorting and deduplication belong to the commit
/// coordinator.
///
/// Fields are private so callers cannot assemble a proof from independently
/// derived values:
///
/// ```compile_fail
/// use riffdb_invariant::InputDerivedCommandFacts;
///
/// let _ = InputDerivedCommandFacts {};
/// ```
///
/// The proof cannot be duplicated:
///
/// ```compile_fail
/// use riffdb_invariant::InputDerivedCommandFacts;
///
/// fn duplicate(facts: &InputDerivedCommandFacts) -> InputDerivedCommandFacts {
///     facts.clone()
/// }
/// ```
#[must_use = "input-derived facts must remain bound to command preparation"]
pub struct InputDerivedCommandFacts(CommandTargetFacts);

impl std::ops::Deref for InputDerivedCommandFacts {
    type Target = CommandTargetFacts;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Checked command locality and concrete target positions. Selection targets are
/// admitted only by the separate snapshot-key resolution proof.
#[derive(Clone)]
pub struct CommandTargetFacts {
    plan_hash: PlanHash,
    normalized_input: CanonicalRecord,
    partition_key: PartitionKey,
    declared_conflict_keys: Vec<ConflictKey>,
    binding_entity_keys: Vec<EntityKey>,
    binding_plan_indices: Vec<u32>,
    binding_element_ordinals: Vec<Option<u16>>,
    root_validation_entity_keys: Vec<EntityKey>,
    root_validation_plan_indices: Vec<u32>,
    root_validation_element_ordinals: Vec<Option<u16>>,
    selection_prefix_values: Option<Vec<CanonicalValue>>,
}

impl CommandTargetFacts {
    /// Validated equality-prefix values, retained without changing command input.
    #[must_use]
    pub fn selection_prefix_values(&self) -> Option<&[CanonicalValue]> {
        self.selection_prefix_values.as_deref()
    }

    /// Checks the exact plan hash and full normalized input bound to this proof.
    ///
    /// This comparison performs no expression evaluation and exposes neither
    /// the retained input nor reconstructible proof fields.
    #[must_use]
    pub fn matches_command(&self, plan: &CommandPlan, normalized_input: &CanonicalRecord) -> bool {
        self.plan_hash == plan.plan_hash() && &self.normalized_input == normalized_input
    }

    /// Borrows the one derived aggregate partition key.
    #[must_use]
    pub const fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }

    /// Borrows derived mutation conflict keys in exact declaration order.
    #[must_use]
    pub fn declared_conflict_keys(&self) -> &[ConflictKey] {
        &self.declared_conflict_keys
    }

    /// Borrows canonical entity keys in exact dense binding order.
    ///
    /// The exact matched plan supplies each corresponding entity type when the
    /// commit coordinator lowers these keys to storage-owned entity targets.
    #[must_use]
    pub fn binding_entity_keys(&self) -> &[EntityKey] {
        &self.binding_entity_keys
    }

    /// Borrows the checked plan-binding index corresponding to each concrete key.
    ///
    /// Ordinary commands contain the dense identity sequence. A collection
    /// command repeats only the compiler-declared template indices in submitted
    /// element order.
    #[must_use]
    pub fn binding_plan_indices(&self) -> &[u32] {
        &self.binding_plan_indices
    }

    /// Borrows the submitted element ordinal for each concrete binding key.
    ///
    /// `None` identifies a non-repeated binding. Ordinals are zero-based and
    /// bounded by the executable IR's 1,024-element ceiling.
    #[must_use]
    pub fn binding_element_ordinals(&self) -> &[Option<u16>] {
        &self.binding_element_ordinals
    }

    /// Borrows canonical entity keys in exact dense root-validation-read order.
    ///
    /// Grammar/IR v1 has no command range-read plan, so these two ordered key
    /// sets are the complete snapshot target derivation owned by this proof.
    #[must_use]
    pub fn root_validation_entity_keys(&self) -> &[EntityKey] {
        &self.root_validation_entity_keys
    }

    /// Borrows the checked root-validation plan index for each concrete key.
    #[must_use]
    pub fn root_validation_plan_indices(&self) -> &[u32] {
        &self.root_validation_plan_indices
    }

    /// Borrows the submitted element ordinal for each concrete root read.
    #[must_use]
    pub fn root_validation_element_ordinals(&self) -> &[Option<u16>] {
        &self.root_validation_element_ordinals
    }
}

/// Borrowed-input command locality and target facts for zero-clone runtime validation.
///
/// Shares the exact same derivation core as [`InputDerivedCommandFacts`], but
/// borrows `normalized_input` instead of cloning up to 4 MiB of canonical input.
#[must_use = "borrowed input-derived facts must remain bound to command validation"]
pub struct BorrowedInputCommandFacts<'input> {
    plan_hash: PlanHash,
    normalized_input: &'input CanonicalRecord,
    core: DerivedTargetFactsCore,
}

impl<'input> BorrowedInputCommandFacts<'input> {
    /// Validated equality-prefix values, retained without changing command input.
    #[must_use]
    pub fn selection_prefix_values(&self) -> Option<&[CanonicalValue]> {
        self.core.selection_prefix_values.as_deref()
    }

    /// Checks the exact plan hash and full normalized input bound to this proof.
    #[must_use]
    pub fn matches_command(&self, plan: &CommandPlan, normalized_input: &CanonicalRecord) -> bool {
        self.plan_hash == plan.plan_hash() && self.normalized_input == normalized_input
    }

    /// Borrows the one derived aggregate partition key.
    #[must_use]
    pub const fn partition_key(&self) -> &PartitionKey {
        &self.core.partition_key
    }

    /// Borrows derived mutation conflict keys in exact declaration order.
    #[must_use]
    pub fn declared_conflict_keys(&self) -> &[ConflictKey] {
        &self.core.declared_conflict_keys
    }

    /// Borrows canonical entity keys in exact dense binding order.
    #[must_use]
    pub fn binding_entity_keys(&self) -> &[EntityKey] {
        &self.core.binding_entity_keys
    }

    /// Borrows the checked plan-binding index corresponding to each concrete key.
    #[must_use]
    pub fn binding_plan_indices(&self) -> &[u32] {
        &self.core.binding_plan_indices
    }

    /// Borrows the submitted element ordinal for each concrete binding key.
    #[must_use]
    pub fn binding_element_ordinals(&self) -> &[Option<u16>] {
        &self.core.binding_element_ordinals
    }

    /// Borrows canonical entity keys in exact dense root-validation-read order.
    #[must_use]
    pub fn root_validation_entity_keys(&self) -> &[EntityKey] {
        &self.core.root_validation_entity_keys
    }

    /// Borrows the checked root-validation plan index for each concrete key.
    #[must_use]
    pub fn root_validation_plan_indices(&self) -> &[u32] {
        &self.core.root_validation_plan_indices
    }

    /// Borrows the submitted element ordinal for each concrete root read.
    #[must_use]
    pub fn root_validation_element_ordinals(&self) -> &[Option<u16>] {
        &self.core.root_validation_element_ordinals
    }
}

impl fmt::Debug for BorrowedInputCommandFacts<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BorrowedInputCommandFacts([REDACTED])")
    }
}

struct DerivedTargetFactsCore {
    partition_key: PartitionKey,
    declared_conflict_keys: Vec<ConflictKey>,
    binding_entity_keys: Vec<EntityKey>,
    binding_plan_indices: Vec<u32>,
    binding_element_ordinals: Vec<Option<u16>>,
    root_validation_entity_keys: Vec<EntityKey>,
    root_validation_plan_indices: Vec<u32>,
    root_validation_element_ordinals: Vec<Option<u16>>,
    selection_prefix_values: Option<Vec<CanonicalValue>>,
}

impl DerivedTargetFactsCore {
    fn duplicate(&self) -> Self {
        Self {
            partition_key: self.partition_key.clone(),
            declared_conflict_keys: self.declared_conflict_keys.clone(),
            binding_entity_keys: self.binding_entity_keys.clone(),
            binding_plan_indices: self.binding_plan_indices.clone(),
            binding_element_ordinals: self.binding_element_ordinals.clone(),
            root_validation_entity_keys: self.root_validation_entity_keys.clone(),
            root_validation_plan_indices: self.root_validation_plan_indices.clone(),
            root_validation_element_ordinals: self.root_validation_element_ordinals.clone(),
            selection_prefix_values: self.selection_prefix_values.clone(),
        }
    }
}

impl fmt::Debug for InputDerivedCommandFacts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("InputDerivedCommandFacts([REDACTED])")
    }
}

/// Derives all pre-admission locality facts from one checked plan and borrowed
/// normalized input without cloning the input record.
pub fn derive_input_command_facts_ref<'input>(
    plan: &CommandPlan,
    normalized_input: &'input CanonicalRecord,
) -> Result<BorrowedInputCommandFacts<'input>, EvaluationError> {
    let core = derive_target_facts_core(plan, normalized_input)?;
    Ok(BorrowedInputCommandFacts {
        plan_hash: plan.plan_hash(),
        normalized_input,
        core,
    })
}

/// Derives all pre-admission locality facts from one checked plan and input.
///
/// The normalized input is consumed and retained unchanged. The function first
/// checks its exact field-ID shape and declared value types, then evaluates the
/// partition, every conflict-key component, and every binding/root entity key
/// through the shared pure evaluator. Checked arithmetic is returned as
/// [`EvaluationError::Arithmetic`]; a plan, input, expression, or key-schema
/// inconsistency fails closed as [`EvaluationError::Integrity`]. No key is
/// sorted or deduplicated here.
pub fn derive_input_command_facts(
    plan: &CommandPlan,
    normalized_input: CanonicalRecord,
) -> Result<InputDerivedCommandFacts, EvaluationError> {
    let core = derive_target_facts_core(plan, &normalized_input)?;
    Ok(InputDerivedCommandFacts(CommandTargetFacts {
        selection_prefix_values: core.selection_prefix_values,
        plan_hash: plan.plan_hash(),
        normalized_input,
        partition_key: core.partition_key,
        declared_conflict_keys: core.declared_conflict_keys,
        binding_entity_keys: core.binding_entity_keys,
        binding_plan_indices: core.binding_plan_indices,
        binding_element_ordinals: core.binding_element_ordinals,
        root_validation_entity_keys: core.root_validation_entity_keys,
        root_validation_plan_indices: core.root_validation_plan_indices,
        root_validation_element_ordinals: core.root_validation_element_ordinals,
    }))
}

fn derive_target_facts_core(
    plan: &CommandPlan,
    normalized_input: &CanonicalRecord,
) -> Result<DerivedTargetFactsCore, EvaluationError> {
    validate_normalized_input(plan, normalized_input)?;

    let collection_elements = collection_elements(plan, normalized_input)?;
    let (
        partition_key,
        declared_conflict_keys,
        binding_entity_keys,
        binding_plan_indices,
        binding_element_ordinals,
        root_validation_entity_keys,
        root_validation_plan_indices,
        root_validation_element_ordinals,
    ) = {
        let selected_placeholders = selected_key_placeholders(plan)?;
        let mut evaluator = ExpressionEvaluator::new(plan.expressions());
        let evaluate_partition = |evaluator: &mut ExpressionEvaluator<'_>, element| {
            let values = NormalizedInputValues {
                input: normalized_input,
                element,
                selected_placeholders: &[],
            };
            let partition_component = evaluator
                .batch(&values)
                .evaluate(plan.locality().partition_expression())?;
            plan.locality()
                .partition_schema()
                .encode_partition(&[partition_component])
                .map_err(|_| EvaluationError::Integrity)
        };
        let partition_key = match collection_elements {
            Some(elements) => {
                let first = elements.first().ok_or(EvaluationError::Integrity)?;
                let partition = evaluate_partition(&mut evaluator, Some(first))?;
                for element in &elements[1..] {
                    if evaluate_partition(&mut evaluator, Some(element))? != partition {
                        return Err(EvaluationError::InvalidInput);
                    }
                }
                partition
            }
            None => evaluate_partition(&mut evaluator, None)?,
        };

        // One declared key per derivation instance: a derivation owned by a
        // binding repeated in the collection template once per element, every
        // other derivation once. The plan proves that total within
        // MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1; duplicates are removed when
        // the keys are canonicalized for acquisition (ADR-0177 decision 2).
        let derivations = plan
            .locality()
            .conflict_keys()
            .iter()
            .map(|derivation| (derivation.schema(), derivation.expressions()))
            .chain(
                plan.unique_conflicts()
                    .iter()
                    .map(|derivation| (derivation.schema(), derivation.expressions())),
            )
            .zip(
                plan.conflict_derivations_repeat_per_element()
                    .iter()
                    .copied(),
            )
            .collect::<Vec<_>>();
        if plan.locality().conflict_keys().len() + plan.unique_conflicts().len()
            != plan.conflict_derivations_repeat_per_element().len()
        {
            return Err(EvaluationError::Integrity);
        }
        let mut declared_conflict_keys = Vec::new();
        let mut declare = |element: Option<&CanonicalValue>,
                           repeated: bool,
                           keys: &mut Vec<ConflictKey>|
         -> Result<(), EvaluationError> {
            let values = NormalizedInputValues {
                input: normalized_input,
                element,
                selected_placeholders: &selected_placeholders,
            };
            let mut evaluation = evaluator.batch(&values);
            for ((schema, expressions), derivation_repeats) in &derivations {
                if *derivation_repeats != repeated {
                    continue;
                }
                let components = expressions
                    .iter()
                    .map(|expression| evaluation.evaluate(*expression))
                    .collect::<Result<Vec<_>, _>>()?;
                keys.push(
                    schema
                        .encode_conflict(&components)
                        .map_err(|_| EvaluationError::Integrity)?,
                );
            }
            Ok(())
        };
        declare(None, false, &mut declared_conflict_keys)?;
        if let Some(elements) = collection_elements {
            for element in elements {
                declare(Some(element), true, &mut declared_conflict_keys)?;
            }
        }
        if declared_conflict_keys.len() > riffdb_types::MAX_COMMAND_DECLARED_CONFLICT_KEYS_V1 {
            return Err(EvaluationError::Integrity);
        }

        let mut binding_entity_keys = Vec::new();
        let mut binding_plan_indices = Vec::new();
        let mut binding_element_ordinals = Vec::new();
        for (index, binding) in plan.bindings().iter().enumerate() {
            if binding.indexed_selection().is_some() {
                continue;
            }
            let repeated = plan.collection_expansion().is_some_and(|expansion| {
                let first = expansion.first_binding().get() as usize;
                (first..first + expansion.binding_count()).contains(&index)
            });
            let elements = if repeated {
                collection_elements
                    .ok_or(EvaluationError::Integrity)?
                    .iter()
                    .enumerate()
                    .map(|(ordinal, element)| (Some(ordinal as u16), Some(element)))
                    .collect::<Vec<_>>()
            } else {
                vec![(None, None)]
            };
            for (ordinal, element) in elements {
                let values = NormalizedInputValues {
                    input: normalized_input,
                    element,
                    selected_placeholders: &[],
                };
                let mut evaluation = evaluator.batch(&values);
                binding_entity_keys.push(derive_entity_key(
                    binding.key_schema(),
                    binding.key_expressions(),
                    &mut evaluation,
                )?);
                binding_plan_indices.push(index as u32);
                binding_element_ordinals.push(ordinal);
            }
        }

        let mut root_validation_entity_keys = Vec::new();
        let mut root_validation_plan_indices = Vec::new();
        let mut root_validation_element_ordinals = Vec::new();
        for (index, read) in plan.root_validation_reads().iter().enumerate() {
            if read.key_expressions().iter().any(|id| {
                plan.expressions()
                    .dependencies(*id)
                    .is_ok_and(|deps| !deps.bindings().is_empty())
            }) {
                continue;
            }
            let repeated = read
                .key_expressions()
                .iter()
                .try_fold(false, |uses, expression| {
                    let dependencies = plan
                        .expressions()
                        .dependencies(*expression)
                        .map_err(|_| EvaluationError::Integrity)?;
                    Ok::<_, EvaluationError>(
                        uses || dependencies.uses_collection_element()
                            || !dependencies.collection_element_fields().is_empty(),
                    )
                })?;
            let elements = if repeated {
                collection_elements
                    .ok_or(EvaluationError::Integrity)?
                    .iter()
                    .enumerate()
                    .map(|(ordinal, element)| (Some(ordinal as u16), Some(element)))
                    .collect::<Vec<_>>()
            } else {
                vec![(None, None)]
            };
            for (ordinal, element) in elements {
                let values = NormalizedInputValues {
                    input: normalized_input,
                    element,
                    selected_placeholders: &[],
                };
                let mut evaluation = evaluator.batch(&values);
                root_validation_entity_keys.push(derive_entity_key(
                    read.key_schema(),
                    read.key_expressions(),
                    &mut evaluation,
                )?);
                root_validation_plan_indices.push(index as u32);
                root_validation_element_ordinals.push(ordinal);
            }
        }

        (
            partition_key,
            declared_conflict_keys,
            binding_entity_keys,
            binding_plan_indices,
            binding_element_ordinals,
            root_validation_entity_keys,
            root_validation_plan_indices,
            root_validation_element_ordinals,
        )
    };

    let selection_prefix_values = plan
        .indexed_selection()
        .map(|(_, selection)| {
            let values = NormalizedInputValues {
                input: normalized_input,
                element: None,
                selected_placeholders: &[],
            };
            let mut evaluator = ExpressionEvaluator::new(plan.expressions());
            let mut evaluation = evaluator.batch(&values);
            selection
                .prefix_expressions()
                .iter()
                .map(|id| evaluation.evaluate(*id))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    Ok(DerivedTargetFactsCore {
        selection_prefix_values,
        partition_key,
        declared_conflict_keys,
        binding_entity_keys,
        binding_plan_indices,
        binding_element_ordinals,
        root_validation_entity_keys,
        root_validation_plan_indices,
        root_validation_element_ordinals,
    })
}

fn collection_elements<'a>(
    plan: &CommandPlan,
    input: &'a CanonicalRecord,
) -> Result<Option<&'a [CanonicalValue]>, EvaluationError> {
    let Some(expansion) = plan.collection_expansion() else {
        return Ok(None);
    };
    let CanonicalValue::List(list) = input
        .fields()
        .binary_search_by_key(&expansion.input_field(), |(field, _)| *field)
        .ok()
        .map(|index| &input.fields()[index].1)
        .ok_or(EvaluationError::Integrity)?
    else {
        return Err(EvaluationError::Integrity);
    };
    if list.len() < expansion.minimum_elements() || list.len() > expansion.maximum_elements() {
        return Err(EvaluationError::Integrity);
    }
    let mut canonical = BTreeSet::new();
    for element in list.values() {
        expansion
            .element_type()
            .validate_value(element)
            .map_err(|_| EvaluationError::Integrity)?;
        let encoded = encode_canonical_value(element).map_err(|_| EvaluationError::Integrity)?;
        if !canonical.insert(encoded) {
            return Err(EvaluationError::InvalidInput);
        }
    }
    Ok(Some(list.values()))
}

fn derive_entity_key<Values: ExpressionValueSource + ?Sized>(
    key_schema: &KeySchema,
    key_expressions: &[ExprId],
    evaluation: &mut crate::EvaluationBatch<'_, '_, '_, Values>,
) -> Result<EntityKey, EvaluationError> {
    let components = key_expressions
        .iter()
        .map(|expression| evaluation.evaluate(*expression))
        .collect::<Result<Vec<_>, _>>()?;
    key_schema
        .encode_entity(&components)
        .map_err(|_| EvaluationError::Integrity)
}

fn validate_normalized_input(
    plan: &CommandPlan,
    normalized_input: &CanonicalRecord,
) -> Result<(), EvaluationError> {
    let declared = plan.input().record().fields();
    if declared.len() != normalized_input.fields().len() {
        return Err(EvaluationError::Integrity);
    }
    for (field, (actual_id, value)) in declared.iter().zip(normalized_input.fields()) {
        if field.id() != *actual_id || field.value_type().validate_value(value).is_err() {
            return Err(EvaluationError::Integrity);
        }
    }
    Ok(())
}

fn selected_key_placeholders(
    plan: &CommandPlan,
) -> Result<
    Vec<(
        riffdb_contract_ir::BindingId,
        riffdb_types::FieldId,
        CanonicalValue,
    )>,
    EvaluationError,
> {
    let Some((binding, selection)) = plan.indexed_selection() else {
        return Ok(Vec::new());
    };
    if selection.mode() != riffdb_contract_ir::IndexedSelectionModeV1::Any {
        return Ok(Vec::new());
    }
    let mut placeholders = Vec::new();
    for (expression, component) in binding
        .key_expressions()
        .iter()
        .zip(binding.key_schema().components())
    {
        if let Some(node) = plan.expressions().get(*expression)
            && let riffdb_contract_ir::ExpressionKind::BoundField { binding: id, field } =
                node.kind()
            && *id == binding.id()
        {
            let value = riffdb_contract_ir::presence_placeholder_v1(component)
                .map_err(|_| EvaluationError::Integrity)?;
            placeholders.push((*id, *field, value));
        }
    }
    Ok(placeholders)
}

struct NormalizedInputValues<'input> {
    input: &'input CanonicalRecord,
    element: Option<&'input CanonicalValue>,
    selected_placeholders: &'input [(
        riffdb_contract_ir::BindingId,
        riffdb_types::FieldId,
        CanonicalValue,
    )],
}

impl ExpressionValueSource for NormalizedInputValues<'_> {
    fn input_field(&self, field: riffdb_types::FieldId) -> Option<CanonicalValue> {
        self.input_field_ref(field).cloned()
    }

    fn input_field_ref(&self, field: riffdb_types::FieldId) -> Option<&CanonicalValue> {
        self.input
            .fields()
            .binary_search_by_key(&field, |(candidate, _)| *candidate)
            .ok()
            .map(|index| &self.input.fields()[index].1)
    }

    fn bound_field(
        &self,
        binding: riffdb_contract_ir::BindingId,
        field: riffdb_types::FieldId,
    ) -> Option<CanonicalValue> {
        self.bound_field_ref(binding, field).cloned()
    }

    fn bound_field_ref(
        &self,
        binding: riffdb_contract_ir::BindingId,
        field: riffdb_types::FieldId,
    ) -> Option<&CanonicalValue> {
        self.selected_placeholders
            .iter()
            .find_map(|(candidate_binding, candidate_field, value)| {
                (*candidate_binding == binding && *candidate_field == field).then_some(value)
            })
    }

    fn collection_element(&self) -> Option<CanonicalValue> {
        self.element.cloned()
    }

    fn collection_element_ref(&self) -> Option<&CanonicalValue> {
        self.element
    }

    fn collection_element_field(&self, field: riffdb_types::FieldId) -> Option<CanonicalValue> {
        self.collection_element_field_ref(field).cloned()
    }

    fn collection_element_field_ref(
        &self,
        field: riffdb_types::FieldId,
    ) -> Option<&CanonicalValue> {
        let CanonicalValue::Record(record) = self.element? else {
            return None;
        };
        record
            .fields()
            .binary_search_by_key(&field, |(candidate, _)| *candidate)
            .ok()
            .map(|index| &record.fields()[index].1)
    }

    fn values_prevalidated(&self) -> bool {
        true
    }
}

/// Resolves selected targets from a snapshot's canonical entity key without
/// cloning the caller's normalized input.
pub fn resolve_selected_command_targets_ref<'input>(
    plan: &CommandPlan,
    schema: &riffdb_contract_ir::SchemaIr,
    input: &BorrowedInputCommandFacts<'input>,
    selected: Option<&EntityKey>,
) -> Result<BorrowedInputCommandFacts<'input>, EvaluationError> {
    if !input.matches_command(plan, input.normalized_input) {
        return Err(EvaluationError::Integrity);
    }
    let mut core = input.core.duplicate();
    resolve_selected_targets_core(plan, schema, input.normalized_input, selected, &mut core)?;
    Ok(BorrowedInputCommandFacts {
        plan_hash: input.plan_hash,
        normalized_input: input.normalized_input,
        core,
    })
}

/// Resolves selected targets from a snapshot's canonical entity key. No input,
/// partition, or conflict identity can be changed by this operation. The caller
/// must additionally validate the authoritative index and row observations.
pub fn resolve_selected_command_targets(
    plan: &CommandPlan,
    schema: &riffdb_contract_ir::SchemaIr,
    input: &InputDerivedCommandFacts,
    selected: Option<&EntityKey>,
) -> Result<CommandTargetFacts, EvaluationError> {
    if !input.matches_command(plan, &input.normalized_input) {
        return Err(EvaluationError::Integrity);
    }
    let mut core = DerivedTargetFactsCore {
        partition_key: input.0.partition_key.clone(),
        declared_conflict_keys: input.0.declared_conflict_keys.clone(),
        binding_entity_keys: input.0.binding_entity_keys.clone(),
        binding_plan_indices: input.0.binding_plan_indices.clone(),
        binding_element_ordinals: input.0.binding_element_ordinals.clone(),
        root_validation_entity_keys: input.0.root_validation_entity_keys.clone(),
        root_validation_plan_indices: input.0.root_validation_plan_indices.clone(),
        root_validation_element_ordinals: input.0.root_validation_element_ordinals.clone(),
        selection_prefix_values: input.0.selection_prefix_values.clone(),
    };
    resolve_selected_targets_core(plan, schema, &input.normalized_input, selected, &mut core)?;
    Ok(CommandTargetFacts {
        plan_hash: input.0.plan_hash,
        normalized_input: input.0.normalized_input.clone(),
        partition_key: core.partition_key,
        declared_conflict_keys: core.declared_conflict_keys,
        binding_entity_keys: core.binding_entity_keys,
        binding_plan_indices: core.binding_plan_indices,
        binding_element_ordinals: core.binding_element_ordinals,
        root_validation_entity_keys: core.root_validation_entity_keys,
        root_validation_plan_indices: core.root_validation_plan_indices,
        root_validation_element_ordinals: core.root_validation_element_ordinals,
        selection_prefix_values: core.selection_prefix_values,
    })
}

fn resolve_selected_targets_core(
    plan: &CommandPlan,
    schema: &riffdb_contract_ir::SchemaIr,
    normalized_input: &CanonicalRecord,
    selected: Option<&EntityKey>,
    resolved: &mut DerivedTargetFactsCore,
) -> Result<(), EvaluationError> {
    let (binding, selection) = plan.indexed_selection().ok_or(EvaluationError::Integrity)?;
    let Some(key) = selected else {
        return Ok(());
    };
    let entity = schema
        .entity(binding.entity_type())
        .ok_or(EvaluationError::Integrity)?;
    let components = binding
        .key_schema()
        .decode_entity(key)
        .map_err(|_| EvaluationError::Integrity)?;
    let values = SelectedKeyValues {
        input: NormalizedInputValues {
            input: normalized_input,
            element: None,
            selected_placeholders: &[],
        },
        binding: binding.id(),
        fields: entity.primary_key_fields(),
        components: &components,
    };
    let mut evaluator = ExpressionEvaluator::new(plan.expressions());
    let mut evaluation = evaluator.batch(&values);
    if derive_entity_key(
        binding.key_schema(),
        binding.key_expressions(),
        &mut evaluation,
    )? != *key
    {
        return Err(EvaluationError::Integrity);
    }
    if selection.mode() == riffdb_contract_ir::IndexedSelectionModeV1::Any {
        let mut declared_conflict_keys = Vec::with_capacity(
            plan.locality().conflict_keys().len() + plan.unique_conflicts().len(),
        );
        for derivation in plan.locality().conflict_keys() {
            let conflict_components = derivation
                .expressions()
                .iter()
                .map(|expression| evaluation.evaluate(*expression))
                .collect::<Result<Vec<_>, _>>()?;
            let conflict_key = derivation
                .schema()
                .encode_conflict(&conflict_components)
                .map_err(|_| EvaluationError::Integrity)?;
            declared_conflict_keys.push(conflict_key);
        }
        for derivation in plan.unique_conflicts() {
            let conflict_components = derivation
                .expressions()
                .iter()
                .map(|expression| evaluation.evaluate(*expression))
                .collect::<Result<Vec<_>, _>>()?;
            let conflict_key = derivation
                .schema()
                .encode_conflict(&conflict_components)
                .map_err(|_| EvaluationError::Integrity)?;
            declared_conflict_keys.push(conflict_key);
        }
        resolved.declared_conflict_keys = declared_conflict_keys;
    }
    let position = binding.id().get() as usize;
    if position > resolved.binding_entity_keys.len() {
        return Err(EvaluationError::Integrity);
    }
    resolved.binding_entity_keys.insert(position, key.clone());
    resolved
        .binding_plan_indices
        .insert(position, binding.id().get());
    resolved.binding_element_ordinals.insert(position, None);
    for (index, read) in plan.root_validation_reads().iter().enumerate() {
        if resolved
            .root_validation_plan_indices
            .contains(&(index as u32))
        {
            continue;
        }
        if read.source_binding() != binding.id() {
            return Err(EvaluationError::Integrity);
        }
        let key = derive_entity_key(read.key_schema(), read.key_expressions(), &mut evaluation)?;
        resolved.root_validation_entity_keys.insert(index, key);
        resolved
            .root_validation_plan_indices
            .insert(index, index as u32);
        resolved
            .root_validation_element_ordinals
            .insert(index, None);
    }
    Ok(())
}

struct SelectedKeyValues<'a> {
    input: NormalizedInputValues<'a>,
    binding: riffdb_contract_ir::BindingId,
    fields: &'a [riffdb_types::FieldId],
    components: &'a [CanonicalValue],
}
impl ExpressionValueSource for SelectedKeyValues<'_> {
    fn input_field(&self, field: riffdb_types::FieldId) -> Option<CanonicalValue> {
        self.input.input_field(field)
    }

    fn input_field_ref(&self, field: riffdb_types::FieldId) -> Option<&CanonicalValue> {
        self.input.input_field_ref(field)
    }

    fn bound_field(
        &self,
        binding: riffdb_contract_ir::BindingId,
        field: riffdb_types::FieldId,
    ) -> Option<CanonicalValue> {
        self.bound_field_ref(binding, field).cloned()
    }

    fn bound_field_ref(
        &self,
        binding: riffdb_contract_ir::BindingId,
        field: riffdb_types::FieldId,
    ) -> Option<&CanonicalValue> {
        if binding != self.binding {
            return None;
        }
        self.fields
            .iter()
            .position(|id| *id == field)
            .and_then(|position| self.components.get(position))
    }

    fn values_prevalidated(&self) -> bool {
        true
    }
}
