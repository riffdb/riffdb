//! Grammar-v1 command semantic validation over resolved typed HIR.

use std::collections::{BTreeMap, BTreeSet};

use riffdb_contract_ir::{BindingId, BindingMode, ExpressionKind, ValueTypeTag};
use riffdb_contract_syntax::Span;
use riffdb_types::FieldId;

use crate::diagnostic::{
    CompilerBoundResource, CompilerDiagnostic, CompilerDiagnosticCause, CompilerDiagnosticCode,
    CompilerDiagnostics,
};
use crate::hir::{
    HirBinding, HirCommand, HirDecisionAction, HirEffect, HirExpressionRoot, HirObjectField,
    HirOutcome, HirWorkflowLeaseOperation, TypedContractHir,
};
use crate::locality::{CommandExpressionInterner, command_expression_fingerprint};

fn lease_roots(operation: &HirWorkflowLeaseOperation) -> Vec<&HirExpressionRoot> {
    match operation {
        HirWorkflowLeaseOperation::Claim {
            owner,
            duration_seconds,
            expected_revision,
            ..
        } => vec![owner, duration_seconds, expected_revision],
        HirWorkflowLeaseOperation::Renew {
            owner,
            fencing_token,
            duration_seconds,
            expected_revision,
            ..
        } => vec![owner, fencing_token, duration_seconds, expected_revision],
        HirWorkflowLeaseOperation::Release {
            owner,
            fencing_token,
            expected_revision,
            ..
        }
        | HirWorkflowLeaseOperation::Fence {
            owner,
            fencing_token,
            expected_revision,
            ..
        } => vec![owner, fencing_token, expected_revision],
        HirWorkflowLeaseOperation::Expire {
            expected_revision, ..
        } => vec![expected_revision],
    }
}

fn lease_outcomes(operation: &HirWorkflowLeaseOperation) -> Vec<&HirOutcome> {
    match operation {
        HirWorkflowLeaseOperation::Claim {
            stale,
            unavailable,
            invalid,
            exhausted,
            ..
        } => vec![stale, unavailable, invalid, exhausted],
        HirWorkflowLeaseOperation::Renew {
            stale,
            invalid,
            expired,
            exhausted,
            ..
        } => vec![stale, invalid, expired, exhausted],
        HirWorkflowLeaseOperation::Release { stale, invalid, .. } => vec![stale, invalid],
        HirWorkflowLeaseOperation::Expire { stale, active, .. } => vec![stale, active],
        HirWorkflowLeaseOperation::Fence {
            stale,
            invalid,
            expired,
            ..
        } => vec![stale, invalid, expired],
    }
}

#[derive(Clone, Debug)]
struct BindingState {
    mode: BindingMode,
    key_fields: BTreeSet<FieldId>,
    initialized_fields: BTreeSet<FieldId>,
    required_create_fields: BTreeSet<FieldId>,
}

/// Validates all command-local semantics and dependency visibility.
pub(crate) fn validate_commands(hir: &TypedContractHir) -> Result<(), CompilerDiagnostics> {
    let mut diagnostics = Vec::new();
    for command in &hir.commands {
        validate_command(hir, command, &mut diagnostics);
    }
    if diagnostics.is_empty() {
        Ok(())
    } else {
        Err(CompilerDiagnostics::new(diagnostics).expect("nonempty diagnostics"))
    }
}

fn validate_command(
    hir: &TypedContractHir,
    command: &HirCommand,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    crate::indexed_selection::validate(hir, command, diagnostics);
    if !command.decisions.is_empty() {
        for effect in &command.effects {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidMutation,
                effect_span(effect),
            ));
        }
        let branch_bindings = command
            .decisions
            .iter()
            .flat_map(|decision| {
                decision
                    .when_arms
                    .iter()
                    .map(|arm| &arm.action)
                    .chain(std::iter::once(&decision.else_action))
            })
            .flat_map(|action| match action {
                HirDecisionAction::Apply { bindings, .. } => bindings.as_slice(),
                HirDecisionAction::NoEffect { .. } | HirDecisionAction::Reject(_) => &[],
            })
            .copied()
            .collect::<BTreeSet<_>>();
        for binding in command.bindings.iter().filter(|binding| {
            !matches!(
                binding.mode,
                BindingMode::Read | BindingMode::ObserveOrInitialize
            ) && !branch_bindings.contains(&binding.id)
        }) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidBinding,
                binding.span,
            ));
        }
    }
    validate_ordinary_delete_shape(hir, command, diagnostics);
    let mut cascade_bindings = command.bindings.iter().filter(|binding| {
        hir.entity(binding.entity_id).is_some_and(|entity| {
            matches!(
                entity.delete_policy.as_ref(),
                Some(crate::hir::HirDeletePolicy::Cascade { .. })
            )
        })
    });
    if let Some(first) = cascade_bindings.next() {
        validate_cascade_binding(hir, command, first, diagnostics);
        for binding in cascade_bindings {
            diagnostics.push(
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidDeletePolicy,
                    binding.entity_span,
                )
                .with_related_span(first.entity_span),
            );
        }
    }
    for binding in command
        .bindings
        .iter()
        .filter(|binding| binding.mode == BindingMode::Delete)
    {
        if hir
            .entity(binding.entity_id)
            .is_some_and(|entity| entity.delete_policy.is_none())
        {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidDeletePolicy,
                binding.entity_span,
            ));
        }
    }
    let mut restrict_failures = command
        .bindings
        .iter()
        .filter_map(|binding| binding.restriction_failure.as_ref());
    let _first_restrict_failure = restrict_failures.next();
    for failure in restrict_failures {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidDeletePolicy,
            failure.span,
        ));
    }
    let mut cascade_failures = command
        .bindings
        .iter()
        .filter_map(|binding| binding.cascade_failure.as_ref());
    let _first_cascade_failure = cascade_failures.next();
    for failure in cascade_failures {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidDeletePolicy,
            failure.span,
        ));
    }
    validate_binding_ownership(command, diagnostics);
    let effect_paths = command_effect_paths(command);
    let path_assignments = effect_paths
        .iter()
        .map(|path| effect_assignments(&path.effects))
        .collect::<Vec<_>>();
    validate_relationship_reads(hir, command, &effect_paths, &path_assignments, diagnostics);
    validate_unique_conflicts(hir, command, &effect_paths, &path_assignments, diagnostics);
    crate::write_guard::validate_write_spellings(hir, command, diagnostics);
    let secret_input = validate_idempotency(command, diagnostics);
    let mut states = command
        .bindings
        .iter()
        .filter_map(|binding| {
            let entity = hir.entity(binding.entity_id)?;
            let key_fields = entity.key_field_set();
            let initialized_fields = if matches!(
                binding.mode,
                BindingMode::Create | BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize
            ) {
                entity
                    .fields
                    .iter()
                    .filter_map(|field| {
                        (key_fields.contains(&field.id)
                            || field.value_type.is_optional()
                            || binding
                                .initializer
                                .iter()
                                .any(|initialized| initialized.id == field.id))
                        .then_some(field.id)
                    })
                    .collect()
            } else {
                entity.fields.iter().map(|field| field.id).collect()
            };
            let required_create_fields = if matches!(
                binding.mode,
                BindingMode::Create | BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize
            ) {
                entity
                    .fields
                    .iter()
                    .filter_map(|field| {
                        (!key_fields.contains(&field.id) && !field.value_type.is_optional())
                            .then_some(field.id)
                    })
                    .collect()
            } else {
                BTreeSet::new()
            };
            Some((
                binding.id,
                BindingState {
                    mode: binding.mode,
                    key_fields,
                    initialized_fields,
                    required_create_fields,
                },
            ))
        })
        .collect::<BTreeMap<_, _>>();

    let mut influential_roots = Vec::new();
    for binding in &command.bindings {
        influential_roots.extend(binding.arguments.iter());
        if let Some((_, _, prefix)) = &binding.selection {
            influential_roots.extend(prefix.iter());
        }
        influential_roots.extend(binding.initializer.iter().map(|field| &field.value));
        if let Some(failure) = &binding.failure {
            influential_roots.extend(failure.fields.iter().map(|field| &field.value));
        }
        if let Some(failure) = &binding.restriction_failure {
            influential_roots.extend(failure.fields.iter().map(|field| &field.value));
        }
        if let Some(failure) = &binding.cascade_failure {
            influential_roots.extend(failure.fields.iter().map(|field| &field.value));
        }
    }
    let mut outcomes = command
        .bindings
        .iter()
        .flat_map(|binding| {
            binding
                .failure
                .iter()
                .chain(binding.restriction_failure.iter())
                .chain(binding.cascade_failure.iter())
        })
        .collect::<Vec<_>>();
    for requirement in &command.requirements {
        validate_create_reads(command, &states, &requirement.condition, diagnostics);
        validate_create_object_reads(command, &states, &requirement.rejection.fields, diagnostics);
        influential_roots.push(&requirement.condition);
        influential_roots.extend(
            requirement
                .rejection
                .fields
                .iter()
                .map(|field| &field.value),
        );
        outcomes.push(&requirement.rejection);
    }

    let mut written = BTreeSet::new();
    for effect in &command.effects {
        match effect {
            HirEffect::Set {
                target_span,
                binding,
                field,
                value,
                ..
            } => {
                let Some(state) = states.get(binding) else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UnknownName,
                        *target_span,
                    ));
                    continue;
                };
                // Three unrelated author errors shared one message here, and each
                // has a different repair.
                let assignment_cause =
                    if matches!(state.mode, BindingMode::Read | BindingMode::Delete) {
                        Some(CompilerDiagnosticCause::AssignmentThroughUnwritableBinding)
                    } else if state.key_fields.contains(field) {
                        Some(CompilerDiagnosticCause::AssignmentToKeyField)
                    } else if !written.insert((*binding, *field)) {
                        Some(CompilerDiagnosticCause::DuplicateFieldAssignment)
                    } else {
                        None
                    };
                if let Some(cause) = assignment_cause {
                    diagnostics.push(
                        CompilerDiagnostic::new(
                            CompilerDiagnosticCode::InvalidMutation,
                            *target_span,
                        )
                        .with_cause(cause),
                    );
                    continue;
                }
                validate_create_reads(command, &states, value, diagnostics);
                influential_roots.push(value);
                states
                    .get_mut(binding)
                    .expect("binding state exists")
                    .initialized_fields
                    .insert(*field);
            }
            HirEffect::Embed {
                target_span,
                binding,
                field,
                value,
                model_identity,
                model_version,
            } => {
                let Some(state) = states.get(binding) else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UnknownName,
                        *target_span,
                    ));
                    continue;
                };
                // Three unrelated author errors shared one message here, and each
                // has a different repair.
                let assignment_cause =
                    if matches!(state.mode, BindingMode::Read | BindingMode::Delete) {
                        Some(CompilerDiagnosticCause::AssignmentThroughUnwritableBinding)
                    } else if state.key_fields.contains(field) {
                        Some(CompilerDiagnosticCause::AssignmentToKeyField)
                    } else if !written.insert((*binding, *field)) {
                        Some(CompilerDiagnosticCause::DuplicateFieldAssignment)
                    } else {
                        None
                    };
                if let Some(cause) = assignment_cause {
                    diagnostics.push(
                        CompilerDiagnostic::new(
                            CompilerDiagnosticCode::InvalidMutation,
                            *target_span,
                        )
                        .with_cause(cause),
                    );
                    continue;
                }
                for root in [value, model_identity, model_version] {
                    validate_create_reads(command, &states, root, diagnostics);
                    influential_roots.push(root);
                }
                states
                    .get_mut(binding)
                    .expect("binding state exists")
                    .initialized_fields
                    .insert(*field);
            }
            HirEffect::Emit { fields, .. } => {
                validate_create_object_reads(command, &states, fields, diagnostics);
                influential_roots.extend(fields.iter().map(|field| &field.value));
            }
            HirEffect::WorkflowTransition {
                transition_span,
                binding,
                state_field,
                expected_revision,
                stale,
                illegal,
                ..
            } => {
                let Some(state) = states.get(binding) else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UnknownName,
                        *transition_span,
                    ));
                    continue;
                };
                if !matches!(
                    state.mode,
                    BindingMode::Mutate
                        | BindingMode::InitOrMutate
                        | BindingMode::ObserveOrInitialize
                ) || state.key_fields.contains(state_field)
                    || !written.insert((*binding, *state_field))
                {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidWorkflowTransition,
                        *transition_span,
                    ));
                    continue;
                }
                validate_create_reads(command, &states, expected_revision, diagnostics);
                validate_create_object_reads(command, &states, &stale.fields, diagnostics);
                validate_create_object_reads(command, &states, &illegal.fields, diagnostics);
                influential_roots.push(expected_revision);
                influential_roots.extend(stale.fields.iter().map(|field| &field.value));
                influential_roots.extend(illegal.fields.iter().map(|field| &field.value));
                outcomes.push(stale);
                outcomes.push(illegal);
                states
                    .get_mut(binding)
                    .expect("binding state exists")
                    .initialized_fields
                    .insert(*state_field);
            }
            HirEffect::WorkflowLease {
                lease_span,
                binding,
                owner_field,
                expiry_field,
                fencing_token_field,
                attempt_field,
                operation,
                ..
            } => {
                let Some(state) = states.get(binding) else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UnknownName,
                        *lease_span,
                    ));
                    continue;
                };
                let written_fields = match operation.as_ref() {
                    HirWorkflowLeaseOperation::Claim { .. } => [
                        Some(*owner_field),
                        Some(*expiry_field),
                        Some(*fencing_token_field),
                        *attempt_field,
                    ],
                    HirWorkflowLeaseOperation::Renew { .. } => {
                        [Some(*expiry_field), None, None, None]
                    }
                    HirWorkflowLeaseOperation::Release { .. }
                    | HirWorkflowLeaseOperation::Expire { .. } => {
                        [Some(*owner_field), Some(*expiry_field), None, None]
                    }
                    HirWorkflowLeaseOperation::Fence { .. } => [None, None, None, None],
                };
                if !matches!(
                    state.mode,
                    BindingMode::Mutate
                        | BindingMode::InitOrMutate
                        | BindingMode::ObserveOrInitialize
                ) || written_fields.into_iter().flatten().any(|field| {
                    state.key_fields.contains(&field) || !written.insert((*binding, field))
                }) {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidWorkflowLease,
                        *lease_span,
                    ));
                    continue;
                }
                for root in lease_roots(operation) {
                    validate_create_reads(command, &states, root, diagnostics);
                    influential_roots.push(root);
                }
                for outcome in lease_outcomes(operation) {
                    validate_create_object_reads(command, &states, &outcome.fields, diagnostics);
                    influential_roots.extend(outcome.fields.iter().map(|field| &field.value));
                    outcomes.push(outcome);
                }
                states
                    .get_mut(binding)
                    .expect("binding state exists")
                    .initialized_fields
                    .extend(written_fields.into_iter().flatten());
            }
        }
    }
    for binding in command.bindings.iter().filter(|binding| {
        matches!(
            binding.mode,
            BindingMode::Mutate | BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize
        )
    }) {
        let lease_protected = hir
            .workflows
            .iter()
            .any(|workflow| workflow.entity_id == binding.entity_id && workflow.lease.is_some());
        let all_paths_fence = effect_paths
            .iter()
            .filter(|path| path.active_bindings.contains(&binding.id))
            .all(|path| {
                path.effects.iter().any(|effect| {
                    matches!(
                        effect,
                        HirEffect::WorkflowLease {
                            binding: lease_binding,
                            ..
                        } if *lease_binding == binding.id
                    )
                })
            });
        if lease_protected && !all_paths_fence {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidWorkflowLease,
                binding.span,
            ));
        }
    }
    let branch_bindings = command
        .decisions
        .iter()
        .flat_map(|decision| {
            decision
                .when_arms
                .iter()
                .map(|arm| &arm.action)
                .chain(std::iter::once(&decision.else_action))
        })
        .flat_map(|action| match action {
            HirDecisionAction::Apply { bindings, .. } => bindings.clone(),
            HirDecisionAction::NoEffect { .. } | HirDecisionAction::Reject(_) => Vec::new(),
        })
        .collect::<BTreeSet<_>>();
    for decision in &command.decisions {
        let mut predicate_spans = BTreeMap::new();
        for arm in &decision.when_arms {
            let fingerprint =
                command_expression_fingerprint(&command.expressions, arm.predicate.id);
            if let Some(first_span) = predicate_spans.insert(fingerprint, arm.predicate.span) {
                diagnostics.push(
                    CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidExpression,
                        arm.predicate.span,
                    )
                    .with_related_span(first_span),
                );
            }
            validate_create_reads(command, &states, &arm.predicate, diagnostics);
            influential_roots.push(&arm.predicate);
            analyze_decision_action(
                command,
                &states,
                decision.binding,
                &arm.action,
                &command.success,
                &mut influential_roots,
                &mut outcomes,
                diagnostics,
            );
        }
        analyze_decision_action(
            command,
            &states,
            decision.binding,
            &decision.else_action,
            &command.success,
            &mut influential_roots,
            &mut outcomes,
            diagnostics,
        );
    }
    validate_create_object_reads(command, &states, &command.success.fields, diagnostics);
    influential_roots.extend(command.success.fields.iter().map(|field| &field.value));
    outcomes.push(&command.success);

    for (binding_id, state) in &states {
        if matches!(state.mode, BindingMode::Create | BindingMode::InitOrMutate)
            && !branch_bindings.contains(binding_id)
            && !state
                .required_create_fields
                .is_subset(&state.initialized_fields)
        {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidCreation,
                command.span,
            ));
        }
    }
    validate_outcome_shapes(&outcomes, diagnostics);
    validate_secret_flows(hir, command, &outcomes, diagnostics);
    validate_secret_taint(secret_input, command, &influential_roots, diagnostics);
}

fn effect_span(effect: &HirEffect) -> Span {
    match effect {
        HirEffect::Set { target_span, .. } | HirEffect::Embed { target_span, .. } => *target_span,
        HirEffect::Emit { event_span, .. } => *event_span,
        HirEffect::WorkflowTransition {
            transition_span, ..
        } => *transition_span,
        HirEffect::WorkflowLease { lease_span, .. } => *lease_span,
    }
}

/// The binding an effect writes through, when it writes through one.
fn effect_target_binding(effect: &HirEffect) -> Option<BindingId> {
    match effect {
        HirEffect::Set { binding, .. }
        | HirEffect::Embed { binding, .. }
        | HirEffect::WorkflowTransition { binding, .. }
        | HirEffect::WorkflowLease { binding, .. } => Some(*binding),
        HirEffect::Emit { .. } => None,
    }
}

fn decision_effects(command: &HirCommand) -> Vec<&HirEffect> {
    command
        .decisions
        .iter()
        .flat_map(|decision| {
            decision
                .when_arms
                .iter()
                .map(|arm| &arm.action)
                .chain(std::iter::once(&decision.else_action))
        })
        .flat_map(|action| match action {
            HirDecisionAction::Apply { effects, .. } => effects.iter().collect::<Vec<_>>(),
            HirDecisionAction::NoEffect { .. } | HirDecisionAction::Reject(_) => Vec::new(),
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn analyze_decision_action<'a>(
    command: &'a HirCommand,
    base_states: &BTreeMap<BindingId, BindingState>,
    decision_binding: BindingId,
    action: &'a HirDecisionAction,
    success: &'a HirOutcome,
    influential_roots: &mut Vec<&'a HirExpressionRoot>,
    outcomes: &mut Vec<&'a HirOutcome>,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    match action {
        HirDecisionAction::NoEffect { .. } => {
            validate_create_object_reads(command, base_states, &success.fields, diagnostics);
        }
        HirDecisionAction::Reject(outcome) => {
            validate_create_object_reads(command, base_states, &outcome.fields, diagnostics);
            influential_roots.extend(outcome.fields.iter().map(|field| &field.value));
            outcomes.push(outcome);
        }
        HirDecisionAction::Apply {
            bindings, effects, ..
        } => {
            let mut states = base_states.clone();
            let mut written = BTreeSet::new();
            for effect in effects {
                // An arm finalizes only the bindings it owns and the binding
                // its decision consumes. A write through any other binding
                // would run on a path that never executed that binding's own
                // arm, including the lease operation a lease-protected entity
                // requires there (F-100). The executable IR refuses the plan;
                // name the write here so the refusal has a location. A shared
                // read binding keeps its own unwritable-binding refusal below.
                if let Some(target) = effect_target_binding(effect)
                    && target != decision_binding
                    && !bindings.contains(&target)
                    && let Some(owner) = command
                        .bindings
                        .iter()
                        .find(|binding| binding.id == target && binding.mode != BindingMode::Read)
                {
                    diagnostics.push(
                        CompilerDiagnostic::new(
                            CompilerDiagnosticCode::InvalidMutation,
                            effect_span(effect),
                        )
                        .with_related_span(owner.span)
                        .with_cause(CompilerDiagnosticCause::WriteOutsideOwningDecisionArm),
                    );
                    continue;
                }
                match effect {
                    HirEffect::Set {
                        target_span,
                        binding,
                        field,
                        value,
                        ..
                    } => {
                        let Some(state) = states.get(binding) else {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::UnknownName,
                                *target_span,
                            ));
                            continue;
                        };
                        // Three unrelated author errors shared one message here, and each
                        // has a different repair.
                        let assignment_cause =
                            if matches!(state.mode, BindingMode::Read | BindingMode::Delete) {
                                Some(CompilerDiagnosticCause::AssignmentThroughUnwritableBinding)
                            } else if state.key_fields.contains(field) {
                                Some(CompilerDiagnosticCause::AssignmentToKeyField)
                            } else if !written.insert((*binding, *field)) {
                                Some(CompilerDiagnosticCause::DuplicateFieldAssignment)
                            } else {
                                None
                            };
                        if let Some(cause) = assignment_cause {
                            diagnostics.push(
                                CompilerDiagnostic::new(
                                    CompilerDiagnosticCode::InvalidMutation,
                                    *target_span,
                                )
                                .with_cause(cause),
                            );
                            continue;
                        }
                        validate_create_reads(command, &states, value, diagnostics);
                        influential_roots.push(value);
                        states
                            .get_mut(binding)
                            .expect("decision binding state exists")
                            .initialized_fields
                            .insert(*field);
                    }
                    HirEffect::Embed {
                        target_span,
                        binding,
                        field,
                        value,
                        model_identity,
                        model_version,
                    } => {
                        let Some(state) = states.get(binding) else {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::UnknownName,
                                *target_span,
                            ));
                            continue;
                        };
                        // Three unrelated author errors shared one message here, and each
                        // has a different repair.
                        let assignment_cause =
                            if matches!(state.mode, BindingMode::Read | BindingMode::Delete) {
                                Some(CompilerDiagnosticCause::AssignmentThroughUnwritableBinding)
                            } else if state.key_fields.contains(field) {
                                Some(CompilerDiagnosticCause::AssignmentToKeyField)
                            } else if !written.insert((*binding, *field)) {
                                Some(CompilerDiagnosticCause::DuplicateFieldAssignment)
                            } else {
                                None
                            };
                        if let Some(cause) = assignment_cause {
                            diagnostics.push(
                                CompilerDiagnostic::new(
                                    CompilerDiagnosticCode::InvalidMutation,
                                    *target_span,
                                )
                                .with_cause(cause),
                            );
                            continue;
                        }
                        for root in [value, model_identity, model_version] {
                            validate_create_reads(command, &states, root, diagnostics);
                            influential_roots.push(root);
                        }
                        states
                            .get_mut(binding)
                            .expect("decision binding state exists")
                            .initialized_fields
                            .insert(*field);
                    }
                    HirEffect::Emit { fields, .. } => {
                        validate_create_object_reads(command, &states, fields, diagnostics);
                        influential_roots.extend(fields.iter().map(|field| &field.value));
                    }
                    HirEffect::WorkflowTransition {
                        transition_span,
                        binding,
                        state_field,
                        expected_revision,
                        stale,
                        illegal,
                        ..
                    } => {
                        let Some(state) = states.get(binding) else {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::UnknownName,
                                *transition_span,
                            ));
                            continue;
                        };
                        if !matches!(
                            state.mode,
                            BindingMode::Mutate
                                | BindingMode::InitOrMutate
                                | BindingMode::ObserveOrInitialize
                        ) || state.key_fields.contains(state_field)
                            || !written.insert((*binding, *state_field))
                        {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::InvalidWorkflowTransition,
                                *transition_span,
                            ));
                            continue;
                        }
                        validate_create_reads(command, &states, expected_revision, diagnostics);
                        validate_create_object_reads(command, &states, &stale.fields, diagnostics);
                        validate_create_object_reads(
                            command,
                            &states,
                            &illegal.fields,
                            diagnostics,
                        );
                        influential_roots.push(expected_revision);
                        influential_roots.extend(stale.fields.iter().map(|field| &field.value));
                        influential_roots.extend(illegal.fields.iter().map(|field| &field.value));
                        outcomes.push(stale);
                        outcomes.push(illegal);
                        states
                            .get_mut(binding)
                            .expect("decision binding state exists")
                            .initialized_fields
                            .insert(*state_field);
                    }
                    HirEffect::WorkflowLease {
                        lease_span,
                        binding,
                        owner_field,
                        expiry_field,
                        fencing_token_field,
                        attempt_field,
                        operation,
                        ..
                    } => {
                        let Some(state) = states.get(binding) else {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::UnknownName,
                                *lease_span,
                            ));
                            continue;
                        };
                        let written_fields = match operation.as_ref() {
                            HirWorkflowLeaseOperation::Claim { .. } => [
                                Some(*owner_field),
                                Some(*expiry_field),
                                Some(*fencing_token_field),
                                *attempt_field,
                            ],
                            HirWorkflowLeaseOperation::Renew { .. } => {
                                [Some(*expiry_field), None, None, None]
                            }
                            HirWorkflowLeaseOperation::Release { .. }
                            | HirWorkflowLeaseOperation::Expire { .. } => {
                                [Some(*owner_field), Some(*expiry_field), None, None]
                            }
                            HirWorkflowLeaseOperation::Fence { .. } => [None, None, None, None],
                        };
                        if !matches!(
                            state.mode,
                            BindingMode::Mutate
                                | BindingMode::InitOrMutate
                                | BindingMode::ObserveOrInitialize
                        ) || written_fields.into_iter().flatten().any(|field| {
                            state.key_fields.contains(&field) || !written.insert((*binding, field))
                        }) {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::InvalidWorkflowLease,
                                *lease_span,
                            ));
                            continue;
                        }
                        for root in lease_roots(operation) {
                            validate_create_reads(command, &states, root, diagnostics);
                            influential_roots.push(root);
                        }
                        for outcome in lease_outcomes(operation) {
                            validate_create_object_reads(
                                command,
                                &states,
                                &outcome.fields,
                                diagnostics,
                            );
                            influential_roots
                                .extend(outcome.fields.iter().map(|field| &field.value));
                            outcomes.push(outcome);
                        }
                        states
                            .get_mut(binding)
                            .expect("decision binding state exists")
                            .initialized_fields
                            .extend(written_fields.into_iter().flatten());
                    }
                }
            }
            let mut required = bindings.clone();
            required.push(decision_binding);
            for binding in required {
                if states.get(&binding).is_some_and(|state| {
                    !state
                        .required_create_fields
                        .is_subset(&state.initialized_fields)
                }) {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidCreation,
                        success.span,
                    ));
                }
            }
            validate_create_object_reads(command, &states, &success.fields, diagnostics);
        }
    }
}

fn validate_ordinary_delete_shape(
    hir: &TypedContractHir,
    command: &HirCommand,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    if command.collection_expansion.is_some() {
        // A bulk command deletes only in its element body (ADR-0107,
        // ADR-0126); the ordinary delete is admitted only outside a bulk
        // command (ADR-0151).
        for binding in command
            .bindings
            .iter()
            .filter(|binding| binding.mode == BindingMode::Delete && !binding.collection_local)
        {
            diagnostics.push(
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidDeletePolicy,
                    binding.entity_span,
                )
                .with_cause(CompilerDiagnosticCause::DeleteOutsideCollectionTemplate),
            );
        }
        return;
    }
    let deletes = command
        .bindings
        .iter()
        .filter(|binding| binding.mode == BindingMode::Delete)
        .collect::<Vec<_>>();
    let Some(first) = deletes.first().copied() else {
        return;
    };
    for binding in deletes.iter().skip(1) {
        diagnostics.push(
            CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidDeletePolicy,
                binding.entity_span,
            )
            .with_related_span(first.entity_span),
        );
    }
    for binding in &deletes {
        if hir.entity(binding.entity_id).is_none_or(|entity| {
            !matches!(
                entity.delete_policy.as_ref(),
                Some(crate::hir::HirDeletePolicy::NoInbound { .. })
            )
        }) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidDeletePolicy,
                binding.entity_span,
            ));
        }
    }
    for candidate in &command.bindings {
        if candidate.id == first.id || candidate.entity_id != first.entity_id {
            continue;
        }
        let same_target = candidate.arguments.len() == first.arguments.len()
            && candidate
                .arguments
                .iter()
                .zip(&first.arguments)
                .all(|(candidate, deleted)| {
                    command_expression_fingerprint(&command.expressions, candidate.id)
                        == command_expression_fingerprint(&command.expressions, deleted.id)
                });
        if same_target {
            diagnostics.push(
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidBinding,
                    candidate.entity_span,
                )
                .with_related_span(first.entity_span),
            );
        }
    }
}

fn validate_cascade_binding(
    hir: &TypedContractHir,
    command: &HirCommand,
    binding: &HirBinding,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    let Some(entity) = hir.entity(binding.entity_id) else {
        return;
    };
    let Some(crate::hir::HirDeletePolicy::Cascade { relationships, .. }) =
        entity.delete_policy.as_ref()
    else {
        return;
    };
    let Some(failure) = binding.cascade_failure.as_ref() else {
        return;
    };
    let cascade_cause = if binding.mode != BindingMode::Delete
        || !binding.collection_local
        || command.collection_expansion.is_none()
    {
        Some(CompilerDiagnosticCause::CascadeFailureOutsideCollectionDelete)
    } else if binding
        .failure
        .as_ref()
        .is_some_and(|ordinary| failure.id == ordinary.id)
    {
        Some(CompilerDiagnosticCause::CascadeFailureDuplicatesOrdinaryFailure)
    } else {
        None
    };
    if let Some(cause) = cascade_cause {
        diagnostics.push(
            CompilerDiagnostic::new(CompilerDiagnosticCode::InvalidDeletePolicy, failure.span)
                .with_cause(cause),
        );
        return;
    }
    let root_maximum = command
        .collection_expansion
        .as_ref()
        .map_or(0, |expansion| expansion.maximum_elements);
    let rows_per_root = relationships
        .iter()
        .try_fold(1usize, |count, relationship| {
            count.checked_add(relationship.maximum)
        });
    let total = rows_per_root.and_then(|count| count.checked_mul(root_maximum));
    match total {
        Some(actual)
            if actual > riffdb_contract_ir::MAX_COLLECTION_COMMAND_MUTATION_INSTANCES_V1 =>
        {
            diagnostics.push(CompilerDiagnostic::bound_exceeded(
                CompilerBoundResource::CollectionCommandMutationInstances,
                actual,
                riffdb_contract_ir::MAX_COLLECTION_COMMAND_MUTATION_INSTANCES_V1,
                failure.span,
            ));
        }
        None => diagnostics.push(CompilerDiagnostic::arithmetic_overflow(
            CompilerBoundResource::CollectionCommandMutationInstances,
            failure.span,
        )),
        Some(_) => {}
    }
}

fn validate_secret_flows(
    hir: &TypedContractHir,
    command: &HirCommand,
    outcomes: &[&HirOutcome],
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    for effect in command.effects.iter().chain(decision_effects(command)) {
        match effect {
            HirEffect::Set {
                spelling: _,
                target_span,
                binding,
                field,
                value,
                reveals,
                ..
            } => {
                let destination_is_secret = command
                    .bindings
                    .iter()
                    .find(|candidate| candidate.id == *binding)
                    .and_then(|binding| hir.entity(binding.entity_id))
                    .and_then(|entity| {
                        entity
                            .fields
                            .iter()
                            .find(|candidate| candidate.id == *field)
                    })
                    .is_some_and(|field| field.secret_span.is_some());
                validate_secret_flow(
                    hir,
                    command,
                    value,
                    reveals,
                    *target_span,
                    destination_is_secret,
                    diagnostics,
                );
            }
            HirEffect::Embed {
                target_span,
                binding,
                field,
                value,
                model_identity,
                model_version,
            } => {
                let destination_is_secret = command
                    .bindings
                    .iter()
                    .find(|candidate| candidate.id == *binding)
                    .and_then(|binding| hir.entity(binding.entity_id))
                    .and_then(|entity| {
                        entity
                            .fields
                            .iter()
                            .find(|candidate| candidate.id == *field)
                    })
                    .is_some_and(|field| field.secret_span.is_some());
                validate_secret_flow(
                    hir,
                    command,
                    value,
                    &[],
                    *target_span,
                    destination_is_secret,
                    diagnostics,
                );
                for metadata in [model_identity, model_version] {
                    validate_secret_flow(
                        hir,
                        command,
                        metadata,
                        &[],
                        *target_span,
                        false,
                        diagnostics,
                    );
                }
            }
            HirEffect::Emit { fields, .. } => {
                for field in fields {
                    validate_secret_flow(
                        hir,
                        command,
                        &field.value,
                        &field.reveals,
                        field.name_span,
                        false,
                        diagnostics,
                    );
                }
            }
            HirEffect::WorkflowTransition { .. } | HirEffect::WorkflowLease { .. } => {}
        }
    }
    for outcome in outcomes {
        for field in &outcome.fields {
            validate_secret_flow(
                hir,
                command,
                &field.value,
                &field.reveals,
                field.name_span,
                false,
                diagnostics,
            );
        }
    }
}

fn validate_secret_flow(
    hir: &TypedContractHir,
    command: &HirCommand,
    value: &HirExpressionRoot,
    reveals: &[crate::hir::HirSecretReveal],
    destination_span: riffdb_contract_syntax::Span,
    destination_is_secret: bool,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    let Ok(dependencies) = command.expressions.dependencies(value.id, value.span) else {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidIr,
            value.span,
        ));
        return;
    };
    let mut required = BTreeMap::new();
    for (binding_id, field_id) in dependencies.bound_fields() {
        let Some(binding) = command
            .bindings
            .iter()
            .find(|binding| binding.id == *binding_id)
        else {
            continue;
        };
        let Some(field) = hir
            .entity(binding.entity_id)
            .and_then(|entity| entity.fields.iter().find(|field| field.id == *field_id))
        else {
            continue;
        };
        if field.secret_span.is_some() {
            required.insert((*binding_id, *field_id), field.name_span);
        }
    }
    for binding_id in dependencies.complete_bindings() {
        let Some(binding) = command
            .bindings
            .iter()
            .find(|binding| binding.id == *binding_id)
        else {
            continue;
        };
        let Some(entity) = hir.entity(binding.entity_id) else {
            continue;
        };
        for field in entity
            .fields
            .iter()
            .filter(|field| field.secret_span.is_some())
        {
            required.insert((*binding_id, field.id), field.name_span);
        }
    }

    let declared = reveals
        .iter()
        .map(|reveal| ((reveal.binding, reveal.field), reveal))
        .collect::<BTreeMap<_, _>>();
    if destination_is_secret {
        for reveal in reveals {
            diagnostics.push(
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidSecretReveal,
                    reveal.annotation_span,
                )
                .with_related_span(destination_span),
            );
        }
        return;
    }
    for (source, source_span) in &required {
        if !declared.contains_key(source) {
            diagnostics.push(
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidSecretReveal,
                    destination_span,
                )
                .with_related_span(*source_span),
            );
        }
    }
    for (source, reveal) in declared {
        if !required.contains_key(&source) {
            diagnostics.push(
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidSecretReveal,
                    reveal.annotation_span,
                )
                .with_related_span(destination_span),
            );
        }
    }
}

fn validate_unique_conflicts(
    hir: &TypedContractHir,
    command: &HirCommand,
    effect_paths: &[CommandEffectPath<'_>],
    path_assignments: &[BTreeMap<(BindingId, FieldId), &HirExpressionRoot>],
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    for (path, assignments) in effect_paths.iter().zip(path_assignments) {
        for binding in command.bindings.iter().filter(|binding| {
            path.active_bindings.contains(&binding.id)
                && matches!(
                    binding.mode,
                    BindingMode::Create
                        | BindingMode::Mutate
                        | BindingMode::InitOrMutate
                        | BindingMode::ObserveOrInitialize
                )
        }) {
            let Some(entity) = hir.entity(binding.entity_id) else {
                continue;
            };
            for unique in entity.indexes.iter().filter(|index| index.unique) {
                let changes = matches!(
                    binding.mode,
                    BindingMode::Create
                        | BindingMode::InitOrMutate
                        | BindingMode::ObserveOrInitialize
                ) || unique
                    .fields
                    .iter()
                    .any(|field| assignments.contains_key(&(binding.id, field.0)));
                if !changes {
                    continue;
                }
                let values = resulting_field_values(binding, entity, &unique.fields, assignments);
                let input_computable = values.is_some_and(|values| {
                    values.iter().all(|value| {
                        command
                            .expressions
                            .dependencies(value.id, value.span)
                            .is_ok_and(|dependencies| dependencies.is_input_computable())
                    })
                });
                if !input_computable {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UniqueKeyNotInputComputable,
                        unique.span,
                    ));
                }
            }
        }
    }
}

fn validate_relationship_reads(
    hir: &TypedContractHir,
    command: &HirCommand,
    effect_paths: &[CommandEffectPath<'_>],
    path_assignments: &[BTreeMap<(BindingId, FieldId), &HirExpressionRoot>],
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    let mut interner = CommandExpressionInterner::default();
    for (path, assignments) in effect_paths.iter().zip(path_assignments) {
        for source_binding in command.bindings.iter().filter(|binding| {
            path.active_bindings.contains(&binding.id)
                && matches!(
                    binding.mode,
                    BindingMode::Create
                        | BindingMode::Mutate
                        | BindingMode::InitOrMutate
                        | BindingMode::ObserveOrInitialize
                )
        }) {
            let Some(source_entity) = hir.entity(source_binding.entity_id) else {
                continue;
            };
            for relationship in &source_entity.relationships {
                let changes_relationship = matches!(
                    source_binding.mode,
                    BindingMode::Create
                        | BindingMode::InitOrMutate
                        | BindingMode::ObserveOrInitialize
                ) || relationship
                    .source_fields
                    .iter()
                    .any(|field| assignments.contains_key(&(source_binding.id, field.0)));
                if !changes_relationship {
                    continue;
                }
                let resulting_values = resulting_field_values(
                    source_binding,
                    source_entity,
                    &relationship.source_fields,
                    assignments,
                );
                let qualifying_target = resulting_values.as_ref().is_some_and(|values| {
                    let expected_ids = values
                        .iter()
                        .map(|expected| interner.intern(&command.expressions, expected.id))
                        .collect::<Vec<_>>();
                    command.bindings.iter().any(|target| {
                        path.accessible_bindings.contains(&target.id)
                            && target.id < source_binding.id
                            && matches!(
                                target.mode,
                                BindingMode::Read
                                    | BindingMode::Mutate
                                    | BindingMode::Create
                                    | BindingMode::InitOrMutate
                                    | BindingMode::ObserveOrInitialize
                            )
                            && target.entity_id == relationship.target_entity
                            && target.arguments.len() == expected_ids.len()
                            && target.arguments.iter().zip(&expected_ids).all(
                                |(actual, expected)| {
                                    interner.intern(&command.expressions, actual.id) == *expected
                                },
                            )
                    })
                });
                if !qualifying_target {
                    diagnostics.push(
                        CompilerDiagnostic::new(
                            CompilerDiagnosticCode::MissingRelationshipRead,
                            relationship.name_span,
                        )
                        .with_related_span(source_binding.span),
                    );
                }
            }
        }
    }
}

struct CommandEffectPath<'a> {
    active_bindings: BTreeSet<BindingId>,
    accessible_bindings: BTreeSet<BindingId>,
    effects: Vec<&'a HirEffect>,
}

fn command_effect_paths(command: &HirCommand) -> Vec<CommandEffectPath<'_>> {
    if command.decisions.is_empty() {
        let bindings = command.bindings.iter().map(|binding| binding.id).collect();
        return vec![CommandEffectPath {
            active_bindings: bindings,
            accessible_bindings: command.bindings.iter().map(|binding| binding.id).collect(),
            effects: command.effects.iter().collect(),
        }];
    }
    let branch_bindings = command
        .decisions
        .iter()
        .flat_map(|decision| {
            decision
                .when_arms
                .iter()
                .map(|arm| &arm.action)
                .chain(std::iter::once(&decision.else_action))
        })
        .flat_map(|action| match action {
            HirDecisionAction::Apply { bindings, .. } => bindings.iter().copied(),
            HirDecisionAction::NoEffect { .. } | HirDecisionAction::Reject(_) => [].iter().copied(),
        })
        .collect::<BTreeSet<_>>();
    let common = command
        .bindings
        .iter()
        .map(|binding| binding.id)
        .filter(|binding| !branch_bindings.contains(binding))
        .collect::<BTreeSet<_>>();
    command
        .decisions
        .iter()
        .flat_map(|decision| {
            decision
                .when_arms
                .iter()
                .map(|arm| &arm.action)
                .chain(std::iter::once(&decision.else_action))
                .filter_map(|action| match action {
                    HirDecisionAction::Apply {
                        bindings, effects, ..
                    } => {
                        let mut active = bindings.iter().copied().collect::<BTreeSet<_>>();
                        active.insert(decision.binding);
                        let mut accessible = common.clone();
                        accessible.extend(bindings.iter().copied());
                        Some(CommandEffectPath {
                            active_bindings: active,
                            accessible_bindings: accessible,
                            effects: effects.iter().collect(),
                        })
                    }
                    HirDecisionAction::NoEffect { .. } | HirDecisionAction::Reject(_) => None,
                })
        })
        .collect()
}

fn effect_assignments<'a>(
    effects: &[&'a HirEffect],
) -> BTreeMap<(BindingId, FieldId), &'a HirExpressionRoot> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            HirEffect::Set {
                binding,
                field,
                value,
                ..
            }
            | HirEffect::Embed {
                binding,
                field,
                value,
                ..
            } => Some(((*binding, *field), value)),
            HirEffect::Emit { .. }
            | HirEffect::WorkflowTransition { .. }
            | HirEffect::WorkflowLease { .. } => None,
        })
        .collect()
}

fn resulting_field_values<'a, T>(
    binding: &'a HirBinding,
    entity: &'a crate::hir::HirEntity,
    fields: &'a [T],
    assignments: &BTreeMap<(BindingId, FieldId), &'a HirExpressionRoot>,
) -> Option<Vec<&'a HirExpressionRoot>>
where
    T: Copy + Into<(FieldId, Span)>,
{
    fields
        .iter()
        .map(|field| {
            let (field, _) = (*field).into();
            assignments
                .get(&(binding.id, field))
                .copied()
                .or_else(|| {
                    binding
                        .initializer
                        .iter()
                        .find(|initialized| initialized.id == field)
                        .map(|initialized| &initialized.value)
                })
                .or_else(|| {
                    entity
                        .key_fields
                        .iter()
                        .position(|key| *key == field)
                        .and_then(|position| binding.arguments.get(position))
                })
        })
        .collect()
}

fn validate_binding_ownership(command: &HirCommand, diagnostics: &mut Vec<CompilerDiagnostic>) {
    let has_mutable_binding = command.bindings.iter().any(|binding| {
        matches!(
            binding.mode,
            BindingMode::Mutate
                | BindingMode::Create
                | BindingMode::InitOrMutate
                | BindingMode::Delete
        )
    });
    if !command.bindings.is_empty() && (command.effects.is_empty() || has_mutable_binding) {
        return;
    }

    let span = command
        .effects
        .first()
        .map_or(command.span, |effect| match effect {
            HirEffect::Set { target_span, .. } => *target_span,
            HirEffect::Embed { target_span, .. } => *target_span,
            HirEffect::Emit { event_span, .. } => *event_span,
            HirEffect::WorkflowTransition {
                transition_span, ..
            } => *transition_span,
            HirEffect::WorkflowLease { lease_span, .. } => *lease_span,
        });
    diagnostics.push(CompilerDiagnostic::new(
        CompilerDiagnosticCode::InvalidBinding,
        span,
    ));
}

fn validate_idempotency(
    command: &HirCommand,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) -> Option<FieldId> {
    let mutating = command.bindings.iter().any(|binding| {
        matches!(
            binding.mode,
            BindingMode::Mutate
                | BindingMode::Create
                | BindingMode::InitOrMutate
                | BindingMode::ObserveOrInitialize
                | BindingMode::Delete
        )
    }) || !command.effects.is_empty()
        || !command.decisions.is_empty();
    if command.invocation_class == riffdb_contract_ir::CommandInvocationClass::Reimport {
        if command.idempotency.is_some() {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidIdempotency,
                command.span,
            ));
        }
        return None;
    }
    let Some(idempotency) = &command.idempotency else {
        if mutating {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingIdempotency,
                command.span,
            ));
        }
        return None;
    };
    let Some(node) = idempotency.expressions.node(idempotency.root.id) else {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidIdempotency,
            idempotency.root.span,
        ));
        return None;
    };
    let ExpressionKind::InputField(field_id) = node.kind else {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidIdempotency,
            idempotency.root.span,
        ));
        return None;
    };
    let Some(input) = command
        .inputs
        .iter()
        .find(|input| input.field.id == field_id)
    else {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidIdempotency,
            idempotency.root.span,
        ));
        return None;
    };
    let valid = match input.field.value_type.tag() {
        ValueTypeTag::Uuid => true,
        ValueTypeTag::String => input
            .field
            .value_type
            .byte_bound()
            .is_some_and(|maximum| (1..=128).contains(&maximum)),
        _ => false,
    };
    if valid {
        Some(field_id)
    } else {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidIdempotency,
            idempotency.root.span,
        ));
        None
    }
}

fn validate_create_object_reads(
    command: &HirCommand,
    states: &BTreeMap<BindingId, BindingState>,
    fields: &[HirObjectField],
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    for field in fields {
        validate_create_reads(command, states, &field.value, diagnostics);
    }
}

fn validate_create_reads(
    command: &HirCommand,
    states: &BTreeMap<BindingId, BindingState>,
    root: &HirExpressionRoot,
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    let Ok(dependencies) = command.expressions.dependencies(root.id, root.span) else {
        diagnostics.push(CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidIr,
            root.span,
        ));
        return;
    };
    for (binding, field) in dependencies.bound_fields() {
        if states.get(binding).is_some_and(|state| {
            matches!(state.mode, BindingMode::Create | BindingMode::InitOrMutate)
                && !state.initialized_fields.contains(field)
        }) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidCreation,
                root.span,
            ));
        }
    }
    for binding in dependencies.complete_bindings() {
        if states.get(binding).is_some_and(|state| {
            matches!(state.mode, BindingMode::Create | BindingMode::InitOrMutate)
                && !state
                    .required_create_fields
                    .is_subset(&state.initialized_fields)
        }) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidCreation,
                root.span,
            ));
        }
    }
}

fn validate_outcome_shapes(outcomes: &[&HirOutcome], diagnostics: &mut Vec<CompilerDiagnostic>) {
    let mut by_id = BTreeMap::<_, Vec<&HirOutcome>>::new();
    for outcome in outcomes {
        by_id.entry(outcome.id).or_default().push(outcome);
    }
    for occurrences in by_id.values() {
        let field_names = occurrences
            .iter()
            .flat_map(|outcome| outcome.fields.iter().map(|field| field.name.clone()))
            .collect::<BTreeSet<_>>();
        for name in field_names {
            let present = occurrences
                .iter()
                .filter_map(|outcome| outcome.fields.iter().find(|field| field.name == name))
                .collect::<Vec<_>>();
            let inconsistent_type = present
                .windows(2)
                .any(|pair| pair[0].value.value_type != pair[1].value.value_type);
            let missing_required = present.len() != occurrences.len()
                && present
                    .iter()
                    .any(|field| !field.value.value_type.is_optional());
            if inconsistent_type || missing_required {
                let span = present
                    .get(1)
                    .map_or(occurrences[0].span, |field| field.name_span);
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidOutcome,
                    span,
                ));
            }
        }
    }
}

fn validate_secret_taint(
    secret_input: Option<FieldId>,
    command: &HirCommand,
    roots: &[&HirExpressionRoot],
    diagnostics: &mut Vec<CompilerDiagnostic>,
) {
    let Some(secret_input) = secret_input else {
        return;
    };
    for root in roots {
        if command
            .expressions
            .dependencies(root.id, root.span)
            .is_ok_and(|dependencies| dependencies.input_fields().contains(&secret_input))
        {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidIdempotency,
                root.span,
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use riffdb_contract_syntax::parse_contract;

    use super::*;
    use crate::hir::lower_contract_hir;
    use crate::symbols::allocate_genesis_symbols;
    use crate::typecheck::resolve_declared_types;

    fn validate(source: &str) -> Result<(), CompilerDiagnostics> {
        let document = parse_contract(source).expect("valid syntax");
        let symbols = allocate_genesis_symbols(&document)?;
        let types = resolve_declared_types(&document, &symbols)?;
        let hir = lower_contract_hir(&document, &symbols, &types)?;
        validate_commands(&hir)
    }

    #[test]
    fn canonical_budget_commands_validate() {
        validate(include_str!("../../../contracts/examples/budget.riff")).expect("budget commands");
    }

    #[test]
    fn direct_uuid_idempotency_input_is_valid() {
        validate(
            r#"
contract UuidIdempotency version 1 {
  entity Row { key (id: uuid) field value: i64 }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Change {
    input request_key: uuid
    input id: uuid
    idempotency_key request_key
    mutate Row(id) as row else Missing { id: id }
    overwrite row.value = 1
    return Changed { row: row }
  }
}
"#,
        )
        .expect("UUID idempotency command");
    }

    #[test]
    fn idempotency_secret_cannot_influence_event_or_outcome() {
        let source = r#"
contract Invalid version 1 {
  entity Row { key (id: uuid) field value: i64 }
  event Changed { leaked: string<128> }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Change {
    input idempotency_key: string<128>
    input id: uuid
    idempotency_key idempotency_key
    mutate Row(id) as row else Missing { id: id }
    overwrite row.value = 1
    emit Changed { leaked: idempotency_key }
    return ChangedOutcome { row: row }
  }
}
"#;
        let diagnostics = validate(source).expect_err("secret leak rejects");
        assert!(
            diagnostics.as_slice().iter().any(|diagnostic| {
                diagnostic.code() == CompilerDiagnosticCode::InvalidIdempotency
            })
        );
    }

    #[test]
    fn create_requires_every_nonoptional_nonkey_field_once() {
        let source = r#"
contract Invalid version 1 {
  entity Row { key (id: uuid) field first: i64 field second: i64 }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command Create {
    input idempotency_key: string<128>
    input id: uuid
    idempotency_key idempotency_key
    create Row(id) as row else Exists { id: id }
    set row.first = 1
    return Created { row: row }
  }
}
"#;
        let diagnostics = validate(source).expect_err("incomplete create rejects");
        assert!(
            diagnostics
                .as_slice()
                .iter()
                .any(|diagnostic| { diagnostic.code() == CompilerDiagnosticCode::InvalidCreation })
        );
    }

    #[test]
    fn binding_failure_payloads_reject_binding_and_transaction_dependencies() {
        for forbidden in ["first_row", "second_row", "tx.time"] {
            let source = format!(
                r#"
contract Invalid version 1 {{
  entity Row {{ key (id: uuid) field value: i64 }}
  aggregate Rows {{ root Row partition_by id conflict_key (id) }}
  command ReadTwo {{
    input first_id: uuid
    input second_id: uuid
    read Row(first_id) as first_row else MissingFirst {{ leaked: {forbidden} }}
    read Row(second_id) as second_row else MissingSecond {{ id: second_id }}
    return Found {{}}
  }}
}}
"#
            );
            let diagnostics = validate(&source).expect_err("failure dependency rejects");
            let forbidden_start = source
                .find(&format!("leaked: {forbidden}"))
                .expect("payload marker")
                + "leaked: ".len();
            assert!(diagnostics.as_slice().iter().any(|diagnostic| {
                diagnostic.code() == CompilerDiagnosticCode::UnknownName
                    && diagnostic.primary_span().start() as usize == forbidden_start
            }));
        }
    }
}
