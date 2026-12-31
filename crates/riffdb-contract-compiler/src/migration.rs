//! Exact-parent migration compilation and proof coverage.

use std::collections::{BTreeMap, BTreeSet};

use riffdb_contract_ir::{
    CompatibilityClass, CompatibilityCode, CompatibilityEntry, ContractBundle, ContractCandidateV1,
    EntitySchema, ExpressionArena, FieldSchema, MigrationBundleV1, MigrationConversionV1,
    MigrationEnumMappingV1, MigrationExpressionV1, MigrationResourceBoundsV1, MigrationStepId,
    MigrationStepKindV1, MigrationStepV1, StableIdNamespaceTag, StableIdentity,
    StableIdentityRename, ValueType, compare_successor,
};
use riffdb_contract_syntax::ast::Expression;
use riffdb_contract_syntax::{
    MigrationAcknowledgementKind, MigrationDeclaration, MigrationDocument, MigrationEnumMap,
    MigrationIdentityKind, MigrationTransformClause,
};
use riffdb_contract_syntax::{Span, Spanned, parse_migration};
use riffdb_types::{ContractVersion, EntityTypeId, FieldId, hash_migration_source};

use crate::compiler::CompilationError;
use crate::diagnostic::{
    CompilerDiagnostic, CompilerDiagnosticCause, CompilerDiagnosticCode, CompilerDiagnostics,
};
use crate::expression_lowering::{ExpressionLowerer, ExpressionScope};
use crate::symbols::GenesisSymbols;

/// Binds the rename declarations that must participate in successor ID allocation.
pub(crate) fn bind_identity_renames(
    document: &MigrationDocument,
    parent: &ContractBundle,
) -> Result<Vec<StableIdentityRename>, CompilationError> {
    let mut renames = Vec::new();
    let mut diagnostics = Vec::new();
    for declaration in &document.migration.value.declarations {
        let MigrationDeclaration::Rename(rename) = &declaration.value else {
            continue;
        };
        let Some(from) = resolve_parent_identity(
            parent,
            rename.kind.value,
            &rename
                .old_path
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>(),
        ) else {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingMigrationProof,
                declaration.span,
            ));
            continue;
        };
        let to = StableIdentity::new(from.namespace().clone(), rename.new_name.value.clone())
            .and_then(|to| StableIdentityRename::new(from, to))
            .map_err(|_| {
                semantic_error(
                    CompilerDiagnosticCode::InvalidMigrationIdentity,
                    declaration.span,
                )
            })?;
        renames.push(to);
    }
    if diagnostics.is_empty() {
        Ok(renames)
    } else {
        Err(CompilationError::Semantic(
            CompilerDiagnostics::new(diagnostics).expect("rename diagnostics are nonempty"),
        ))
    }
}

/// Compiles one direct-parent migration source into a canonical typed artifact.
pub fn compile_migration_source(
    source: &str,
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> Result<MigrationBundleV1, CompilationError> {
    let document = parse_migration(source).map_err(CompilationError::Syntax)?;
    validate_identity(&document, parent, candidate)?;
    let direct_compatibility = direct_successor_compatibility(parent, candidate)
        .map_err(|()| semantic_error(CompilerDiagnosticCode::InvalidIr, document.migration.span))?;
    if let Some((_, cause)) = incompatible_command_change(&direct_compatibility, parent, candidate)
    {
        return Err(semantic_error_with_cause(
            CompilerDiagnosticCode::UnsupportedMigrationStep,
            document.migration.span,
            cause,
        ));
    }
    if !supported_gate_c_schema_diff(parent, candidate)
        || direct_compatibility
            .entries()
            .iter()
            .any(|entry| !migration_compatible_finding(entry, parent, candidate))
    {
        return Err(semantic_error(
            CompilerDiagnosticCode::UnsupportedMigrationStep,
            document.migration.span,
        ));
    }

    let required_fields = required_field_additions(parent, candidate);
    let required_rekeys = required_rekey_entities(parent, candidate);
    let required_acknowledgements = required_aggregate_acknowledgements(parent, candidate);
    let required_role_acknowledgements = required_role_acknowledgements(parent, candidate);
    let required_row_policy_acknowledgements =
        required_row_policy_acknowledgements(parent, candidate);
    let symbols = migration_symbols(candidate);
    let mut proofs = BTreeMap::<(EntityTypeId, FieldId), (Span, MigrationStepKindV1)>::new();
    let mut declaration_steps = Vec::<(String, MigrationStepKindV1)>::new();
    let mut rekeys = BTreeMap::<EntityTypeId, Span>::new();
    let mut acknowledgements = BTreeMap::<(AggregateAcknowledgement, u32), Span>::new();
    let mut role_acknowledgements = BTreeMap::<String, Span>::new();
    let mut row_policy_acknowledgements = BTreeMap::<String, Span>::new();
    let mut covered_removed = BTreeSet::<StableIdentity>::new();
    let mut diagnostics = Vec::new();

    for declaration in &document.migration.value.declarations {
        if let MigrationDeclaration::Rename(rename) = &declaration.value {
            let one = MigrationDocument {
                migration: Spanned::new(
                    riffdb_contract_syntax::Migration {
                        lineage: document.migration.value.lineage.clone(),
                        from: document.migration.value.from.clone(),
                        to: document.migration.value.to.clone(),
                        declarations: vec![declaration.clone()],
                    },
                    document.migration.span,
                ),
            };
            match bind_identity_renames(&one, parent) {
                Ok(bound) => {
                    let Some(rename_identity) = bound.into_iter().next() else {
                        diagnostics.push(CompilerDiagnostic::new(
                            CompilerDiagnosticCode::MissingMigrationProof,
                            declaration.span,
                        ));
                        continue;
                    };
                    let Some(stable_id) = candidate.ledger().active_id(rename_identity.to()) else {
                        diagnostics.push(CompilerDiagnostic::new(
                            CompilerDiagnosticCode::MissingMigrationProof,
                            declaration.span,
                        ));
                        continue;
                    };
                    if !candidate.ledger().aliases().iter().any(|alias| {
                        alias.identity() == rename_identity.from() && alias.id() == stable_id
                    }) {
                        diagnostics.push(CompilerDiagnostic::new(
                            CompilerDiagnosticCode::MissingMigrationProof,
                            declaration.span,
                        ));
                        continue;
                    }
                    let owner_kind = rename_identity.to().namespace().owner_kind();
                    let owner_ids = rename_identity.to().namespace().owner_ids().to_vec();
                    declaration_steps.push((
                        format!(
                            "01:{:02x}:{stable_id:010}:{:02x}:{}",
                            rename_identity.to().namespace().tag() as u8,
                            owner_kind,
                            format_owner_ids_key(&owner_ids),
                        ),
                        MigrationStepKindV1::RenameIdentity {
                            namespace: rename_identity.to().namespace().tag(),
                            owner_kind,
                            owner_ids,
                            stable_id,
                            new_name: rename.new_name.value.clone(),
                        },
                    ));
                    covered_removed.insert(rename_identity.from().clone());
                }
                Err(_) => diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidMigrationIdentity,
                    declaration.span,
                )),
            }
            continue;
        }
        if let MigrationDeclaration::Retire(retirement) = &declaration.value {
            let path = retirement
                .path
                .iter()
                .map(|part| part.value.as_str())
                .collect::<Vec<_>>();
            let Some(identity) = resolve_parent_identity(parent, retirement.kind.value, &path)
            else {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnnecessaryMigrationProof,
                    declaration.span,
                ));
                continue;
            };
            let Some(stable_id) = ledger_identity_id(parent, &identity) else {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::InvalidMigrationIdentity,
                    declaration.span,
                ));
                continue;
            };
            if !ledger_identity_is_tombstone(candidate, &identity, stable_id) {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnnecessaryMigrationProof,
                    declaration.span,
                ));
                continue;
            }
            covered_removed.extend(retirement_identity_closure(parent, &identity, stable_id));
            let owner_kind = identity.namespace().owner_kind();
            let owner_ids = identity.namespace().owner_ids().to_vec();
            declaration_steps.push((
                format!(
                    "02:{:02x}:{stable_id:010}:{:02x}:{}",
                    identity.namespace().tag() as u8,
                    owner_kind,
                    format_owner_ids_key(&owner_ids),
                ),
                MigrationStepKindV1::RetireIdentity {
                    namespace: identity.namespace().tag(),
                    owner_kind,
                    owner_ids,
                    stable_id,
                },
            ));
            continue;
        }
        if let MigrationDeclaration::EnumMap(mapping) = &declaration.value {
            match lower_enum_map(mapping, parent, candidate) {
                Ok((kind, removed)) => {
                    covered_removed.extend(removed);
                    let enum_id = match &kind {
                        MigrationStepKindV1::MapEnum { enumeration, .. } => enumeration.get(),
                        _ => unreachable!("enum lowering returns enum map"),
                    };
                    declaration_steps.push((format!("13:{enum_id:010}"), kind));
                }
                Err(code) => diagnostics.push(CompilerDiagnostic::new(code, declaration.span)),
            }
            continue;
        }
        if let MigrationDeclaration::Acknowledge(acknowledgement) = &declaration.value {
            match acknowledgement.kind.value {
                MigrationAcknowledgementKind::Role => {
                    let name = acknowledgement.aggregate.value.clone();
                    if !required_role_acknowledgements.contains(&name) {
                        diagnostics.push(CompilerDiagnostic::new(
                            CompilerDiagnosticCode::UnnecessaryMigrationProof,
                            acknowledgement.aggregate.span,
                        ));
                        continue;
                    }
                    if let Some(first) =
                        role_acknowledgements.insert(name.clone(), declaration.span)
                    {
                        diagnostics.push(
                            CompilerDiagnostic::new(
                                CompilerDiagnosticCode::DuplicateMigrationProof,
                                declaration.span,
                            )
                            .with_related_span(first),
                        );
                        continue;
                    }
                    declaration_steps.push((
                        format!("73:{name}"),
                        MigrationStepKindV1::AcknowledgeRole { name },
                    ));
                    continue;
                }
                MigrationAcknowledgementKind::RowPolicy => {
                    let name = acknowledgement.aggregate.value.clone();
                    if !required_row_policy_acknowledgements.contains(&name) {
                        diagnostics.push(CompilerDiagnostic::new(
                            CompilerDiagnosticCode::UnnecessaryMigrationProof,
                            acknowledgement.aggregate.span,
                        ));
                        continue;
                    }
                    if let Some(first) =
                        row_policy_acknowledgements.insert(name.clone(), declaration.span)
                    {
                        diagnostics.push(
                            CompilerDiagnostic::new(
                                CompilerDiagnosticCode::DuplicateMigrationProof,
                                declaration.span,
                            )
                            .with_related_span(first),
                        );
                        continue;
                    }
                    declaration_steps.push((
                        format!("74:{name}"),
                        MigrationStepKindV1::AcknowledgeRowPolicy { name },
                    ));
                    continue;
                }
                MigrationAcknowledgementKind::Repartition
                | MigrationAcknowledgementKind::Aggregate
                | MigrationAcknowledgementKind::Conflict => {}
            }
            let Some(aggregate) = candidate
                .schema()
                .aggregates()
                .iter()
                .find(|aggregate| aggregate.name() == acknowledgement.aggregate.value)
            else {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnnecessaryMigrationProof,
                    acknowledgement.aggregate.span,
                ));
                continue;
            };
            let aggregate_kind = match acknowledgement.kind.value {
                MigrationAcknowledgementKind::Repartition => AggregateAcknowledgement::Repartition,
                MigrationAcknowledgementKind::Aggregate => AggregateAcknowledgement::Aggregate,
                MigrationAcknowledgementKind::Conflict => AggregateAcknowledgement::Conflict,
                MigrationAcknowledgementKind::Role | MigrationAcknowledgementKind::RowPolicy => {
                    unreachable!("role and row_policy acknowledgements handled above")
                }
            };
            let key = (aggregate_kind, aggregate.id().get());
            if !required_acknowledgements.contains(&key) {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnnecessaryMigrationProof,
                    declaration.span,
                ));
                continue;
            }
            if let Some(first) = acknowledgements.insert(key, declaration.span) {
                diagnostics.push(
                    CompilerDiagnostic::new(
                        CompilerDiagnosticCode::DuplicateMigrationProof,
                        declaration.span,
                    )
                    .with_related_span(first),
                );
                continue;
            }
            let (order, kind) = match aggregate_kind {
                AggregateAcknowledgement::Repartition => (
                    "70",
                    MigrationStepKindV1::AcknowledgeRepartition {
                        aggregate: aggregate.id(),
                    },
                ),
                AggregateAcknowledgement::Aggregate => (
                    "71",
                    MigrationStepKindV1::AcknowledgeAggregate {
                        aggregate: aggregate.id(),
                    },
                ),
                AggregateAcknowledgement::Conflict => (
                    "72",
                    MigrationStepKindV1::AcknowledgeConflict {
                        aggregate: aggregate.id(),
                    },
                ),
            };
            declaration_steps.push((format!("{order}:{:010}", aggregate.id().get()), kind));
            continue;
        }
        let MigrationDeclaration::Transform(transform) = &declaration.value else {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::UnsupportedMigrationStep,
                declaration.span,
            ));
            continue;
        };
        let Some(parent_entity) = entity_named(parent, &transform.entity.value) else {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::UnnecessaryMigrationProof,
                transform.entity.span,
            ));
            continue;
        };
        let Some(candidate_entity) = candidate.schema().entity(parent_entity.id()) else {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::UnnecessaryMigrationProof,
                transform.entity.span,
            ));
            continue;
        };

        for clause in &transform.clauses {
            if let MigrationTransformClause::Replace {
                old_field,
                new_field,
                conversion,
                reveals,
            } = &clause.value
            {
                let Some(old) = parent_entity
                    .record()
                    .fields()
                    .iter()
                    .find(|field| field.name() == old_field.value)
                else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UnnecessaryMigrationProof,
                        old_field.span,
                    ));
                    continue;
                };
                let Some(new) = candidate_entity
                    .record()
                    .fields()
                    .iter()
                    .find(|field| field.name() == new_field.value)
                else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::MissingMigrationProof,
                        new_field.span,
                    ));
                    continue;
                };
                let declassifies_secret = parent
                    .schema()
                    .is_secret_field(parent_entity.id(), old.id())
                    && !candidate
                        .schema()
                        .is_secret_field(candidate_entity.id(), new.id());
                if declassifies_secret != *reveals {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidSecretReveal,
                        clause.span,
                    ));
                    continue;
                }
                let Some(conversion_kind) = parse_conversion(&conversion.value) else {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidMigrationExpression,
                        conversion.span,
                    ));
                    continue;
                };
                if old.id() == new.id()
                    || !conversion_types_compatible(
                        conversion_kind,
                        old.value_type(),
                        new.value_type(),
                    )
                {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidMigrationExpression,
                        clause.span,
                    ));
                    continue;
                }
                let identity = stable_identity_for_field(parent_entity.id(), old.name());
                if !ledger_identity_is_tombstone(candidate, &identity, old.id().get()) {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidMigrationIdentity,
                        clause.span,
                    ));
                    continue;
                }
                let key = (candidate_entity.id(), new.id());
                if proofs.contains_key(&key) {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::DuplicateMigrationProof,
                        clause.span,
                    ));
                    continue;
                }
                covered_removed.insert(identity);
                proofs.insert(
                    key,
                    (
                        clause.span,
                        MigrationStepKindV1::ReplaceField {
                            entity: candidate_entity.id(),
                            old_field: old.id(),
                            new_field: new.id(),
                            conversion: conversion_kind,
                        },
                    ),
                );
                continue;
            }
            if let MigrationTransformClause::Require(expression) = &clause.value {
                match lower_required_expression(expression, parent_entity, &symbols) {
                    Ok(predicate) => {
                        let ordinal = declaration_steps.len();
                        declaration_steps.push((
                            format!("12:{:010}:{ordinal:010}", parent_entity.id().get()),
                            MigrationStepKindV1::RequireEntity {
                                entity: parent_entity.id(),
                                predicate,
                            },
                        ));
                    }
                    Err(diagnostic) => diagnostics.push(diagnostic),
                }
                continue;
            }
            if let MigrationTransformClause::Rekey(expressions) = &clause.value {
                if !required_rekeys.contains(&candidate_entity.id()) {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::UnnecessaryMigrationProof,
                        clause.span,
                    ));
                    continue;
                }
                if let Some(first) = rekeys.insert(candidate_entity.id(), clause.span) {
                    diagnostics.push(
                        CompilerDiagnostic::new(
                            CompilerDiagnosticCode::DuplicateMigrationProof,
                            clause.span,
                        )
                        .with_related_span(first),
                    );
                    continue;
                }
                if expressions.len() != candidate_entity.primary_key_fields().len() {
                    diagnostics.push(CompilerDiagnostic::new(
                        CompilerDiagnosticCode::InvalidMigrationExpression,
                        clause.span,
                    ));
                    continue;
                }
                let lowered = expressions
                    .iter()
                    .zip(candidate_entity.primary_key_fields())
                    .map(|(expression, field)| {
                        let expected = candidate_entity
                            .record()
                            .field(*field)
                            .expect("checked candidate primary-key field");
                        lower_set_expression(expression, parent_entity, expected, &symbols)
                    })
                    .collect::<Result<Vec<_>, _>>();
                match lowered {
                    Ok(components) => {
                        if components.iter().any(|component| {
                            migration_expression_references_secret(
                                component,
                                parent.schema(),
                                parent_entity.id(),
                            )
                        }) {
                            diagnostics.push(CompilerDiagnostic::new(
                                CompilerDiagnosticCode::InvalidSecretReveal,
                                clause.span,
                            ));
                            continue;
                        }
                        declaration_steps.push((
                            format!("14:{:010}", candidate_entity.id().get()),
                            MigrationStepKindV1::RekeyEntity {
                                entity: candidate_entity.id(),
                                components,
                            },
                        ));
                    }
                    Err(diagnostic) => diagnostics.push(diagnostic),
                }
                continue;
            }
            let MigrationTransformClause::Set {
                field,
                reveals,
                expression,
            } = &clause.value
            else {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnsupportedMigrationStep,
                    clause.span,
                ));
                continue;
            };
            let Some(candidate_field) = candidate_entity
                .record()
                .fields()
                .iter()
                .find(|candidate| candidate.name() == field.value)
            else {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnnecessaryMigrationProof,
                    field.span,
                ));
                continue;
            };
            let key = (candidate_entity.id(), candidate_field.id());
            if !required_fields.contains_key(&key) {
                diagnostics.push(CompilerDiagnostic::new(
                    CompilerDiagnosticCode::UnnecessaryMigrationProof,
                    field.span,
                ));
                continue;
            }
            if let Some((first_span, _)) = proofs.get(&key) {
                diagnostics.push(
                    CompilerDiagnostic::new(
                        CompilerDiagnosticCode::DuplicateMigrationProof,
                        field.span,
                    )
                    .with_related_span(*first_span),
                );
                continue;
            }
            match lower_set_expression(expression, parent_entity, candidate_field, &symbols) {
                Ok(lowered_expr) => {
                    let declassifies_secret = migration_expression_references_secret(
                        &lowered_expr,
                        parent.schema(),
                        parent_entity.id(),
                    ) && !candidate
                        .schema()
                        .is_secret_field(candidate_entity.id(), candidate_field.id());
                    if declassifies_secret != *reveals {
                        diagnostics.push(CompilerDiagnostic::new(
                            CompilerDiagnosticCode::InvalidSecretReveal,
                            clause.span,
                        ));
                        continue;
                    }
                    proofs.insert(
                        key,
                        (
                            field.span,
                            MigrationStepKindV1::SetField {
                                entity: candidate_entity.id(),
                                field: candidate_field.id(),
                                expression: lowered_expr,
                            },
                        ),
                    );
                }
                Err(diagnostic) => diagnostics.push(diagnostic),
            }
        }
    }

    for (key, (_entity, field)) in &required_fields {
        if !proofs.contains_key(key) {
            let diagnostic = if field.value_type().tag() == riffdb_contract_ir::ValueTypeTag::Vector
            {
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::MissingMigrationProof,
                    document.migration.span,
                )
                .with_cause(CompilerDiagnosticCause::MigrationRequiredVectorFieldAdded)
            } else {
                CompilerDiagnostic::new(
                    CompilerDiagnosticCode::MissingMigrationProof,
                    document.migration.span,
                )
            };
            diagnostics.push(diagnostic);
        }
    }
    for entity in &required_rekeys {
        if !rekeys.contains_key(entity) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingMigrationProof,
                document.migration.span,
            ));
        }
    }
    for required in &required_acknowledgements {
        if !acknowledgements.contains_key(required) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingMigrationProof,
                document.migration.span,
            ));
        }
    }
    for required_role in &required_role_acknowledgements {
        if !role_acknowledgements.contains_key(required_role) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingMigrationProof,
                document.migration.span,
            ));
        }
    }
    for required_policy in &required_row_policy_acknowledgements {
        if !row_policy_acknowledgements.contains_key(required_policy) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingMigrationProof,
                document.migration.span,
            ));
        }
    }
    for identity in removed_identities(parent, candidate) {
        if !covered_removed.contains(&identity) {
            diagnostics.push(CompilerDiagnostic::new(
                CompilerDiagnosticCode::MissingMigrationProof,
                document.migration.span,
            ));
        }
    }
    if !diagnostics.is_empty() {
        return Err(CompilationError::Semantic(
            CompilerDiagnostics::new(diagnostics).expect("migration diagnostics are nonempty"),
        ));
    }

    let mut ordered = proofs
        .into_iter()
        .map(|((entity, field), (_, kind))| {
            (format!("10:{:010}:{:010}", entity.get(), field.get()), kind)
        })
        .collect::<Vec<_>>();
    ordered.extend(declaration_steps);
    derive_successor_steps(parent, candidate, &mut ordered);
    ordered.sort_by(|left, right| left.0.cmp(&right.0));

    if ordered.is_empty() {
        return Err(semantic_error(
            CompilerDiagnosticCode::UnnecessaryMigrationProof,
            document.migration.span,
        ));
    }
    let steps = ordered
        .into_iter()
        .enumerate()
        .map(|(index, (_, kind))| {
            let numeric_id = u32::try_from(index + 1).expect("migration step bound fits u32");
            let id = MigrationStepId::new(numeric_id).expect("one-based migration step ID");
            let dependencies = if numeric_id == 1 {
                Vec::new()
            } else {
                vec![MigrationStepId::new(numeric_id - 1).expect("positive predecessor step")]
            };
            MigrationStepV1::new(id, dependencies, kind)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| semantic_error(CompilerDiagnosticCode::InvalidIr, document.migration.span))?;

    MigrationBundleV1::new(
        env!("CARGO_PKG_VERSION"),
        candidate.lineage().clone(),
        parent.contract_version(),
        parent.bundle_hash(),
        candidate.contract_version(),
        candidate.bundle_hash(),
        hash_migration_source(source.as_bytes()),
        steps,
        MigrationResourceBoundsV1::fixed(),
    )
    .map_err(|_| semantic_error(CompilerDiagnosticCode::InvalidIr, document.migration.span))
}

fn supported_gate_c_schema_diff(parent: &ContractBundle, candidate: &ContractBundle) -> bool {
    for old in parent.schema().entities() {
        let Some(next) = candidate.schema().entity(old.id()) else {
            continue;
        };
        if old.invariants().iter().any(|invariant| {
            next.invariants()
                .iter()
                .find(|candidate| candidate.id() == invariant.id())
                != Some(invariant)
        }) || old.indexes().iter().any(|index| {
            next.indexes()
                .iter()
                .all(|candidate| candidate.id() != index.id())
        }) {
            return false;
        }
    }
    for old in parent.schema().aggregates() {
        let Some(next) = candidate.schema().aggregate(old.id()) else {
            if candidate.schema().entity(old.root()).is_some() {
                return false;
            }
            continue;
        };
        if old.invariants().iter().any(|invariant| {
            next.invariants()
                .iter()
                .find(|candidate| candidate.id() == invariant.id())
                != Some(invariant)
        }) {
            return false;
        }
    }
    let relationship_retired = parent.schema().relationships().iter().any(|old| {
        candidate.schema().entity(old.source_entity()).is_some()
            && candidate.schema().relationships().iter().all(|next| {
                next.source_entity() != old.source_entity() || next.name() != old.name()
            })
    });
    let unique_retired = parent.schema().unique_keys().iter().any(|old| {
        candidate.schema().entity(old.source_entity()).is_some()
            && candidate.schema().unique_keys().iter().all(|next| {
                next.source_entity() != old.source_entity() || next.name() != old.name()
            })
    });
    !relationship_retired && !unique_retired
}

fn direct_successor_compatibility(
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> Result<riffdb_contract_ir::CompatibilityReport, ()> {
    ContractCandidateV1::new(
        candidate.schema(),
        candidate.commands(),
        candidate.projections(),
        candidate.mcp_command_names(),
    )
    .map(|direct| {
        direct
            .with_workflows(candidate.workflows().workflows())
            .with_row_policies(candidate.row_policies().policies())
            .with_ledger(candidate.ledger())
    })
    .and_then(|direct| compare_successor(parent, direct))
    .map_err(|_| ())
}

/// The first existing command whose input, outcome, or plan changed in a way
/// no migration step carries, named as the successor contract declares it,
/// with the cause of the incompatibility.
fn incompatible_command_change<'a>(
    compatibility: &riffdb_contract_ir::CompatibilityReport,
    parent: &ContractBundle,
    candidate: &'a ContractBundle,
) -> Option<(&'a str, CompilerDiagnosticCause)> {
    compatibility
        .entries()
        .iter()
        .filter(|entry| !migration_compatible_finding(entry, parent, candidate))
        .find_map(|entry| {
            let path = entry.affected_path();
            candidate.commands().iter().find_map(|command| {
                let prefix = format!("command:{}", command.command_id().get());
                let detail = path.strip_prefix(prefix.as_str())?;
                let cause = if detail.is_empty() {
                    CompilerDiagnosticCause::MigrationCommandPlanChanged
                } else if detail.starts_with("/outcome:") {
                    CompilerDiagnosticCause::MigrationCommandOutcomeChanged
                } else if detail.starts_with("/input") {
                    CompilerDiagnosticCause::MigrationCommandInputChanged
                } else {
                    return None;
                };
                Some((command.name(), cause))
            })
        })
}

/// Locates the successor command whose signature change makes a direct
/// parent migration unexecutable, so the diagnostic points at the command's
/// declaration in the contract rather than at the migration file.
pub(crate) fn incompatible_successor_command<'a>(
    parent: &ContractBundle,
    candidate: &'a ContractBundle,
) -> Option<(&'a str, CompilerDiagnosticCause)> {
    let compatibility = direct_successor_compatibility(parent, candidate).ok()?;
    incompatible_command_change(&compatibility, parent, candidate)
}

fn migration_compatible_finding(
    entry: &CompatibilityEntry,
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> bool {
    entry.class() != CompatibilityClass::Incompatible
        || matches!(
            entry.code(),
            CompatibilityCode::RemovedIdentity
                | CompatibilityCode::KeyLayoutChange
                | CompatibilityCode::PartitionConflictChange
                | CompatibilityCode::InvariantChange
        )
        || (entry.code() == CompatibilityCode::ExistingPlanChange
            && (migration_coupled_command(entry.affected_path(), parent, candidate)
                || entry.affected_path().starts_with("role:")
                || entry.affected_path().starts_with("row_policy:")))
}

fn migration_coupled_command(
    affected_path: &str,
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> bool {
    let Some(command) = candidate
        .commands()
        .iter()
        .find(|command| affected_path == format!("command:{}", command.command_id().get()))
    else {
        return false;
    };
    let Some(old_command) = parent.command(command.command_id()) else {
        return false;
    };
    if old_command.locality().aggregate_id() != command.locality().aggregate_id() {
        return true;
    }
    let aggregate_id = command.locality().aggregate_id();
    if parent.schema().aggregate(aggregate_id) != candidate.schema().aggregate(aggregate_id) {
        return true;
    }
    if old_command
        .input()
        .record()
        .fields()
        .iter()
        .any(|field| command.input().record().field(field.id()).is_none())
    {
        return true;
    }
    old_command
        .bindings()
        .iter()
        .chain(command.bindings())
        .any(|binding| migration_changes_entity_semantics(parent, candidate, binding.entity_type()))
}

fn migration_changes_entity_semantics(
    parent: &ContractBundle,
    candidate: &ContractBundle,
    entity: EntityTypeId,
) -> bool {
    let Some(old) = parent.schema().entity(entity) else {
        return false;
    };
    let Some(next) = candidate.schema().entity(entity) else {
        return true;
    };
    let structural_field_change =
        old.record().fields().iter().any(|field| {
            next.record()
                .field(field.id())
                .is_none_or(|candidate_field| candidate_field.value_type() != field.value_type())
        }) || next.record().fields().iter().any(|field| {
            old.record().field(field.id()).is_none() && !field.value_type().is_optional()
        });
    if structural_field_change
        || old.primary_key_fields() != next.primary_key_fields()
        || old.primary_key() != next.primary_key()
        || parent
            .schema()
            .aggregate_for_entity(entity)
            .map(|value| value.id())
            != candidate
                .schema()
                .aggregate_for_entity(entity)
                .map(|value| value.id())
    {
        return true;
    }
    let relationship_changed = parent
        .schema()
        .relationships()
        .iter()
        .filter(|value| value.source_entity() == entity || value.target_entity() == entity)
        .any(|old| {
            candidate.schema().relationships().iter().all(|next| {
                next.source_entity() != old.source_entity()
                    || next.name() != old.name()
                    || next != old
            })
        })
        || candidate
            .schema()
            .relationships()
            .iter()
            .filter(|value| value.source_entity() == entity || value.target_entity() == entity)
            .any(|next| {
                parent.schema().relationships().iter().all(|old| {
                    old.source_entity() != next.source_entity()
                        || old.name() != next.name()
                        || old != next
                })
            });
    let unique_changed = parent
        .schema()
        .unique_keys()
        .iter()
        .filter(|value| value.source_entity() == entity)
        .any(|old| {
            candidate.schema().unique_keys().iter().all(|next| {
                next.source_entity() != old.source_entity()
                    || next.name() != old.name()
                    || next != old
            })
        })
        || candidate
            .schema()
            .unique_keys()
            .iter()
            .filter(|value| value.source_entity() == entity)
            .any(|next| {
                parent.schema().unique_keys().iter().all(|old| {
                    old.source_entity() != next.source_entity()
                        || old.name() != next.name()
                        || old != next
                })
            });
    relationship_changed || unique_changed
}

fn required_rekey_entities(
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> BTreeSet<EntityTypeId> {
    candidate
        .schema()
        .entities()
        .iter()
        .filter_map(|entity| {
            let old = parent.schema().entity(entity.id())?;
            (old.primary_key_fields() != entity.primary_key_fields()
                || old.primary_key() != entity.primary_key())
            .then_some(entity.id())
        })
        .collect()
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum AggregateAcknowledgement {
    Repartition,
    Aggregate,
    Conflict,
}

fn required_role_acknowledgements(
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> BTreeSet<String> {
    riffdb_contract_ir::changed_role_names(parent.schema(), candidate.schema())
}

fn required_row_policy_acknowledgements(
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> BTreeSet<String> {
    riffdb_contract_ir::changed_row_policy_names(
        parent.schema(),
        parent.row_policies().policies(),
        candidate.row_policies().policies(),
    )
}

fn required_aggregate_acknowledgements(
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> BTreeSet<(AggregateAcknowledgement, u32)> {
    let mut required = BTreeSet::new();
    for aggregate in candidate.schema().aggregates() {
        let Some(old) = parent.schema().aggregate(aggregate.id()) else {
            continue;
        };
        if old.root() != aggregate.root() || old.children() != aggregate.children() {
            required.insert((AggregateAcknowledgement::Aggregate, aggregate.id().get()));
        }
        if old.keys() != aggregate.keys() {
            // The v1 aggregate key arena is shared by partition and conflict
            // derivation, so an exact key-template change acknowledges both.
            required.insert((AggregateAcknowledgement::Repartition, aggregate.id().get()));
            required.insert((AggregateAcknowledgement::Conflict, aggregate.id().get()));
        }
    }
    required
}

fn validate_identity(
    document: &MigrationDocument,
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> Result<(), CompilationError> {
    let migration = &document.migration.value;
    let from = migration
        .from
        .value
        .parse::<u64>()
        .ok()
        .and_then(ContractVersion::new);
    let to = migration
        .to
        .value
        .parse::<u64>()
        .ok()
        .and_then(ContractVersion::new);
    // Five conditions shared one message. Lineage first, then the declared
    // versions, then their ordering -- an author fixes them in that order.
    let identity_cause = if migration.lineage.value != parent.lineage().as_str()
        || parent.lineage() != candidate.lineage()
    {
        Some(CompilerDiagnosticCause::MigrationLineageMismatch)
    } else if from != Some(parent.contract_version()) || to != Some(candidate.contract_version()) {
        Some(CompilerDiagnosticCause::MigrationVersionMismatch)
    } else if parent.contract_version() >= candidate.contract_version() {
        Some(CompilerDiagnosticCause::MigrationVersionNotIncreasing)
    } else {
        None
    };
    if let Some(cause) = identity_cause {
        return Err(semantic_error_with_cause(
            CompilerDiagnosticCode::InvalidMigrationIdentity,
            document.migration.span,
            cause,
        ));
    }
    Ok(())
}

fn required_field_additions<'a>(
    parent: &'a ContractBundle,
    candidate: &'a ContractBundle,
) -> BTreeMap<(EntityTypeId, FieldId), (&'a EntitySchema, &'a FieldSchema)> {
    let mut additions = BTreeMap::new();
    for entity in candidate.schema().entities() {
        let Some(old) = parent.schema().entity(entity.id()) else {
            continue;
        };
        for field in entity.record().fields() {
            if old.record().field(field.id()).is_none() && !field.value_type().is_optional() {
                additions.insert((entity.id(), field.id()), (entity, field));
            }
        }
    }
    additions
}

fn migration_expression_references_secret(
    expression: &MigrationExpressionV1,
    schema: &riffdb_contract_ir::SchemaIr,
    parent_entity: EntityTypeId,
) -> bool {
    expression.arena().nodes().iter().any(|node| {
        matches!(
            node.kind(),
            riffdb_contract_ir::ExpressionKind::SchemaField { entity_type, field }
                if *entity_type == parent_entity && schema.is_secret_field(parent_entity, *field)
        )
    })
}

fn lower_set_expression(
    expression: &Spanned<Expression>,
    parent_entity: &EntitySchema,
    candidate_field: &FieldSchema,
    symbols: &GenesisSymbols,
) -> Result<MigrationExpressionV1, CompilerDiagnostic> {
    let fields = parent_entity
        .record()
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().to_owned(),
                (field.id(), field.value_type().clone()),
            )
        })
        .collect();
    let mut lowerer = ExpressionLowerer::new(
        symbols,
        ExpressionScope::Migration {
            entity_id: parent_entity.id(),
            fields,
        },
    );
    let (result, _) = lowerer
        .lower(expression, Some(candidate_field.value_type()))
        .map_err(|_| {
            CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidMigrationExpression,
                expression.span,
            )
        })?;
    let arena: ExpressionArena = lowerer
        .finish_hir(expression.span)
        .and_then(|arena| arena.to_ir(expression.span))
        .map_err(|_| {
            CompilerDiagnostic::new(
                CompilerDiagnosticCode::InvalidMigrationExpression,
                expression.span,
            )
        })?;
    MigrationExpressionV1::new(arena, result).map_err(|_| {
        CompilerDiagnostic::new(
            CompilerDiagnosticCode::InvalidMigrationExpression,
            expression.span,
        )
    })
}

fn lower_required_expression(
    expression: &Spanned<Expression>,
    parent_entity: &EntitySchema,
    symbols: &GenesisSymbols,
) -> Result<MigrationExpressionV1, CompilerDiagnostic> {
    let expected = ValueType::bool();
    let synthetic = FieldSchema::new(
        FieldId::new(1).expect("synthetic field ID"),
        "migration_predicate",
        expected,
    )
    .expect("synthetic predicate field");
    lower_set_expression(expression, parent_entity, &synthetic, symbols)
}

fn parse_conversion(name: &str) -> Option<MigrationConversionV1> {
    Some(match name {
        "identity" => MigrationConversionV1::Identity,
        "wrap_optional" => MigrationConversionV1::WrapOptional,
        "assert_unwrap_optional" => MigrationConversionV1::AssertUnwrapOptional,
        "checked_i64_to_u64" => MigrationConversionV1::CheckedI64ToU64,
        "checked_u64_to_i64" => MigrationConversionV1::CheckedU64ToI64,
        "decimal_exact" => MigrationConversionV1::ExactDecimal,
        "assert_bounded_narrow" => MigrationConversionV1::AssertBoundedNarrow,
        "list_elements" => MigrationConversionV1::ListElements,
        "uuid_to_string" => MigrationConversionV1::UuidToString,
        "string_to_uuid" => MigrationConversionV1::StringToUuid,
        _ => return None,
    })
}

fn conversion_types_compatible(
    conversion: MigrationConversionV1,
    old: &ValueType,
    new: &ValueType,
) -> bool {
    conversion.accepts(old, new)
}

fn lower_enum_map(
    mapping: &MigrationEnumMap,
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> Result<(MigrationStepKindV1, BTreeSet<StableIdentity>), CompilerDiagnosticCode> {
    let old = parent
        .schema()
        .enums()
        .iter()
        .find(|value| value.name() == mapping.enumeration.value)
        .ok_or(CompilerDiagnosticCode::UnnecessaryMigrationProof)?;
    let new = candidate
        .schema()
        .enumeration(old.id())
        .ok_or(CompilerDiagnosticCode::MissingMigrationProof)?;
    let mut by_from = BTreeMap::new();
    for item in &mapping.mappings {
        let from = old
            .variants()
            .iter()
            .find(|value| value.name() == item.value.from.value)
            .ok_or(CompilerDiagnosticCode::InvalidMigrationExpression)?;
        let to = new
            .variants()
            .iter()
            .find(|value| value.name() == item.value.to.value)
            .ok_or(CompilerDiagnosticCode::InvalidMigrationExpression)?;
        if by_from
            .insert(from.id(), MigrationEnumMappingV1::new(from.id(), to.id()))
            .is_some()
        {
            return Err(CompilerDiagnosticCode::DuplicateMigrationProof);
        }
    }
    if by_from.len() != old.variants().len() {
        return Err(CompilerDiagnosticCode::MissingMigrationProof);
    }
    let removed = old
        .variants()
        .iter()
        .filter(|variant| new.variants().iter().all(|next| next.id() != variant.id()))
        .map(|variant| {
            StableIdentity::new(
                riffdb_contract_ir::StableIdNamespace::new(
                    StableIdNamespaceTag::EnumVariant,
                    0x01,
                    vec![old.id().get()],
                )
                .expect("enum variant namespace"),
                variant.name(),
            )
            .expect("checked enum variant identity")
        })
        .collect();
    Ok((
        MigrationStepKindV1::MapEnum {
            enumeration: old.id(),
            mappings: by_from.into_values().collect(),
        },
        removed,
    ))
}

fn stable_identity_for_field(entity: EntityTypeId, name: &str) -> StableIdentity {
    StableIdentity::new(
        riffdb_contract_ir::StableIdNamespace::new(
            StableIdNamespaceTag::Field,
            0x01,
            vec![entity.get()],
        )
        .expect("entity field namespace"),
        name,
    )
    .expect("checked field identity")
}

fn ledger_identity_id(bundle: &ContractBundle, identity: &StableIdentity) -> Option<u32> {
    bundle
        .ledger()
        .allocations()
        .iter()
        .flat_map(|allocation| allocation.entries())
        .find(|entry| entry.identity() == identity)
        .map(|entry| entry.id())
}

fn ledger_identity_is_tombstone(
    bundle: &ContractBundle,
    identity: &StableIdentity,
    id: u32,
) -> bool {
    bundle
        .ledger()
        .allocations()
        .iter()
        .flat_map(|allocation| allocation.entries())
        .any(|entry| {
            entry.identity() == identity
                && entry.id() == id
                && entry.state() == riffdb_contract_ir::LineageEntryState::Tombstone
        })
}

fn removed_identities(
    parent: &ContractBundle,
    candidate: &ContractBundle,
) -> BTreeSet<StableIdentity> {
    parent
        .ledger()
        .allocations()
        .iter()
        .flat_map(|allocation| allocation.entries())
        .filter(|entry| entry.state() == riffdb_contract_ir::LineageEntryState::Active)
        .filter(|entry| candidate.ledger().active_id(entry.identity()).is_none())
        .map(|entry| entry.identity().clone())
        .collect()
}

fn retirement_identity_closure(
    parent: &ContractBundle,
    identity: &StableIdentity,
    id: u32,
) -> BTreeSet<StableIdentity> {
    let retired_aggregates = if identity.namespace().tag() == StableIdNamespaceTag::Entity {
        parent
            .schema()
            .aggregates()
            .iter()
            .filter(|aggregate| {
                aggregate.root().get() == id
                    || aggregate.children().iter().any(|child| child.get() == id)
            })
            .map(|aggregate| aggregate.id().get())
            .collect::<BTreeSet<_>>()
    } else {
        BTreeSet::new()
    };
    parent
        .ledger()
        .allocations()
        .iter()
        .flat_map(|allocation| allocation.entries())
        .filter(|entry| entry.state() == riffdb_contract_ir::LineageEntryState::Active)
        .filter(|entry| {
            entry.identity() == identity
                || entry.identity().namespace().tag() == StableIdNamespaceTag::Aggregate
                    && retired_aggregates.contains(&entry.id())
                || entry.identity().namespace().tag() == StableIdNamespaceTag::Invariant
                    && entry.identity().namespace().owner_kind() == 0x02
                    && entry
                        .identity()
                        .namespace()
                        .owner_ids()
                        .first()
                        .is_some_and(|owner| retired_aggregates.contains(owner))
                || match identity.namespace().tag() {
                    StableIdNamespaceTag::Entity => {
                        matches!(
                            (
                                entry.identity().namespace().tag(),
                                entry.identity().namespace().owner_kind()
                            ),
                            (StableIdNamespaceTag::Field, 0x01)
                                | (StableIdNamespaceTag::Index, 0x01)
                                | (StableIdNamespaceTag::Invariant, 0x01)
                        ) && entry.identity().namespace().owner_ids().first() == Some(&id)
                    }
                    StableIdNamespaceTag::Event => {
                        entry.identity().namespace().tag() == StableIdNamespaceTag::Field
                            && entry.identity().namespace().owner_kind() == 0x02
                            && entry.identity().namespace().owner_ids().first() == Some(&id)
                    }
                    StableIdNamespaceTag::Enum => {
                        entry.identity().namespace().tag() == StableIdNamespaceTag::EnumVariant
                            && entry.identity().namespace().owner_kind() == 0x01
                            && entry.identity().namespace().owner_ids().first() == Some(&id)
                    }
                    StableIdNamespaceTag::Command => {
                        matches!(
                            (
                                entry.identity().namespace().tag(),
                                entry.identity().namespace().owner_kind()
                            ),
                            (StableIdNamespaceTag::Field, 0x03 | 0x04)
                                | (StableIdNamespaceTag::Outcome, 0x01)
                        ) && entry.identity().namespace().owner_ids().first() == Some(&id)
                    }
                    StableIdNamespaceTag::Projection => {
                        entry.identity().namespace().tag() == StableIdNamespaceTag::Field
                            && entry.identity().namespace().owner_kind() == 0x05
                            && entry.identity().namespace().owner_ids().first() == Some(&id)
                    }
                    _ => false,
                }
        })
        .map(|entry| entry.identity().clone())
        .collect()
}

fn derive_successor_steps(
    parent: &ContractBundle,
    candidate: &ContractBundle,
    ordered: &mut Vec<(String, MigrationStepKindV1)>,
) {
    let rekeyed = required_rekey_entities(parent, candidate);
    let mut reindexed = rekeyed.clone();
    for aggregate in candidate.schema().aggregates() {
        let Some(old) = parent.schema().aggregate(aggregate.id()) else {
            continue;
        };
        if old.root() != aggregate.root()
            || old.children() != aggregate.children()
            || old.keys() != aggregate.keys()
        {
            reindexed.extend(
                std::iter::once(aggregate.root()).chain(aggregate.children().iter().copied()),
            );
        }
    }
    for entity in candidate.schema().entities() {
        let Some(old) = parent.schema().entity(entity.id()) else {
            continue;
        };
        let old_indexes = old
            .indexes()
            .iter()
            .map(|index| (index.id(), index))
            .collect::<BTreeMap<_, _>>();
        for index in entity.indexes() {
            if reindexed.contains(&entity.id())
                || old_indexes.get(&index.id()).is_none_or(|old| *old != index)
            {
                ordered.push((
                    format!("20:{:010}:{:010}", entity.id().get(), index.id().get()),
                    MigrationStepKindV1::RebuildIndex {
                        entity: entity.id(),
                        index: index.id(),
                    },
                ));
            }
        }
        let old_invariants = old
            .invariants()
            .iter()
            .map(|invariant| invariant.id())
            .collect::<BTreeSet<_>>();
        for invariant in entity.invariants() {
            if !old_invariants.contains(&invariant.id()) {
                ordered.push((
                    format!(
                        "50:01:{:010}:{:010}",
                        entity.id().get(),
                        invariant.id().get()
                    ),
                    MigrationStepKindV1::ValidateInvariant {
                        owner_namespace: StableIdNamespaceTag::Entity,
                        owner_id: entity.id().get(),
                        invariant: invariant.id(),
                    },
                ));
            }
        }
    }

    let old_relationships = parent
        .schema()
        .relationships()
        .iter()
        .map(|value| ((value.source_entity(), value.name()), value))
        .collect::<BTreeMap<_, _>>();
    for relationship in candidate.schema().relationships() {
        if parent
            .schema()
            .entity(relationship.source_entity())
            .is_some()
            && (old_relationships
                .get(&(relationship.source_entity(), relationship.name()))
                .is_none_or(|old| *old != relationship)
                || rekeyed.contains(&relationship.source_entity())
                || rekeyed.contains(&relationship.target_entity()))
        {
            ordered.push((
                format!(
                    "30:{:010}:{}",
                    relationship.source_entity().get(),
                    relationship.name()
                ),
                MigrationStepKindV1::ValidateRelationship {
                    source_entity: relationship.source_entity(),
                    name: relationship.name().to_owned(),
                },
            ));
        }
    }

    let old_unique = parent
        .schema()
        .unique_keys()
        .iter()
        .map(|value| ((value.source_entity(), value.name()), value))
        .collect::<BTreeMap<_, _>>();
    for unique in candidate.schema().unique_keys() {
        if parent.schema().entity(unique.source_entity()).is_some()
            && (rekeyed.contains(&unique.source_entity())
                || old_unique
                    .get(&(unique.source_entity(), unique.name()))
                    .is_none_or(|old| *old != unique))
        {
            ordered.push((
                format!(
                    "40:{:010}:{:010}",
                    unique.source_entity().get(),
                    unique.index_id().get()
                ),
                MigrationStepKindV1::ValidateUnique {
                    entity: unique.source_entity(),
                    index: unique.index_id(),
                },
            ));
        }
    }

    for aggregate in candidate.schema().aggregates() {
        let Some(old) = parent.schema().aggregate(aggregate.id()) else {
            continue;
        };
        let old_invariants = old
            .invariants()
            .iter()
            .map(|invariant| invariant.id())
            .collect::<BTreeSet<_>>();
        for invariant in aggregate.invariants() {
            if !old_invariants.contains(&invariant.id()) {
                ordered.push((
                    format!(
                        "50:02:{:010}:{:010}",
                        aggregate.id().get(),
                        invariant.id().get()
                    ),
                    MigrationStepKindV1::ValidateInvariant {
                        owner_namespace: StableIdNamespaceTag::Aggregate,
                        owner_id: aggregate.id().get(),
                        invariant: invariant.id(),
                    },
                ));
            }
        }
    }

    let old_projections = parent
        .projections()
        .iter()
        .map(|projection| projection.projection_id())
        .collect::<BTreeSet<_>>();
    for projection in candidate.projections() {
        if !old_projections.contains(&projection.projection_id())
            && parent.schema().event(projection.source_event()).is_some()
        {
            ordered.push((
                format!("60:{:010}", projection.projection_id().get()),
                MigrationStepKindV1::RebuildProjection {
                    projection: projection.projection_id(),
                },
            ));
        }
    }
}

fn entity_named<'a>(bundle: &'a ContractBundle, name: &str) -> Option<&'a EntitySchema> {
    bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == name)
}

fn resolve_parent_identity(
    parent: &ContractBundle,
    kind: MigrationIdentityKind,
    path: &[&str],
) -> Option<StableIdentity> {
    let (tag, owner_kind, owner_ids, name) = match (kind, path) {
        (MigrationIdentityKind::Entity, [name]) => {
            let value = parent
                .schema()
                .entities()
                .iter()
                .find(|value| value.name() == *name)?;
            (StableIdNamespaceTag::Entity, 0, vec![], value.name())
        }
        (MigrationIdentityKind::Event, [name]) => {
            let value = parent
                .schema()
                .events()
                .iter()
                .find(|value| value.name() == *name)?;
            (StableIdNamespaceTag::Event, 0, vec![], value.name())
        }
        (MigrationIdentityKind::Enum, [name]) => {
            let value = parent
                .schema()
                .enums()
                .iter()
                .find(|value| value.name() == *name)?;
            (StableIdNamespaceTag::Enum, 0, vec![], value.name())
        }
        (MigrationIdentityKind::Command, [name]) => {
            let value = parent
                .commands()
                .iter()
                .find(|value| value.name() == *name)?;
            (StableIdNamespaceTag::Command, 0, vec![], value.name())
        }
        (MigrationIdentityKind::Projection, [name]) => {
            let value = parent
                .projections()
                .iter()
                .find(|value| value.name() == *name)?;
            (StableIdNamespaceTag::Projection, 0, vec![], value.name())
        }
        (MigrationIdentityKind::EnumVariant, [owner, name]) => {
            let owner = parent
                .schema()
                .enums()
                .iter()
                .find(|value| value.name() == *owner)?;
            let value = owner
                .variants()
                .iter()
                .find(|value| value.name() == *name)?;
            (
                StableIdNamespaceTag::EnumVariant,
                0x01,
                vec![owner.id().get()],
                value.name(),
            )
        }
        (MigrationIdentityKind::Outcome, [command, name]) => {
            let command = parent
                .commands()
                .iter()
                .find(|value| value.name() == *command)?;
            let value = command
                .outcomes()
                .iter()
                .find(|value| value.name() == *name)?;
            (
                StableIdNamespaceTag::Outcome,
                0x01,
                vec![command.command_id().get()],
                value.name(),
            )
        }
        (MigrationIdentityKind::Field, [owner, name]) => {
            if let Some(owner) = parent
                .schema()
                .entities()
                .iter()
                .find(|value| value.name() == *owner)
            {
                let value = owner
                    .record()
                    .fields()
                    .iter()
                    .find(|value| value.name() == *name)?;
                (
                    StableIdNamespaceTag::Field,
                    0x01,
                    vec![owner.id().get()],
                    value.name(),
                )
            } else if let Some(owner) = parent
                .schema()
                .events()
                .iter()
                .find(|value| value.name() == *owner)
            {
                let value = owner
                    .payload()
                    .fields()
                    .iter()
                    .find(|value| value.name() == *name)?;
                (
                    StableIdNamespaceTag::Field,
                    0x02,
                    vec![owner.id().get()],
                    value.name(),
                )
            } else if let Some(owner) = parent
                .commands()
                .iter()
                .find(|value| value.name() == *owner)
            {
                let value = owner
                    .input()
                    .record()
                    .fields()
                    .iter()
                    .find(|value| value.name() == *name)?;
                (
                    StableIdNamespaceTag::Field,
                    0x03,
                    vec![owner.command_id().get()],
                    value.name(),
                )
            } else {
                let owner = parent
                    .projections()
                    .iter()
                    .find(|value| value.name() == *owner)?;
                let value = owner
                    .group_schema()
                    .measures()
                    .fields()
                    .iter()
                    .find(|value| value.name() == *name)?;
                (
                    StableIdNamespaceTag::Field,
                    0x05,
                    vec![owner.projection_id().get()],
                    value.name(),
                )
            }
        }
        (MigrationIdentityKind::Field, [command, outcome, name]) => {
            let command = parent
                .commands()
                .iter()
                .find(|value| value.name() == *command)?;
            let outcome = command
                .outcomes()
                .iter()
                .find(|value| value.name() == *outcome)?;
            let value = outcome
                .payload()
                .fields()
                .iter()
                .find(|value| value.name() == *name)?;
            (
                StableIdNamespaceTag::Field,
                0x04,
                vec![command.command_id().get(), outcome.id().get()],
                value.name(),
            )
        }
        _ => return None,
    };
    StableIdentity::new(
        riffdb_contract_ir::StableIdNamespace::new(tag, owner_kind, owner_ids).ok()?,
        name,
    )
    .ok()
}

fn migration_symbols(candidate: &ContractBundle) -> GenesisSymbols {
    let enums = candidate
        .schema()
        .enums()
        .iter()
        .map(|enumeration| (enumeration.name().to_owned(), enumeration.id()))
        .collect();
    let enum_variants = candidate
        .schema()
        .enums()
        .iter()
        .flat_map(|enumeration| {
            enumeration
                .variants()
                .iter()
                .map(move |variant| ((enumeration.id(), variant.name().to_owned()), variant.id()))
        })
        .collect();
    GenesisSymbols {
        contract_version: candidate.contract_version(),
        entities: BTreeMap::new(),
        events: BTreeMap::new(),
        enums,
        aggregates: BTreeMap::new(),
        commands: BTreeMap::new(),
        projections: BTreeMap::new(),
        entity_fields: BTreeMap::new(),
        event_fields: BTreeMap::new(),
        command_inputs: BTreeMap::new(),
        command_service_values: BTreeMap::new(),
        outcomes: BTreeMap::new(),
        outcome_fields: BTreeMap::new(),
        enum_variants,
        projection_measures: BTreeMap::new(),
        indexes: BTreeMap::new(),
        entity_invariants: BTreeMap::new(),
        aggregate_invariants: BTreeMap::new(),
        renames: Vec::new(),
    }
}

fn format_owner_ids_key(owner_ids: &[u32]) -> String {
    owner_ids
        .iter()
        .map(|id| format!("{id:010}"))
        .collect::<Vec<_>>()
        .join(",")
}

fn semantic_error(code: CompilerDiagnosticCode, span: Span) -> CompilationError {
    CompilationError::Semantic(CompilerDiagnostics::single(CompilerDiagnostic::new(
        code, span,
    )))
}

fn semantic_error_with_cause(
    code: CompilerDiagnosticCode,
    span: Span,
    cause: CompilerDiagnosticCause,
) -> CompilationError {
    CompilationError::Semantic(CompilerDiagnostics::single(
        CompilerDiagnostic::new(code, span).with_cause(cause),
    ))
}
