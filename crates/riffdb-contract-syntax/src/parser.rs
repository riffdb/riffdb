//! Parser facade, bounded semantic actions, and AST-bound validation.

use lalrpop_util::ParseError;

use crate::ast::*;
use crate::diagnostic::{
    SyntaxConstructHint, SyntaxDiagnostic, SyntaxDiagnosticCode, SyntaxDiagnostics,
};
use crate::grammar;
use crate::lexer::{SpannedToken, Token, lex};
use crate::limits::{
    MAX_AST_NODES, MAX_COMMAND_DECISION_ARMS, MAX_DECLARATION_ITEMS, MAX_EXPECTED_TOKENS,
    MAX_LIST_ITEMS, MAX_NESTING_DEPTH,
};
use crate::span::{Span, Spanned};

pub(crate) type GrammarError = ParseError<usize, Token, SyntaxDiagnostic>;

/// Parses one bounded grammar-version-1 contract document.
///
/// The result is source-oriented syntax only. It has not been name-resolved,
/// type-checked, canonicalized, or compiled for execution.
pub fn parse_contract(source: &str) -> Result<ContractDocument, SyntaxDiagnostics> {
    let tokens = lex(source)?;
    validate_collection_bounds(&tokens).map_err(SyntaxDiagnostics::single)?;
    let input = tokens.iter().cloned().map(|token| {
        Ok((
            token.span.start() as usize,
            token.value,
            token.span.end() as usize,
        ))
    });

    let document = grammar::ContractDocumentParser::new()
        .parse(input)
        .map_err(|error| {
            SyntaxDiagnostics::single(map_parse_error(error, &tokens, source.len()))
        })?;
    validate_document(&document).map_err(SyntaxDiagnostics::single)?;
    Ok(document)
}

/// Validates UTF-8 and parses one bounded grammar-version-1 source document.
///
/// Invalid UTF-8 is reported as `RDB-S003` at the first invalid byte sequence.
/// Callers that already hold a Rust string can use [`parse_contract`].
pub fn parse_contract_bytes(source: &[u8]) -> Result<ContractDocument, SyntaxDiagnostics> {
    if source.len() > crate::limits::MAX_SOURCE_BYTES {
        return Err(SyntaxDiagnostics::single(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::SourceLimit,
            span(0, crate::limits::MAX_SOURCE_BYTES),
        )));
    }

    match std::str::from_utf8(source) {
        Ok(source) => parse_contract(source),
        Err(error) => {
            let start = error.valid_up_to();
            let end = error
                .error_len()
                .map_or(source.len(), |length| start.saturating_add(length));
            Err(SyntaxDiagnostics::single(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                span(start, end.min(source.len())),
            )))
        }
    }
}

pub(crate) fn span(start: usize, end: usize) -> Span {
    Span::new(start, end).unwrap_or(Span::ZERO)
}

pub(crate) fn spanned<T>(value: T, start: usize, end: usize) -> Spanned<T> {
    Spanned::new(value, span(start, end))
}

pub(crate) fn grammar_result<T>(result: Result<T, SyntaxDiagnostic>) -> Result<T, GrammarError> {
    result.map_err(|error| ParseError::User { error })
}

pub(crate) fn currency_type(
    currency: Spanned<String>,
    outer_span: Span,
) -> Result<Spanned<TypeExpression>, SyntaxDiagnostic> {
    let is_currency =
        currency.value.len() == 3 && currency.value.bytes().all(|byte| byte.is_ascii_uppercase());
    if !is_currency {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            currency.span,
        ));
    }
    Ok(Spanned::new(TypeExpression::Money { currency }, outer_span))
}

/// Maps a contextual metric identifier inside `vector_field(...)`.
///
/// The metric names are ordinary identifiers everywhere else in the grammar.
pub(crate) fn vector_metric(
    identifier: Spanned<String>,
) -> Result<Spanned<VectorMetricKeyword>, SyntaxDiagnostic> {
    let metric = match identifier.value.as_str() {
        "cosine" => VectorMetricKeyword::Cosine,
        "euclidean" => VectorMetricKeyword::Euclidean,
        "dot_product" => VectorMetricKeyword::DotProduct,
        _ => {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                identifier.span,
            ));
        }
    };
    Ok(Spanned::new(metric, identifier.span))
}

/// Builds the narrow contextual `policy_anchor current` declaration.
pub(crate) fn event_policy_anchor(
    current: Spanned<String>,
    entity: Spanned<String>,
    fields: Vec<Spanned<EventPolicyAnchorField>>,
    outer_span: Span,
) -> Result<Spanned<EventPolicyAnchorDeclaration>, SyntaxDiagnostic> {
    if current.value != "current" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            current.span,
        ));
    }
    Ok(Spanned::new(
        EventPolicyAnchorDeclaration { entity, fields },
        outer_span,
    ))
}

pub(crate) enum VectorOption {
    Production(Box<VectorProductionDeclaration>),
    Bound(Spanned<String>, Spanned<String>),
}

/// Builds a vector_field entity item, validating the contextual
/// `staleness_slo` keyword position.
#[allow(clippy::too_many_arguments)]
pub(crate) fn vector_field_item(
    name: Spanned<String>,
    dimension: Spanned<String>,
    metric: Spanned<VectorMetricKeyword>,
    source_fields: Vec<Spanned<String>>,
    slo_keyword: Spanned<String>,
    staleness_slo: Spanned<String>,
    options: Vec<VectorOption>,
    lo: usize,
    hi: usize,
) -> Result<Spanned<EntityItem>, SyntaxDiagnostic> {
    if slo_keyword.value != "staleness_slo" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            slo_keyword.span,
        ));
    }
    let mut staleness_max_lag_commits = None;
    let mut staleness_max_age_ms = None;
    let mut production = None;
    let mut ann = None;
    let invalid = |span| SyntaxDiagnostic::new(SyntaxDiagnosticCode::InvalidToken, span);
    let mut options = options.into_iter();
    while let Some(option) = options.next() {
        match option {
            VectorOption::Production(clause) => {
                if production.is_some() || ann.is_some() {
                    return Err(invalid(clause.model_identity.span));
                }
                production = Some(clause);
            }
            VectorOption::Bound(key, value) => match key.value.as_str() {
                "staleness_max_lag_commits" | "staleness_max_age_ms"
                    if production.is_none() && ann.is_none() =>
                {
                    let slot = if key.value == "staleness_max_lag_commits" {
                        &mut staleness_max_lag_commits
                    } else {
                        &mut staleness_max_age_ms
                    };
                    if slot.replace(value).is_some() {
                        return Err(invalid(key.span));
                    }
                }
                "ann_threshold" if ann.is_none() => {
                    let Some(VectorOption::Bound(recall, target)) = options.next() else {
                        return Err(invalid(key.span));
                    };
                    ann = Some(vector_ann_declaration(key, value, recall, target)?);
                }
                _ => return Err(invalid(key.span)),
            },
        }
    }
    Ok(spanned(
        EntityItem::VectorField(VectorFieldDeclaration {
            name,
            dimension,
            metric,
            source_fields,
            staleness_slo,
            staleness_max_lag_commits,
            staleness_max_age_ms,
            production,
            ann,
        }),
        lo,
        hi,
    ))
}

/// Builds the atomic ADR-0173 `text_index` declaration while keeping every
/// option name contextual outside this declaration.
#[allow(clippy::too_many_arguments)]
pub(crate) fn text_index_item(
    name: Spanned<String>,
    source_fields: Vec<Spanned<TextIndexSourceDeclaration>>,
    analyzer_keyword: Spanned<String>,
    analyzer: Spanned<String>,
    slo_keyword: Spanned<String>,
    staleness_slo: Spanned<String>,
    age_keyword: Spanned<String>,
    replay_age_seconds: Spanned<String>,
    bytes_keyword: Spanned<String>,
    replay_bytes: Spanned<String>,
    backlog_keyword: Spanned<String>,
    replay_backlog: Spanned<String>,
    result_keyword: Spanned<String>,
    result_model: Spanned<String>,
    terms_keyword: Spanned<String>,
    max_terms: Spanned<String>,
    candidates_keyword: Spanned<String>,
    max_candidates: Spanned<String>,
    results_keyword: Spanned<String>,
    max_results: Spanned<String>,
    lo: usize,
    hi: usize,
) -> Result<Spanned<EntityItem>, SyntaxDiagnostic> {
    for (keyword, expected) in [
        (&analyzer_keyword, "analyzer"),
        (&slo_keyword, "staleness_slo"),
        (&age_keyword, "replay_age_seconds"),
        (&bytes_keyword, "replay_bytes"),
        (&backlog_keyword, "replay_backlog"),
        (&result_keyword, "result"),
        (&terms_keyword, "max_terms"),
        (&candidates_keyword, "max_candidates"),
        (&results_keyword, "max_results"),
    ] {
        if keyword.value != expected {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                keyword.span,
            ));
        }
    }
    for source in &source_fields {
        if source.value.weight_keyword.value != "weight" {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                source.value.weight_keyword.span,
            ));
        }
    }
    Ok(spanned(
        EntityItem::TextIndex(TextIndexDeclaration {
            name,
            source_fields,
            analyzer,
            staleness_slo,
            replay_age_seconds,
            replay_bytes,
            replay_backlog,
            result_model,
            max_terms,
            max_candidates,
            max_results,
        }),
        lo,
        hi,
    ))
}

/// Builds one atomic ADR-0174 long-pattern declaration while its option names
/// remain ordinary identifiers elsewhere in the language.
#[allow(clippy::too_many_arguments)]
pub(crate) fn long_pattern_item(
    name: Spanned<String>,
    field: Spanned<String>,
    profile_keyword: Spanned<String>,
    profile: Spanned<String>,
    operators_keyword: Spanned<String>,
    operators: Vec<Spanned<String>>,
    bounds: Vec<LongPatternBoundDeclaration>,
    lo: usize,
    hi: usize,
) -> Result<Spanned<EntityItem>, SyntaxDiagnostic> {
    for (keyword, expected) in [
        (&profile_keyword, "profile"),
        (&operators_keyword, "operators"),
    ] {
        if keyword.value != expected {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                keyword.span,
            ));
        }
    }
    Ok(spanned(
        EntityItem::LongPattern(LongPatternDeclaration {
            name,
            field,
            profile,
            operators,
            bounds,
        }),
        lo,
        hi,
    ))
}

/// Builds the atomic production-vector clause while keeping its vocabulary
/// contextual outside `vector_field(...)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn vector_production_declaration(
    model_keyword: Spanned<String>,
    model_identity: Spanned<String>,
    version_keyword: Spanned<String>,
    current_model_version: Spanned<String>,
    age_keyword: Spanned<String>,
    replay_age_seconds: Spanned<String>,
    bytes_keyword: Spanned<String>,
    replay_bytes: Spanned<String>,
    backlog_keyword: Spanned<String>,
    replay_backlog: Spanned<String>,
) -> Result<VectorProductionDeclaration, SyntaxDiagnostic> {
    for (keyword, expected) in [
        (&model_keyword, "model"),
        (&version_keyword, "current_version"),
        (&age_keyword, "replay_age_seconds"),
        (&bytes_keyword, "replay_bytes"),
        (&backlog_keyword, "replay_backlog"),
    ] {
        if keyword.value != expected {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                keyword.span,
            ));
        }
    }
    Ok(VectorProductionDeclaration {
        model_identity,
        current_model_version,
        replay_age_seconds,
        replay_bytes,
        replay_backlog,
    })
}

/// Builds the optional ANN clause while keeping its vocabulary contextual.
pub(crate) fn vector_ann_declaration(
    threshold_keyword: Spanned<String>,
    row_threshold: Spanned<String>,
    recall_keyword: Spanned<String>,
    recall_target_bps: Spanned<String>,
) -> Result<VectorAnnDeclaration, SyntaxDiagnostic> {
    if threshold_keyword.value != "ann_threshold" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            threshold_keyword.span,
        ));
    }
    if recall_keyword.value != "recall_target_bps" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            recall_keyword.span,
        ));
    }
    Ok(VectorAnnDeclaration {
        row_threshold,
        recall_target_bps,
    })
}

/// Builds a stored entity field carrying a contextual classification
/// modifier.
///
/// `secret` is the only accepted classification (ADR-0118); it is an
/// ordinary identifier everywhere else in the grammar.
pub(crate) fn classified_field_item(
    modifier: Spanned<String>,
    field: TypedField,
    lo: usize,
    hi: usize,
) -> Result<Spanned<EntityItem>, SyntaxDiagnostic> {
    if modifier.value != "secret" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            modifier.span,
        ));
    }
    Ok(spanned(
        EntityItem::Field(FieldDeclaration {
            secret: Some(modifier.span),
            name: field.name,
            ty: field.ty,
        }),
        lo,
        hi,
    ))
}

/// Checks the contextual selector modifier without reserving an identifier.
pub(crate) fn selected_binding(
    modifier: Spanned<String>,
    mut binding: EntityBinding,
    lo: usize,
    hi: usize,
) -> Result<Spanned<Binding>, SyntaxDiagnostic> {
    let mode = match modifier.value.as_str() {
        "first" => crate::ast::SelectionMode::First,
        "any" => crate::ast::SelectionMode::Any,
        _ => {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                modifier.span,
            ));
        }
    };
    binding.selection_mode = Some(Spanned::new(mode, modifier.span));
    Ok(spanned(Binding::Mutate(binding), lo, hi))
}

/// A temporary parser value that enforces expression bounds before boxing.
///
/// `depth` counts levels exactly as checked expression IR does: a leaf is one
/// level, each unary or binary operator adds one, and parentheses add none
/// (lowering drops them; the lexer bounds their nesting separately). The
/// parser therefore accepts exactly the expression depths IR construction
/// accepts, and a too-deep expression is refused here with `RDB-S006`.
pub(crate) struct ParsedExpression {
    syntax: Spanned<Expression>,
    depth: usize,
    nodes: usize,
}

impl ParsedExpression {
    pub(crate) fn into_syntax(self) -> Spanned<Expression> {
        self.syntax
    }
}

pub(crate) fn literal_expression(literal: Spanned<Literal>) -> ParsedExpression {
    let span = literal.span;
    ParsedExpression {
        syntax: Spanned::new(Expression::Literal(literal), span),
        depth: 1,
        nodes: 2,
    }
}

pub(crate) fn path_expression(path: Spanned<Path>) -> ParsedExpression {
    let span = path.span;
    let nodes = path.value.segments.len().saturating_add(2);
    ParsedExpression {
        syntax: Spanned::new(Expression::Path(path), span),
        depth: 1,
        nodes,
    }
}

pub(crate) fn parenthesized_expression(
    expression: ParsedExpression,
    outer_span: Span,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    bounded_expression(
        Spanned::new(
            Expression::Parenthesized(Box::new(expression.syntax)),
            outer_span,
        ),
        expression.depth,
        expression.nodes.saturating_add(1),
    )
}

/// Depth of a unary expression under the contract rule.
///
/// A negation applied directly to the literal `9223372036854775808` is the
/// `i64::MIN` literal, which lowering folds into one constant, so it is one
/// level like any leaf. Every other unary operator adds one level.
pub(crate) fn unary_depth(
    operator: UnaryOperator,
    operand: &Spanned<Expression>,
    operand_depth: usize,
) -> usize {
    let folded_i64_minimum = matches!(operator, UnaryOperator::Negate)
        && matches!(
            &operand.value,
            Expression::Literal(literal)
                if matches!(&literal.value, Literal::UInt(lexeme) if lexeme == I64_MIN_MAGNITUDE_LEXEME)
        );
    if folded_i64_minimum {
        1
    } else {
        operand_depth.saturating_add(1)
    }
}

pub(crate) fn unary_expression(
    operator: Spanned<UnaryOperator>,
    operand: ParsedExpression,
    outer_span: Span,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    let depth = unary_depth(operator.value, &operand.syntax, operand.depth);
    bounded_expression(
        Spanned::new(
            Expression::Unary {
                operator,
                operand: Box::new(operand.syntax),
            },
            outer_span,
        ),
        depth,
        operand.nodes.saturating_add(2),
    )
}

pub(crate) fn temporal_bucket_expression(
    callee: Spanned<String>,
    operand: ParsedExpression,
    outer_span: Span,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    let operator = match callee.value.as_str() {
        "hour" => UnaryOperator::TemporalHour,
        "day" => UnaryOperator::TemporalDay,
        "week" => UnaryOperator::TemporalWeek,
        "month" => UnaryOperator::TemporalMonth,
        "year" => UnaryOperator::TemporalYear,
        _ => {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                callee.span,
            ));
        }
    };
    unary_expression(Spanned::new(operator, callee.span), operand, outer_span)
}

pub(crate) fn named_aggregation(
    callee: Spanned<String>,
    expression: ParsedExpression,
    lo: usize,
    hi: usize,
) -> Result<Spanned<Aggregation>, SyntaxDiagnostic> {
    let syntax = expression.into_syntax();
    let aggregation = match callee.value.as_str() {
        "min" => Aggregation::Min(syntax),
        "max" => Aggregation::Max(syntax),
        "mean" => Aggregation::Mean(syntax),
        _ => {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                callee.span,
            ));
        }
    };
    Ok(spanned(aggregation, lo, hi))
}

pub(crate) fn columnar_projection_declaration(
    name: Spanned<String>,
    source_entity: Spanned<String>,
    fields_keyword: Spanned<String>,
    fields: Vec<Spanned<String>>,
) -> Result<ColumnarProjectionDeclaration, SyntaxDiagnostic> {
    if fields_keyword.value != "fields" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::UnexpectedToken,
            fields_keyword.span,
        ));
    }
    Ok(ColumnarProjectionDeclaration {
        name,
        source_entity,
        fields,
    })
}

pub(crate) fn role_commands_clause(
    commands_kw: Spanned<String>,
    names: Vec<Spanned<String>>,
) -> Result<Vec<Spanned<String>>, SyntaxDiagnostic> {
    if commands_kw.value != "commands" {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::UnexpectedToken,
            commands_kw.span,
        ));
    }
    Ok(names)
}

pub(crate) fn saga_declaration(
    name: Spanned<String>,
    partition_by: Spanned<String>,
    input_groups: Vec<Vec<Spanned<TypedField>>>,
    idempotency: Option<Spanned<IdempotencyClause>>,
    execution_role: Spanned<String>,
    trailing_idempotency: Option<Spanned<IdempotencyClause>>,
    steps: Vec<Spanned<SagaStepDeclaration>>,
) -> Result<SagaDeclaration, SyntaxDiagnostic> {
    if idempotency.is_some()
        && let Some(trailing) = trailing_idempotency
    {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::UnexpectedToken,
            trailing.span,
        ));
    }
    let inputs = input_groups.into_iter().flatten().collect();
    Ok(SagaDeclaration {
        name,
        partition_by,
        inputs,
        idempotency: idempotency.or(trailing_idempotency),
        execution_role,
        steps,
    })
}

pub(crate) fn saga_step_declaration(
    name: Spanned<String>,
    command: Spanned<SagaCommandCall>,
    compensation: Option<Spanned<SagaCommandCall>>,
    branches: Vec<Spanned<SagaOutcomeBranch>>,
    trailing_compensation: Option<Spanned<SagaCommandCall>>,
    lo: usize,
    hi: usize,
) -> Result<Spanned<SagaStepDeclaration>, SyntaxDiagnostic> {
    if compensation.is_some()
        && let Some(trailing) = trailing_compensation
    {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::UnexpectedToken,
            trailing.span,
        ));
    }
    Ok(spanned(
        SagaStepDeclaration {
            name,
            command,
            compensation: compensation.or(trailing_compensation),
            branches,
        },
        lo,
        hi,
    ))
}

pub(crate) fn saga_outcome_effect_class(
    effect_kw: Spanned<String>,
) -> Result<Spanned<SagaOutcomeEffectClass>, SyntaxDiagnostic> {
    let class = match effect_kw.value.as_str() {
        "effectful" => SagaOutcomeEffectClass::Effectful,
        "no_effect" => SagaOutcomeEffectClass::NoEffect,
        _ => {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::InvalidToken,
                effect_kw.span,
            ));
        }
    };
    Ok(Spanned::new(class, effect_kw.span))
}

pub(crate) fn saga_step_action(
    action_kw: Spanned<String>,
    target: Spanned<String>,
    payload: Option<Spanned<ObjectLiteral>>,
    lo: usize,
    hi: usize,
) -> Result<Spanned<SagaStepAction>, SyntaxDiagnostic> {
    let outer_span = span(lo, hi);
    match action_kw.value.as_str() {
        "next" => {
            if let Some(payload) = payload {
                return Err(SyntaxDiagnostic::new(
                    SyntaxDiagnosticCode::UnexpectedToken,
                    payload.span,
                ));
            }
            Ok(Spanned::new(SagaStepAction::Next(target), outer_span))
        }
        "complete" | "compensate" | "abort" | "abort_uncompensated" => {
            let target_span = target.span;
            let payload_span = payload.as_ref().map_or(target_span, |payload| payload.span);
            let outcome_span = target_span.cover(payload_span);
            let outcome = Spanned::new(
                OutcomeExpression {
                    name: target,
                    payload: payload.unwrap_or_else(|| {
                        Spanned::new(ObjectLiteral { fields: Vec::new() }, target_span)
                    }),
                },
                outcome_span,
            );
            let action = match action_kw.value.as_str() {
                "complete" => SagaStepAction::Complete(outcome),
                "compensate" => SagaStepAction::Compensate(outcome),
                "abort" => SagaStepAction::Abort(outcome),
                "abort_uncompensated" => SagaStepAction::AbortUncompensated(outcome),
                _ => unreachable!(),
            };
            Ok(Spanned::new(action, outer_span))
        }
        "continue" => Err(obsolete_saga_transition(action_kw.span)),
        _ => Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::InvalidToken,
            action_kw.span,
        )),
    }
}

pub(crate) fn binary_expression(
    left: ParsedExpression,
    operator: Spanned<BinaryOperator>,
    right: ParsedExpression,
    outer_span: Span,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    let depth = left.depth.max(right.depth).saturating_add(1);
    let nodes = left.nodes.saturating_add(right.nodes).saturating_add(2);
    bounded_expression(
        Spanned::new(
            Expression::Binary {
                left: Box::new(left.syntax),
                operator,
                right: Box::new(right.syntax),
            },
            outer_span,
        ),
        depth,
        nodes,
    )
}

pub(crate) fn binary_chain(
    mut left: ParsedExpression,
    rest: Vec<(Spanned<BinaryOperator>, ParsedExpression)>,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    for (operator, right) in rest {
        let outer_span = left.syntax.span.cover(right.syntax.span);
        left = binary_expression(left, operator, right, outer_span)?;
    }
    Ok(left)
}

pub(crate) fn coalesce_chain(
    left: ParsedExpression,
    rest: Vec<(Spanned<BinaryOperator>, ParsedExpression)>,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    if rest.is_empty() {
        return Ok(left);
    }
    let mut iter = rest.into_iter().rev();
    let (last_op, mut acc) = iter.next().expect("non-empty coalesce chain");
    let mut pending_op = last_op;
    for (op, expr) in iter {
        let outer_span = expr.syntax.span.cover(acc.syntax.span);
        acc = binary_expression(expr, pending_op, acc, outer_span)?;
        pending_op = op;
    }
    let outer_span = left.syntax.span.cover(acc.syntax.span);
    binary_expression(left, pending_op, acc, outer_span)
}

pub(crate) fn coalesce_call(
    lo: usize,
    head: ParsedExpression,
    second: ParsedExpression,
    tail: Vec<ParsedExpression>,
    hi: usize,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    let op_span = span(lo, lo.saturating_add(8).min(hi));
    let mut rest = Vec::with_capacity(1 + tail.len());
    rest.push((Spanned::new(BinaryOperator::Coalesce, op_span), second));
    for arg in tail {
        rest.push((Spanned::new(BinaryOperator::Coalesce, op_span), arg));
    }
    let mut expr = coalesce_chain(head, rest)?;
    expr.syntax.span = span(lo, hi);
    Ok(expr)
}

pub(crate) fn contextual_unary_type(
    name: Spanned<String>,
    inner: Spanned<TypeExpression>,
    full_span: Span,
) -> Result<Spanned<TypeExpression>, SyntaxDiagnostic> {
    if name.value == "patch" {
        Ok(Spanned::new(
            TypeExpression::Patch(Box::new(inner)),
            full_span,
        ))
    } else {
        Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::UnexpectedToken,
            name.span,
        ))
    }
}

pub(crate) fn apply_patch_call(
    lo: usize,
    first: ParsedExpression,
    second: ParsedExpression,
    hi: usize,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    binary_expression(
        first,
        Spanned::new(BinaryOperator::ApplyPatch, span(lo, hi)),
        second,
        span(lo, hi),
    )
}

fn bounded_expression(
    syntax: Spanned<Expression>,
    depth: usize,
    nodes: usize,
) -> Result<ParsedExpression, SyntaxDiagnostic> {
    if depth > MAX_NESTING_DEPTH {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::NestingLimit,
            syntax.span,
        ));
    }
    if nodes > MAX_AST_NODES {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::NodeLimit,
            syntax.span,
        ));
    }
    Ok(ParsedExpression {
        syntax,
        depth,
        nodes,
    })
}

/// Temporary bounded parser value for the closed row-policy expression grammar.
///
/// `depth` follows the one contract rule of [`ParsedExpression`]: a leaf is
/// one level, `!`, a comparison, `in`, `is null` and `exists` each add one, and
/// parentheses add none.
pub(crate) struct ParsedRowPolicyExpression {
    syntax: Spanned<RowPolicyExpression>,
    depth: usize,
    nodes: usize,
}

impl ParsedRowPolicyExpression {
    pub(crate) fn into_syntax(self) -> Spanned<RowPolicyExpression> {
        self.syntax
    }
}

pub(crate) fn row_policy_literal(literal: Spanned<Literal>) -> ParsedRowPolicyExpression {
    let outer = literal.span;
    ParsedRowPolicyExpression {
        syntax: Spanned::new(RowPolicyExpression::Literal(literal), outer),
        depth: 1,
        nodes: 2,
    }
}

pub(crate) fn row_policy_path(path: Spanned<Path>) -> ParsedRowPolicyExpression {
    let outer = path.span;
    let nodes = path.value.segments.len().saturating_add(2);
    ParsedRowPolicyExpression {
        syntax: Spanned::new(RowPolicyExpression::Path(path), outer),
        depth: 1,
        nodes,
    }
}

pub(crate) fn row_policy_parenthesized(
    expression: ParsedRowPolicyExpression,
    outer: Span,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    bounded_row_policy_expression(
        Spanned::new(
            RowPolicyExpression::Parenthesized(Box::new(expression.syntax)),
            outer,
        ),
        expression.depth,
        expression.nodes.saturating_add(1),
    )
}

pub(crate) fn row_policy_not(
    expression: ParsedRowPolicyExpression,
    outer: Span,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    bounded_row_policy_expression(
        Spanned::new(RowPolicyExpression::Not(Box::new(expression.syntax)), outer),
        expression.depth.saturating_add(1),
        expression.nodes.saturating_add(1),
    )
}

pub(crate) fn row_policy_binary(
    left: ParsedRowPolicyExpression,
    operator: Spanned<BinaryOperator>,
    right: ParsedRowPolicyExpression,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    let outer = left.syntax.span.cover(right.syntax.span);
    let depth = left.depth.max(right.depth).saturating_add(1);
    let nodes = left.nodes.saturating_add(right.nodes).saturating_add(2);
    bounded_row_policy_expression(
        Spanned::new(
            RowPolicyExpression::Binary {
                left: Box::new(left.syntax),
                operator,
                right: Box::new(right.syntax),
            },
            outer,
        ),
        depth,
        nodes,
    )
}

pub(crate) fn row_policy_binary_chain(
    mut left: ParsedRowPolicyExpression,
    rest: Vec<(Spanned<BinaryOperator>, ParsedRowPolicyExpression)>,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    for (operator, right) in rest {
        left = row_policy_binary(left, operator, right)?;
    }
    Ok(left)
}

pub(crate) fn row_policy_in(
    needle: ParsedRowPolicyExpression,
    haystack: ParsedRowPolicyExpression,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    let outer = needle.syntax.span.cover(haystack.syntax.span);
    let depth = needle.depth.max(haystack.depth).saturating_add(1);
    let nodes = needle
        .nodes
        .saturating_add(haystack.nodes)
        .saturating_add(1);
    bounded_row_policy_expression(
        Spanned::new(
            RowPolicyExpression::In {
                needle: Box::new(needle.syntax),
                haystack: Box::new(haystack.syntax),
            },
            outer,
        ),
        depth,
        nodes,
    )
}

pub(crate) fn row_policy_is_null(
    value: ParsedRowPolicyExpression,
    negated: bool,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    let outer = value.syntax.span;
    bounded_row_policy_expression(
        Spanned::new(
            RowPolicyExpression::IsNull {
                value: Box::new(value.syntax),
                negated,
            },
            outer,
        ),
        value.depth.saturating_add(1),
        value.nodes.saturating_add(1),
    )
}

pub(crate) fn row_policy_exists(
    entity: Spanned<String>,
    index: Spanned<String>,
    arguments: Vec<ParsedRowPolicyExpression>,
    outer: Span,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    if arguments.is_empty() || arguments.len() > MAX_LIST_ITEMS {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::CollectionLimit,
            outer,
        ));
    }
    let depth = arguments
        .iter()
        .map(|argument| argument.depth)
        .max()
        .unwrap_or_default()
        .saturating_add(1);
    let nodes = arguments.iter().fold(3_usize, |total, argument| {
        total.saturating_add(argument.nodes)
    });
    bounded_row_policy_expression(
        Spanned::new(
            RowPolicyExpression::Exists {
                entity,
                index,
                arguments: arguments
                    .into_iter()
                    .map(ParsedRowPolicyExpression::into_syntax)
                    .collect(),
            },
            outer,
        ),
        depth,
        nodes,
    )
}

fn bounded_row_policy_expression(
    syntax: Spanned<RowPolicyExpression>,
    depth: usize,
    nodes: usize,
) -> Result<ParsedRowPolicyExpression, SyntaxDiagnostic> {
    if depth > MAX_NESTING_DEPTH {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::NestingLimit,
            syntax.span,
        ));
    }
    if nodes > MAX_AST_NODES {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::NodeLimit,
            syntax.span,
        ));
    }
    Ok(ParsedRowPolicyExpression {
        syntax,
        depth,
        nodes,
    })
}

fn map_parse_error(
    error: GrammarError,
    tokens: &[SpannedToken],
    source_end: usize,
) -> SyntaxDiagnostic {
    match error {
        ParseError::InvalidToken { location } => {
            SyntaxDiagnostic::new(SyntaxDiagnosticCode::InvalidToken, span(location, location))
        }
        ParseError::UnrecognizedEof {
            location: _,
            expected,
        } => diagnostic_with_expected(
            SyntaxDiagnosticCode::UnexpectedEnd,
            span(source_end, source_end),
            expected,
        ),
        ParseError::UnrecognizedToken {
            token: (start, token, end),
            expected,
        } => {
            if let Some(transition) = obsolete_saga_transition_span(tokens, start) {
                return obsolete_saga_transition(transition);
            }
            let mut diagnostic = diagnostic_with_expected(
                SyntaxDiagnosticCode::UnexpectedToken,
                span(start, end),
                expected,
            )
            .with_found(token.diagnostic_category());
            if matches!(token, Token::LeftParen)
                && let Some((call_span, hint)) = detect_invariant_function_call(tokens, start, end)
            {
                diagnostic = diagnostic.with_construct_hint(call_span, hint);
            }
            diagnostic
        }
        ParseError::ExtraToken {
            token: (start, token, end),
        } => SyntaxDiagnostic::new(SyntaxDiagnosticCode::UnexpectedToken, span(start, end))
            .with_found(token.diagnostic_category()),
        ParseError::User { error } => error,
    }
}

fn obsolete_saga_transition(transition: Span) -> SyntaxDiagnostic {
    let code = SyntaxDiagnosticCode::InvalidToken;
    SyntaxDiagnostic::with_expected(code, transition, vec!["next <step>"])
        .unwrap_or_else(|_| SyntaxDiagnostic::new(code, transition))
        .with_found("continue")
}

fn obsolete_saga_transition_span(tokens: &[SpannedToken], error_start: usize) -> Option<Span> {
    let error = tokens
        .iter()
        .position(|token| token.span.start() as usize == error_start)?;
    // An outcome branch's next `on` can be shifted as the missing action
    // target, so the parser may report the following outcome identifier.
    let previous = error.checked_sub(1)?;
    let action = if matches!(tokens[previous].value, Token::On | Token::Compensate) {
        previous.checked_sub(1)?
    } else {
        previous
    };
    let [on, _, open, effect, close, arrow, obsolete] =
        tokens.get(action.checked_sub(6)?..=action)?
    else {
        return None;
    };
    (matches!(on.value, Token::On)
        && matches!(open.value, Token::LeftParen)
        && (matches!(effect.value, Token::NoEffect)
            || token_identifier_name(&effect.value) == Some("effectful"))
        && matches!(close.value, Token::RightParen)
        && matches!(arrow.value, Token::FatArrow)
        && token_identifier_name(&obsolete.value) == Some("continue"))
    .then_some(obsolete.span)
}

fn detect_invariant_function_call(
    tokens: &[SpannedToken],
    paren_start: usize,
    paren_end: usize,
) -> Option<(Span, SyntaxConstructHint)> {
    let target_span = span(paren_start, paren_end);
    let paren_idx = tokens
        .iter()
        .position(|token| token.span == target_span && matches!(token.value, Token::LeftParen))?;
    if paren_idx == 0 {
        return None;
    }
    let callee_idx = paren_idx - 1;
    let callee_name = token_identifier_name(&tokens[callee_idx].value)?;
    let callee_span = tokens[callee_idx].span;

    let mut brace_depth = 0_usize;
    let mut pending_entity = false;
    let mut entity_body_start: Option<usize> = None;
    let mut in_invariant = false;
    for (idx, token) in tokens[..paren_idx].iter().enumerate() {
        if brace_depth == 1 {
            if matches!(token.value, Token::Entity) {
                pending_entity = true;
            } else if DeclarationKind::from_token(&token.value).is_some() {
                pending_entity = false;
            }
        } else if brace_depth == 2 {
            match token.value {
                Token::Invariant => in_invariant = true,
                Token::Key
                | Token::Field
                | Token::Index
                | Token::Unique
                | Token::Reference
                | Token::VectorField
                | Token::TextIndex
                | Token::LongPattern
                | Token::DeletePolicy
                | Token::Root
                | Token::Child
                | Token::PartitionBy
                | Token::ConflictKey => in_invariant = false,
                _ => {}
            }
        }
        match token.value {
            Token::LeftBrace => {
                brace_depth = brace_depth.saturating_add(1);
                if brace_depth == 2 && pending_entity {
                    entity_body_start = Some(idx + 1);
                    pending_entity = false;
                }
            }
            Token::RightBrace => {
                if brace_depth == 2 {
                    entity_body_start = None;
                    in_invariant = false;
                }
                brace_depth = brace_depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    if !in_invariant {
        return None;
    }

    let mut paren_depth = 0_usize;
    let mut close_paren_idx = None;
    for (idx, token) in tokens.iter().enumerate().skip(paren_idx) {
        match token.value {
            Token::LeftParen => paren_depth = paren_depth.saturating_add(1),
            Token::RightParen => {
                paren_depth = paren_depth.saturating_sub(1);
                if paren_depth == 0 {
                    close_paren_idx = Some(idx);
                    break;
                }
            }
            Token::LeftBrace | Token::RightBrace if paren_depth == 1 => break,
            _ => {}
        }
    }
    let call_span = match close_paren_idx {
        Some(close_idx) => callee_span.cover(tokens[close_idx].span),
        None => callee_span.cover(target_span),
    };

    if callee_name != "length" {
        return Some((call_span, SyntaxConstructHint::InvariantFunctionCall));
    }

    let Some(close_idx) = close_paren_idx else {
        return Some((call_span, SyntaxConstructHint::InvariantLengthCall));
    };
    if close_idx != paren_idx + 2 {
        return Some((call_span, SyntaxConstructHint::InvariantLengthCall));
    }
    let Some(arg_name) = token_identifier_name(&tokens[paren_idx + 1].value) else {
        return Some((call_span, SyntaxConstructHint::InvariantLengthCall));
    };
    let is_declared_string_field = entity_body_start
        .is_some_and(|start_idx| entity_declares_string_field(tokens, start_idx, arg_name));
    if !is_declared_string_field {
        return Some((call_span, SyntaxConstructHint::InvariantLengthCall));
    }

    if is_non_empty_length_comparison(tokens, callee_idx, close_idx) {
        return Some((
            call_span,
            SyntaxConstructHint::InvariantStringLengthNonEmpty {
                field: arg_name.to_owned(),
            },
        ));
    }
    if is_empty_length_comparison(tokens, callee_idx, close_idx) {
        return Some((
            call_span,
            SyntaxConstructHint::InvariantStringLengthEmpty {
                field: arg_name.to_owned(),
            },
        ));
    }

    Some((call_span, SyntaxConstructHint::InvariantLengthCall))
}

fn token_identifier_name(token: &Token) -> Option<&str> {
    match token {
        Token::Identifier(name) => Some(name.as_str()),
        _ => None,
    }
}

fn entity_declares_string_field(
    tokens: &[SpannedToken],
    entity_body_start: usize,
    field_name: &str,
) -> bool {
    let mut brace_depth = 2_usize;
    let mut idx = entity_body_start;
    while idx < tokens.len() {
        match &tokens[idx].value {
            Token::LeftBrace => brace_depth = brace_depth.saturating_add(1),
            Token::RightBrace => {
                if brace_depth == 2 {
                    break;
                }
                brace_depth = brace_depth.saturating_sub(1);
            }
            Token::Field if brace_depth == 2 => {
                if let Some(name) = tokens
                    .get(idx + 1)
                    .and_then(|t| token_identifier_name(&t.value))
                    && name == field_name
                    && matches!(tokens.get(idx + 2).map(|t| &t.value), Some(Token::Colon))
                    && matches!(tokens.get(idx + 3).map(|t| &t.value), Some(Token::String))
                {
                    return true;
                }
            }
            Token::Key if brace_depth == 2 => {
                if matches!(
                    tokens.get(idx + 1).map(|t| &t.value),
                    Some(Token::LeftParen)
                ) {
                    let mut key_idx = idx + 2;
                    while key_idx < tokens.len()
                        && !matches!(tokens[key_idx].value, Token::RightParen | Token::RightBrace)
                    {
                        if let Some(name) = token_identifier_name(&tokens[key_idx].value)
                            && name == field_name
                            && matches!(
                                tokens.get(key_idx + 1).map(|t| &t.value),
                                Some(Token::Colon)
                            )
                            && matches!(
                                tokens.get(key_idx + 2).map(|t| &t.value),
                                Some(Token::String)
                            )
                        {
                            return true;
                        }
                        key_idx += 1;
                    }
                }
            }
            _ => {}
        }
        idx += 1;
    }
    false
}

fn is_non_empty_length_comparison(
    tokens: &[SpannedToken],
    callee_idx: usize,
    close_idx: usize,
) -> bool {
    let after1 = tokens.get(close_idx + 1).map(|t| &t.value);
    let after2 = tokens.get(close_idx + 2).map(|t| &t.value);
    if matches!(
        (after1, after2),
        (Some(Token::Greater | Token::BangEqual), Some(Token::UIntLiteral(n))) if n == "0"
    ) || matches!(
        (after1, after2),
        (Some(Token::GreaterEqual), Some(Token::UIntLiteral(n))) if n == "1"
    ) {
        return true;
    }
    if callee_idx >= 2 {
        let before2 = &tokens[callee_idx - 2].value;
        let before1 = &tokens[callee_idx - 1].value;
        if (matches!(
            (before2, before1),
            (Token::UIntLiteral(n), Token::Less | Token::BangEqual) if n == "0"
        ) || matches!(
            (before2, before1),
            (Token::UIntLiteral(n), Token::LessEqual) if n == "1"
        )) && !after1.is_some_and(is_comparison_or_arithmetic_operator)
        {
            return true;
        }
    }
    let before1 = callee_idx
        .checked_sub(1)
        .and_then(|idx| tokens.get(idx))
        .map(|t| &t.value);
    matches!(
        before1,
        Some(Token::Colon | Token::AndAnd | Token::OrOr | Token::LeftParen)
    ) && !after1.is_some_and(is_comparison_or_arithmetic_operator)
}

fn is_empty_length_comparison(
    tokens: &[SpannedToken],
    callee_idx: usize,
    close_idx: usize,
) -> bool {
    let after1 = tokens.get(close_idx + 1).map(|t| &t.value);
    let after2 = tokens.get(close_idx + 2).map(|t| &t.value);
    if matches!(
        (after1, after2),
        (Some(Token::EqualEqual | Token::LessEqual), Some(Token::UIntLiteral(n))) if n == "0"
    ) || matches!(
        (after1, after2),
        (Some(Token::Less), Some(Token::UIntLiteral(n))) if n == "1"
    ) {
        return true;
    }
    if callee_idx >= 2 {
        let before2 = &tokens[callee_idx - 2].value;
        let before1 = &tokens[callee_idx - 1].value;
        if matches!(
            (before2, before1),
            (Token::UIntLiteral(n), Token::EqualEqual | Token::GreaterEqual) if n == "0"
        ) && !after1.is_some_and(is_comparison_or_arithmetic_operator)
        {
            return true;
        }
    }
    let before1 = callee_idx
        .checked_sub(1)
        .and_then(|idx| tokens.get(idx))
        .map(|t| &t.value);
    matches!(before1, Some(Token::Bang))
        && !after1.is_some_and(is_comparison_or_arithmetic_operator)
}

const fn is_comparison_or_arithmetic_operator(token: &Token) -> bool {
    matches!(
        token,
        Token::EqualEqual
            | Token::BangEqual
            | Token::Less
            | Token::LessEqual
            | Token::Greater
            | Token::GreaterEqual
            | Token::Plus
            | Token::Minus
            | Token::Star
            | Token::Slash
    )
}

#[derive(Clone, Copy)]
enum DeclarationKind {
    Entity,
    Event,
    Enum,
    Aggregate,
    Command,
    Projection,
    ColumnarProjection,
    PrincipalFact,
    RowPolicy,
    Role,
    Saga,
}

impl DeclarationKind {
    fn from_token(token: &Token) -> Option<Self> {
        match token {
            Token::Entity => Some(Self::Entity),
            Token::Event => Some(Self::Event),
            Token::Enum => Some(Self::Enum),
            Token::Aggregate => Some(Self::Aggregate),
            Token::Command => Some(Self::Command),
            Token::Projection => Some(Self::Projection),
            Token::ColumnarProjection => Some(Self::ColumnarProjection),
            Token::Principal => Some(Self::PrincipalFact),
            Token::Row => Some(Self::RowPolicy),
            Token::Role => Some(Self::Role),
            Token::Saga => Some(Self::Saga),
            _ => None,
        }
    }

    fn starts_item(self, token: &Token) -> bool {
        match self {
            Self::Entity => matches!(
                token,
                Token::Key
                    | Token::Field
                    | Token::Invariant
                    | Token::Index
                    | Token::Unique
                    | Token::Reference
                    | Token::VectorField
            ),
            Self::Event => matches!(token, Token::Colon),
            Self::Enum => matches!(token, Token::Identifier(_) | Token::IdempotencyKey),
            Self::Aggregate => matches!(
                token,
                Token::Root
                    | Token::Child
                    | Token::PartitionBy
                    | Token::ConflictKey
                    | Token::Invariant
            ),
            Self::Command => matches!(
                token,
                Token::Input
                    | Token::IdempotencyKey
                    | Token::Read
                    | Token::Mutate
                    | Token::Create
                    | Token::Require
                    | Token::Set
                    | Token::Overwrite
                    | Token::Emit
                    | Token::Return
            ),
            Self::Projection => matches!(
                token,
                Token::Source | Token::Where | Token::Key | Token::Measure | Token::Frontier
            ),
            Self::ColumnarProjection => matches!(token, Token::Source),
            Self::PrincipalFact => false,
            Self::RowPolicy => matches!(token, Token::Allow),
            Self::Role => matches!(token, Token::Command),
            Self::Saga => matches!(
                token,
                Token::PartitionBy
                    | Token::Input
                    | Token::IdempotencyKey
                    | Token::ExecutionRole
                    | Token::Step
            ),
        }
    }
}

#[derive(Default)]
struct ListFrame {
    completed: usize,
    active: bool,
}

fn validate_collection_bounds(tokens: &[SpannedToken]) -> Result<(), SyntaxDiagnostic> {
    let mut brace_depth = 0_usize;
    let mut declaration_count = 0_usize;
    let mut pending_declaration: Option<DeclarationKind> = None;
    let mut active_declaration: Option<DeclarationKind> = None;
    let mut declaration_items = 0_usize;
    let mut parenthesized_lists = Vec::<ListFrame>::new();
    let mut object_fields = Vec::<(usize, usize)>::new();
    let mut type_argument_depth = 0_usize;
    let mut previous: Option<&Token> = None;

    for token in tokens {
        let opens_type_arguments = matches!(token.value, Token::Less)
            && previous.is_some_and(|previous| {
                matches!(
                    previous,
                    Token::Decimal
                        | Token::Money
                        | Token::String
                        | Token::Bytes
                        | Token::Vector
                        | Token::Optional
                        | Token::List
                )
            });
        if opens_type_arguments {
            type_argument_depth = type_argument_depth.saturating_add(1);
        }

        if type_argument_depth == 0 {
            match &token.value {
                Token::LeftParen => {
                    start_list_entry(&mut parenthesized_lists, token.span)?;
                    parenthesized_lists.push(ListFrame::default());
                }
                Token::Comma => {
                    if let Some(frame) = parenthesized_lists.last_mut()
                        && frame.active
                    {
                        frame.completed = frame.completed.saturating_add(1);
                        frame.active = false;
                    }
                }
                Token::RightParen => {
                    parenthesized_lists.pop();
                }
                _ => start_list_entry(&mut parenthesized_lists, token.span)?,
            }
        }

        if brace_depth == 1
            && active_declaration.is_none()
            && let Some(kind) = DeclarationKind::from_token(&token.value)
        {
            increment_collection(&mut declaration_count, token.span)?;
            pending_declaration = Some(kind);
        }

        if brace_depth == 2
            && let Some(kind) = active_declaration
            && kind.starts_item(&token.value)
        {
            if matches!(kind, DeclarationKind::Enum) {
                increment_list(&mut declaration_items, token.span)?;
            } else {
                increment_collection(&mut declaration_items, token.span)?;
            }
        }

        if matches!(token.value, Token::Colon)
            && brace_depth >= 3
            && let Some((_, fields)) = object_fields.last_mut()
        {
            increment_list(fields, token.span)?;
        }

        match &token.value {
            Token::LeftBrace => {
                brace_depth = brace_depth.saturating_add(1);
                if brace_depth == 2
                    && let Some(kind) = pending_declaration.take()
                {
                    active_declaration = Some(kind);
                    declaration_items = 0;
                } else if brace_depth >= 3 {
                    object_fields.push((brace_depth, 0));
                }
            }
            Token::RightBrace => {
                if object_fields
                    .last()
                    .is_some_and(|(depth, _)| *depth == brace_depth)
                {
                    object_fields.pop();
                }
                if brace_depth == 2 {
                    active_declaration = None;
                    declaration_items = 0;
                }
                brace_depth = brace_depth.saturating_sub(1);
            }
            _ => {}
        }

        if type_argument_depth > 0 && matches!(token.value, Token::Greater) {
            type_argument_depth -= 1;
        }
        previous = Some(&token.value);
    }

    Ok(())
}

fn start_list_entry(frames: &mut [ListFrame], span: Span) -> Result<(), SyntaxDiagnostic> {
    if let Some(frame) = frames.last_mut()
        && !frame.active
    {
        if frame.completed == MAX_LIST_ITEMS {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::CollectionLimit,
                span,
            ));
        }
        frame.active = true;
    }
    Ok(())
}

fn increment_collection(count: &mut usize, span: Span) -> Result<(), SyntaxDiagnostic> {
    if *count == MAX_DECLARATION_ITEMS {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::CollectionLimit,
            span,
        ));
    }
    *count += 1;
    Ok(())
}

fn increment_list(count: &mut usize, span: Span) -> Result<(), SyntaxDiagnostic> {
    if *count == MAX_LIST_ITEMS {
        return Err(SyntaxDiagnostic::new(
            SyntaxDiagnosticCode::CollectionLimit,
            span,
        ));
    }
    *count += 1;
    Ok(())
}

fn diagnostic_with_expected(
    code: SyntaxDiagnosticCode,
    span: Span,
    expected: Vec<String>,
) -> SyntaxDiagnostic {
    let mut names: Vec<_> = expected
        .iter()
        .filter_map(|name| expected_name(name))
        .collect();
    names.sort_unstable();
    names.dedup();
    names.truncate(MAX_EXPECTED_TOKENS);
    SyntaxDiagnostic::with_expected(code, span, names)
        .unwrap_or_else(|_| SyntaxDiagnostic::new(code, span))
}

fn expected_name(rendered: &str) -> Option<&'static str> {
    let unquoted = rendered
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(rendered);
    EXPECTED_TOKEN_NAMES
        .iter()
        .copied()
        .find(|candidate| *candidate == unquoted)
}

const EXPECTED_TOKEN_NAMES: &[&str] = &[
    "contract",
    "version",
    "entity",
    "key",
    "field",
    "invariant",
    "index",
    "unique",
    "reference",
    "vector_field",
    "text_index",
    "cosine",
    "euclidean",
    "dot_product",
    "staleness_slo",
    "event",
    "enum",
    "aggregate",
    "root",
    "child",
    "partition_by",
    "policy_anchor",
    "conflict_key",
    "projection",
    "source",
    "where",
    "measure",
    "count",
    "sum",
    "frontier",
    "transactionally_ordered",
    "command",
    "input",
    "idempotency_key",
    "read",
    "mutate",
    "create",
    "init_or_mutate",
    "observe_or_initialize",
    "decide",
    "apply",
    "no_effect",
    "reject",
    "initialize",
    "as",
    "else",
    "require",
    "set",
    "overwrite",
    "embed",
    "emit",
    "return",
    "role",
    "saga",
    "execution_role",
    "step",
    "compensate",
    "bool",
    "i64",
    "u64",
    "timestamp",
    "date",
    "uuid",
    "decimal",
    "money",
    "string",
    "bytes",
    "optional",
    "list",
    "true",
    "false",
    "null",
    "{",
    "}",
    "(",
    ")",
    "<=",
    ">=",
    "=>",
    "==",
    "!=",
    "&&",
    "||",
    "<",
    ">",
    ",",
    ":",
    ".",
    "=",
    "!",
    "-",
    "*",
    "/",
    "+",
    "fixed decimal literal",
    "unsigned integer literal",
    "string literal",
    "identifier",
];

fn validate_document(document: &ContractDocument) -> Result<(), SyntaxDiagnostic> {
    let mut counter = NodeCounter::default();
    counter.add(3, document.contract.span)?;
    let contract = &document.contract.value;
    counter.collection(
        contract.declarations.len(),
        MAX_DECLARATION_ITEMS,
        document.contract.span,
    )?;
    counter.name(&contract.name)?;
    counter.name(&contract.version)?;
    for declaration in &contract.declarations {
        counter.declaration(declaration)?;
    }
    Ok(())
}

#[derive(Default)]
struct NodeCounter {
    nodes: usize,
}

impl NodeCounter {
    fn add(&mut self, amount: usize, span: Span) -> Result<(), SyntaxDiagnostic> {
        self.nodes = self.nodes.saturating_add(amount);
        if self.nodes > MAX_AST_NODES {
            return Err(SyntaxDiagnostic::new(SyntaxDiagnosticCode::NodeLimit, span));
        }
        Ok(())
    }

    fn collection(&self, length: usize, limit: usize, span: Span) -> Result<(), SyntaxDiagnostic> {
        if length > limit {
            return Err(SyntaxDiagnostic::new(
                SyntaxDiagnosticCode::CollectionLimit,
                span,
            ));
        }
        Ok(())
    }

    fn declaration(&mut self, declaration: &Spanned<Declaration>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, declaration.span)?;
        match &declaration.value {
            Declaration::Entity(entity) => {
                self.add(1, declaration.span)?;
                self.name(&entity.name)?;
                self.collection(entity.items.len(), MAX_DECLARATION_ITEMS, declaration.span)?;
                for item in &entity.items {
                    self.add(2, item.span)?;
                    match &item.value {
                        EntityItem::Key(key) => {
                            self.add(1, item.span)?;
                            self.typed_fields(&key.fields, item.span)?;
                        }
                        EntityItem::Field(field) => {
                            if field.secret.is_some() {
                                self.add(1, item.span)?;
                            }
                            self.add(1, field.name.span)?;
                            self.name(&field.name)?;
                            self.type_expression(&field.ty)?;
                        }
                        EntityItem::Invariant(invariant) => self.invariant(invariant)?,
                        EntityItem::Index(index) => {
                            self.add(1, item.span)?;
                            self.name(&index.name)?;
                            self.names(&index.fields, item.span)?;
                            self.collection(index.options.len(), MAX_DECLARATION_ITEMS, item.span)?;
                            for option in &index.options {
                                self.add(1, option.span)?;
                                match &option.value {
                                    crate::ast::IndexOption::Cover { fields } => {
                                        self.names(fields, option.span)?;
                                    }
                                    crate::ast::IndexOption::Presence { field }
                                    | crate::ast::IndexOption::TextKey { field, .. } => {
                                        self.name(field)?;
                                    }
                                }
                            }
                        }
                        EntityItem::Unique(unique) => {
                            self.add(1, item.span)?;
                            self.name(&unique.name)?;
                            self.names(&unique.fields, item.span)?;
                        }
                        EntityItem::Reference(reference) => {
                            self.add(1, item.span)?;
                            self.name(&reference.name)?;
                            self.names(&reference.source_fields, item.span)?;
                            self.name(&reference.target_entity)?;
                            self.names(&reference.target_fields, item.span)?;
                        }
                        EntityItem::VectorField(vector_field) => {
                            self.add(1, item.span)?;
                            self.name(&vector_field.name)?;
                            self.names(&vector_field.source_fields, item.span)?;
                        }
                        EntityItem::TextIndex(text_index) => {
                            self.add(1, item.span)?;
                            self.name(&text_index.name)?;
                            self.collection(
                                text_index.source_fields.len(),
                                MAX_LIST_ITEMS,
                                item.span,
                            )?;
                            for source in &text_index.source_fields {
                                self.add(1, source.span)?;
                                self.name(&source.value.field)?;
                            }
                            self.name(&text_index.analyzer)?;
                            self.name(&text_index.result_model)?;
                        }
                        EntityItem::LongPattern(pattern) => {
                            self.add(1, item.span)?;
                            self.name(&pattern.name)?;
                            self.name(&pattern.field)?;
                            self.name(&pattern.profile)?;
                            self.names(&pattern.operators, item.span)?;
                            self.collection(pattern.bounds.len(), MAX_LIST_ITEMS, item.span)?;
                            for bound in &pattern.bounds {
                                self.name(&bound.name)?;
                            }
                        }
                        EntityItem::DeletePolicy(policy) => {
                            self.add(1, item.span)?;
                            match policy {
                                DeletePolicyDeclaration::NoInbound => {}
                                DeletePolicyDeclaration::Restrict {
                                    source_entity,
                                    index,
                                } => {
                                    self.name(source_entity)?;
                                    self.name(index)?;
                                }
                                DeletePolicyDeclaration::Cascade { relationships } => {
                                    self.collection(
                                        relationships.len(),
                                        MAX_DECLARATION_ITEMS,
                                        item.span,
                                    )?;
                                    for relationship in relationships {
                                        self.add(2, relationship.span)?;
                                        self.name(&relationship.value.source_entity)?;
                                        self.name(&relationship.value.relationship)?;
                                        self.name(&relationship.value.index_entity)?;
                                        self.name(&relationship.value.index)?;
                                        self.add(1, relationship.value.maximum.span)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Declaration::Event(event) => {
                self.add(1, declaration.span)?;
                self.name(&event.name)?;
                if let Some(partition_by) = &event.partition_by {
                    self.add(1, partition_by.span)?;
                    self.names(&partition_by.value, partition_by.span)?;
                }
                if let Some(anchor) = &event.policy_anchor {
                    self.add(2, anchor.span)?;
                    self.name(&anchor.value.entity)?;
                    self.collection(
                        anchor.value.fields.len(),
                        MAX_DECLARATION_ITEMS,
                        anchor.span,
                    )?;
                    for field in &anchor.value.fields {
                        self.add(1, field.span)?;
                        self.name(&field.value.entity_field)?;
                        self.name(&field.value.payload_field)?;
                    }
                }
                self.collection(event.fields.len(), MAX_DECLARATION_ITEMS, declaration.span)?;
                for field in &event.fields {
                    self.add(1, field.span)?;
                    self.typed_field(&field.value)?;
                }
            }
            Declaration::Enum(enumeration) => {
                self.add(1, declaration.span)?;
                self.name(&enumeration.name)?;
                self.names(&enumeration.variants, declaration.span)?;
            }
            Declaration::Aggregate(aggregate) => {
                self.add(1, declaration.span)?;
                self.name(&aggregate.name)?;
                self.collection(
                    aggregate.items.len(),
                    MAX_DECLARATION_ITEMS,
                    declaration.span,
                )?;
                for item in &aggregate.items {
                    self.add(2, item.span)?;
                    match &item.value {
                        AggregateItem::Root(name) | AggregateItem::Child(name) => {
                            self.name(name)?
                        }
                        AggregateItem::PartitionBy(expression) => self.expression(expression)?,
                        AggregateItem::ConflictKey(expressions) => {
                            self.expressions(expressions, item.span)?;
                        }
                        AggregateItem::Invariant(invariant) => self.invariant(invariant)?,
                    }
                }
            }
            Declaration::Command(command) => {
                self.add(1, declaration.span)?;
                self.command(command, declaration.span)?;
            }
            Declaration::Workflow(workflow) => {
                self.add(1, declaration.span)?;
                self.name(&workflow.name)?;
                self.name(&workflow.entity)?;
                self.name(&workflow.state_field)?;
                let items = workflow
                    .transitions
                    .len()
                    .saturating_add(usize::from(workflow.lease.is_some()))
                    .saturating_add(2);
                self.collection(items, MAX_DECLARATION_ITEMS, declaration.span)?;
                for transition in &workflow.transitions {
                    self.add(2, transition.span)?;
                    self.name(&transition.value.name)?;
                    self.names(&transition.value.source_states, transition.span)?;
                    self.name(&transition.value.destination)?;
                }
                if let Some(lease) = &workflow.lease {
                    self.add(3, lease.span)?;
                    self.name(&lease.value.name)?;
                    self.name(&lease.value.owner_field)?;
                    self.name(&lease.value.expiry_field)?;
                    self.name(&lease.value.fencing_token_field)?;
                    if let Some(field) = &lease.value.attempt_field {
                        self.name(field)?;
                    }
                    self.name(&lease.value.minimum_duration_seconds)?;
                    self.name(&lease.value.maximum_duration_seconds)?;
                }
            }
            Declaration::Projection(projection) => {
                self.add(1, declaration.span)?;
                self.projection(projection, declaration.span)?;
            }
            Declaration::ColumnarProjection(columnar) => {
                self.add(1, declaration.span)?;
                self.name(&columnar.name)?;
                self.name(&columnar.source_entity)?;
                self.names(&columnar.fields, declaration.span)?;
            }
            Declaration::PrincipalFact(fact) => {
                self.add(1, declaration.span)?;
                self.name(&fact.name)?;
                self.type_expression(&fact.ty)?;
            }
            Declaration::RowPolicy(policy) => {
                self.add(1, declaration.span)?;
                self.name(&policy.name)?;
                self.name(&policy.entity)?;
                self.collection(policy.rules.len(), MAX_DECLARATION_ITEMS, declaration.span)?;
                for rule in &policy.rules {
                    self.add(2, rule.span)?;
                    self.add(1, rule.value.operation.span)?;
                    self.row_policy_expression(&rule.value.expression)?;
                }
            }
            Declaration::Role(role) => {
                self.add(1, declaration.span)?;
                self.name(&role.name)?;
                self.names(&role.commands, declaration.span)?;
            }
            Declaration::Saga(saga) => {
                self.add(1, declaration.span)?;
                self.name(&saga.name)?;
                self.name(&saga.partition_by)?;
                self.typed_fields(&saga.inputs, declaration.span)?;
                if let Some(idempotency) = &saga.idempotency {
                    self.add(2, idempotency.span)?;
                    self.expression(&idempotency.value.expression)?;
                }
                self.name(&saga.execution_role)?;
                self.collection(saga.steps.len(), MAX_DECLARATION_ITEMS, declaration.span)?;
                for step in &saga.steps {
                    self.add(2, step.span)?;
                    self.name(&step.value.name)?;
                    self.name(&step.value.command.value.command)?;
                    self.expressions(&step.value.command.value.arguments, step.value.command.span)?;
                    if let Some(comp) = &step.value.compensation {
                        self.add(1, comp.span)?;
                        self.name(&comp.value.command)?;
                        self.expressions(&comp.value.arguments, comp.span)?;
                    }
                    self.collection(step.value.branches.len(), MAX_DECLARATION_ITEMS, step.span)?;
                    for branch in &step.value.branches {
                        self.add(2, branch.span)?;
                        self.name(&branch.value.outcome)?;
                        self.add(1, branch.value.effect_class.span)?;
                        match &branch.value.action.value {
                            SagaStepAction::Next(target) => self.name(target)?,
                            SagaStepAction::Complete(outcome)
                            | SagaStepAction::Compensate(outcome)
                            | SagaStepAction::Abort(outcome)
                            | SagaStepAction::AbortUncompensated(outcome) => {
                                self.outcome(outcome)?;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn command(
        &mut self,
        command: &CommandDeclaration,
        span: Span,
    ) -> Result<(), SyntaxDiagnostic> {
        self.name(&command.name)?;
        let items = command
            .inputs
            .len()
            .saturating_add(command.service_values.len())
            .saturating_add(usize::from(command.idempotency.is_some()))
            .saturating_add(command.bindings.len())
            .saturating_add(command.decisions.len())
            .saturating_add(usize::from(command.bulk_iteration.is_some()))
            .saturating_add(command.requirements.len())
            .saturating_add(command.effects.len())
            .saturating_add(1);
        self.collection(items, MAX_DECLARATION_ITEMS, span)?;
        for input in &command.inputs {
            self.add(
                2 + usize::from(input.value.aggregate_bytes.is_some()),
                input.span,
            )?;
            self.typed_field(&input.value.field)?;
        }
        for value in &command.service_values {
            self.add(3, value.span)?;
            self.name(&value.value.name)?;
        }
        if let Some(idempotency) = &command.idempotency {
            self.add(2, idempotency.span)?;
            self.expression(&idempotency.value.expression)?;
        }
        for binding in &command.bindings {
            self.add(2, binding.span)?;
            match &binding.value {
                Binding::Read(entity)
                | Binding::Mutate(entity)
                | Binding::Create(entity)
                | Binding::Delete(entity) => {
                    self.entity_binding(entity, binding.span)?;
                }
                Binding::InitOrMutate(entity) => {
                    self.initialized_entity_binding(entity, binding.span)?;
                }
            }
        }
        for decision in &command.decisions {
            self.command_decision(decision)?;
        }
        if let Some(iteration) = &command.bulk_iteration {
            self.add(3, iteration.span)?;
            self.name(&iteration.value.element)?;
            self.name(&iteration.value.collection)?;
            let items = iteration
                .value
                .bindings
                .len()
                .saturating_add(iteration.value.decisions.len())
                .saturating_add(iteration.value.requirements.len())
                .saturating_add(iteration.value.effects.len());
            self.collection(items, MAX_DECLARATION_ITEMS, iteration.span)?;
            for binding in &iteration.value.bindings {
                self.add(2, binding.span)?;
                match &binding.value {
                    Binding::Read(entity)
                    | Binding::Mutate(entity)
                    | Binding::Create(entity)
                    | Binding::Delete(entity) => self.entity_binding(entity, binding.span)?,
                    Binding::InitOrMutate(entity) => {
                        self.initialized_entity_binding(entity, binding.span)?;
                    }
                }
            }
            for decision in &iteration.value.decisions {
                self.command_decision(decision)?;
            }
            for requirement in &iteration.value.requirements {
                self.add(2, requirement.span)?;
                self.name(&requirement.value.name)?;
                self.expression(&requirement.value.condition)?;
                self.outcome(&requirement.value.rejection)?;
            }
            for effect in &iteration.value.effects {
                self.effect(effect)?;
            }
        }
        for requirement in &command.requirements {
            self.add(2, requirement.span)?;
            self.name(&requirement.value.name)?;
            self.expression(&requirement.value.condition)?;
            self.outcome(&requirement.value.rejection)?;
        }
        for effect in &command.effects {
            self.effect(effect)?;
        }
        self.add(2, command.return_clause.span)?;
        self.outcome(&command.return_clause.value.outcome)
    }

    fn command_decision(
        &mut self,
        decision: &Spanned<CommandDecision>,
    ) -> Result<(), SyntaxDiagnostic> {
        self.add(4, decision.span)?;
        self.initialized_entity_binding(&decision.value.binding, decision.span)?;
        self.name(&decision.value.subject)?;
        self.collection(
            decision.value.when_arms.len(),
            MAX_COMMAND_DECISION_ARMS,
            decision.span,
        )?;
        for arm in &decision.value.when_arms {
            self.add(2, arm.span)?;
            self.expression(&arm.value.predicate)?;
            self.decision_action(&arm.value.action)?;
        }
        self.decision_action(&decision.value.else_action)
    }

    fn decision_action(
        &mut self,
        action: &Spanned<DecisionAction>,
    ) -> Result<(), SyntaxDiagnostic> {
        self.add(1, action.span)?;
        match &action.value {
            DecisionAction::Apply { bindings, effects } => {
                self.collection(
                    bindings.len().saturating_add(effects.len()),
                    MAX_DECLARATION_ITEMS,
                    action.span,
                )?;
                for binding in bindings {
                    self.add(2, binding.span)?;
                    match &binding.value {
                        Binding::Read(entity)
                        | Binding::Mutate(entity)
                        | Binding::Create(entity)
                        | Binding::Delete(entity) => self.entity_binding(entity, binding.span)?,
                        Binding::InitOrMutate(entity) => {
                            self.initialized_entity_binding(entity, binding.span)?;
                        }
                    }
                }
                for effect in effects {
                    self.effect(effect)?;
                }
                Ok(())
            }
            DecisionAction::NoEffect => Ok(()),
            DecisionAction::Reject(outcome) => self.outcome(outcome),
        }
    }

    fn effect(&mut self, effect: &Spanned<Effect>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, effect.span)?;
        match &effect.value {
            Effect::Set(set) => {
                self.add(1, effect.span)?;
                self.path(&set.target)?;
                self.expression(&set.value)?;
                if let Some(name) = &set.checked_by {
                    self.name(name)?;
                }
                self.collection(set.reveals.len(), MAX_LIST_ITEMS, effect.span)?;
                for reveal in &set.reveals {
                    self.add(1, reveal.span)?;
                    self.path(reveal)?;
                }
            }
            Effect::Embed(embed) => {
                self.add(2, effect.span)?;
                self.path(&embed.target)?;
                self.expression(&embed.value)?;
                self.expression(&embed.model_identity)?;
                self.expression(&embed.model_version)?;
            }
            Effect::Emit(emit) => {
                self.add(1, effect.span)?;
                self.name(&emit.event)?;
                self.object(&emit.payload)?;
            }
            Effect::WorkflowTransition(transition) => {
                self.add(3, effect.span)?;
                self.name(&transition.transition)?;
                self.name(&transition.binding)?;
                self.expression(&transition.expected_revision)?;
                self.outcome(&transition.stale)?;
                self.outcome(&transition.illegal)?;
            }
            Effect::WorkflowLease(lease) => {
                self.add(3, effect.span)?;
                self.name(&lease.lease)?;
                self.name(&lease.binding)?;
                match &lease.operation {
                    WorkflowLeaseOperation::Claim {
                        owner,
                        duration_seconds,
                        expected_revision,
                        stale,
                        unavailable,
                        invalid,
                        exhausted,
                    } => {
                        self.expression(owner)?;
                        self.expression(duration_seconds)?;
                        self.expression(expected_revision)?;
                        self.outcome(stale)?;
                        self.outcome(unavailable)?;
                        self.outcome(invalid)?;
                        self.outcome(exhausted)?;
                    }
                    WorkflowLeaseOperation::Renew {
                        owner,
                        fencing_token,
                        duration_seconds,
                        expected_revision,
                        stale,
                        invalid,
                        expired,
                        exhausted,
                    } => {
                        self.expression(owner)?;
                        self.expression(fencing_token)?;
                        self.expression(duration_seconds)?;
                        self.expression(expected_revision)?;
                        self.outcome(stale)?;
                        self.outcome(invalid)?;
                        self.outcome(expired)?;
                        self.outcome(exhausted)?;
                    }
                    WorkflowLeaseOperation::Release {
                        owner,
                        fencing_token,
                        expected_revision,
                        stale,
                        invalid,
                    } => {
                        self.expression(owner)?;
                        self.expression(fencing_token)?;
                        self.expression(expected_revision)?;
                        self.outcome(stale)?;
                        self.outcome(invalid)?;
                    }
                    WorkflowLeaseOperation::Expire {
                        expected_revision,
                        stale,
                        active,
                    } => {
                        self.expression(expected_revision)?;
                        self.outcome(stale)?;
                        self.outcome(active)?;
                    }
                    WorkflowLeaseOperation::Fence {
                        owner,
                        fencing_token,
                        expected_revision,
                        stale,
                        invalid,
                        expired,
                    } => {
                        self.expression(owner)?;
                        self.expression(fencing_token)?;
                        self.expression(expected_revision)?;
                        self.outcome(stale)?;
                        self.outcome(invalid)?;
                        self.outcome(expired)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn projection(
        &mut self,
        projection: &ProjectionDeclaration,
        span: Span,
    ) -> Result<(), SyntaxDiagnostic> {
        self.name(&projection.name)?;
        self.name(&projection.source_event)?;
        let items = 3_usize
            .saturating_add(usize::from(projection.filter.is_some()))
            .saturating_add(projection.measures.len());
        self.collection(items, MAX_DECLARATION_ITEMS, span)?;
        if let Some(filter) = &projection.filter {
            self.expression(filter)?;
        }
        self.expressions(&projection.key, span)?;
        for measure in &projection.measures {
            self.add(2, measure.span)?;
            self.name(&measure.value.name)?;
            self.add(2, measure.value.aggregation.span)?;
            if let Aggregation::Sum(expression)
            | Aggregation::Min(expression)
            | Aggregation::Max(expression)
            | Aggregation::Mean(expression) = &measure.value.aggregation.value
            {
                self.expression(expression)?;
            }
        }
        self.add(2, projection.frontier.span)
    }

    fn entity_binding(
        &mut self,
        binding: &EntityBinding,
        span: Span,
    ) -> Result<(), SyntaxDiagnostic> {
        self.add(1, span)?;
        if let Some(index) = &binding.selection_index {
            self.name(index)?;
        }
        self.name(&binding.entity)?;
        self.expressions(&binding.arguments, span)?;
        self.name(&binding.binding)?;
        self.outcome(&binding.failure)?;
        if let Some(failure) = &binding.restriction_failure {
            self.outcome(failure)?;
        }
        if let Some(failure) = &binding.cascade_failure {
            self.outcome(failure)?;
        }
        Ok(())
    }

    fn initialized_entity_binding(
        &mut self,
        binding: &InitializedEntityBinding,
        span: Span,
    ) -> Result<(), SyntaxDiagnostic> {
        self.add(1, span)?;
        self.name(&binding.entity)?;
        self.expressions(&binding.arguments, span)?;
        self.name(&binding.binding)?;
        self.object(&binding.initializer)
    }

    fn outcome(&mut self, outcome: &Spanned<OutcomeExpression>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, outcome.span)?;
        self.name(&outcome.value.name)?;
        self.object(&outcome.value.payload)
    }

    fn object(&mut self, object: &Spanned<ObjectLiteral>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, object.span)?;
        self.collection(object.value.fields.len(), MAX_LIST_ITEMS, object.span)?;
        for field in &object.value.fields {
            self.add(2, field.span)?;
            self.name(&field.value.name)?;
            self.expression(&field.value.value)?;
            self.collection(field.value.reveals.len(), MAX_LIST_ITEMS, field.span)?;
            for reveal in &field.value.reveals {
                self.add(1, reveal.span)?;
                self.path(reveal)?;
            }
        }
        Ok(())
    }

    fn invariant(&mut self, invariant: &InvariantDeclaration) -> Result<(), SyntaxDiagnostic> {
        self.add(1, invariant.name.span)?;
        self.name(&invariant.name)?;
        self.expression(&invariant.expression)
    }

    fn typed_fields(
        &mut self,
        fields: &[Spanned<TypedField>],
        span: Span,
    ) -> Result<(), SyntaxDiagnostic> {
        self.collection(fields.len(), MAX_LIST_ITEMS, span)?;
        for field in fields {
            self.add(1, field.span)?;
            self.typed_field(&field.value)?;
        }
        Ok(())
    }

    fn typed_field(&mut self, field: &TypedField) -> Result<(), SyntaxDiagnostic> {
        self.add(1, field.name.span)?;
        self.name(&field.name)?;
        self.type_expression(&field.ty)
    }

    fn type_expression(&mut self, ty: &Spanned<TypeExpression>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, ty.span)?;
        match &ty.value {
            TypeExpression::Decimal { precision, scale } => {
                self.name(precision)?;
                self.name(scale)
            }
            TypeExpression::Money { currency }
            | TypeExpression::String { maximum: currency }
            | TypeExpression::Bytes { maximum: currency }
            | TypeExpression::Vector {
                dimension: currency,
            } => self.add(1, currency.span),
            TypeExpression::Optional(inner) | TypeExpression::Patch(inner) => {
                self.type_expression(inner)
            }
            TypeExpression::List {
                element,
                minimum,
                maximum,
            } => {
                self.type_expression(element)?;
                if let Some(minimum) = minimum {
                    self.add(1, minimum.span)?;
                }
                self.add(1, maximum.span)
            }
            TypeExpression::Named(name) => self.name(name),
            TypeExpression::Bool
            | TypeExpression::I64
            | TypeExpression::U64
            | TypeExpression::Timestamp
            | TypeExpression::Date
            | TypeExpression::Uuid => Ok(()),
        }
    }

    fn expressions(
        &mut self,
        expressions: &[Spanned<Expression>],
        span: Span,
    ) -> Result<(), SyntaxDiagnostic> {
        self.collection(expressions.len(), MAX_LIST_ITEMS, span)?;
        for expression in expressions {
            self.expression(expression)?;
        }
        Ok(())
    }

    fn expression(&mut self, expression: &Spanned<Expression>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, expression.span)?;
        match &expression.value {
            Expression::Literal(literal) => self.add(2, literal.span),
            Expression::Path(path) => self.path(path),
            Expression::Parenthesized(inner) => self.expression(inner),
            Expression::Unary { operator, operand } => {
                self.add(2, operator.span)?;
                self.expression(operand)
            }
            Expression::Binary {
                left,
                operator,
                right,
            } => {
                self.expression(left)?;
                self.add(2, operator.span)?;
                self.expression(right)
            }
        }
    }

    fn path(&mut self, path: &Spanned<Path>) -> Result<(), SyntaxDiagnostic> {
        self.add(2, path.span)?;
        for segment in &path.value.segments {
            self.name(segment)?;
        }
        Ok(())
    }

    fn row_policy_expression(
        &mut self,
        expression: &Spanned<RowPolicyExpression>,
    ) -> Result<(), SyntaxDiagnostic> {
        self.add(2, expression.span)?;
        match &expression.value {
            RowPolicyExpression::Literal(literal) => self.add(2, literal.span),
            RowPolicyExpression::Path(path) => self.path(path),
            RowPolicyExpression::Parenthesized(inner) | RowPolicyExpression::Not(inner) => {
                self.row_policy_expression(inner)
            }
            RowPolicyExpression::Binary {
                left,
                operator,
                right,
            } => {
                self.row_policy_expression(left)?;
                self.add(2, operator.span)?;
                self.row_policy_expression(right)
            }
            RowPolicyExpression::In { needle, haystack } => {
                self.row_policy_expression(needle)?;
                self.row_policy_expression(haystack)
            }
            RowPolicyExpression::IsNull { value, .. } => self.row_policy_expression(value),
            RowPolicyExpression::Exists {
                entity,
                index,
                arguments,
            } => {
                self.name(entity)?;
                self.name(index)?;
                self.collection(arguments.len(), MAX_LIST_ITEMS, expression.span)?;
                for argument in arguments {
                    self.row_policy_expression(argument)?;
                }
                Ok(())
            }
        }
    }

    fn names(&mut self, names: &[Spanned<String>], span: Span) -> Result<(), SyntaxDiagnostic> {
        self.collection(names.len(), MAX_LIST_ITEMS, span)?;
        for name in names {
            self.name(name)?;
        }
        Ok(())
    }

    fn name(&mut self, name: &Spanned<String>) -> Result<(), SyntaxDiagnostic> {
        self.add(1, name.span)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ast_node_budget_accepts_the_limit_and_rejects_the_next_node() {
        let mut counter = NodeCounter::default();
        counter
            .add(MAX_AST_NODES, Span::ZERO)
            .expect("the exact AST-node limit is valid");
        let diagnostic = counter
            .add(1, Span::ZERO)
            .expect_err("one node above the AST limit must fail");
        assert_eq!(diagnostic.code(), SyntaxDiagnosticCode::NodeLimit);
    }
}
