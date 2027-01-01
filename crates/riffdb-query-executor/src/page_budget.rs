use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use riffdb_query_ir::{
    OperationalAggregateV1, QueryAccessKind, QueryAccessProgramV1, QueryAccessStep,
    QueryPredicateValue, candidate_source_binding_name,
};
use riffdb_riffql_syntax::Cardinality;
use riffdb_types::{CanonicalValue, QueryCostVectorV1, ServiceIngressKindV1};

use crate::{
    QueryAggregateCell, QueryAggregateRow, QueryExecutionError, QueryResultValue, QueryRow,
};

/// Move-only decrementing work allowance for one exact compiled query.
///
/// Fuel is created from the plan-hashed cost vector inside the closed executor
/// and is never serialized into a cursor or returned with a result.
pub struct QueryExecutionFuel {
    access_steps: u64,
    scanned_index_rows: u64,
    pub(crate) point_reads: u64,
    dependent_keys: u64,
    pub(crate) intermediate_rows: u64,
    projected_values: u64,
    encoded_result_bytes: u64,
}

impl std::fmt::Debug for QueryExecutionFuel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("QueryExecutionFuel([REDACTED])")
    }
}

impl QueryExecutionFuel {
    pub(crate) fn from_cost(cost: QueryCostVectorV1) -> Self {
        let scan_headroom = cost.access_steps();
        Self {
            access_steps: cost.access_steps(),
            scanned_index_rows: cost.scanned_index_rows().saturating_add(scan_headroom),
            point_reads: cost.point_reads(),
            dependent_keys: cost.dependent_keys(),
            intermediate_rows: cost.intermediate_rows(),
            projected_values: cost.projected_values(),
            encoded_result_bytes: cost.encoded_result_bytes(),
        }
    }

    pub(crate) fn step(&mut self) -> Result<(), QueryExecutionError> {
        burn(&mut self.access_steps, 1)
    }

    pub(crate) fn scans(&mut self, amount: u64) -> Result<(), QueryExecutionError> {
        burn(&mut self.scanned_index_rows, amount)
    }

    pub(crate) fn points(&mut self, amount: u64) -> Result<(), QueryExecutionError> {
        burn(&mut self.point_reads, amount)
    }

    pub(crate) fn dependent_keys(&mut self, amount: u64) -> Result<(), QueryExecutionError> {
        burn(&mut self.dependent_keys, amount)
    }

    pub(crate) fn intermediates(&mut self, amount: u64) -> Result<(), QueryExecutionError> {
        burn(&mut self.intermediate_rows, amount)
    }

    pub(crate) fn projected_values(&mut self, amount: u64) -> Result<(), QueryExecutionError> {
        burn(&mut self.projected_values, amount)
    }

    pub(crate) fn encoded_result(&mut self, amount: u64) -> Result<(), QueryExecutionError> {
        burn(&mut self.encoded_result_bytes, amount)
    }
}

fn burn(remaining: &mut u64, amount: u64) -> Result<(), QueryExecutionError> {
    *remaining = remaining
        .checked_sub(amount)
        .ok_or(QueryExecutionError::FuelExhausted)?;
    Ok(())
}

pub(crate) const MCP_OUTBOUND_FRAME_MAX_BYTES: usize = 4_194_304;
pub(crate) const MCP_ENVELOPE_FRAMING_RESERVE_BYTES: usize = 16_384;

thread_local! {
    static ACTIVE_QUERY_PAGE_INGRESS_V1: Cell<ServiceIngressKindV1> =
        const { Cell::new(ServiceIngressKindV1::Grpc) };
    static ACTIVE_MATERIALIZED_SIBLING_MCP_BYTES_V1: Cell<Option<usize>> =
        const { Cell::new(None) };
}

struct QueryPageIngressGuardV1 {
    prior: ServiceIngressKindV1,
}

impl Drop for QueryPageIngressGuardV1 {
    fn drop(&mut self) {
        ACTIVE_QUERY_PAGE_INGRESS_V1.with(|cell| cell.set(self.prior));
    }
}

pub(crate) struct MaterializedSiblingBudgetGuardV1 {
    prior: Option<usize>,
}

impl Drop for MaterializedSiblingBudgetGuardV1 {
    fn drop(&mut self) {
        ACTIVE_MATERIALIZED_SIBLING_MCP_BYTES_V1.with(|cell| cell.set(self.prior));
    }
}

#[doc(hidden)]
pub fn with_ingress_page_budget_v1<R>(ingress: ServiceIngressKindV1, run: impl FnOnce() -> R) -> R {
    let prior = ACTIVE_QUERY_PAGE_INGRESS_V1.with(|cell| {
        let prev = cell.get();
        cell.set(ingress);
        prev
    });
    let _guard = QueryPageIngressGuardV1 { prior };
    run()
}

#[doc(hidden)]
#[must_use]
pub fn is_mcp_page_budget_active_v1() -> bool {
    ACTIVE_QUERY_PAGE_INGRESS_V1.with(|cell| cell.get().is_hosted_http())
}

pub(crate) fn enter_materialized_sibling_mcp_bytes_v1(
    sibling_bytes: usize,
) -> MaterializedSiblingBudgetGuardV1 {
    let prior = ACTIVE_MATERIALIZED_SIBLING_MCP_BYTES_V1.with(|cell| {
        let prev = cell.get();
        cell.set(Some(sibling_bytes));
        prev
    });
    MaterializedSiblingBudgetGuardV1 { prior }
}

#[doc(hidden)]
#[must_use]
pub fn has_materialized_sibling_mcp_bytes_v1() -> bool {
    ACTIVE_MATERIALIZED_SIBLING_MCP_BYTES_V1.with(|cell| cell.get().is_some_and(|bytes| bytes > 0))
}

pub(crate) fn is_cursor_paginated_result_step_v1(step: &QueryAccessStep) -> bool {
    step.cardinality() == Cardinality::Many
        && step.cursor_parameter().is_some()
        && !step.result_names().is_empty()
        && matches!(
            step.access(),
            QueryAccessKind::Index { .. }
                | QueryAccessKind::PrimaryKeyRange { .. }
                | QueryAccessKind::PartitionSetIndex { .. }
                | QueryAccessKind::CandidateRootHydration { .. }
        )
}

fn step_references_any_binding(
    program: &QueryAccessProgramV1,
    step: &QueryAccessStep,
    aggregates: &[OperationalAggregateV1],
    bindings: &BTreeSet<&str>,
) -> bool {
    if step
        .dependencies()
        .iter()
        .any(|dep| bindings.contains(dep.as_str()))
    {
        return true;
    }
    match step.access() {
        QueryAccessKind::DependentPointBatch { source_binding, .. }
            if bindings.contains(source_binding.as_str()) =>
        {
            return true;
        }
        QueryAccessKind::ExpansionIndex { driver_binding, .. }
            if bindings.contains(driver_binding.as_str()) =>
        {
            return true;
        }
        QueryAccessKind::CandidateRootHydration { order, .. }
            if order.iter().any(|term| {
                term.field()
                    .split_once('.')
                    .is_some_and(|(source_binding, _)| bindings.contains(source_binding))
            }) =>
        {
            return true;
        }
        _ => {}
    }
    if step.predicates().iter().any(|pred| match pred.value() {
        QueryPredicateValue::BindingField { binding, .. }
        | QueryPredicateValue::BindingFieldSet { binding, .. } => {
            bindings.contains(binding.as_str())
        }
        QueryPredicateValue::CandidateBinding { name } => program
            .surface()
            .candidates()
            .iter()
            .find(|candidate| candidate.name() == name)
            .is_some_and(|candidate| {
                (0..candidate.sources().len()).any(|source_index| {
                    candidate_source_binding_name(name, source_index)
                        .is_some_and(|source| bindings.contains(source.as_str()))
                })
            }),
        _ => false,
    }) {
        return true;
    }
    aggregates
        .iter()
        .filter(|agg| agg.source_binding() == step.binding())
        .any(|agg| {
            agg.parent_binding().is_some_and(|p| bindings.contains(p))
                || agg.having().iter().any(|pred| match pred.value() {
                    QueryPredicateValue::BindingField { binding, .. } => {
                        bindings.contains(binding.as_str())
                    }
                    _ => false,
                })
                || agg.measures().iter().any(|m| {
                    m.filter().iter().any(|pred| match pred.value() {
                        QueryPredicateValue::BindingField { binding, .. } => {
                            bindings.contains(binding.as_str())
                        }
                        _ => false,
                    })
                })
        })
}

/// Schedules independent non-paged sibling steps ahead of a cursor-paginated
/// `Many` step so exact materialized sibling encoding sizes are known before
/// scanning the paged binding. Relative topological order among non-paged steps
/// and all steps transitively dependent on the paged binding is preserved.
pub(crate) fn ordered_steps_for_paged_budget(
    program: &QueryAccessProgramV1,
    aggregates: &[OperationalAggregateV1],
) -> (Vec<usize>, Option<usize>, bool) {
    let steps = program.steps();
    let Some(paged_idx) = steps.iter().position(is_cursor_paginated_result_step_v1) else {
        return ((0..steps.len()).collect(), None, false);
    };

    let mut dep_bindings = BTreeSet::from([steps[paged_idx].binding()]);
    let mut independent_before = Vec::new();
    let mut dependent_after = Vec::new();
    for (idx, step) in steps.iter().enumerate().skip(paged_idx + 1) {
        if step_references_any_binding(program, step, aggregates, &dep_bindings) {
            dep_bindings.insert(step.binding());
            dependent_after.push(idx);
        } else {
            independent_before.push(idx);
        }
    }

    let mut order = Vec::with_capacity(steps.len());
    order.extend(0..paged_idx);
    order.extend(independent_before);
    order.push(paged_idx);
    order.extend(dependent_after.iter().copied());

    let has_post_paged_work = !dependent_after.is_empty()
        || aggregates.iter().any(|agg| {
            dep_bindings.contains(agg.source_binding())
                || agg
                    .parent_binding()
                    .is_some_and(|p| dep_bindings.contains(p))
        });

    (order, Some(paged_idx), has_post_paged_work)
}

#[doc(hidden)]
pub fn step_page_byte_budget_v1(step: &QueryAccessStep) -> Option<usize> {
    if !is_cursor_paginated_result_step_v1(step) {
        return None;
    }

    // Both Hosted HTTP MCP and Stdio MCP (`riffdb-mcp`, an ordinary gRPC client)
    // render every query page into a `CallToolResult` carrying `structuredContent`
    // plus JSON-escaped `content[0].text` within `MCP_OUTBOUND_MESSAGE_MAX_BYTES`
    // (4 MiB). Budgeting cursor-paginated `Many` steps against that worst-case
    // presentation envelope guarantees every surface (gRPC, `riffdb-driverd`,
    // CLI `--output json`, Hosted MCP, and Stdio MCP) stays within 4 MiB.
    let active_materialized = ACTIVE_MATERIALIZED_SIBLING_MCP_BYTES_V1.with(Cell::get);
    if let Some(sibling_mcp_bytes) = active_materialized {
        let reserved = sibling_mcp_bytes.saturating_add(MCP_ENVELOPE_FRAMING_RESERVE_BYTES);
        return Some(MCP_OUTBOUND_FRAME_MAX_BYTES.saturating_sub(reserved));
    }

    // Standalone unit-test fallback outside executor sibling tracking:
    // preserve the step's own binary budget capped at the 4 MiB MCP frame limit
    // instead of applying a flat worst-case multiplier that collapses multi-step
    // queries to 1 row per page (F-98).
    let max_frame = MCP_OUTBOUND_FRAME_MAX_BYTES.saturating_sub(MCP_ENVELOPE_FRAMING_RESERVE_BYTES);
    if let Some(budget) = step.internal_page_byte_budget() {
        let binary_budget = usize::try_from(budget).ok()?;
        Some(binary_budget.min(max_frame))
    } else {
        Some(max_frame)
    }
}

fn estimated_mcp_value_result_bytes_v1(value: &CanonicalValue) -> usize {
    match value {
        CanonicalValue::Null | CanonicalValue::Bool(_) => 16,
        CanonicalValue::I64(_) | CanonicalValue::U64(_) => 64,
        CanonicalValue::Decimal(_)
        | CanonicalValue::Money(_)
        | CanonicalValue::Timestamp(_)
        | CanonicalValue::Date(_)
        | CanonicalValue::Uuid(_)
        | CanonicalValue::Enum { .. } => 160,
        CanonicalValue::String(text) => {
            let mut total = 6usize;
            for &byte in text.as_str().as_bytes() {
                let weight = match byte {
                    b'"' | b'\\' => 6,
                    b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => 5,
                    0x00..=0x1f => 13,
                    _ => 2,
                };
                total = total.saturating_add(weight);
            }
            total
        }
        CanonicalValue::Bytes(bytes) => {
            let base64_len = bytes.as_bytes().len().div_ceil(3).saturating_mul(4);
            base64_len.saturating_mul(2).saturating_add(6)
        }
        CanonicalValue::List(list) => list.values().iter().fold(8usize, |acc, item| {
            acc.saturating_add(estimated_mcp_value_result_bytes_v1(item))
                .saturating_add(4)
        }),
        CanonicalValue::Record(record) => record.fields().iter().fold(16usize, |acc, (_, item)| {
            acc.saturating_add(estimated_mcp_value_result_bytes_v1(item))
                .saturating_add(160)
        }),
        CanonicalValue::Vector(vector) => vector
            .components()
            .len()
            .saturating_mul(48)
            .saturating_add(8),
    }
}

fn estimated_aggregate_cell_mcp_bytes_v1(cell: &QueryAggregateCell) -> usize {
    match cell {
        QueryAggregateCell::Canonical(val) => estimated_mcp_value_result_bytes_v1(val),
        QueryAggregateCell::ExactDecimal { .. } => 192,
        QueryAggregateCell::ExactMean { .. } => 384,
    }
}

fn estimated_aggregate_row_mcp_bytes_v1(row: &QueryAggregateRow) -> usize {
    row.fields()
        .iter()
        .fold(64usize, |acc, (field_name, cell)| {
            acc.saturating_add(field_name.len().saturating_mul(2))
                .saturating_add(32)
                .saturating_add(estimated_aggregate_cell_mcp_bytes_v1(cell))
        })
}

fn estimated_row_nested_mcp_bytes_v1(row: &QueryRow) -> usize {
    let nested_rows_bytes = row
        .nested_fields()
        .fold(0usize, |acc, (nested_name, nested_rows)| {
            let children = nested_rows.iter().fold(16usize, |inner, child| {
                inner.saturating_add(estimated_projected_row_mcp_bytes_v1(child))
            });
            acc.saturating_add(nested_name.len().saturating_mul(2))
                .saturating_add(32)
                .saturating_add(children)
        });
    let nested_aggregates_bytes =
        row.nested_aggregate_fields()
            .fold(0usize, |acc, (agg_name, agg_rows)| {
                let groups = agg_rows.iter().fold(16usize, |inner, agg_row| {
                    inner.saturating_add(estimated_aggregate_row_mcp_bytes_v1(agg_row))
                });
                acc.saturating_add(agg_name.len().saturating_mul(2))
                    .saturating_add(32)
                    .saturating_add(groups)
            });
    nested_rows_bytes.saturating_add(nested_aggregates_bytes)
}

fn estimated_projected_row_mcp_bytes_v1(row: &QueryRow) -> usize {
    let scalar_bytes = row.fields().fold(64usize, |acc, (field_name, val)| {
        acc.saturating_add(field_name.len().saturating_mul(2))
            .saturating_add(32)
            .saturating_add(estimated_mcp_value_result_bytes_v1(val))
    });
    scalar_bytes.saturating_add(estimated_row_nested_mcp_bytes_v1(row))
}

pub(crate) fn estimated_result_fields_mcp_bytes_v1(
    result_fields: &BTreeMap<String, QueryResultValue>,
) -> usize {
    result_fields.iter().fold(0usize, |acc, (name, value)| {
        let key_overhead = name.len().saturating_mul(2).saturating_add(48);
        let payload = match value {
            QueryResultValue::One(row) => estimated_projected_row_mcp_bytes_v1(row),
            QueryResultValue::Maybe(None) => 16,
            QueryResultValue::Maybe(Some(row)) => estimated_projected_row_mcp_bytes_v1(row),
            QueryResultValue::Many(rows) => rows.iter().fold(16usize, |sum, row| {
                sum.saturating_add(estimated_projected_row_mcp_bytes_v1(row))
            }),
            QueryResultValue::AggregateOne(agg) => estimated_aggregate_row_mcp_bytes_v1(agg),
            QueryResultValue::AggregateMany(aggs) => aggs.iter().fold(16usize, |sum, agg| {
                sum.saturating_add(estimated_aggregate_row_mcp_bytes_v1(agg))
            }),
        };
        acc.saturating_add(key_overhead).saturating_add(payload)
    })
}

/// A dependent step of a cursor page reached the hidden-work ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DependentHiddenCut {
    /// Root rows the paged step read in that evaluation.
    pub(crate) paged_rows: usize,
    /// First root row whose dependent reads did not complete.
    pub(crate) first_incomplete: usize,
}

/// Re-evaluates a cursor page whose dependent step reached the hidden-work
/// ceiling (ADR-0427 Amendment 3): first ending the root scan at the rows it
/// read without looking past them, then at the first incomplete root row.
/// Each evaluation restores the request's hidden work before it starts.
fn evaluate_page_after_dependent_cut<T>(
    dependent_cut: &std::cell::Cell<Option<DependentHiddenCut>>,
    without_lookahead: &mut bool,
    paged_row_cap: &mut Option<u64>,
    result: Result<T, crate::QueryExecutionError>,
) -> Result<Option<T>, crate::QueryExecutionError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(crate::QueryExecutionError::HiddenWorkCeiling) => {
            let Some(cut) = dependent_cut.take() else {
                return Err(crate::QueryExecutionError::HiddenWorkCeiling);
            };
            let next = if *without_lookahead {
                cut.first_incomplete
            } else {
                cut.paged_rows
            };
            let next =
                u64::try_from(next).map_err(|_| crate::QueryExecutionError::BoundExceeded)?;
            // Once the root scan no longer looks ahead, a cut names a kept row,
            // so it strictly shrinks the page. Anything else breaks the
            // amendment's termination argument and is an integrity failure.
            if *without_lookahead && paged_row_cap.is_none_or(|cap| next >= cap) {
                return Err(crate::QueryExecutionError::InvalidProgram);
            }
            *without_lookahead = true;
            *paged_row_cap = Some(paged_row_cap.map_or(next, |cap| cap.min(next)));
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn run_adaptive_paged_execution(
    can_adaptive_shrink: bool,
    dependent_steps: usize,
    dependent_cut: &std::cell::Cell<Option<DependentHiddenCut>>,
    mut execute_with_cap: impl FnMut(
        Option<u64>,
        bool,
    ) -> Result<
        (crate::QueryOwnedSnapshot, usize, usize),
        crate::QueryExecutionError,
    >,
) -> Result<crate::QueryOwnedSnapshot, crate::QueryExecutionError> {
    // Under Amendment 3's counting order every evaluation reads a prefix of the
    // previous one's work, so each later cut is at a strictly later dependent
    // step, except the first evaluation without lookahead, which keeps the same
    // rows and may cut at the same step again. That is at most D + 1 cuts and
    // one evaluation that succeeds: D + 2 evaluations, with no slack.
    let max_cut_evaluations = dependent_steps.saturating_add(2);
    let mut without_lookahead = false;
    let mut paged_row_cap: Option<u64> = None;
    if !can_adaptive_shrink {
        return evaluate_with_dependent_cuts(
            dependent_cut,
            without_lookahead,
            paged_row_cap,
            max_cut_evaluations,
            &mut execute_with_cap,
        );
    }
    const MAX_ADAPTIVE_PAGE_SHRINK_ATTEMPTS: usize = 12;
    let mut attempt = 0;
    let mut evaluations = 0;
    while attempt < MAX_ADAPTIVE_PAGE_SHRINK_ATTEMPTS {
        evaluations += 1;
        if evaluations > MAX_ADAPTIVE_PAGE_SHRINK_ATTEMPTS + max_cut_evaluations {
            return Err(crate::QueryExecutionError::InvalidProgram);
        }
        dependent_cut.set(None);
        let result = execute_with_cap(paged_row_cap, without_lookahead);
        let Some((snapshot, paged_rows, independent_bytes)) = evaluate_page_after_dependent_cut(
            dependent_cut,
            &mut without_lookahead,
            &mut paged_row_cap,
            result,
        )?
        else {
            continue;
        };
        let actual_total = estimated_result_fields_mcp_bytes_v1(snapshot.fields.as_ref())
            .saturating_add(MCP_ENVELOPE_FRAMING_RESERVE_BYTES);
        if actual_total <= MCP_OUTBOUND_FRAME_MAX_BYTES || paged_rows <= 1 {
            return Ok(snapshot);
        }
        let allowed_post = MCP_OUTBOUND_FRAME_MAX_BYTES
            .saturating_sub(MCP_ENVELOPE_FRAMING_RESERVE_BYTES)
            .saturating_sub(independent_bytes);
        let actual_post = actual_total
            .saturating_sub(MCP_ENVELOPE_FRAMING_RESERVE_BYTES)
            .saturating_sub(independent_bytes)
            .max(1);
        let estimated = ((paged_rows as u128).saturating_mul(allowed_post as u128)
            / (actual_post as u128)) as usize;
        let mut next_cap = estimated.min(paged_rows.saturating_sub(1)).max(1);
        if attempt >= 1 {
            next_cap = next_cap.min((paged_rows / 2).max(1));
        }
        paged_row_cap = Some(next_cap as u64);
        attempt += 1;
    }
    // The last one-row evaluation is cut like any other (ADR-0427 Amendment 3).
    let cap = paged_row_cap.map_or(1, |cap| cap.min(1));
    evaluate_with_dependent_cuts(
        dependent_cut,
        without_lookahead,
        Some(cap),
        max_cut_evaluations,
        &mut execute_with_cap,
    )
}

/// Evaluates a page until no dependent step reaches the hidden-work ceiling,
/// re-evaluating it as each cut requires.
fn evaluate_with_dependent_cuts(
    dependent_cut: &std::cell::Cell<Option<DependentHiddenCut>>,
    mut without_lookahead: bool,
    mut paged_row_cap: Option<u64>,
    max_evaluations: usize,
    execute_with_cap: &mut impl FnMut(
        Option<u64>,
        bool,
    ) -> Result<
        (crate::QueryOwnedSnapshot, usize, usize),
        crate::QueryExecutionError,
    >,
) -> Result<crate::QueryOwnedSnapshot, crate::QueryExecutionError> {
    for _ in 0..max_evaluations {
        dependent_cut.set(None);
        let result = execute_with_cap(paged_row_cap, without_lookahead);
        if let Some((snapshot, _, _)) = evaluate_page_after_dependent_cut(
            dependent_cut,
            &mut without_lookahead,
            &mut paged_row_cap,
            result,
        )? {
            return Ok(snapshot);
        }
    }
    Err(crate::QueryExecutionError::InvalidProgram)
}

#[doc(hidden)]
pub fn estimated_canonical_value_result_bytes_v1(value: &CanonicalValue) -> usize {
    estimated_mcp_value_result_bytes_v1(value)
}

#[doc(hidden)]
pub fn estimated_query_row_result_bytes_v1(step: &QueryAccessStep, row: &QueryRow) -> usize {
    let copies = step.result_names().len().max(1);
    let base = step.entity().len().saturating_mul(2).saturating_add(64);
    let per_copy = step
        .selected_fields()
        .iter()
        .fold(base, |acc, field_name| {
            let value_bytes = row
                .field(field_name)
                .map_or(16, estimated_mcp_value_result_bytes_v1);
            acc.saturating_add(32)
                .saturating_add(field_name.len().saturating_mul(2))
                .saturating_add(value_bytes)
        })
        .saturating_add(estimated_row_nested_mcp_bytes_v1(row));
    per_copy.saturating_mul(copies)
}

#[doc(hidden)]
pub fn estimated_covered_row_result_bytes_v1(
    step: &QueryAccessStep,
    values: &[CanonicalValue],
) -> usize {
    let copies = step.result_names().len().max(1);
    let base = step.entity().len().saturating_mul(2).saturating_add(64);
    let per_copy = values.iter().enumerate().fold(base, |acc, (idx, value)| {
        let name_len = step.selected_fields().get(idx).map_or(32, String::len);
        acc.saturating_add(32)
            .saturating_add(name_len.saturating_mul(2))
            .saturating_add(estimated_mcp_value_result_bytes_v1(value))
    });
    per_copy.saturating_mul(copies)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// A snapshot of `rows` rows each carrying a payload of `bytes` bytes.
    fn snapshot_with_bytes(rows: usize, bytes: usize) -> crate::QueryOwnedSnapshot {
        let field = CanonicalValue::String(
            riffdb_types::CanonicalString::new("x".repeat(bytes)).expect("string"),
        );
        let row = crate::QueryRow::from_shared(
            Arc::from("Doc"),
            std::collections::BTreeMap::from([(Arc::<str>::from("payload"), field)]),
        )
        .expect("row");
        let rows = vec![row; rows];
        crate::QueryOwnedSnapshot {
            application_head: 1,
            index_epochs: std::collections::BTreeMap::new(),
            outcome: "Found".to_owned(),
            fields: Arc::new(std::collections::BTreeMap::from([(
                "docs".to_owned(),
                crate::QueryResultValue::Many(rows),
            )])),
            covered_result: None,
            continuation_binding: None,
            continuation: None,
            bounded_progress: false,
            cache_pinned: false,
        }
    }

    // req: RAP-006, RAP-007
    #[test]
    fn the_last_one_row_adaptive_evaluation_is_cut_like_any_other() {
        // Every evaluation with more than one row is too large to send, so the
        // runner shrinks to its final one-row evaluation. That one reaches the
        // hidden-work ceiling in a dependent step before its first root row;
        // the runner must evaluate it again without lookahead and cut at zero
        // rows rather than refuse.
        let cut = std::cell::Cell::new(None);
        let mut calls = Vec::new();
        let answer = run_adaptive_paged_execution(true, 1, &cut, |cap, without_lookahead| {
            calls.push((cap, without_lookahead));
            match (cap, without_lookahead) {
                (Some(0), true) => Ok((snapshot_with_bytes(0, 16), 0, 0)),
                (Some(1), false) if calls.len() > 12 => {
                    cut.set(Some(DependentHiddenCut {
                        paged_rows: 1,
                        first_incomplete: 0,
                    }));
                    Err(crate::QueryExecutionError::HiddenWorkCeiling)
                }
                (Some(1), true) => {
                    cut.set(Some(DependentHiddenCut {
                        paged_rows: 1,
                        first_incomplete: 0,
                    }));
                    Err(crate::QueryExecutionError::HiddenWorkCeiling)
                }
                // Five 1 MiB rows exceed the 4 MiB frame at every cap above one.
                _ => Ok((snapshot_with_bytes(5, 1_000_000), 5, 0)),
            }
        });
        assert!(
            answer.is_ok(),
            "the final evaluation must be cut, got {answer:?} after {calls:?}"
        );
        assert_eq!(calls.last(), Some(&(Some(0), true)));
    }

    // req: RAP-006, RAP-007
    #[test]
    fn a_cut_that_does_not_shrink_the_page_is_an_integrity_failure() {
        let cut = std::cell::Cell::new(None);
        let answer = run_adaptive_paged_execution(false, 1, &cut, |cap, _| {
            // Names a root row at or past the page's cap.
            cut.set(Some(DependentHiddenCut {
                paged_rows: 3,
                first_incomplete: usize::try_from(cap.unwrap_or(3)).expect("cap"),
            }));
            Err(crate::QueryExecutionError::HiddenWorkCeiling)
        });
        assert!(matches!(
            answer,
            Err(crate::QueryExecutionError::InvalidProgram)
        ));
    }

    // req: RAP-006, RAP-007
    #[test]
    fn the_worst_case_cut_sequence_succeeds_within_the_bound() {
        // Two dependent steps: step 1 cuts with lookahead, cuts again at the
        // same rows without it, then step 2 cuts, and the fourth evaluation
        // succeeds. That is D + 2 = 4 evaluations, which must not be refused.
        let cut = std::cell::Cell::new(None);
        let mut evaluations = 0;
        let answer = run_adaptive_paged_execution(false, 2, &cut, |cap, without_lookahead| {
            evaluations += 1;
            let report = |paged_rows, first_incomplete| {
                cut.set(Some(DependentHiddenCut {
                    paged_rows,
                    first_incomplete,
                }));
                Err(crate::QueryExecutionError::HiddenWorkCeiling)
            };
            match (evaluations, cap, without_lookahead) {
                (1, None, false) => report(10, 6),
                (2, Some(10), true) => report(10, 6),
                (3, Some(6), true) => report(6, 3),
                (4, Some(3), true) => Ok((snapshot_with_bytes(3, 16), 3, 0)),
                other => panic!("unexpected evaluation {other:?}"),
            }
        });
        assert!(
            answer.is_ok(),
            "the worst case is within the bound, got {answer:?}"
        );
        assert_eq!(evaluations, 4);
    }

    // req: RAP-006, RAP-007
    #[test]
    fn cut_evaluations_are_bounded_by_the_dependent_step_count() {
        let cut = std::cell::Cell::new(None);
        let mut evaluations = 0;
        let answer = run_adaptive_paged_execution(false, 1, &cut, |cap, _| {
            evaluations += 1;
            // Each cut shrinks by one row, more often than one dependent step can.
            let rows = cap.unwrap_or(100);
            cut.set(Some(DependentHiddenCut {
                paged_rows: usize::try_from(rows).expect("rows"),
                first_incomplete: usize::try_from(rows.saturating_sub(1)).expect("rows"),
            }));
            Err(crate::QueryExecutionError::HiddenWorkCeiling)
        });
        assert!(matches!(
            answer,
            Err(crate::QueryExecutionError::InvalidProgram)
        ));
        assert_eq!(evaluations, 3);
    }

    // req: GEN-005, DRV-007
    #[test]
    fn mcp_safe_page_budget_accounts_for_dual_json_base64_and_control_char_expansion() {
        let wide_str = CanonicalValue::String(
            riffdb_types::CanonicalString::new("M".repeat(380_000)).unwrap(),
        );
        let wide_bytes =
            CanonicalValue::Bytes(riffdb_types::CanonicalBytes::new(vec![0x4d; 520_000]).unwrap());
        let escaped_sibling = CanonicalValue::String(
            riffdb_types::CanonicalString::new("\x01".repeat(300_000)).unwrap(),
        );
        let ascii_row = CanonicalValue::String(
            riffdb_types::CanonicalString::new("A".repeat(100_000)).unwrap(),
        );

        let str_cost = estimated_canonical_value_result_bytes_v1(&wide_str);
        let bytes_cost = estimated_canonical_value_result_bytes_v1(&wide_bytes);
        // 1 wide text+blob row (~2.15 MB dual-JSON) fits; 2 rows (~4.30 MB) split across pages
        // on all ingresses so both Hosted MCP and Stdio MCP (`riffdb-mcp`) stay <= 4 MiB.
        assert!(str_cost + bytes_cost < MCP_OUTBOUND_FRAME_MAX_BYTES);
        assert!((str_cost + bytes_cost) * 2 > MCP_OUTBOUND_FRAME_MAX_BYTES);

        // 300,000 `\x01` control bytes expand 13x across structuredContent + content[0].text
        // (~3.90 MB), leaving room for 1 x 100,000-byte row (~200 KB) but splitting before 2 rows.
        let sibling_cost = estimated_canonical_value_result_bytes_v1(&escaped_sibling);
        let row_cost = estimated_canonical_value_result_bytes_v1(&ascii_row);
        let remaining = MCP_OUTBOUND_FRAME_MAX_BYTES
            .saturating_sub(sibling_cost + MCP_ENVELOPE_FRAMING_RESERVE_BYTES);
        assert!(sibling_cost >= 3_900_000);
        assert!(row_cost < remaining);
        assert!(row_cost * 2 > remaining);
    }

    // req: QRY-004, GEN-005, DRV-007
    #[test]
    fn estimated_result_fields_charges_nested_aggregates_on_projected_rows() {
        let mut parent = QueryRow::checked(
            "TraceBucket".to_owned(),
            BTreeMap::from([(
                "bucket_id".to_owned(),
                CanonicalValue::String(
                    riffdb_types::CanonicalString::new("bucket-01".to_owned()).unwrap(),
                ),
            )]),
        )
        .unwrap();
        let agg_row = QueryAggregateRow::from_fields(
            Arc::from("note_groups"),
            BTreeMap::from([
                (
                    Arc::from("group_label"),
                    QueryAggregateCell::Canonical(CanonicalValue::String(
                        riffdb_types::CanonicalString::new("\x01".repeat(300_000)).unwrap(),
                    )),
                ),
                (
                    Arc::from("note_count"),
                    QueryAggregateCell::Canonical(CanonicalValue::U64(2)),
                ),
            ]),
        );
        parent
            .attach_nested_aggregate(Arc::from("note_groups"), vec![agg_row])
            .unwrap();

        let result_fields =
            BTreeMap::from([("buckets".to_owned(), QueryResultValue::Many(vec![parent]))]);
        let sibling_cost = estimated_result_fields_mcp_bytes_v1(&result_fields);
        let ascii_row_cost = estimated_canonical_value_result_bytes_v1(&CanonicalValue::String(
            riffdb_types::CanonicalString::new("A".repeat(100_000)).unwrap(),
        ));
        let remaining = MCP_OUTBOUND_FRAME_MAX_BYTES
            .saturating_sub(sibling_cost + MCP_ENVELOPE_FRAMING_RESERVE_BYTES);
        assert!(sibling_cost >= 3_900_000);
        assert!(ascii_row_cost < remaining);
        assert!(ascii_row_cost * 2 > remaining);
    }
}
