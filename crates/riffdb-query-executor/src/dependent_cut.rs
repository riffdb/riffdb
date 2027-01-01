//! ADR-0427 Amendment 3: dependent reads of a cursor page in root-row order.
//!
//! The `QueryReadView` hooks used here have these contracts:
//! - `hidden_work_mark` / `restore_hidden_work`: the hidden work charged so far
//!   in this request, restored before a page is evaluated again. Views without
//!   protected execution charge none.
//! - `observe_index_epoch`: the epoch an index step would observe for its bound
//!   partition, without reading entries, so an expansion over no driver rows
//!   still records the epoch fence every page of one cursor carries.
//! - `dependent_point_batch_until_hidden_ceiling`: a dependent point batch that
//!   stops at the read reaching the hidden-work ceiling, returning the leading
//!   observations read in full and whether the ceiling was reached.
//! - `scan_page_without_lookahead`: a cursor page's root scan that ends at its
//!   `limit`-th row. A page stopped at the limit answers `bounded_progress` with
//!   a cursor after its last row, or after the hidden candidates before its
//!   first row when it keeps none.
use crate::{
    BoundPredicate, CanonicalValue, QueryExecutionError, QueryReadView, QueryRow, QueryScanPage,
    QueryStepRows, map_view_error, page_budget,
};
use riffdb_policy::PolicyScopedView;
use riffdb_query_ir::QueryAccessStep;

/// Orders a dependent key batch by the first root row needing each key
/// (ADR-0427 Amendment 3), returning `(key index, root row index)` pairs.
pub(crate) fn dependent_keys_in_root_order(
    values: &[CanonicalValue],
    source_rows: &QueryStepRows,
    source_field: &str,
) -> Result<Vec<(usize, usize)>, QueryExecutionError> {
    let source_field_pos = source_rows
        .first()
        .and_then(|row| row.field_pos(source_field));
    let mut first_root = vec![usize::MAX; values.len()];
    for (root, row) in source_rows.iter().enumerate() {
        let value = row
            .field_at(source_field_pos, source_field)
            .ok_or(QueryExecutionError::InvalidProgram)?;
        if let Some(key) = values.iter().position(|candidate| candidate == value)
            && first_root[key] == usize::MAX
        {
            first_root[key] = root;
        }
    }
    if first_root.contains(&usize::MAX) {
        return Err(QueryExecutionError::InvalidProgram);
    }
    let mut order = first_root.into_iter().enumerate().collect::<Vec<_>>();
    order.sort_by_key(|&(key, root)| (root, key));
    Ok(order)
}

/// Reads one dependent point batch in root-row order, so a read that reaches
/// the hidden-work ceiling names the first root row whose reads are incomplete.
/// Observations are returned in key order, as the batch was bound.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_dependent_points_in_root_order<V: QueryReadView>(
    view: &mut V,
    step: &QueryAccessStep,
    predicates: &[Vec<BoundPredicate>],
    key_values: &[CanonicalValue],
    source_rows: &QueryStepRows,
    source_field: &str,
    policy: &PolicyScopedView,
    paged_rows: usize,
    cut: &std::cell::Cell<Option<page_budget::DependentHiddenCut>>,
) -> Result<Vec<Option<QueryRow>>, QueryExecutionError> {
    let order = dependent_keys_in_root_order(key_values, source_rows, source_field)?;
    let ordered = order
        .iter()
        .map(|&(key, _)| predicates[key].clone())
        .collect::<Vec<_>>();
    let (read, reached) = view
        .dependent_point_batch_until_hidden_ceiling(step, &ordered, policy)
        .map_err(|error| map_view_error(view, &error))?;
    if reached {
        let first_incomplete = order
            .get(read.len()..)
            .and_then(|rest| rest.iter().map(|&(_, root)| root).min())
            .ok_or(QueryExecutionError::InvalidProgram)?;
        cut.set(Some(page_budget::DependentHiddenCut {
            paged_rows,
            first_incomplete,
        }));
        return Err(QueryExecutionError::HiddenWorkCeiling);
    }
    if read.len() != predicates.len() {
        return Err(QueryExecutionError::InvalidProgram);
    }
    let mut observations = (0..predicates.len()).map(|_| None).collect::<Vec<_>>();
    for (&(key, _), observation) in order.iter().zip(read) {
        observations[key] = observation;
    }
    Ok(observations)
}

type CutCell = std::cell::Cell<Option<page_budget::DependentHiddenCut>>;

/// An expansion whose driver is the protected cursor page's root. A driver
/// whose expansion reaches the hidden-work ceiling is the first incomplete
/// root row.
pub(crate) struct PagedDriver<'a> {
    cut: Option<(usize, &'a CutCell)>,
}

impl<'a> PagedDriver<'a> {
    pub(crate) fn new(
        paged: Option<(&str, usize, &'a CutCell)>,
        policy: &PolicyScopedView,
        driver_binding: &str,
    ) -> Self {
        Self {
            cut: paged
                .filter(|(binding, _, _)| {
                    policy.has_protected_entity() && *binding == driver_binding
                })
                .map(|(_, paged_rows, cut)| (paged_rows, cut)),
        }
    }

    fn reach_ceiling(&self, driver_index: usize) -> QueryExecutionError {
        if let Some((paged_rows, cut)) = self.cut {
            cut.set(Some(page_budget::DependentHiddenCut {
                paged_rows,
                first_incomplete: driver_index,
            }));
        }
        QueryExecutionError::HiddenWorkCeiling
    }

    /// Scans one driver's expansion; a ceiling, as an error or as bounded
    /// progress, names that driver.
    pub(crate) fn scan<V: QueryReadView>(
        &self,
        view: &mut V,
        step: &QueryAccessStep,
        predicates: &[BoundPredicate],
        limit: u64,
        policy: &PolicyScopedView,
        driver_index: usize,
    ) -> Result<QueryScanPage, QueryExecutionError> {
        let page = match view.scan(step, predicates, limit, None, false, policy) {
            Ok(page) => page,
            Err(error) => {
                return Err(match map_view_error(view, &error) {
                    QueryExecutionError::HiddenWorkCeiling => self.reach_ceiling(driver_index),
                    other => other,
                });
            }
        };
        if page.bounded_progress {
            return Err(self.reach_ceiling(driver_index));
        }
        Ok(page)
    }
}

/// The child index epoch an expansion over no driver rows records, so every
/// page of one cursor carries the same epoch fence.
pub(crate) fn empty_driver_epoch<V: QueryReadView>(
    view: &mut V,
    step: &QueryAccessStep,
    predicates: &[BoundPredicate],
    no_drivers: bool,
) -> Result<Option<u64>, QueryExecutionError> {
    if !no_drivers {
        return Ok(None);
    }
    view.observe_index_epoch(step, predicates)
        .map_err(|error| map_view_error(view, &error))
}

/// The paged root binding a dependent step may cut: only an ordinary index
/// root can end its scan without looking ahead, and other paged roots keep the
/// refusal at the ceiling.
pub(crate) fn cut_binding(
    program: &riffdb_query_ir::QueryAccessProgramV1,
    paged_step_idx: Option<usize>,
) -> Option<String> {
    paged_step_idx
        .map(|index| &program.steps()[index])
        .filter(|step| {
            matches!(
                step.access(),
                riffdb_query_ir::QueryAccessKind::Index { .. }
                    | riffdb_query_ir::QueryAccessKind::PrimaryKeyRange { .. }
            )
        })
        .map(|step| step.binding().to_owned())
}

/// The steps evaluated after the paged root, each of which may cut it once.
pub(crate) fn dependent_steps(step_order: &[usize], paged_step_idx: Option<usize>) -> usize {
    paged_step_idx
        .and_then(|paged| step_order.iter().position(|&step| step == paged))
        .map_or(0, |position| step_order.len() - position - 1)
}
