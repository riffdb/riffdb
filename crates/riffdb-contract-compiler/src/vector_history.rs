//! Source-spanned refusal of a candidate past its lineage's vector
//! production bounds (ADR-0039 Amendment 3 item 5).
//!
//! The offline compiler sees only the predecessor and the candidate. Deploy
//! passes every activated bundle of the lineage, and is the authoritative
//! check.

use riffdb_contract_ir::{
    SchemaIr, VectorLineageBound, VectorLineageBoundExceeded, check_vector_lineage_bounds,
};

use crate::diagnostic::{CompilerBoundResource, CompilerDiagnostic, CompilerDiagnostics};
use crate::hir::TypedContractHir;

/// Refuses `candidate` at the declaration of the first vector field that
/// takes its lineage past a bound, counted over `history`.
pub(crate) fn check_vector_model_history<'a>(
    hir: &TypedContractHir,
    history: impl IntoIterator<Item = &'a SchemaIr>,
    candidate: &SchemaIr,
) -> Result<(), CompilerDiagnostics> {
    let Err(VectorLineageBoundExceeded {
        entity,
        field,
        bound,
        actual,
        maximum,
    }) = check_vector_lineage_bounds(history, candidate)
    else {
        return Ok(());
    };
    let span = hir
        .entities
        .iter()
        .filter(|declared| declared.id == entity)
        .flat_map(|declared| declared.vector_fields.iter())
        .find(|declared| declared.field_id == field)
        .map_or(hir.span, |declared| declared.span);
    let resource = match bound {
        VectorLineageBound::ModelRevisions => CompilerBoundResource::VectorModelRevisions,
        VectorLineageBound::ProductionFields => CompilerBoundResource::VectorProductionFields,
    };
    Err(CompilerDiagnostics::single(
        CompilerDiagnostic::bound_exceeded(resource, actual, maximum, span),
    ))
}
