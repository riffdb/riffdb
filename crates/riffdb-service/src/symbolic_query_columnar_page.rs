//! One projected-table page over a columnar snapshot: a fresh observation on
//! a first page, or the org slice a cursor pinned on a continuation.

use super::*;

/// The snapshot one projected-table page reads: a fresh observation on a first
/// page, or the org slice its cursor pinned on a continuation.
pub(super) struct ColumnarPageSnapshot<'a> {
    pub(crate) definition: riffdb_columnar::RegisteredDefinition,
    pub(crate) snapshot: Arc<riffdb_columnar::ColumnarSnapshot>,
    pub(crate) application_head: u64,
    pub(crate) pin: Option<&'a crate::cursor::RetainedColumnarPinV1>,
}

/// Reads one projected-table page's candidates from a columnar snapshot.
///
/// A query the provider answers exactly (every predicate pushed exactly, its
/// whole order pushed, no aggregate) and whose limit is a runtime page size
/// asks the provider for one page plus a probe row after the cursor's
/// position, so a page returns and retains only its own rows at any depth,
/// though the provider still scans the org partition within its scan budget
/// to find them. Any other query reads
/// every candidate up to the scan ceiling, and the executor orders, filters
/// and pages them. A continuation reads the same pinned snapshot and must
/// reach the same row-policy admission its first page reached.
#[allow(clippy::too_many_arguments)]
pub(super) fn columnar_projection_page(
    service: &RiffDbServiceInner,
    bundle: &riffdb_contract_ir::ContractBundle,
    program: &QueryAccessProgramV1,
    step: &riffdb_query_ir::QueryAccessStep,
    parameters: &QueryParameters,
    projection_name: &str,
    entity_id: riffdb_types::EntityTypeId,
    source: ColumnarPageSnapshot<'_>,
    row_policy: Option<&AuthorizedQueryRowPolicyContextV1>,
) -> ServiceResult<crate::symbolic_query_continuation::FreshProjectedTableRows> {
    const OPERATION: ServiceOperationV1 = ServiceOperationV1::ExecuteQuery;
    let ColumnarPageSnapshot {
        definition,
        snapshot: snapshot_arc,
        application_head,
        pin,
    } = source;
    let cursor_invalid = || {
        application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::CursorInvalid,
        )
    };
    let contract_entity = bundle
        .schema()
        .entity(entity_id)
        .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
    let partition_value = parameters
        .get(program.partition_parameter())
        .cloned()
        .ok_or_else(|| validation_failure(ValidationCode::InvalidValue))?;
    let access = program
        .internal_entity_access(step.entity())
        .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
    let max_candidates =
        usize::try_from(riffdb_query_executor::MAX_QUERY_SCANNED_ROWS).unwrap_or(1_024);
    let (mut engine_request, provider_exact) =
        crate::symbolic_query_continuation::build_columnar_query_request(
            program,
            step,
            parameters,
            contract_entity,
            &definition,
            access,
            &partition_value,
        );
    let keyset =
        provider_exact && crate::symbolic_query_continuation::projected_table_paged(program, step);
    if keyset {
        let page_limit = riffdb_query_executor::validate_row_limit(step, parameters)
            .map_err(|error| execution_failure(service, OPERATION, error))?;
        engine_request.limit = Some(
            usize::try_from(page_limit)
                .unwrap_or(max_candidates)
                .min(max_candidates)
                .saturating_add(1),
        );
    }
    let after = match pin {
        Some(pin) if keyset => Some(pin.after.as_ref().ok_or_else(cursor_invalid)?),
        Some(pin) if pin.after.is_some() => return Err(cursor_invalid()),
        _ => None,
    };
    let org = riffdb_columnar::OrgKey::from_value(&engine_request.org_scope).map_err(|_| {
        application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::InputInvalid,
        )
    })?;
    let mut admitted = None;
    let admission = match row_policy {
        Some(policy) => {
            let merged_keys = snapshot_arc
                .merged_org_keys_bounded(&org, riffdb_policy::MAX_PROJECTED_POLICY_OBSERVATIONS_V1)
                .ok_or_else(|| {
                    application_validation_failure(
                        ValidationCode::InvalidValue,
                        ApplicationErrorCode::QueryUnavailable,
                    )
                })?;
            let candidates = merged_keys
                .into_iter()
                .map(|key| {
                    riffdb_types::EntityKey::from_bytes(key.as_bytes().to_vec()).map_err(|_| {
                        service.internal_failure(OPERATION, InternalDefect::LowerIntegrity)
                    })
                })
                .collect::<ServiceResult<Vec<_>>>()?;
            let executor = service.providers.query_executor.as_ref().ok_or_else(|| {
                service.internal_failure(OPERATION, InternalDefect::LowerIntegrity)
            })?;
            let admission = executor
                .authorize_projected_candidates(definition.entity_type_id(), &candidates, policy)
                .map_err(|error| {
                    crate::projected_query::projected_admission_failure(service, OPERATION, error)
                })?;
            let bitmap = crate::cursor::ProjectedAdmissionBitmapV1::new(
                definition.entity_type_id(),
                candidates.iter().map(|key| admission.admits(key)),
            );
            // A continuation serves only the authority its first page had: a
            // row admitted or refused differently since then ends the cursor.
            if pin.is_some_and(|pin| pin.admitted.as_ref() != Some(&bitmap)) {
                return Err(cursor_invalid());
            }
            admitted = Some(bitmap);
            Some(admission)
        }
        None => {
            if pin.is_some_and(|pin| pin.admitted.is_some()) {
                return Err(cursor_invalid());
            }
            None
        }
    };
    let page = riffdb_columnar::query_snapshot_page(
        &definition,
        snapshot_arc.as_ref(),
        &engine_request,
        admission.as_ref(),
        after,
    )
    .map_err(|error| match error {
        // A pinned position is the service's own: one the order refuses is a
        // service defect, never an unavailable projection.
        riffdb_columnar::QueryError::PagePositionMismatch => {
            service.internal_failure(OPERATION, InternalDefect::LowerIntegrity)
        }
        _ => application_validation_failure(
            ValidationCode::InvalidValue,
            ApplicationErrorCode::QueryUnavailable,
        ),
    })?;
    let riffdb_columnar::QueryRowsPage {
        rows:
            riffdb_columnar::QueryRows {
                fields,
                primary_key_fields,
                rows,
            },
        positions,
    } = page;
    if rows.len() > max_candidates {
        return Err(ServiceFailure::ResponseTooLarge);
    }
    let field_names = fields
        .iter()
        .map(|fid| {
            contract_entity
                .record()
                .field(*fid)
                .map(|f| f.name().to_owned())
                .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))
        })
        .collect::<ServiceResult<Vec<_>>>()?;
    let pk_names = primary_key_fields
        .iter()
        .map(|fid| {
            contract_entity
                .record()
                .field(*fid)
                .map(|f| f.name().to_owned())
                .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))
        })
        .collect::<ServiceResult<Vec<_>>>()?;

    let mut candidate_rows = Vec::with_capacity(rows.len());
    for row in rows {
        let mut row_fields = BTreeMap::new();
        for (name, val) in pk_names.iter().zip(row.primary_key) {
            row_fields.insert(name.clone(), val);
        }
        for (name, val) in field_names.iter().zip(row.cells) {
            row_fields.insert(name.clone(), val);
        }
        let qrow = QueryRow::checked(step.entity().to_owned(), row_fields)
            .ok_or_else(|| service.internal_failure(OPERATION, InternalDefect::ProofMismatch))?;
        candidate_rows.push(qrow);
    }
    Ok(
        crate::symbolic_query_continuation::FreshProjectedTableRows {
            candidate_rows,
            application_head,
            epoch_key: format!("columnar.{projection_name}"),
            epoch: application_head,
            columnar: Some(crate::symbolic_query_continuation::FreshColumnarPage {
                definition,
                snapshot: snapshot_arc,
                org,
                pinned: pin.is_some(),
                positions: keyset.then_some(positions),
                admitted,
            }),
        },
    )
}
