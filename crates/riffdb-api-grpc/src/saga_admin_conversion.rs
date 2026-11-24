//! Wire conversion for operator saga administration (`ADR-0381` decision 9).
//!
//! `AbandonSaga` is an administration RPC only: no MCP tool and no
//! application SDK call reaches it.

use riffdb_proto::v1;
use riffdb_service::{AbandonSagaRequest, GetSagaResult};
use riffdb_types::{RequestId, SagaId};
use tonic::Status;

use crate::conversion::{invalid_request, request_id_from_bytes};

/// Parses one `AbandonSaga` request. The reason bound is checked by the
/// service, which owns the typed validation error.
pub fn abandon_saga_request_from_proto(
    request: v1::AbandonSagaRequest,
) -> Result<(RequestId, AbandonSagaRequest), Status> {
    riffdb_proto::validate_public_message(&request).map_err(|_| invalid_request())?;
    let request_id = request_id_from_bytes(&request.request_id)?;
    let saga_id: [u8; 16] = request
        .saga_id
        .as_slice()
        .try_into()
        .map_err(|_| invalid_request())?;
    let saga_id = SagaId::from_bytes(saga_id).map_err(|_| invalid_request())?;
    Ok((request_id, AbandonSagaRequest::new(saga_id, request.reason)))
}

/// Converts the abandoned saga, or its absence, into the wire response. A
/// found saga without an abandon record cannot be returned by the service.
pub fn abandon_saga_result_to_proto(
    result: GetSagaResult,
) -> Result<v1::AbandonSagaResponse, Status> {
    use v1::abandon_saga_response::Result as Wire;
    let result = match result {
        GetSagaResult::NotFound => Wire::NotFound(v1::Unit {}),
        GetSagaResult::Found(view) => {
            let record = view
                .abandon()
                .ok_or_else(|| Status::internal("internal error"))?;
            let abandoned_at = record.abandoned_at();
            Wire::Abandoned(v1::AbandonedSaga {
                saga_id: view.saga_id().into_bytes().to_vec(),
                revision: view.revision().get(),
                operator_principal_id: record.operator_principal_id().as_str().to_owned(),
                operator_capability_id: record.operator_capability_id().into_bytes().to_vec(),
                reason: record.reason().to_owned(),
                abandoned_at: Some(v1::Timestamp {
                    seconds: abandoned_at.seconds(),
                    nanos: abandoned_at.nanoseconds(),
                }),
                uncompensated_steps: record
                    .uncompensated_steps()
                    .iter()
                    .map(|step| u32::from(*step))
                    .collect(),
            })
        }
    };
    Ok(v1::AbandonSagaResponse {
        result: Some(result),
    })
}
