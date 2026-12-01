//! Wire mapping of the contract cutover reports and the held notice on
//! `StreamChangelog` (`ADR-0380` decisions 2, 8, 10 and 18).

use riffdb_proto::v1;
use riffdb_service::{
    CutoverAttemptV1, CutoverPrepareRefusalClassV1, CutoverPrepareRefusalV1,
    CutoverStreamReportsV1, REPLICATION_PROTOCOL_REVISION, ReplicationFailure,
    ReplicationStreamErrorV3,
};
use riffdb_types::ContractMigrationOperationId;
use std::num::NonZeroU64;

fn invalid() -> ReplicationFailure {
    ReplicationFailure::Source(ReplicationStreamErrorV3::InvalidPosition)
}

fn operation(bytes: &[u8]) -> Result<ContractMigrationOperationId, ReplicationFailure> {
    ContractMigrationOperationId::from_bytes(bytes.try_into().map_err(|_| invalid())?)
        .map_err(|_| invalid())
}

pub(crate) fn decode_attempt(
    attempt: &v1::CutoverAttempt,
) -> Result<CutoverAttemptV1, ReplicationFailure> {
    Ok(CutoverAttemptV1 {
        operation_id: operation(&attempt.operation_id)?,
        attempt: NonZeroU64::new(attempt.attempt).ok_or_else(invalid)?,
        cutover_sequence: NonZeroU64::new(attempt.cutover_sequence).ok_or_else(invalid)?,
        cutover_history_hash: attempt
            .cutover_history_hash
            .as_slice()
            .try_into()
            .map_err(|_| invalid())?,
    })
}

pub(crate) fn encode_attempt(attempt: CutoverAttemptV1) -> v1::CutoverAttempt {
    v1::CutoverAttempt {
        operation_id: attempt.operation_id.as_bytes().to_vec(),
        attempt: attempt.attempt.get(),
        cutover_sequence: attempt.cutover_sequence.get(),
        cutover_history_hash: attempt.cutover_history_hash.to_vec(),
    }
}

/// The reports one open carries. A peer below protocol revision 2 carries
/// none the source reads (`ADR-0380` decision 19 owns refusing it).
pub(crate) fn decode_reports(
    message: &v1::StreamChangelogRequest,
) -> Result<CutoverStreamReportsV1, ReplicationFailure> {
    if message.replication_protocol != REPLICATION_PROTOCOL_REVISION {
        return Ok(CutoverStreamReportsV1::NONE);
    }
    let stage_ready = if message.stage_ready_operation_id.is_empty() {
        None
    } else {
        Some(operation(&message.stage_ready_operation_id)?)
    };
    let prepared = message
        .prepared_cutover
        .as_ref()
        .map(decode_attempt)
        .transpose()?;
    let refused = message
        .prepare_refused
        .as_ref()
        .map(|refused| {
            let class = match v1::CutoverPrepareRefusalClass::try_from(refused.refusal_class) {
                Ok(v1::CutoverPrepareRefusalClass::TrialFailed) => {
                    CutoverPrepareRefusalClassV1::TrialFailed
                }
                Ok(v1::CutoverPrepareRefusalClass::VoteAboveStreamEpoch) => {
                    CutoverPrepareRefusalClassV1::VoteAboveStreamEpoch
                }
                Ok(v1::CutoverPrepareRefusalClass::NotAtPredecessor) => {
                    CutoverPrepareRefusalClassV1::NotAtPredecessor
                }
                Ok(v1::CutoverPrepareRefusalClass::Unspecified) | Err(_) => {
                    return Err(invalid());
                }
            };
            Ok(CutoverPrepareRefusalV1 {
                operation_id: operation(&refused.operation_id)?,
                attempt: NonZeroU64::new(refused.attempt).ok_or_else(invalid)?,
                class,
            })
        })
        .transpose()?;
    Ok(CutoverStreamReportsV1 {
        stage_ready,
        prepared,
        refused,
    })
}

/// Writes `reports` into a follower's open.
#[cfg(feature = "client")]
pub(crate) fn encode_reports(
    reports: &CutoverStreamReportsV1,
    message: &mut v1::StreamChangelogRequest,
) {
    message.replication_protocol = REPLICATION_PROTOCOL_REVISION;
    message.stage_ready_operation_id = reports
        .stage_ready
        .map(|operation| operation.as_bytes().to_vec())
        .unwrap_or_default();
    message.prepared_cutover = reports.prepared.map(encode_attempt);
    message.prepare_refused = reports.refused.map(|refused| v1::CutoverPrepareRefusal {
        operation_id: refused.operation_id.as_bytes().to_vec(),
        attempt: refused.attempt.get(),
        refusal_class: match refused.class {
            CutoverPrepareRefusalClassV1::TrialFailed => {
                v1::CutoverPrepareRefusalClass::TrialFailed
            }
            CutoverPrepareRefusalClassV1::VoteAboveStreamEpoch => {
                v1::CutoverPrepareRefusalClass::VoteAboveStreamEpoch
            }
            CutoverPrepareRefusalClassV1::NotAtPredecessor => {
                v1::CutoverPrepareRefusalClass::NotAtPredecessor
            }
        } as i32,
    });
}
