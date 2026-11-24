//! Bounded promotion-retirement codec; decoding grants no source authority.
use super::super::{timestamp_from_proto, timestamp_to_proto};
use super::*;
use crate::{
    PromotionReceiptEvidenceV1 as Evidence, StoredPromotionRetirementAdministrationV1 as Retirement,
};
use riffdb_types::{ReplicationPromotionOperationId, RequestId};
use wire::stored_promotion_retirement_administration_v1::ReceiptEvidence;

const RECORD: &str = "riffdb.storage.v1.StoredPromotionRetirementAdministrationV1";

/// Encodes one complete retirement under its distinct administration role.
pub fn encode_promotion_retirement_administration_v1(
    value: &Retirement,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    let lineage = value.lineage();
    encode_message(
        RECORD,
        &wire::StoredPromotionRetirementAdministrationV1 {
            administration_sequence: value.administration_sequence().get(),
            database_id: lineage.database_id().as_bytes().to_vec(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            catalog_digest: lineage.catalog_digest().to_vec(),
            observed: Some(encode_position(value.observed())),
            control_administration_sequence: value.control_sequence().get(),
            control_record_sha256: value.control_record_sha256().to_vec(),
            operation_id: value.operation_id().as_bytes().to_vec(),
            request_id: value.request_id().as_bytes().to_vec(),
            timestamp: Some(timestamp_to_proto(value.timestamp())),
            receipt_evidence: match value.receipt_evidence() {
                Evidence::Joined => ReceiptEvidence::Joined,
                Evidence::AbsentAccepted => ReceiptEvidence::AbsentAccepted,
            } as i32,
        },
    )
}

/// Refuses absent identities, an unspecified evidence kind and every shape the
/// checked constructor refuses.
pub fn decode_promotion_retirement_administration_v1(
    encoded: &[u8],
) -> Result<EncodedPageItem<Retirement>, DurableCodecError> {
    decode_message::<wire::StoredPromotionRetirementAdministrationV1, _, _>(
        RECORD,
        encoded,
        |value| {
            let evidence = match ReceiptEvidence::try_from(value.receipt_evidence) {
                Ok(ReceiptEvidence::Joined) => Evidence::Joined,
                Ok(ReceiptEvidence::AbsentAccepted) => Evidence::AbsentAccepted,
                Ok(ReceiptEvidence::Unspecified) | Err(_) => {
                    return Err(DurableCodecError::corrupt());
                }
            };
            Retirement::from_canonical_parts(
                AdministrationSequence::new(value.administration_sequence)
                    .ok_or_else(DurableCodecError::corrupt)?,
                ChangelogLineageV3::new_with_catalog(
                    DatabaseId::from_bytes(fixed(value.database_id)?)
                        .map_err(|_| DurableCodecError::corrupt())?,
                    value.history_incarnation,
                    LeadershipEpochV1::new(value.leadership_epoch)
                        .ok_or_else(DurableCodecError::corrupt)?,
                    fixed(value.catalog_digest)?,
                )
                .map_err(|_| DurableCodecError::corrupt())?,
                decode_position(require(value.observed)?)?,
                AdministrationSequence::new(value.control_administration_sequence)
                    .ok_or_else(DurableCodecError::corrupt)?,
                fixed(value.control_record_sha256)?,
                ReplicationPromotionOperationId::from_bytes(fixed(value.operation_id)?)
                    .map_err(|_| DurableCodecError::corrupt())?,
                RequestId::from_bytes(fixed(value.request_id)?)
                    .map_err(|_| DurableCodecError::corrupt())?,
                timestamp_from_proto(require(value.timestamp)?)?,
                evidence,
            )
            .map_err(|_| DurableCodecError::corrupt())
        },
    )
}
