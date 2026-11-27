//! Bounded epoch-step codec (`ADR-0403`); decoding grants no leadership.
use super::*;
use crate::StoredEpochStepAdministrationV1 as Step;

const RECORD: &str = "riffdb.storage.v1.StoredEpochStepAdministrationV1";

/// Encodes one complete epoch step under its distinct administration role.
pub fn encode_epoch_step_administration_v1(
    value: &Step,
) -> Result<CanonicalStoredEnvelopeV1, DurableCodecError> {
    encode_message(
        RECORD,
        &wire::StoredEpochStepAdministrationV1 {
            administration_sequence: value.administration_sequence().get(),
            database_id: value.database_id().as_bytes().to_vec(),
            history_incarnation: value.history_incarnation(),
            from_epoch: value.from_epoch().get(),
            to_epoch: value.to_epoch().get(),
            predecessor: Some(encode_position(value.predecessor())),
            designation_digest: value.designation_digest().to_vec(),
        },
    )
}

/// Refuses absent identities and every shape the checked constructor refuses.
pub fn decode_epoch_step_administration_v1(
    encoded: &[u8],
) -> Result<EncodedPageItem<Step>, DurableCodecError> {
    decode_message::<wire::StoredEpochStepAdministrationV1, _, _>(RECORD, encoded, |value| {
        Step::from_canonical_parts(
            AdministrationSequence::new(value.administration_sequence)
                .ok_or_else(DurableCodecError::corrupt)?,
            DatabaseId::from_bytes(fixed(value.database_id)?)
                .map_err(|_| DurableCodecError::corrupt())?,
            value.history_incarnation,
            LeadershipEpochV1::new(value.from_epoch).ok_or_else(DurableCodecError::corrupt)?,
            LeadershipEpochV1::new(value.to_epoch).ok_or_else(DurableCodecError::corrupt)?,
            decode_position(require(value.predecessor)?)?,
            fixed(value.designation_digest)?,
        )
        .map_err(|_| DurableCodecError::corrupt())
    })
}
