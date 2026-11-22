//! Strict bounded codec used by every generated RiffDB server RPC.

use std::marker::PhantomData;

use riffdb_errors::{ApplicationError, ApplicationErrorCode, ApplicationErrorContext};
use riffdb_proto::{
    PublicMessage, decode_public_message, encode_application_error,
    validate_public_message_encoded_len,
};
use tonic::Status;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::Bytes;
use tonic_prost::prost::Message;
use tonic_prost::prost::bytes::{Buf, BufMut};

use crate::error::structural_validation_status;

pub(crate) struct StrictProstCodec<Encode, Decode> {
    marker: PhantomData<(Encode, Decode)>,
}

impl<Encode, Decode> Default for StrictProstCodec<Encode, Decode> {
    fn default() -> Self {
        Self {
            marker: PhantomData,
        }
    }
}

impl<Encode, Decode> Codec for StrictProstCodec<Encode, Decode>
where
    Encode: PublicMessage + Send + 'static,
    Decode: PublicMessage + Send + 'static,
{
    type Encode = Encode;
    type Decode = Decode;
    type Encoder = StrictProstEncoder<Encode>;
    type Decoder = StrictProstDecoder<Decode>;

    fn encoder(&mut self) -> Self::Encoder {
        StrictProstEncoder {
            marker: PhantomData,
        }
    }

    fn decoder(&mut self) -> Self::Decoder {
        StrictProstDecoder {
            marker: PhantomData,
        }
    }
}

pub(crate) struct StrictProstEncoder<MessageType> {
    marker: PhantomData<MessageType>,
}

impl<MessageType> Encoder for StrictProstEncoder<MessageType>
where
    MessageType: PublicMessage + 'static,
{
    type Item = MessageType;
    type Error = Status;

    fn encode(
        &mut self,
        item: Self::Item,
        destination: &mut EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        if let Some(encoded_bytes) = crate::server::try_take_cached_wire_response(&item) {
            if destination.remaining_mut() < encoded_bytes.len() {
                return Err(Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE));
            }
            destination.put_slice(&encoded_bytes);
            return Ok(());
        }
        // Structural validation is the server outbound fail-closed guarantee
        // (including MessageTooLarge classification). Reuse the encoded length
        // so encode does not walk the tree a second time.
        let encoded_len = validate_public_message_encoded_len(&item)
            .map_err(|_| Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE))?;
        if destination.remaining_mut() < encoded_len {
            return Err(Status::internal(crate::EMERGENCY_INTERNAL_MESSAGE));
        }
        Message::encode_raw(&item, destination);
        Ok(())
    }
}

pub(crate) struct StrictProstDecoder<MessageType> {
    marker: PhantomData<MessageType>,
}

impl<MessageType> Decoder for StrictProstDecoder<MessageType>
where
    MessageType: PublicMessage,
{
    type Item = MessageType;
    type Error = Status;

    fn decode(&mut self, source: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
        let length = source.remaining();
        if length > MessageType::MAX_ENCODED_BYTES {
            source.advance(length);
            return Err(invalid_message_status::<MessageType>());
        }
        let bytes = source.copy_to_bytes(length);
        decode_public_message(bytes.as_ref())
            .map(Some)
            .map_err(|_| invalid_message_status::<MessageType>())
    }
}

/// Rejects a body that fails strict decoding: `riffdb.app.v1` RPCs keep their
/// `InvalidRequest` envelope, and every `riffdb.v1` RPC returns the one fixed
/// validation error (ADR-0391).
fn invalid_message_status<MessageType: PublicMessage>() -> Status {
    if let Some(operation) = MessageType::APPLICATION_OPERATION {
        let error = ApplicationError::new(
            ApplicationErrorCode::InvalidRequest,
            operation,
            ApplicationErrorContext::empty(),
            None,
        );
        return Status::with_details(
            tonic::Code::InvalidArgument,
            error.safe_message(),
            Bytes::from(encode_application_error(&error)),
        );
    }
    structural_validation_status()
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_errors::{
        PublicError, ValidationCode, ValidationIssue, ValidationIssues, ValidationPath,
    };
    use riffdb_proto::{app::v1 as app_v1, decode_application_error, decode_public_error, v1};

    const _: () = {
        assert!(v1::ExecuteCommandRequest::MAX_ENCODED_BYTES > 0);
        assert!(v1::ExecuteCommandResponse::MAX_ENCODED_BYTES > 0);
    };

    #[test]
    fn strict_decoder_rejects_duplicate_singular_fields() {
        let bytes = [0x0a, 0x01, b'a', 0x0a, 0x01, b'b'];
        assert!(decode_public_message::<v1::ValidateContractRequest>(&bytes).is_err());
    }

    #[test]
    fn application_codec_rejection_uses_the_application_envelope() {
        let status = invalid_message_status::<app_v1::ExecuteQueryRequest>();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let error = decode_application_error(status.details()).expect("application error");
        assert_eq!(error.code(), ApplicationErrorCode::InvalidRequest);
        assert_eq!(
            error.operation(),
            riffdb_errors::ApplicationOperation::ExecuteQuery
        );
        assert_eq!(error.context().trace_id(), None);
    }

    #[test]
    fn public_codec_rejection_is_the_fixed_validation_error() {
        let expected = PublicError::validation(ValidationIssues::one(ValidationIssue::new(
            ValidationCode::InvalidValue,
            ValidationPath::root(),
        )));
        let execute = invalid_message_status::<v1::ExecuteCommandRequest>();
        let health = invalid_message_status::<v1::HealthRequest>();
        assert_eq!(execute.code(), tonic::Code::InvalidArgument);
        assert_eq!(execute.message(), expected.safe_message());
        assert_eq!(decode_public_error(execute.details()), Ok(expected));
        assert_eq!(execute.details(), health.details());
    }

    /// R3a: the kept client/server inbound decode walk rejects structurally
    /// invalid wire. Neutering `decode_public_message`'s internal
    /// `validate_public_message` call makes this fail (transcript).
    #[test]
    fn kept_decode_walk_rejects_structurally_invalid_response_bytes() {
        // StatsRequest preflight is a no-op; a short request_id fails only in
        // validate_structure (via validate_public_message inside decode).
        let invalid = v1::StatsRequest {
            request_id: vec![0x01, 0x02, 0x03],
        };
        let bytes = Message::encode_to_vec(&invalid);
        assert!(
            decode_public_message::<v1::StatsRequest>(&bytes).is_err(),
            "decode_public_message (kept client/server inbound walk) must reject invalid wire"
        );
        // Preflight-level rejection remains load-bearing as well.
        let duplicate = [0x0a, 0x01, b'a', 0x0a, 0x01, b'b'];
        assert!(decode_public_message::<v1::ValidateContractRequest>(&duplicate).is_err());
    }

    /// R3a micro: validation returns the encoded length so encode can reuse it.
    #[test]
    fn validate_public_message_encoded_len_matches_encode() {
        let item = v1::HealthRequest { request_id: None };
        let len = riffdb_proto::validate_public_message_encoded_len(&item).expect("valid");
        assert!(len <= v1::HealthRequest::MAX_ENCODED_BYTES);
        assert_eq!(len, item.encoded_len());
        let mut raw = Vec::with_capacity(len);
        Message::encode(&item, &mut raw).expect("encode");
        assert_eq!(raw.len(), len);
    }
}
