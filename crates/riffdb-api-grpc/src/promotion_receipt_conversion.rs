//! Wire conversion for the lost promotion-receipt acknowledgement (`ADR-0379`
//! decision 11).
//!
//! `AcknowledgePromotionReceiptLoss` is an administration RPC only: no MCP
//! tool and no application SDK call reaches it.

use riffdb_proto::v1;
use riffdb_service::{
    AcknowledgePromotionReceiptLossRequest, AcknowledgePromotionReceiptLossResult,
};
use riffdb_types::RequestId;
use tonic::Status;

use crate::conversion::{invalid_request, request_id_from_bytes};

/// Parses one acknowledgement request; it carries only its request identity.
pub fn acknowledge_promotion_receipt_loss_request_from_proto(
    request: v1::AcknowledgePromotionReceiptLossRequest,
) -> Result<(RequestId, AcknowledgePromotionReceiptLossRequest), Status> {
    riffdb_proto::validate_public_message(&request).map_err(|_| invalid_request())?;
    let request_id = request_id_from_bytes(&request.request_id)?;
    Ok((request_id, AcknowledgePromotionReceiptLossRequest::new()))
}

/// Converts the acknowledgement outcome into the wire response.
#[must_use]
pub fn acknowledge_promotion_receipt_loss_result_to_proto(
    result: AcknowledgePromotionReceiptLossResult,
) -> v1::AcknowledgePromotionReceiptLossResponse {
    use v1::PromotionReceiptLossAcknowledgement as Wire;
    let outcome = match result {
        AcknowledgePromotionReceiptLossResult::Acknowledged => Wire::Acknowledged,
        AcknowledgePromotionReceiptLossResult::AlreadyAcknowledged => Wire::AlreadyAcknowledged,
        AcknowledgePromotionReceiptLossResult::ReceiptPresent => Wire::ReceiptPresent,
        AcknowledgePromotionReceiptLossResult::NoRetiredPromotion => Wire::NoRetiredPromotion,
        AcknowledgePromotionReceiptLossResult::RefusedLedgerConflict => Wire::RefusedLedgerConflict,
    };
    v1::AcknowledgePromotionReceiptLossResponse {
        outcome: outcome as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: PRT-005
    #[test]
    fn every_outcome_converts_to_a_valid_wire_response() {
        for result in [
            AcknowledgePromotionReceiptLossResult::Acknowledged,
            AcknowledgePromotionReceiptLossResult::AlreadyAcknowledged,
            AcknowledgePromotionReceiptLossResult::ReceiptPresent,
            AcknowledgePromotionReceiptLossResult::NoRetiredPromotion,
            AcknowledgePromotionReceiptLossResult::RefusedLedgerConflict,
        ] {
            let wire = acknowledge_promotion_receipt_loss_result_to_proto(result);
            riffdb_proto::validate_public_message(&wire).expect("valid response");
        }
        assert!(
            acknowledge_promotion_receipt_loss_request_from_proto(
                v1::AcknowledgePromotionReceiptLossRequest {
                    request_id: vec![0; 16]
                }
            )
            .is_err(),
            "a non-UUIDv7 request identity is refused"
        );
    }
}
