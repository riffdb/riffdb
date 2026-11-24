//! The standing finding for a retired promotion whose external receipt is
//! absent (`ADR-0379` decision 11). The primary stays ready: its lineage holds
//! the exact retirement record, so readiness no longer depends on the receipt.
//! The loss is reported at every start until the exact receipt is restored or
//! an operator acknowledgement matching the promotion is present.
use riffdb_storage_redb::RetiredPromotionReceiptV1;

/// Reports the receipt state the retired ledger join observed.
pub(crate) fn observe(receipt: RetiredPromotionReceiptV1) {
    match receipt {
        RetiredPromotionReceiptV1::Missing => crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::PromotionReceiptMissing,
        ),
        RetiredPromotionReceiptV1::Present | RetiredPromotionReceiptV1::Acknowledged => {}
    }
}
