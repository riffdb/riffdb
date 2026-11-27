//! Additive empty ledger installation for explicitly recognized legacy upgrades.

use super::*;

pub(super) fn needs_installation(
    transaction: &redb::ReadTransaction,
    recognized_pre_v3_registry: bool,
) -> Result<bool, StorageError> {
    // Missing current authority is corruption. Active V3 table inventories
    // were already checked exactly by classify_read_layout.
    match transaction.open_table(crate::layout::APPLICATION_EXPORT_PAGE_COMMITMENTS) {
        Ok(_) => Ok(false),
        Err(redb::TableError::TableDoesNotExist(_)) if recognized_pre_v3_registry => Ok(true),
        Err(redb::TableError::TableDoesNotExist(_)) => {
            Err(storage_error(StorageErrorKind::CorruptData))
        }
        Err(error) => Err(table_error(error)),
    }
}
