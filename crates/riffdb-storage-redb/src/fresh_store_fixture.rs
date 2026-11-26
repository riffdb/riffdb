//! Fresh current-format starting stores for tests (ADR-0399 decision 2).
//!
//! A store this release opens is a Fresh V3 source: the production recipe
//! writes its V3 history and FreshV3 catalog origin in the creating
//! transaction. Tests whose subject is current behaviour start from one of
//! these instead of a frozen pre-V3 fixture, which this release refuses.

use redb::ReadableDatabase;
use riffdb_storage_api::{
    ChangelogHistoryStateV3, DatabaseInitializationPort, DatabaseInitializationResult,
    StorageError, StorageErrorKind,
};
use riffdb_types::DatabaseId;

impl crate::RedbStore {
    /// Initializes this empty store through the production Fresh V3 recipe and
    /// returns its retained V3 history (lineage `(id, 1, initial)`), the value
    /// a pre-V3 fixture's explicit activation used to return.
    pub(crate) fn initialize_fresh_v3_fixture(
        &mut self,
        database_id: DatabaseId,
    ) -> Result<ChangelogHistoryStateV3, StorageError> {
        match self.initialize_database(database_id)? {
            DatabaseInitializationResult::Installed(_) => {}
            DatabaseInitializationResult::ConcurrentWinner(_) => {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
        }
        let read = self
            .shared
            .database
            .begin_read()
            .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
        crate::changelog_v3_roots::validate_retained_history(&read)?
            .ok_or_else(|| StorageError::new(StorageErrorKind::CorruptData, None))
    }
}
