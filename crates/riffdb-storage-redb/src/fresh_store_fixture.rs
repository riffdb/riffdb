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

/// A deployed Fresh V3 store: the production recipe creates it, `bundle` is
/// activated through the admitted catalog administration path, and the
/// closed store is reopened for its test. This is the current-format
/// replacement for a pre-V3 store with an activated catalog.
pub(crate) fn fresh_deployed_store(
    path: &std::path::Path,
    id: DatabaseId,
    bundle: &riffdb_catalog::ValidatedContractBundle,
) -> crate::RedbStore {
    use riffdb_storage_api::{CatalogActivationIntentV1, CatalogAdministrationRepository as _};
    let mut store = crate::RedbStore::open(path).expect("open fresh deployed store");
    store
        .initialize_fresh_v3_fixture(id)
        .expect("initialize fresh deployed store");
    let dormant = crate::RedbDormantPorts {
        pending_v3_activation: None,
        shared: std::sync::Arc::clone(&store.shared),
    };
    drop(store);
    let mut ports = dormant
        .into_operational_after_catalog_validation()
        .expect("fresh deployed store ports");
    let uuid = |seed: u8| {
        let mut bytes = [seed; 16];
        bytes[6] = 0x70 | (seed & 0x0f);
        bytes[8] = 0x80 | (seed & 0x3f);
        bytes
    };
    let intent = CatalogActivationIntentV1::new(
        None,
        bundle.to_stored().expect("stored deployed bundle"),
        riffdb_types::RequestId::from_bytes(uuid(0x51)).expect("request ID"),
        riffdb_storage_api::AuditPrincipalV1::new(
            riffdb_types::ActorId::new("operator").expect("actor ID"),
            riffdb_types::ActorKind::Human,
            riffdb_types::CapabilityId::from_bytes(uuid(0x52)).expect("capability ID"),
            std::num::NonZeroU64::MIN,
        ),
        riffdb_types::Timestamp::new(1, 0).expect("activation timestamp"),
        None,
    );
    ports
        .activate_catalog(&intent)
        .expect("activate fresh deployed catalog");
    drop(ports);
    crate::RedbStore::open(path).expect("reopen fresh deployed store")
}
