//! Fresh current-format starting stores for tests (ADR-0399 decision 2).
//!
//! A store this release opens is a Fresh V3 source: the production recipe
//! writes its V3 history and FreshV3 catalog origin in the creating
//! transaction. Tests whose subject is current behaviour start from one of
//! these instead of a frozen pre-V3 fixture, which this release refuses.

use redb::{ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    ChangelogHistoryStateV3, DatabaseInitializationResult, StorageError, StorageErrorKind,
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

    /// The dual frontier a Fresh V3 store's history covers at creation: no
    /// application commit, and administration sequence 1, which its FreshV3
    /// catalog origin row occupies. A pre-V3 fixture activated at
    /// `DualFrontier::INITIAL` had no such row, so every later administration
    /// sequence of a ported test is one higher.
    pub(crate) fn fresh_v3_origin_frontier() -> riffdb_types::DualFrontier {
        riffdb_types::DualFrontier::new(None, Some(riffdb_types::AdministrationSequence::first()))
    }

    /// Turns this Fresh V3 store into the attached follower image that
    /// staged bootstrap materializes at `history`: the follower state is
    /// attached at that exact tail, and the source-only populations a
    /// bootstrap never transfers (receipt rows, source holds, and the
    /// primary-admission root) are absent. The replicated Audit origin row
    /// stays, as it does in a materialized follower.
    pub(crate) fn attach_fresh_v3_follower_fixture(
        &self,
        history: ChangelogHistoryStateV3,
    ) -> Result<(), StorageError> {
        attach_follower_image(&self.shared, history)
    }
}

pub(crate) fn attach_follower_image(
    shared: &crate::store::SharedRedb,
    history: ChangelogHistoryStateV3,
) -> Result<(), StorageError> {
    let write = shared.database.begin_write().map_err(unavailable)?;
    {
        let mut meta = write.open_table(crate::layout::META).map_err(unavailable)?;
        let key = riffdb_storage_api::AuthoritativeNamespaceV1::ReplicationFollowerState
            .metadata_key()
            .ok_or_else(|| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
        // The follower image keeps the store's own instance identity
        // (ADR-0398 decision 2); only its attachment changes.
        let own = riffdb_storage_api::proto_codec::decode_replication_follower_state_v3(
            meta.get(key)
                .map_err(unavailable)?
                .ok_or_else(|| StorageError::new(StorageErrorKind::CorruptData, None))?
                .value(),
        )
        .map_err(|_| StorageError::new(StorageErrorKind::CorruptData, None))?
        .into_parts()
        .0;
        let state = riffdb_storage_api::proto_codec::encode_replication_follower_state_v3(
            own.reattached(history.lineage(), history.tail(), None)
                .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?,
        )
        .map_err(|_| StorageError::new(StorageErrorKind::InvariantViolation, None))?;
        meta.insert(key, state.as_bytes()).map_err(unavailable)?;
        meta.remove(crate::primary_admission_roots::key()?)
            .map_err(unavailable)?;
        write
            .open_table(crate::changelog_v3_activation::HISTORY)
            .map_err(unavailable)?
            .retain(|_, _| false)
            .map_err(unavailable)?;
        write
            .open_table(crate::changelog_v3_activation::SOURCE_HOLDS)
            .map_err(unavailable)?
            .retain(|_, _| false)
            .map_err(unavailable)?;
    }
    shared.commit_durable(write)
}

fn unavailable<E>(_: E) -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

/// A deployed Fresh V3 store: the production recipe creates it, `bundle` is
/// activated through the admitted catalog administration path, and the
/// closed store is reopened for its test. This is the current-format
/// replacement for a pre-V3 store with an activated catalog.
/// A Fresh deployed store whose contract is compiled from `source` here, so
/// tests outside the catalog adapters never import the catalog crate.
pub(crate) fn fresh_deployed_store_from_source(
    path: &std::path::Path,
    id: DatabaseId,
    source: &str,
) -> crate::RedbStore {
    let bundle = riffdb_catalog::ValidatedContractBundle::from_compiler_bundle(
        riffdb_contract_compiler::compile_contract_source(source).expect("compile contract"),
    )
    .expect("validate contract bundle");
    fresh_deployed_store(path, id, &bundle)
}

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
