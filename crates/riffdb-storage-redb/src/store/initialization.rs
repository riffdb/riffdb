//! Atomic Empty classification and the sole database initialization owner.

use super::*;

impl DatabaseInitializationPort for RedbStore {
    fn initialize_database(
        &mut self,
        candidate: DatabaseId,
        store_instance: StoreInstanceId,
    ) -> Result<DatabaseInitializationResult, StorageError> {
        self.initialize_source(candidate, store_instance, SourceCreation::CURRENT)
    }
}

/// Test fixture: the store instance identity the fixture store `store` of
/// `database_id` takes. It is derived from the database id and the store's
/// file name, so a fixture is reproducible wherever its directory is, and two
/// fixture stores of one database with different file names have different
/// identities. No release path derives an identity, each mints one (ADR-0398
/// decision 3).
#[cfg(any(test, feature = "test-fixtures"))]
#[doc(hidden)]
pub fn fixture_store_instance_id(
    database_id: DatabaseId,
    store: &std::path::Path,
) -> Result<StoreInstanceId, StorageError> {
    use sha2::Digest as _;
    let name = store.file_name().unwrap_or_default().as_encoded_bytes();
    let digest = sha2::Sha256::new()
        .chain_update(b"riffdb/test-fixture/store-instance/v2")
        .chain_update(database_id.as_bytes())
        .chain_update(u64::try_from(name.len()).unwrap_or(u64::MAX).to_be_bytes())
        .chain_update(name)
        .finalize();
    let mut random = [0_u8; 10];
    random.copy_from_slice(&digest[..10]);
    StoreInstanceId::from_unix_milliseconds_and_random(1, random)
        .map_err(|_| crate::error::storage_error(StorageErrorKind::InvariantViolation))
}

#[derive(Clone, Copy)]
enum SourceCreation {
    /// The only production recipe: Fresh V3 (ADR-0384 decision 2, ADR-0399
    /// decision 2). Catalog V3 is the only catalog; no surface selects one.
    FreshV3,
    #[cfg(any(test, feature = "test-fixtures"))]
    ProjectionSourceFixtureV3,
}

impl SourceCreation {
    const CURRENT: Self = Self::FreshV3;

    /// The recipe `initialize_database` runs, which carries the crash-edge
    /// hooks and answers a concurrent initialization with its winner.
    const fn is_current(self) -> bool {
        match self {
            Self::FreshV3 => true,
            #[cfg(any(test, feature = "test-fixtures"))]
            Self::ProjectionSourceFixtureV3 => false,
        }
    }
}

/// The exact transaction classified Empty under its existing mutation lease.
/// Fields are private to this owner; a caller cannot supply another transaction.
pub(crate) struct ProvenEmptyInitializationV1<'engine, 'transaction> {
    owner: &'engine crate::engine_owner::EngineOwner<Database>,
    transaction: &'transaction WriteTransaction,
    database_id: DatabaseId,
    store_instance: StoreInstanceId,
}
impl<'engine, 'transaction> ProvenEmptyInitializationV1<'engine, 'transaction> {
    pub(crate) fn owner(&self) -> &'engine crate::engine_owner::EngineOwner<Database> {
        self.owner
    }
    pub(crate) fn transaction(&self) -> &'transaction WriteTransaction {
        self.transaction
    }
    pub(crate) const fn database_id(&self) -> DatabaseId {
        self.database_id
    }
    pub(crate) const fn store_instance(&self) -> StoreInstanceId {
        self.store_instance
    }
}

impl RedbStore {
    /// Explicit private genuine V3 fixture; never an existing-source upgrade.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn initialize_projection_source_fixture(
        &mut self,
        candidate: DatabaseId,
    ) -> Result<DatabaseInitializationResult, StorageError> {
        self.initialize_source(
            candidate,
            fixture_store_instance_id(candidate, &self.shared.path)?,
            SourceCreation::ProjectionSourceFixtureV3,
        )
    }

    /// Test fixture: initializes with the fixture store instance identity of
    /// `candidate`. Release callers pass a minted identity through
    /// `DatabaseInitializationPort`.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[doc(hidden)]
    pub fn initialize_database(
        &mut self,
        candidate: DatabaseId,
    ) -> Result<DatabaseInitializationResult, StorageError> {
        self.initialize_source(
            candidate,
            fixture_store_instance_id(candidate, &self.shared.path)?,
            SourceCreation::CURRENT,
        )
    }

    fn initialize_source(
        &mut self,
        candidate: DatabaseId,
        store_instance: StoreInstanceId,
        creation: SourceCreation,
    ) -> Result<DatabaseInitializationResult, StorageError> {
        let _lease = self.acquire_mutation_lease()?;
        self.ensure_writable()?;

        let mut transaction = self
            .shared
            .database
            .begin_write()
            .map_err(transaction_error)?;
        transaction.set_two_phase_commit(true);
        transaction
            .set_durability(Durability::Immediate)
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;

        match classify_write_layout(&transaction)? {
            LayoutState::Initialized
            | LayoutState::InitializedWithoutValidatedPrefixEntityHeads => {
                #[cfg(any(test, feature = "test-fixtures"))]
                if matches!(creation, SourceCreation::ProjectionSourceFixtureV3) {
                    return Err(storage_error(StorageErrorKind::IncompatibleFormat));
                }
                let winner = read_identity_from_write_transaction(&transaction)?;
                transaction.abort().map_err(precommit_storage_error)?;
                Ok(DatabaseInitializationResult::ConcurrentWinner(winner))
            }
            LayoutState::Empty => {
                let fresh_source: Option<crate::native_source_fresh::StagedEmptyV3<'_>> =
                    match creation {
                        SourceCreation::FreshV3 => {
                            let empty = ProvenEmptyInitializationV1 {
                                owner: &self.shared.database,
                                transaction: &transaction,
                                database_id: candidate,
                                store_instance,
                            };
                            Some(crate::native_source_fresh::stage_empty_v3(&empty)?)
                        }
                        #[cfg(any(test, feature = "test-fixtures"))]
                        SourceCreation::ProjectionSourceFixtureV3 => {
                            let empty = ProvenEmptyInitializationV1 {
                                owner: &self.shared.database,
                                transaction: &transaction,
                                database_id: candidate,
                                store_instance,
                            };
                            Some(crate::native_source_fresh::stage_empty_v3(&empty)?)
                        }
                    };
                if let Some(controller) = &self.shared.test_controller {
                    controller.before_commit(RedbTestOperation::Initialization)?;
                }
                self.shared.commit_durable(transaction)?;
                if let Some(fresh_source) = fresh_source
                    && let Err(error) = fresh_source.install_after_durable_commit()
                {
                    self.fence_writes(error.capacity_refusal());
                    return Err(error);
                }
                if creation.is_current() {
                    crate::changelog_v3_activation::activation_edge("committed");
                }
                if let Some(controller) = &self.shared.test_controller
                    && let Err(error) = controller.after_commit(RedbTestOperation::Initialization)
                {
                    self.fence_writes(error.capacity_refusal());
                    return Err(error);
                }
                Ok(DatabaseInitializationResult::Installed(candidate))
            }
        }
    }
}
