//! Closed native read ownership for one structural/historical evidence scan.
use super::*;

mod sealed {
    pub(crate) trait AuditOwner {}
    pub(crate) trait ScanOwner: AuditOwner {}

    impl AuditOwner for crate::engine_owner::EngineOwner<redb::Database> {}
    impl AuditOwner for std::sync::Arc<crate::store::SharedRedb> {}
    impl ScanOwner for std::sync::Arc<crate::store::SharedRedb> {}
}

/// This private dispatch never admits a caller-defined audit resolver or read.
/// Its only live implementations retain the actual existing native engine.
pub(super) trait EvidenceAuditReadOwnerV1: sealed::AuditOwner + Sync {
    fn begin_evidence_read_scope(&self) -> Result<EvidenceReadScopeV1, StorageError>;
    fn checkpoint_roots(
        &self,
        transaction: &ReadTransaction,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError>;
    fn checked_native_origin_row(
        &self,
        transaction: &ReadTransaction,
        key: &[u8],
        value: &[u8],
    ) -> Result<bool, StorageError>;
}

/// The scan core can read only through its exact closed native owner. Normal
/// startup keeps its concrete live specialization and all existing completion
/// methods; a readonly specialization does not implement those capabilities.
pub(super) trait EvidenceScanReadOwnerV1:
    EvidenceAuditReadOwnerV1 + sealed::ScanOwner
{
    type Observation: Copy;
    fn admit_source_maintenance_decode(
        &self,
        bytes: usize,
    ) -> Result<crate::locator_memory::LocatorCharge, StorageError>;
    fn observe_source_origin_control(
        &self,
        transaction: &ReadTransaction,
        observation: &mut crate::native_source_fresh::SourceOriginObservationV1,
    ) -> Result<(), StorageError>;
    fn scan_epoch_matches(&self, observation: Self::Observation) -> Result<bool, StorageError>;
    fn open_scan_read(&self) -> Result<ReadTransaction, StorageError>;
    fn validate_scan_binding(&self, transaction: &ReadTransaction) -> Result<(), StorageError>;
    fn scan_retained_metadata(
        &self,
        transaction: &ReadTransaction,
    ) -> Result<RetainedMetadataV1, StorageError>;
    fn inspect_scan_meta_row(
        &self,
        key: &str,
        value: &[u8],
        database_id: DatabaseId,
    ) -> Option<StructuralFinding>;
}

impl EvidenceAuditReadOwnerV1 for crate::engine_owner::EngineOwner<redb::Database> {
    fn begin_evidence_read_scope(&self) -> Result<EvidenceReadScopeV1, StorageError> {
        Ok(EvidenceReadScopeV1::Live)
    }
    fn checkpoint_roots(
        &self,
        transaction: &ReadTransaction,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
        crate::changelog_v3_roots::read_checkpoint_roots(transaction)
    }
    fn checked_native_origin_row(
        &self,
        transaction: &ReadTransaction,
        key: &[u8],
        value: &[u8],
    ) -> Result<bool, StorageError> {
        crate::native_source_fresh::checked_origin_row(self, transaction, key, value)
    }
}

impl EvidenceAuditReadOwnerV1 for Arc<SharedRedb> {
    fn begin_evidence_read_scope(&self) -> Result<EvidenceReadScopeV1, StorageError> {
        Ok(EvidenceReadScopeV1::Live)
    }
    fn checkpoint_roots(
        &self,
        transaction: &ReadTransaction,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
        crate::changelog_v3_roots::read_checkpoint_roots(transaction)
    }
    fn checked_native_origin_row(
        &self,
        transaction: &ReadTransaction,
        key: &[u8],
        value: &[u8],
    ) -> Result<bool, StorageError> {
        self.database
            .checked_native_origin_row(transaction, key, value)
    }
}

impl EvidenceScanReadOwnerV1 for Arc<SharedRedb> {
    type Observation = u64;
    fn admit_source_maintenance_decode(
        &self,
        bytes: usize,
    ) -> Result<crate::locator_memory::LocatorCharge, StorageError> {
        self.database.admit_maintenance_decode(bytes)
    }
    fn observe_source_origin_control(
        &self,
        transaction: &ReadTransaction,
        observation: &mut crate::native_source_fresh::SourceOriginObservationV1,
    ) -> Result<(), StorageError> {
        observation.step(&self.database, transaction)
    }
    fn scan_epoch_matches(&self, observation: u64) -> Result<bool, StorageError> {
        Ok(self.durable_commit_epoch() == observation)
    }
    fn open_scan_read(&self) -> Result<ReadTransaction, StorageError> {
        self.database.begin_read().map_err(transaction_error)
    }
    fn validate_scan_binding(&self, transaction: &ReadTransaction) -> Result<(), StorageError> {
        if let Some(binding) = self.private_restore_binding() {
            binding.validate(transaction)?;
        }
        Ok(())
    }
    fn scan_retained_metadata(
        &self,
        transaction: &ReadTransaction,
    ) -> Result<RetainedMetadataV1, StorageError> {
        read_retained_metadata(transaction)
    }
    fn inspect_scan_meta_row(
        &self,
        key: &str,
        value: &[u8],
        database_id: DatabaseId,
    ) -> Option<StructuralFinding> {
        inspect_meta_row(key, value, database_id)
    }
}

/// A closed maintenance scope, not a caller-supplied callback or resolver.
pub(super) enum EvidenceReadScopeV1 {
    Live,
}
impl EvidenceReadScopeV1 {
    pub(super) fn finish(&mut self) -> Result<(), StorageError> {
        match self {
            Self::Live => Ok(()),
        }
    }
}

/// Closed historical-registry dispatch. No normal opener accepts another digest.
pub(super) enum RetainedRegistryAdmissionV1<'owner> {
    Startup(std::marker::PhantomData<&'owner ()>),
}
impl RetainedRegistryAdmissionV1<'_> {
    pub(super) fn startup() -> Self {
        Self::Startup(std::marker::PhantomData)
    }
    pub(super) fn accepts(&self, registry: riffdb_types::SchemaHash) -> bool {
        match self {
            Self::Startup(_) => startup_registry_is_supported(registry),
        }
    }
    pub(super) fn validate_inventory(
        &self,
        read: &ReadTransaction,
        private: Option<crate::maintenance::PrivateArchiveValidationBinding>,
    ) -> Result<(), StorageError> {
        match self {
            Self::Startup(_) => validate_table_inventory(read, private),
        }
    }
}
