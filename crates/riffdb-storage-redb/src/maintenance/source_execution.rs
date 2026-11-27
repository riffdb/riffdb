//! Closed configured numerical binding and the installed maintenance owner.
//! No Source drive/cut/Accepted completion entry is implemented here.
#![allow(clippy::result_large_err)]
#![cfg_attr(not(test), allow(dead_code))]
use super::*;
use crate::source_execution_domain::SourceExecutionBootstrapV1;

impl RedbMaintenanceStorage {
    /// Ordinary configured maintenance ownership, consuming its fixed startup
    /// numerical seed. No native/Source handle or arbitrary ledger pair enters.
    pub fn open_for_promotion_recovery_with_source_bootstrap(
        database_file: impl AsRef<Path>,
        backup_root: impl AsRef<Path>,
        bootstrap: SourceExecutionBootstrapV1,
    ) -> Result<Self, StorageError> {
        let mut owner = Self::open_for_promotion_recovery(database_file, backup_root)?;
        let domain = bootstrap.into_configured();
        domain.require_idle()?;
        owner.source_execution = Some(domain);
        Ok(owner)
    }
    /// Opens only this actual configured primary with its original startup
    /// ledger. The normal format/repair/journal/startup-validation path remains
    /// unchanged; an active or retained Source task refuses before native open.
    pub fn open_configured_current_store(
        &mut self,
        profile: crate::RedbCommitProfile,
    ) -> Result<crate::RedbStore, StorageError> {
        self.verify_path_ownership()?;
        let execution = self.source_execution.as_ref().ok_or_else(unavailable)?;
        let domain = crate::source_working_domain::SourceWorkingDomain::from_configured(execution)?;
        let store = crate::store::open_configured_current(&self.database_file, profile, domain)?;
        self.verify_path_ownership()?;
        Ok(store)
    }
}

fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

/// Whole configured maintenance owner, installed in its slot.
/// No method detaches an installed owner.
#[doc(hidden)]
pub struct SourceOfflineStorageSlotV1 {
    owner: Option<RedbMaintenanceStorage>,
}
impl SourceOfflineStorageSlotV1 {
    /// Wraps the existing ordinary owner without reading or decoding artifacts.
    /// An ordinary unconfigured owner remains usable, but cannot produce Source work.
    pub fn new(owner: RedbMaintenanceStorage) -> Self {
        Self { owner: Some(owner) }
    }
    /// Borrows only the currently installed ordinary adapter. A loan refuses
    /// immediately; it neither waits nor reopens/replaces the actual owner.
    pub fn ordinary_mut(&mut self) -> Result<SourceOrdinaryMaintenanceV1<'_>, StorageError> {
        let owner = self.owner.as_mut().ok_or_else(unavailable)?;
        Ok(SourceOrdinaryMaintenanceV1::new(owner))
    }
    /// Shared ordinary authority cannot move the non-Clone owner from this slot.
    pub fn ordinary_ref(&self) -> Result<&RedbMaintenanceStorage, StorageError> {
        self.owner.as_ref().ok_or_else(unavailable)
    }
}
