//! ADR-0266 provider accounting for allocations shared by immutable successors.
//!
//! One family owns only its numerical ledger. It retains no source, tree or
//! member list, and it charges no native memory: provider admission alone
//! decides whether a pinned family fits (ADR-0420 decisions 6 and 8).

use riffdb_storage_api::{StorageError, StorageErrorKind};
use riffdb_types::exact_provider_budget_v1::{PhysicalOwnershipFamily, PhysicalOwnershipMember};

fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

/// One provider accounting family. Clones share the same ledger.
#[derive(Clone)]
pub(crate) struct ProviderFamily(PhysicalOwnershipFamily);

impl ProviderFamily {
    /// Independent construction never imports another family's binding.
    pub(crate) fn fresh() -> Self {
        let control_bytes =
            std::mem::size_of::<Self>() + PhysicalOwnershipFamily::control_allocation_bytes() + 64;
        Self(PhysicalOwnershipFamily::new(control_bytes as u64))
    }

    pub(crate) fn accounting(&self) -> &PhysicalOwnershipFamily {
        &self.0
    }

    /// Registers `bytes` of a represented allocation. The member releases them
    /// when it drops, so it must drop after the allocation it represents.
    pub(crate) fn register_member(&self, bytes: u64) -> Result<ProviderFamilyMember, StorageError> {
        self.0
            .register_member(bytes)
            .map(ProviderFamilyMember)
            .map_err(|_| unavailable())
    }
}

/// The provider bytes of one represented allocation in one family.
pub(crate) struct ProviderFamilyMember(PhysicalOwnershipMember);

impl ProviderFamilyMember {
    pub(crate) fn same_family(&self, family: &ProviderFamily) -> bool {
        self.0.family().same_family(&family.0)
    }
}
