//! Startup numerical continuity only; no native origin or Source completion.
//! The configured maintenance constructor consumes the sole public bootstrap.
use riffdb_storage_api::{StorageError, StorageErrorKind};
use riffdb_types::OwnedCapacitySharedV1;
use riffdb_types::exact_provider_budget_v1::{
    PreparedSharedPhysicalOwnership, ProjectionSourceWorkReservationV1,
    ProjectionSourceWorkingBudgetV1, ProviderBudget, Reservation, SharedPhysicalOwnershipCell,
};
use std::sync::Mutex;

/// Fixed-policy numerical startup funding. This creates no engine, input,
/// backend brand, command, candidate, stage, write capability or completion.
/// The daemon creates one per configured database before its runtime callbacks.
#[doc(hidden)]
pub struct SourceExecutionBootstrapV1 {
    domain: ConfiguredSourceExecutionDomainV1,
}
impl SourceExecutionBootstrapV1 {
    /// Creates the existing fixed Source ledger, with no caller-selected limit.
    pub fn try_new() -> Result<Self, StorageError> {
        let budget = ProjectionSourceWorkingBudgetV1::new();
        let control = budget
            .reserve(allocation_bound::<DomainData>()?)
            .map_err(|_| unavailable())?;
        let prefix_pins = crate::source_prefix_pin::SourcePrefixPins::new(&budget)?;
        Ok(Self {
            domain: ConfiguredSourceExecutionDomainV1(OwnedCapacitySharedV1::new(DomainData {
                state: Mutex::new(DomainState {
                    ordinary_derived_constructors: 0,
                    refused: false,
                }),
                prefix_pins,
                provider: SharedPhysicalOwnershipCell::new(),
                budget,
                _control: control,
            })),
        })
    }
    /// Numerical admission only, for the daemon's fixed compiled callback quote.
    /// It cannot bind a caller-selected engine or grant Source authority.
    pub fn numerical_budget(&self) -> &ProjectionSourceWorkingBudgetV1 {
        self.domain.budget()
    }
    pub(crate) fn into_configured(self) -> ConfiguredSourceExecutionDomainV1 {
        self.domain
    }
}

#[derive(Clone)]
pub(crate) struct ConfiguredSourceExecutionDomainV1(OwnedCapacitySharedV1<DomainData>);
struct DomainData {
    state: Mutex<DomainState>,
    prefix_pins: crate::source_prefix_pin::SourcePrefixPins,
    provider: SharedPhysicalOwnershipCell,
    budget: ProjectionSourceWorkingBudgetV1,
    // Closed shared shell retires before this concrete payload/charge drops.
    _control: ProjectionSourceWorkReservationV1,
}
struct DomainState {
    ordinary_derived_constructors: u64,
    refused: bool,
}
impl ConfiguredSourceExecutionDomainV1 {
    pub(crate) fn budget(&self) -> &ProjectionSourceWorkingBudgetV1 {
        &self.0.budget
    }
    pub(crate) fn prefix_pins(&self) -> &crate::source_prefix_pin::SourcePrefixPins {
        &self.0.prefix_pins
    }
    pub(crate) fn require_idle(&self) -> Result<(), StorageError> {
        let state = self.0.state.lock().map_err(|_| unavailable())?;
        if state.refused || state.ordinary_derived_constructors != 0 {
            return Err(unavailable());
        }
        Ok(())
    }
    pub(crate) fn begin_ordinary_derived_construction(
        &self,
    ) -> Result<OrdinaryDerivedConstructionV1, StorageError> {
        let mut state = self.0.state.lock().map_err(|_| unavailable())?;
        if state.refused {
            return Err(unavailable());
        }
        let next = state
            .ordinary_derived_constructors
            .checked_add(1)
            .ok_or_else(unavailable)?;
        state.ordinary_derived_constructors = next;
        Ok(OrdinaryDerivedConstructionV1 {
            domain: self.clone(),
        })
    }

    pub(crate) fn provider_ownership_needed(
        &self,
        budget: &ProviderBudget,
    ) -> Result<u64, StorageError> {
        self.0
            .provider
            .provider_ownership_needed(self.0._control.bytes(), budget)
            .map_err(|_| unavailable())
    }
    pub(crate) fn prepare_provider_ownership_from<'a>(
        &'a self,
        work: &mut Reservation,
        budget: &ProviderBudget,
    ) -> Result<PreparedSharedPhysicalOwnership<'a>, StorageError> {
        self.0
            .provider
            .prepare_provider_ownership_from(self.0._control.bytes(), work, budget)
            .map_err(|_| unavailable())
    }
    #[cfg(test)]
    pub(crate) fn provider_charge_bytes(&self) -> u64 {
        self.0.provider.owned_bytes().unwrap()
    }
}

// Fields-private, non-Clone exclusion for a real ordinary derived constructor.
// Acquisition uses the DomainState mutex and never keeps it locked across
// native I/O.
pub(crate) struct OrdinaryDerivedConstructionV1 {
    domain: ConfiguredSourceExecutionDomainV1,
}
impl Drop for OrdinaryDerivedConstructionV1 {
    fn drop(&mut self) {
        let mut state = match self.domain.0.state.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                let mut state = poisoned.into_inner();
                state.refused = true;
                state
            }
        };
        if let Some(next) = state.ordinary_derived_constructors.checked_sub(1) {
            state.ordinary_derived_constructors = next;
        } else {
            state.refused = true;
        }
    }
}

// Never create an independently unlocking LegacyFileCustody from
// File::try_clone: either Drop would unlock it.
pub(crate) struct ConfiguredMaintenanceLockV1(crate::native_file_custody::LegacyFileCustody);
impl ConfiguredMaintenanceLockV1 {
    pub(crate) fn original(lock: crate::native_file_custody::LegacyFileCustody) -> Self {
        Self(lock)
    }
    pub(crate) fn file(&self) -> Result<&std::fs::File, StorageError> {
        Ok(self.0.file())
    }
}
fn allocation_bound<T>() -> Result<u64, StorageError> {
    crate::source_prefix_pin::allocation_bound::<T>()
}
fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}
