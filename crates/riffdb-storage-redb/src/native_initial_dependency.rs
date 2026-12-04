//! Request admission against the current native command directory.
//!
//! Command locators live in redb and every read resolves through the reader's
//! own composite view (ADR-0420 decisions 4 and 9), which is complete at
//! readiness. No request ever waits for locator construction, so no dependency
//! wait is ever issued; these types remain only as the closed service port.

use riffdb_storage_api::StorageError;

use crate::store::RedbOperationalPorts;

/// One admitted initial dependency. None is ever issued: a store's locator
/// directory is always complete (ADR-0420 decision 9).
pub struct OwnedNativeDependencyWait {
    never: std::convert::Infallible,
}

/// Wakes one initial dependency when its request is dropped or cancelled.
#[derive(Clone)]
pub struct NativeDependencyCancellation {
    never: std::convert::Infallible,
}

impl NativeDependencyCancellation {
    /// Cancellation is idempotent.
    pub fn cancel(&self) {
        match self.never {}
    }
}

impl OwnedNativeDependencyWait {
    /// Create the cancellation guard before handing this owner to the driver.
    #[must_use]
    pub fn cancellation(&self) -> NativeDependencyCancellation {
        match self.never {}
    }

    /// Wait for the complete current source under the caller's cancellation.
    pub fn wait(self) -> Result<(), StorageError> {
        match self.never {}
    }
}

impl RedbOperationalPorts {
    /// Every current source is complete at readiness: no request waits.
    pub fn initial_native_dependency(
        &self,
    ) -> Result<Option<OwnedNativeDependencyWait>, StorageError> {
        Ok(None)
    }

    /// Test-fixture synchronization. The locator directory is the redb table,
    /// complete with every commit; this only requests and joins the lazy
    /// background build of the outbox membership sets.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn wait_for_exact_locator_fixture_completion(&self) -> Result<(), StorageError> {
        self.shared.await_outbox_indexes_for_test()
    }
}

#[cfg(feature = "test-fixtures")]
impl crate::RedbSharedPorts {
    /// Synchronizes only a test fixture, using the same helper as its
    /// operational ports.
    #[doc(hidden)]
    pub fn wait_for_exact_locator_fixture_completion(&self) -> Result<(), StorageError> {
        self.operational()
            .wait_for_exact_locator_fixture_completion()
    }
}
