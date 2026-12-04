//! Test-fixture synchronization over the native command directory.
//!
//! Command locators live in redb and every read resolves through the reader's
//! own composite view (ADR-0420 decisions 4 and 9), which is complete at
//! readiness. No request or lane ever waits for locator construction.

#![cfg(feature = "test-fixtures")]

use riffdb_storage_api::StorageError;

use crate::store::RedbOperationalPorts;

impl RedbOperationalPorts {
    /// Test-fixture synchronization, kept for fixtures that call it: command
    /// locators and pending-outbox rows are redb tables complete with every
    /// commit (ADR-0420 and its Amendment 1), so nothing is ever awaited.
    #[doc(hidden)]
    pub fn wait_for_exact_locator_fixture_completion(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

impl crate::RedbSharedPorts {
    /// Synchronizes only a test fixture, using the same helper as its
    /// operational ports.
    #[doc(hidden)]
    pub fn wait_for_exact_locator_fixture_completion(&self) -> Result<(), StorageError> {
        self.operational()
            .wait_for_exact_locator_fixture_completion()
    }
}
