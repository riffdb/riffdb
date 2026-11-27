use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use riffdb_storage_api::{StorageError, StorageErrorKind};

use crate::error::storage_error;

/// Closed external-maintenance durability boundaries for process recovery tests.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedbMaintenanceFailpoint {
    /// Before a complete replacement receipt file is synchronized.
    BeforeReceiptFileSync,
    /// After replacement bytes are synchronized but before atomic rename.
    AfterReceiptFileSync,
    /// Immediately before the receipt rename.
    BeforeReceiptRename,
    /// After receipt rename but before parent-directory synchronization.
    AfterReceiptRename,
    /// After the receipt and its directory entry are synchronized.
    AfterReceiptParentSync,
    /// After one immutable named backup is durably published.
    AfterNamedBackupPublication,
    /// Immediately before a checked backup is renamed into retire staging.
    BeforeRetirementPublication,
    /// After retire rename but before either parent directory is synchronized.
    AfterRetirementPublication,
    /// After the named-backup parent is synchronized following retire rename.
    AfterRetirementNamedParentSync,
    /// After both parents make retire staging durably discoverable.
    AfterRetirementStageParentSync,
    /// After the retired database artifact is removed.
    AfterRetirementDatabaseDelete,
    /// After the retired format marker is removed.
    AfterRetirementFormatDelete,
    /// After the retired journal artifact is removed.
    AfterRetirementJournalDelete,
    /// After the retired manifest is removed.
    AfterRetirementManifestDelete,
    /// After the empty retire-stage directory is removed, before parent sync.
    AfterRetirementStageDelete,
    /// After retirement deletion and its parent entry are synchronized.
    AfterRetirementDeleteParentSync,
    /// After a private staged restore is complete and checksum-validated.
    AfterStagedMaterialization,
    /// After receipt durable `published_history_incarnation` write, before the
    /// staged META stamp (C2 option-b crash window).
    BetweenReceiptWriteAndStagedStamp,
    /// Before the configured database file is atomically replaced.
    BeforeTargetPublication,
    /// After a restore removes the replaced target's v2 marker, before it
    /// publishes the restored database.
    AfterTargetMarkerRemoval,
    /// After configured database replacement but before parent synchronization.
    AfterTargetPublication,
    /// After the configured database file and parent directory are synchronized.
    AfterTargetParentSync,
    /// After a contract migration stage's v2 marker replaces the target's,
    /// before the stage's own fence is removed.
    AfterStageMarkerPublication,
    /// After the owned rename and before directory synchronization.
    NativeTransferPrimaryRename,
    /// After synchronizing the source directory of the owned move.
    NativeTransferPrimarySourceSync,
    /// After synchronizing both directories of the owned move.
    NativeTransferPrimaryTargetSync,
    /// After the owned rename and before directory synchronization.
    NativeTransferJournalRename,
    /// After synchronizing the source directory of the owned move.
    NativeTransferJournalSourceSync,
    /// After synchronizing both directories of the owned move.
    NativeTransferJournalTargetSync,
    /// After the owned rename and before directory synchronization.
    NativeTransferFormatMarkerRename,
    /// After synchronizing the source directory of the owned move.
    NativeTransferFormatMarkerSourceSync,
    /// After synchronizing both directories of the owned move.
    NativeTransferFormatMarkerTargetSync,
    /// After the owned rename and before directory synchronization.
    NativePublishPrimaryRename,
    /// After synchronizing the source directory of the owned move.
    NativePublishPrimarySourceSync,
    /// After synchronizing both directories of the owned move.
    NativePublishPrimaryTargetSync,
    /// After the owned rename and before directory synchronization.
    NativePublishJournalRename,
    /// After synchronizing the source directory of the owned move.
    NativePublishJournalSourceSync,
    /// After synchronizing both directories of the owned move.
    NativePublishJournalTargetSync,
    /// After the owned rename and before directory synchronization.
    NativePublishFormatMarkerRename,
    /// After synchronizing the source directory of the owned move.
    NativePublishFormatMarkerSourceSync,
    /// After synchronizing both directories of the owned move.
    NativePublishFormatMarkerTargetSync,
    /// After all three transferred artifacts pass original-seal readback.
    NativeTransferReadback,
    /// After durable StartupConsumed, before native engine open or mutation.
    BeforeNativeStartupOpen,
    /// After durable Succeeded, immediately before matching intent removal.
    BeforeNativeIntentRemoval,
    /// After matching intent removal, before receipts-directory synchronization.
    AfterNativeIntentRemoval,
    /// After intent removal and receipts-directory synchronization.
    AfterNativeIntentDirectorySync,
    BeforeRetiredLedgerJoin,
    AfterAcknowledgementRename,
}

/// One redaction-safe observation from a maintenance test controller.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RedbMaintenanceTestEvent {
    failpoint: RedbMaintenanceFailpoint,
}

impl RedbMaintenanceTestEvent {
    /// Returns the fixed boundary that was observed.
    #[must_use]
    pub const fn failpoint(self) -> RedbMaintenanceFailpoint {
        self.failpoint
    }
}

/// Closed one-shot maintenance failure controller.
///
/// Production construction installs no controller. This type admits no
/// callbacks, filesystem text, payloads, or application data.
#[doc(hidden)]
#[derive(Clone)]
pub struct RedbMaintenanceTestController {
    inner: Arc<ControllerInner>,
}

struct ControllerInner {
    armed: RedbMaintenanceFailpoint,
    action: FailpointAction,
    fired: AtomicBool,
    events: Mutex<Vec<RedbMaintenanceTestEvent>>,
}

#[derive(Clone, Copy)]
enum FailpointAction {
    Return,
    AbortProcess,
}

impl RedbMaintenanceTestController {
    /// Returns a typed failure once at the selected closed boundary.
    #[must_use]
    pub fn return_at(failpoint: RedbMaintenanceFailpoint) -> Self {
        Self::new(failpoint, FailpointAction::Return)
    }

    /// Aborts a child process once at the selected closed boundary.
    #[must_use]
    pub fn abort_at(failpoint: RedbMaintenanceFailpoint) -> Self {
        Self::new(failpoint, FailpointAction::AbortProcess)
    }

    /// Returns the bounded redaction-safe boundary history.
    #[must_use]
    pub fn events(&self) -> Vec<RedbMaintenanceTestEvent> {
        self.inner
            .events
            .lock()
            .map_or_else(|_| Vec::new(), |events| events.clone())
    }

    fn new(failpoint: RedbMaintenanceFailpoint, action: FailpointAction) -> Self {
        Self {
            inner: Arc::new(ControllerInner {
                armed: failpoint,
                action,
                fired: AtomicBool::new(false),
                events: Mutex::new(Vec::new()),
            }),
        }
    }

    pub(crate) fn hit(
        &self,
        failpoint: RedbMaintenanceFailpoint,
        publication_may_be_durable: bool,
    ) -> Result<(), StorageError> {
        if let Ok(mut events) = self.inner.events.lock()
            && events.len() < 32
        {
            events.push(RedbMaintenanceTestEvent { failpoint });
        }
        if self.inner.armed != failpoint || self.inner.fired.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        match self.inner.action {
            FailpointAction::Return => Err(storage_error(if publication_may_be_durable {
                StorageErrorKind::CommitStatusUnknown
            } else {
                StorageErrorKind::Unavailable
            })),
            FailpointAction::AbortProcess => crate::hooks::abort_without_core_dump(),
        }
    }
}

pub(crate) fn native_move_failpoints(
    kind: crate::maintenance::ArtifactKind,
    published: bool,
) -> [RedbMaintenanceFailpoint; 3] {
    use crate::maintenance::ArtifactKind;
    use RedbMaintenanceFailpoint::*;
    match (kind, published) {
        (ArtifactKind::Primary, false) => [
            NativeTransferPrimaryRename,
            NativeTransferPrimarySourceSync,
            NativeTransferPrimaryTargetSync,
        ],
        (ArtifactKind::Journal, false) => [
            NativeTransferJournalRename,
            NativeTransferJournalSourceSync,
            NativeTransferJournalTargetSync,
        ],
        (ArtifactKind::FormatMarker, false) => [
            NativeTransferFormatMarkerRename,
            NativeTransferFormatMarkerSourceSync,
            NativeTransferFormatMarkerTargetSync,
        ],
        (ArtifactKind::Primary, true) => [
            NativePublishPrimaryRename,
            NativePublishPrimarySourceSync,
            NativePublishPrimaryTargetSync,
        ],
        (ArtifactKind::Journal, true) => [
            NativePublishJournalRename,
            NativePublishJournalSourceSync,
            NativePublishJournalTargetSync,
        ],
        (ArtifactKind::FormatMarker, true) => [
            NativePublishFormatMarkerRename,
            NativePublishFormatMarkerSourceSync,
            NativePublishFormatMarkerTargetSync,
        ],
    }
}
