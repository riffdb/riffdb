//! Private external receipt and offline staged-publication mechanics.

mod archive_backup;
mod archive_pitr;
mod archive_repository;
pub use archive_backup::RedbVerifiedArchiveBackup;
pub use archive_pitr::{
    ArchiveFrameSummaryV1, ArchivePitrResolutionError, ArchivePitrResolutionV1,
};
#[cfg(test)]
mod archive_backup_tests;
#[cfg(test)]
mod archive_repository_tests;
pub use archive_repository::{RedbArchiveFrames, RedbArchiveRepository};
mod bootstrap_materialize;
mod bootstrap_receiver_repository;
mod bootstrap_repository;
pub use bootstrap_receiver_repository::RedbBootstrapReceiverRepository;
mod bootstrap_custody;
mod bootstrap_source;
pub use bootstrap_custody::RedbBootstrapCustodyRead;
pub use bootstrap_materialize::{
    RedbBootstrapCandidate, RedbBootstrapCatalogSession, RedbBootstrapMaterializer,
    RedbPublishedBootstrapCandidate, RedbValidatedBootstrapCandidate,
};
pub use bootstrap_repository::RedbBootstrapRepository;
#[cfg(test)]
mod bootstrap_materialize_tests;
mod bootstrap_stage;
pub use bootstrap_source::{
    RedbBootstrapSourceBuild, RedbFollowerAcknowledgementPreparation, RedbHeldBootstrapSource,
};
mod codec;
#[cfg(test)]
mod promotion_receipt_tests;
pub use bootstrap_stage::{
    RedbBootstrapMaterializationInput, RedbBootstrapStage, RedbBootstrapVerification,
    RedbVerifiedBootstrapTransfer,
};
#[cfg(test)]
mod bootstrap_stage_tests;
mod failpoint;
mod follower_columnar_scratch;
pub use follower_columnar_scratch::{RedbFollowerColumnarBuild, RedbFollowerColumnarScratch};
#[cfg(test)]
mod follower_columnar_scratch_tests;
mod follower_namespace;
mod path_guard;
pub(crate) use path_guard::PinnedDirectory;
mod physical_scrub;
mod restore_custody;
pub(crate) use follower_namespace::FollowerNamespace;
pub(crate) use physical_scrub::PhysicalScrubCopy;
#[cfg(test)]
pub(crate) use restore_custody::tests::probe as probe_restore_custody;
pub(crate) use restore_custody::{
    NativeRestorePreparationGeneration, NativeRestoreValidatedGeneration, RestoreCustody,
    RestoreEngineBackend, RestoreIntegrityBinding,
};
mod staged;
mod store;
#[cfg(feature = "test-fixtures")]
pub(crate) use store::rebind_receipt_loss_acknowledgement;
#[cfg(unix)]
pub use store::{
    SourceMaintenanceAccessV1, SourceOfflineStorageSlotV1, SourceOrdinaryMaintenanceV1,
    SourceOwnedOperationV1, SourceReturnedStorageV1, SourceStorageReturnFailureV1,
};

#[doc(hidden)]
pub use failpoint::{
    RedbMaintenanceFailpoint, RedbMaintenanceTestController, RedbMaintenanceTestEvent,
};
pub(crate) use staged::PrivateArchiveValidationBinding;
pub use staged::{
    RedbArchiveProjectionRebuild, RedbArchiveRestoreStage, RedbPreparedArchiveRestore,
    RedbPrivateArchiveRestoreCandidate, RedbReplayedArchiveRestore, RedbSealedArchiveRestore,
    RedbSealedStagedRestore, RedbStagedRestore, RedbValidatedPrivateArchiveRestore,
};
pub(crate) use store::{IntakeCustody, PromotionValidationBinding};
mod retained_publication;
pub use store::{
    CONVERSION_HYDRATION_MARGIN_PERCENT, ConversionArchiveV1, ConversionCatalogV1,
    ConversionDryRunRefusalV1, ConversionIntakeRefusalV1, ConversionIntakeV1,
    ConversionMarkerInventoryV1, ConversionOriginalMarkerV1, ConversionPredecessorV1,
    ConversionStoreV1, ConvertedRecordsV1, DEFAULT_ONLINE_STAGE_COPY_CHUNK_BYTES,
    RedbMaintenanceOperationEvidence, RedbMaintenanceReconciliation, RedbMaintenanceStorage,
    RedbMigrationDiskReservation, conversion_dry_run_required_bytes, conversion_v1_fence_marker,
    conversion_v2_marker,
};
pub use store::{
    PreparedPromotionConversionV1, PromotionDiscoveryV1, PromotionReceiptFindingV1,
    PromotionReceiptLossAcknowledgementFailureV1, PromotionReceiptLossAcknowledgementModeV1,
    PromotionReceiptLossAcknowledgementV1, PromotionRetirementOutcomeV1,
    ReadyPromotionConversionV1, RetiredPromotionJoinV1, RetiredPromotionReceiptV1,
    RetiredPromotionV1, ValidatedPromotionSourceV1,
};

#[cfg(feature = "test-fixtures")]
pub(crate) fn encode_migration_receipt_fixture(
    receipt: &riffdb_storage_api::ContractMigrationReceiptV1,
) -> Result<Vec<u8>, riffdb_storage_api::StorageError> {
    codec::encode_migration_receipt(receipt)
}

#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn validate_maintenance_receipt_fixture(
    encoded: &[u8],
) -> Result<(), riffdb_storage_api::StorageError> {
    codec::decode_receipt(encoded).map(drop)
}

#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub fn validate_migration_receipt_fixture(
    encoded: &[u8],
) -> Result<(), riffdb_storage_api::StorageError> {
    codec::decode_migration_receipt(encoded).map(drop)
}

pub(crate) use restore_custody::ClosedPublicationCustody;

pub(crate) use codec::publication_intent::{ArtifactKind, ArtifactSeal, PublicationIntent};

pub(crate) use failpoint::native_move_failpoints;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) use store::{ConfiguredDerivedBindingV1, ConfiguredDerivedContinuationV1};

#[cfg(any(test, feature = "projection-source-driver"))]
mod source_staging_disk;

#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) use source_staging_disk::{SourceOwnedStagingBackend, SourceStagingDiskJob};

#[cfg(all(test, feature = "projection-source-driver"))]
pub(crate) use source_staging_disk::SourceStageEvaluationError;
#[cfg(any(test, feature = "projection-source-driver"))]
pub(crate) use source_staging_disk::{
    SourceFrozenStage, SourceStageCursor, SourceStageMap, SourceStageUpdate, SourceStagedRow,
};
