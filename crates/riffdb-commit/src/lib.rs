#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

//! Coordinator-owned semantic ports and orchestration values for RiffDB.
//!
//! This crate owns consumer interfaces for authoritative orchestration. It does
//! not provide operating-system clock or identifier sources, expose a storage
//! mutation handle, or define a transport-facing service API.

mod audit;
mod audit_executor;
mod clock;
mod command_admission;
mod command_attempt;
mod command_execution;
mod command_execution_failure;
mod command_index;
mod command_observation_policy;
mod command_preparation;
mod command_records;
mod command_selection_policy;
mod command_validation;
mod contextual_cause;
mod control_authority;
mod control_plane;
mod control_registration;
mod control_release_gate;
mod coordinator_time;
mod idempotency_inspection;
mod initialization;
mod migration;
mod notification;
mod outcome;
mod primary_admission_gate;
mod provenance;
mod read_only_execution;
mod read_only_preparation;
pub mod seam_ports;
#[cfg(feature = "test-fixtures")]
mod selection_test_probe;
mod service_values;
mod shared_pool;
mod telemetry;
#[cfg(test)]
mod test_support;
mod writer_census;

pub use audit::{AdministrationAuditInputView, BootstrapCompoundAuditProof};
pub use audit_executor::{
    AdministrationAuditAdmissionError, AdministrationAuditCapacityPermit,
    AdministrationAuditExecutionError, AdministrationAuditExecutor, AdministrationAuditReceipt,
    AuditAdmissionDeadline, CapabilityBootstrapReceipt, CapabilityBootstrapTerminalReceipt,
    CapabilityCreateReceipt, CapabilityRevokeReceipt, CatalogDeploymentReceipt,
    CommandExecutionAdmissionError, CommandExecutionCapacityPermit, CommandExecutionReceipt,
    CommandExecutor, CommandIdempotencyInspector, ControlAcceptedLossPermissionReceipt,
    ControlHandoffReceipt, ControlPlaneExecutionAdmissionError,
    ControlPlaneExecutionCapacityPermit, ControlPlaneExecutor, ControlRegistrationReceipt,
    ControlSuffixDiscardReceipt, CoordinatorCutoverSealHandle, CoordinatorFenceHandle,
    CoordinatorLifecycleState, CoordinatorShutdownError, CoordinatorStartError,
    CoordinatorWorkloadCapacity, EpochStepReceipt, FollowerAcknowledgementReceipt,
    PrimaryFenceReceipt, QueryModuleDeploymentReceipt, ReactiveModulePublicationReceipt,
    ReadOnlyExecutionReceipt, ReplicationAdministrationReceipt,
    ReplicationRegistrationMaintenanceReceipt, RunningCommandCoordinator,
    prepare_write_ahead_audit_intent,
};
pub use clock::{
    AdministrationClock, AdministrationClockError, AdmissionClock, AdmissionClockError,
};
pub use command_execution::{
    CommandExecutionError, CommandExecutionErrorKind, CommandExecutionResult,
    CoordinatorDurability, ExecutionFailedOutcome,
};
pub use command_preparation::{
    CommandCancellationHandle, CommandExecutionPreparation, CommandExecutionPreparationError,
    CommandRequestControl, PostEvaluationAuthorizationError, PostEvaluationCommandAuthorizer,
    queued_preparation_units,
};
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use control_authority::seam_neg_controls as seam_commit_neg_controls;
pub use control_authority::{
    AdmissionAuthorityCell, AdmissionRefusal, AdmittedEpoch, AuthorityInstant, AuthorityWriter,
    BoottimeLeaseClock, ControlAdmission, ControlLeaseClock, ControlVoteCell,
    LeaseClockUnavailable, MonotonicLeaseClock, SuspendingClockSource,
};
pub use control_plane::primary_fence::{
    PrimaryFenceExecutionResult, PrimaryFenceOutcome, PrimaryFenceRefusal,
    PrimaryFenceResultReceipt,
};
pub use control_plane::{
    ActivatedCatalog, ActivatedQueryModule, CapabilityBootstrapCompletion,
    CapabilityBootstrapExecutionResult, CapabilityBootstrapOutcome, CapabilityBootstrapPreparation,
    CapabilityBootstrapTerminalPreparation, CapabilityCreateExecutionResult,
    CapabilityCreateOutcome, CapabilityCreatePreparation, CapabilityIdentity,
    CapabilityRevokeExecutionResult, CapabilityRevokeOutcome, CapabilityRevokePreparation,
    CapabilityTransition, CatalogDeploymentOutcome, CatalogDeploymentPreparation,
    CatalogDeploymentResult, ControlPlaneExecutionError, ControlPlaneExecutionErrorKind,
    ControlPlanePreparationError, ControlPlaneTerminalAudit, PublishedReactiveModule,
    QueryModuleDeploymentOutcome, QueryModuleDeploymentPreparation, QueryModuleDeploymentResult,
    ReactiveModulePublicationExecutionResult, ReactiveModulePublicationOutcome,
    ReactiveModulePublicationPreparation, ReplicationAdministrationExecutionResult,
    ReplicationAdministrationOutcome, ReplicationAdministrationRefusal,
    ReplicationAdministrationResultReceipt,
};
pub use control_registration::{
    CONTROL_PLANE_PRINCIPAL, ControlAcceptedLossPermissionIntent, ControlHandoffIntent,
    ControlRegistrationAuthority, ControlRegistrationIntent, ControlSuffixDiscardIntent,
};
pub use control_release_gate::{
    ControlConfirmationRound, ControlReleaseGate, ControlReleaseRefusal,
    MAX_CONTROL_RELEASE_WAITERS,
};
#[doc(hidden)]
pub use coordinator_time::CoordinatorMonotonicClock;
pub use idempotency_inspection::{
    CommandIdempotencyConfirmationError, CommandIdempotencyInspectionError,
    CommandIdempotencyInspectionErrorKind, CommandIdempotencyInspectionRequest,
    CommandIdempotencyPlanSelection, InspectedCommandIdempotency, recovery_canonical_input_hash,
};
pub use initialization::{
    DatabaseInitializationCompletion, DatabaseInitializationDecision,
    DatabaseInitializationExecutor, DatabaseInitializationPermit, InitializedDatabase,
};
pub use migration::{
    MigrationApplyReport, MigrationBackfillStepOutcome, MigrationCheckReport, MigrationCoordinator,
    MigrationDeltaCatchUpApplier, MigrationDeltaCatchUpTracker, MigrationDeltaStepOutcome,
    MigrationProjectionBuildObservation, MigrationProjectionBuildPort, MigrationProjectionError,
};
pub use notification::{ApplicationCommitNotificationError, ApplicationCommitNotificationSink};
pub use outcome::{CommittedOutcome, CommittedOutcomeDisposition, CommittedOutcomeDurabilityError};
pub use provenance::{ProvenanceIdSource, ProvenanceIdSourceError};
pub use read_only_execution::{ReadOnlyExecuted, ReadOnlyExecutionResult};
pub use read_only_preparation::{ReadOnlyExecutionPreparation, ReadOnlyExecutionPreparationError};
/// The closed reason of [`CommandExecutionErrorKind::StorageCapacity`].
pub use riffdb_storage_api::StorageCapacityRefusal;
pub use service_values::{ServiceUuidV7Source, ServiceUuidV7SourceError};
pub use telemetry::{
    CommandPipelineStage, CommitCallTerminal, CommitCommandTerminal, CommitExecutionFailureKind,
    CommitGroupDispatchReason, CommitIdempotencyObservation, CommitTelemetry, CommitTelemetryEvent,
    CommitUncertaintyResolution, CommitUncertaintyStage, CompletionLanePhase, NoopCommitTelemetry,
    PreparedEpochRollbackReason,
};
#[doc(hidden)]
pub use writer_census::{
    WRITER_BATCH_STAGE_LABELS_V1, WRITER_BATCH_WINDOW_COUNT_V1, WRITER_BATCH_WINDOW_WIDTH_V1,
    WriterBatchCensusV1, WriterBatchWindowV1, format_writer_batch_stages_v1_line,
    writer_batch_stage_census_v1,
};

#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use command_observation_policy::changed_observation_rechecks_for_test;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub use selection_test_probe::{
    install_mutate_any_acquisition_probe_for_test, stage_before_next_selection_commit_for_test,
    take_before_selection_commit_result_for_test,
};
#[doc(hidden)]
pub mod source_checkpoint;
