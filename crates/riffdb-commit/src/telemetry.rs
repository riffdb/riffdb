//! Commit telemetry vocabulary owned by the observability leaf.

pub use riffdb_observability::{
    CommandPipelineStage, CommitCallTerminal, CommitCommandTerminal, CommitExecutionFailureKind,
    CommitGroupDispatchReason, CommitIdempotencyObservation, CommitTelemetry, CommitTelemetryEvent,
    CommitUncertaintyResolution, CommitUncertaintyStage, CompletionLanePhase, NoopCommitTelemetry,
    PreparedEpochRollbackReason,
};

impl From<crate::CommandExecutionErrorKind> for CommitExecutionFailureKind {
    fn from(kind: crate::CommandExecutionErrorKind) -> Self {
        match kind {
            crate::CommandExecutionErrorKind::AuthorizationDenied => Self::AuthorizationDenied,
            crate::CommandExecutionErrorKind::Cancelled => Self::Cancelled,
            crate::CommandExecutionErrorKind::DeadlineExceeded => Self::DeadlineExceeded,
            crate::CommandExecutionErrorKind::RetryBudgetExhausted
            | crate::CommandExecutionErrorKind::CommitCheckRejected
            | crate::CommandExecutionErrorKind::DuplicateTarget
            | crate::CommandExecutionErrorKind::RequestConflict
            | crate::CommandExecutionErrorKind::ResourceLimit
            | crate::CommandExecutionErrorKind::HiddenWorkCeiling
            | crate::CommandExecutionErrorKind::ContractMismatch { .. } => {
                Self::RetryBudgetExhausted
            }
            crate::CommandExecutionErrorKind::StorageUnavailable => Self::StorageUnavailable,
            // One label for both capacity refusals, as the service terminal.
            crate::CommandExecutionErrorKind::StorageCapacity(_) => Self::Overloaded,
            crate::CommandExecutionErrorKind::OutcomeUnknown => Self::OutcomeUnknown,
            crate::CommandExecutionErrorKind::RequestDefect
            | crate::CommandExecutionErrorKind::StorageCorruption(_)
            | crate::CommandExecutionErrorKind::InternalDefect => Self::InternalDefect,
            crate::CommandExecutionErrorKind::CoordinatorStopped => Self::CoordinatorStopped,
            crate::CommandExecutionErrorKind::CoordinatorFenced => Self::CoordinatorFenced,
            crate::CommandExecutionErrorKind::SagaStepSuperseded => Self::SagaStepSuperseded,
        }
    }
}
