//! Typed storage capacity refusals (`ADR-0420` decision 8): overlay pressure
//! is retryable `Overloaded` (`RDB-CAPACITY-0101`), exhausted storage is
//! `StorageCapacityExhausted` (`RDB-CAPACITY-0102`). Neither surfaces as
//! `StorageUnavailable`, and each is reported once to the operator sink.

pub use riffdb_commit::StorageCapacityRefusal;
use riffdb_errors::PublicError;

/// Operator sink for storage capacity refusals. The server emits the
/// rate-limited `RDB-LOG-0311` event with its database alias; the reason is
/// the only value it receives.
pub trait StorageCapacityRefusalReporter: Send + Sync {
    /// Records one write refused for `reason`.
    fn refused(&self, reason: StorageCapacityRefusal);
}

/// The public refusal for `reason`.
#[must_use]
pub const fn storage_capacity_public_error(reason: StorageCapacityRefusal) -> PublicError {
    match reason {
        StorageCapacityRefusal::OverlayCeiling => PublicError::overloaded(),
        StorageCapacityRefusal::StorageExhausted => PublicError::storage_capacity_exhausted(),
    }
}

impl crate::service::RiffDbServiceInner {
    /// Reports a storage capacity refusal and returns its public error.
    pub(crate) fn storage_capacity_refusal(&self, reason: StorageCapacityRefusal) -> PublicError {
        if let Some(reporter) = &self.providers.storage_capacity_reporter {
            reporter.refused(reason);
        }
        storage_capacity_public_error(reason)
    }

    /// The storage capacity cause of a fenced coordinator: an uncertain write
    /// that failed for exhausted storage fenced it, so later work is refused
    /// for capacity and readiness stays up (`ADR-0420` decision 8).
    pub(crate) fn coordinator_capacity_fence(&self) -> Option<StorageCapacityRefusal> {
        self.executors.writer().ok()?.audit.storage_capacity_fence()
    }

    /// The storage capacity refusal behind a control-plane failure: storage
    /// refused it for capacity, or an uncertain write that failed for
    /// exhausted storage fenced the coordinator. Such a failure keeps its
    /// typed refusal and never fails readiness.
    pub(crate) fn control_plane_capacity_refusal(
        &self,
        kind: riffdb_commit::ControlPlaneExecutionErrorKind,
    ) -> Option<StorageCapacityRefusal> {
        match kind {
            riffdb_commit::ControlPlaneExecutionErrorKind::StorageCapacity(reason) => Some(reason),
            riffdb_commit::ControlPlaneExecutionErrorKind::OutcomeUnknown
            | riffdb_commit::ControlPlaneExecutionErrorKind::CoordinatorFenced => {
                self.coordinator_capacity_fence()
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use riffdb_errors::{ApplicationErrorCode, PublicErrorKind, RecoveryAction};

    use super::*;

    // req: TXN-042
    #[test]
    fn capacity_reasons_map_to_their_typed_codes_never_storage_unavailable() {
        let overload = storage_capacity_public_error(StorageCapacityRefusal::OverlayCeiling);
        assert_eq!(overload.kind(), PublicErrorKind::Overloaded);
        assert_eq!(overload.kind().recovery_action(), RecoveryAction::Retry);
        let exhausted = storage_capacity_public_error(StorageCapacityRefusal::StorageExhausted);
        assert_eq!(exhausted.kind(), PublicErrorKind::StorageCapacityExhausted);
        assert_eq!(
            exhausted.kind().recovery_action(),
            RecoveryAction::ContactOperator
        );
        let code = ApplicationErrorCode::from_public_kind(exhausted.kind());
        assert_eq!(code.as_str(), "RDB-CAPACITY-0102");
        assert_eq!(
            code.safe_message(),
            "database storage capacity is exhausted"
        );
        assert_eq!(code.category().as_str(), "capacity");
        assert_eq!(code.recovery_action().as_str(), "contact_operator");
        assert_eq!(
            code.fixes()
                .iter()
                .map(|fix| fix.as_str())
                .collect::<Vec<_>>(),
            ["free_storage_or_retain_less"]
        );
    }
}
