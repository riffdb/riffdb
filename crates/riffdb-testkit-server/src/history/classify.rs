//! The closed result-class table, derived from SPEC's commit-state semantics.
//!
//! SPEC section 7.6 separates an execution failure, which never commits, from
//! client uncertainty, which the caller resolves with the same idempotency key.
//! The public error registry (`riffdb-errors`, ADR-0040) is the one owner of
//! that classification: a code whose recovery action is
//! `ResolveWithSameIdempotencyKey` is uncertainty, and every other code is an
//! execution failure. The table is computed from the registry, never written
//! by the harness, so a recorder that labels an error otherwise is a
//! misclassified error, and a code outside the registry is untyped.
//!
//! One code is the recorder's own: [`NOT_SUBMITTED`], a client failure that
//! provably happened before any request byte could reach a server, which is
//! `failed` because nothing was submitted.
//!
//! Decision 16 also requires every error to be expected. Outside an observed
//! fault window (plus the 60-second retry grace), only the refusals the
//! workload provokes on purpose are expected: invalid input, an execution
//! failure, a reused idempotency key, follower and fencing refusals, a pruned
//! history, an unsatisfied freshness floor, a revoked or denied capability,
//! a stale contract or cursor, and a retired snapshot. Storage, uncertainty,
//! deadline, capacity, cancellation, protocol, and internal errors are not.

use super::record::ResultClass;
use riffdb_errors::{APPLICATION_ERROR_CODES, ApplicationErrorCode, ApplicationRecoveryAction};

/// The recorder's code for a client failure before submission: TLS
/// configuration, trust root, or handshake, or request identity generation.
pub const NOT_SUBMITTED: &str = "client.not_submitted";

/// The result class SPEC assigns to a typed error code, or `None` for a code
/// outside the closed table.
#[must_use]
pub fn class_of(code: &str) -> Option<ResultClass> {
    if code == NOT_SUBMITTED {
        return Some(ResultClass::Failed);
    }
    registered(code).map(|candidate| match candidate.recovery_action() {
        ApplicationRecoveryAction::ResolveWithSameIdempotencyKey => ResultClass::Unknown,
        _ => ResultClass::Failed,
    })
}

fn registered(code: &str) -> Option<ApplicationErrorCode> {
    APPLICATION_ERROR_CODES
        .iter()
        .copied()
        .find(|candidate| candidate.as_str() == code)
}

/// Whether a typed error is expected in a fault-free window.
#[must_use]
pub fn expected_without_fault(code: &str) -> bool {
    use ApplicationErrorCode as C;
    registered(code).is_some_and(|code| {
        matches!(
            code,
            C::InputInvalid
                | C::CommandExecutionFailed
                | C::IdempotencyKeyReuse
                | C::FollowerMode
                | C::PrimaryFenced
                | C::HistoryPruned
                | C::FreshnessUnsatisfied
                | C::AuthorizationDenied
                | C::CapabilityRevoked
                | C::ContractMismatch
                | C::CursorInvalid
                | C::SnapshotRetired
        )
    })
}

/// The code a reused idempotency key with different input must be refused
/// with (SPEC `OUT-002`).
#[must_use]
pub fn idempotency_reuse_code() -> &'static str {
    riffdb_errors::ApplicationErrorCode::IdempotencyKeyReuse.as_str()
}

/// The code a follower refuses a write with.
#[must_use]
pub fn follower_mode_code() -> &'static str {
    riffdb_errors::ApplicationErrorCode::FollowerMode.as_str()
}

/// The code a replication stream below the retention watermark is refused with.
#[must_use]
pub fn history_pruned_code() -> &'static str {
    riffdb_errors::ApplicationErrorCode::HistoryPruned.as_str()
}

/// Every (code, class) pair of the table, in registry order, then the
/// recorder's own code.
#[must_use]
pub fn table() -> Vec<(&'static str, ResultClass)> {
    APPLICATION_ERROR_CODES
        .iter()
        .map(|code| code.as_str())
        .chain([NOT_SUBMITTED])
        .map(|code| (code, class_of(code).unwrap_or(ResultClass::Failed)))
        .collect()
}
