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

use super::record::ResultClass;
use riffdb_errors::{APPLICATION_ERROR_CODES, ApplicationRecoveryAction};

/// The result class SPEC assigns to a typed error code, or `None` for a code
/// outside the closed table.
#[must_use]
pub fn class_of(code: &str) -> Option<ResultClass> {
    APPLICATION_ERROR_CODES
        .iter()
        .find(|candidate| candidate.as_str() == code)
        .map(|candidate| match candidate.recovery_action() {
            ApplicationRecoveryAction::ResolveWithSameIdempotencyKey => ResultClass::Unknown,
            _ => ResultClass::Failed,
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

/// Every (code, class) pair of the table, in registry order.
#[must_use]
pub fn table() -> Vec<(&'static str, ResultClass)> {
    APPLICATION_ERROR_CODES
        .iter()
        .map(|code| {
            (
                code.as_str(),
                class_of(code.as_str()).unwrap_or(ResultClass::Failed),
            )
        })
        .collect()
}
