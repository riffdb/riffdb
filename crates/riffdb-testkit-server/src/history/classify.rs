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
//! Decision 16 also requires the table to say in which scenarios each kind
//! is expected ([`expectation`]). Some codes are expected nowhere, inside a
//! fault window too: an internal defect, a protocol violation, a command
//! execution failure, every other code whose recovery is to contact an
//! operator, and the request, query, and size refusals the workload never
//! provokes. Every other code is expected only for the operation, node role,
//! and scenario that provokes it; anywhere else it is unexpected.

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

/// Where the error table expects a typed error (ADR-0385 decision 16).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Expectation {
    /// Nowhere, inside a fault window too.
    Never,
    /// A write: the workload submits invalid input and reuses idempotency
    /// keys with another input on purpose.
    Write,
    /// A write or probe sent to a node other than its database's current
    /// primary (the node of the latest acknowledged write or accepted probe).
    NonPrimary,
    /// A write or probe after its database was fenced.
    Fenced,
    /// A causal or bounded read at a node other than the primary, during a
    /// recorded fault window plus the grace.
    LaggingRead,
    /// A read after the first recorded retention prune.
    Pruned,
    /// Any operation once a contract migration of its database is prepared.
    Migrating,
    /// Any operation after a restore or an accepted promotion of its
    /// database, which starts a new incarnation.
    Reincarnated,
    /// Any operation during a recorded fault window plus the grace.
    Fault,
}

/// The scenario a typed error is expected in; `None` for a code outside
/// the closed table.
#[must_use]
pub fn expectation(code: &str) -> Option<Expectation> {
    use ApplicationErrorCode as C;
    use Expectation as E;
    if code == NOT_SUBMITTED {
        return Some(E::Fault);
    }
    let code = registered(code)?;
    // A fenced primary refuses admission for good and asks for an operator;
    // a fence is the scenario that provokes it, so it alone of those codes
    // is expected, and only after a fence.
    if code == C::PrimaryFenced {
        return Some(E::Fenced);
    }
    if code.recovery_action() == ApplicationRecoveryAction::ContactOperator {
        return Some(E::Never);
    }
    Some(match code {
        C::InputInvalid | C::IdempotencyKeyReuse => E::Write,
        C::FollowerMode => E::NonPrimary,
        C::FreshnessUnsatisfied => E::LaggingRead,
        C::HistoryPruned | C::SnapshotRetired => E::Pruned,
        C::ContractMismatch | C::CursorInvalid | C::QueryUnavailable | C::ModuleUnavailable => {
            E::Migrating
        }
        C::HistoryIncarnationMismatch => E::Reincarnated,
        C::StorageUnavailable
        | C::OutcomeUnknown
        | C::OperationCancelled
        | C::DeadlineExceeded
        | C::Overloaded
        | C::ProjectionDiverged
        | C::AuthorizationDenied
        | C::CapabilityRevoked => E::Fault,
        C::InvalidRequest
        | C::QueryInvalid
        | C::ResponseTooLarge
        | C::ProjectedSourceRequired
        | C::InternalDefect
        | C::CommandExecutionFailed
        | C::ProtocolInvalid
        | C::PrimaryFenced
        | C::StorageCapacityExhausted => E::Never,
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
