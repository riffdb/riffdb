//! Immutable same-input command submissions and bounded retry state.

use std::error::Error;
use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
use riffdb_proto::MAX_PROTOCOL_NAME_BYTES;
use riffdb_proto::v1;
use riffdb_types::RequestId;

use crate::status::{
    ClientError, DetailsFreeStatus, OutcomeUnknown, ProtocolFailureKind, carries_uncertainty,
    is_retryable,
};

/// A caller-selected nonzero bound on total transport submissions.
///
/// RiffDB defines no default attempt count in the POC. Same-input recovery is
/// budgeted here; Overloaded retries apply bounded exponential backoff with
/// jitter (via a bounded async backoff) to avoid retry storms.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttemptBudget(NonZeroU32);

/// Base delay for Overloaded exponential backoff (doubles each retry).
const OVERLOADED_BACKOFF_BASE: Duration = Duration::from_millis(25);
/// Hard cap on Overloaded backoff delay.
const OVERLOADED_BACKOFF_CAP: Duration = Duration::from_millis(400);
/// Request deadline assumed for a channel the caller built itself. Channels
/// this crate builds record the deadline they were configured with.
pub(crate) const DEFAULT_REQUEST_DEADLINE: Duration = Duration::from_secs(30);

impl AttemptBudget {
    /// Constructs a total submission bound.
    #[must_use]
    pub const fn new(maximum_submissions: u32) -> Option<Self> {
        match NonZeroU32::new(maximum_submissions) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Returns the maximum number of transport submissions.
    #[must_use]
    pub const fn maximum_submissions(self) -> u32 {
        self.0.get()
    }
}

/// A safe local error while constructing an immutable command submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommandShapeError {
    /// The command name is empty or exceeds the protocol-name bound.
    InvalidCommandName,
    /// An explicitly selected contract version is zero.
    InvalidContractVersion,
    /// The command input is not a structurally valid record value.
    InvalidCommandInput,
}

impl fmt::Display for CommandShapeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidCommandName => "command name is invalid",
            Self::InvalidContractVersion => "contract version is invalid",
            Self::InvalidCommandInput => "command input is invalid",
        })
    }
}

impl Error for CommandShapeError {}

/// One immutable idempotent command used by every automatic retry attempt.
///
/// Generic transport code retains the opaque input byte-for-byte but cannot
/// identify or validate the contract field carrying an idempotency key.
/// Generated command modules bind their typed key to both execution input and
/// explicit outcome recovery. The server remains authoritative for schema and
/// idempotency validation.
#[derive(Clone, PartialEq)]
pub struct IdempotentCommand {
    command_name: String,
    expected_contract_version: Option<u64>,
    input: v1::Value,
    kind: CommandKind,
}

/// What a submission is, as far as uncertainty recovery is concerned. The
/// kind is fixed by the constructor that built the command and is never a
/// caller's choice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CommandKind {
    /// A contract command. After an uncertain submission the same request is
    /// offered to the server's input-bound recovery call.
    Contract,
    /// A kernel saga operation. It is keyed by its saga identity, stores no
    /// command outcome, and is resolved by reading or repeating the saga
    /// operation under that identity.
    SagaOperation,
}

impl fmt::Debug for IdempotentCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("IdempotentCommand([REDACTED])")
    }
}

impl IdempotentCommand {
    /// Constructs one immutable generic command submission.
    pub fn new(
        command_name: impl Into<String>,
        expected_contract_version: Option<u64>,
        input: v1::Value,
    ) -> Result<Self, CommandShapeError> {
        let command_name = command_name.into();
        if command_name.is_empty() || command_name.len() > MAX_PROTOCOL_NAME_BYTES {
            return Err(CommandShapeError::InvalidCommandName);
        }
        if expected_contract_version == Some(0) {
            return Err(CommandShapeError::InvalidContractVersion);
        }
        if riffdb_proto::validate_command_input_value(&input).is_err()
            || !matches!(input.kind.as_ref(), Some(v1::value::Kind::RecordValue(_)))
        {
            return Err(CommandShapeError::InvalidCommandInput);
        }
        Ok(Self {
            command_name,
            expected_contract_version,
            input,
            kind: CommandKind::Contract,
        })
    }

    /// Marks this submission as a kernel saga operation. Only the saga client
    /// builds one, from the reserved saga operation names.
    pub(crate) fn into_saga_operation(mut self) -> Self {
        self.kind = CommandKind::SagaOperation;
        self
    }

    /// Whether an uncertain submission of this command is offered to the
    /// server's recovery call.
    pub(crate) const fn stores_outcome(&self) -> bool {
        matches!(self.kind, CommandKind::Contract)
    }

    /// Borrows the exact command name reused by every attempt.
    #[must_use]
    pub fn command_name(&self) -> &str {
        &self.command_name
    }

    /// Returns the explicit contract version, when one was selected.
    #[must_use]
    pub const fn expected_contract_version(&self) -> Option<u64> {
        self.expected_contract_version
    }

    /// Borrows the exact input cloned for every attempt.
    #[must_use]
    pub const fn input(&self) -> &v1::Value {
        &self.input
    }

    pub(crate) fn request(&self, request_id: RequestId) -> v1::ExecuteCommandRequest {
        v1::ExecuteCommandRequest {
            request_id: request_id.into_bytes().to_vec(),
            command_name: self.command_name.clone(),
            expected_contract_version: self.expected_contract_version,
            input: Some(self.input.clone()),
        }
    }
}

pub(crate) struct RetryState {
    remaining_submissions: u32,
    unresolved_uncertainty: bool,
    /// Zero-based index of the next retry delay (after the first failure).
    overloaded_retry_index: u32,
    /// Per-request decorrelation seed from the request id's first 8 LE bytes.
    jitter_seed: u64,
}

impl RetryState {
    pub(crate) const fn new(budget: AttemptBudget) -> Self {
        Self {
            remaining_submissions: budget.maximum_submissions(),
            unresolved_uncertainty: false,
            overloaded_retry_index: 0,
            jitter_seed: 0,
        }
    }

    /// Seeds decorrelated jitter from the current attempt's request identity.
    pub(crate) fn note_request_id(&mut self, request_id: &RequestId) {
        let bytes = request_id.as_bytes();
        self.jitter_seed = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
    }

    pub(crate) fn begin_submission(&mut self) -> bool {
        let Some(remaining) = self.remaining_submissions.checked_sub(1) else {
            return false;
        };
        self.remaining_submissions = remaining;
        true
    }

    pub(crate) fn request_id_failure(
        &self,
        error: crate::IdentifierGenerationError,
    ) -> ClientError {
        if self.unresolved_uncertainty {
            ClientError::OutcomeUnknown(OutcomeUnknown)
        } else {
            ClientError::IdentifierGeneration(error)
        }
    }

    pub(crate) fn handle_failure(&mut self, error: ClientError) -> RetryDecision {
        self.unresolved_uncertainty |= carries_uncertainty(&error);
        if !is_retryable(&error) {
            return RetryDecision::Return(if self.unresolved_uncertainty {
                ClientError::OutcomeUnknown(OutcomeUnknown)
            } else {
                error
            });
        }
        if self.remaining_submissions > 0 {
            if requires_retry_backoff(&error) {
                let delay = overloaded_backoff(self.jitter_seed, self.overloaded_retry_index);
                self.overloaded_retry_index = self.overloaded_retry_index.saturating_add(1);
                return RetryDecision::RetryAfter(delay);
            }
            return RetryDecision::Retry;
        }
        if self.unresolved_uncertainty {
            RetryDecision::Return(ClientError::OutcomeUnknown(OutcomeUnknown))
        } else {
            RetryDecision::Return(error)
        }
    }
}

/// Runs one uncertainty recovery under its overall deadline.
///
/// `None` means the deadline elapsed first; the recovery future is dropped
/// and the outcome stays unknown. Kept beside the backoff so `client.rs`
/// holds no timer authority of its own.
pub(crate) async fn within_recovery_deadline<T>(
    deadline: Duration,
    recovery: impl Future<Output = T>,
) -> Option<T> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return tokio::time::timeout(deadline, recovery).await.ok();
    }
    Some(recovery.await)
}

/// Whether a failed recovery call is itself the definite answer for the
/// uncertain submission, rather than a reason the outcome stays unknown.
pub(crate) fn recovery_answer_is_definite(error: &ClientError) -> bool {
    match error {
        ClientError::Protocol(failure) => {
            failure.kind() == ProtocolFailureKind::OutcomeRecoveryUnsupported
        }
        ClientError::Public(error) => matches!(
            error.kind(),
            PublicErrorKind::IdempotencyKeyReuse | PublicErrorKind::CommandExecutionFailed
        ),
        ClientError::Application(error) => matches!(
            error.code(),
            ApplicationErrorCode::IdempotencyKeyReuse
                | ApplicationErrorCode::CommandExecutionFailed
        ),
        ClientError::DetailsFree(_)
        | ClientError::IdentifierGeneration(_)
        | ClientError::ConnectionFailure
        | ClientError::Tls(_)
        | ClientError::OutcomeUnknown(_) => false,
    }
}

/// Applies the Overloaded backoff delay without blocking the runtime thread.
///
/// Kept out of `client.rs` so architecture boundaries continue to forbid generic
/// retry sleep authority there. Uses `tokio::time` (already transitive via tonic).
pub(crate) async fn apply_overloaded_backoff(delay: Duration) {
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::time::sleep(delay).await;
    }
}

/// Bounded exponential backoff with decorrelated jitter for Overloaded retries.
///
/// Ladder is `min(cap, base * 2^index)` with cap 400 ms. Delay is drawn uniform
/// in `[capped/4, capped]` via splitmix64 over `(seed, index)` so concurrent
/// clients at the same retry index do not sleep identically. No process-global
/// RNG is used; the seed is the request id's first eight little-endian bytes.
#[must_use]
pub(crate) fn overloaded_backoff(jitter_seed: u64, retry_index: u32) -> Duration {
    let shift = retry_index.min(4);
    let base_ms = OVERLOADED_BACKOFF_BASE
        .as_millis()
        .saturating_mul(1u128 << shift);
    let capped_ms = base_ms.min(OVERLOADED_BACKOFF_CAP.as_millis());
    if capped_ms == 0 {
        return Duration::from_millis(0);
    }
    let floor_ms = (capped_ms / 4).max(1);
    let span = capped_ms.saturating_sub(floor_ms).saturating_add(1);
    let mixed = splitmix64(
        jitter_seed
            ^ 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(u64::from(retry_index.saturating_add(1))),
    );
    let offset = u128::from(mixed) % span;
    let ms = floor_ms.saturating_add(offset).min(capped_ms);
    Duration::from_millis(u64::try_from(ms).unwrap_or(u64::MAX))
}

/// Deterministic 64-bit mix used only for client Overloaded jitter.
const fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = value;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

pub(crate) const fn requires_retry_backoff(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::DetailsFree(DetailsFreeStatus::TransportUnavailable)
            | ClientError::ConnectionFailure
    ) || matches!(
        error,
        ClientError::Public(error)
            if matches!(
                error.kind(),
                PublicErrorKind::Overloaded | PublicErrorKind::StorageUnavailable
            )
    ) || matches!(
        error,
        ClientError::Application(error)
            if matches!(
                error.code(),
                ApplicationErrorCode::Overloaded | ApplicationErrorCode::StorageUnavailable
            )
    )
}

#[derive(Debug)]
pub(crate) enum RetryDecision {
    /// Immediate same-input resubmission (in-process concurrency retries).
    Retry,
    /// Transient transport/storage/overload unavailability: wait then resubmit.
    RetryAfter(Duration),
    Return(ClientError),
}

#[cfg(test)]
mod tests {
    use riffdb_errors::{PublicError, RecoveryAction};

    use super::*;

    fn record_input() -> v1::Value {
        v1::Value {
            kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord {
                fields: vec![v1::ValueField {
                    field_id: Some(1),
                    name: String::new(),
                    value: Some(v1::Value {
                        kind: Some(v1::value::Kind::StringValue("same-key".to_owned())),
                    }),
                }],
            })),
        }
    }

    // req: DRV-001
    #[test]
    fn a_recovery_that_outlives_its_deadline_is_abandoned() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("timer runtime");
        let abandoned = runtime.block_on(within_recovery_deadline(
            Duration::from_millis(10),
            std::future::pending::<()>(),
        ));
        assert_eq!(abandoned, None, "a recovery that never answers is bounded");
        let answered = runtime.block_on(within_recovery_deadline(Duration::from_secs(30), async {
            7_u8
        }));
        assert_eq!(answered, Some(7));
    }

    // req: DRV-001
    #[test]
    fn only_three_recovery_answers_are_definite() {
        use riffdb_errors::PublicError;

        for definite in [
            ClientError::Public(PublicError::idempotency_key_reuse()),
            ClientError::Protocol(crate::status::ProtocolFailure::new(
                ProtocolFailureKind::OutcomeRecoveryUnsupported,
            )),
        ] {
            assert!(recovery_answer_is_definite(&definite), "{definite:?}");
        }
        for unknown in [
            ClientError::Public(PublicError::outcome_unknown()),
            ClientError::Public(PublicError::authorization_denied()),
            ClientError::Public(PublicError::storage_unavailable()),
            ClientError::DetailsFree(DetailsFreeStatus::TransportUnavailable),
            ClientError::DetailsFree(DetailsFreeStatus::DeadlineExceeded),
            ClientError::ConnectionFailure,
            ClientError::Protocol(crate::status::ProtocolFailure::new(
                ProtocolFailureKind::InvalidInboundMessage,
            )),
            ClientError::OutcomeUnknown(OutcomeUnknown),
        ] {
            assert!(!recovery_answer_is_definite(&unknown), "{unknown:?}");
        }
    }

    #[test]
    fn every_request_changes_only_the_outer_request_id() {
        let command =
            IdempotentCommand::new("CreateBudget", Some(7), record_input()).expect("command");
        let first_id = RequestId::from_unix_milliseconds_and_random(1, [1; 10]).expect("ID");
        let second_id = RequestId::from_unix_milliseconds_and_random(2, [2; 10]).expect("ID");
        let first = command.request(first_id);
        let second = command.request(second_id);

        assert_ne!(first.request_id, second.request_id);
        assert_eq!(first.command_name, second.command_name);
        assert_eq!(
            first.expected_contract_version,
            second.expected_contract_version
        );
        assert_eq!(first.input, second.input);
    }

    #[test]
    fn transport_uncertainty_exhaustion_is_explicit_outcome_unknown() {
        let mut state = RetryState::new(AttemptBudget::new(2).expect("budget"));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::DetailsFree(
                DetailsFreeStatus::TransportUnavailable
            )),
            RetryDecision::RetryAfter(delay) if !delay.is_zero()
        ));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::DetailsFree(
                DetailsFreeStatus::TransportUnavailable
            )),
            RetryDecision::Return(ClientError::OutcomeUnknown(_))
        ));
    }

    #[test]
    fn exhausted_known_retry_error_preserves_the_checked_public_error() {
        let error = PublicError::concurrency_deadline_exceeded();
        assert_eq!(error.recovery_action(), RecoveryAction::Retry);
        let mut state = RetryState::new(AttemptBudget::new(1).expect("budget"));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::Public(error)),
            RetryDecision::Return(ClientError::Public(returned))
                if returned == PublicError::concurrency_deadline_exceeded()
        ));
    }

    #[test]
    fn identifier_failure_after_uncertainty_does_not_hide_possible_commit() {
        let mut state = RetryState::new(AttemptBudget::new(2).expect("budget"));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::DetailsFree(
                DetailsFreeStatus::TransportUnavailable
            )),
            RetryDecision::RetryAfter(delay) if !delay.is_zero()
        ));
        assert!(state.begin_submission());
        assert!(matches!(
            state.request_id_failure(crate::IdentifierGenerationError::EntropyUnavailable),
            ClientError::OutcomeUnknown(_)
        ));
    }

    #[test]
    fn later_terminal_error_does_not_hide_an_earlier_uncertain_submission() {
        let mut state = RetryState::new(AttemptBudget::new(2).expect("budget"));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::DetailsFree(
                DetailsFreeStatus::TransportUnavailable
            )),
            RetryDecision::RetryAfter(delay) if !delay.is_zero()
        ));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::Public(PublicError::authorization_denied())),
            RetryDecision::Return(ClientError::OutcomeUnknown(_))
        ));
    }

    // req: DRV-019
    #[test]
    fn storage_and_transport_unavailable_retries_use_bounded_backoff() {
        let mut state = RetryState::new(AttemptBudget::new(3).expect("budget"));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::Public(PublicError::storage_unavailable())),
            RetryDecision::RetryAfter(delay) if !delay.is_zero() && delay <= OVERLOADED_BACKOFF_CAP
        ));
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::DetailsFree(
                DetailsFreeStatus::TransportUnavailable
            )),
            RetryDecision::RetryAfter(delay) if !delay.is_zero() && delay <= OVERLOADED_BACKOFF_CAP
        ));
    }

    #[test]
    fn overloaded_retry_uses_bounded_backoff_within_attempt_budget() {
        let mut state = RetryState::new(AttemptBudget::new(3).expect("budget"));
        assert!(state.begin_submission());
        let first = state.handle_failure(ClientError::Public(PublicError::overloaded()));
        assert!(matches!(first, RetryDecision::RetryAfter(delay) if !delay.is_zero()));
        assert!(state.begin_submission());
        let second = state.handle_failure(ClientError::Public(PublicError::overloaded()));
        match (first, second) {
            (RetryDecision::RetryAfter(a), RetryDecision::RetryAfter(b)) => {
                assert!(b.as_millis() >= a.as_millis() / 2, "backoff stays bounded");
                assert!(b <= OVERLOADED_BACKOFF_CAP);
            }
            other => panic!("expected RetryAfter pair, got {other:?}"),
        }
        assert!(state.begin_submission());
        assert!(matches!(
            state.handle_failure(ClientError::Public(PublicError::overloaded())),
            RetryDecision::Return(ClientError::Public(error))
                if error.kind() == riffdb_errors::PublicErrorKind::Overloaded
        ));
    }

    #[test]
    fn overloaded_backoff_is_capped_and_deterministic_for_seed_and_index() {
        let a = overloaded_backoff(0xA1B2_C3D4_E5F6_7788, 0);
        let b = overloaded_backoff(0xA1B2_C3D4_E5F6_7788, 0);
        assert_eq!(a, b);
        let capped = overloaded_backoff(0x1111_2222_3333_4444, 10);
        assert!(capped <= OVERLOADED_BACKOFF_CAP);
        assert!(capped.as_millis() * 4 >= OVERLOADED_BACKOFF_CAP.as_millis());
    }

    #[test]
    fn overloaded_backoff_floor_is_at_least_one_quarter_of_cap() {
        for index in 0..8 {
            let delay = overloaded_backoff(0xDEAD_BEEF_CAFE_F00D, index);
            let shift = index.min(4);
            let base_ms = OVERLOADED_BACKOFF_BASE
                .as_millis()
                .saturating_mul(1u128 << shift);
            let capped_ms = base_ms.min(OVERLOADED_BACKOFF_CAP.as_millis());
            let floor_ms = (capped_ms / 4).max(1);
            assert!(delay.as_millis() >= floor_ms);
            assert!(delay.as_millis() <= capped_ms);
        }
    }

    #[test]
    fn overloaded_backoff_diverges_across_seeds_at_same_index() {
        let left = overloaded_backoff(1, 2);
        let right = overloaded_backoff(2, 2);
        assert_ne!(left, right);
    }
}
