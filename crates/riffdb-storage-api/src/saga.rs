//! Authoritative saga coordination storage contract (`ADR-0334`).

pub use riffdb_types::{
    CommittedSagaStepRecordV1, MAX_SAGA_INPUT_BYTES_V1, MAX_SAGA_RETAINED_OUTCOME_BYTES_V1,
    MAX_SAGA_RETRY_COUNT_V1, MAX_SAGA_STEP_LEDGER_ENTRIES_V1, MAX_SAGA_STEPS_V1,
    MAX_SAGA_SYMBOL_BYTES_V1, MAX_SAGA_TERMINAL_PAYLOAD_BYTES_V1, PendingStepInvocationV1,
    SAGA_INSTANCE_MAGIC, SagaAdmissionStorageOutcomeV1, SagaCasOutcomeV1, SagaCompareExpectedV1,
    SagaDropPendingOutcomeV1, SagaFencingToken, SagaId, SagaInstanceErrorV1, SagaLeaseStateV1,
    SagaLifecycleStatusV1, SagaRetainedAuthorityV1, SagaRevision, SagaStepDirectionV1,
    SagaStepEffectDispositionV1, SagaStepFence, SagaTerminalOutcomeRecordV1, StoredSagaInstanceV2,
    compute_saga_partition_hash, derive_saga_step_idempotency_key,
    derive_saga_step_idempotency_uuid, format_saga_delegated_actor_id, is_encoded_saga_instance_v1,
};
use riffdb_types::{FieldId, Timestamp};

use crate::{IdempotencyLookupCandidatesV1, StorageError};

/// Authoritative storage port for durable multi-step saga coordination (`ADR-0334`).
pub trait SagaCoordinationRepository {
    /// Atomically admits, replays, or rejects a saga under its starter's admission identity.
    /// The plan's declared `saga_id_field` is the only field exempted on a replay.
    fn admit_or_get_saga(
        &self,
        instance: &StoredSagaInstanceV2,
        saga_id_field: FieldId,
    ) -> Result<SagaAdmissionStorageOutcomeV1, StorageError>;

    /// Reads the current durable state of one saga instance by its UUIDv7 identifier.
    fn read_saga(&self, saga_id: SagaId) -> Result<Option<StoredSagaInstanceV2>, StorageError>;

    /// Atomically transitions a saga instance when its stored revision and optional fencing token match `expected`.
    fn compare_and_swap_saga(
        &self,
        expected: SagaCompareExpectedV1,
        next: &StoredSagaInstanceV2,
    ) -> Result<SagaCasOutcomeV1, StorageError>;

    /// Atomically drops the pending forward step of a `BlockedAuthority` saga
    /// when no terminal admission exists under its identity (`ADR-0378`).
    ///
    /// In one write transaction, ordered with every command commit: the
    /// stored revision must equal `expected_revision` and the stored instance
    /// must be `BlockedAuthority` with a pending forward step whose identity
    /// scope is that of `candidates`. The transaction-current admission state
    /// is then read for each of the (at most eight) candidates. A stored
    /// outcome or terminal execution failure returns
    /// [`SagaDropPendingOutcomeV1::TerminalOutcomeExists`] and writes nothing.
    /// Otherwise `next`, which must carry no pending step and a higher fencing
    /// token, is written; a step command still queued under the dropped
    /// invocation can then no longer commit.
    fn drop_pending_saga_step_if_no_terminal(
        &self,
        expected_revision: SagaRevision,
        next: &StoredSagaInstanceV2,
        candidates: &IdempotencyLookupCandidatesV1,
    ) -> Result<SagaDropPendingOutcomeV1, StorageError>;

    /// Claims up to `max_claims` due sagas in fair partition-hash order starting at `cursor_partition_hash`,
    /// atomically bumping each claimed instance's `revision` and `fencing_token` and assigning a worker lease.
    fn claim_due_sagas(
        &self,
        owner_id: [u8; 16],
        now: Timestamp,
        lease_expires_at: Timestamp,
        max_claims: usize,
        cursor_partition_hash: u64,
    ) -> Result<Vec<StoredSagaInstanceV2>, StorageError>;

    /// The capability id and revision on the audit lifecycle of the command
    /// committed under `request_id`, or `None` when none is retained
    /// (`ADR-0381` decision 2: a forward step recovered through its outcome
    /// lookup is pinned from its own commit's audit principal). Reads only.
    fn read_command_commit_capability(
        &self,
        request_id: riffdb_types::RequestId,
    ) -> Result<Option<(riffdb_types::CapabilityId, std::num::NonZeroU64)>, StorageError>;
}
