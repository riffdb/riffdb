//! Runtime output, durable admission, and pre-commit command intent values.

use std::fmt;
use std::sync::Arc;

use crate::StoredEventPolicyAnchorV1;
use riffdb_types::{
    AdmittedActorContext, ApprovalId, CanonicalInputHash, CanonicalRecord, ConflictKeyHash,
    ContractVersion, EntityVersion, EventTypeId, ExecutionFailureCode, ExecutionLimitResource,
    FieldId, IndexEntryKey, LogicalTime, MAX_COMMIT_INTENT_SEMANTIC_BYTES,
    MAX_EVALUATED_COMMAND_SEMANTIC_BYTES, OutcomeId, PartitionKey, PartitionKeyHash, ProvenanceId,
    ProvenanceReason, RequestId, SagaStepFence, SourceCommit, SourceRepository,
    encode_canonical_record, hash_partition_key,
};

/// Server-validated causal context retained across admission and recovery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredCommandCausationV1 {
    causing_event_id: riffdb_types::EventId,
    released_event_rank: Option<u32>,
    root_request_id: RequestId,
}

impl StoredCommandCausationV1 {
    /// Joins the exact causing event and inherited root request.
    #[must_use]
    pub const fn new(causing_event_id: riffdb_types::EventId, root_request_id: RequestId) -> Self {
        Self {
            causing_event_id,
            released_event_rank: None,
            root_request_id,
        }
    }
    /// Exact causing durable event.
    #[must_use]
    pub const fn causing_event_id(self) -> riffdb_types::EventId {
        self.causing_event_id
    }
    /// Position released to the committing lineage when the cause was recorded.
    #[must_use]
    pub const fn released_event_id(self) -> Option<riffdb_types::EventId> {
        match self.released_event_rank {
            Some(rank) => Some(riffdb_types::EventId::new(
                self.causing_event_id.commit_sequence(),
                rank,
            )),
            None => None,
        }
    }
    /// Caller-visible ordinal stored with this outcome, when applicable.
    #[must_use]
    pub const fn released_event_rank(self) -> Option<u32> {
        self.released_event_rank
    }

    /// Attaches the rank proven for the committing capability lineage.
    pub fn with_released_event_rank(mut self, rank: u32) -> Result<Self, StorageValueError> {
        if self.released_event_rank.is_some()
            || rank > self.causing_event_id.event_ordinal()
            || self.causing_event_id.event_ordinal() as usize >= MAX_EVENT_INTENTS
        {
            return Err(StorageValueError::InvalidShape);
        }
        self.released_event_rank = Some(rank);
        Ok(self)
    }

    /// Raw identity used for provenance and exact reaction identity comparisons.
    #[must_use]
    pub const fn durable_identity(mut self) -> Self {
        self.released_event_rank = None;
        self
    }

    pub(crate) const fn semantic_bytes(self) -> usize {
        STORED_COMMAND_CAUSATION_SEMANTIC_BYTES + self.released_rank_semantic_bytes()
    }

    pub(crate) const fn released_rank_semantic_bytes(self) -> usize {
        if self.released_event_rank.is_some() {
            4
        } else {
            0
        }
    }

    /// Inherited root request correlation.
    #[must_use]
    pub const fn root_request_id(self) -> RequestId {
        self.root_request_id
    }
}

use crate::{
    EntityTarget, ExecutablePlanRef, IdempotencyIdentity, IdempotencyLookupCandidatesV1,
    IndexRangeTarget, MAX_AFFECTED_INDEX_EPOCH_TARGETS, MAX_COMMAND_READ_TARGETS,
    MAX_ENTITY_MUTATIONS, MAX_EVENT_INTENTS, MAX_INDEX_VALIDATION_POSITIONS, MAX_READ_DEPENDENCIES,
    MAX_READ_SNAPSHOT_BYTES, PartitionIndexTarget, ReadDependencies, ReadSnapshot,
    StorageValueError, ValidationReadRequest, canonical_codec_storage_error,
};

pub(crate) const STORED_COMMAND_CAUSATION_SEMANTIC_BYTES: usize = 28;

/// Fixed provenance ID, partition hash, conflict-count framing, and empty conflict set.
pub const COMMIT_INTENT_FIXED_NON_RUNTIME_SEMANTIC_BYTES: usize = 16 + 32 + 4;

/// Tightest possible conflict-hash count under the exact 64 KiB coordinator reserve.
pub const MAX_COMMIT_CONFLICT_HASHES: usize = (riffdb_types::COMMIT_INTENT_NON_RUNTIME_RESERVE_BYTES
    - COMMIT_INTENT_FIXED_NON_RUNTIME_SEMANTIC_BYTES)
    / 32;

/// The immutable v1 runtime-owned limits for one evaluated command.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct EvaluationBudget {
    maximum_read_targets: usize,
    maximum_read_dependencies: usize,
    maximum_mutations: usize,
    maximum_events: usize,
    maximum_semantic_bytes: usize,
}

impl EvaluationBudget {
    /// Returns the exact accepted v1 registry budget.
    #[must_use]
    pub const fn v1() -> Self {
        Self {
            maximum_read_targets: MAX_COMMAND_READ_TARGETS,
            maximum_read_dependencies: MAX_READ_DEPENDENCIES,
            maximum_mutations: MAX_ENTITY_MUTATIONS,
            maximum_events: MAX_EVENT_INTENTS,
            maximum_semantic_bytes: MAX_EVALUATED_COMMAND_SEMANTIC_BYTES,
        }
    }

    /// Returns the maximum combined source, root, and range targets.
    #[must_use]
    pub const fn maximum_read_targets(self) -> usize {
        self.maximum_read_targets
    }

    /// Returns the maximum canonical dependency count.
    #[must_use]
    pub const fn maximum_read_dependencies(self) -> usize {
        self.maximum_read_dependencies
    }

    /// Returns the maximum mutation count.
    #[must_use]
    pub const fn maximum_mutations(self) -> usize {
        self.maximum_mutations
    }

    /// Returns the maximum ordered event count.
    #[must_use]
    pub const fn maximum_events(self) -> usize {
        self.maximum_events
    }

    /// Returns the maximum runtime-owned semantic bytes.
    #[must_use]
    pub const fn maximum_semantic_bytes(self) -> usize {
        self.maximum_semantic_bytes
    }
}

/// Policy-approved provenance claims frozen with one pending admission.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct StoredAdmittedProvenanceClaimsV1 {
    source_repository: Option<SourceRepository>,
    source_commit: Option<SourceCommit>,
    reason: Option<ProvenanceReason>,
    approval_id: Option<ApprovalId>,
}

impl StoredAdmittedProvenanceClaimsV1 {
    /// Constructs the exact bounded admitted snapshot.
    ///
    /// Repository and commit identify one source together and therefore must be
    /// both present or both absent.
    pub fn new(
        source_repository: Option<SourceRepository>,
        source_commit: Option<SourceCommit>,
        reason: Option<ProvenanceReason>,
        approval_id: Option<ApprovalId>,
    ) -> Result<Self, StorageValueError> {
        if source_repository.is_some() != source_commit.is_some() {
            return Err(StorageValueError::InvalidShape);
        }
        Ok(Self {
            source_repository,
            source_commit,
            reason,
            approval_id,
        })
    }

    /// Borrows the admitted source repository.
    #[must_use]
    pub const fn source_repository(&self) -> Option<&SourceRepository> {
        self.source_repository.as_ref()
    }

    /// Borrows the admitted source commit.
    #[must_use]
    pub const fn source_commit(&self) -> Option<&SourceCommit> {
        self.source_commit.as_ref()
    }

    /// Borrows the admitted provenance reason.
    #[must_use]
    pub const fn reason(&self) -> Option<&ProvenanceReason> {
        self.reason.as_ref()
    }

    /// Borrows the policy-validated approval identity.
    #[must_use]
    pub const fn approval_id(&self) -> Option<&ApprovalId> {
        self.approval_id.as_ref()
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        [
            self.source_repository
                .as_ref()
                .map(SourceRepository::as_bytes),
            self.source_commit.as_ref().map(SourceCommit::as_bytes),
            self.reason.as_ref().map(ProvenanceReason::as_bytes),
            self.approval_id.as_ref().map(ApprovalId::as_bytes),
        ]
        .into_iter()
        .flatten()
        .try_fold(4usize, |total, value| {
            total
                .checked_add(4)
                .and_then(|value_total| value_total.checked_add(value.len()))
                .ok_or(StorageValueError::SizeOverflow)
        })
    }
}

/// Deterministic default lineage ID synthesized from `principal_id` for
/// legacy pre-writer-8 fixture decoding and unauthenticated unit-test fixtures.
/// Production command paths always bind the committing capability's exact
/// `lineage_id` via `with_lineage_id`.
#[must_use]
#[expect(
    clippy::expect_used,
    reason = "the version and variant masks satisfy CapabilityId's two UUIDv7 checks"
)]
pub fn synthetic_principal_lineage_id(
    principal_id: &riffdb_types::ActorId,
) -> riffdb_types::CapabilityId {
    use sha2::{Digest as _, Sha256};
    let digest = Sha256::digest(principal_id.as_str().as_bytes());
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    riffdb_types::CapabilityId::from_bytes(bytes).expect("UUIDv7 bit mask is valid")
}

/// The exact durable pre-evaluation admission state for one mutating command.
#[derive(Clone, Eq)]
pub struct StoredPendingAdmissionV1 {
    identity: IdempotencyIdentity,
    canonical_input_hash: CanonicalInputHash,
    admission_request_id: RequestId,
    plan: ExecutablePlanRef,
    logical_time: LogicalTime,
    actor: AdmittedActorContext,
    partition_key: PartitionKey,
    provenance_claims: StoredAdmittedProvenanceClaimsV1,
    causation: Option<StoredCommandCausationV1>,
    service_values: CanonicalRecord,
    lineage_id: riffdb_types::CapabilityId,
    lineage_explicit: bool,
}

impl PartialEq for StoredPendingAdmissionV1 {
    fn eq(&self, other: &Self) -> bool {
        self.identity == other.identity
            && self.canonical_input_hash == other.canonical_input_hash
            && self.admission_request_id == other.admission_request_id
            && self.plan == other.plan
            && self.logical_time == other.logical_time
            && self.actor == other.actor
            && self.partition_key == other.partition_key
            && self.provenance_claims == other.provenance_claims
            && self.causation == other.causation
            && self.service_values == other.service_values
            && self.lineage_id == other.lineage_id
    }
}

impl StoredPendingAdmissionV1 {
    /// Freezes one checked admission without assigning an application sequence.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        identity: IdempotencyIdentity,
        canonical_input_hash: CanonicalInputHash,
        admission_request_id: RequestId,
        plan: ExecutablePlanRef,
        logical_time: LogicalTime,
        actor: AdmittedActorContext,
        partition_key: PartitionKey,
        provenance_claims: StoredAdmittedProvenanceClaimsV1,
    ) -> Result<Self, StorageValueError> {
        Self::new_with_causation(
            identity,
            canonical_input_hash,
            admission_request_id,
            plan,
            logical_time,
            actor,
            partition_key,
            provenance_claims,
            None,
        )
    }

    /// Freezes one checked admission with optional server-validated causation.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_causation(
        identity: IdempotencyIdentity,
        canonical_input_hash: CanonicalInputHash,
        admission_request_id: RequestId,
        plan: ExecutablePlanRef,
        logical_time: LogicalTime,
        actor: AdmittedActorContext,
        partition_key: PartitionKey,
        provenance_claims: StoredAdmittedProvenanceClaimsV1,
        causation: Option<StoredCommandCausationV1>,
    ) -> Result<Self, StorageValueError> {
        if identity.contract_lineage() != plan.contract_lineage()
            || identity.command_id() != plan.command_id()
            || identity.principal_id() != actor.principal_id()
            || identity.tenant_scope() != actor.tenant_scope()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        let lineage_id = synthetic_principal_lineage_id(actor.principal_id());
        let value = Self {
            identity,
            canonical_input_hash,
            admission_request_id,
            plan,
            logical_time,
            actor,
            partition_key,
            provenance_claims,
            causation,
            service_values: CanonicalRecord::new(Vec::new())
                .map_err(|_| StorageValueError::InvalidShape)?,
            lineage_id,
            lineage_explicit: false,
        };
        if value
            .semantic_bytes()?
            .checked_add(COMMIT_INTENT_FIXED_NON_RUNTIME_SEMANTIC_BYTES)
            .ok_or(StorageValueError::SizeOverflow)?
            > riffdb_types::COMMIT_INTENT_NON_RUNTIME_RESERVE_BYTES
        {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(value)
    }

    /// Borrows the complete idempotency identity.
    #[must_use]
    pub const fn identity(&self) -> &IdempotencyIdentity {
        &self.identity
    }

    /// Returns the canonical command-input hash.
    #[must_use]
    pub const fn canonical_input_hash(&self) -> CanonicalInputHash {
        self.canonical_input_hash
    }

    /// Returns the original request identity frozen at admission.
    #[must_use]
    pub const fn admission_request_id(&self) -> RequestId {
        self.admission_request_id
    }

    /// Borrows the exact historical executable-plan reference.
    #[must_use]
    pub const fn plan(&self) -> &ExecutablePlanRef {
        &self.plan
    }

    /// Returns the deterministic logical time frozen at admission.
    #[must_use]
    pub const fn logical_time(&self) -> LogicalTime {
        self.logical_time
    }

    /// Borrows the stable actor context frozen at admission.
    #[must_use]
    pub const fn actor(&self) -> &AdmittedActorContext {
        &self.actor
    }

    /// Borrows the exact validated logical partition key.
    #[must_use]
    pub const fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }

    /// Borrows the exact admitted provenance-claim snapshot.
    #[must_use]
    pub const fn provenance_claims(&self) -> &StoredAdmittedProvenanceClaimsV1 {
        &self.provenance_claims
    }

    /// Returns server-validated causation when this is a contextual reaction.
    #[must_use]
    pub const fn causation(&self) -> Option<StoredCommandCausationV1> {
        self.causation
    }

    /// Borrows compiler-keyed service values observed before evaluation.
    #[must_use]
    pub const fn service_values(&self) -> &CanonicalRecord {
        &self.service_values
    }

    /// Returns the committing capability lineage (`ADR-0429` decision 2).
    #[must_use]
    pub const fn lineage_id(&self) -> riffdb_types::CapabilityId {
        self.lineage_id
    }

    /// Returns whether an explicit capability lineage was bound on this record.
    #[must_use]
    pub const fn has_explicit_lineage_id(&self) -> bool {
        self.lineage_explicit
    }

    pub(crate) fn with_causal_rank(mut self, rank: u32) -> Result<Self, StorageValueError> {
        self.causation = Some(
            self.causation
                .ok_or(StorageValueError::InvalidShape)?
                .with_released_event_rank(rank)?,
        );
        Ok(self)
    }

    /// Binds the committing capability lineage (`ADR-0429` decision 2).
    #[must_use]
    pub const fn with_lineage_id(mut self, lineage_id: riffdb_types::CapabilityId) -> Self {
        self.lineage_id = lineage_id;
        self.lineage_explicit = true;
        self
    }

    /// Upgrades one decoded V1 base into its V2 causal successor.
    pub fn with_causation(
        mut self,
        causation: StoredCommandCausationV1,
    ) -> Result<Self, StorageValueError> {
        if self.causation.is_some() {
            return Err(StorageValueError::InvalidShape);
        }
        self.causation = Some(causation);
        if self
            .semantic_bytes()?
            .checked_add(COMMIT_INTENT_FIXED_NON_RUNTIME_SEMANTIC_BYTES)
            .ok_or(StorageValueError::SizeOverflow)?
            > riffdb_types::COMMIT_INTENT_NON_RUNTIME_RESERVE_BYTES
        {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(self)
    }

    /// Upgrades admission evidence with one bounded canonical service-value set.
    pub fn with_service_values(
        mut self,
        service_values: CanonicalRecord,
    ) -> Result<Self, StorageValueError> {
        if !self.service_values.is_empty() {
            return Err(StorageValueError::InvalidShape);
        }
        self.service_values = service_values;
        if self
            .semantic_bytes()?
            .checked_add(COMMIT_INTENT_FIXED_NON_RUNTIME_SEMANTIC_BYTES)
            .ok_or(StorageValueError::SizeOverflow)?
            > riffdb_types::COMMIT_INTENT_NON_RUNTIME_RESERVE_BYTES
        {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(self)
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        let identity = self
            .identity
            .storage_key()
            .map_err(|_| StorageValueError::InvalidShape)?;
        let plan_bytes = self
            .plan
            .semantic_bytes()
            .ok_or(StorageValueError::SizeOverflow)?;
        let actor_bytes = actor_semantic_bytes(&self.actor)?;
        let partition_bytes = framed_bytes(self.partition_key.as_bytes().len())?;
        let mut total = framed_bytes(identity.as_bytes().len())?
            .checked_add(32 + 16)
            .and_then(|value| value.checked_add(plan_bytes))
            .and_then(|value| value.checked_add(12))
            .and_then(|value| value.checked_add(actor_bytes))
            .and_then(|value| value.checked_add(partition_bytes))
            .ok_or(StorageValueError::SizeOverflow)?;
        total = total
            .checked_add(self.provenance_claims.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?
            .checked_add(
                self.causation
                    .map_or(0, StoredCommandCausationV1::semantic_bytes),
            )
            .ok_or(StorageValueError::SizeOverflow)?;
        if !self.service_values.is_empty() {
            total = total
                .checked_add(framed_bytes(
                    encode_canonical_record(&self.service_values)
                        .map_err(|error| canonical_codec_storage_error(&error))?
                        .len(),
                )?)
                .ok_or(StorageValueError::SizeOverflow)?;
        }
        Ok(total)
    }
}

/// Exact coordinator-owned capacity reserved before deterministic evaluation.
///
/// Construction freezes every variable-size non-runtime field. The provenance
/// identifier is sourced later, but its fixed 16-byte width is charged here.
#[derive(Clone, Eq, PartialEq)]
pub struct PreEvaluationCommitContext(Arc<PreEvaluationCommitContextInner>);

#[derive(Eq, PartialEq)]
struct PreEvaluationCommitContextInner {
    pending: StoredPendingAdmissionV1,
    partition_hash: PartitionKeyHash,
    conflict_hashes: Vec<ConflictKeyHash>,
    non_runtime_semantic_bytes: usize,
    /// In-memory only (`ADR-0378`): never encoded and never charged.
    saga_step_fence: Option<SagaStepFence>,
}

impl PreEvaluationCommitContext {
    /// Checks the complete exact 64 KiB non-runtime reserve before evaluation.
    pub fn new(
        pending: StoredPendingAdmissionV1,
        partition_hash: PartitionKeyHash,
        conflict_hashes: Vec<ConflictKeyHash>,
    ) -> Result<Self, StorageValueError> {
        if hash_partition_key(pending.partition_key().as_bytes()) != partition_hash {
            return Err(StorageValueError::IdentityMismatch);
        }
        if conflict_hashes.len() > MAX_COMMIT_CONFLICT_HASHES {
            return Err(StorageValueError::LimitExceeded);
        }
        if conflict_hashes.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(StorageValueError::NonCanonicalOrder);
        }
        let non_runtime_semantic_bytes = pending
            .semantic_bytes()?
            .checked_add(COMMIT_INTENT_FIXED_NON_RUNTIME_SEMANTIC_BYTES)
            .and_then(|value| value.checked_add(conflict_hashes.len().checked_mul(32)?))
            .ok_or(StorageValueError::SizeOverflow)?;
        if non_runtime_semantic_bytes > riffdb_types::COMMIT_INTENT_NON_RUNTIME_RESERVE_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self(Arc::new(PreEvaluationCommitContextInner {
            pending,
            partition_hash,
            conflict_hashes,
            non_runtime_semantic_bytes,
            saga_step_fence: None,
        })))
    }

    /// Binds the saga executor attempt this command was submitted under
    /// (`ADR-0378`).
    ///
    /// Only an identity owned by a delegated saga actor may carry a fence, and
    /// only one. The fence is process-local: it is not part of the pending
    /// admission, the semantic byte charge, or any encoded record.
    pub fn with_saga_step_fence(self, fence: SagaStepFence) -> Result<Self, StorageValueError> {
        if self.0.saga_step_fence.is_some()
            || !riffdb_types::is_saga_delegated_actor_namespace(
                self.0.pending.identity().principal_id(),
            )
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self(Arc::new(PreEvaluationCommitContextInner {
            pending: self.0.pending.clone(),
            partition_hash: self.0.partition_hash,
            conflict_hashes: self.0.conflict_hashes.clone(),
            non_runtime_semantic_bytes: self.0.non_runtime_semantic_bytes,
            saga_step_fence: Some(fence),
        })))
    }

    /// Returns the saga executor attempt this command was submitted under.
    #[must_use]
    pub fn saga_step_fence(&self) -> Option<SagaStepFence> {
        self.0.saga_step_fence
    }

    /// Borrows the exact durable pending admission.
    #[must_use]
    pub fn pending(&self) -> &StoredPendingAdmissionV1 {
        &self.0.pending
    }

    /// Returns the checked partition hash.
    #[must_use]
    pub fn partition_hash(&self) -> PartitionKeyHash {
        self.0.partition_hash
    }

    /// Borrows conflict hashes in strict canonical order.
    #[must_use]
    pub fn conflict_hashes(&self) -> &[ConflictKeyHash] {
        &self.0.conflict_hashes
    }

    /// Returns the immutable v1 runtime budget.
    #[must_use]
    pub const fn evaluation_budget(&self) -> EvaluationBudget {
        EvaluationBudget::v1()
    }

    /// Returns the exact reserved non-runtime semantic charge.
    #[must_use]
    pub fn non_runtime_semantic_bytes(&self) -> usize {
        self.0.non_runtime_semantic_bytes
    }
}

/// A durable, terminal, non-commit resolution of one pending admission.
#[derive(Clone, Eq, PartialEq)]
pub struct StoredExecutionFailedV1 {
    pending: StoredPendingAdmissionV1,
    code: ExecutionFailureCode,
    resource: Option<ExecutionLimitResource>,
}

impl StoredExecutionFailedV1 {
    /// Retains the exact pending admission with the closed deterministic fault.
    #[must_use]
    pub const fn new(pending: StoredPendingAdmissionV1, code: ExecutionFailureCode) -> Self {
        Self {
            pending,
            code,
            resource: None,
        }
    }

    /// Retains a deterministic refusal of one named execution resource.
    #[must_use]
    pub const fn new_resource(
        pending: StoredPendingAdmissionV1,
        resource: ExecutionLimitResource,
    ) -> Self {
        Self {
            pending,
            code: ExecutionFailureCode::ResourceLimit,
            resource: Some(resource),
        }
    }

    /// Borrows the exact admission consumed by this terminal state.
    #[must_use]
    pub const fn pending(&self) -> &StoredPendingAdmissionV1 {
        &self.pending
    }

    /// Returns the closed deterministic execution failure.
    #[must_use]
    pub const fn code(&self) -> ExecutionFailureCode {
        self.code
    }

    /// Returns the original named limit when the failure refused one.
    #[must_use]
    pub const fn execution_resource(&self) -> Option<ExecutionLimitResource> {
        self.resource
    }
}

/// Complete canonical post-image before its commit-time entity version exists.
#[derive(Clone, Eq, PartialEq)]
pub struct EntityPostImage {
    target: EntityTarget,
    written_by_contract: ContractVersion,
    fields: Arc<CanonicalRecord>,
    fields_encoded: Arc<[u8]>,
}

impl EntityPostImage {
    /// Constructs a complete bounded entity post-image.
    pub fn new(
        target: EntityTarget,
        written_by_contract: ContractVersion,
        fields: CanonicalRecord,
    ) -> Result<Self, StorageValueError> {
        let fields_encoded = encode_canonical_record(&fields)
            .map_err(|error| canonical_codec_storage_error(&error))?;
        if fields_encoded.len() > riffdb_types::MAX_CANONICAL_DOCUMENT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            target,
            written_by_contract,
            fields: Arc::new(fields),
            fields_encoded: Arc::from(fields_encoded),
        })
    }

    /// Borrows the complete entity target.
    #[must_use]
    pub const fn target(&self) -> &EntityTarget {
        &self.target
    }

    /// Returns the contract version writing this post-image.
    #[must_use]
    pub const fn written_by_contract(&self) -> ContractVersion {
        self.written_by_contract
    }

    /// Borrows every canonical entity field, including preserved unknowns.
    #[must_use]
    pub fn fields(&self) -> &CanonicalRecord {
        self.fields.as_ref()
    }

    /// Returns the checked canonical encoding length retained at construction.
    #[must_use]
    pub fn fields_encoded_len(&self) -> usize {
        self.fields_encoded.len()
    }

    /// Borrows the exact canonical bytes sealed with this evaluated post-image.
    #[must_use]
    pub fn fields_encoded(&self) -> &[u8] {
        &self.fields_encoded
    }

    pub(crate) fn shared_fields(&self) -> (Arc<CanonicalRecord>, Arc<[u8]>) {
        (Arc::clone(&self.fields), Arc::clone(&self.fields_encoded))
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.target
            .semantic_bytes()?
            .checked_add(8)
            .and_then(|value| value.checked_add(framed_bytes(self.fields_encoded.len()).ok()?))
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// One create, replace, or checked-delete mutation with an explicit expected observation.
#[derive(Clone, Eq, PartialEq)]
pub enum EntityMutation {
    /// Create only while the target remains absent.
    Create(EntityPostImage),
    /// Replace only while the target retains the expected version.
    Replace {
        /// Exact current entity version required for the replacement.
        expected_version: EntityVersion,
        /// Complete canonical post-image.
        post_image: EntityPostImage,
    },
    /// Delete only while the target retains the exact observed version.
    ///
    /// The predecessor image is retained through validation and index
    /// derivation. It is never interpreted as a post-delete materialized row.
    Delete {
        /// Exact current entity version required for deletion.
        expected_version: EntityVersion,
        /// Complete checked predecessor image used by policy and index proofs.
        prior_image: EntityPostImage,
    },
}

impl EntityMutation {
    /// Borrows the complete mutation target.
    #[must_use]
    pub const fn target(&self) -> &EntityTarget {
        match self {
            Self::Create(post_image) | Self::Replace { post_image, .. } => post_image.target(),
            Self::Delete { prior_image, .. } => prior_image.target(),
        }
    }

    /// Borrows the complete mutation image.
    ///
    /// For a delete this is the checked predecessor, not a materialized
    /// post-delete row. Callers that publish state must branch on the variant.
    #[must_use]
    pub const fn post_image(&self) -> &EntityPostImage {
        match self {
            Self::Create(post_image) | Self::Replace { post_image, .. } => post_image,
            Self::Delete { prior_image, .. } => prior_image,
        }
    }

    /// Returns whether this mutation removes current materialized state.
    #[must_use]
    pub const fn is_delete(&self) -> bool {
        matches!(self, Self::Delete { .. })
    }

    /// Returns the expected pre-mutation observation.
    #[must_use]
    pub const fn expected_version(&self) -> Option<EntityVersion> {
        match self {
            Self::Create(_) => None,
            Self::Replace {
                expected_version, ..
            }
            | Self::Delete {
                expected_version, ..
            } => Some(*expected_version),
        }
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        let variant_bytes = match self {
            Self::Create(_) => 1,
            Self::Replace { .. } => 1 + 8,
            Self::Delete { .. } => 1 + 8,
        };
        self.post_image()
            .semantic_bytes()?
            .checked_add(variant_bytes)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// One deterministic pre-commit event value in instruction-occurrence order.
#[derive(Clone, Eq, PartialEq)]
pub struct EventIntent {
    event_type_id: EventTypeId,
    payload: CanonicalRecord,
    payload_encoded_len: usize,
    policy_anchor: Option<StoredEventPolicyAnchorV1>,
}

/// One compiler-sealed production embedding write before commit sequencing.
#[derive(Clone, Eq, PartialEq)]
pub struct EmbeddingWriteIntentV1 {
    target: EntityTarget,
    vector_field: FieldId,
    metadata: riffdb_types::EmbeddingMetadata,
}

impl EmbeddingWriteIntentV1 {
    /// Binds one declared vector field to caller-supplied, validated model metadata.
    pub fn new(
        target: EntityTarget,
        vector_field: FieldId,
        metadata: riffdb_types::EmbeddingMetadata,
    ) -> Self {
        Self {
            target,
            vector_field,
            metadata,
        }
    }

    /// Borrows the mutated entity target.
    #[must_use]
    pub const fn target(&self) -> &EntityTarget {
        &self.target
    }

    /// Returns the compiler-declared vector field.
    #[must_use]
    pub const fn vector_field(&self) -> FieldId {
        self.vector_field
    }

    /// Borrows the exact submitted model identity and version.
    #[must_use]
    pub const fn metadata(&self) -> &riffdb_types::EmbeddingMetadata {
        &self.metadata
    }

    fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.target
            .semantic_bytes()?
            .checked_add(4 + 4 + self.metadata.model_identity().len())
            .and_then(|value| value.checked_add(4 + self.metadata.model_version().len()))
            .ok_or(StorageValueError::SizeOverflow)
    }
}

impl EventIntent {
    /// Constructs a bounded event intent before its stable event ID exists.
    pub fn new(
        event_type_id: EventTypeId,
        payload: CanonicalRecord,
    ) -> Result<Self, StorageValueError> {
        let payload_encoded_len = canonical_record_bytes(&payload)?;
        Ok(Self {
            event_type_id,
            payload,
            payload_encoded_len,
            policy_anchor: None,
        })
    }

    /// Constructs an event intent with its compiler-materialized current-row anchor.
    pub fn new_anchored(
        event_type_id: EventTypeId,
        payload: CanonicalRecord,
        policy_anchor: StoredEventPolicyAnchorV1,
    ) -> Result<Self, StorageValueError> {
        if policy_anchor.event_type_id() != event_type_id {
            return Err(StorageValueError::IdentityMismatch);
        }
        let payload_encoded_len = canonical_record_bytes(&payload)?;
        Ok(Self {
            event_type_id,
            payload,
            payload_encoded_len,
            policy_anchor: Some(policy_anchor),
        })
    }

    /// Returns the stable event type.
    #[must_use]
    pub const fn event_type_id(&self) -> EventTypeId {
        self.event_type_id
    }

    /// Borrows the complete canonical event payload.
    #[must_use]
    pub const fn payload(&self) -> &CanonicalRecord {
        &self.payload
    }

    /// Returns the checked canonical encoding length retained at construction.
    #[must_use]
    pub const fn payload_encoded_len(&self) -> usize {
        self.payload_encoded_len
    }

    /// Compiler-owned current-row anchor, when this is a protected V2 event.
    #[must_use]
    pub const fn policy_anchor(&self) -> Option<&StoredEventPolicyAnchorV1> {
        self.policy_anchor.as_ref()
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        let base = framed_bytes(self.payload_encoded_len)?
            .checked_add(4)
            .ok_or(StorageValueError::SizeOverflow)?;
        match &self.policy_anchor {
            Some(anchor) => base
                .checked_add(anchor.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow),
            None => Ok(base),
        }
    }
}

/// One declared typed business outcome before persistence.
#[derive(Clone, Eq, PartialEq)]
pub struct DeclaredOutcome {
    outcome_id: OutcomeId,
    // Immutable outcome trees are shared across the live command record graph.
    // The canonical encoding below remains the durable representation.
    value: Arc<CanonicalRecord>,
    value_encoded: Arc<[u8]>,
}

impl DeclaredOutcome {
    /// Constructs a bounded declared business outcome.
    pub fn new(outcome_id: OutcomeId, value: CanonicalRecord) -> Result<Self, StorageValueError> {
        let value_encoded = encode_canonical_record(&value)
            .map_err(|error| canonical_codec_storage_error(&error))?;
        Ok(Self {
            outcome_id,
            value: Arc::new(value),
            value_encoded: Arc::from(value_encoded),
        })
    }

    /// Returns the stable declared outcome identity.
    #[must_use]
    pub const fn outcome_id(&self) -> OutcomeId {
        self.outcome_id
    }

    /// Borrows the complete canonical outcome value.
    ///
    /// This accessor is not const because the immutable record is Arc-backed.
    #[must_use]
    pub fn value(&self) -> &CanonicalRecord {
        &self.value
    }

    /// Returns the checked canonical encoding length retained at construction.
    #[must_use]
    pub fn value_encoded_len(&self) -> usize {
        self.value_encoded.len()
    }

    /// Borrows the canonical bytes sealed with the declared value.
    #[must_use]
    pub fn value_encoded(&self) -> &[u8] {
        &self.value_encoded
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        framed_bytes(self.value_encoded.len())?
            .checked_add(4)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// The exact deterministic runtime output for one mutating command.
#[derive(Clone, Eq, PartialEq)]
pub struct EvaluatedCommand {
    plan: ExecutablePlanRef,
    post_image_schema_binding: crate::DurableKeySchemaBindingV1,
    validation_request: ValidationReadRequest,
    read_dependencies: ReadDependencies,
    mutations: Vec<EntityMutation>,
    embedding_writes: Vec<EmbeddingWriteIntentV1>,
    event_intents: Vec<EventIntent>,
    outcome: DeclaredOutcome,
    semantic_bytes: usize,
}

/// Incremental runtime-facing construction of one bounded evaluated command.
///
/// Each mutation, event, and outcome is charged against the exact aggregate
/// budget before the builder retains it. This prevents a runtime from first
/// assembling an over-limit aggregate and discovering the failure only during
/// final construction.
pub struct EvaluatedCommandBuilder<'snapshot> {
    snapshot: &'snapshot ReadSnapshot,
    budget: EvaluationBudget,
    mutations: Vec<EntityMutation>,
    embedding_writes: Vec<EmbeddingWriteIntentV1>,
    event_intents: Vec<EventIntent>,
    outcome: Option<DeclaredOutcome>,
    prior_mutation_key: Option<Vec<u8>>,
    semantic_bytes: usize,
    /// Mutations charged against the entity-mutation bound: cascade children
    /// count at the snapshot's reserve, from the start (ADR-0424
    /// Amendment 6).
    charged_mutations: usize,
}

impl<'snapshot> EvaluatedCommandBuilder<'snapshot> {
    /// Starts a builder from the snapshot's exact plan, targets, and dependencies.
    pub fn new(
        snapshot: &'snapshot ReadSnapshot,
        budget: EvaluationBudget,
    ) -> Result<Self, StorageValueError> {
        let validation_request = snapshot.validation_request();
        validate_evaluated_snapshot_budget(snapshot, &validation_request, budget)?;
        let semantic_bytes = evaluated_fixed_semantic_bytes(
            snapshot.plan(),
            &validation_request,
            snapshot.read_dependencies(),
        )?;
        if semantic_bytes > budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            snapshot,
            budget,
            mutations: Vec::new(),
            embedding_writes: Vec::new(),
            event_intents: Vec::new(),
            outcome: None,
            prior_mutation_key: None,
            semantic_bytes,
            charged_mutations: snapshot.cascade_reserve(),
        })
    }

    /// Charges and retains the next canonically ordered mutation.
    pub fn push_mutation(&mut self, mutation: EntityMutation) -> Result<(), StorageValueError> {
        let reserved = self.snapshot.cascade_reserve() > 0
            && is_cascade_predecessor(self.snapshot, mutation.target());
        if self.mutations.len() >= self.budget.maximum_mutations
            || (!reserved && self.charged_mutations >= self.budget.maximum_mutations)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        if self
            .mutations
            .iter()
            .any(|existing| existing.target() == mutation.target())
        {
            return Err(StorageValueError::Duplicate);
        }
        let key = validate_evaluated_mutation(
            self.snapshot,
            &mutation,
            self.prior_mutation_key.as_deref(),
        )?;
        let next = self
            .semantic_bytes
            .checked_add(charged_mutation_semantic_bytes(
                &self.snapshot.hidden_cascade_targets(),
                &mutation,
            )?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > self.budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        self.mutations.push(mutation);
        self.prior_mutation_key = Some(key);
        self.semantic_bytes = next;
        if !reserved {
            self.charged_mutations += 1;
        }
        Ok(())
    }

    /// Charges and retains the next event in instruction-occurrence order.
    pub fn push_event(&mut self, event: EventIntent) -> Result<(), StorageValueError> {
        if self.event_intents.len() >= self.budget.maximum_events {
            return Err(StorageValueError::LimitExceeded);
        }
        let next = self
            .semantic_bytes
            .checked_add(event.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > self.budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        self.event_intents.push(event);
        self.semantic_bytes = next;
        Ok(())
    }

    /// Charges and retains one canonically ordered production embedding write.
    pub fn push_embedding_write(
        &mut self,
        write: EmbeddingWriteIntentV1,
    ) -> Result<(), StorageValueError> {
        if self.embedding_writes.len() >= self.budget.maximum_mutations
            || self.embedding_writes.last().is_some_and(|prior| {
                (prior.target(), prior.vector_field()) >= (write.target(), write.vector_field())
            })
        {
            return Err(StorageValueError::NonCanonicalOrder);
        }
        let next = self
            .semantic_bytes
            .checked_add(write.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > self.budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        self.embedding_writes.push(write);
        self.semantic_bytes = next;
        Ok(())
    }

    /// Charges and retains the command's one terminal declared outcome.
    pub fn set_outcome(&mut self, outcome: DeclaredOutcome) -> Result<(), StorageValueError> {
        if self.outcome.is_some() {
            return Err(StorageValueError::Duplicate);
        }
        let next = self
            .semantic_bytes
            .checked_add(outcome.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
        if next > self.budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        self.outcome = Some(outcome);
        self.semantic_bytes = next;
        Ok(())
    }

    /// Finishes through the existing checked `EvaluatedCommand` constructor.
    pub fn finish(self) -> Result<EvaluatedCommand, StorageValueError> {
        let outcome = self.outcome.ok_or(StorageValueError::InvalidShape)?;
        let evaluated = EvaluatedCommand::new_with_embedding_writes(
            self.snapshot,
            self.mutations,
            self.embedding_writes,
            self.event_intents,
            outcome,
            self.budget,
        )?;
        debug_assert_eq!(evaluated.semantic_bytes(), self.semantic_bytes);
        Ok(evaluated)
    }
}

impl EvaluatedCommand {
    /// Copies the snapshot's exact targets and dependencies and validates all
    /// runtime-owned output bounds. Event order is deliberately preserved.
    pub fn new(
        snapshot: &ReadSnapshot,
        mutations: Vec<EntityMutation>,
        event_intents: Vec<EventIntent>,
        outcome: DeclaredOutcome,
        budget: EvaluationBudget,
    ) -> Result<Self, StorageValueError> {
        Self::new_with_embedding_writes(
            snapshot,
            mutations,
            Vec::new(),
            event_intents,
            outcome,
            budget,
        )
    }

    /// Constructs a checked runtime result including production embedding writes.
    pub fn new_with_embedding_writes(
        snapshot: &ReadSnapshot,
        mutations: Vec<EntityMutation>,
        embedding_writes: Vec<EmbeddingWriteIntentV1>,
        event_intents: Vec<EventIntent>,
        outcome: DeclaredOutcome,
        budget: EvaluationBudget,
    ) -> Result<Self, StorageValueError> {
        let validation_request = snapshot.validation_request();
        validate_evaluated_snapshot_budget(snapshot, &validation_request, budget)?;
        if mutations.len() > budget.maximum_mutations
            || !mutations_within_budget(snapshot, &mutations, budget)
            || event_intents.len() > budget.maximum_events
        {
            return Err(StorageValueError::LimitExceeded);
        }

        let mut prior: Option<Vec<u8>> = None;
        let mut mutation_targets = std::collections::BTreeSet::new();
        for mutation in &mutations {
            if !mutation_targets.insert(mutation.target()) {
                return Err(StorageValueError::Duplicate);
            }
            let key = validate_evaluated_mutation(snapshot, mutation, prior.as_deref())?;
            prior = Some(key);
        }
        if embedding_writes.len() > budget.maximum_mutations
            || embedding_writes.windows(2).any(|pair| {
                (pair[0].target(), pair[0].vector_field())
                    >= (pair[1].target(), pair[1].vector_field())
            })
            || embedding_writes.iter().any(|write| {
                mutations
                    .iter()
                    .find(|mutation| mutation.target() == write.target())
                    .is_none_or(EntityMutation::is_delete)
            })
        {
            return Err(StorageValueError::IdentityMismatch);
        }

        let semantic_bytes = evaluated_semantic_bytes(
            snapshot.plan(),
            &validation_request,
            snapshot.read_dependencies(),
            &mutations,
            &embedding_writes,
            &event_intents,
            &outcome,
        )?;
        if semantic_bytes > budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            plan: snapshot.plan().clone(),
            post_image_schema_binding: crate::DurableKeySchemaBindingV1::from_plan(snapshot.plan()),
            validation_request,
            read_dependencies: snapshot.read_dependencies().clone(),
            mutations,
            embedding_writes,
            event_intents,
            outcome,
            semantic_bytes,
        })
    }

    /// Replaces evaluated entity mutations with forward-shimmed `v_active`
    /// post-images while preserving target order, expected versions, read
    /// dependencies, events, embeddings, and declared outcome.
    pub fn with_shimmed_post_images(
        self,
        post_image_schema_binding: crate::DurableKeySchemaBindingV1,
        mutations: Vec<EntityMutation>,
        budget: EvaluationBudget,
    ) -> Result<Self, StorageValueError> {
        if post_image_schema_binding.lineage() != self.plan.contract_lineage()
            || post_image_schema_binding.contract_version() < self.plan.contract_version()
            || mutations.len() != self.mutations.len()
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        for (original, shimmed) in self.mutations.iter().zip(&mutations) {
            let kinds_and_versions_match = match (original, shimmed) {
                (EntityMutation::Create(_), EntityMutation::Create(_)) => true,
                (
                    EntityMutation::Replace {
                        expected_version: left,
                        ..
                    },
                    EntityMutation::Replace {
                        expected_version: right,
                        ..
                    },
                )
                | (
                    EntityMutation::Delete {
                        expected_version: left,
                        ..
                    },
                    EntityMutation::Delete {
                        expected_version: right,
                        ..
                    },
                ) => left == right,
                _ => false,
            };
            if !kinds_and_versions_match
                || original.target() != shimmed.target()
                || shimmed.post_image().written_by_contract()
                    != post_image_schema_binding.contract_version()
            {
                return Err(StorageValueError::IdentityMismatch);
            }
        }
        let semantic_bytes = evaluated_semantic_bytes(
            &self.plan,
            &self.validation_request,
            &self.read_dependencies,
            &mutations,
            &self.embedding_writes,
            &self.event_intents,
            &self.outcome,
        )?;
        if semantic_bytes > budget.maximum_semantic_bytes {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            plan: self.plan,
            post_image_schema_binding,
            validation_request: self.validation_request,
            read_dependencies: self.read_dependencies,
            mutations,
            embedding_writes: self.embedding_writes,
            event_intents: self.event_intents,
            outcome: self.outcome,
            semantic_bytes,
        })
    }

    /// Borrows the exact historical executable-plan reference.
    #[must_use]
    pub const fn plan(&self) -> &ExecutablePlanRef {
        &self.plan
    }

    /// Borrows the schema binding that committed entity and index post-images carry.
    #[must_use]
    pub const fn post_image_schema_binding(&self) -> &crate::DurableKeySchemaBindingV1 {
        &self.post_image_schema_binding
    }

    /// Borrows the structurally checked transaction-current read request.
    #[must_use]
    pub const fn validation_request(&self) -> &ValidationReadRequest {
        &self.validation_request
    }

    /// Borrows the complete canonical dependency evidence.
    #[must_use]
    pub const fn read_dependencies(&self) -> &ReadDependencies {
        &self.read_dependencies
    }

    /// Borrows mutations in canonical target-byte order.
    #[must_use]
    pub fn mutations(&self) -> &[EntityMutation] {
        &self.mutations
    }

    /// Borrows production embedding writes in canonical target/field order.
    #[must_use]
    pub fn embedding_writes(&self) -> &[EmbeddingWriteIntentV1] {
        &self.embedding_writes
    }

    /// Borrows event intents in deterministic occurrence order.
    #[must_use]
    pub fn event_intents(&self) -> &[EventIntent] {
        &self.event_intents
    }

    /// Borrows the declared business outcome.
    #[must_use]
    pub const fn outcome(&self) -> &DeclaredOutcome {
        &self.outcome
    }

    /// Returns checked runtime-owned semantic byte accounting.
    #[must_use]
    pub const fn semantic_bytes(&self) -> usize {
        self.semantic_bytes
    }
}

/// Transaction-current idempotency state required before a command may stage.
///
/// New synchronous commands retain every identity inspected as vacant and let
/// the authoritative writer prove that vacancy again in the terminal
/// transaction. Recovery of pre-WP-372 work retains the exact durable
/// `Pending` admission instead.
#[derive(Clone, Eq, PartialEq)]
pub enum CommandAdmissionExpectationV1 {
    /// A legacy durable admission must still equal the retained record.
    ExistingPending,
    /// Every inspected compatible identity must still be vacant.
    Vacant(IdempotencyLookupCandidatesV1),
}

impl fmt::Debug for CommandAdmissionExpectationV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::ExistingPending => "CommandAdmissionExpectationV1::ExistingPending",
            Self::Vacant(_) => "CommandAdmissionExpectationV1::Vacant([REDACTED])",
        })
    }
}

/// A complete pre-sequence command candidate assembled only after evaluation.
#[derive(Clone)]
pub struct CommitIntent(Arc<CommitIntentInner>);

#[derive(Eq, PartialEq)]
struct CommitIntentInner {
    context: PreEvaluationCommitContext,
    admission_expectation: CommandAdmissionExpectationV1,
    evaluated: Arc<EvaluatedCommand>,
    provenance_id: ProvenanceId,
    semantic_bytes: usize,
}

impl PartialEq for CommitIntent {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0 == other.0
    }
}

impl Eq for CommitIntent {}

impl CommitIntent {
    /// Consumes the pre-evaluation reserve and combines it with runtime output.
    pub fn new(
        context: PreEvaluationCommitContext,
        evaluated: impl Into<Arc<EvaluatedCommand>>,
        provenance_id: ProvenanceId,
    ) -> Result<Self, StorageValueError> {
        Self::from_parts(
            context,
            CommandAdmissionExpectationV1::ExistingPending,
            evaluated.into(),
            provenance_id,
        )
    }

    fn from_parts(
        context: PreEvaluationCommitContext,
        admission_expectation: CommandAdmissionExpectationV1,
        evaluated: Arc<EvaluatedCommand>,
        provenance_id: ProvenanceId,
    ) -> Result<Self, StorageValueError> {
        if context.pending().plan() != evaluated.plan() {
            return Err(StorageValueError::IdentityMismatch);
        }
        let semantic_bytes = context
            .non_runtime_semantic_bytes()
            .checked_add(evaluated.semantic_bytes())
            .ok_or(StorageValueError::SizeOverflow)?;
        if semantic_bytes > MAX_COMMIT_INTENT_SEMANTIC_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self(Arc::new(CommitIntentInner {
            context,
            admission_expectation,
            evaluated,
            provenance_id,
            semantic_bytes,
        })))
    }

    /// Combines a speculative synchronous evaluation with the complete set of
    /// identities that the writer must prove vacant before staging anything.
    pub fn new_for_vacant_terminal_admission(
        context: PreEvaluationCommitContext,
        lookup_candidates: IdempotencyLookupCandidatesV1,
        evaluated: impl Into<Arc<EvaluatedCommand>>,
        provenance_id: ProvenanceId,
    ) -> Result<Self, StorageValueError> {
        if lookup_candidates.as_slice().first() != Some(context.pending().identity()) {
            return Err(StorageValueError::IdentityMismatch);
        }
        Self::from_parts(
            context,
            CommandAdmissionExpectationV1::Vacant(lookup_candidates),
            evaluated.into(),
            provenance_id,
        )
    }

    /// Borrows the exact stored pending admission.
    #[must_use]
    pub fn pending(&self) -> &StoredPendingAdmissionV1 {
        self.0.context.pending()
    }

    /// Borrows the exact transaction-current idempotency expectation.
    #[must_use]
    pub fn admission_expectation(&self) -> &CommandAdmissionExpectationV1 {
        &self.0.admission_expectation
    }

    /// Returns the saga executor attempt this command was submitted under,
    /// which the writer checks against the transaction-current saga instance
    /// before the command may stage (`ADR-0378`). In-memory only.
    #[must_use]
    pub fn saga_step_fence(&self) -> Option<SagaStepFence> {
        self.0.context.saga_step_fence()
    }

    /// Borrows the unchanged deterministic runtime result.
    #[must_use]
    pub fn evaluated(&self) -> &EvaluatedCommand {
        &self.0.evaluated
    }

    /// Returns the newly sourced checked provenance identity.
    #[must_use]
    pub fn provenance_id(&self) -> ProvenanceId {
        self.0.provenance_id
    }

    /// Returns the canonical partition-key hash.
    #[must_use]
    pub fn partition_hash(&self) -> PartitionKeyHash {
        self.0.context.partition_hash()
    }

    /// Borrows conflict-key hashes in canonical byte order.
    #[must_use]
    pub fn conflict_hashes(&self) -> &[ConflictKeyHash] {
        self.0.context.conflict_hashes()
    }

    /// Returns checked complete pre-commit semantic byte accounting.
    #[must_use]
    pub fn semantic_bytes(&self) -> usize {
        self.0.semantic_bytes
    }
}

/// Canonical affected epoch buckets derived from validated mutation bookkeeping.
///
/// These targets are distinct from write-influencing read dependencies. They are
/// read only so the coordinator can advance every affected durable epoch exactly
/// once after private mutation validation.
#[derive(Clone, Eq, PartialEq)]
pub struct AffectedIndexEpochTargets {
    targets: Vec<PartitionIndexTarget>,
    unique_targets: Vec<UniqueIndexTarget>,
    semantic_bytes: usize,
}

/// One exact unique-prefix occupancy check and its permitted owner entry.
#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
pub struct UniqueIndexTarget {
    prefix: IndexRangeTarget,
    expected_entry: IndexEntryKey,
}

impl UniqueIndexTarget {
    /// Constructs a checked target whose expected entry lies under the exact prefix.
    pub fn new(
        prefix: IndexRangeTarget,
        expected_entry: IndexEntryKey,
    ) -> Result<Self, StorageValueError> {
        if prefix.prefix().index_id() != expected_entry.index_id()
            || !expected_entry
                .as_bytes()
                .starts_with(prefix.prefix().as_bytes())
        {
            return Err(StorageValueError::IdentityMismatch);
        }
        Ok(Self {
            prefix,
            expected_entry,
        })
    }
    /// Exact complete-component unique prefix.
    #[must_use]
    pub const fn prefix(&self) -> &IndexRangeTarget {
        &self.prefix
    }
    /// Sole entry allowed to occupy this prefix.
    #[must_use]
    pub const fn expected_entry(&self) -> &IndexEntryKey {
        &self.expected_entry
    }
    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.prefix
            .semantic_bytes()?
            .checked_add(self.expected_entry.as_bytes().len())
            .and_then(|bytes| bytes.checked_add(4))
            .ok_or(StorageValueError::SizeOverflow)
    }
}

impl AffectedIndexEpochTargets {
    /// Canonicalizes and bounds the complete affected bucket set.
    pub fn new(targets: Vec<PartitionIndexTarget>) -> Result<Self, StorageValueError> {
        Self::with_unique(targets, Vec::new())
    }

    /// Canonicalizes affected epoch buckets and exact unique occupancy targets.
    pub fn with_unique(
        mut targets: Vec<PartitionIndexTarget>,
        mut unique_targets: Vec<UniqueIndexTarget>,
    ) -> Result<Self, StorageValueError> {
        if targets.len() > MAX_AFFECTED_INDEX_EPOCH_TARGETS
            || unique_targets.len() > MAX_AFFECTED_INDEX_EPOCH_TARGETS
            || targets
                .len()
                .checked_add(unique_targets.len())
                .is_none_or(|count| count > MAX_INDEX_VALIDATION_POSITIONS)
        {
            return Err(StorageValueError::LimitExceeded);
        }
        targets.sort_unstable();
        if targets.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(StorageValueError::Duplicate);
        }
        unique_targets.sort_unstable();
        if unique_targets.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(StorageValueError::Duplicate);
        }
        let semantic_bytes = targets.iter().try_fold(8usize, |total, target| {
            total
                .checked_add(target.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)
        })?;
        let semantic_bytes = unique_targets
            .iter()
            .try_fold(semantic_bytes, |total, target| {
                total
                    .checked_add(target.semantic_bytes()?)
                    .ok_or(StorageValueError::SizeOverflow)
            })?;
        if semantic_bytes > MAX_READ_SNAPSHOT_BYTES {
            return Err(StorageValueError::LimitExceeded);
        }
        Ok(Self {
            targets,
            unique_targets,
            semantic_bytes,
        })
    }

    /// Borrows targets in exact canonical prefix-byte order.
    #[must_use]
    pub fn as_slice(&self) -> &[PartitionIndexTarget] {
        &self.targets
    }
    /// Borrows exact unique targets in canonical prefix/owner order.
    #[must_use]
    pub fn unique_targets(&self) -> &[UniqueIndexTarget] {
        &self.unique_targets
    }

    /// Returns the bounded aggregate transient target charge.
    #[must_use]
    pub const fn semantic_bytes(&self) -> usize {
        self.semantic_bytes
    }
}

pub(crate) fn canonical_record_bytes(record: &CanonicalRecord) -> Result<usize, StorageValueError> {
    encode_canonical_record(record)
        .map(|bytes| bytes.len())
        .map_err(|error| canonical_codec_storage_error(&error))
}

fn evaluated_semantic_bytes(
    plan: &ExecutablePlanRef,
    request: &ValidationReadRequest,
    dependencies: &ReadDependencies,
    mutations: &[EntityMutation],
    embedding_writes: &[EmbeddingWriteIntentV1],
    events: &[EventIntent],
    outcome: &DeclaredOutcome,
) -> Result<usize, StorageValueError> {
    let mut total = evaluated_fixed_semantic_bytes(plan, request, dependencies)?;
    let hidden = request.hidden_cascade_targets();
    for mutation in mutations {
        total = total
            .checked_add(charged_mutation_semantic_bytes(&hidden, mutation)?)
            .ok_or(StorageValueError::SizeOverflow)?;
    }
    for write in embedding_writes {
        total = total
            .checked_add(write.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
    }
    for event in events {
        total = total
            .checked_add(event.semantic_bytes()?)
            .ok_or(StorageValueError::SizeOverflow)?;
    }
    total
        .checked_add(outcome.semantic_bytes()?)
        .ok_or(StorageValueError::SizeOverflow)
}

/// A mutation's evaluated-command charge. A held hidden cascade
/// predecessor's delete is charged nothing: its prior image is bounded by the
/// cascade's declared maximum, never by this bound (ADR-0424 Amendment 7).
fn charged_mutation_semantic_bytes(
    hidden: &[&EntityTarget],
    mutation: &EntityMutation,
) -> Result<usize, StorageValueError> {
    if mutation.is_delete() && hidden.contains(&mutation.target()) {
        return Ok(0);
    }
    mutation.semantic_bytes()
}

/// The evaluated command's plan, read targets and dependencies. A held
/// hidden cascade predecessor's target and its version dependency are
/// withheld, and the cascade reserve charged in their place at each
/// relationship's maximum child key (ADR-0424 Amendment 7), so the answer
/// depends only on visible rows and the declared maxima.
fn evaluated_fixed_semantic_bytes(
    plan: &ExecutablePlanRef,
    request: &ValidationReadRequest,
    dependencies: &ReadDependencies,
) -> Result<usize, StorageValueError> {
    let mut withheld = 0usize;
    let reserved = if request.cascade_reserve() == 0 {
        0
    } else {
        let visible = request
            .binding_targets()
            .iter()
            .chain(request.root_validation_targets())
            .collect::<std::collections::BTreeSet<_>>();
        for target in request.hidden_cascade_targets() {
            withheld = withheld
                .checked_add(target.semantic_bytes()?)
                .ok_or(StorageValueError::SizeOverflow)?;
            if !visible.contains(target)
                && let Some(expected) = dependencies.entity_expectation(target)
            {
                withheld = withheld
                    .checked_add(
                        crate::ReadDependency::EntityObservation {
                            target: target.clone(),
                            expected,
                        }
                        .semantic_bytes()?,
                    )
                    .ok_or(StorageValueError::SizeOverflow)?;
            }
        }
        // Each reserved child: its read target (key and 8) and a present
        // version dependency (its target, a tag, and 1 + 8).
        request
            .cascade_reserve_key_bytes()
            .checked_mul(2)
            .and_then(|keys| {
                keys.checked_add(request.cascade_reserve().checked_mul(8 + 8 + 1 + 1 + 8)?)
            })
            .ok_or(StorageValueError::SizeOverflow)?
    };
    if !request.passed_over_selection_targets().is_empty() {
        let explicit = request
            .binding_targets()
            .iter()
            .chain(request.root_validation_targets())
            .chain(request.cascade_targets())
            .collect::<std::collections::BTreeSet<_>>();
        for target in request.passed_over_selection_targets() {
            if !explicit.contains(target)
                && let Some(expected) = dependencies.entity_expectation(target)
            {
                withheld = withheld
                    .checked_add(
                        crate::ReadDependency::EntityObservation {
                            target: target.clone(),
                            expected,
                        }
                        .semantic_bytes()?,
                    )
                    .ok_or(StorageValueError::SizeOverflow)?;
            }
        }
    }
    plan.semantic_bytes()
        .and_then(|value| value.checked_add(request.semantic_bytes().ok()?))
        .and_then(|value| value.checked_add(dependencies.semantic_bytes().ok()?))
        .and_then(|value| value.checked_add(4 + 4 + 4))
        .and_then(|value| value.checked_sub(withheld))
        .and_then(|value| value.checked_add(reserved))
        .ok_or(StorageValueError::SizeOverflow)
}

/// Whether `mutations` fit the entity-mutation bound with every cascade
/// child counted at the snapshot's cascade reserve instead (ADR-0424
/// Amendment 6), so the answer depends only on visible mutations and the
/// declared maxima.
#[must_use]
pub fn mutations_within_budget(
    snapshot: &ReadSnapshot,
    mutations: &[EntityMutation],
    budget: EvaluationBudget,
) -> bool {
    let reserve = snapshot.cascade_reserve();
    if reserve == 0 {
        return mutations.len() <= budget.maximum_mutations;
    }
    mutations
        .iter()
        .filter(|mutation| !is_cascade_predecessor(snapshot, mutation.target()))
        .count()
        .checked_add(reserve)
        .is_some_and(|charged| charged <= budget.maximum_mutations)
}

fn is_cascade_predecessor(snapshot: &ReadSnapshot, target: &EntityTarget) -> bool {
    snapshot
        .cascade_predecessors()
        .iter()
        .any(|observation| observation.target() == target)
}

fn validate_evaluated_snapshot_budget(
    snapshot: &ReadSnapshot,
    validation_request: &ValidationReadRequest,
    budget: EvaluationBudget,
) -> Result<(), StorageValueError> {
    // Cascade children count at the reserve, in place of those discovered
    // (ADR-0424 Amendment 6).
    let reserve = validation_request.cascade_reserve();
    let cascade_count = if reserve == 0 {
        validation_request.cascade_targets().len()
    } else {
        reserve
    };
    let target_count = validation_request
        .binding_targets()
        .len()
        .checked_add(validation_request.root_validation_targets().len())
        .and_then(|value| value.checked_add(cascade_count))
        .and_then(|value| value.checked_add(validation_request.range_targets().len()))
        .ok_or(StorageValueError::SizeOverflow)?;
    // Hidden selection witnesses have a sealed, independent bound. A
    // witness already represented by an ordinary target adds no dependency.
    let selection_targets = validation_request.passed_over_selection_targets();
    let selection_only = if selection_targets.is_empty() {
        0
    } else {
        let ordinary_targets = validation_request
            .binding_targets()
            .iter()
            .chain(validation_request.root_validation_targets())
            .chain(validation_request.cascade_targets())
            .collect::<std::collections::BTreeSet<_>>();
        selection_targets
            .iter()
            .filter(|target| !ordinary_targets.contains(target))
            .count()
    };
    let dependencies = snapshot
        .read_dependencies()
        .as_slice()
        .len()
        .checked_sub(selection_only)
        .ok_or(StorageValueError::IdentityMismatch)?;
    let dependency_count = if reserve == 0 {
        dependencies
    } else {
        let visible = validation_request
            .binding_targets()
            .iter()
            .chain(validation_request.root_validation_targets())
            .collect::<std::collections::BTreeSet<_>>();
        let cascade_only = validation_request
            .cascade_targets()
            .iter()
            .filter(|target| {
                !visible.contains(target)
                    && snapshot
                        .read_dependencies()
                        .entity_expectation(target)
                        .is_some()
            })
            .count();
        dependencies
            .checked_sub(cascade_only)
            .and_then(|value| value.checked_add(reserve))
            .ok_or(StorageValueError::SizeOverflow)?
    };
    if target_count > budget.maximum_read_targets
        || dependency_count > budget.maximum_read_dependencies
    {
        return Err(StorageValueError::LimitExceeded);
    }
    Ok(())
}

fn validate_evaluated_mutation(
    snapshot: &ReadSnapshot,
    mutation: &EntityMutation,
    prior_key: Option<&[u8]>,
) -> Result<Vec<u8>, StorageValueError> {
    if mutation.post_image().written_by_contract() != snapshot.plan().contract_version() {
        return Err(StorageValueError::IdentityMismatch);
    }
    let required = match mutation {
        EntityMutation::Create(_) => crate::ExpectedEntityState::Absent,
        EntityMutation::Replace {
            expected_version, ..
        }
        | EntityMutation::Delete {
            expected_version, ..
        } => crate::ExpectedEntityState::Present(*expected_version),
    };
    if snapshot
        .read_dependencies()
        .expected_entity_state(mutation.target())
        != Some(required)
    {
        return Err(StorageValueError::IdentityMismatch);
    }
    let key = mutation.target().canonical_target_key();
    if snapshot.cascade_predecessors().is_empty()
        && prior_key.is_some_and(|prior_key| prior_key >= key.as_slice())
    {
        return Err(StorageValueError::NonCanonicalOrder);
    }
    Ok(key)
}

pub(crate) fn framed_bytes(length: usize) -> Result<usize, StorageValueError> {
    length.checked_add(4).ok_or(StorageValueError::SizeOverflow)
}

pub(crate) fn actor_semantic_bytes(
    actor: &AdmittedActorContext,
) -> Result<usize, StorageValueError> {
    framed_bytes(actor.principal_id().as_str().len())?
        .checked_add(1)
        .and_then(|value| {
            value.checked_add(framed_bytes(actor.tenant_scope().to_canonical_bytes().len()).ok()?)
        })
        .and_then(|value| {
            value.checked_add(if actor.agent_session_id().is_some() {
                1 + 16
            } else {
                1
            })
        })
        .ok_or(StorageValueError::SizeOverflow)
}

macro_rules! redacted_debug {
    ($($type:ty),+ $(,)?) => {
        $(
            impl fmt::Debug for $type {
                fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str(concat!(stringify!($type), "([REDACTED])"))
                }
            }
        )+
    };
}

redacted_debug!(
    StoredAdmittedProvenanceClaimsV1,
    StoredPendingAdmissionV1,
    StoredExecutionFailedV1,
    PreEvaluationCommitContext,
    EntityPostImage,
    EntityMutation,
    EmbeddingWriteIntentV1,
    EventIntent,
    DeclaredOutcome,
    EvaluatedCommand,
    CommitIntent,
    AffectedIndexEpochTargets,
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EntityObservation, IndexRangePrefixBuilder, SnapshotRequest};
    use riffdb_types::{
        AggregateTypeId, CanonicalValue, CommandId, ContractBundleHash, ContractLineage,
        EntityKeyBuilder, EntityTypeId, FieldId, IndexEntryKeyBuilder, IndexId,
        PartitionKeyBuilder, PlanHash,
    };
    use std::mem::size_of;

    fn plan() -> ExecutablePlanRef {
        ExecutablePlanRef::new(
            ContractLineage::new("budget").expect("lineage"),
            ContractVersion::new(1).expect("version"),
            ContractBundleHash::from_bytes([0x11; 32]),
            CommandId::new(1).expect("command"),
            PlanHash::from_bytes([0x22; 32]),
        )
    }

    #[test]
    fn immutable_command_context_and_intent_are_single_shared_handles() {
        assert_eq!(
            size_of::<PreEvaluationCommitContext>(),
            size_of::<Arc<()>>()
        );
        assert_eq!(size_of::<CommitIntent>(), size_of::<Arc<()>>());
    }

    fn target(value: u64) -> EntityTarget {
        let entity_type = EntityTypeId::new(1).expect("entity type");
        let mut key = EntityKeyBuilder::new(entity_type);
        key.push_u64(value).expect("key component");
        EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("matching target")
    }

    fn generation_target(index: IndexId) -> PartitionIndexTarget {
        PartitionIndexTarget::new(
            PartitionKeyBuilder::new(AggregateTypeId::first())
                .finish()
                .expect("partition key"),
            index,
        )
    }

    fn absent_snapshot(plan: &ExecutablePlanRef, targets: &[EntityTarget]) -> ReadSnapshot {
        let request = SnapshotRequest::new(plan.clone(), targets.to_vec(), Vec::new(), Vec::new())
            .expect("snapshot request");
        ReadSnapshot::new(
            &request,
            None,
            targets
                .iter()
                .cloned()
                .map(EntityObservation::Absent)
                .collect(),
            Vec::new(),
            Vec::new(),
        )
        .expect("snapshot")
    }

    fn payload_record(length: usize) -> CanonicalRecord {
        CanonicalRecord::new(vec![(
            FieldId::new(1).expect("field"),
            CanonicalValue::bytes(vec![0xa5; length]).expect("bounded bytes"),
        )])
        .expect("record")
    }

    fn outcome(length: usize) -> DeclaredOutcome {
        DeclaredOutcome::new(OutcomeId::new(1).expect("outcome"), payload_record(length))
            .expect("declared outcome")
    }

    #[test]
    // req: OUT-001
    fn cloned_outcomes_retain_exact_values_and_bytes_after_original_drop() {
        let record = CanonicalRecord::new(vec![(
            FieldId::first(),
            CanonicalValue::list(vec![
                CanonicalValue::string("outcome-value-canary").expect("string"),
                CanonicalValue::Record(payload_record(64)),
            ])
            .expect("nested list"),
        )])
        .expect("record");
        let expected_bytes = encode_canonical_record(&record).expect("canonical bytes");
        let original = DeclaredOutcome::new(OutcomeId::first(), record.clone()).expect("outcome");
        let retained = original.clone();
        drop(original);

        let reconstructed =
            DeclaredOutcome::new(OutcomeId::first(), record.clone()).expect("reconstructed");
        assert_eq!(retained, reconstructed);
        assert_eq!(retained.value(), &record);
        assert_eq!(retained.value_encoded(), expected_bytes);
        assert_eq!(retained.value_encoded_len(), expected_bytes.len());
        assert_eq!(
            retained.semantic_bytes().expect("semantic charge"),
            reconstructed.semantic_bytes().expect("semantic charge")
        );
        assert_ne!(
            retained,
            DeclaredOutcome::new(OutcomeId::new(2).expect("different ID"), record)
                .expect("different identity")
        );
        assert_ne!(retained, outcome(63));
        assert!(!format!("{retained:?}").contains("outcome-value-canary"));
    }

    fn budget_with_semantic_limit(maximum_semantic_bytes: usize) -> EvaluationBudget {
        EvaluationBudget {
            maximum_semantic_bytes,
            ..EvaluationBudget::v1()
        }
    }

    fn embedding_metadata() -> riffdb_types::EmbeddingMetadata {
        riffdb_types::EmbeddingMetadata::new("embedder-a", "v1").expect("embedding metadata")
    }

    #[test]
    fn evaluated_command_retains_only_embedding_intents_bound_to_live_mutations() {
        let plan = plan();
        let mutation_target = target(1);
        let snapshot = absent_snapshot(&plan, std::slice::from_ref(&mutation_target));
        let post_image = EntityPostImage::new(
            mutation_target.clone(),
            plan.contract_version(),
            CanonicalRecord::new(Vec::new()).expect("empty record"),
        )
        .expect("post image");
        let mutation = EntityMutation::Create(post_image);
        let write = EmbeddingWriteIntentV1::new(
            mutation_target.clone(),
            FieldId::new(1).expect("field"),
            embedding_metadata(),
        );

        let evaluated = EvaluatedCommand::new_with_embedding_writes(
            &snapshot,
            vec![mutation],
            vec![write.clone()],
            Vec::new(),
            outcome(0),
            EvaluationBudget::v1(),
        )
        .expect("embedding command");
        assert_eq!(evaluated.embedding_writes(), &[write]);

        let legacy = EvaluatedCommand::new(
            &snapshot,
            evaluated.mutations().to_vec(),
            Vec::new(),
            outcome(0),
            EvaluationBudget::v1(),
        )
        .expect("legacy constructor");
        assert!(legacy.embedding_writes().is_empty());

        assert_eq!(
            EvaluatedCommand::new_with_embedding_writes(
                &snapshot,
                Vec::new(),
                vec![EmbeddingWriteIntentV1::new(
                    mutation_target,
                    FieldId::new(1).expect("field"),
                    embedding_metadata(),
                )],
                Vec::new(),
                outcome(0),
                EvaluationBudget::v1(),
            ),
            Err(StorageValueError::IdentityMismatch)
        );
    }

    #[test]
    fn embedding_intents_are_canonical_bounded_and_redacted() {
        let plan = plan();
        let first_target = target(1);
        let second_target = target(2);
        let snapshot = absent_snapshot(&plan, &[first_target.clone(), second_target.clone()]);
        let mut builder =
            EvaluatedCommandBuilder::new(&snapshot, EvaluationBudget::v1()).expect("builder");
        let second = EmbeddingWriteIntentV1::new(
            second_target,
            FieldId::new(1).expect("field"),
            embedding_metadata(),
        );
        builder
            .push_embedding_write(second.clone())
            .expect("first embedding intent");
        let retained_charge = builder.semantic_bytes;
        assert_eq!(
            builder.push_embedding_write(EmbeddingWriteIntentV1::new(
                first_target,
                FieldId::new(1).expect("field"),
                embedding_metadata(),
            )),
            Err(StorageValueError::NonCanonicalOrder)
        );
        assert_eq!(builder.embedding_writes, vec![second.clone()]);
        assert_eq!(builder.semantic_bytes, retained_charge);
        assert_eq!(format!("{second:?}"), "EmbeddingWriteIntentV1([REDACTED])");
    }

    #[test]
    fn affected_index_epoch_targets_use_the_distinct_shared_prefix_limit() {
        let targets = |count: usize| {
            (1..=count)
                .map(|value| {
                    let index = IndexId::new(u32::try_from(value).expect("test index fits u32"))
                        .expect("nonzero index");
                    generation_target(index)
                })
                .collect::<Vec<_>>()
        };

        let exact = AffectedIndexEpochTargets::new(targets(MAX_AFFECTED_INDEX_EPOCH_TARGETS))
            .expect("exact affected-prefix limit");
        assert_eq!(
            exact.as_slice().len(),
            riffdb_types::MAX_COMMAND_AFFECTED_INDEX_PREFIXES_V1
        );
        assert_eq!(
            AffectedIndexEpochTargets::new(targets(MAX_AFFECTED_INDEX_EPOCH_TARGETS + 1)),
            Err(StorageValueError::LimitExceeded)
        );
    }

    #[test]
    fn unique_targets_accept_the_exact_shared_limit_and_reject_the_next_position() {
        let unique_targets = |count: usize| {
            (1..=count)
                .map(|value| {
                    let index = IndexId::new(u32::try_from(value).expect("test index fits u32"))
                        .expect("nonzero index");
                    let mut prefix = IndexRangePrefixBuilder::new(index);
                    prefix.push_u64(7).expect("unique component");
                    let mut entry = IndexEntryKeyBuilder::new(index);
                    entry.push_u64(7).expect("unique component");
                    UniqueIndexTarget::new(
                        IndexRangeTarget::new(
                            generation_target(index).partition_key().clone(),
                            prefix.finish(),
                        ),
                        entry
                            .finish(
                                target(u64::try_from(value).expect("test entity"))
                                    .key()
                                    .clone(),
                            )
                            .expect("unique entry"),
                    )
                    .expect("unique target")
                })
                .collect::<Vec<_>>()
        };

        let exact = AffectedIndexEpochTargets::with_unique(
            Vec::new(),
            unique_targets(MAX_INDEX_VALIDATION_POSITIONS),
        )
        .expect("exact unique validation-position limit");
        assert_eq!(exact.unique_targets().len(), MAX_INDEX_VALIDATION_POSITIONS);
        assert_eq!(
            AffectedIndexEpochTargets::with_unique(
                Vec::new(),
                unique_targets(MAX_INDEX_VALIDATION_POSITIONS + 1)
            ),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(
            AffectedIndexEpochTargets::with_unique(
                vec![generation_target(IndexId::first())],
                unique_targets(MAX_INDEX_VALIDATION_POSITIONS)
            ),
            Err(StorageValueError::LimitExceeded)
        );
    }

    #[test]
    fn evaluated_builder_accepts_exact_byte_limit_and_rejects_next_unit_before_retaining() {
        let plan = plan();
        let snapshot = absent_snapshot(&plan, &[]);
        let validation_request = snapshot.validation_request();
        let baseline = evaluated_fixed_semantic_bytes(
            snapshot.plan(),
            &validation_request,
            snapshot.read_dependencies(),
        )
        .expect("baseline charge");
        let exact_outcome = outcome(0);
        let next_outcome = outcome(1);
        assert_eq!(
            next_outcome.semantic_bytes(),
            exact_outcome
                .semantic_bytes()
                .and_then(|value| value.checked_add(1).ok_or(StorageValueError::SizeOverflow))
        );
        let limit = baseline + exact_outcome.semantic_bytes().expect("outcome charge");
        let budget = budget_with_semantic_limit(limit);

        let mut exact = EvaluatedCommandBuilder::new(&snapshot, budget).expect("builder");
        exact.set_outcome(exact_outcome).expect("exact outcome");
        let evaluated = exact.finish().expect("exact evaluated command");
        assert_eq!(evaluated.semantic_bytes(), limit);

        let mut over = EvaluatedCommandBuilder::new(&snapshot, budget).expect("builder");
        let retained_charge = over.semantic_bytes;
        assert_eq!(
            over.set_outcome(next_outcome),
            Err(StorageValueError::LimitExceeded)
        );
        assert!(over.outcome.is_none());
        assert_eq!(over.semantic_bytes, retained_charge);
    }

    #[test]
    fn evaluated_builder_rejects_noncanonical_mutation_before_retaining() {
        let plan = plan();
        let high_target = target(2);
        let low_target = target(1);
        let snapshot = absent_snapshot(&plan, &[high_target.clone(), low_target.clone()]);
        let empty = CanonicalRecord::new(Vec::new()).expect("empty record");
        let high = EntityMutation::Create(
            EntityPostImage::new(high_target, plan.contract_version(), empty.clone())
                .expect("post image"),
        );
        let low = EntityMutation::Create(
            EntityPostImage::new(low_target, plan.contract_version(), empty.clone())
                .expect("post image"),
        );
        let mut builder =
            EvaluatedCommandBuilder::new(&snapshot, EvaluationBudget::v1()).expect("builder");
        builder.push_mutation(high).expect("first mutation");
        assert_eq!(
            builder.push_mutation(low),
            Err(StorageValueError::NonCanonicalOrder)
        );
        assert_eq!(builder.mutations.len(), 1);
        builder
            .set_outcome(
                DeclaredOutcome::new(OutcomeId::new(1).expect("outcome"), empty).expect("outcome"),
            )
            .expect("terminal outcome");
        let evaluated = builder.finish().expect("evaluated command");
        assert_eq!(evaluated.mutations().len(), 1);
    }

    #[test]
    fn evaluated_builder_enforces_mutation_byte_limit_before_retaining() {
        let plan = plan();
        let mutation_target = target(1);
        let snapshot = absent_snapshot(&plan, std::slice::from_ref(&mutation_target));
        let validation_request = snapshot.validation_request();
        let baseline = evaluated_fixed_semantic_bytes(
            snapshot.plan(),
            &validation_request,
            snapshot.read_dependencies(),
        )
        .expect("baseline charge");
        let exact = EntityMutation::Create(
            EntityPostImage::new(
                mutation_target.clone(),
                plan.contract_version(),
                payload_record(0),
            )
            .expect("exact post image"),
        );
        let over = EntityMutation::Create(
            EntityPostImage::new(mutation_target, plan.contract_version(), payload_record(1))
                .expect("over post image"),
        );
        assert_eq!(
            over.semantic_bytes(),
            exact
                .semantic_bytes()
                .and_then(|value| value.checked_add(1).ok_or(StorageValueError::SizeOverflow))
        );
        let limit = baseline + exact.semantic_bytes().expect("exact mutation charge");
        let budget = budget_with_semantic_limit(limit);

        let mut exact_builder =
            EvaluatedCommandBuilder::new(&snapshot, budget).expect("exact builder");
        exact_builder
            .push_mutation(exact)
            .expect("exact mutation limit");
        assert_eq!(exact_builder.semantic_bytes, limit);

        let mut over_builder =
            EvaluatedCommandBuilder::new(&snapshot, budget).expect("over builder");
        let retained_charge = over_builder.semantic_bytes;
        assert_eq!(
            over_builder.push_mutation(over),
            Err(StorageValueError::LimitExceeded)
        );
        assert!(over_builder.mutations.is_empty());
        assert!(over_builder.prior_mutation_key.is_none());
        assert_eq!(over_builder.semantic_bytes, retained_charge);
    }

    #[test]
    fn evaluated_builder_enforces_mutation_count_before_retaining() {
        let plan = plan();
        let first_target = target(1);
        let second_target = target(2);
        let snapshot = absent_snapshot(&plan, &[first_target.clone(), second_target.clone()]);
        let empty = CanonicalRecord::new(Vec::new()).expect("empty record");
        let first = EntityMutation::Create(
            EntityPostImage::new(first_target, plan.contract_version(), empty.clone())
                .expect("first post image"),
        );
        let second = EntityMutation::Create(
            EntityPostImage::new(second_target, plan.contract_version(), empty)
                .expect("second post image"),
        );
        let budget = EvaluationBudget {
            maximum_mutations: 1,
            ..EvaluationBudget::v1()
        };
        let mut builder = EvaluatedCommandBuilder::new(&snapshot, budget).expect("builder");
        builder.push_mutation(first).expect("first mutation");
        let retained_charge = builder.semantic_bytes;
        assert_eq!(
            builder.push_mutation(second),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(builder.mutations.len(), 1);
        assert_eq!(builder.semantic_bytes, retained_charge);
    }

    #[test]
    fn evaluated_builder_enforces_event_byte_limit_before_retaining() {
        let plan = plan();
        let snapshot = absent_snapshot(&plan, &[]);
        let validation_request = snapshot.validation_request();
        let baseline = evaluated_fixed_semantic_bytes(
            snapshot.plan(),
            &validation_request,
            snapshot.read_dependencies(),
        )
        .expect("baseline charge");
        let event_type = EventTypeId::new(1).expect("event type");
        let exact = EventIntent::new(event_type, payload_record(0)).expect("exact event");
        let over = EventIntent::new(event_type, payload_record(1)).expect("over event");
        assert_eq!(
            over.semantic_bytes(),
            exact
                .semantic_bytes()
                .and_then(|value| value.checked_add(1).ok_or(StorageValueError::SizeOverflow))
        );
        let limit = baseline + exact.semantic_bytes().expect("exact event charge");
        let budget = budget_with_semantic_limit(limit);

        let mut exact_builder =
            EvaluatedCommandBuilder::new(&snapshot, budget).expect("exact builder");
        exact_builder.push_event(exact).expect("exact event limit");
        assert_eq!(exact_builder.semantic_bytes, limit);

        let mut over_builder =
            EvaluatedCommandBuilder::new(&snapshot, budget).expect("over builder");
        let retained_charge = over_builder.semantic_bytes;
        assert_eq!(
            over_builder.push_event(over),
            Err(StorageValueError::LimitExceeded)
        );
        assert!(over_builder.event_intents.is_empty());
        assert_eq!(over_builder.semantic_bytes, retained_charge);
    }

    #[test]
    fn evaluated_builder_enforces_event_count_before_retaining() {
        let plan = plan();
        let snapshot = absent_snapshot(&plan, &[]);
        let event = EventIntent::new(
            EventTypeId::new(1).expect("event type"),
            CanonicalRecord::new(Vec::new()).expect("empty record"),
        )
        .expect("event");
        let budget = EvaluationBudget {
            maximum_events: 1,
            ..EvaluationBudget::v1()
        };
        let mut builder = EvaluatedCommandBuilder::new(&snapshot, budget).expect("builder");
        builder.push_event(event.clone()).expect("first event");
        let retained_charge = builder.semantic_bytes;
        assert_eq!(
            builder.push_event(event),
            Err(StorageValueError::LimitExceeded)
        );
        assert_eq!(builder.event_intents.len(), 1);
        assert_eq!(builder.semantic_bytes, retained_charge);
    }

    #[test]
    fn evaluated_builder_cannot_finish_without_an_outcome() {
        let plan = plan();
        let snapshot = absent_snapshot(&plan, &[]);
        let builder =
            EvaluatedCommandBuilder::new(&snapshot, EvaluationBudget::v1()).expect("builder");
        assert_eq!(builder.finish(), Err(StorageValueError::InvalidShape));
    }
}
