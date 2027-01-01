#![expect(
    clippy::expect_used,
    reason = "validated exact-text batches retain the indexed entity selected for provider work"
)]

//! Background-owned exact text result-set provider for generated RiffQL.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use riffdb_policy::{MAX_PROJECTED_POLICY_CANDIDATES_V1, PolicyScopedView};
use riffdb_projection::{
    AdmittedLongPatternBuilderV1, ExactPredicatePartitionIndexV4, ExactPredicatePartitionIndexV5,
    ExactPredicateProviderBindingV1, ExactPredicateProviderBindingV2, ExactPredicateProviderRowV1,
    ExactTextPartitionIndexV2, ExactTextPartitionIndexV3, ExactTextRebuildAdmissionErrorV1,
    LongPatternAdmissionErrorV1, LongPatternPartitionV1, LongPatternProviderErrorV1,
    MAX_EXACT_PREDICATE_CHECKPOINT_BYTES_V4, MAX_LONG_PATTERN_CHECKPOINT_BYTES_V1,
    ProviderEpochObservationV1, ProviderLifecycleV1, ResultSetEpochContextV1,
    ResultSetEpochRequirementV1, TokenizedTextAdmissionErrorV1, TokenizedTextConfigV1,
    TokenizedTextFieldV1, TokenizedTextMutationV1, TokenizedTextPartitionIndexV1,
    negotiate_result_set_epoch_v1,
};
use riffdb_query_executor::{
    ExactTextResultSetV1, LongPatternCandidateBatch, QueryRow,
    execute_exact_predicate_result_set_v1, execute_exact_text_filtered_result_set_v1,
    execute_exact_text_result_set_v1, execute_nullable_exact_predicate_result_set_v1,
    execute_tokenized_text_v1, execute_tokenized_text_with_vector_v1,
};
use riffdb_query_ir::{
    ExactComparisonProfileV1, ExactPredicateNodeV1, ExactReferenceCellV1, ExactScalarV1,
    QueryAccessKind, QueryAccessStep,
};
use riffdb_service::{
    CURSOR_LIFETIME, CursorMonotonicClock, CursorTick, ExactPredicateProjectionPort,
    ExactPredicateProjectionRequest, ExactPredicateProjectionResult, ExactTextProjectionPort,
    ExactTextProjectionPortError, ExactTextProjectionRequest, ExactTextProjectionResult,
    ExactTextProjectionRow, LongPatternProjectionPort, LongPatternProjectionRequest,
    NullableExactPredicateProjectionRequest, TokenizedTextProjectionPort,
    TokenizedTextProjectionRequest,
};
use riffdb_storage_api::{
    AuthoritativeEntityPartitionScanRequest, AuthoritativeIndexScanPage,
    AuthoritativeIndexScanRequest, CatalogRepository, EntityTarget, IndexRangePrefixBuilder,
    IndexRangeTarget, SnapshotFenceReader, StorageScanLimit,
};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, CapabilityId, CommitSequence,
    EXACT_PREDICATE_PROVIDER_STATE_SCHEMA_HASH_V5, EntityKey, ExactTextProfileV1, FieldId,
    FrontierPosition, HashDomain, PartitionKey, PartitionKeyHash, ProjectionGeneration,
    ProjectionProviderPolicyModeV1, decode_canonical_value, encode_canonical_value, hash,
    hash_entity_key, hash_partition_key,
};

use crate::exact_provider_graph::{ProviderAdmissionError, ProviderOwnershipGraph};
use crate::exact_provider_owner::{CapturedProviderSlot, OwnedProviderSlot, ProviderOwner};

// Capture only the exact immutable frontier; do not decode a command row.
fn read_application_head_snapshot(
    storage: &ProjectionReadSource,
    snapshot_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<
    (FrontierPosition, riffdb_storage_redb::RedbOwnedSnapshot),
    riffdb_storage_api::StorageError,
> {
    use riffdb_storage_api::{SnapshotFenceReader, StorageError, StorageErrorKind};
    let _work = budget
        .reserve(32 * 1024)
        .map_err(|_| StorageError::new(StorageErrorKind::Unavailable, None))?;
    let snapshot = storage.pin_admitted_v1(snapshot_budget)?;
    let head = snapshot.application_frontier()?.map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    );
    Ok((head, snapshot))
}

fn read_application_head(
    storage: &ProjectionReadSource,
    snapshot_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<FrontierPosition, riffdb_storage_api::StorageError> {
    read_application_head_snapshot(storage, snapshot_budget, budget).map(|(head, _)| head)
}
use crate::projection_read_source::ProjectionReadSource;

#[path = "exact_text_catch_up.rs"]
mod catch_up;
#[path = "exact_provider_checkpoint_bytes.rs"]
mod checkpoint_buffers;
#[cfg(feature = "test-fixtures")]
use crate::exact_text_probe::{ExactProviderTestPoint as TestPoint, observe as observe_test_point};
use catch_up::{CandidatePopulation, CapturedSource, Selected};
#[path = "exact_source_rows.rs"]
mod source_rows;
use source_rows::{GuardedSourceRows, SourceRowsWork};
#[cfg(test)]
#[path = "exact_source_rows_tests.rs"]
mod source_rows_tests;

const POLL_INTERVAL: Duration = Duration::from_millis(10);
const MAX_REGISTERED_EXACT_PARTITIONS: usize = 256;
// Full internal-node capacity per entry is conservative even at minimum
// occupancy. The fixed allowance includes all five complete bounded maps.
const _: () = assert!(
    5 * (MAX_REGISTERED_EXACT_PARTITIONS + 1)
        * (2 * (11
            * (std::mem::size_of::<SlotKey>()
                + std::mem::size_of::<RegistryEntry<ExactTextSlot>>())
            + 12 * std::mem::size_of::<usize>()
            + 128)
            + 256)
        + 2 * std::mem::size_of::<crate::exact_provider_generation::ProviderGenerationIssuer>()
        + 2 * std::mem::align_of::<crate::exact_provider_generation::ProviderGenerationIssuer>()
        + 256
        < 8 * 1024 * 1024
);
const REBUILD_PAGE_ROWS: u16 = 500;
const CHECKPOINT_MAGIC: &[u8; 4] = b"RXAC";
const CHECKPOINT_FORMAT_V1: u16 = 1;
const SLOT_KEY_BYTES: usize = 32 + 32 + 32 + 1 + 16 + 8;
const CHECKPOINT_SLOT_OFFSET: usize = 16;
const CHECKPOINT_LENGTH_OFFSET: usize = CHECKPOINT_SLOT_OFFSET + SLOT_KEY_BYTES;
const CHECKPOINT_HEADER_BYTES: usize = CHECKPOINT_LENGTH_OFFSET + 4;
const CHECKPOINT_DIGEST_BYTES: usize = 32;
const MAX_ACTIVATION_CHECKPOINT_BYTES: usize =
    CHECKPOINT_HEADER_BYTES + MAX_PROVIDER_CHECKPOINT_BYTES + CHECKPOINT_DIGEST_BYTES;
const MAX_PROVIDER_CHECKPOINT_BYTES: usize =
    if MAX_EXACT_PREDICATE_CHECKPOINT_BYTES_V4 > MAX_LONG_PATTERN_CHECKPOINT_BYTES_V1 {
        MAX_EXACT_PREDICATE_CHECKPOINT_BYTES_V4
    } else {
        MAX_LONG_PATTERN_CHECKPOINT_BYTES_V1
    };

#[path = "exact_provider_key.rs"]
mod provider_key;
use provider_key::SlotKey;
#[path = "exact_provider_access.rs"]
mod provider_access;
#[path = "exact_provider_registry.rs"]
mod provider_registry;
use provider_access::ProviderAccess;
use provider_registry::{
    ExactProviderRegistries, ProviderFamily, RegisteredSlotKeys, RegistryEntry,
};
type ExactTextSourceRow = (String, Option<CanonicalValue>, CanonicalRecord);
type ExactTextSourceRows = BTreeMap<riffdb_types::EntityKey, ExactTextSourceRow>;
type ExactPredicateSourceRows = Vec<ExactPredicateProviderRowV1>;

struct ExactTextRegistration {
    query: riffdb_types::OwnedCapacitySharedV1<riffdb_query_module::CompiledExactTextResultSetV1>,
    partition_key: PartitionKey,
    partition_value: CanonicalValue,
    policy_shape: riffdb_types::ApplicationRoleHash,
    row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
}

struct TokenizedTextRegistration {
    query:
        riffdb_types::OwnedCapacitySharedV1<riffdb_query_module::CompiledTokenizedTextResultSetV1>,
    partition_key: PartitionKey,
    partition_value: CanonicalValue,
    policy_shape: riffdb_types::ApplicationRoleHash,
    row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
}

struct ExactPredicateRegistration {
    query:
        riffdb_types::OwnedCapacitySharedV1<riffdb_query_module::CompiledExactPredicateResultSetV1>,
    partition_key: PartitionKey,
    partition_value: CanonicalValue,
    policy_shape: riffdb_types::ApplicationRoleHash,
    row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
}

struct NullableExactPredicateRegistration {
    query: riffdb_types::OwnedCapacitySharedV1<
        riffdb_query_module::CompiledNullableExactPredicateResultSetV1,
    >,
    partition_key: PartitionKey,
    partition_value: CanonicalValue,
    policy_shape: riffdb_types::ApplicationRoleHash,
    row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
}

struct LongPatternRegistration {
    program: riffdb_types::OwnedCapacitySharedV1<riffdb_query_ir::QueryAccessProgramV1>,
    step_index: usize,
    partition_key: PartitionKey,
    partition_value: CanonicalValue,
    policy_shape: riffdb_types::ApplicationRoleHash,
    row_policy: riffdb_types::OwnedCapacitySharedV1<PolicyScopedView>,
}

impl LongPatternRegistration {
    fn from_request(
        request: &LongPatternProjectionRequest,
    ) -> Result<Self, ExactTextProjectionPortError> {
        let step_index = request
            .program()
            .steps()
            .iter()
            .position(|step| step == request.step())
            .ok_or(ExactTextProjectionPortError::Integrity)?;
        Ok(Self {
            program: (request.program()).clone(),
            step_index,
            partition_key: request.partition_key().clone(),
            partition_value: request.partition_value().clone(),
            policy_shape: request.policy_shape(),
            row_policy: request.row_policy().clone(),
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "the checked index selects one immutable compiled program step"
    )]
    fn step(&self) -> &QueryAccessStep {
        self.program
            .steps()
            .get(self.step_index)
            .expect("checked immutable step")
    }

    fn row_policy_identity(&self) -> Option<(CapabilityId, NonZeroU64)> {
        self.row_policy.internal_capability_identity()
    }

    fn synthetic_plan_identity(&self) -> riffdb_types::QueryPlanHash {
        let mut bytes = [0; 64];
        bytes[..32].copy_from_slice(self.program.identity().hash().as_bytes());
        let length =
            if let QueryAccessKind::LongPatternCandidate { pattern, .. } = self.step().access() {
                bytes[32..].copy_from_slice(pattern.descriptor().digest().as_bytes());
                64
            } else {
                32
            };
        riffdb_types::QueryPlanHash::from_bytes(
            *hash(HashDomain::QueryPlan, &bytes[..length]).as_bytes(),
        )
    }

    fn key(&self) -> SlotKey {
        slot_key(
            self.synthetic_plan_identity(),
            hash_partition_key(self.partition_key.as_bytes()),
            self.policy_shape,
            self.row_policy_identity(),
        )
    }

    fn matches(&self, request: &LongPatternProjectionRequest) -> bool {
        self.program.identity() == request.program().identity()
            && self.step() == request.step()
            && self.partition_key == *request.partition_key()
            && self.partition_value == *request.partition_value()
            && self.policy_shape == request.policy_shape()
            && self.row_policy_identity() == request.row_policy().internal_capability_identity()
    }
}

impl NullableExactPredicateRegistration {
    fn from_request(request: &NullableExactPredicateProjectionRequest) -> Self {
        Self {
            query: (request.query()).clone(),
            partition_key: request.partition_key().clone(),
            partition_value: request.partition_value().clone(),
            policy_shape: request.policy_shape(),
            row_policy: request.row_policy().clone(),
        }
    }

    fn key(&self) -> SlotKey {
        slot_key(
            self.query.identity(),
            hash_partition_key(self.partition_key.as_bytes()),
            self.policy_shape,
            self.row_policy_identity(),
        )
    }

    fn row_policy_identity(&self) -> Option<(CapabilityId, NonZeroU64)> {
        self.row_policy.internal_capability_identity()
    }

    fn matches(&self, request: &NullableExactPredicateProjectionRequest) -> bool {
        self.query.identity() == request.query().identity()
            && self.partition_key == *request.partition_key()
            && self.partition_value == *request.partition_value()
            && self.policy_shape == request.policy_shape()
            && self.row_policy_identity() == request.row_policy().internal_capability_identity()
    }
}

trait ExactPredicateRegistrationView {
    fn identity(&self) -> riffdb_types::QueryPlanHash;
    fn policy_shape(&self) -> riffdb_types::ApplicationRoleHash;
    fn access_program(&self) -> &riffdb_query_ir::QueryAccessProgramV1;
    fn partition_key(&self) -> &PartitionKey;
    fn partition_value(&self) -> &CanonicalValue;
    fn row_policy(&self) -> &PolicyScopedView;
    fn referenced_profiles(
        &self,
        work: &mut SourceRowsWork,
    ) -> Result<BTreeMap<FieldId, ExactComparisonProfileV1>, RebuildFailure>;
    fn max_candidates(&self) -> u32;
}

impl ExactPredicateRegistrationView for ExactPredicateRegistration {
    fn identity(&self) -> riffdb_types::QueryPlanHash {
        self.query.identity()
    }
    fn policy_shape(&self) -> riffdb_types::ApplicationRoleHash {
        self.policy_shape
    }

    fn access_program(&self) -> &riffdb_query_ir::QueryAccessProgramV1 {
        self.query.representative_program()
    }

    fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }

    fn partition_value(&self) -> &CanonicalValue {
        &self.partition_value
    }

    fn row_policy(&self) -> &PolicyScopedView {
        &self.row_policy
    }

    fn referenced_profiles(
        &self,
        work: &mut SourceRowsWork,
    ) -> Result<BTreeMap<FieldId, ExactComparisonProfileV1>, RebuildFailure> {
        predicate_referenced_profiles(self.query.program(), work)
    }

    fn max_candidates(&self) -> u32 {
        self.query.program().provider_requirement().max_candidates()
    }
}

impl ExactPredicateRegistrationView for NullableExactPredicateRegistration {
    fn identity(&self) -> riffdb_types::QueryPlanHash {
        self.query.identity()
    }
    fn policy_shape(&self) -> riffdb_types::ApplicationRoleHash {
        self.policy_shape
    }

    fn access_program(&self) -> &riffdb_query_ir::QueryAccessProgramV1 {
        self.query.representative_program()
    }

    fn partition_key(&self) -> &PartitionKey {
        &self.partition_key
    }

    fn partition_value(&self) -> &CanonicalValue {
        &self.partition_value
    }

    fn row_policy(&self) -> &PolicyScopedView {
        &self.row_policy
    }

    fn referenced_profiles(
        &self,
        work: &mut SourceRowsWork,
    ) -> Result<BTreeMap<FieldId, ExactComparisonProfileV1>, RebuildFailure> {
        nullable_predicate_referenced_profiles(self.query.program(), work)
    }

    fn max_candidates(&self) -> u32 {
        self.query.program().provider_requirement().max_candidates()
    }
}

impl ExactPredicateRegistration {
    fn from_request(request: &ExactPredicateProjectionRequest) -> Self {
        Self {
            query: (request.query()).clone(),
            partition_key: request.partition_key().clone(),
            partition_value: request.partition_value().clone(),
            policy_shape: request.policy_shape(),
            row_policy: request.row_policy().clone(),
        }
    }

    fn key(&self) -> SlotKey {
        slot_key(
            self.query.identity(),
            hash_partition_key(self.partition_key.as_bytes()),
            self.policy_shape,
            self.row_policy_identity(),
        )
    }

    fn row_policy_identity(&self) -> Option<(CapabilityId, NonZeroU64)> {
        self.row_policy.internal_capability_identity()
    }

    fn matches(&self, request: &ExactPredicateProjectionRequest) -> bool {
        self.query.identity() == request.query().identity()
            && self.partition_key == *request.partition_key()
            && self.partition_value == *request.partition_value()
            && self.policy_shape == request.policy_shape()
            && self.row_policy_identity() == request.row_policy().internal_capability_identity()
    }
}

impl ExactTextRegistration {
    fn from_request(request: &ExactTextProjectionRequest) -> Self {
        Self {
            query: (request.query()).clone(),
            partition_key: request.partition_key().clone(),
            partition_value: request.partition_value().clone(),
            policy_shape: request.policy_shape(),
            row_policy: request.row_policy().clone(),
        }
    }

    fn key(&self) -> SlotKey {
        slot_key(
            self.query.identity(),
            hash_partition_key(self.partition_key.as_bytes()),
            self.policy_shape,
            self.row_policy_identity(),
        )
    }

    fn row_policy_identity(&self) -> Option<(CapabilityId, NonZeroU64)> {
        self.row_policy.internal_capability_identity()
    }

    fn matches(&self, request: &ExactTextProjectionRequest) -> bool {
        self.query.identity() == request.query().identity()
            && self.partition_key == *request.partition_key()
            && self.partition_value == *request.partition_value()
            && self.policy_shape == request.policy_shape()
            && self.row_policy_identity() == request.row_policy().internal_capability_identity()
    }
}

impl TokenizedTextRegistration {
    fn from_request(request: &TokenizedTextProjectionRequest) -> Self {
        Self {
            query: (request.query()).clone(),
            partition_key: request.partition_key().clone(),
            partition_value: request.partition_value().clone(),
            policy_shape: request.policy_shape(),
            row_policy: request.row_policy().clone(),
        }
    }

    fn key(&self) -> SlotKey {
        slot_key(
            self.query.identity(),
            hash_partition_key(self.partition_key.as_bytes()),
            self.policy_shape,
            self.row_policy_identity(),
        )
    }

    fn row_policy_identity(&self) -> Option<(CapabilityId, NonZeroU64)> {
        self.row_policy.internal_capability_identity()
    }

    fn matches(&self, request: &TokenizedTextProjectionRequest) -> bool {
        self.query.identity() == request.query().identity()
            && self.partition_key == *request.partition_key()
            && self.partition_value == *request.partition_value()
            && self.policy_shape == request.policy_shape()
            && self.row_policy_identity() == request.row_policy().internal_capability_identity()
    }
}

enum ExactTextSlotState {
    Building,
    Rebuilding(ProjectionGeneration),
    Ready(riffdb_types::OwnedCapacitySharedV1<Selected<ExactTextProviderState>>),
    BoundExceeded {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    Unavailable {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    IntegrityFailure,
}

#[derive(Clone)]
enum ExactTextProviderState {
    V2(riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<ExactTextPartitionIndexV2>),
    V3(riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<ExactTextPartitionIndexV3>),
}

impl PartialEq for ExactTextProviderState {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::V2(left), Self::V2(right)) => **left == **right,
            (Self::V3(left), Self::V3(right)) => **left == **right,
            _ => false,
        }
    }
}
impl Eq for ExactTextProviderState {}

impl ExactTextProviderState {
    fn partition(&self) -> PartitionKeyHash {
        match self {
            Self::V2(provider) => provider.partition(),
            Self::V3(provider) => provider.partition(),
        }
    }

    fn generation(&self) -> ProjectionGeneration {
        match self {
            Self::V2(provider) => provider.generation(),
            Self::V3(provider) => provider.generation(),
        }
    }

    fn frontier(&self) -> Option<CommitSequence> {
        match self {
            Self::V2(provider) => provider.frontier(),
            Self::V3(provider) => provider.frontier(),
        }
    }

    fn checkpoint_bytes(
        &self,
        budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<
        checkpoint_buffers::CheckpointBytes,
        riffdb_projection::ExactTextRebuildAdmissionErrorV1,
    > {
        match self {
            Self::V2(provider) => provider.to_checkpoint_bytes_admitted_v1(budget),
            Self::V3(provider) => provider.to_checkpoint_bytes_admitted_v1(budget),
        }
    }
}

struct ExactTextSlot {
    registration: ExactTextRegistration,
    checkpoint: PathBuf,
    state: Mutex<ExactTextSlotState>,
    owner: ProviderOwner,
    /// A request is waiting on this slot's first or next publication.
    demanded: AtomicBool,
}

enum TokenizedTextSlotState {
    Building,
    Rebuilding(TokenizedTextEpochs),
    Ready(TokenizedTextEpochs),
    BoundExceeded {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    Unavailable {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    IntegrityFailure,
}

type AdmittedTokenizedProvider =
    riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<TokenizedTextPartitionIndexV1>;

struct TokenizedTextEpochs {
    providers: VecDeque<AdmittedTokenizedProvider>,
    observed_unchanged_head: Option<CommitSequence>,
    source_pin: Option<riffdb_storage_redb::RedbDerivedSourcePin>,
}

impl TokenizedTextEpochs {
    fn one(provider: AdmittedTokenizedProvider) -> Self {
        let frontier = provider.frontier();
        Self {
            providers: VecDeque::from([provider]),
            observed_unchanged_head: frontier,
            source_pin: None,
        }
    }

    fn current(&self) -> Option<&TokenizedTextPartitionIndexV1> {
        self.providers.back().map(|provider| &**provider)
    }

    fn is_fresh_at(&self, head: CommitSequence) -> bool {
        let Some(frontier) = self
            .current()
            .and_then(TokenizedTextPartitionIndexV1::frontier)
        else {
            return false;
        };
        frontier == head
            || self
                .observed_unchanged_head
                .is_some_and(|unchanged| head >= frontier && head <= unchanged)
    }

    fn select_shared(
        &self,
        pinned: Option<(CommitSequence, ProjectionGeneration)>,
    ) -> Option<AdmittedTokenizedProvider> {
        match pinned {
            None => self.providers.back().cloned(),
            Some((epoch, generation)) => {
                let latest_unchanged = self.observed_unchanged_head;
                let latest_idx = self.providers.len().saturating_sub(1);
                self.providers
                    .iter()
                    .enumerate()
                    .find(|(idx, provider)| {
                        if provider.generation() != generation {
                            return false;
                        }
                        let Some(frontier) = provider.frontier() else {
                            return false;
                        };
                        if frontier == epoch {
                            return true;
                        }
                        *idx == latest_idx
                            && latest_unchanged
                                .is_some_and(|unchanged| epoch > frontier && epoch <= unchanged)
                    })
                    .map(|(_, provider)| provider.clone())
            }
        }
    }

    fn push(&mut self, provider: AdmittedTokenizedProvider, retained: usize) {
        self.observed_unchanged_head = provider.frontier();
        self.providers.push_back(provider);
        while self.providers.len() > retained.max(1) {
            self.providers.pop_front();
        }
    }
}

// Retains the actual immutable epoch even after the bounded discovery ring
// advances. All referenced allocations already own charges; only this closed
// metadata allocation and its accounting Arc need an additional admission.
struct RetainedTokenizedEpoch {
    provider: AdmittedTokenizedProvider,
    observed_epoch: CommitSequence,
    slot: CapturedProviderSlot<TokenizedTextSlot>,
    // Last: retained data and explicit capture pin drop before accounting.
    _charge: riffdb_types::exact_provider_budget_v1::SharedOwnershipCharge,
}

impl RetainedTokenizedEpoch {
    fn matches(&self, slot: &TokenizedTextSlot, request: &TokenizedTextProjectionRequest) -> bool {
        self.slot.owner.same_owner(&slot.owner)
            && self.slot.registration.matches(request)
            && request.pinned_snapshot() == Some((self.observed_epoch, self.provider.generation()))
    }
}

const fn retained_tokenized_metadata_bytes() -> u64 {
    const fn arc<T>() -> usize {
        2 * (std::mem::size_of::<T>() + 2 * std::mem::size_of::<usize>())
            + 2 * std::mem::align_of::<T>()
            + 256
    }
    (arc::<RetainedTokenizedEpoch>()
        + arc::<riffdb_types::exact_provider_budget_v1::OwnershipCharge>()) as u64
}

const TOKENIZED_TRANSIENT_BACKOFF_INITIAL: Duration = Duration::from_millis(25);
const TOKENIZED_TRANSIENT_BACKOFF_MAX: Duration = Duration::from_millis(1_000);

#[derive(Clone, Copy, Debug)]
struct TokenizedTransientBackoff {
    head: CommitSequence,
    attempts: u32,
    retry_after: Instant,
}

impl TokenizedTransientBackoff {
    fn next(previous: Option<Self>, head: CommitSequence, now: Instant) -> Self {
        let attempts = match previous {
            Some(prev) if prev.head == head => prev.attempts.saturating_add(1),
            _ => 1,
        };
        let shift = attempts.saturating_sub(1).min(6);
        let delay = TOKENIZED_TRANSIENT_BACKOFF_INITIAL
            .saturating_mul(1_u32 << shift)
            .min(TOKENIZED_TRANSIENT_BACKOFF_MAX);
        Self {
            head,
            attempts,
            retry_after: now + delay,
        }
    }

    fn is_cooling_down(&self, head: CommitSequence, now: Instant) -> bool {
        self.head == head && now < self.retry_after
    }
}

struct TokenizedTextSlot {
    registration: TokenizedTextRegistration,
    checkpoint: PathBuf,
    state: Mutex<TokenizedTextSlotState>,
    transient_backoff: Mutex<Option<TokenizedTransientBackoff>>,
    owner: ProviderOwner,
    /// A request is waiting on this slot's first or next publication.
    demanded: AtomicBool,
}

type AdmittedPredicateProviderV4 =
    riffdb_types::exact_provider_budget_v1::ProviderAllocation<ExactPredicatePartitionIndexV4>;
type AdmittedPredicateProviderV5 =
    riffdb_types::exact_provider_budget_v1::ProviderAllocation<ExactPredicatePartitionIndexV5>;

enum ExactPredicateSlotState {
    Building,
    Rebuilding(ProjectionGeneration),
    Ready(riffdb_types::OwnedCapacitySharedV1<Selected<AdmittedPredicateProviderV4>>),
    BoundExceeded {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    Unavailable {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    IntegrityFailure,
}

enum NullableExactPredicateSlotState {
    Building,
    Rebuilding(ProjectionGeneration),
    Ready(riffdb_types::OwnedCapacitySharedV1<Selected<AdmittedPredicateProviderV5>>),
    BoundExceeded {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    Unavailable {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    IntegrityFailure,
}

struct ExactPredicateSlot {
    registration: ExactPredicateRegistration,
    checkpoint: PathBuf,
    state: Mutex<ExactPredicateSlotState>,
    owner: ProviderOwner,
    /// A request is waiting on this slot's first or next publication.
    demanded: AtomicBool,
}

struct NullableExactPredicateSlot {
    registration: NullableExactPredicateRegistration,
    checkpoint: PathBuf,
    state: Mutex<NullableExactPredicateSlotState>,
    owner: ProviderOwner,
    /// A request is waiting on this slot's first or next publication.
    demanded: AtomicBool,
}

struct LongPatternProviderState {
    provider:
        riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<LongPatternPartitionV1>,
    generation: ProjectionGeneration,
    frontier: CommitSequence,
}

struct RetainedLongPatternEpoch {
    state: LongPatternProviderState,
    slot: CapturedProviderSlot<LongPatternSlot>,
    // Last: provider data and its capture drop before metadata accounting.
    _charge: riffdb_types::exact_provider_budget_v1::SharedOwnershipCharge,
}

impl RetainedLongPatternEpoch {
    fn matches(&self, slot: &LongPatternSlot, request: &LongPatternProjectionRequest) -> bool {
        self.slot.owner.same_owner(&slot.owner)
            && self.slot.registration.matches(request)
            && request.pinned_epoch() == Some(self.state.frontier)
    }
}

const fn retained_long_pattern_metadata_bytes() -> u64 {
    const fn arc<T>() -> usize {
        2 * (std::mem::size_of::<T>() + 2 * std::mem::size_of::<usize>())
            + 2 * std::mem::align_of::<T>()
            + 256
    }
    (arc::<RetainedLongPatternEpoch>()
        + arc::<riffdb_types::exact_provider_budget_v1::OwnershipCharge>()) as u64
}

impl LongPatternProviderState {
    fn capture(&self) -> Self {
        Self {
            provider: self.provider.clone(),
            generation: self.generation,
            frontier: self.frontier,
        }
    }
}

struct LongPatternEpochs {
    providers: VecDeque<Box<LongPatternProviderState>>,
    observed_unchanged_head: Option<CommitSequence>,
    source_pin: Option<riffdb_storage_redb::RedbDerivedSourcePin>,
}

impl LongPatternEpochs {
    fn one(provider: LongPatternProviderState) -> Self {
        let frontier = provider.frontier;
        Self {
            providers: VecDeque::from([Box::new(provider)]),
            observed_unchanged_head: Some(frontier),
            source_pin: None,
        }
    }

    fn current(&self) -> Option<&LongPatternProviderState> {
        self.providers.back().map(Box::as_ref)
    }

    fn is_fresh_at(&self, head: CommitSequence) -> bool {
        let Some(frontier) = self.current().map(|provider| provider.frontier) else {
            return false;
        };
        frontier == head
            || self
                .observed_unchanged_head
                .is_some_and(|unchanged| head >= frontier && head <= unchanged)
    }

    fn select_shared(&self, pinned: Option<CommitSequence>) -> Option<LongPatternProviderState> {
        match pinned {
            None => self.current().map(LongPatternProviderState::capture),
            Some(epoch) => {
                if let Some(found) = self
                    .providers
                    .iter()
                    .find(|provider| provider.frontier == epoch)
                {
                    return Some(found.capture());
                }
                let current = self.current()?;
                if self
                    .observed_unchanged_head
                    .is_some_and(|unchanged| epoch > current.frontier && epoch <= unchanged)
                {
                    return Some(LongPatternProviderState {
                        provider: current.provider.clone(),
                        generation: current.generation,
                        frontier: epoch,
                    });
                }
                None
            }
        }
    }

    fn push(&mut self, provider: LongPatternProviderState, retained: usize) {
        self.observed_unchanged_head = Some(provider.frontier);
        self.providers.push_back(Box::new(provider));
        while self.providers.len() > retained.max(1) {
            self.providers.pop_front();
        }
    }
}

enum LongPatternSlotState {
    Building,
    Rebuilding(LongPatternEpochs),
    Ready(LongPatternEpochs),
    Unavailable {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    BoundExceeded {
        observed_head: CommitSequence,
        prior_generation: ProjectionGeneration,
    },
    IntegrityFailure,
}

struct LongPatternSlot {
    registration: LongPatternRegistration,
    checkpoint: PathBuf,
    state: Mutex<LongPatternSlotState>,
    owner: ProviderOwner,
    /// A request is waiting on this slot's first or next publication.
    demanded: AtomicBool,
}

impl OwnedProviderSlot for LongPatternSlot {
    fn provider_owner(&self) -> &ProviderOwner {
        &self.owner
    }
}

impl LongPatternSlot {
    fn new(
        registration: LongPatternRegistration,
        checkpoint: PathBuf,
        owner: ProviderOwner,
    ) -> Self {
        Self {
            registration,
            owner,
            checkpoint,
            state: Mutex::new(LongPatternSlotState::Building),
            // Registration happens only on behalf of a waiting request.
            demanded: AtomicBool::new(true),
        }
    }
}

impl OwnedProviderSlot for ExactTextSlot {
    fn provider_owner(&self) -> &ProviderOwner {
        &self.owner
    }
}

impl ExactTextSlot {
    fn new(registration: ExactTextRegistration, checkpoint: PathBuf, owner: ProviderOwner) -> Self {
        Self {
            registration,
            owner,
            checkpoint,
            state: Mutex::new(ExactTextSlotState::Building),
            // Registration happens only on behalf of a waiting request.
            demanded: AtomicBool::new(true),
        }
    }
}

impl OwnedProviderSlot for TokenizedTextSlot {
    fn provider_owner(&self) -> &ProviderOwner {
        &self.owner
    }
}

impl TokenizedTextSlot {
    fn new(
        registration: TokenizedTextRegistration,
        checkpoint: PathBuf,
        owner: ProviderOwner,
    ) -> Self {
        Self {
            registration,
            owner,
            checkpoint,
            state: Mutex::new(TokenizedTextSlotState::Building),
            transient_backoff: Mutex::new(None),
            // Registration happens only on behalf of a waiting request.
            demanded: AtomicBool::new(true),
        }
    }
}

impl OwnedProviderSlot for ExactPredicateSlot {
    fn provider_owner(&self) -> &ProviderOwner {
        &self.owner
    }
}

impl ExactPredicateSlot {
    fn new(
        registration: ExactPredicateRegistration,
        checkpoint: PathBuf,
        owner: ProviderOwner,
    ) -> Self {
        Self {
            registration,
            owner,
            checkpoint,
            state: Mutex::new(ExactPredicateSlotState::Building),
            // Registration happens only on behalf of a waiting request.
            demanded: AtomicBool::new(true),
        }
    }
}

impl OwnedProviderSlot for NullableExactPredicateSlot {
    fn provider_owner(&self) -> &ProviderOwner {
        &self.owner
    }
}

impl NullableExactPredicateSlot {
    fn new(
        registration: NullableExactPredicateRegistration,
        checkpoint: PathBuf,
        owner: ProviderOwner,
    ) -> Self {
        Self {
            registration,
            owner,
            checkpoint,
            state: Mutex::new(NullableExactPredicateSlotState::Building),
            // Registration happens only on behalf of a waiting request.
            demanded: AtomicBool::new(true),
        }
    }
}

/// Dynamic exact providers registered only from immutable compiled named plans.
pub(crate) struct ExactTextRuntime {
    storage: ProjectionReadSource,
    root: PathBuf,
    root_identity: crate::exact_provider_checkpoint_custody::CheckpointDirectoryIdentity,
    predicate_root: PathBuf,
    predicate_root_identity: crate::exact_provider_checkpoint_custody::CheckpointDirectoryIdentity,
    history_incarnation: u64,
    generations: crate::exact_provider_generation::ProviderGenerationIssuer,
    registries: Mutex<ExactProviderRegistries>,
    cursor_clock: Arc<dyn CursorMonotonicClock>,
    tokenized_root: PathBuf,
    tokenized_root_identity: crate::exact_provider_checkpoint_custody::CheckpointDirectoryIdentity,
    long_pattern_root: PathBuf,
    long_pattern_root_identity:
        crate::exact_provider_checkpoint_custody::CheckpointDirectoryIdentity,
    cleanup_work: Mutex<riffdb_types::exact_provider_budget_v1::Reservation>,
    ownership_graph: ProviderOwnershipGraph,
    /// At least one slot carries request demand the worker has not yet served.
    demand_pending: AtomicBool,
}

impl ExactTextRuntime {
    pub(crate) fn open(
        storage: ProjectionReadSource,
        projections_root: &Path,
        history_incarnation: u64,
        initial_generation: ProjectionGeneration,
        cursor_clock: Arc<dyn CursorMonotonicClock>,
    ) -> Result<Arc<Self>, ExactTextRuntimeOpenError> {
        if projections_root.as_os_str().as_encoded_bytes().len() > 4096 - 64 {
            return Err(ExactTextRuntimeOpenError);
        }
        let ownership_graph =
            ProviderOwnershipGraph::new().map_err(|_| ExactTextRuntimeOpenError)?;
        let _custody_work = ownership_graph
            .budget
            .reserve(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES)
            .map_err(|_| ExactTextRuntimeOpenError)?;
        let root = projections_root.join("exact-text-v2");
        let root_identity =
            crate::exact_provider_checkpoint_custody::create_private_directory(&root)
                .and_then(|identity| identity.retain_charge(ownership_graph.metadata_owner()))
                .map_err(|_| ExactTextRuntimeOpenError)?;
        let predicate_root = projections_root.join("exact-predicate-v4");
        let predicate_root_identity =
            crate::exact_provider_checkpoint_custody::create_private_directory(&predicate_root)
                .and_then(|identity| identity.retain_charge(ownership_graph.metadata_owner()))
                .map_err(|_| ExactTextRuntimeOpenError)?;
        let tokenized_root = projections_root.join("tokenized-text-v1");
        let tokenized_root_identity =
            crate::exact_provider_checkpoint_custody::create_private_directory(&tokenized_root)
                .and_then(|identity| identity.retain_charge(ownership_graph.metadata_owner()))
                .map_err(|_| ExactTextRuntimeOpenError)?;
        let long_pattern_root = projections_root.join("long-pattern-v1");
        let long_pattern_root_identity =
            crate::exact_provider_checkpoint_custody::create_private_directory(&long_pattern_root)
                .and_then(|identity| identity.retain_charge(ownership_graph.metadata_owner()))
                .map_err(|_| ExactTextRuntimeOpenError)?;
        Ok(Arc::new(Self {
            storage,
            root,
            root_identity,
            predicate_root,
            predicate_root_identity,
            history_incarnation,
            generations: crate::exact_provider_generation::ProviderGenerationIssuer::new(
                initial_generation,
            ),
            registries: Mutex::new(ExactProviderRegistries::default()),
            cursor_clock,
            tokenized_root,
            tokenized_root_identity,
            long_pattern_root,
            long_pattern_root_identity,
            cleanup_work: Mutex::new(_custody_work),
            ownership_graph,
            demand_pending: AtomicBool::new(false),
        }))
    }

    fn registered_keys(
        &self,
        family: ProviderFamily,
    ) -> Result<RegisteredSlotKeys, ExactTextProjectionPortError> {
        self.registries
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?
            .registered_keys(family, &self.ownership_graph.budget)
    }

    /// Records that a request is waiting for `demanded`'s next publication so
    /// the worker builds it before refreshing slots nobody is waiting on.
    fn note_demand(&self, demanded: &AtomicBool) {
        demanded.store(true, Ordering::Release);
        self.demand_pending.store(true, Ordering::Release);
    }

    fn retire_one(
        &self,
        family: Option<ProviderFamily>,
    ) -> Result<bool, ExactTextProjectionPortError> {
        self.cleanup_one(family, false)
    }

    fn cleanup_retired_one(&self) -> Result<bool, ExactTextProjectionPortError> {
        self.cleanup_one(None, true)
    }

    fn cleanup_one(
        &self,
        family: Option<ProviderFamily>,
        retiring_only: bool,
    ) -> Result<bool, ExactTextProjectionPortError> {
        // This permanently admitted single cleanup lane remains available even
        // at aggregate saturation. It never holds discovery during filesystem IO.
        let _work = self
            .cleanup_work
            .try_lock()
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let candidate = {
            let mut registries = self
                .registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            let observed = registries.observe_access(self.cursor_clock.as_ref())?;
            if retiring_only {
                registries.begin_retired_cleanup(observed)?
            } else {
                registries.begin_retirement(family, observed)?
            }
        };
        let Some(candidate) = candidate else {
            return Ok(false);
        };
        let cleaned = (|| {
            let (owner, path) = candidate.slot.owner_and_checkpoint();
            let manifest = owner
                .cleanup_manifest()
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            if let Some(manifest) = manifest {
                crate::exact_provider_checkpoint_custody::CheckpointCustody::open_for_cleanup(
                    path, &manifest,
                )
                .and_then(|cleanup| cleanup.remove_owned())
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            }
            Ok(())
        })();
        let detached = {
            self.registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?
                .finish_retirement(&candidate, cleaned.is_ok())?
        };
        drop(detached);
        drop(candidate);
        cleaned.map(|()| true)
    }

    fn registration_root_allowance<T>(
        &self,
        root: &Path,
    ) -> Result<u64, ExactTextProjectionPortError> {
        // Inline slot, Arc headers, mutex/owner metadata, formatting scratch,
        // and two full path buffers; no unbounded diagnostic string is created.
        let bytes = root
            .as_os_str()
            .len()
            .checked_add(256)
            .and_then(|bytes| bytes.checked_mul(4))
            .and_then(|bytes| bytes.checked_add(16 * 1024))
            .and_then(|bytes| {
                bytes.checked_add(
                    usize::try_from(ProviderOwner::control_allocation_bound().ok()?).ok()?,
                )
            })
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<T>() * 2))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or(ExactTextProjectionPortError::Unavailable)?;
        Ok(bytes)
    }

    fn registered_slots(
        &self,
        key: SlotKey,
    ) -> Result<Option<CapturedProviderSlot<ExactTextSlot>>, ExactTextProjectionPortError> {
        let registries = self
            .registries
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let Some(entry) = registries.slots.get(&key) else {
            return Ok(None);
        };
        if !entry
            .slot
            .owner
            .is_active()
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?
        {
            return Ok(None);
        }
        CapturedProviderSlot::capture(&entry.slot)
            .map(Some)
            .map_err(|_| ExactTextProjectionPortError::Unavailable)
    }

    fn slot_for(
        &self,
        request: &ExactTextProjectionRequest,
    ) -> Result<CapturedProviderSlot<ExactTextSlot>, ExactTextProjectionPortError> {
        let plan_identity = request.query().identity();
        let key = slot_key(
            plan_identity,
            hash_partition_key(request.partition_key().as_bytes()),
            request.policy_shape(),
            request.row_policy().internal_capability_identity(),
        );
        // At most the complete bounded registry inventory can be reclaimed
        // for one admission. Contention or protected saturation refuses typed.
        for _ in 0..5 * MAX_REGISTERED_EXACT_PARTITIONS {
            let mut registries = self
                .registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            let (ordinal, observed) = registries.next_access(self.cursor_clock.as_ref())?;
            registries.retire_superseded_capability(&key)?;
            registries.retire_superseded_plan(
                &key,
                request.query().representative_program(),
                observed,
            )?;
            let slots = &mut registries.slots;
            if let Some(entry) = slots.get_mut(&key) {
                if !entry.slot.registration.matches(request) {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                // Validate the old obligation before extending it on this access.
                entry.access.retention_expired_at(observed)?;
                let captured = CapturedProviderSlot::capture(&entry.slot)
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
                entry.access.touch(ordinal, observed)?;
                return Ok(captured);
            }
            if slots.len() >= MAX_REGISTERED_EXACT_PARTITIONS {
                drop(registries);
                if !self.retire_one(Some(ProviderFamily::Text))? {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                continue;
            }
            let root_bytes = self.registration_root_allowance::<ExactTextSlot>(&self.root)?;
            let admission =
                self.ownership_graph
                    .admit(root_bytes, &request, |request, inspection| {
                        inspection.visit(request.query())?;
                        inspection.visit(request.partition_key())?;
                        inspection.visit(request.partition_value())?;
                        inspection.visit(request.row_policy())?;
                        Ok(())
                    });
            let admitted = match admission {
                Ok(admitted) => admitted,
                Err(ProviderAdmissionError::Capacity) => {
                    drop(registries);
                    if !self.retire_one(None)? {
                        return Err(ExactTextProjectionPortError::Unavailable);
                    }
                    continue;
                }
                Err(ProviderAdmissionError::Integrity) => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
            };
            let charge = admitted
                .commit()
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let owner = ProviderOwner::new(self.ownership_graph.budget.clone(), charge)
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let registration = ExactTextRegistration::from_request(request);
            let checkpoint = self.root.join(format!("{}.rxts", hex(&key)));
            owner
                .bind_artifact(
                    crate::exact_provider_checkpoint_custody::CheckpointManifest::empty(
                        self.root_identity.clone(),
                        checkpoint
                            .file_name()
                            .ok_or(ExactTextProjectionPortError::Integrity)?,
                    )
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?,
                )
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let slot = riffdb_types::OwnedCapacitySharedV1::new(ExactTextSlot::new(
                registration,
                checkpoint,
                owner,
            ));
            slots.insert(
                key,
                RegistryEntry {
                    slot: slot.clone(),
                    access: ProviderAccess::new(ordinal, observed)?,
                    cleanup_in_progress: false,
                },
            );
            self.demand_pending.store(true, Ordering::Release);
            return CapturedProviderSlot::capture(&slot)
                .map_err(|_| ExactTextProjectionPortError::Unavailable);
        }
        Err(ExactTextProjectionPortError::Unavailable)
    }

    fn registered_predicate_slots(
        &self,
        key: SlotKey,
    ) -> Result<Option<CapturedProviderSlot<ExactPredicateSlot>>, ExactTextProjectionPortError>
    {
        let registries = self
            .registries
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let Some(entry) = registries.predicate_slots.get(&key) else {
            return Ok(None);
        };
        if !entry
            .slot
            .owner
            .is_active()
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?
        {
            return Ok(None);
        }
        CapturedProviderSlot::capture(&entry.slot)
            .map(Some)
            .map_err(|_| ExactTextProjectionPortError::Unavailable)
    }

    fn predicate_slot_for(
        &self,
        request: &ExactPredicateProjectionRequest,
    ) -> Result<CapturedProviderSlot<ExactPredicateSlot>, ExactTextProjectionPortError> {
        let plan_identity = request.query().identity();
        let key = slot_key(
            plan_identity,
            hash_partition_key(request.partition_key().as_bytes()),
            request.policy_shape(),
            request.row_policy().internal_capability_identity(),
        );
        // At most the complete bounded registry inventory can be reclaimed
        // for one admission. Contention or protected saturation refuses typed.
        for _ in 0..5 * MAX_REGISTERED_EXACT_PARTITIONS {
            let mut registries = self
                .registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            let (ordinal, observed) = registries.next_access(self.cursor_clock.as_ref())?;
            registries.retire_superseded_capability(&key)?;
            registries.retire_superseded_plan(
                &key,
                request.query().representative_program(),
                observed,
            )?;
            let slots = &mut registries.predicate_slots;
            if let Some(entry) = slots.get_mut(&key) {
                if !entry.slot.registration.matches(request) {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                // Validate the old obligation before extending it on this access.
                entry.access.retention_expired_at(observed)?;
                let captured = CapturedProviderSlot::capture(&entry.slot)
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
                entry.access.touch(ordinal, observed)?;
                return Ok(captured);
            }
            if slots.len() >= MAX_REGISTERED_EXACT_PARTITIONS {
                drop(registries);
                if !self.retire_one(Some(ProviderFamily::Predicate))? {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                continue;
            }
            let root_bytes =
                self.registration_root_allowance::<ExactPredicateSlot>(&self.predicate_root)?;
            let admission =
                self.ownership_graph
                    .admit(root_bytes, &request, |request, inspection| {
                        inspection.visit(request.query())?;
                        inspection.visit(request.partition_key())?;
                        inspection.visit(request.partition_value())?;
                        inspection.visit(request.row_policy())?;
                        Ok(())
                    });
            let admitted = match admission {
                Ok(admitted) => admitted,
                Err(ProviderAdmissionError::Capacity) => {
                    drop(registries);
                    if !self.retire_one(None)? {
                        return Err(ExactTextProjectionPortError::Unavailable);
                    }
                    continue;
                }
                Err(ProviderAdmissionError::Integrity) => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
            };
            let charge = admitted
                .commit()
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let owner = ProviderOwner::new(self.ownership_graph.budget.clone(), charge)
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let registration = ExactPredicateRegistration::from_request(request);
            let checkpoint = self.predicate_root.join(format!("{}.rxps", hex(&key)));
            owner
                .bind_artifact(
                    crate::exact_provider_checkpoint_custody::CheckpointManifest::empty(
                        self.predicate_root_identity.clone(),
                        checkpoint
                            .file_name()
                            .ok_or(ExactTextProjectionPortError::Integrity)?,
                    )
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?,
                )
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let slot = riffdb_types::OwnedCapacitySharedV1::new(ExactPredicateSlot::new(
                registration,
                checkpoint,
                owner,
            ));
            slots.insert(
                key,
                RegistryEntry {
                    slot: slot.clone(),
                    access: ProviderAccess::new(ordinal, observed)?,
                    cleanup_in_progress: false,
                },
            );
            self.demand_pending.store(true, Ordering::Release);
            return CapturedProviderSlot::capture(&slot)
                .map_err(|_| ExactTextProjectionPortError::Unavailable);
        }
        Err(ExactTextProjectionPortError::Unavailable)
    }

    fn registered_nullable_predicate_slots(
        &self,
        key: SlotKey,
    ) -> Result<
        Option<CapturedProviderSlot<NullableExactPredicateSlot>>,
        ExactTextProjectionPortError,
    > {
        let registries = self
            .registries
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let Some(entry) = registries.nullable_predicate_slots.get(&key) else {
            return Ok(None);
        };
        if !entry
            .slot
            .owner
            .is_active()
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?
        {
            return Ok(None);
        }
        CapturedProviderSlot::capture(&entry.slot)
            .map(Some)
            .map_err(|_| ExactTextProjectionPortError::Unavailable)
    }

    fn nullable_predicate_slot_for(
        &self,
        request: &NullableExactPredicateProjectionRequest,
    ) -> Result<CapturedProviderSlot<NullableExactPredicateSlot>, ExactTextProjectionPortError>
    {
        let plan_identity = request.query().identity();
        let key = slot_key(
            plan_identity,
            hash_partition_key(request.partition_key().as_bytes()),
            request.policy_shape(),
            request.row_policy().internal_capability_identity(),
        );
        // At most the complete bounded registry inventory can be reclaimed
        // for one admission. Contention or protected saturation refuses typed.
        for _ in 0..5 * MAX_REGISTERED_EXACT_PARTITIONS {
            let mut registries = self
                .registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            let (ordinal, observed) = registries.next_access(self.cursor_clock.as_ref())?;
            registries.retire_superseded_capability(&key)?;
            registries.retire_superseded_plan(
                &key,
                request.query().representative_program(),
                observed,
            )?;
            let slots = &mut registries.nullable_predicate_slots;
            if let Some(entry) = slots.get_mut(&key) {
                if !entry.slot.registration.matches(request) {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                // Validate the old obligation before extending it on this access.
                entry.access.retention_expired_at(observed)?;
                let captured = CapturedProviderSlot::capture(&entry.slot)
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
                entry.access.touch(ordinal, observed)?;
                return Ok(captured);
            }
            if slots.len() >= MAX_REGISTERED_EXACT_PARTITIONS {
                drop(registries);
                if !self.retire_one(Some(ProviderFamily::NullablePredicate))? {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                continue;
            }
            let root_bytes = self
                .registration_root_allowance::<NullableExactPredicateSlot>(&self.predicate_root)?;
            let admission =
                self.ownership_graph
                    .admit(root_bytes, &request, |request, inspection| {
                        inspection.visit(request.query())?;
                        inspection.visit(request.partition_key())?;
                        inspection.visit(request.partition_value())?;
                        inspection.visit(request.row_policy())?;
                        Ok(())
                    });
            let admitted = match admission {
                Ok(admitted) => admitted,
                Err(ProviderAdmissionError::Capacity) => {
                    drop(registries);
                    if !self.retire_one(None)? {
                        return Err(ExactTextProjectionPortError::Unavailable);
                    }
                    continue;
                }
                Err(ProviderAdmissionError::Integrity) => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
            };
            let charge = admitted
                .commit()
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let owner = ProviderOwner::new(self.ownership_graph.budget.clone(), charge)
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let registration = NullableExactPredicateRegistration::from_request(request);
            let checkpoint = self.predicate_root.join(format!("{}.rxp5", hex(&key)));
            owner
                .bind_artifact(
                    crate::exact_provider_checkpoint_custody::CheckpointManifest::empty(
                        self.predicate_root_identity.clone(),
                        checkpoint
                            .file_name()
                            .ok_or(ExactTextProjectionPortError::Integrity)?,
                    )
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?,
                )
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let slot = riffdb_types::OwnedCapacitySharedV1::new(NullableExactPredicateSlot::new(
                registration,
                checkpoint,
                owner,
            ));
            slots.insert(
                key,
                RegistryEntry {
                    slot: slot.clone(),
                    access: ProviderAccess::new(ordinal, observed)?,
                    cleanup_in_progress: false,
                },
            );
            self.demand_pending.store(true, Ordering::Release);
            return CapturedProviderSlot::capture(&slot)
                .map_err(|_| ExactTextProjectionPortError::Unavailable);
        }
        Err(ExactTextProjectionPortError::Unavailable)
    }

    fn registered_tokenized_slots(
        &self,
        key: SlotKey,
    ) -> Result<Option<CapturedProviderSlot<TokenizedTextSlot>>, ExactTextProjectionPortError> {
        let registries = self
            .registries
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let Some(entry) = registries.tokenized_slots.get(&key) else {
            return Ok(None);
        };
        if !entry
            .slot
            .owner
            .is_active()
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?
        {
            return Ok(None);
        }
        CapturedProviderSlot::capture(&entry.slot)
            .map(Some)
            .map_err(|_| ExactTextProjectionPortError::Unavailable)
    }

    fn registered_long_pattern_slots(
        &self,
        key: SlotKey,
    ) -> Result<Option<CapturedProviderSlot<LongPatternSlot>>, ExactTextProjectionPortError> {
        let registries = self
            .registries
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let Some(entry) = registries.long_pattern_slots.get(&key) else {
            return Ok(None);
        };
        if !entry
            .slot
            .owner
            .is_active()
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?
        {
            return Ok(None);
        }
        CapturedProviderSlot::capture(&entry.slot)
            .map(Some)
            .map_err(|_| ExactTextProjectionPortError::Unavailable)
    }

    fn long_pattern_slot_for(
        &self,
        request: &LongPatternProjectionRequest,
    ) -> Result<CapturedProviderSlot<LongPatternSlot>, ExactTextProjectionPortError> {
        if !request
            .program()
            .steps()
            .iter()
            .any(|step| step == request.step())
        {
            return Err(ExactTextProjectionPortError::Integrity);
        }
        let mut plan_bytes = [0; 64];
        plan_bytes[..32].copy_from_slice(request.program().identity().hash().as_bytes());
        let plan_length = if let QueryAccessKind::LongPatternCandidate { pattern, .. } =
            request.step().access()
        {
            plan_bytes[32..].copy_from_slice(pattern.descriptor().digest().as_bytes());
            64
        } else {
            32
        };
        let plan_identity = riffdb_types::QueryPlanHash::from_bytes(
            *hash(HashDomain::QueryPlan, &plan_bytes[..plan_length]).as_bytes(),
        );
        let key = slot_key(
            plan_identity,
            hash_partition_key(request.partition_key().as_bytes()),
            request.policy_shape(),
            request.row_policy().internal_capability_identity(),
        );
        // At most the complete bounded registry inventory can be reclaimed
        // for one admission. Contention or protected saturation refuses typed.
        for _ in 0..5 * MAX_REGISTERED_EXACT_PARTITIONS {
            let mut registries = self
                .registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            let (ordinal, observed) = registries.next_access(self.cursor_clock.as_ref())?;
            registries.retire_superseded_capability(&key)?;
            registries.retire_superseded_plan(&key, request.program(), observed)?;
            let slots = &mut registries.long_pattern_slots;
            if let Some(entry) = slots.get_mut(&key) {
                if !entry.slot.registration.matches(request) {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                // Validate the old obligation before extending it on this access.
                entry.access.retention_expired_at(observed)?;
                let captured = CapturedProviderSlot::capture(&entry.slot)
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
                entry.access.touch(ordinal, observed)?;
                return Ok(captured);
            }
            if slots.len() >= MAX_REGISTERED_EXACT_PARTITIONS {
                drop(registries);
                if !self.retire_one(Some(ProviderFamily::LongPattern))? {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                continue;
            }
            let root_bytes =
                self.registration_root_allowance::<LongPatternSlot>(&self.long_pattern_root)?;
            let admission =
                self.ownership_graph
                    .admit(root_bytes, &request, |request, inspection| {
                        inspection.visit(request.program())?;
                        inspection.visit(request.partition_key())?;
                        inspection.visit(request.partition_value())?;
                        inspection.visit(request.row_policy())?;
                        Ok(())
                    });
            let admitted = match admission {
                Ok(admitted) => admitted,
                Err(ProviderAdmissionError::Capacity) => {
                    drop(registries);
                    if !self.retire_one(None)? {
                        return Err(ExactTextProjectionPortError::Unavailable);
                    }
                    continue;
                }
                Err(ProviderAdmissionError::Integrity) => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
            };
            let charge = admitted
                .commit()
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let owner = ProviderOwner::new(self.ownership_graph.budget.clone(), charge)
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let registration = LongPatternRegistration::from_request(request)?;
            let checkpoint = self.long_pattern_root.join(format!("{}.rlpv", hex(&key)));
            owner
                .bind_artifact(
                    crate::exact_provider_checkpoint_custody::CheckpointManifest::empty(
                        self.long_pattern_root_identity.clone(),
                        checkpoint
                            .file_name()
                            .ok_or(ExactTextProjectionPortError::Integrity)?,
                    )
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?,
                )
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let slot = riffdb_types::OwnedCapacitySharedV1::new(LongPatternSlot::new(
                registration,
                checkpoint,
                owner,
            ));
            slots.insert(
                key,
                RegistryEntry {
                    slot: slot.clone(),
                    access: ProviderAccess::new(ordinal, observed)?,
                    cleanup_in_progress: false,
                },
            );
            self.demand_pending.store(true, Ordering::Release);
            return CapturedProviderSlot::capture(&slot)
                .map_err(|_| ExactTextProjectionPortError::Unavailable);
        }
        Err(ExactTextProjectionPortError::Unavailable)
    }

    fn tokenized_slot_for(
        &self,
        request: &TokenizedTextProjectionRequest,
    ) -> Result<CapturedProviderSlot<TokenizedTextSlot>, ExactTextProjectionPortError> {
        let plan_identity = request.query().identity();
        let key = slot_key(
            plan_identity,
            hash_partition_key(request.partition_key().as_bytes()),
            request.policy_shape(),
            request.row_policy().internal_capability_identity(),
        );
        // At most the complete bounded registry inventory can be reclaimed
        // for one admission. Contention or protected saturation refuses typed.
        for _ in 0..5 * MAX_REGISTERED_EXACT_PARTITIONS {
            let mut registries = self
                .registries
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            let (ordinal, observed) = registries.next_access(self.cursor_clock.as_ref())?;
            registries.retire_superseded_capability(&key)?;
            registries.retire_superseded_plan(
                &key,
                request.query().representative_program(),
                observed,
            )?;
            let slots = &mut registries.tokenized_slots;
            if let Some(entry) = slots.get_mut(&key) {
                if !entry.slot.registration.matches(request) {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                // Validate the old obligation before extending it on this access.
                entry.access.retention_expired_at(observed)?;
                let captured = CapturedProviderSlot::capture(&entry.slot)
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
                entry.access.touch(ordinal, observed)?;
                return Ok(captured);
            }
            if slots.len() >= MAX_REGISTERED_EXACT_PARTITIONS {
                drop(registries);
                if !self.retire_one(Some(ProviderFamily::Tokenized))? {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                continue;
            }
            let root_bytes =
                self.registration_root_allowance::<TokenizedTextSlot>(&self.tokenized_root)?;
            let admission =
                self.ownership_graph
                    .admit(root_bytes, &request, |request, inspection| {
                        inspection.visit(request.query())?;
                        inspection.visit(request.partition_key())?;
                        inspection.visit(request.partition_value())?;
                        inspection.visit(request.row_policy())?;
                        Ok(())
                    });
            let admitted = match admission {
                Ok(admitted) => admitted,
                Err(ProviderAdmissionError::Capacity) => {
                    drop(registries);
                    if !self.retire_one(None)? {
                        return Err(ExactTextProjectionPortError::Unavailable);
                    }
                    continue;
                }
                Err(ProviderAdmissionError::Integrity) => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
            };
            let charge = admitted
                .commit()
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let owner = ProviderOwner::new(self.ownership_graph.budget.clone(), charge)
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let registration = TokenizedTextRegistration::from_request(request);
            let checkpoint = self.tokenized_root.join(format!("{}.rttx", hex(&key)));
            owner
                .bind_artifact(
                    crate::exact_provider_checkpoint_custody::CheckpointManifest::empty(
                        self.tokenized_root_identity.clone(),
                        checkpoint
                            .file_name()
                            .ok_or(ExactTextProjectionPortError::Integrity)?,
                    )
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?,
                )
                .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
            let slot = riffdb_types::OwnedCapacitySharedV1::new(TokenizedTextSlot::new(
                registration,
                checkpoint,
                owner,
            ));
            slots.insert(
                key,
                RegistryEntry {
                    slot: slot.clone(),
                    access: ProviderAccess::new(ordinal, observed)?,
                    cleanup_in_progress: false,
                },
            );
            self.demand_pending.store(true, Ordering::Release);
            return CapturedProviderSlot::capture(&slot)
                .map_err(|_| ExactTextProjectionPortError::Unavailable);
        }
        Err(ExactTextProjectionPortError::Unavailable)
    }
}

const fn provider_policy_binding_is_exact(
    policy_mode: ProjectionProviderPolicyModeV1,
    has_row_policy: bool,
) -> bool {
    match policy_mode {
        ProjectionProviderPolicyModeV1::PartitionAligned => !has_row_policy,
        ProjectionProviderPolicyModeV1::BoundedRowAdmission => has_row_policy,
        ProjectionProviderPolicyModeV1::PolicySubpartition => false,
    }
}

impl ExactTextProjectionPort for ExactTextRuntime {
    fn execute(
        &self,
        request: ExactTextProjectionRequest,
    ) -> Result<ExactTextProjectionResult, ExactTextProjectionPortError> {
        let policy_binding_is_exact = provider_policy_binding_is_exact(
            request.query().binding().plan().provider().policy_mode(),
            request.row_policy().has_row_policy_grant(),
        );
        if !policy_binding_is_exact {
            return Err(ExactTextProjectionPortError::Integrity);
        }
        let head = read_application_head(
            &self.storage,
            &self.ownership_graph.snapshot_budget,
            &self.ownership_graph.budget,
        )
        .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let FrontierPosition::AppliedThrough(head) = head else {
            return Err(ExactTextProjectionPortError::Building);
        };
        let slot = self.slot_for(&request)?;
        let provider = {
            let state = slot
                .state
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            match &*state {
                ExactTextSlotState::Building => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Building);
                }
                ExactTextSlotState::Rebuilding(_) => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Rebuilding);
                }
                ExactTextSlotState::IntegrityFailure => {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                ExactTextSlotState::BoundExceeded { .. } => {
                    return Err(ExactTextProjectionPortError::ResponseTooLarge);
                }
                ExactTextSlotState::Unavailable { .. } => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                ExactTextSlotState::Ready(provider) => provider.clone(),
            }
        };
        if provider.frontier() != Some(head) {
            self.note_demand(&slot.demanded);
            return Err(ExactTextProjectionPortError::FreshnessUnsatisfied);
        }
        let descriptor = request.query().binding().plan().provider();
        let participant = ProviderEpochObservationV1::new(
            descriptor.digest(),
            descriptor.state_identity().schema_hash(),
            self.history_incarnation,
            provider.generation(),
            head,
            head,
            ProviderLifecycleV1::Ready,
        )
        .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let proof = negotiate_result_set_epoch_v1(
            ResultSetEpochContextV1::new(
                request.query().binding().plan().identity(),
                request.policy_shape(),
            ),
            &[participant],
            request.minimum_epoch().map_or(
                ResultSetEpochRequirementV1::Latest,
                ResultSetEpochRequirementV1::AtLeast,
            ),
        )
        .map_err(|error| match error {
            riffdb_projection::ResultSetEpochError::EpochExpired => {
                ExactTextProjectionPortError::SnapshotRetired
            }
            riffdb_projection::ResultSetEpochError::FreshnessUnavailable => {
                ExactTextProjectionPortError::FreshnessUnsatisfied
            }
            riffdb_projection::ResultSetEpochError::Diverged
            | riffdb_projection::ResultSetEpochError::IncarnationMismatch => {
                ExactTextProjectionPortError::Diverged
            }
            riffdb_projection::ResultSetEpochError::Rebuilding => {
                ExactTextProjectionPortError::Rebuilding
            }
            riffdb_projection::ResultSetEpochError::Unavailable
            | riffdb_projection::ResultSetEpochError::Retired => {
                ExactTextProjectionPortError::Unavailable
            }
            riffdb_projection::ResultSetEpochError::EmptyParticipants
            | riffdb_projection::ResultSetEpochError::TooManyParticipants
            | riffdb_projection::ResultSetEpochError::InvalidInterval => {
                ExactTextProjectionPortError::Integrity
            }
        })?;
        let result: ExactTextResultSetV1 =
            match (request.query().filter(), provider.provider.as_ref()) {
                (None, ExactTextProviderState::V2(provider))
                    if request.filter_value().is_none() =>
                {
                    execute_exact_text_result_set_v1(
                        request.query().binding().plan(),
                        request.query().binding().family(),
                        &proof,
                        provider,
                        request.query().operator(),
                        request.query().order(),
                        request.needle(),
                        request.offset(),
                        request.limit(),
                    )
                }
                (Some(filter), ExactTextProviderState::V3(provider))
                    if provider.filter_field() == filter.internal_field() =>
                {
                    execute_exact_text_filtered_result_set_v1(
                        request.query().binding().plan(),
                        request.query().binding().family(),
                        &proof,
                        provider,
                        request.query().operator(),
                        request.query().order(),
                        request.needle(),
                        request.filter_value(),
                        request.offset(),
                        request.limit(),
                    )
                }
                _ => return Err(ExactTextProjectionPortError::Integrity),
            }
            .map_err(|error| match error {
                riffdb_query_executor::ExactTextResultSetErrorV1::WindowInvalid => {
                    ExactTextProjectionPortError::InputInvalid
                }
                riffdb_query_executor::ExactTextResultSetErrorV1::SnapshotChanged => {
                    ExactTextProjectionPortError::SnapshotRetired
                }
                riffdb_query_executor::ExactTextResultSetErrorV1::ProviderUnavailable => {
                    ExactTextProjectionPortError::Unavailable
                }
                riffdb_query_executor::ExactTextResultSetErrorV1::PlanMismatch
                | riffdb_query_executor::ExactTextResultSetErrorV1::MemberNotDeclared
                | riffdb_query_executor::ExactTextResultSetErrorV1::EpochProofMismatch => {
                    ExactTextProjectionPortError::Integrity
                }
            })?;
        let rows = result
            .rows()
            .iter()
            .map(|row| ExactTextProjectionRow::new(row.key().clone(), row.output().clone()))
            .collect();
        Ok(ExactTextProjectionResult::new(
            rows,
            result.exact_total(),
            result.epoch(),
            result.generation(),
            result.provider(),
            result.history_incarnation(),
        ))
    }
}

impl LongPatternProjectionPort for ExactTextRuntime {
    fn execute(
        &self,
        request: LongPatternProjectionRequest,
    ) -> Result<LongPatternCandidateBatch, ExactTextProjectionPortError> {
        self.execute_retained(request)
            .map(|observed| observed.into_parts().0)
    }

    fn execute_retained(
        &self,
        request: LongPatternProjectionRequest,
    ) -> Result<riffdb_service::LongPatternProjectionResultV1, ExactTextProjectionPortError> {
        let QueryAccessKind::LongPatternCandidate { pattern, .. } = request.step().access() else {
            return Err(ExactTextProjectionPortError::Integrity);
        };
        if !provider_policy_binding_is_exact(
            pattern.descriptor().policy_mode(),
            request.row_policy().has_row_policy_grant(),
        ) || request.plan() != request.program().identity().hash()
        {
            return Err(ExactTextProjectionPortError::Integrity);
        }
        let (head, head_snapshot) = read_application_head_snapshot(
            &self.storage,
            &self.ownership_graph.snapshot_budget,
            &self.ownership_graph.budget,
        )
        .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let FrontierPosition::AppliedThrough(head) = head else {
            return Err(ExactTextProjectionPortError::Building);
        };
        let slot = self.long_pattern_slot_for(&request)?;
        let mut state = slot
            .state
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let retained = request
            .provider_lease()
            .map(|lease| {
                lease
                    .downcast_ref::<RetainedLongPatternEpoch>()
                    .filter(|retained| retained.matches(&slot, &request))
                    .ok_or(ExactTextProjectionPortError::Integrity)
            })
            .transpose()?;
        let provider = match &mut *state {
            LongPatternSlotState::Building => {
                self.note_demand(&slot.demanded);
                return Err(ExactTextProjectionPortError::Building);
            }
            LongPatternSlotState::Rebuilding(epochs) => match request.pinned_epoch() {
                Some(pinned) => retained
                    .map(|retained| retained.state.capture())
                    .or_else(|| epochs.select_shared(Some(pinned)))
                    .ok_or(ExactTextProjectionPortError::SnapshotRetired)?,
                None => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Rebuilding);
                }
            },
            LongPatternSlotState::Ready(epochs) => {
                if request.pinned_epoch().is_none()
                    && !epochs.is_fresh_at(head)
                    && let Some(prior) = epochs
                        .observed_unchanged_head
                        .or_else(|| epochs.current().map(|p| p.frontier))
                    && prior < head
                {
                    let entity_id = slot.registration.step().internal_entity_id();
                    let deps: Vec<riffdb_types::EntityTypeId> = slot
                        .registration
                        .row_policy
                        .internal_relationship_entities(entity_id)
                        .collect();
                    let partition_hash =
                        hash_partition_key(slot.registration.partition_key.as_bytes());
                    if head_snapshot.partition_unchanged_in_range(
                        prior,
                        head,
                        entity_id,
                        partition_hash,
                        &deps,
                    ) {
                        epochs.observed_unchanged_head = Some(head);
                    }
                }
                let mut captured = retained
                    .map(|retained| retained.state.capture())
                    .or_else(|| epochs.select_shared(request.pinned_epoch()))
                    .ok_or(ExactTextProjectionPortError::SnapshotRetired)?;
                if request.pinned_epoch().is_none() && epochs.is_fresh_at(head) {
                    captured.frontier = head;
                }
                captured
            }
            LongPatternSlotState::Unavailable { .. } => {
                return Err(ExactTextProjectionPortError::Unavailable);
            }
            LongPatternSlotState::BoundExceeded { .. } => {
                return Err(ExactTextProjectionPortError::ResponseTooLarge);
            }
            LongPatternSlotState::IntegrityFailure => {
                return Err(ExactTextProjectionPortError::Integrity);
            }
        };
        drop(state);
        drop(head_snapshot);
        if (request.pinned_epoch().is_none() && provider.frontier != head)
            || request
                .minimum_epoch()
                .is_some_and(|minimum| provider.frontier < minimum)
        {
            self.note_demand(&slot.demanded);
            return Err(ExactTextProjectionPortError::FreshnessUnsatisfied);
        }
        let observed = provider
            .provider
            .query_observed(request.pattern(), None)
            .map_err(map_long_pattern_error)?;
        let rows = observed
            .results()
            .iter()
            .map(|result| {
                decode_long_pattern_release(&slot.registration, result.key(), result.release())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let batch = LongPatternCandidateBatch::checked(
            request.step().binding().to_owned(),
            rows,
            pattern.descriptor().digest(),
            pattern.descriptor().state_identity().schema_hash(),
            self.history_incarnation,
            provider.generation,
            provider.frontier,
            provider.frontier,
            observed.scanned_rows(),
            observed.verification_bytes(),
        )
        .ok_or(ExactTextProjectionPortError::Integrity)?;
        // Every service attempt receives a fresh metadata admission, including
        // its contribution to a new immutable cursor participant collection.
        let collection_work = self
            .ownership_graph
            .budget
            .reserve(riffdb_service::provider_epoch_cursor_collection_allowance_v1())
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let charge = self
            .ownership_graph
            .budget
            .reserve(retained_long_pattern_metadata_bytes())
            .and_then(|work| work.commit())
            .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let lease = riffdb_service::ProviderEpochLeaseV1::from_shared(
            riffdb_types::OwnedCapacitySharedV1::new(RetainedLongPatternEpoch {
                state: provider,
                slot,
                _charge: charge,
            }),
        );
        Ok(riffdb_service::LongPatternProjectionResultV1::new(
            batch,
            Some(lease),
            Some(collection_work),
        ))
    }
}

const fn map_long_pattern_error(error: LongPatternProviderErrorV1) -> ExactTextProjectionPortError {
    match error {
        LongPatternProviderErrorV1::CandidateBound
        | LongPatternProviderErrorV1::VerificationBound
        | LongPatternProviderErrorV1::ResultBound
        | LongPatternProviderErrorV1::PartitionBound
        | LongPatternProviderErrorV1::RowBound
        | LongPatternProviderErrorV1::CheckpointBound => {
            ExactTextProjectionPortError::ResponseTooLarge
        }
        LongPatternProviderErrorV1::ProfileMismatch
        | LongPatternProviderErrorV1::UniverseRequired
        | LongPatternProviderErrorV1::UniverseInvalid
        | LongPatternProviderErrorV1::InvalidBounds
        | LongPatternProviderErrorV1::CheckpointInvalid => ExactTextProjectionPortError::Integrity,
    }
}

impl TokenizedTextProjectionPort for ExactTextRuntime {
    fn execute(
        &self,
        request: TokenizedTextProjectionRequest,
    ) -> Result<ExactTextProjectionResult, ExactTextProjectionPortError> {
        let plan = request.query().tokenized_plan();
        let policy_binding_is_exact = provider_policy_binding_is_exact(
            plan.descriptor().policy_mode(),
            request.row_policy().has_row_policy_grant(),
        );
        if !policy_binding_is_exact {
            return Err(ExactTextProjectionPortError::Integrity);
        }
        let (head, head_snapshot) = read_application_head_snapshot(
            &self.storage,
            &self.ownership_graph.snapshot_budget,
            &self.ownership_graph.budget,
        )
        .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let FrontierPosition::AppliedThrough(head) = head else {
            return Err(ExactTextProjectionPortError::Building);
        };
        let slot = self.tokenized_slot_for(&request)?;
        let mut state = slot
            .state
            .lock()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let retained = request
            .provider_lease()
            .map(|lease| {
                lease
                    .downcast_ref::<RetainedTokenizedEpoch>()
                    .filter(|retained| retained.matches(&slot, &request))
                    .ok_or(ExactTextProjectionPortError::Integrity)
            })
            .transpose()?;
        let (provider, fresh_at_head) = match &mut *state {
            TokenizedTextSlotState::Building => {
                self.note_demand(&slot.demanded);
                return Err(ExactTextProjectionPortError::Building);
            }
            TokenizedTextSlotState::Rebuilding(epochs) => match request.pinned_snapshot() {
                Some(pinned) => (
                    retained
                        .map(|lease| lease.provider.clone())
                        .or_else(|| epochs.select_shared(Some(pinned)))
                        .ok_or(ExactTextProjectionPortError::SnapshotRetired)?,
                    false,
                ),
                None => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Rebuilding);
                }
            },
            TokenizedTextSlotState::BoundExceeded { .. } => {
                return Err(ExactTextProjectionPortError::ResponseTooLarge);
            }
            TokenizedTextSlotState::Unavailable { .. } => {
                return Err(ExactTextProjectionPortError::Unavailable);
            }
            TokenizedTextSlotState::IntegrityFailure => {
                return Err(ExactTextProjectionPortError::Integrity);
            }
            TokenizedTextSlotState::Ready(epochs) => {
                if request.pinned_snapshot().is_none()
                    && !epochs.is_fresh_at(head)
                    && let Some(prior) = epochs.observed_unchanged_head.or_else(|| {
                        epochs
                            .current()
                            .and_then(TokenizedTextPartitionIndexV1::frontier)
                    })
                    && prior < head
                    && let [step] = slot.registration.query.representative_program().steps()
                {
                    let entity_id = step.internal_entity_id();
                    let deps: Vec<riffdb_types::EntityTypeId> = slot
                        .registration
                        .row_policy
                        .internal_relationship_entities(entity_id)
                        .collect();
                    let partition_hash =
                        hash_partition_key(slot.registration.partition_key.as_bytes());
                    if head_snapshot.partition_unchanged_in_range(
                        prior,
                        head,
                        entity_id,
                        partition_hash,
                        &deps,
                    ) {
                        epochs.observed_unchanged_head = Some(head);
                    }
                }
                (
                    retained
                        .map(|lease| lease.provider.clone())
                        .or_else(|| epochs.select_shared(request.pinned_snapshot()))
                        .ok_or(ExactTextProjectionPortError::SnapshotRetired)?,
                    epochs.is_fresh_at(head),
                )
            }
        };
        drop(state);
        drop(head_snapshot);
        if request.pinned_snapshot().is_none() && !fresh_at_head {
            self.note_demand(&slot.demanded);
            return Err(ExactTextProjectionPortError::FreshnessUnsatisfied);
        }
        let descriptor = plan.descriptor();
        let provider_epoch = provider
            .frontier()
            .ok_or(ExactTextProjectionPortError::Integrity)?;
        let negotiated_epoch = if let Some((pinned_epoch, _)) = request.pinned_snapshot() {
            pinned_epoch
        } else if fresh_at_head {
            head
        } else {
            provider_epoch
        };
        let participant = ProviderEpochObservationV1::new(
            descriptor.digest(),
            descriptor.state_identity().schema_hash(),
            self.history_incarnation,
            provider.generation(),
            negotiated_epoch,
            negotiated_epoch,
            ProviderLifecycleV1::Ready,
        )
        .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        negotiate_result_set_epoch_v1(
            ResultSetEpochContextV1::new(request.query().identity(), request.policy_shape()),
            &[participant],
            request.pinned_snapshot().map_or_else(
                || {
                    request.minimum_epoch().map_or(
                        ResultSetEpochRequirementV1::Latest,
                        ResultSetEpochRequirementV1::AtLeast,
                    )
                },
                |(epoch, _)| ResultSetEpochRequirementV1::Exact(epoch),
            ),
        )
        .map_err(map_epoch_error)?;
        let page = if let Some(query_vector) = request.query_vector() {
            execute_tokenized_text_with_vector_v1(
                plan,
                &provider,
                provider.generation(),
                provider_epoch,
                request.query_text(),
                Some(query_vector),
                request.offset(),
                u32::from(request.limit().get()),
            )
        } else {
            execute_tokenized_text_v1(
                plan,
                &provider,
                provider.generation(),
                provider_epoch,
                request.query_text(),
                request.offset(),
                u32::from(request.limit().get()),
            )
        }
        .map_err(|error| match error {
            riffdb_query_executor::TokenizedTextExecutionErrorV1::EpochMismatch
            | riffdb_query_executor::TokenizedTextExecutionErrorV1::PlanMismatch
            | riffdb_query_executor::TokenizedTextExecutionErrorV1::ProviderCorrupt => {
                ExactTextProjectionPortError::Integrity
            }
            riffdb_query_executor::TokenizedTextExecutionErrorV1::InputLimit
            | riffdb_query_executor::TokenizedTextExecutionErrorV1::EmptyQuery
            | riffdb_query_executor::TokenizedTextExecutionErrorV1::TermLimit => {
                ExactTextProjectionPortError::InputInvalid
            }
            riffdb_query_executor::TokenizedTextExecutionErrorV1::CandidateLimit
            | riffdb_query_executor::TokenizedTextExecutionErrorV1::ResultLimit
            | riffdb_query_executor::TokenizedTextExecutionErrorV1::ScoreOverflow => {
                ExactTextProjectionPortError::ResponseTooLarge
            }
        })?;
        let rows = page
            .rows()
            .iter()
            .map(|row| ExactTextProjectionRow::new(row.key().clone(), row.output().clone()))
            .collect();
        // The epoch must be retained before returning to cursor registration.
        // A continuation shares its existing charge and capture pin.
        let lease = match request.provider_lease() {
            Some(lease) => lease.clone(),
            None => {
                let charge = self
                    .ownership_graph
                    .budget
                    .reserve(retained_tokenized_metadata_bytes())
                    .and_then(|work| work.commit())
                    .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
                riffdb_service::ProviderEpochLeaseV1::from_shared(
                    riffdb_types::OwnedCapacitySharedV1::new(RetainedTokenizedEpoch {
                        provider,
                        observed_epoch: negotiated_epoch,
                        slot,
                        _charge: charge,
                    }),
                )
            }
        };
        Ok(ExactTextProjectionResult::new_tokenized(
            rows,
            u64::from(page.exact_total()),
            negotiated_epoch,
            page.generation(),
            descriptor.digest(),
            self.history_incarnation,
            page.statistics_identity(),
        )
        .with_provider_lease(lease))
    }
}

impl ExactPredicateProjectionPort for ExactTextRuntime {
    fn execute(
        &self,
        request: ExactPredicateProjectionRequest,
    ) -> Result<ExactPredicateProjectionResult, ExactTextProjectionPortError> {
        let policy_mode = request
            .query()
            .program()
            .provider_requirement()
            .policy_mode();
        let policy_binding_is_exact = provider_policy_binding_is_exact(
            policy_mode,
            request.row_policy().has_row_policy_grant(),
        );
        if !policy_binding_is_exact {
            return Err(ExactTextProjectionPortError::Integrity);
        }
        let head = read_application_head(
            &self.storage,
            &self.ownership_graph.snapshot_budget,
            &self.ownership_graph.budget,
        )
        .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let FrontierPosition::AppliedThrough(head) = head else {
            return Err(ExactTextProjectionPortError::Building);
        };
        let slot = self.predicate_slot_for(&request)?;
        let provider = {
            let state = slot
                .state
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            match &*state {
                ExactPredicateSlotState::Building => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Building);
                }
                ExactPredicateSlotState::Rebuilding(_) => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Rebuilding);
                }
                ExactPredicateSlotState::IntegrityFailure => {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                ExactPredicateSlotState::BoundExceeded { .. } => {
                    return Err(ExactTextProjectionPortError::ResponseTooLarge);
                }
                ExactPredicateSlotState::Unavailable { .. } => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                ExactPredicateSlotState::Ready(provider) => provider.clone(),
            }
        };
        if provider.binding().frontier() != head {
            self.note_demand(&slot.demanded);
            return Err(ExactTextProjectionPortError::FreshnessUnsatisfied);
        }
        let descriptor = request
            .query()
            .program()
            .provider_descriptor()
            .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let participant = ProviderEpochObservationV1::new(
            descriptor.digest(),
            descriptor.state_identity().schema_hash(),
            self.history_incarnation,
            provider.binding().generation(),
            head,
            head,
            ProviderLifecycleV1::Ready,
        )
        .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let proof = negotiate_result_set_epoch_v1(
            ResultSetEpochContextV1::new(request.query().identity(), request.policy_shape()),
            &[participant],
            request.minimum_epoch().map_or(
                ResultSetEpochRequirementV1::Latest,
                ResultSetEpochRequirementV1::AtLeast,
            ),
        )
        .map_err(map_epoch_error)?;
        let result = execute_exact_predicate_result_set_v1(
            request.query().identity(),
            request.query().program(),
            &proof,
            &provider,
            request.parameters(),
            request.member(),
            request.offset(),
            request.limit(),
        )
        .map_err(map_predicate_result_set_error)?;
        let binding = result.binding();
        let rows = result
            .rows()
            .iter()
            .map(|row| ExactTextProjectionRow::new(row.key().clone(), row.output().clone()))
            .collect();
        Ok(ExactPredicateProjectionResult::new(
            rows,
            result.exact_total(),
            binding.frontier(),
            binding.generation(),
            binding.descriptor(),
            binding.history_incarnation(),
        ))
    }

    fn execute_nullable(
        &self,
        request: NullableExactPredicateProjectionRequest,
    ) -> Result<ExactPredicateProjectionResult, ExactTextProjectionPortError> {
        let policy_binding_is_exact = provider_policy_binding_is_exact(
            request
                .query()
                .program()
                .provider_requirement()
                .policy_mode(),
            request.row_policy().has_row_policy_grant(),
        );
        if !policy_binding_is_exact {
            return Err(ExactTextProjectionPortError::Integrity);
        }
        let head = read_application_head(
            &self.storage,
            &self.ownership_graph.snapshot_budget,
            &self.ownership_graph.budget,
        )
        .map_err(|_| ExactTextProjectionPortError::Unavailable)?;
        let FrontierPosition::AppliedThrough(head) = head else {
            return Err(ExactTextProjectionPortError::Building);
        };
        let slot = self.nullable_predicate_slot_for(&request)?;
        let provider = {
            let state = slot
                .state
                .lock()
                .map_err(|_| ExactTextProjectionPortError::Integrity)?;
            match &*state {
                NullableExactPredicateSlotState::Building => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Building);
                }
                NullableExactPredicateSlotState::Rebuilding(_) => {
                    self.note_demand(&slot.demanded);
                    return Err(ExactTextProjectionPortError::Rebuilding);
                }
                NullableExactPredicateSlotState::IntegrityFailure => {
                    return Err(ExactTextProjectionPortError::Integrity);
                }
                NullableExactPredicateSlotState::BoundExceeded { .. } => {
                    return Err(ExactTextProjectionPortError::ResponseTooLarge);
                }
                NullableExactPredicateSlotState::Unavailable { .. } => {
                    return Err(ExactTextProjectionPortError::Unavailable);
                }
                NullableExactPredicateSlotState::Ready(provider) => provider.clone(),
            }
        };
        if provider.binding().frontier() != head {
            self.note_demand(&slot.demanded);
            return Err(ExactTextProjectionPortError::FreshnessUnsatisfied);
        }
        let participant = ProviderEpochObservationV1::new(
            provider.binding().descriptor(),
            EXACT_PREDICATE_PROVIDER_STATE_SCHEMA_HASH_V5,
            self.history_incarnation,
            provider.binding().generation(),
            head,
            head,
            ProviderLifecycleV1::Ready,
        )
        .map_err(|_| ExactTextProjectionPortError::Integrity)?;
        let proof = negotiate_result_set_epoch_v1(
            ResultSetEpochContextV1::new(request.query().identity(), request.policy_shape()),
            &[participant],
            request.minimum_epoch().map_or(
                ResultSetEpochRequirementV1::Latest,
                ResultSetEpochRequirementV1::AtLeast,
            ),
        )
        .map_err(map_epoch_error)?;
        let result = execute_nullable_exact_predicate_result_set_v1(
            request.query().identity(),
            request.query().program(),
            &proof,
            &provider,
            request.parameters(),
            request.member(),
            request.offset(),
            request.limit(),
        )
        .map_err(map_predicate_result_set_error)?;
        let binding = result.binding();
        let rows = result
            .rows()
            .iter()
            .map(|row| ExactTextProjectionRow::new(row.key().clone(), row.output().clone()))
            .collect();
        Ok(ExactPredicateProjectionResult::new(
            rows,
            result.exact_total(),
            binding.frontier(),
            binding.generation(),
            binding.descriptor(),
            binding.history_incarnation(),
        ))
    }
}

fn map_epoch_error(error: riffdb_projection::ResultSetEpochError) -> ExactTextProjectionPortError {
    match error {
        riffdb_projection::ResultSetEpochError::EpochExpired => {
            ExactTextProjectionPortError::SnapshotRetired
        }
        riffdb_projection::ResultSetEpochError::FreshnessUnavailable => {
            ExactTextProjectionPortError::FreshnessUnsatisfied
        }
        riffdb_projection::ResultSetEpochError::Diverged
        | riffdb_projection::ResultSetEpochError::IncarnationMismatch => {
            ExactTextProjectionPortError::Diverged
        }
        riffdb_projection::ResultSetEpochError::Rebuilding => {
            ExactTextProjectionPortError::Rebuilding
        }
        riffdb_projection::ResultSetEpochError::Unavailable
        | riffdb_projection::ResultSetEpochError::Retired => {
            ExactTextProjectionPortError::Unavailable
        }
        riffdb_projection::ResultSetEpochError::EmptyParticipants
        | riffdb_projection::ResultSetEpochError::TooManyParticipants
        | riffdb_projection::ResultSetEpochError::InvalidInterval => {
            ExactTextProjectionPortError::Integrity
        }
    }
}

impl fmt::Debug for ExactTextRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ExactTextRuntime([DERIVED_AUTHORITY])")
    }
}

/// Owning guard for the bounded exact-provider rebuild/catch-up task on the
/// shared background pool (`ADR-0446` Decision 2).
#[must_use = "the exact text worker must be explicitly stopped and joined"]
pub(crate) struct RunningExactTextWorker {
    task: Option<crate::shared_pools::BackgroundTaskHandle>,
}

impl RunningExactTextWorker {
    pub(crate) fn start(runtime: Arc<ExactTextRuntime>) -> Result<Self, ExactTextWorkerStartError> {
        let task = crate::shared_pools::schedule_periodic(Duration::ZERO, move || {
            crate::exact_provider_diagnostics::poll_process(&runtime.ownership_graph.budget);
            for _ in 0..4 {
                if !matches!(runtime.cleanup_retired_one(), Ok(true)) {
                    break;
                }
            }
            let _ = refresh_registered_slots(&runtime);
            crate::shared_pools::BackgroundStep::Sleep(POLL_INTERVAL)
        })
        .map_err(|()| ExactTextWorkerStartError)?;
        Ok(Self { task: Some(task) })
    }

    pub(crate) fn shutdown(mut self) -> Result<(), ExactTextWorkerShutdownError> {
        self.task
            .take()
            .expect("running exact worker retains its task")
            .cancel_and_join()
            .map_err(|()| ExactTextWorkerShutdownError)
    }
}

/// Whether one family refresh visits every registered slot or only slots a
/// request is currently waiting on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RefreshScope {
    All,
    Demanded,
}

/// One bounded worker pass. Request-demanded slots (a first registration, or a
/// slot a read is waiting to see catch up) are served before, and again between,
/// refreshes of slots nobody is waiting on, so one cold activation never queues
/// behind a full sweep of every other registered partition.
fn refresh_registered_slots(runtime: &ExactTextRuntime) -> Result<(), ()> {
    service_demanded_slots(runtime);
    refresh_registered_text_slots(runtime, RefreshScope::All)?;
    refresh_registered_long_pattern_slots(runtime, RefreshScope::All)?;
    refresh_registered_predicate_slots(runtime, RefreshScope::All)?;
    refresh_registered_nullable_predicate_slots(runtime, RefreshScope::All)?;
    refresh_registered_tokenized_slots(runtime, RefreshScope::All)?;
    Ok(())
}

/// Serves every currently demanded slot across all five families. Never
/// re-entered from a demanded refresh, so one call does at most one bounded
/// visit of each registered slot.
fn service_demanded_slots(runtime: &ExactTextRuntime) {
    if !runtime.demand_pending.swap(false, Ordering::AcqRel) {
        return;
    }
    let served = refresh_registered_text_slots(runtime, RefreshScope::Demanded)
        .and_then(|()| refresh_registered_long_pattern_slots(runtime, RefreshScope::Demanded))
        .and_then(|()| refresh_registered_predicate_slots(runtime, RefreshScope::Demanded))
        .and_then(|()| refresh_registered_nullable_predicate_slots(runtime, RefreshScope::Demanded))
        .and_then(|()| refresh_registered_tokenized_slots(runtime, RefreshScope::Demanded));
    if served.is_err() {
        // Unserved demand stays visible to the next scheduling point.
        runtime.demand_pending.store(true, Ordering::Release);
    }
}

fn refresh_registered_text_slots(
    runtime: &ExactTextRuntime,
    scope: RefreshScope,
) -> Result<(), ()> {
    let keys = runtime
        .registered_keys(ProviderFamily::Text)
        .map_err(|_| ())?;
    for key in keys.iter().copied() {
        if scope == RefreshScope::All {
            service_demanded_slots(runtime);
        }
        let Some(slot) = runtime.registered_slots(key).map_err(|_| ())? else {
            continue;
        };
        // Taking the demand marks it served by this refresh; a request
        // that still waits afterwards marks it again.
        if !slot.demanded.swap(false, Ordering::AcqRel) && scope == RefreshScope::Demanded {
            continue;
        }
        let head = read_application_head(
            &runtime.storage,
            &runtime.ownership_graph.snapshot_budget,
            &runtime.ownership_graph.budget,
        )
        .map_err(|_| ())?;
        let FrontierPosition::AppliedThrough(head) = head else {
            continue;
        };
        let mut expected_ready = None;
        let (prior_generation, prior_frontier) = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &*state {
                ExactTextSlotState::Ready(provider)
                    if provider.frontier() == Some(head) && !provider.has_source_pin() =>
                {
                    continue;
                }
                ExactTextSlotState::Ready(provider) => {
                    expected_ready = Some((provider).clone());
                    (Some(provider.generation()), provider.frontier())
                }
                ExactTextSlotState::Rebuilding(generation) => (Some(*generation), None),
                ExactTextSlotState::Building => (None, None),
                ExactTextSlotState::Unavailable {
                    observed_head,
                    prior_generation,
                }
                | ExactTextSlotState::BoundExceeded {
                    observed_head,
                    prior_generation,
                } => {
                    if *observed_head == head {
                        continue;
                    }
                    let generation = *prior_generation;
                    *state = ExactTextSlotState::Rebuilding(generation);
                    (Some(generation), None)
                }
                ExactTextSlotState::IntegrityFailure => continue,
            }
        };
        let result = rebuild_slot(runtime, &slot, head, prior_generation);
        let Ok(_publication) = slot.pin.publication() else {
            continue;
        };
        let mut state = slot.state.lock().map_err(|_| ())?;
        // This worker is the sole checkpoint writer. Still compare
        // the exact expected selection after sync/reopen, so retirement
        // or a replaced selection cannot admit a stale private result.
        let expected_selection = match &*state {
            ExactTextSlotState::Ready(previous) => {
                expected_ready
                    .as_ref()
                    .is_some_and(|expected| expected.same_allocation(previous))
                    && Some(previous.generation()) == prior_generation
                    && previous.frontier() == prior_frontier
            }
            ExactTextSlotState::Building => prior_generation.is_none() && prior_frontier.is_none(),
            ExactTextSlotState::Rebuilding(generation) => {
                Some(*generation) == prior_generation && prior_frontier.is_none()
            }
            _ => false,
        };
        if !expected_selection {
            continue;
        }
        match result {
            Ok(Some(provider)) => {
                if provider.frontier() != Some(provider.source_frontier())
                    || provider.source_frontier() > head
                    || !provider.validates_frontier(provider.source_frontier())
                {
                    *state = ExactTextSlotState::IntegrityFailure;
                    continue;
                }
                #[cfg(feature = "test-fixtures")]
                observe_test_point(
                    TestPoint::BeforeSelection,
                    &slot.checkpoint,
                    Some(provider.source_frontier()),
                );
                *state =
                    ExactTextSlotState::Ready(riffdb_types::OwnedCapacitySharedV1::new(provider));
                #[cfg(feature = "test-fixtures")]
                observe_test_point(TestPoint::AfterSelection, &slot.checkpoint, Some(head));
            }
            Ok(None) => {}
            Err(RebuildFailure::Transient) => {}
            Err(RebuildFailure::BoundExceeded(prior_generation)) => {
                *state = ExactTextSlotState::BoundExceeded {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Capacity(prior_generation)) => {
                *state = ExactTextSlotState::Unavailable {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Integrity) => {
                *state = ExactTextSlotState::IntegrityFailure;
            }
        }
    }
    Ok(())
}

fn capture_derived_source_pin(
    runtime: &ExactTextRuntime,
    head: CommitSequence,
    work: &crate::exact_provider_owner::ProviderPin,
) -> Option<riffdb_storage_redb::RedbDerivedSourcePin> {
    work.ensure_active().ok()?;
    let snapshot = runtime
        .storage
        .pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)
        .ok()?;
    if snapshot.application_frontier().ok()? != Some(head) {
        return None;
    }
    let pin = snapshot
        .pin_derived_source_admitted_v1(
            &runtime.ownership_graph.snapshot_budget,
            &runtime.ownership_graph.budget,
        )
        .ok()?;
    if pin.history().lineage().history_incarnation() != runtime.history_incarnation
        || pin.position().frontier().application() != Some(head)
    {
        return None;
    }
    Some(pin.into_detached())
}

fn partition_unchanged_since_pin(
    runtime: &ExactTextRuntime,
    prior_pin: &riffdb_storage_redb::RedbDerivedSourcePin,
    head: CommitSequence,
    entity_id: riffdb_types::EntityTypeId,
    prefix: &[u8],
    policy: &PolicyScopedView,
    work: &crate::exact_provider_owner::ProviderPin,
) -> Result<Option<riffdb_storage_redb::RedbDerivedSourcePin>, RebuildFailure> {
    work.ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    let snapshot = runtime
        .storage
        .pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)
        .map_err(|_| RebuildFailure::Transient)?;
    if snapshot
        .application_frontier()
        .map_err(|_| RebuildFailure::Transient)?
        != Some(head)
    {
        return Err(RebuildFailure::Transient);
    }
    let next_pin = match snapshot.pin_derived_source_admitted_v1(
        &runtime.ownership_graph.snapshot_budget,
        &runtime.ownership_graph.budget,
    ) {
        Ok(pin) => {
            if pin.history().lineage().history_incarnation() != runtime.history_incarnation
                || pin.position().frontier().application() != Some(head)
            {
                return Err(RebuildFailure::Integrity);
            }
            pin
        }
        Err(_) => return Ok(None),
    };
    let mut cursor =
        match next_pin.receipts_after_admitted_v1(prior_pin, &runtime.ownership_graph.budget) {
            Ok(cursor) => cursor,
            Err(_) => return Ok(None),
        };
    let dependencies = policy
        .internal_relationship_entities(entity_id)
        .collect::<BTreeSet<_>>();
    let mut receipts_seen = 0_usize;
    loop {
        work.ensure_active()
            .map_err(|_| RebuildFailure::Transient)?;
        let Some(receipt) = cursor
            .next_receipt_admitted_v1(&runtime.ownership_graph.budget)
            .map_err(|_| RebuildFailure::Transient)?
        else {
            return Ok(Some(next_pin.into_detached()));
        };
        receipts_seen += 1;
        if receipts_seen > 64 {
            return Ok(None);
        }
        let binding = receipt.binding();
        if binding.covered_frontier.application() == binding.predecessor_frontier.application() {
            return Ok(None);
        }
        for mutation in receipt.mutations() {
            if mutation.namespace() != riffdb_storage_api::AuthoritativeNamespaceV1::Entities {
                continue;
            }
            let Ok(key) = EntityKey::from_bytes(mutation.key().to_vec()) else {
                return Ok(None);
            };
            if dependencies.contains(&key.entity_type_id()) || key.as_bytes().starts_with(prefix) {
                return Ok(None);
            }
        }
    }
}

fn refresh_registered_long_pattern_slots(
    runtime: &ExactTextRuntime,
    scope: RefreshScope,
) -> Result<(), ()> {
    let keys = runtime
        .registered_keys(ProviderFamily::LongPattern)
        .map_err(|_| ())?;
    for key in keys.iter().copied() {
        if scope == RefreshScope::All {
            service_demanded_slots(runtime);
        }
        let Some(slot) = runtime.registered_long_pattern_slots(key).map_err(|_| ())? else {
            continue;
        };
        // Taking the demand marks it served by this refresh; a request
        // that still waits afterwards marks it again.
        if !slot.demanded.swap(false, Ordering::AcqRel) && scope == RefreshScope::Demanded {
            continue;
        }
        let (head, head_snapshot) = read_application_head_snapshot(
            &runtime.storage,
            &runtime.ownership_graph.snapshot_budget,
            &runtime.ownership_graph.budget,
        )
        .map_err(|_| ())?;
        let FrontierPosition::AppliedThrough(head) = head else {
            continue;
        };
        let prior_pin = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &mut *state {
                LongPatternSlotState::Ready(epochs) if epochs.is_fresh_at(head) => continue,
                LongPatternSlotState::Ready(epochs) => {
                    if let Some(prior) = epochs
                        .observed_unchanged_head
                        .or_else(|| epochs.current().map(|p| p.frontier))
                        && prior < head
                    {
                        let entity_id = slot.registration.step().internal_entity_id();
                        let deps: Vec<riffdb_types::EntityTypeId> = slot
                            .registration
                            .row_policy
                            .internal_relationship_entities(entity_id)
                            .collect();
                        let partition_hash =
                            hash_partition_key(slot.registration.partition_key.as_bytes());
                        if head_snapshot.partition_unchanged_in_range(
                            prior,
                            head,
                            entity_id,
                            partition_hash,
                            &deps,
                        ) {
                            epochs.observed_unchanged_head = Some(head);
                            continue;
                        }
                    }
                    epochs.source_pin.clone()
                }
                LongPatternSlotState::IntegrityFailure => continue,
                _ => None,
            }
        };
        drop(head_snapshot);
        if let Some(prior_pin) = prior_pin
            && let Ok(prefix) = slot
                .registration
                .step()
                .internal_entity_key_schema()
                .encode_entity_prefix(std::slice::from_ref(&slot.registration.partition_value))
        {
            match partition_unchanged_since_pin(
                runtime,
                &prior_pin,
                head,
                slot.registration.step().internal_entity_id(),
                &prefix,
                &slot.registration.row_policy,
                &slot.pin,
            ) {
                Ok(Some(next_pin)) => {
                    let mut state = slot.state.lock().map_err(|_| ())?;
                    if let LongPatternSlotState::Ready(epochs) = &mut *state {
                        epochs.observed_unchanged_head = Some(head);
                        epochs.source_pin = Some(next_pin);
                        continue;
                    }
                }
                Err(RebuildFailure::Transient) => continue,
                Ok(None) | Err(_) => {}
            }
        }
        let prior_generation = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &*state {
                LongPatternSlotState::Ready(epochs)
                    if epochs
                        .current()
                        .is_some_and(|provider| provider.frontier == head) =>
                {
                    continue;
                }
                LongPatternSlotState::Ready(_) => {
                    let previous =
                        std::mem::replace(&mut *state, LongPatternSlotState::IntegrityFailure);
                    let LongPatternSlotState::Ready(epochs) = previous else {
                        return Err(());
                    };
                    let generation = epochs
                        .current()
                        .map(|provider| provider.generation)
                        .ok_or(())?;
                    *state = LongPatternSlotState::Rebuilding(epochs);
                    Some(generation)
                }
                LongPatternSlotState::Rebuilding(epochs) => Some(
                    epochs
                        .current()
                        .map(|provider| provider.generation)
                        .ok_or(())?,
                ),
                LongPatternSlotState::Building => None,
                LongPatternSlotState::Unavailable {
                    observed_head,
                    prior_generation,
                }
                | LongPatternSlotState::BoundExceeded {
                    observed_head,
                    prior_generation,
                } => {
                    if *observed_head == head {
                        continue;
                    }
                    let generation = *prior_generation;
                    *state = LongPatternSlotState::Building;
                    Some(generation)
                }
                LongPatternSlotState::IntegrityFailure => continue,
            }
        };
        let result = rebuild_long_pattern_slot(runtime, &slot, head, prior_generation);
        let next_pin = capture_derived_source_pin(runtime, head, &slot.pin);
        let Ok(_publication) = slot.pin.publication() else {
            continue;
        };
        match result {
            Ok(Some(provider)) => {
                let QueryAccessKind::LongPatternCandidate { pattern, .. } =
                    slot.registration.step().access()
                else {
                    return Err(());
                };
                let retained =
                    usize::try_from(pattern.descriptor().static_bounds().retained_epochs)
                        .map_err(|_| ())?;
                let mut state = slot.state.lock().map_err(|_| ())?;
                let previous =
                    std::mem::replace(&mut *state, LongPatternSlotState::IntegrityFailure);
                *state = match previous {
                    LongPatternSlotState::Rebuilding(mut epochs) => {
                        if epochs
                            .current()
                            .is_none_or(|current| current.frontier != head)
                        {
                            epochs.push(provider, retained);
                        }
                        epochs.source_pin = next_pin;
                        LongPatternSlotState::Ready(epochs)
                    }
                    LongPatternSlotState::Building => {
                        let mut epochs = LongPatternEpochs::one(provider);
                        epochs.source_pin = next_pin;
                        LongPatternSlotState::Ready(epochs)
                    }
                    _ => return Err(()),
                };
            }
            Ok(None) | Err(RebuildFailure::Transient) => {}
            Err(RebuildFailure::Capacity(prior_generation)) => {
                let mut state = slot.state.lock().map_err(|_| ())?;
                *state = LongPatternSlotState::Unavailable {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::BoundExceeded(prior_generation)) => {
                let mut state = slot.state.lock().map_err(|_| ())?;
                *state = LongPatternSlotState::BoundExceeded {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Integrity) => {
                let mut state = slot.state.lock().map_err(|_| ())?;
                *state = LongPatternSlotState::IntegrityFailure;
            }
        }
    }
    Ok(())
}

fn rebuild_long_pattern_slot(
    runtime: &ExactTextRuntime,
    slot: &CapturedProviderSlot<LongPatternSlot>,
    head: CommitSequence,
    prior_generation: Option<ProjectionGeneration>,
) -> Result<Option<LongPatternProviderState>, RebuildFailure> {
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    if prior_generation.is_none()
        && let Some(bytes) = read_checkpoint(
            &slot.checkpoint,
            &runtime.ownership_graph.budget,
            &slot.owner,
        )?
        && let Ok(provider_bytes) = decode_activation_checkpoint(
            &bytes,
            &slot.registration.key(),
            runtime.history_incarnation,
        )
        && let Ok(recovered) =
            decode_long_pattern_checkpoint(provider_bytes, &runtime.ownership_graph.budget)
    {
        runtime.generations.observe(recovered.generation);
        if recovered.frontier == head {
            return Ok(Some(recovered));
        }
        return rebuild_long_pattern_slot(runtime, slot, head, Some(recovered.generation));
    }
    let generation = runtime
        .generations
        .next(prior_generation)
        .map_err(|_| RebuildFailure::Integrity)?;
    let provider =
        rebuild_long_pattern_partition(runtime, &slot.registration, head, generation, &slot.pin)?;
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    let provider_bytes =
        encode_long_pattern_checkpoint(&provider, &runtime.ownership_graph.budget)?;
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    persist_predicate_checkpoint_bytes(
        &slot.checkpoint,
        &slot.registration.key(),
        runtime.history_incarnation,
        &provider_bytes,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )
    .map_err(|_| RebuildFailure::Transient)?;
    Ok(Some(provider))
}

fn rebuild_long_pattern_partition(
    runtime: &ExactTextRuntime,
    registration: &LongPatternRegistration,
    expected_head: CommitSequence,
    generation: ProjectionGeneration,
    work: &crate::exact_provider_owner::ProviderPin,
) -> Result<LongPatternProviderState, RebuildFailure> {
    work.ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    let QueryAccessKind::LongPatternCandidate { pattern, .. } = registration.step().access() else {
        return Err(RebuildFailure::Integrity);
    };
    let access = registration
        .program
        .internal_entity_access(registration.step().entity())
        .ok_or(RebuildFailure::Integrity)?;
    let field_count = access.internal_fields().count();
    let maximum_rows = pattern.bounds().rows() as usize;
    // Admit input tree/key/control metadata before copying page records. Deep
    // fields retain their independently admitted original decoded records.
    let _source_work = runtime
        .ownership_graph
        .admit(
            riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1 + 32 * 1024,
            registration,
            |_, inspection| {
                inspection
                    .prospective_btree::<EntityKey, riffdb_storage_api::StoredEntityRecordV1>(
                        maximum_rows,
                    )?;
                inspection.prospective_btree::<EntityKey, ()>(maximum_rows)?;
                inspection.prospective_btree::<&str, FieldId>(field_count)?;
                inspection.allocation(
                    maximum_rows
                        .checked_mul(16 * 1024)
                        .ok_or(riffdb_types::OwnedCapacityInspectionErrorV1)?,
                    std::mem::align_of::<usize>(),
                )
            },
        )
        .map_err(|_| RebuildFailure::Transient)?;
    let snapshot = runtime
        .storage
        .pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)
        .map_err(|_| RebuildFailure::Transient)?;
    if snapshot
        .application_frontier()
        .map_err(|_| RebuildFailure::Transient)?
        != Some(expected_head)
    {
        return Err(RebuildFailure::Transient);
    }
    let storage = ProjectionReadSource::from_snapshot(snapshot);
    let prefix = registration
        .step()
        .internal_entity_key_schema()
        .encode_entity_prefix(std::slice::from_ref(&registration.partition_value))
        .map_err(|_| RebuildFailure::Integrity)?;
    let limit = StorageScanLimit::new(REBUILD_PAGE_ROWS).ok_or(RebuildFailure::Integrity)?;
    let mut records = BTreeMap::<EntityKey, riffdb_storage_api::StoredEntityRecordV1>::new();
    let mut after = None;
    loop {
        work.ensure_active()
            .map_err(|_| RebuildFailure::Transient)?;
        let request = AuthoritativeEntityPartitionScanRequest::new(
            registration.step().internal_entity_id(),
            prefix.clone(),
            after,
            limit,
        )
        .map_err(|_| RebuildFailure::Integrity)?;
        let page = storage
            .pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)
            .map_err(|_| RebuildFailure::Transient)?
            .read_provider_entity_partition_records_v1(&request, &runtime.ownership_graph.budget)
            .map_err(|error| map_provider_policy_admission_error(error, generation))?;
        if page.application_head() != FrontierPosition::AppliedThrough(expected_head) {
            return Err(RebuildFailure::Transient);
        }
        for item in page.records() {
            let record = item.value();
            if records.len() >= pattern.bounds().rows() as usize {
                return Err(RebuildFailure::BoundExceeded(generation));
            }
            if records
                .insert(record.target().key().clone(), record.clone())
                .is_some()
            {
                return Err(RebuildFailure::Integrity);
            }
        }
        let Some(next) = page.next_after().cloned() else {
            break;
        };
        after = Some(next);
    }
    let policy: &PolicyScopedView = &registration.row_policy;
    if policy.protects(registration.step().internal_entity_id()) {
        let candidates = records.keys().cloned().collect::<Vec<_>>();
        let candidate_set = records.keys().cloned().collect::<BTreeSet<_>>();
        let policy_snapshot = storage
            .pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)
            .map_err(|_| RebuildFailure::Transient)?;
        let admission = authorize_provider_projected_candidates(
            &policy_snapshot,
            work,
            &runtime.ownership_graph.budget,
            registration.step().internal_entity_id(),
            &candidates,
            policy,
        )
        .map_err(|error| map_provider_policy_admission_error(error, generation))?;
        if !admission.covers(registration.step().internal_entity_id(), &candidate_set) {
            return Err(RebuildFailure::Integrity);
        }
        records.retain(|key, _| admission.admits(key));
    } else {
        policy
            .authorize_unprotected_projected_admission(registration.step().internal_entity_id())
            .map_err(|_| RebuildFailure::Integrity)?;
    }
    let access = registration
        .program
        .internal_entity_access(registration.step().entity())
        .ok_or(RebuildFailure::Integrity)?;
    let field_ids = access.internal_fields().collect::<BTreeMap<_, _>>();
    let text_field = *field_ids
        .get(pattern.field())
        .ok_or(RebuildFailure::Integrity)?;
    let mut provider = AdmittedLongPatternBuilderV1::new(
        pattern.profile(),
        pattern.bounds(),
        &runtime.ownership_graph.budget,
    )
    .map_err(|error| map_long_pattern_admission_failure(error, generation))?;
    for (key, record) in records {
        let source = record
            .fields()
            .fields()
            .binary_search_by_key(&text_field, |(field, _)| *field)
            .ok()
            .and_then(|index| match &record.fields().fields()[index].1 {
                CanonicalValue::String(value) => Some(value.as_str()),
                _ => None,
            })
            .ok_or(RebuildFailure::Integrity)?;
        let heap = riffdb_types::inspect_canonical_decode_capacity_v1(record.fields_encoded())
            .map_err(|_| RebuildFailure::Integrity)?
            .owned_heap_bytes();
        let release_bytes = heap
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(4 * record.fields_encoded().len() as u64))
            .and_then(|bytes| bytes.checked_add(32 * 1024))
            .ok_or(RebuildFailure::Integrity)?;
        let _release_work = runtime
            .ownership_graph
            .budget
            .reserve(release_bytes)
            .map_err(|_| RebuildFailure::Transient)?;
        let release = encode_long_pattern_release(&key, record.fields())?;
        provider
            .upsert(hash_entity_key(key.as_bytes()), source, &release)
            .map_err(|error| map_long_pattern_admission_failure(error, generation))?;
    }
    let provider = provider
        .finish()
        .map_err(|error| map_long_pattern_admission_failure(error, generation))?;
    Ok(LongPatternProviderState {
        provider,
        generation,
        frontier: expected_head,
    })
}

fn refresh_registered_tokenized_slots(
    runtime: &ExactTextRuntime,
    scope: RefreshScope,
) -> Result<(), ()> {
    let keys = runtime
        .registered_keys(ProviderFamily::Tokenized)
        .map_err(|_| ())?;
    for key in keys.iter().copied() {
        if scope == RefreshScope::All {
            service_demanded_slots(runtime);
        }
        let Some(slot) = runtime.registered_tokenized_slots(key).map_err(|_| ())? else {
            continue;
        };
        // Taking the demand marks it served by this refresh; a request
        // that still waits afterwards marks it again.
        if !slot.demanded.swap(false, Ordering::AcqRel) && scope == RefreshScope::Demanded {
            continue;
        }
        let (head, head_snapshot) = read_application_head_snapshot(
            &runtime.storage,
            &runtime.ownership_graph.snapshot_budget,
            &runtime.ownership_graph.budget,
        )
        .map_err(|_| ())?;
        let FrontierPosition::AppliedThrough(head) = head else {
            continue;
        };
        {
            let backoff = slot.transient_backoff.lock().map_err(|_| ())?;
            if backoff
                .as_ref()
                .is_some_and(|state| state.is_cooling_down(head, Instant::now()))
            {
                continue;
            }
        }
        let prior_pin = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &mut *state {
                TokenizedTextSlotState::Ready(epochs) if epochs.is_fresh_at(head) => continue,
                TokenizedTextSlotState::Ready(epochs) => {
                    if let Some(prior) = epochs.observed_unchanged_head.or_else(|| {
                        epochs
                            .current()
                            .and_then(TokenizedTextPartitionIndexV1::frontier)
                    }) && prior < head
                        && let [step] = slot.registration.query.representative_program().steps()
                    {
                        let entity_id = step.internal_entity_id();
                        let deps: Vec<riffdb_types::EntityTypeId> = slot
                            .registration
                            .row_policy
                            .internal_relationship_entities(entity_id)
                            .collect();
                        let partition_hash =
                            hash_partition_key(slot.registration.partition_key.as_bytes());
                        if head_snapshot.partition_unchanged_in_range(
                            prior,
                            head,
                            entity_id,
                            partition_hash,
                            &deps,
                        ) {
                            epochs.observed_unchanged_head = Some(head);
                            continue;
                        }
                    }
                    epochs.source_pin.clone()
                }
                TokenizedTextSlotState::IntegrityFailure => continue,
                _ => None,
            }
        };
        drop(head_snapshot);
        if let Some(prior_pin) = prior_pin
            && let [step] = slot.registration.query.representative_program().steps()
            && let Ok(prefix) = step
                .internal_entity_key_schema()
                .encode_entity_prefix(std::slice::from_ref(&slot.registration.partition_value))
        {
            match partition_unchanged_since_pin(
                runtime,
                &prior_pin,
                head,
                step.internal_entity_id(),
                &prefix,
                &slot.registration.row_policy,
                &slot.pin,
            ) {
                Ok(Some(next_pin)) => {
                    let mut state = slot.state.lock().map_err(|_| ())?;
                    if let TokenizedTextSlotState::Ready(epochs) = &mut *state {
                        epochs.observed_unchanged_head = Some(head);
                        epochs.source_pin = Some(next_pin);
                        continue;
                    }
                }
                Err(RebuildFailure::Transient) => continue,
                Ok(None) | Err(_) => {}
            }
        }
        let (prior_generation, has_prior_epoch) = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &*state {
                TokenizedTextSlotState::Ready(epochs) if epochs.is_fresh_at(head) => {
                    continue;
                }
                TokenizedTextSlotState::Ready(_) => {
                    let previous =
                        std::mem::replace(&mut *state, TokenizedTextSlotState::IntegrityFailure);
                    let TokenizedTextSlotState::Ready(epochs) = previous else {
                        return Err(());
                    };
                    let generation = epochs
                        .current()
                        .map(TokenizedTextPartitionIndexV1::generation)
                        .ok_or(())?;
                    *state = TokenizedTextSlotState::Rebuilding(epochs);
                    (Some(generation), true)
                }
                TokenizedTextSlotState::Rebuilding(epochs) => (
                    Some(
                        epochs
                            .current()
                            .map(TokenizedTextPartitionIndexV1::generation)
                            .ok_or(())?,
                    ),
                    true,
                ),
                TokenizedTextSlotState::Building => (None, false),
                TokenizedTextSlotState::Unavailable {
                    observed_head,
                    prior_generation,
                }
                | TokenizedTextSlotState::BoundExceeded {
                    observed_head,
                    prior_generation,
                } => {
                    if *observed_head == head {
                        continue;
                    }
                    let generation = *prior_generation;
                    *state = TokenizedTextSlotState::Building;
                    (Some(generation), false)
                }
                TokenizedTextSlotState::IntegrityFailure => continue,
            }
        };
        let result =
            rebuild_tokenized_slot(runtime, &slot, head, prior_generation, has_prior_epoch);
        let next_pin = capture_derived_source_pin(runtime, head, &slot.pin);
        let Ok(_publication) = slot.pin.publication() else {
            continue;
        };
        match result {
            Ok(Some(provider)) => {
                let mut state = slot.state.lock().map_err(|_| ())?;
                let retained = usize::try_from(
                    slot.registration
                        .query
                        .tokenized_plan()
                        .descriptor()
                        .static_bounds()
                        .retained_epochs,
                )
                .map_err(|_| ())?;
                let previous =
                    std::mem::replace(&mut *state, TokenizedTextSlotState::IntegrityFailure);
                let mut epochs = match previous {
                    TokenizedTextSlotState::Rebuilding(epochs) => epochs,
                    TokenizedTextSlotState::Building => TokenizedTextEpochs::one(provider.clone()),
                    _ => return Err(()),
                };
                if epochs
                    .current()
                    .is_none_or(|current| current.frontier() != provider.frontier())
                {
                    epochs.push(provider, retained);
                }
                epochs.source_pin = next_pin;
                *state = TokenizedTextSlotState::Ready(epochs);
                drop(state);
                *slot.transient_backoff.lock().map_err(|_| ())? = None;
                #[cfg(feature = "test-fixtures")]
                observe_test_point(TestPoint::AfterSelection, &slot.checkpoint, Some(head));
            }
            Ok(None) => {
                *slot.transient_backoff.lock().map_err(|_| ())? = None;
            }
            Err(RebuildFailure::Transient) => {
                let mut backoff = slot.transient_backoff.lock().map_err(|_| ())?;
                *backoff = Some(TokenizedTransientBackoff::next(
                    *backoff,
                    head,
                    Instant::now(),
                ));
            }
            Err(RebuildFailure::BoundExceeded(prior_generation)) => {
                *slot.transient_backoff.lock().map_err(|_| ())? = None;
                let mut state = slot.state.lock().map_err(|_| ())?;
                *state = TokenizedTextSlotState::BoundExceeded {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Capacity(prior_generation)) => {
                *slot.transient_backoff.lock().map_err(|_| ())? = None;
                let mut state = slot.state.lock().map_err(|_| ())?;
                *state = TokenizedTextSlotState::Unavailable {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Integrity) => {
                *slot.transient_backoff.lock().map_err(|_| ())? = None;
                let mut state = slot.state.lock().map_err(|_| ())?;
                *state = TokenizedTextSlotState::IntegrityFailure;
            }
        }
    }
    Ok(())
}

fn refresh_registered_predicate_slots(
    runtime: &ExactTextRuntime,
    scope: RefreshScope,
) -> Result<(), ()> {
    let keys = runtime
        .registered_keys(ProviderFamily::Predicate)
        .map_err(|_| ())?;
    for key in keys.iter().copied() {
        if scope == RefreshScope::All {
            service_demanded_slots(runtime);
        }
        let Some(slot) = runtime.registered_predicate_slots(key).map_err(|_| ())? else {
            continue;
        };
        // Taking the demand marks it served by this refresh; a request
        // that still waits afterwards marks it again.
        if !slot.demanded.swap(false, Ordering::AcqRel) && scope == RefreshScope::Demanded {
            continue;
        }
        let head = read_application_head(
            &runtime.storage,
            &runtime.ownership_graph.snapshot_budget,
            &runtime.ownership_graph.budget,
        )
        .map_err(|_| ())?;
        let FrontierPosition::AppliedThrough(head) = head else {
            continue;
        };
        let mut expected_ready = None;
        let (prior_generation, prior_frontier) = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &*state {
                ExactPredicateSlotState::Ready(provider)
                    if provider.binding().frontier() == head && !provider.has_source_pin() =>
                {
                    continue;
                }
                ExactPredicateSlotState::Ready(provider) => {
                    expected_ready = Some((provider).clone());
                    (
                        Some(provider.binding().generation()),
                        Some(provider.binding().frontier()),
                    )
                }
                ExactPredicateSlotState::Rebuilding(generation) => (Some(*generation), None),
                ExactPredicateSlotState::Building => (None, None),
                ExactPredicateSlotState::Unavailable {
                    observed_head,
                    prior_generation,
                }
                | ExactPredicateSlotState::BoundExceeded {
                    observed_head,
                    prior_generation,
                } => {
                    if *observed_head == head {
                        continue;
                    }
                    let generation = *prior_generation;
                    *state = ExactPredicateSlotState::Rebuilding(generation);
                    (Some(generation), None)
                }
                ExactPredicateSlotState::IntegrityFailure => continue,
            }
        };
        let result = rebuild_predicate_slot(runtime, &slot, head, prior_generation);
        let Ok(_publication) = slot.pin.publication() else {
            continue;
        };
        let mut state = slot.state.lock().map_err(|_| ())?;
        // This worker is the sole checkpoint writer. Still compare
        // the exact expected selection after sync/reopen, so retirement
        // or a replaced selection cannot admit a stale private result.
        let expected_selection = match &*state {
            ExactPredicateSlotState::Ready(previous) => {
                expected_ready
                    .as_ref()
                    .is_some_and(|expected| expected.same_allocation(previous))
                    && Some(previous.binding().generation()) == prior_generation
                    && Some(previous.binding().frontier()) == prior_frontier
            }
            ExactPredicateSlotState::Building => {
                prior_generation.is_none() && prior_frontier.is_none()
            }
            ExactPredicateSlotState::Rebuilding(generation) => {
                Some(*generation) == prior_generation && prior_frontier.is_none()
            }
            _ => false,
        };
        if !expected_selection {
            continue;
        }
        match result {
            Ok(Some(provider)) => {
                if provider.binding().frontier() != provider.source_frontier()
                    || provider.source_frontier() > head
                    || !provider.validates_frontier(provider.source_frontier())
                {
                    *state = ExactPredicateSlotState::IntegrityFailure;
                    continue;
                }
                #[cfg(feature = "test-fixtures")]
                observe_test_point(
                    TestPoint::BeforeSelection,
                    &slot.checkpoint,
                    Some(provider.source_frontier()),
                );
                *state = ExactPredicateSlotState::Ready(riffdb_types::OwnedCapacitySharedV1::new(
                    provider,
                ));
                #[cfg(feature = "test-fixtures")]
                observe_test_point(TestPoint::AfterSelection, &slot.checkpoint, Some(head));
            }
            Ok(None) | Err(RebuildFailure::Transient) => {}
            Err(RebuildFailure::BoundExceeded(prior_generation)) => {
                *state = ExactPredicateSlotState::BoundExceeded {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Capacity(prior_generation)) => {
                *state = ExactPredicateSlotState::Unavailable {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Integrity) => {
                *state = ExactPredicateSlotState::IntegrityFailure;
            }
        }
    }
    Ok(())
}

fn refresh_registered_nullable_predicate_slots(
    runtime: &ExactTextRuntime,
    scope: RefreshScope,
) -> Result<(), ()> {
    let keys = runtime
        .registered_keys(ProviderFamily::NullablePredicate)
        .map_err(|_| ())?;
    for key in keys.iter().copied() {
        if scope == RefreshScope::All {
            service_demanded_slots(runtime);
        }
        let Some(slot) = runtime
            .registered_nullable_predicate_slots(key)
            .map_err(|_| ())?
        else {
            continue;
        };
        // Taking the demand marks it served by this refresh; a request
        // that still waits afterwards marks it again.
        if !slot.demanded.swap(false, Ordering::AcqRel) && scope == RefreshScope::Demanded {
            continue;
        }
        let head = read_application_head(
            &runtime.storage,
            &runtime.ownership_graph.snapshot_budget,
            &runtime.ownership_graph.budget,
        )
        .map_err(|_| ())?;
        let FrontierPosition::AppliedThrough(head) = head else {
            continue;
        };
        let mut expected_ready = None;
        let (prior_generation, prior_frontier) = {
            let mut state = slot.state.lock().map_err(|_| ())?;
            match &*state {
                NullableExactPredicateSlotState::Ready(provider)
                    if provider.binding().frontier() == head && !provider.has_source_pin() =>
                {
                    continue;
                }
                NullableExactPredicateSlotState::Ready(provider) => {
                    expected_ready = Some((provider).clone());
                    (
                        Some(provider.binding().generation()),
                        Some(provider.binding().frontier()),
                    )
                }
                NullableExactPredicateSlotState::Rebuilding(generation) => {
                    (Some(*generation), None)
                }
                NullableExactPredicateSlotState::Building => (None, None),
                NullableExactPredicateSlotState::Unavailable {
                    observed_head,
                    prior_generation,
                }
                | NullableExactPredicateSlotState::BoundExceeded {
                    observed_head,
                    prior_generation,
                } => {
                    if *observed_head == head {
                        continue;
                    }
                    let generation = *prior_generation;
                    *state = NullableExactPredicateSlotState::Rebuilding(generation);
                    (Some(generation), None)
                }
                NullableExactPredicateSlotState::IntegrityFailure => continue,
            }
        };
        let result = rebuild_nullable_predicate_slot(runtime, &slot, head, prior_generation);
        let Ok(_publication) = slot.pin.publication() else {
            continue;
        };
        let mut state = slot.state.lock().map_err(|_| ())?;
        // This worker is the sole checkpoint writer. Still compare
        // the exact expected selection after sync/reopen, so retirement
        // or a replaced selection cannot admit a stale private result.
        let expected_selection = match &*state {
            NullableExactPredicateSlotState::Ready(previous) => {
                expected_ready
                    .as_ref()
                    .is_some_and(|expected| expected.same_allocation(previous))
                    && Some(previous.binding().generation()) == prior_generation
                    && Some(previous.binding().frontier()) == prior_frontier
            }
            NullableExactPredicateSlotState::Building => {
                prior_generation.is_none() && prior_frontier.is_none()
            }
            NullableExactPredicateSlotState::Rebuilding(generation) => {
                Some(*generation) == prior_generation && prior_frontier.is_none()
            }
            _ => false,
        };
        if !expected_selection {
            continue;
        }
        match result {
            Ok(Some(provider)) => {
                if provider.binding().frontier() != provider.source_frontier()
                    || provider.source_frontier() > head
                    || !provider.validates_frontier(provider.source_frontier())
                {
                    *state = NullableExactPredicateSlotState::IntegrityFailure;
                    continue;
                }
                #[cfg(feature = "test-fixtures")]
                observe_test_point(
                    TestPoint::BeforeSelection,
                    &slot.checkpoint,
                    Some(provider.source_frontier()),
                );
                *state = NullableExactPredicateSlotState::Ready(
                    riffdb_types::OwnedCapacitySharedV1::new(provider),
                );
                #[cfg(feature = "test-fixtures")]
                observe_test_point(TestPoint::AfterSelection, &slot.checkpoint, Some(head));
            }
            Ok(None) | Err(RebuildFailure::Transient) => {}
            Err(RebuildFailure::BoundExceeded(prior_generation)) => {
                *state = NullableExactPredicateSlotState::BoundExceeded {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Capacity(prior_generation)) => {
                *state = NullableExactPredicateSlotState::Unavailable {
                    observed_head: head,
                    prior_generation,
                };
            }
            Err(RebuildFailure::Integrity) => {
                *state = NullableExactPredicateSlotState::IntegrityFailure;
            }
        }
    }
    Ok(())
}

fn rebuild_slot(
    runtime: &ExactTextRuntime,
    slot: &CapturedProviderSlot<ExactTextSlot>,
    head: CommitSequence,
    prior_generation: Option<ProjectionGeneration>,
) -> Result<Option<Selected<ExactTextProviderState>>, RebuildFailure> {
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::Preparing, &slot.checkpoint, Some(head));
    let previous = {
        let state = slot.state.lock().map_err(|_| RebuildFailure::Integrity)?;
        match &*state {
            ExactTextSlotState::Ready(previous) => Some((previous).clone()),
            _ => None,
        }
    };
    if let Some(previous) = previous {
        if Some(previous.generation()) != prior_generation {
            return Err(RebuildFailure::Transient);
        }
        let Some(captured) = CapturedSource::capture_successor(
            runtime,
            head,
            previous.generation(),
            &previous,
            &slot.pin,
        )?
        else {
            return Ok(None);
        };
        if let Some(next) = catch_up::prepare_text(&captured, &previous, &slot.registration)? {
            if next.source_frontier() != previous.source_frontier() {
                persist_checked_slot(runtime, slot, &next.provider)?;
            }
            return Ok(Some(next));
        }
    }
    let mut prior_generation = prior_generation;
    if prior_generation.is_none()
        && let Some(bytes) = read_checkpoint(
            &slot.checkpoint,
            &runtime.ownership_graph.budget,
            &slot.owner,
        )?
        && let Ok(provider_bytes) = decode_activation_checkpoint(
            &bytes,
            &slot.registration.key(),
            runtime.history_incarnation,
        )
        && let Ok(recovered) = recover_provider(
            &slot.registration,
            provider_bytes,
            &runtime.ownership_graph.budget,
        )
        && recovered.partition() == hash_partition_key(slot.registration.partition_key.as_bytes())
    {
        runtime.generations.observe(recovered.generation());
        prior_generation = Some(recovered.generation());
    }
    let generation = runtime
        .generations
        .next(prior_generation)
        .map_err(|_| RebuildFailure::Integrity)?;
    let captured = CapturedSource::capture(runtime, head, generation, &slot.pin)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::FullPartitionRead, &slot.checkpoint, Some(head));
    let (rows, candidates) = read_complete_partition(&captured, &slot.registration, generation)?;
    let (rows, _row_work) = rows.into_parts();
    let provider = match slot.registration.query.filter() {
        None => {
            let rows = rows
                .into_iter()
                .map(|(key, (text, _, output))| (key, (text, output)))
                .collect::<BTreeMap<_, _>>();
            ExactTextProviderState::V2(
                ExactTextPartitionIndexV2::rebuild_admitted_v1(
                    hash_partition_key(slot.registration.partition_key.as_bytes()),
                    generation,
                    head,
                    ExactTextProfileV1::BinaryUtf8V1,
                    &rows,
                    &runtime.ownership_graph.budget,
                )
                .map_err(|error| map_text_admission_failure(error, generation))?,
            )
        }
        Some(filter) => {
            let rows = rows
                .into_iter()
                .map(|(key, (text, filter, output))| {
                    (key, (text, filter.unwrap_or(CanonicalValue::Null), output))
                })
                .collect::<BTreeMap<_, _>>();
            ExactTextProviderState::V3(
                ExactTextPartitionIndexV3::rebuild_admitted_v1(
                    hash_partition_key(slot.registration.partition_key.as_bytes()),
                    generation,
                    head,
                    ExactTextProfileV1::BinaryUtf8V1,
                    filter.internal_field(),
                    &rows,
                    &runtime.ownership_graph.budget,
                )
                .map_err(|error| map_text_admission_failure(error, generation))?,
            )
        }
    };
    persist_checked_slot(runtime, slot, &provider)?;
    Ok(Some(Selected::new(provider, captured, candidates)?))
}

fn persist_checked_slot(
    runtime: &ExactTextRuntime,
    slot: &ExactTextSlot,
    provider: &ExactTextProviderState,
) -> Result<(), RebuildFailure> {
    if !slot
        .owner
        .is_active()
        .map_err(|_| RebuildFailure::Transient)?
    {
        return Err(RebuildFailure::Transient);
    }
    persist_checkpoint(
        &slot.checkpoint,
        &slot.registration.key(),
        runtime.history_incarnation,
        provider,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )
    .map_err(|_| RebuildFailure::Transient)?;
    let reopened = read_checkpoint(
        &slot.checkpoint,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )?
    .ok_or(RebuildFailure::Integrity)?;
    let bytes = decode_activation_checkpoint(
        &reopened,
        &slot.registration.key(),
        runtime.history_incarnation,
    )?;
    if recover_provider(&slot.registration, bytes, &runtime.ownership_graph.budget)
        .map_err(|error| map_text_admission_failure(error, provider.generation()))?
        != *provider
    {
        return Err(RebuildFailure::Integrity);
    }
    Ok(())
}

fn map_predicate_admission_failure(
    error: riffdb_projection::ExactPredicateAdmissionErrorV1,
    generation: ProjectionGeneration,
) -> RebuildFailure {
    match error {
        riffdb_projection::ExactPredicateAdmissionErrorV1::CapacityUnavailable => {
            RebuildFailure::Transient
        }
        riffdb_projection::ExactPredicateAdmissionErrorV1::Provider(error) => match error {
            riffdb_projection::ExactPredicateProviderErrorV1::BoundExceeded => {
                RebuildFailure::BoundExceeded(generation)
            }
            riffdb_projection::ExactPredicateProviderErrorV1::StateAmplification
            | riffdb_projection::ExactPredicateProviderErrorV1::FuelExhausted => {
                RebuildFailure::Capacity(generation)
            }
            _ => RebuildFailure::Integrity,
        },
    }
}

fn rebuild_predicate_slot(
    runtime: &ExactTextRuntime,
    slot: &CapturedProviderSlot<ExactPredicateSlot>,
    head: CommitSequence,
    prior_generation: Option<ProjectionGeneration>,
) -> Result<Option<Selected<AdmittedPredicateProviderV4>>, RebuildFailure> {
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::Preparing, &slot.checkpoint, Some(head));
    let previous = {
        let state = slot.state.lock().map_err(|_| RebuildFailure::Integrity)?;
        match &*state {
            ExactPredicateSlotState::Ready(previous) => Some((previous).clone()),
            _ => None,
        }
    };
    if let Some(previous) = previous {
        if Some(previous.binding().generation()) != prior_generation {
            return Err(RebuildFailure::Transient);
        }
        let Some(captured) = CapturedSource::capture_successor(
            runtime,
            head,
            previous.binding().generation(),
            &previous,
            &slot.pin,
        )?
        else {
            return Ok(None);
        };
        if let Some(next) = catch_up::prepare_predicate(&captured, &previous, &slot.registration)? {
            if next.source_frontier() != previous.source_frontier() {
                persist_checked_predicate_slot(runtime, slot, &next.provider)?;
            }
            return Ok(Some(next));
        }
    }
    let mut prior_generation = prior_generation;
    if prior_generation.is_none()
        && let Some(bytes) = read_checkpoint(
            &slot.checkpoint,
            &runtime.ownership_graph.budget,
            &slot.owner,
        )?
        && let Ok(provider_bytes) = decode_activation_checkpoint(
            &bytes,
            &slot.registration.key(),
            runtime.history_incarnation,
        )
        && let Ok(recovered) = ExactPredicatePartitionIndexV4::from_checkpoint_bytes_admitted_v1(
            provider_bytes,
            &runtime.ownership_graph.budget,
        )
        && recovered.binding().plan() == slot.registration.query.identity()
        && recovered.binding().policy_shape() == slot.registration.policy_shape
        && recovered.binding().partition()
            == hash_partition_key(slot.registration.partition_key.as_bytes())
    {
        runtime
            .generations
            .observe(recovered.binding().generation());
        prior_generation = Some(recovered.binding().generation());
    }
    let generation = runtime
        .generations
        .next(prior_generation)
        .map_err(|_| RebuildFailure::Integrity)?;
    let captured = CapturedSource::capture(runtime, head, generation, &slot.pin)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::FullPartitionRead, &slot.checkpoint, Some(head));
    let (rows, candidates) =
        read_complete_predicate_partition(&captured, &slot.registration, generation)?;
    let binding = ExactPredicateProviderBindingV1::new(
        slot.registration.query.identity(),
        slot.registration.query.program(),
        slot.registration.policy_shape,
        hash_partition_key(slot.registration.partition_key.as_bytes()),
        runtime.history_incarnation,
        generation,
        head,
    )
    .map_err(|_| RebuildFailure::Integrity)?;
    let provider = ExactPredicatePartitionIndexV4::rebuild_admitted_v1(
        binding,
        slot.registration.query.program(),
        &rows,
        &runtime.ownership_graph.budget,
    )
    .map_err(|error| map_predicate_admission_failure(error, generation))?;
    persist_checked_predicate_slot(runtime, slot, &provider)?;
    Ok(Some(Selected::from_shared(
        provider.into_closed_allocation(),
        captured,
        candidates,
    )?))
}

fn persist_checked_predicate_slot(
    runtime: &ExactTextRuntime,
    slot: &ExactPredicateSlot,
    provider: &ExactPredicatePartitionIndexV4,
) -> Result<(), RebuildFailure> {
    if !slot
        .owner
        .is_active()
        .map_err(|_| RebuildFailure::Transient)?
    {
        return Err(RebuildFailure::Transient);
    }
    persist_predicate_checkpoint(
        &slot.checkpoint,
        &slot.registration.key(),
        runtime.history_incarnation,
        provider,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )
    .map_err(|_| RebuildFailure::Transient)?;
    let reopened = read_checkpoint(
        &slot.checkpoint,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )?
    .ok_or(RebuildFailure::Integrity)?;
    let bytes = decode_activation_checkpoint(
        &reopened,
        &slot.registration.key(),
        runtime.history_incarnation,
    )?;
    if *ExactPredicatePartitionIndexV4::from_checkpoint_bytes_admitted_v1(
        bytes,
        &runtime.ownership_graph.budget,
    )
    .map_err(|error| map_predicate_admission_failure(error, provider.binding().generation()))?
        != *provider
    {
        return Err(RebuildFailure::Integrity);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct TokenizedRebuildWeight {
    total_terms: u64,
    total_term_bytes: u64,
    max_field_term_bytes: u64,
    total_output_bytes: u64,
}

fn ascii_word_runs(value: &str) -> u64 {
    let mut runs = 0u64;
    let mut in_run = false;
    for byte in value.bytes() {
        let alnum = byte.is_ascii_alphanumeric();
        if alnum && !in_run {
            runs += 1;
        }
        in_run = alnum;
    }
    runs
}

/// Strict mathematical lower bound on `TokenizedTextPartitionIndexV1::rebuild_admitted_v1`'s
/// internal Phase 1 reservation (independent of `active_owners` or `has_prior_epoch`).
/// Mirrors the unconditional `allocation_upper_bound` terms in
/// `riffdb_projection::tokenized_text_admission::rebuild_phase1_maximum`:
/// - `StandardV1 | EnglishStemV1 | EnglishStemV2`: `2 * 256 * max_field_term_bytes + 2 * 4 * total_term_bytes + 2 * 132 * total_terms`
/// - `KeywordV1`: `2 * 4 * total_term_bytes`
/// - `output`: `2 * output_len`
fn tokenized_rebuild_lower_bound(
    analyzer: riffdb_types::TextAnalyzerV1,
    weight: TokenizedRebuildWeight,
) -> Option<u64> {
    let text_lower = match analyzer {
        riffdb_types::TextAnalyzerV1::KeywordV1 => weight.total_term_bytes.checked_mul(8)?,
        riffdb_types::TextAnalyzerV1::StandardV1
        | riffdb_types::TextAnalyzerV1::EnglishStemV1
        | riffdb_types::TextAnalyzerV1::EnglishStemV2 => {
            let nfkc = weight.max_field_term_bytes.checked_mul(512)?;
            let bytes = weight.total_term_bytes.checked_mul(8)?;
            let terms = weight.total_terms.checked_mul(264)?;
            nfkc.checked_add(bytes)?.checked_add(terms)?
        }
    };
    let output_lower = weight.total_output_bytes.checked_mul(2)?;
    text_lower.checked_add(output_lower)
}

fn rebuild_tokenized_slot(
    runtime: &ExactTextRuntime,
    slot: &CapturedProviderSlot<TokenizedTextSlot>,
    head: CommitSequence,
    prior_generation: Option<ProjectionGeneration>,
    has_prior_epoch: bool,
) -> Result<Option<AdmittedTokenizedProvider>, RebuildFailure> {
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    if prior_generation.is_none()
        && let Some(bytes) = read_checkpoint(
            &slot.checkpoint,
            &runtime.ownership_graph.budget,
            &slot.owner,
        )?
        && let Ok(provider_bytes) = decode_activation_checkpoint(
            &bytes,
            &slot.registration.key(),
            runtime.history_incarnation,
        )
        && let Ok(recovered) = TokenizedTextPartitionIndexV1::from_checkpoint_bytes_admitted_v1(
            provider_bytes,
            &runtime.ownership_graph.budget,
        )
        && recovered.config().index_identity()
            == slot.registration.query.tokenized_plan().index_identity()
        && recovered.partition() == hash_partition_key(slot.registration.partition_key.as_bytes())
    {
        runtime.generations.observe(recovered.generation());
        if recovered.frontier() == Some(head) {
            return Ok(Some(recovered));
        }
        // Release the stale checkpoint's owned bytes before rebuilding so it
        // neither consumes budget nor marks `has_prior_epoch = true`.
        let recovered_generation = recovered.generation();
        drop(recovered);
        drop(bytes);
        return rebuild_tokenized_slot(runtime, slot, head, Some(recovered_generation), false);
    }
    let generation = runtime
        .generations
        .next(prior_generation)
        .map_err(|_| RebuildFailure::Integrity)?;
    let plan = slot.registration.query.tokenized_plan();
    let config = TokenizedTextConfigV1::new(
        plan.index_identity(),
        plan.analyzer(),
        plan.fields()
            .iter()
            .map(|field| TokenizedTextFieldV1::new(field.field(), field.weight()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| RebuildFailure::Integrity)?,
    )
    .map_err(|_| RebuildFailure::Integrity)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::FullPartitionRead, &slot.checkpoint, Some(head));
    let (rows, weight) = read_complete_tokenized_partition(
        runtime,
        &slot.registration,
        head,
        generation,
        has_prior_epoch,
        &slot.pin,
    )?;
    if rows.len() > riffdb_projection::MAX_TOKENIZED_DOCUMENTS_V1 {
        return Err(RebuildFailure::Capacity(generation));
    }
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    let budget = &runtime.ownership_graph.budget;
    let before_refusal_seq = budget.budget_refusal_seq();
    let provider = TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
        &config,
        hash_partition_key(slot.registration.partition_key.as_bytes()),
        generation,
        head,
        &rows,
        budget,
    )
    .map_err(|error| match error {
        TokenizedTextAdmissionErrorV1::CapacityUnavailable => {
            if let Ok(usable_limit) = budget.usable_limit_bytes()
                && tokenized_rebuild_lower_bound(config.analyzer(), weight)
                    .and_then(|lower| rows.reserved_bytes().checked_add(lower))
                    .is_none_or(|needed| needed > usable_limit)
            {
                return RebuildFailure::Capacity(generation);
            }
            if !has_prior_epoch
                && let Some(snapshot) = budget.last_refusal_since(before_refusal_seq)
            {
                let fixed_runtime_reserved = rows
                    .reserved_bytes()
                    .saturating_add(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES);
                if snapshot.sole_owner && snapshot.reserved_bytes_floor <= fixed_runtime_reserved {
                    return RebuildFailure::Capacity(generation);
                }
            }
            RebuildFailure::Transient
        }
        TokenizedTextAdmissionErrorV1::Provider(
            riffdb_projection::TokenizedTextErrorV1::PartitionLimit
            | riffdb_projection::TokenizedTextErrorV1::DocumentLimit
            | riffdb_projection::TokenizedTextErrorV1::OutputLimit
            | riffdb_projection::TokenizedTextErrorV1::CheckpointLimit,
        ) => RebuildFailure::Capacity(generation),
        _ => RebuildFailure::Integrity,
    })?;
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    persist_tokenized_checkpoint(
        &slot.checkpoint,
        &slot.registration.key(),
        runtime.history_incarnation,
        &provider,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )
    .map_err(|_| RebuildFailure::Transient)?;
    Ok(Some(provider))
}

fn read_complete_tokenized_partition(
    runtime: &ExactTextRuntime,
    registration: &TokenizedTextRegistration,
    expected_head: CommitSequence,
    generation: ProjectionGeneration,
    has_prior_epoch: bool,
    work: &crate::exact_provider_owner::ProviderPin,
) -> Result<
    (
        GuardedSourceRows<Vec<TokenizedTextMutationV1>>,
        TokenizedRebuildWeight,
    ),
    RebuildFailure,
> {
    work.ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    let mut row_work = SourceRowsWork::new_for_generation(
        &runtime.ownership_graph.budget,
        generation,
        has_prior_epoch,
    )?;
    let program = registration.query.representative_program();
    let step = program.steps().first().ok_or(RebuildFailure::Integrity)?;
    if program.steps().len() != 1 {
        return Err(RebuildFailure::Integrity);
    }
    let access = program
        .internal_entity_access(step.entity())
        .ok_or(RebuildFailure::Integrity)?;
    let partition_field_name = step
        .predicates()
        .iter()
        .find(|predicate| {
            predicate.operator() == riffdb_query_ir::QueryPredicateOperator::Equal
                && matches!(
                    predicate.value(),
                    riffdb_query_ir::QueryPredicateValue::Parameter(name)
                        if name == program.partition_parameter()
                )
        })
        .map(riffdb_query_ir::QueryPredicate::field)
        .ok_or(RebuildFailure::Integrity)?;
    let partition_field = access
        .internal_field_id(partition_field_name)
        .ok_or(RebuildFailure::Integrity)?;
    row_work.reserve_tree::<FieldId, ()>(step.selected_fields().len().saturating_add(1))?;
    let mut output_fields = step
        .selected_fields()
        .iter()
        .map(|name| {
            access
                .internal_field_id(name)
                .ok_or(RebuildFailure::Integrity)
        })
        .collect::<Result<BTreeSet<FieldId>, _>>()?;
    if let Some(vf) = registration.query.tokenized_plan().ranking().vector_field() {
        output_fields.insert(vf);
    }
    row_work.reserve_tree::<FieldId, ()>(registration.query.tokenized_plan().fields().len())?;
    let text_fields = registration
        .query
        .tokenized_plan()
        .fields()
        .iter()
        .map(|field| field.field())
        .collect::<BTreeSet<_>>();
    let snapshot = runtime
        .storage
        .pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)
        .map_err(|_| RebuildFailure::Transient)?;
    let catalog = snapshot
        .read_active_catalog()
        .map_err(|_| RebuildFailure::Transient)?
        .ok_or(RebuildFailure::Transient)?;
    if snapshot
        .application_frontier()
        .map_err(|_| RebuildFailure::Transient)?
        != Some(expected_head)
        || catalog.lineage() != program.contract().lineage()
        || catalog.contract_version() != program.contract().version()
        || catalog.bundle_hash() != program.contract().bundle_hash()
    {
        return Err(RebuildFailure::Transient);
    }
    let prefix = step
        .internal_entity_key_schema()
        .encode_entity_prefix(std::slice::from_ref(&registration.partition_value))
        .map_err(|_| RebuildFailure::Integrity)?;
    let mut after = None;
    let mut hidden_candidates = 0_usize;
    let mut visible_candidates = 0_usize;
    let mut max_page_rows = usize::from(REBUILD_PAGE_ROWS);
    let mut weight = TokenizedRebuildWeight::default();
    row_work.reserve_tree::<EntityKey, (Vec<(FieldId, String)>, CanonicalRecord)>(1)?;
    let mut rows =
        BTreeMap::<riffdb_types::EntityKey, (Vec<(FieldId, String)>, CanonicalRecord)>::new();
    let mut retain = |row_work: &mut SourceRowsWork,
                      record: &riffdb_storage_api::StoredEntityRecordV1| {
        let key = record.target().key();
        let values = record.fields().fields();
        if values
            .iter()
            .find(|(field, _)| *field == partition_field)
            .map(|(_, value)| value)
            != Some(&registration.partition_value)
        {
            return Err(RebuildFailure::Integrity);
        }
        row_work.reserve_tokenized_row(
            record.fields(),
            text_fields.len(),
            output_fields.len(),
            record.target().key().as_bytes().len(),
        )?;
        let fields = values
            .iter()
            .filter(|(field, _)| text_fields.contains(field))
            .filter_map(|(field, value)| match value {
                CanonicalValue::String(value) => Some(Ok((*field, value.as_str().to_owned()))),
                CanonicalValue::Null => None,
                _ => Some(Err(RebuildFailure::Integrity)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let output = CanonicalRecord::new(
            values
                .iter()
                .filter(|(field, _)| output_fields.contains(field))
                .cloned()
                .collect(),
        )
        .map_err(|_| RebuildFailure::Integrity)?;
        let output_encoded = riffdb_types::canonical_record_encoded_len(&output)
            .map_err(|_| RebuildFailure::Integrity)?;
        for (_, text) in &fields {
            let (terms, term_bytes) = if text.is_ascii() {
                (
                    ascii_word_runs(text),
                    u64::try_from(text.len()).unwrap_or(u64::MAX),
                )
            } else {
                let len = u64::try_from(text.len()).unwrap_or(u64::MAX);
                let exp = u64::try_from(riffdb_types::UNICODE_FOLD_V1_MAXIMUM_EXPANSION)
                    .unwrap_or(u64::MAX);
                (len, len.saturating_mul(exp))
            };
            weight.total_terms = weight.total_terms.saturating_add(terms);
            weight.total_term_bytes = weight.total_term_bytes.saturating_add(term_bytes);
            if term_bytes > weight.max_field_term_bytes {
                weight.max_field_term_bytes = term_bytes;
            }
        }
        weight.total_output_bytes = weight
            .total_output_bytes
            .saturating_add(u64::try_from(output_encoded).unwrap_or(u64::MAX));
        if output.len() != output_fields.len()
            || rows.insert(key.clone(), (fields, output)).is_some()
        {
            return Err(RebuildFailure::Integrity);
        }
        Ok(())
    };
    let budget = &runtime.ownership_graph.budget;
    loop {
        work.ensure_active()
            .map_err(|_| RebuildFailure::Transient)?;
        // At most this many keys could all be denied, or all but the last be
        // admitted within the visible allowance. Admission must not probe a
        // key after this pull's final hidden candidate or after the one probe
        // that detects visible overflow.
        #[cfg(feature = "test-fixtures")]
        let projected_hidden_limit =
            riffdb_policy::ceiling_fixture::effective_projected_hidden_ceiling(
                MAX_PROJECTED_POLICY_CANDIDATES_V1,
            );
        #[cfg(not(feature = "test-fixtures"))]
        let projected_hidden_limit = MAX_PROJECTED_POLICY_CANDIDATES_V1;
        let page_rows = (projected_hidden_limit.saturating_sub(hidden_candidates))
            .min(MAX_PROJECTED_POLICY_CANDIDATES_V1 - visible_candidates + 1)
            .min(max_page_rows);
        let limit = u16::try_from(page_rows)
            .ok()
            .and_then(StorageScanLimit::new)
            .ok_or(RebuildFailure::Integrity)?;
        let request = AuthoritativeEntityPartitionScanRequest::new(
            step.internal_entity_id(),
            prefix.clone(),
            after.clone(),
            limit,
        )
        .map_err(|_| RebuildFailure::Integrity)?;
        let policy: &PolicyScopedView = &registration.row_policy;
        if policy.protects(step.internal_entity_id()) {
            // Enumerate only keys. Policy evidence and admitted output are
            // read from the same pinned frontier; denied payloads never become
            // an owned source page or contribute to its byte limit.
            let page = row_work.run_storage_admission(generation, 8 * 1024 * 1024, || {
                snapshot.read_provider_entity_partition_keys_v1(&request, budget)
            })?;
            let (keys, has_next) = &*page;
            let admission = row_work.run_storage_admission(generation, 16 * 1024 * 1024, || {
                authorize_provider_projected_candidates(
                    &snapshot,
                    work,
                    budget,
                    step.internal_entity_id(),
                    keys,
                    policy,
                )
            })?;
            for key in keys {
                if !admission.admits(key) {
                    hidden_candidates += 1;
                    if hidden_candidates == projected_hidden_limit {
                        return Err(RebuildFailure::BoundExceeded(generation));
                    }
                    continue;
                }
                // An admitted key past the visible allowance is refused before
                // its complete record is loaded.
                if visible_candidates == MAX_PROJECTED_POLICY_CANDIDATES_V1 {
                    return Err(RebuildFailure::BoundExceeded(generation));
                }
                visible_candidates += 1;
                work.ensure_active()
                    .map_err(|_| RebuildFailure::Transient)?;
                let target = EntityTarget::new(step.internal_entity_id(), key.clone())
                    .map_err(|_| RebuildFailure::Integrity)?;
                let record = row_work
                    .run_storage_admission(generation, 32 * 1024 * 1024, || {
                        snapshot.read_provider_entity_record_v1(&target, budget)
                    })?
                    .ok_or(RebuildFailure::Integrity)?;
                retain(&mut row_work, &record)?;
            }
            if !has_next {
                break;
            }
            after = Some(keys.last().ok_or(RebuildFailure::Integrity)?.clone());
        } else {
            policy
                .authorize_unprotected_projected_admission(step.internal_entity_id())
                .map_err(|_| RebuildFailure::Integrity)?;
            let before_page_seq = budget.budget_refusal_seq();
            let read_page = || snapshot.read_provider_entity_partition_records_v1(&request, budget);
            let page = match read_page() {
                Ok(page) => page,
                Err(error)
                    if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
                        && page_rows > 1
                        && budget.last_refusal_since(before_page_seq).is_some() =>
                {
                    // Narrow the unprotected scan page down toward 1 row so a
                    // large-row page buffer does not mask either remaining rows
                    // that do fit or exact whole-budget classification on the
                    // individual row that exceeds the provider budget.
                    max_page_rows = (page_rows / 2).max(1);
                    continue;
                }
                Err(error) => {
                    let first = row_work.classify_storage_admission_error(
                        error,
                        generation,
                        before_page_seq,
                        32 * 1024 * 1024,
                    );
                    if matches!(first, RebuildFailure::Capacity(_)) {
                        row_work.run_storage_admission(generation, 32 * 1024 * 1024, read_page)?
                    } else {
                        return Err(first);
                    }
                }
            };
            for source in page.records() {
                visible_candidates += 1;
                if visible_candidates > MAX_PROJECTED_POLICY_CANDIDATES_V1 {
                    return Err(RebuildFailure::BoundExceeded(generation));
                }
                retain(&mut row_work, source.value())?;
            }
            let Some(next) = page.next_after().cloned() else {
                break;
            };
            after = Some(next);
        }
    }
    let mutations = rows
        .into_iter()
        .map(|(key, (fields, output))| {
            TokenizedTextMutationV1::upsert(key, fields, output).map_err(|error| match error {
                riffdb_projection::TokenizedTextErrorV1::DocumentLimit
                | riffdb_projection::TokenizedTextErrorV1::OutputLimit => {
                    RebuildFailure::Capacity(generation)
                }
                _ => RebuildFailure::Integrity,
            })
        })
        .collect::<Result<Vec<_>, RebuildFailure>>()?;
    Ok((row_work.guard(mutations), weight))
}

fn rebuild_nullable_predicate_slot(
    runtime: &ExactTextRuntime,
    slot: &CapturedProviderSlot<NullableExactPredicateSlot>,
    head: CommitSequence,
    prior_generation: Option<ProjectionGeneration>,
) -> Result<Option<Selected<AdmittedPredicateProviderV5>>, RebuildFailure> {
    slot.pin
        .ensure_active()
        .map_err(|_| RebuildFailure::Transient)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::Preparing, &slot.checkpoint, Some(head));
    let previous = {
        let state = slot.state.lock().map_err(|_| RebuildFailure::Integrity)?;
        match &*state {
            NullableExactPredicateSlotState::Ready(previous) => Some((previous).clone()),
            _ => None,
        }
    };
    if let Some(previous) = previous {
        if Some(previous.binding().generation()) != prior_generation {
            return Err(RebuildFailure::Transient);
        }
        let Some(captured) = CapturedSource::capture_successor(
            runtime,
            head,
            previous.binding().generation(),
            &previous,
            &slot.pin,
        )?
        else {
            return Ok(None);
        };
        if let Some(next) = catch_up::prepare_predicate(&captured, &previous, &slot.registration)? {
            if next.source_frontier() != previous.source_frontier() {
                persist_checked_nullable_predicate_slot(runtime, slot, &next.provider)?;
            }
            return Ok(Some(next));
        }
    }
    let mut prior_generation = prior_generation;
    if prior_generation.is_none()
        && let Some(bytes) = read_checkpoint(
            &slot.checkpoint,
            &runtime.ownership_graph.budget,
            &slot.owner,
        )?
        && let Ok(provider_bytes) = decode_activation_checkpoint(
            &bytes,
            &slot.registration.key(),
            runtime.history_incarnation,
        )
        && let Ok(recovered) = ExactPredicatePartitionIndexV5::from_checkpoint_bytes_admitted_v1(
            provider_bytes,
            &runtime.ownership_graph.budget,
        )
        && recovered.binding().plan() == slot.registration.query.identity()
        && recovered.binding().policy_shape() == slot.registration.policy_shape
        && recovered.binding().partition()
            == hash_partition_key(slot.registration.partition_key.as_bytes())
    {
        runtime
            .generations
            .observe(recovered.binding().generation());
        prior_generation = Some(recovered.binding().generation());
    }
    let generation = runtime
        .generations
        .next(prior_generation)
        .map_err(|_| RebuildFailure::Integrity)?;
    let captured = CapturedSource::capture(runtime, head, generation, &slot.pin)?;
    #[cfg(feature = "test-fixtures")]
    observe_test_point(TestPoint::FullPartitionRead, &slot.checkpoint, Some(head));
    let (rows, candidates) =
        read_complete_predicate_partition(&captured, &slot.registration, generation)?;
    let binding = ExactPredicateProviderBindingV2::new(
        slot.registration.query.identity(),
        slot.registration.query.program(),
        slot.registration.policy_shape,
        hash_partition_key(slot.registration.partition_key.as_bytes()),
        runtime.history_incarnation,
        generation,
        head,
    )
    .map_err(|_| RebuildFailure::Integrity)?;
    let provider = ExactPredicatePartitionIndexV5::rebuild_admitted_v1(
        binding,
        slot.registration.query.program(),
        &rows,
        &runtime.ownership_graph.budget,
    )
    .map_err(|error| map_predicate_admission_failure(error, generation))?;
    persist_checked_nullable_predicate_slot(runtime, slot, &provider)?;
    Ok(Some(Selected::from_shared(
        provider.into_closed_allocation(),
        captured,
        candidates,
    )?))
}

fn persist_checked_nullable_predicate_slot(
    runtime: &ExactTextRuntime,
    slot: &NullableExactPredicateSlot,
    provider: &ExactPredicatePartitionIndexV5,
) -> Result<(), RebuildFailure> {
    if !slot
        .owner
        .is_active()
        .map_err(|_| RebuildFailure::Transient)?
    {
        return Err(RebuildFailure::Transient);
    }
    persist_predicate_checkpoint_bytes(
        &slot.checkpoint,
        &slot.registration.key(),
        runtime.history_incarnation,
        &provider
            .to_checkpoint_bytes_admitted_v1(&runtime.ownership_graph.budget)
            .map_err(|error| {
                map_predicate_admission_failure(error, provider.binding().generation())
            })?,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )
    .map_err(|_| RebuildFailure::Transient)?;
    let reopened = read_checkpoint(
        &slot.checkpoint,
        &runtime.ownership_graph.budget,
        &slot.owner,
    )?
    .ok_or(RebuildFailure::Integrity)?;
    let bytes = decode_activation_checkpoint(
        &reopened,
        &slot.registration.key(),
        runtime.history_incarnation,
    )?;
    if *ExactPredicatePartitionIndexV5::from_checkpoint_bytes_admitted_v1(
        bytes,
        &runtime.ownership_graph.budget,
    )
    .map_err(|error| map_predicate_admission_failure(error, provider.binding().generation()))?
        != *provider
    {
        return Err(RebuildFailure::Integrity);
    }
    Ok(())
}

fn read_complete_predicate_partition<R: ExactPredicateRegistrationView>(
    captured: &CapturedSource,
    registration: &R,
    generation: ProjectionGeneration,
) -> Result<
    (
        GuardedSourceRows<ExactPredicateSourceRows>,
        CandidatePopulation,
    ),
    RebuildFailure,
> {
    let access_program = registration.access_program();
    let step = access_program
        .steps()
        .first()
        .ok_or(RebuildFailure::Integrity)?;
    if access_program.steps().len() != 1 {
        return Err(RebuildFailure::Integrity);
    }
    let index_id = step.internal_index_id().ok_or(RebuildFailure::Integrity)?;
    let key_schema = step
        .internal_index_key_schema()
        .ok_or(RebuildFailure::Integrity)?;
    let mut row_work = SourceRowsWork::new(&captured.budget)?;
    let mut prefix = IndexRangePrefixBuilder::new(index_id);
    push_index_component(&mut prefix, registration.partition_value())?;
    let target = IndexRangeTarget::new(registration.partition_key().clone(), prefix.finish());
    let limit = StorageScanLimit::new(REBUILD_PAGE_ROWS).ok_or(RebuildFailure::Integrity)?;
    let access = access_program
        .internal_entity_access(step.entity())
        .ok_or(RebuildFailure::Integrity)?;
    row_work.reserve_tree::<FieldId, ()>(step.selected_fields().len())?;
    let output_fields = step
        .selected_fields()
        .iter()
        .map(|name| {
            access
                .internal_field_id(name)
                .ok_or(RebuildFailure::Integrity)
        })
        .collect::<Result<BTreeSet<FieldId>, _>>()?;
    let referenced_profiles = registration.referenced_profiles(&mut row_work)?;
    let maximum_candidates = usize::try_from(registration.max_candidates())
        .map_err(|_| RebuildFailure::Integrity)?
        .min(MAX_PROJECTED_POLICY_CANDIDATES_V1);
    let mut rows = BTreeMap::new();
    let mut candidates = CandidatePopulation::new(&captured.budget)?;
    let mut observed_entries = 0_usize;
    let mut after = None;
    loop {
        captured.ensure_active()?;
        let request = AuthoritativeIndexScanRequest::new(target.clone(), after, limit)
            .map_err(|_| RebuildFailure::Integrity)?;
        let page = captured
            .storage
            .read_provider_index_page_v1(&request, &captured.snapshot_budget, &captured.budget)
            .map_err(|_| RebuildFailure::Transient)?;
        for item in page.entries() {
            observed_entries = observed_entries
                .checked_add(1)
                .ok_or(RebuildFailure::Capacity(generation))?;
            if observed_entries > maximum_candidates {
                return Err(RebuildFailure::BoundExceeded(generation));
            }
            let _key_work = row_work.key_decode(
                item.value().key().as_bytes().len(),
                item.value().key().as_bytes().len(),
            )?;
            let decoded = key_schema
                .decode_index(item.value().key())
                .map_err(|_| RebuildFailure::Integrity)?;
            let entity_key = decoded.entity_key().clone();
            if !candidates.insert(&entity_key)? {
                return Err(RebuildFailure::Integrity);
            }
            let target = EntityTarget::new(step.internal_entity_id(), entity_key.clone())
                .map_err(|_| RebuildFailure::Integrity)?;
            let source = captured
                .storage
                .read_provider_entity_v1(&target, &captured.snapshot_budget, &captured.budget)
                .map_err(|_| RebuildFailure::Transient)?
                .ok_or(RebuildFailure::Transient)?;
            let record = captured.materialize(access_program, &source)?;
            row_work.reserve_row(
                record.fields(),
                referenced_profiles.len(),
                output_fields.len(),
                entity_key.as_bytes().len(),
            )?;
            let values = record
                .fields()
                .fields()
                .iter()
                .cloned()
                .collect::<BTreeMap<_, _>>();
            let fields = referenced_profiles
                .iter()
                .map(|(field, profile)| {
                    exact_reference_cell(values.get(field), *profile).map(|cell| (*field, cell))
                })
                .collect::<Result<BTreeMap<_, _>, _>>()?;
            let output = CanonicalRecord::new(
                record
                    .fields()
                    .fields()
                    .iter()
                    .filter(|(field, _)| output_fields.contains(field))
                    .cloned()
                    .collect(),
            )
            .map_err(|_| RebuildFailure::Integrity)?;
            if output.len() != output_fields.len()
                || rows
                    .insert(
                        entity_key.clone(),
                        ExactPredicateProviderRowV1::new(entity_key, fields, output),
                    )
                    .is_some()
            {
                return Err(RebuildFailure::Integrity);
            }
        }
        match &*page {
            AuthoritativeIndexScanPage::Page { next_after, .. } => after = Some(next_after.clone()),
            AuthoritativeIndexScanPage::ExactEnd { .. } => break,
        }
    }
    let policy = registration.row_policy();
    if policy.protects(step.internal_entity_id()) {
        row_work.reserve_keys(candidates.iter())?;
        let ordered_candidates = candidates.iter().cloned().collect::<Vec<_>>();
        let admission = captured
            .authorize_projected_candidates(step.internal_entity_id(), &ordered_candidates, policy)
            .map_err(|error| map_provider_policy_admission_error(error, generation))?;
        if !admission.covers(step.internal_entity_id(), &candidates) {
            return Err(RebuildFailure::Integrity);
        }
        rows.retain(|key, _| admission.admits(key));
    } else {
        policy
            .authorize_unprotected_projected_admission(step.internal_entity_id())
            .map_err(|_| RebuildFailure::Integrity)?;
    }
    Ok((row_work.guard(rows.into_values().collect()), candidates))
}

fn map_predicate_result_set_error(
    error: riffdb_query_executor::ExactPredicateResultSetErrorV1,
) -> ExactTextProjectionPortError {
    match error {
        riffdb_query_executor::ExactPredicateResultSetErrorV1::WindowInvalid
        | riffdb_query_executor::ExactPredicateResultSetErrorV1::ParameterInvalid => {
            ExactTextProjectionPortError::InputInvalid
        }
        riffdb_query_executor::ExactPredicateResultSetErrorV1::BoundExceeded => {
            ExactTextProjectionPortError::ResponseTooLarge
        }
        riffdb_query_executor::ExactPredicateResultSetErrorV1::ProviderUnavailable => {
            ExactTextProjectionPortError::Unavailable
        }
        riffdb_query_executor::ExactPredicateResultSetErrorV1::PlanMismatch
        | riffdb_query_executor::ExactPredicateResultSetErrorV1::MemberNotDeclared
        | riffdb_query_executor::ExactPredicateResultSetErrorV1::EpochProofMismatch => {
            ExactTextProjectionPortError::Integrity
        }
    }
}

fn map_text_admission_failure(
    error: ExactTextRebuildAdmissionErrorV1,
    generation: ProjectionGeneration,
) -> RebuildFailure {
    match error {
        ExactTextRebuildAdmissionErrorV1::CapacityUnavailable => RebuildFailure::Transient,
        ExactTextRebuildAdmissionErrorV1::Provider(
            riffdb_projection::ExactTextProviderErrorV1::PartitionRowLimit
            | riffdb_projection::ExactTextProviderErrorV1::OutputTooLarge,
        ) => RebuildFailure::BoundExceeded(generation),
        ExactTextRebuildAdmissionErrorV1::Provider(
            riffdb_projection::ExactTextProviderErrorV1::ValueTooLong
            | riffdb_projection::ExactTextProviderErrorV1::CheckpointTooLarge,
        ) => RebuildFailure::Capacity(generation),
        ExactTextRebuildAdmissionErrorV1::Provider(_) => RebuildFailure::Integrity,
    }
}

fn recover_provider(
    registration: &ExactTextRegistration,
    bytes: &[u8],
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<ExactTextProviderState, ExactTextRebuildAdmissionErrorV1> {
    match registration.query.filter() {
        None => ExactTextPartitionIndexV2::from_checkpoint_bytes_admitted_v1(bytes, budget)
            .map(ExactTextProviderState::V2),
        Some(filter) => {
            let provider =
                ExactTextPartitionIndexV3::from_checkpoint_bytes_admitted_v1(bytes, budget)?;
            if provider.filter_field() != filter.internal_field() {
                return Err(ExactTextRebuildAdmissionErrorV1::Provider(
                    riffdb_projection::ExactTextProviderErrorV1::InvalidCheckpoint,
                ));
            }
            Ok(ExactTextProviderState::V3(provider))
        }
    }
}

fn read_complete_partition(
    captured: &CapturedSource,
    registration: &ExactTextRegistration,
    generation: ProjectionGeneration,
) -> Result<(GuardedSourceRows<ExactTextSourceRows>, CandidatePopulation), RebuildFailure> {
    let program = registration.query.representative_program();
    let step = program.steps().first().ok_or(RebuildFailure::Integrity)?;
    if program.steps().len() != 1 {
        return Err(RebuildFailure::Integrity);
    }
    let index_id = step.internal_index_id().ok_or(RebuildFailure::Integrity)?;
    let key_schema = step
        .internal_index_key_schema()
        .ok_or(RebuildFailure::Integrity)?;
    let mut row_work = SourceRowsWork::new(&captured.budget)?;
    let mut prefix = IndexRangePrefixBuilder::new(index_id);
    push_index_component(&mut prefix, &registration.partition_value)?;
    let target = IndexRangeTarget::new(registration.partition_key.clone(), prefix.finish());
    let limit = StorageScanLimit::new(REBUILD_PAGE_ROWS).ok_or(RebuildFailure::Integrity)?;
    let access = program
        .internal_entity_access(step.entity())
        .ok_or(RebuildFailure::Integrity)?;
    row_work.reserve_tree::<FieldId, ()>(step.selected_fields().len())?;
    let output_fields = step
        .selected_fields()
        .iter()
        .map(|name| {
            access
                .internal_field_id(name)
                .ok_or(RebuildFailure::Integrity)
        })
        .collect::<Result<BTreeSet<FieldId>, _>>()?;
    let text_field = registration.query.binding().family().field();
    let filter_field = registration
        .query
        .filter()
        .map(|filter| filter.internal_field());
    let maximum_candidates =
        usize::try_from(registration.query.binding().family().max_candidates())
            .map_err(|_| RebuildFailure::Integrity)?
            .min(MAX_PROJECTED_POLICY_CANDIDATES_V1);
    let mut rows = BTreeMap::new();
    let mut candidates = CandidatePopulation::new(&captured.budget)?;
    let mut observed_entries = 0_usize;
    let mut after = None;
    loop {
        captured.ensure_active()?;
        let request = AuthoritativeIndexScanRequest::new(target.clone(), after, limit)
            .map_err(|_| RebuildFailure::Integrity)?;
        let page = captured
            .storage
            .read_provider_index_page_v1(&request, &captured.snapshot_budget, &captured.budget)
            .map_err(|_| RebuildFailure::Transient)?;
        for item in page.entries() {
            observed_entries = observed_entries
                .checked_add(1)
                .ok_or(RebuildFailure::Capacity(generation))?;
            if observed_entries > maximum_candidates {
                return Err(RebuildFailure::BoundExceeded(generation));
            }
            let _key_work = row_work.key_decode(
                item.value().key().as_bytes().len(),
                item.value().key().as_bytes().len(),
            )?;
            let decoded = key_schema
                .decode_index(item.value().key())
                .map_err(|_| RebuildFailure::Integrity)?;
            let entity_key = decoded.entity_key().clone();
            if !candidates.insert(&entity_key)? {
                return Err(RebuildFailure::Integrity);
            }
            let target = EntityTarget::new(step.internal_entity_id(), entity_key.clone())
                .map_err(|_| RebuildFailure::Integrity)?;
            let source = captured
                .storage
                .read_provider_entity_v1(&target, &captured.snapshot_budget, &captured.budget)
                .map_err(|_| RebuildFailure::Transient)?
                .ok_or(RebuildFailure::Transient)?;
            let record = captured.materialize(program, &source)?;
            row_work.reserve_row(
                record.fields(),
                0,
                output_fields.len(),
                entity_key.as_bytes().len(),
            )?;
            let text = match record
                .fields()
                .fields()
                .iter()
                .find(|(field, _)| *field == text_field)
                .map(|(_, value)| value)
            {
                None | Some(CanonicalValue::Null) => continue,
                Some(CanonicalValue::String(value)) => value.as_str().to_owned(),
                Some(_) => return Err(RebuildFailure::Integrity),
            };
            let output = CanonicalRecord::new(
                record
                    .fields()
                    .fields()
                    .iter()
                    .filter(|(field, _)| output_fields.contains(field))
                    .cloned()
                    .collect(),
            )
            .map_err(|_| RebuildFailure::Integrity)?;
            let filter = filter_field.and_then(|filter_field| {
                record
                    .fields()
                    .fields()
                    .iter()
                    .find(|(field, _)| *field == filter_field)
                    .map(|(_, value)| value.clone())
            });
            if output.len() != output_fields.len()
                || rows.insert(entity_key, (text, filter, output)).is_some()
            {
                return Err(RebuildFailure::Integrity);
            }
        }
        match &*page {
            AuthoritativeIndexScanPage::Page { next_after, .. } => after = Some(next_after.clone()),
            AuthoritativeIndexScanPage::ExactEnd { .. } => break,
        }
    }
    let policy: &PolicyScopedView = &registration.row_policy;
    if policy.protects(step.internal_entity_id()) {
        row_work.reserve_keys(candidates.iter())?;
        let ordered_candidates = candidates.iter().cloned().collect::<Vec<_>>();
        let admission = captured
            .authorize_projected_candidates(step.internal_entity_id(), &ordered_candidates, policy)
            .map_err(|error| map_provider_policy_admission_error(error, generation))?;
        if !admission.covers(step.internal_entity_id(), &candidates) {
            return Err(RebuildFailure::Integrity);
        }
        rows.retain(|key, _| admission.admits(key));
    } else {
        policy
            .authorize_unprotected_projected_admission(step.internal_entity_id())
            .map_err(|_| RebuildFailure::Integrity)?;
    }
    Ok((row_work.guard(rows), candidates))
}

fn map_provider_policy_admission_error(
    error: riffdb_storage_api::StorageError,
    generation: ProjectionGeneration,
) -> RebuildFailure {
    match error.kind() {
        riffdb_storage_api::StorageErrorKind::Unavailable => RebuildFailure::Transient,
        riffdb_storage_api::StorageErrorKind::LimitExceeded => RebuildFailure::Capacity(generation),
        _ => RebuildFailure::Integrity,
    }
}

fn authorize_provider_projected_candidates(
    snapshot: &riffdb_storage_redb::RedbOwnedSnapshot,
    work: &crate::exact_provider_owner::ProviderPin,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    entity: riffdb_types::EntityTypeId,
    candidates: &[EntityKey],
    policy: &PolicyScopedView,
) -> Result<
    riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
        riffdb_policy::AuthorizedProjectedRowAdmissionV1,
    >,
    riffdb_storage_api::StorageError,
> {
    struct Source<'a> {
        snapshot: &'a riffdb_storage_redb::RedbOwnedSnapshot,
        work: &'a crate::exact_provider_owner::ProviderPin,
    }
    impl riffdb_storage_api::ProviderPolicySourceReaderV1 for Source<'_> {
        fn read_provider_policy_fields_v1(
            &self,
            target: &riffdb_storage_api::EntityTarget,
            requested: &[FieldId],
            budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
        ) -> Result<
            Option<riffdb_storage_api::AdmittedProviderPolicyFieldsV1>,
            riffdb_storage_api::StorageError,
        > {
            self.work.ensure_active().map_err(|_| {
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                )
            })?;
            #[cfg(feature = "test-fixtures")]
            let _pressure = crate::exact_text_probe::policy_read_reservation(budget, 0);
            riffdb_storage_api::ProviderPolicySourceReaderV1::read_provider_policy_fields_v1(
                self.snapshot,
                target,
                requested,
                budget,
            )
        }
        fn read_provider_policy_index_range_v1(
            &self,
            request: &riffdb_storage_api::SnapshotIndexRangeRequestV1,
            budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
        ) -> Result<
            riffdb_types::exact_provider_budget_v1::ProviderAllocationOwner<
                riffdb_storage_api::ProviderPolicyIndexRangePageV1,
            >,
            riffdb_storage_api::StorageError,
        > {
            self.work.ensure_active().map_err(|_| {
                riffdb_storage_api::StorageError::new(
                    riffdb_storage_api::StorageErrorKind::Unavailable,
                    None,
                )
            })?;
            #[cfg(feature = "test-fixtures")]
            let _pressure = crate::exact_text_probe::policy_read_reservation(
                budget,
                (u64::from(request.limit().get()) + 3) * 32 * 1024,
            );
            riffdb_storage_api::ProviderPolicySourceReaderV1::read_provider_policy_index_range_v1(
                self.snapshot,
                request,
                budget,
            )
        }
    }
    riffdb_query_executor::authorize_provider_projected_candidates_admitted_v1(
        &Source { snapshot, work },
        entity,
        candidates,
        policy,
        budget,
    )
}

fn predicate_leaf_count(node: &ExactPredicateNodeV1) -> Result<usize, RebuildFailure> {
    match node {
        ExactPredicateNodeV1::Leaf(_) => Ok(1),
        ExactPredicateNodeV1::When { child, .. } => predicate_leaf_count(child),
        ExactPredicateNodeV1::And(children) | ExactPredicateNodeV1::Or(children) => {
            children.iter().try_fold(0_usize, |count, child| {
                count
                    .checked_add(predicate_leaf_count(child)?)
                    .ok_or(RebuildFailure::Transient)
            })
        }
    }
}

fn predicate_referenced_profiles(
    program: &riffdb_query_ir::ExactPredicateProgramV1,
    work: &mut SourceRowsWork,
) -> Result<BTreeMap<FieldId, ExactComparisonProfileV1>, RebuildFailure> {
    fn insert(
        profiles: &mut BTreeMap<FieldId, ExactComparisonProfileV1>,
        field: FieldId,
        profile: ExactComparisonProfileV1,
    ) -> Result<(), RebuildFailure> {
        if profiles
            .insert(field, profile)
            .is_some_and(|prior| prior != profile)
        {
            return Err(RebuildFailure::Integrity);
        }
        Ok(())
    }
    fn visit(
        node: &ExactPredicateNodeV1,
        profiles: &mut BTreeMap<FieldId, ExactComparisonProfileV1>,
    ) -> Result<(), RebuildFailure> {
        match node {
            ExactPredicateNodeV1::Leaf(leaf) => insert(profiles, leaf.field(), leaf.profile()),
            ExactPredicateNodeV1::When { child, .. } => visit(child, profiles),
            ExactPredicateNodeV1::And(children) | ExactPredicateNodeV1::Or(children) => {
                for child in children {
                    visit(child, profiles)?;
                }
                Ok(())
            }
        }
    }
    let count = predicate_leaf_count(program.predicate())?
        .checked_add(
            program
                .orders()
                .iter()
                .map(|order| order.terms().len())
                .sum::<usize>(),
        )
        .ok_or(RebuildFailure::Transient)?;
    work.reserve_tree::<FieldId, ExactComparisonProfileV1>(count)?;
    let mut profiles = BTreeMap::new();
    visit(program.predicate(), &mut profiles)?;
    for order in program.orders() {
        for term in order.terms() {
            insert(&mut profiles, term.field(), term.profile())?;
        }
    }
    Ok(profiles)
}

fn nullable_predicate_referenced_profiles(
    program: &riffdb_query_ir::ExactPredicateProgramV2,
    work: &mut SourceRowsWork,
) -> Result<BTreeMap<FieldId, ExactComparisonProfileV1>, RebuildFailure> {
    fn insert(
        profiles: &mut BTreeMap<FieldId, ExactComparisonProfileV1>,
        field: FieldId,
        profile: ExactComparisonProfileV1,
    ) -> Result<(), RebuildFailure> {
        if profiles
            .insert(field, profile)
            .is_some_and(|prior| prior != profile)
        {
            return Err(RebuildFailure::Integrity);
        }
        Ok(())
    }
    fn visit(
        node: &ExactPredicateNodeV1,
        profiles: &mut BTreeMap<FieldId, ExactComparisonProfileV1>,
    ) -> Result<(), RebuildFailure> {
        match node {
            ExactPredicateNodeV1::Leaf(leaf) => insert(profiles, leaf.field(), leaf.profile()),
            ExactPredicateNodeV1::When { child, .. } => visit(child, profiles),
            ExactPredicateNodeV1::And(children) | ExactPredicateNodeV1::Or(children) => {
                for child in children {
                    visit(child, profiles)?;
                }
                Ok(())
            }
        }
    }
    let count = predicate_leaf_count(program.predicate())?
        .checked_add(
            program
                .orders()
                .iter()
                .map(|order| order.terms().len())
                .sum::<usize>(),
        )
        .ok_or(RebuildFailure::Transient)?;
    work.reserve_tree::<FieldId, ExactComparisonProfileV1>(count)?;
    let mut profiles = BTreeMap::new();
    visit(program.predicate(), &mut profiles)?;
    for order in program.orders() {
        for term in order.terms() {
            insert(&mut profiles, term.field(), term.profile())?;
        }
    }
    Ok(profiles)
}

fn exact_reference_cell(
    value: Option<&CanonicalValue>,
    profile: ExactComparisonProfileV1,
) -> Result<ExactReferenceCellV1, RebuildFailure> {
    let Some(value) = value else {
        return Ok(ExactReferenceCellV1::Missing);
    };
    if matches!(value, CanonicalValue::Null) {
        return Ok(ExactReferenceCellV1::Null);
    }
    let scalar = match value {
        CanonicalValue::Bool(value) => ExactScalarV1::Bool(*value),
        CanonicalValue::I64(value) => ExactScalarV1::I64(*value),
        CanonicalValue::U64(value) => ExactScalarV1::U64(*value),
        CanonicalValue::Decimal(value) => ExactScalarV1::Decimal {
            coefficient: value.coefficient(),
            scale: value.spec().scale(),
        },
        CanonicalValue::Money(value) => ExactScalarV1::Money {
            currency: *value.currency().as_bytes(),
            coefficient: value.amount().coefficient(),
            scale: value.amount().spec().scale(),
        },
        CanonicalValue::String(value) => ExactScalarV1::String(value.as_str().to_owned()),
        CanonicalValue::Bytes(value) => ExactScalarV1::Bytes(value.as_bytes().to_vec()),
        CanonicalValue::Timestamp(value) => {
            let nanos = i128::from(value.seconds())
                .checked_mul(1_000_000_000)
                .and_then(|seconds| seconds.checked_add(i128::from(value.nanoseconds())))
                .ok_or(RebuildFailure::Integrity)?;
            ExactScalarV1::Timestamp(nanos)
        }
        CanonicalValue::Date(value) => ExactScalarV1::Date(value.days_since_unix_epoch()),
        CanonicalValue::Uuid(value) => ExactScalarV1::Uuid(*value),
        CanonicalValue::Enum {
            type_id,
            variant_id,
        } => ExactScalarV1::Enum {
            type_id: type_id.get(),
            variant_id: variant_id.get(),
        },
        CanonicalValue::Null
        | CanonicalValue::List(_)
        | CanonicalValue::Record(_)
        | CanonicalValue::Vector(_) => return Err(RebuildFailure::Integrity),
    };
    if scalar.profile() != profile {
        return Err(RebuildFailure::Integrity);
    }
    Ok(ExactReferenceCellV1::Value(scalar))
}

fn push_index_component(
    builder: &mut IndexRangePrefixBuilder,
    value: &CanonicalValue,
) -> Result<(), RebuildFailure> {
    let result = match value {
        CanonicalValue::Bool(value) => builder.push_bool(*value),
        CanonicalValue::I64(value) => builder.push_i64(*value),
        CanonicalValue::U64(value) => builder.push_u64(*value),
        CanonicalValue::String(value) => builder.push_str(value.as_str()),
        CanonicalValue::Bytes(value) => builder.push_bytes(value.as_bytes()),
        CanonicalValue::Timestamp(value) => builder.push_timestamp(*value),
        CanonicalValue::Date(value) => builder.push_date(*value),
        CanonicalValue::Uuid(value) => builder.push_uuid(value),
        CanonicalValue::Enum { variant_id, .. } => builder.push_enum_variant(*variant_id),
        CanonicalValue::Null
        | CanonicalValue::Decimal(_)
        | CanonicalValue::Money(_)
        | CanonicalValue::List(_)
        | CanonicalValue::Record(_)
        | CanonicalValue::Vector(_) => return Err(RebuildFailure::Integrity),
    };
    result.map(|_| ()).map_err(|_| RebuildFailure::Integrity)
}

fn persist_checkpoint(
    path: &Path,
    slot_key: &[u8],
    history_incarnation: u64,
    provider: &ExactTextProviderState,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    owner: &ProviderOwner,
) -> Result<(), std::io::Error> {
    let provider_bytes = provider
        .checkpoint_bytes(budget)
        .map_err(|_| std::io::Error::other("exact checkpoint integrity"))?;
    persist_predicate_checkpoint_bytes(
        path,
        slot_key,
        history_incarnation,
        &provider_bytes,
        budget,
        owner,
    )
}

fn encode_long_pattern_release(
    key: &EntityKey,
    fields: &CanonicalRecord,
) -> Result<Vec<u8>, RebuildFailure> {
    let encoded = encode_canonical_value(&CanonicalValue::Record(fields.clone()))
        .map_err(|_| RebuildFailure::Integrity)?;
    let key_len = u32::try_from(key.as_bytes().len()).map_err(|_| RebuildFailure::Integrity)?;
    let value_len = u32::try_from(encoded.len()).map_err(|_| RebuildFailure::Integrity)?;
    let mut output = Vec::with_capacity(8 + key.as_bytes().len() + encoded.len());
    output.extend_from_slice(&key_len.to_be_bytes());
    output.extend_from_slice(key.as_bytes());
    output.extend_from_slice(&value_len.to_be_bytes());
    output.extend_from_slice(&encoded);
    Ok(output)
}

fn decode_long_pattern_release(
    registration: &LongPatternRegistration,
    expected_hash: riffdb_types::EntityKeyHash,
    release: &[u8],
) -> Result<QueryRow, ExactTextProjectionPortError> {
    let key_len = release
        .get(..4)
        .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
        .map(u32::from_be_bytes)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or(ExactTextProjectionPortError::Integrity)?;
    let key_end = 4_usize
        .checked_add(key_len)
        .ok_or(ExactTextProjectionPortError::Integrity)?;
    let key = EntityKey::from_bytes(
        release
            .get(4..key_end)
            .ok_or(ExactTextProjectionPortError::Integrity)?
            .to_vec(),
    )
    .map_err(|_| ExactTextProjectionPortError::Integrity)?;
    if key.entity_type_id() != registration.step().internal_entity_id()
        || hash_entity_key(key.as_bytes()) != expected_hash
    {
        return Err(ExactTextProjectionPortError::Integrity);
    }
    let length_end = key_end
        .checked_add(4)
        .ok_or(ExactTextProjectionPortError::Integrity)?;
    let value_len = release
        .get(key_end..length_end)
        .and_then(|bytes| <[u8; 4]>::try_from(bytes).ok())
        .map(u32::from_be_bytes)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or(ExactTextProjectionPortError::Integrity)?;
    let value_end = length_end
        .checked_add(value_len)
        .ok_or(ExactTextProjectionPortError::Integrity)?;
    if value_end != release.len() {
        return Err(ExactTextProjectionPortError::Integrity);
    }
    let CanonicalValue::Record(record) = decode_canonical_value(
        release
            .get(length_end..value_end)
            .ok_or(ExactTextProjectionPortError::Integrity)?,
    )
    .map_err(|_| ExactTextProjectionPortError::Integrity)?
    else {
        return Err(ExactTextProjectionPortError::Integrity);
    };
    let access = registration
        .program
        .internal_entity_access(registration.step().entity())
        .ok_or(ExactTextProjectionPortError::Integrity)?;
    let mut fields = BTreeMap::new();
    for (name, field) in access.internal_fields() {
        if let Ok(index) = record
            .fields()
            .binary_search_by_key(&field, |(field, _)| *field)
        {
            fields.insert(name.to_owned(), record.fields()[index].1.clone());
        }
    }
    QueryRow::checked(registration.step().entity().to_owned(), fields)
        .ok_or(ExactTextProjectionPortError::Integrity)
}

const LONG_PATTERN_EPOCH_MAGIC: &[u8; 4] = b"RLPE";

fn encode_long_pattern_checkpoint(
    provider: &LongPatternProviderState,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<checkpoint_buffers::CheckpointBytes, RebuildFailure> {
    let state = provider
        .provider
        .to_checkpoint_bytes_admitted_v1(budget)
        .map_err(|error| map_long_pattern_admission_failure(error, provider.generation))?;
    let state_len = u32::try_from(state.len()).map_err(|_| RebuildFailure::Integrity)?;
    let maximum = u64::try_from(state.len())
        .ok()
        .and_then(|bytes| bytes.checked_mul(2))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or(RebuildFailure::Integrity)?;
    let work = budget
        .reserve(maximum)
        .map_err(|_| RebuildFailure::Transient)?;
    let mut output = Vec::with_capacity(24 + state.len());
    output.extend_from_slice(LONG_PATTERN_EPOCH_MAGIC);
    output.extend_from_slice(&1_u16.to_be_bytes());
    output.extend_from_slice(&0_u16.to_be_bytes());
    output.extend_from_slice(&provider.generation.to_be_bytes());
    output.extend_from_slice(&provider.frontier.to_be_bytes());
    output.extend_from_slice(&state_len.to_be_bytes());
    output.extend_from_slice(&state);
    work.commit_value(output)
        .map_err(|_| RebuildFailure::Transient)
}

fn map_long_pattern_admission_failure(
    error: LongPatternAdmissionErrorV1,
    generation: ProjectionGeneration,
) -> RebuildFailure {
    match error {
        LongPatternAdmissionErrorV1::CapacityUnavailable => RebuildFailure::Transient,
        LongPatternAdmissionErrorV1::Provider(
            LongPatternProviderErrorV1::RowBound | LongPatternProviderErrorV1::PartitionBound,
        ) => RebuildFailure::Capacity(generation),
        LongPatternAdmissionErrorV1::Provider(_) => RebuildFailure::Integrity,
    }
}

fn decode_long_pattern_checkpoint(
    bytes: &[u8],
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
) -> Result<LongPatternProviderState, RebuildFailure> {
    if bytes.len() < 28
        || &bytes[..4] != LONG_PATTERN_EPOCH_MAGIC
        || bytes[4..6] != 1_u16.to_be_bytes()
        || bytes[6..8] != [0, 0]
    {
        return Err(RebuildFailure::Integrity);
    }
    let generation = ProjectionGeneration::new(u64::from_be_bytes(
        bytes[8..16]
            .try_into()
            .map_err(|_| RebuildFailure::Integrity)?,
    ))
    .ok_or(RebuildFailure::Integrity)?;
    let frontier = CommitSequence::new(u64::from_be_bytes(
        bytes[16..24]
            .try_into()
            .map_err(|_| RebuildFailure::Integrity)?,
    ))
    .ok_or(RebuildFailure::Integrity)?;
    let state_len = usize::try_from(u32::from_be_bytes(
        bytes[24..28]
            .try_into()
            .map_err(|_| RebuildFailure::Integrity)?,
    ))
    .map_err(|_| RebuildFailure::Integrity)?;
    if 28_usize.checked_add(state_len) != Some(bytes.len()) {
        return Err(RebuildFailure::Integrity);
    }
    let provider = LongPatternPartitionV1::from_checkpoint_bytes_admitted_v1(&bytes[28..], budget)
        .map_err(|error| map_long_pattern_admission_failure(error, generation))?;
    Ok(LongPatternProviderState {
        provider,
        generation,
        frontier,
    })
}

fn persist_predicate_checkpoint(
    path: &Path,
    slot_key: &[u8],
    history_incarnation: u64,
    provider: &ExactPredicatePartitionIndexV4,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    owner: &ProviderOwner,
) -> Result<(), std::io::Error> {
    let provider_bytes = provider
        .to_checkpoint_bytes_admitted_v1(budget)
        .map_err(|_| std::io::Error::other("exact predicate checkpoint integrity"))?;
    persist_predicate_checkpoint_bytes(
        path,
        slot_key,
        history_incarnation,
        &provider_bytes,
        budget,
        owner,
    )
}

fn persist_predicate_checkpoint_bytes(
    path: &Path,
    slot_key: &[u8],
    history_incarnation: u64,
    provider_bytes: &[u8],
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    owner: &ProviderOwner,
) -> Result<(), std::io::Error> {
    if provider_bytes.len() > MAX_PROVIDER_CHECKPOINT_BYTES {
        return Err(std::io::Error::other("exact predicate checkpoint capacity"));
    }
    let path_bytes = u64::try_from(path.as_os_str().as_encoded_bytes().len())
        .ok()
        .and_then(|bytes| bytes.checked_mul(4))
        .and_then(|bytes| {
            bytes.checked_add(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES)
        })
        .ok_or_else(|| std::io::Error::other("exact checkpoint capacity"))?;
    let _path_work = budget
        .reserve(path_bytes)
        .map_err(|_| std::io::Error::other("exact checkpoint capacity"))?;
    let bytes = checkpoint_buffers::admit_activation_checkpoint_bytes(
        slot_key,
        history_incarnation,
        provider_bytes,
        budget,
    )
    .map_err(|_| std::io::Error::other("exact predicate checkpoint integrity"))?;
    let (binding, allow_initial) = owner
        .artifact_binding()
        .map_err(|_| std::io::Error::other("exact checkpoint custody"))?;
    let custody = crate::exact_provider_checkpoint_custody::CheckpointCustody::open_bound(
        path,
        &binding,
        allow_initial,
    )?;
    custody.publish_tracked(
        &bytes,
        || {
            #[cfg(feature = "test-fixtures")]
            observe_test_point(TestPoint::BeforeFileSync, path, None);
        },
        || {
            #[cfg(feature = "test-fixtures")]
            observe_test_point(TestPoint::AfterFileSync, path, None);
        },
        |manifest| {
            owner
                .record_artifact(manifest)
                .map_err(|_| std::io::Error::other("exact checkpoint custody"))
        },
    )
}

fn persist_tokenized_checkpoint(
    path: &Path,
    slot_key: &[u8],
    history_incarnation: u64,
    provider: &TokenizedTextPartitionIndexV1,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    owner: &ProviderOwner,
) -> Result<(), std::io::Error> {
    let provider_bytes = provider
        .to_checkpoint_bytes_admitted_v1(budget)
        .map_err(|_| std::io::Error::other("tokenized checkpoint integrity"))?;
    persist_predicate_checkpoint_bytes(
        path,
        slot_key,
        history_incarnation,
        &provider_bytes,
        budget,
        owner,
    )
}

fn read_checkpoint(
    path: &Path,
    budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    owner: &ProviderOwner,
) -> Result<Option<checkpoint_buffers::CheckpointBytes>, RebuildFailure> {
    let _custody_work = budget
        .reserve(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES)
        .map_err(|_| RebuildFailure::Transient)?;
    let (binding, allow_initial) = owner
        .artifact_binding()
        .map_err(|_| RebuildFailure::Integrity)?;
    let custody = crate::exact_provider_checkpoint_custody::CheckpointCustody::open_bound(
        path,
        &binding,
        allow_initial,
    )
    .map_err(|_| RebuildFailure::Transient)?;
    owner
        .record_artifact(
            custody
                .owned_manifest()
                .map_err(|_| RebuildFailure::Transient)?,
        )
        .map_err(|_| RebuildFailure::Integrity)?;
    let Some(mut file) = custody.read().map_err(|_| RebuildFailure::Transient)? else {
        return Ok(None);
    };
    let length = file
        .metadata()
        .map_err(|_| RebuildFailure::Transient)?
        .len();
    let bytes = checkpoint_buffers::admit_checkpoint_bytes(
        &mut file,
        length,
        MAX_ACTIVATION_CHECKPOINT_BYTES,
        budget,
    )?;
    custody.verify().map_err(|_| RebuildFailure::Transient)?;
    Ok(Some(bytes))
}

fn encode_activation_checkpoint(
    slot_key: &[u8],
    history_incarnation: u64,
    provider: &[u8],
) -> Result<Vec<u8>, RebuildFailure> {
    if slot_key.len() != SLOT_KEY_BYTES || provider.len() > MAX_PROVIDER_CHECKPOINT_BYTES {
        return Err(RebuildFailure::Integrity);
    }
    let provider_length = u32::try_from(provider.len()).map_err(|_| RebuildFailure::Integrity)?;
    let mut bytes =
        Vec::with_capacity(CHECKPOINT_HEADER_BYTES + provider.len() + CHECKPOINT_DIGEST_BYTES);
    bytes.extend_from_slice(CHECKPOINT_MAGIC);
    bytes.extend_from_slice(&CHECKPOINT_FORMAT_V1.to_be_bytes());
    bytes.extend_from_slice(&0_u16.to_be_bytes());
    bytes.extend_from_slice(&history_incarnation.to_be_bytes());
    bytes.extend_from_slice(slot_key);
    bytes.extend_from_slice(&provider_length.to_be_bytes());
    bytes.extend_from_slice(provider);
    let digest = hash(HashDomain::ExactResultCheckpoint, &bytes);
    bytes.extend_from_slice(digest.as_bytes());
    Ok(bytes)
}

fn decode_activation_checkpoint<'a>(
    bytes: &'a [u8],
    expected_slot_key: &[u8],
    expected_history_incarnation: u64,
) -> Result<&'a [u8], RebuildFailure> {
    if expected_slot_key.len() != SLOT_KEY_BYTES
        || bytes.len() < CHECKPOINT_HEADER_BYTES + CHECKPOINT_DIGEST_BYTES
        || bytes.len() > MAX_ACTIVATION_CHECKPOINT_BYTES
        || &bytes[..4] != CHECKPOINT_MAGIC
        || u16::from_be_bytes([bytes[4], bytes[5]]) != CHECKPOINT_FORMAT_V1
        || bytes[6..8] != [0, 0]
        || u64::from_be_bytes(
            bytes[8..16]
                .try_into()
                .map_err(|_| RebuildFailure::Integrity)?,
        ) != expected_history_incarnation
        || &bytes[CHECKPOINT_SLOT_OFFSET..CHECKPOINT_LENGTH_OFFSET] != expected_slot_key
    {
        return Err(RebuildFailure::Integrity);
    }
    let provider_length = usize::try_from(u32::from_be_bytes(
        bytes[CHECKPOINT_LENGTH_OFFSET..CHECKPOINT_HEADER_BYTES]
            .try_into()
            .map_err(|_| RebuildFailure::Integrity)?,
    ))
    .map_err(|_| RebuildFailure::Integrity)?;
    let provider_end = CHECKPOINT_HEADER_BYTES
        .checked_add(provider_length)
        .ok_or(RebuildFailure::Integrity)?;
    let digest_end = provider_end
        .checked_add(CHECKPOINT_DIGEST_BYTES)
        .ok_or(RebuildFailure::Integrity)?;
    if provider_length > MAX_EXACT_PREDICATE_CHECKPOINT_BYTES_V4 || digest_end != bytes.len() {
        return Err(RebuildFailure::Integrity);
    }
    let expected = hash(HashDomain::ExactResultCheckpoint, &bytes[..provider_end]);
    if bytes[provider_end..] != expected.as_bytes()[..] {
        return Err(RebuildFailure::Integrity);
    }
    Ok(&bytes[CHECKPOINT_HEADER_BYTES..provider_end])
}

fn slot_key(
    plan: riffdb_types::QueryPlanHash,
    partition: PartitionKeyHash,
    policy: riffdb_types::ApplicationRoleHash,
    row_policy: Option<(CapabilityId, NonZeroU64)>,
) -> SlotKey {
    SlotKey::new(plan, partition, policy, row_policy)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[usize::from(byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    output
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RebuildFailure {
    Transient,
    Capacity(ProjectionGeneration),
    BoundExceeded(ProjectionGeneration),
    Integrity,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExactTextRuntimeOpenError;

impl fmt::Display for ExactTextRuntimeOpenError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("exact text runtime could not open")
    }
}

impl Error for ExactTextRuntimeOpenError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExactTextWorkerStartError;

impl fmt::Display for ExactTextWorkerStartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("exact text worker could not start")
    }
}

impl Error for ExactTextWorkerStartError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ExactTextWorkerShutdownError;

impl fmt::Display for ExactTextWorkerShutdownError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("exact text worker did not shut down cleanly")
    }
}

impl Error for ExactTextWorkerShutdownError {}

#[cfg(test)]
mod tests {
    use super::provider_policy_binding_is_exact;
    use riffdb_types::ProjectionProviderPolicyModeV1;

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn checkpoint_test_owner(
        path: &std::path::Path,
        budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> (
        crate::exact_provider_owner::ProviderOwner,
        crate::exact_provider_owner::ProviderPin,
    ) {
        use crate::exact_provider_checkpoint_custody::{
            CheckpointManifest, create_private_directory,
        };
        use crate::exact_provider_owner::ProviderOwner;
        let directory = create_private_directory(path.parent().unwrap()).unwrap();
        let owner = ProviderOwner::new(
            budget.clone(),
            budget.reserve(8192).unwrap().commit().unwrap(),
        )
        .unwrap();
        owner
            .bind_artifact(CheckpointManifest::empty(directory, path.file_name().unwrap()).unwrap())
            .unwrap();
        let pin = owner.pin().unwrap();
        (owner, pin)
    }

    // req: OQ-040, PRJ-004
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn checkpoint_publication_rejects_symlink_without_modifying_foreign_file() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let foreign = root.path().join("foreign");
        let path = root.path().join("provider.rxts");
        std::fs::write(&foreign, b"foreign evidence").unwrap();
        symlink(&foreign, path.with_extension("pending")).unwrap();
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let (owner, _pin) = checkpoint_test_owner(&path, &budget);
        assert!(
            super::persist_predicate_checkpoint_bytes(
                &path, &[1; 121], 1, b"derived", &budget, &owner
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&foreign).unwrap(), b"foreign evidence");
        assert!(!path.exists());
    }

    // req: OQ-040, PRJ-004
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn checkpoint_custody_refuses_before_io_when_work_is_not_admitted() {
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = root.path().join("provider.rxts");
        let budget = ProviderBudget::new();
        let (owner, _pin) = checkpoint_test_owner(&path, &budget);
        let observed = budget.observation().unwrap();
        let available =
            EXACT_PROVIDER_BUDGET_BYTES - observed.fixed_owner_bytes - observed.owned_bytes;
        let protected = budget.reserve(available).unwrap();
        assert!(
            super::persist_predicate_checkpoint_bytes(
                &path, &[1; 121], 1, b"derived", &budget, &owner
            )
            .is_err()
        );
        assert!(super::read_checkpoint(&path, &budget, &owner).is_err());
        assert!(!path.exists());
        assert!(!path.with_extension("pending").exists());
        assert_eq!(budget.observation().unwrap().reserved_bytes, available);
        drop(protected);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    #[test]
    fn provider_policy_binding_requires_the_compiled_mode() {
        assert!(provider_policy_binding_is_exact(
            ProjectionProviderPolicyModeV1::PartitionAligned,
            false
        ));
        assert!(!provider_policy_binding_is_exact(
            ProjectionProviderPolicyModeV1::PartitionAligned,
            true
        ));
        assert!(provider_policy_binding_is_exact(
            ProjectionProviderPolicyModeV1::BoundedRowAdmission,
            true
        ));
        assert!(!provider_policy_binding_is_exact(
            ProjectionProviderPolicyModeV1::BoundedRowAdmission,
            false
        ));
        assert!(!provider_policy_binding_is_exact(
            ProjectionProviderPolicyModeV1::PolicySubpartition,
            false
        ));
        assert!(!provider_policy_binding_is_exact(
            ProjectionProviderPolicyModeV1::PolicySubpartition,
            true
        ));
    }

    use super::*;
    use riffdb_types::{ApplicationRoleHash, PartitionKeyBuilder, QueryPlanHash};

    const SOURCE: &str = include_str!("exact_text_adapter.rs");

    fn production_source() -> &'static str {
        SOURCE
            .split_once("#[cfg(test)]\nmod tests")
            .expect("test boundary")
            .0
    }

    #[test]
    fn slot_identity_binds_plan_partition_policy_shape_and_capability_revision() {
        let mut partition = PartitionKeyBuilder::new(riffdb_types::AggregateTypeId::first());
        partition.push_uuid(&[0x22; 16]).expect("partition");
        let partition = partition.finish().expect("partition key");
        let plan = QueryPlanHash::from_bytes([0x11; 32]);
        let policy = ApplicationRoleHash::from_bytes([0x33; 32]);
        let key = slot_key(plan, hash_partition_key(partition.as_bytes()), policy, None);

        assert_eq!(key.len(), SLOT_KEY_BYTES);
        assert_eq!(&key[..32], plan.as_bytes());
        assert_eq!(
            &key[32..64],
            hash_partition_key(partition.as_bytes()).as_bytes()
        );
        assert_eq!(&key[64..96], policy.as_bytes());
        assert_eq!(key[96], 0);

        let capability =
            CapabilityId::from_unix_milliseconds_and_random(7, [0x44; 10]).expect("capability");
        let protected = slot_key(
            plan,
            hash_partition_key(partition.as_bytes()),
            policy,
            Some((capability, NonZeroU64::new(3).expect("revision"))),
        );
        let revised = slot_key(
            plan,
            hash_partition_key(partition.as_bytes()),
            policy,
            Some((capability, NonZeroU64::new(4).expect("revision"))),
        );
        assert_ne!(key, protected);
        assert_ne!(protected, revised);
        assert_eq!(protected[96], 1);
        assert_eq!(&protected[97..113], capability.as_bytes());
    }

    #[test]
    fn public_execute_path_has_no_authoritative_scan_or_point_hydration() {
        let execute = production_source()
            .split_once("impl ExactTextProjectionPort for ExactTextRuntime")
            .expect("port implementation")
            .1
            .split_once("impl fmt::Debug for ExactTextRuntime")
            .expect("execute boundary")
            .0;
        for forbidden in [
            "scan_index",
            "read_entity",
            "read_complete_partition",
            "read_provider_index_page_v1",
            "read_provider_entity_v1",
            "read_provider_entity_partition_records_v1",
        ] {
            assert!(
                !execute.contains(forbidden),
                "query execution must not contain {forbidden}"
            );
        }
        assert!(execute.contains("execute_exact_text_result_set_v1"));
        assert!(execute.contains("execute_exact_predicate_result_set_v1"));
        assert!(execute.contains("execute_nullable_exact_predicate_result_set_v1"));
        assert!(execute.contains("policy_binding_is_exact"));
        assert!(execute.contains("request.row_policy().has_row_policy_grant()"));
    }

    // req: OQ-040
    #[test]
    fn tokenized_native_lease_binds_owner_request_epoch_and_accounting() {
        use riffdb_query_module::{NamedQuerySource, QueryModule, QueryModuleCandidate};
        use riffdb_types::{QueryModuleName, QueryModuleVersion};
        let bundle = riffdb_contract_compiler::compile_contract_source(include_str!(
            "../../../fixtures/compiler/text-index/contract.riff"
        ))
        .unwrap();
        let module = QueryModule::compile(
            QueryModuleCandidate::new(
                QueryModuleName::new("retained_epoch").unwrap(),
                QueryModuleVersion::new(1).unwrap(),
                vec![
                    NamedQuerySource::new(
                        "SearchDocuments",
                        r#"
query SearchDocuments($org_id: Document.org_id, $query: Document.title,
  $limit: Limit<499> = 50, $offset: u64 = 0) {
  many documents from Document where org_id == $org_id
    matching(search, conjunction, $query) order by doc_id asc take $limit offset $offset
  return Found { documents: documents { doc_id title } } outcomes Found
}"#,
                    )
                    .unwrap(),
                ],
            )
            .unwrap(),
            &bundle,
        )
        .unwrap();
        let query = module.queries()[0].shared_tokenized_text_result().unwrap();
        let mut partition = PartitionKeyBuilder::new(riffdb_types::AggregateTypeId::first());
        partition.push_uuid(&[0x11; 16]).unwrap();
        let partition = partition.finish().unwrap();
        let request = |policy, epoch| {
            TokenizedTextProjectionRequest::new(
                query.clone(),
                partition.clone(),
                CanonicalValue::Uuid([0x11; 16]),
                policy,
                riffdb_types::OwnedCapacitySharedV1::new(
                    PolicyScopedView::test_unprotected_fixture(
                        query
                            .representative_program()
                            .steps()
                            .iter()
                            .map(|step| step.internal_entity_id()),
                    ),
                ),
                "immutable".to_owned(),
                0,
                std::num::NonZeroU16::MIN,
                None,
                Some((
                    CommitSequence::new(epoch).unwrap(),
                    ProjectionGeneration::first(),
                )),
            )
        };
        let policy = ApplicationRoleHash::from_bytes([0x33; 32]);
        let exact = request(policy, 1);
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let owner = ProviderOwner::new(
            budget.clone(),
            budget.reserve(65536).unwrap().commit().unwrap(),
        )
        .unwrap();
        let slot = riffdb_types::OwnedCapacitySharedV1::new(TokenizedTextSlot {
            registration: TokenizedTextRegistration::from_request(&exact),
            checkpoint: PathBuf::new(),
            state: Mutex::new(TokenizedTextSlotState::Building),
            transient_backoff: Mutex::new(None),
            owner: owner.clone(),
            demanded: AtomicBool::new(false),
        });
        let config = TokenizedTextConfigV1::new(
            [1; 32],
            riffdb_types::TextAnalyzerV1::StandardV1,
            vec![TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 1).unwrap()],
        )
        .unwrap();
        let provider = TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
            &config,
            hash_partition_key(partition.as_bytes()),
            ProjectionGeneration::first(),
            CommitSequence::new(1).unwrap(),
            &[],
            &budget,
        )
        .unwrap();
        let retained = RetainedTokenizedEpoch {
            observed_epoch: provider.frontier().unwrap(),
            provider,
            slot: CapturedProviderSlot::capture(&slot).unwrap(),
            _charge: budget
                .reserve(retained_tokenized_metadata_bytes())
                .unwrap()
                .commit()
                .unwrap(),
        };
        assert!(retained.matches(&slot, &exact));
        assert!(!retained.matches(&slot, &request(policy, 2)));
        assert!(!retained.matches(
            &slot,
            &request(ApplicationRoleHash::from_bytes([0x44; 32]), 1)
        ));
        let other_owner = ProviderOwner::new(
            budget.clone(),
            budget.reserve(65536).unwrap().commit().unwrap(),
        )
        .unwrap();
        let other_slot = TokenizedTextSlot {
            registration: TokenizedTextRegistration::from_request(&exact),
            checkpoint: PathBuf::new(),
            state: Mutex::new(TokenizedTextSlotState::Building),
            transient_backoff: Mutex::new(None),
            owner: other_owner,
            demanded: AtomicBool::new(false),
        };
        assert!(
            !retained.matches(&other_slot, &exact),
            "same scalar identity cannot substitute another owner"
        );
        drop(other_slot);
        let lease = riffdb_service::ProviderEpochLeaseV1::from_shared(
            riffdb_types::OwnedCapacitySharedV1::new(retained),
        );
        assert!(lease.downcast_ref::<String>().is_none());
        assert!(
            !owner.retire_if_unpinned().unwrap(),
            "cursor capture prevents pressure retirement"
        );
        let captured = lease.clone();
        drop(lease);
        assert!(!owner.retire_if_unpinned().unwrap());
        drop(captured);
        assert!(owner.retire_if_unpinned().unwrap());
        drop(slot);
        drop(owner);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040
    #[test]
    fn tokenized_cursor_lease_retains_charged_epoch_after_discovery_ring_advances() {
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let config = TokenizedTextConfigV1::new(
            [1; 32],
            riffdb_types::TextAnalyzerV1::StandardV1,
            vec![TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 1).unwrap()],
        )
        .unwrap();
        let build = |sequence| {
            TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
                &config,
                PartitionKeyHash::from_bytes([2; 32]),
                ProjectionGeneration::new(sequence).unwrap(),
                CommitSequence::new(sequence).unwrap(),
                &[],
                &budget,
            )
            .unwrap()
        };
        let original = build(1);
        let original_bytes = original.owned_bytes();
        let mut epochs = TokenizedTextEpochs::one(original.clone());
        let lease = riffdb_service::ProviderEpochLeaseV1::from_shared(original);
        for sequence in 2..=10 {
            epochs.push(build(sequence), 8);
        }
        assert_eq!(epochs.providers.len(), 8);
        assert!(
            epochs
                .select_shared(Some((
                    CommitSequence::new(1).unwrap(),
                    ProjectionGeneration::first()
                )))
                .is_none()
        );
        let retained = lease
            .downcast_ref::<TokenizedTextPartitionIndexV1>()
            .unwrap();
        assert_eq!(retained.frontier(), CommitSequence::new(1));
        assert!(budget.observation().unwrap().owned_bytes >= original_bytes);
        drop(epochs);
        assert_eq!(budget.observation().unwrap().owned_bytes, original_bytes);
        assert_eq!(
            lease
                .downcast_ref::<TokenizedTextPartitionIndexV1>()
                .unwrap()
                .frontier(),
            CommitSequence::new(1)
        );
        let captured = lease.clone();
        drop(lease);
        assert_eq!(
            captured
                .downcast_ref::<TokenizedTextPartitionIndexV1>()
                .unwrap()
                .frontier(),
            CommitSequence::new(1)
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, original_bytes);
        drop(captured);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    #[test]
    fn tokenized_execute_path_uses_only_retained_posting_epochs() {
        let execute = production_source()
            .split_once("impl TokenizedTextProjectionPort for ExactTextRuntime")
            .expect("tokenized port implementation")
            .1
            .split_once("impl ExactPredicateProjectionPort for ExactTextRuntime")
            .expect("tokenized execute boundary")
            .0;
        for forbidden in [
            "capture_application_export_snapshot",
            "read_application_export_entity_page",
            "scan_index",
            "read_entity",
            "read_complete_tokenized_partition",
            "read_provider_entity_partition_records_v1",
        ] {
            assert!(
                !execute.contains(forbidden),
                "tokenized request execution must not contain {forbidden}"
            );
        }
        assert!(execute.contains("execute_tokenized_text_v1"));
        assert!(execute.contains("request.pinned_snapshot()"));
        assert!(execute.contains("SnapshotRetired"));
        assert!(execute.contains("policy_binding_is_exact"));
    }

    // req: OQ-040
    #[test]
    fn long_pattern_native_lease_binds_owner_request_frontier_and_pin() {
        let bundle = riffdb_contract_compiler::compile_contract_source(include_str!(
            "../../../fixtures/riffql/bounded-filtered-result-v1/contract.riff"
        ))
        .unwrap();
        let module = riffdb_query_module::QueryModule::compile(
            riffdb_query_module::QueryModuleCandidate::new(
                riffdb_types::QueryModuleName::new("retained_long_epoch").unwrap(),
                riffdb_types::QueryModuleVersion::new(1).unwrap(),
                vec![riffdb_query_module::NamedQuerySource::new("ExperimentsWithTagAndName", include_str!(
                    "../../../fixtures/riffql/bounded-filtered-result-v1/queries/combined_tag_pattern.riffq"
                ).replace("Limit<50000>", "Limit<10>").replace("= 1000", "= 10")).unwrap()],
            ).unwrap(), &bundle,
        ).unwrap();
        let program = module.queries()[0].shared_ordinary_program().unwrap();
        let step = program
            .steps()
            .iter()
            .find(|step| matches!(step.access(), QueryAccessKind::LongPatternCandidate { .. }))
            .unwrap()
            .clone();
        let QueryAccessKind::LongPatternCandidate { pattern, .. } = step.access() else {
            panic!("pattern");
        };
        let compiled_pattern = riffdb_types::CompiledLongPatternV1::compile_bounded(
            pattern.operator(),
            pattern.profile(),
            "%immutable%",
            pattern.bounds(),
        )
        .unwrap();
        let mut partition = PartitionKeyBuilder::new(riffdb_types::AggregateTypeId::first());
        partition.push_str("scope-a").unwrap();
        let partition = partition.finish().unwrap();
        let request = |policy, epoch| {
            LongPatternProjectionRequest::new(
                program.clone(),
                step.clone(),
                partition.clone(),
                CanonicalValue::string("scope-a").unwrap(),
                policy,
                riffdb_types::OwnedCapacitySharedV1::new(
                    PolicyScopedView::test_unprotected_fixture([step.internal_entity_id()]),
                ),
                compiled_pattern.clone(),
                None,
                CommitSequence::new(epoch),
            )
        };
        let policy = ApplicationRoleHash::from_bytes([3; 32]);
        let exact = request(policy, 1);
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let owner = ProviderOwner::new(
            budget.clone(),
            budget.reserve(65536).unwrap().commit().unwrap(),
        )
        .unwrap();
        let slot = riffdb_types::OwnedCapacitySharedV1::new(LongPatternSlot {
            registration: LongPatternRegistration::from_request(&exact).unwrap(),
            checkpoint: PathBuf::new(),
            state: Mutex::new(LongPatternSlotState::Building),
            owner: owner.clone(),
            demanded: AtomicBool::new(false),
        });
        let provider =
            AdmittedLongPatternBuilderV1::new(pattern.profile(), pattern.bounds(), &budget)
                .unwrap()
                .finish()
                .unwrap();
        let retained = RetainedLongPatternEpoch {
            state: LongPatternProviderState {
                provider,
                generation: ProjectionGeneration::first(),
                frontier: CommitSequence::new(1).unwrap(),
            },
            slot: CapturedProviderSlot::capture(&slot).unwrap(),
            _charge: budget
                .reserve(retained_long_pattern_metadata_bytes())
                .unwrap()
                .commit()
                .unwrap(),
        };
        assert!(retained.matches(&slot, &exact));
        assert!(!retained.matches(&slot, &request(policy, 2)));
        assert!(!retained.matches(&slot, &request(ApplicationRoleHash::from_bytes([4; 32]), 1)));
        let foreign_owner = ProviderOwner::new(
            budget.clone(),
            budget.reserve(65536).unwrap().commit().unwrap(),
        )
        .unwrap();
        let foreign_slot = LongPatternSlot {
            registration: LongPatternRegistration::from_request(&exact).unwrap(),
            checkpoint: PathBuf::new(),
            state: Mutex::new(LongPatternSlotState::Building),
            owner: foreign_owner,
            demanded: AtomicBool::new(false),
        };
        assert!(!retained.matches(&foreign_slot, &exact));
        drop(foreign_slot);
        let lease = riffdb_service::ProviderEpochLeaseV1::from_shared(
            riffdb_types::OwnedCapacitySharedV1::new(retained),
        );
        assert!(!owner.retire_if_unpinned().unwrap());
        let captured = lease.clone();
        drop(lease);
        assert!(!owner.retire_if_unpinned().unwrap());
        drop(captured);
        assert!(owner.retire_if_unpinned().unwrap());
        drop(slot);
        drop(owner);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040
    #[test]
    fn long_pattern_cursor_capture_retains_charged_epoch_beyond_discovery() {
        let budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let bounds = riffdb_types::LongPatternBoundsV1::new(
            8000, 144000, 8, 1000000, 10000, 50000, 2000000, 10000, 8000, 144000, 8000, 8, 1000000,
            8,
        )
        .unwrap();
        let build = |sequence| LongPatternProviderState {
            provider: AdmittedLongPatternBuilderV1::new(
                riffdb_types::LongPatternProfileV1::UnicodeFoldV1,
                bounds,
                &budget,
            )
            .unwrap()
            .finish()
            .unwrap(),
            generation: ProjectionGeneration::new(sequence).unwrap(),
            frontier: CommitSequence::new(sequence).unwrap(),
        };
        let first = build(1);
        let first_bytes = first.provider.owned_bytes();
        let mut epochs = LongPatternEpochs::one(first);
        let captured = epochs.select_shared(CommitSequence::new(1)).unwrap();
        for sequence in 2..=10 {
            epochs.push(build(sequence), 8);
        }
        assert_eq!(epochs.providers.len(), 8);
        assert!(epochs.select_shared(CommitSequence::new(1)).is_none());
        assert_eq!(captured.generation, ProjectionGeneration::first());
        assert_eq!(captured.frontier, CommitSequence::new(1).unwrap());
        drop(epochs);
        assert_eq!(budget.observation().unwrap().owned_bytes, first_bytes);
        assert_eq!(captured.provider.owned_bytes(), first_bytes);
        assert_eq!(captured.frontier, CommitSequence::new(1).unwrap());
        drop(captured);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    #[test]
    fn long_pattern_execute_path_uses_only_retained_provider_epochs() {
        let execute = production_source()
            .split_once("impl LongPatternProjectionPort for ExactTextRuntime")
            .expect("long-pattern port implementation")
            .1
            .split_once("const fn map_long_pattern_error")
            .expect("long-pattern execute boundary")
            .0;
        for forbidden in [
            "scan_entity_partition",
            "scan_index",
            "read_entity",
            "read_complete_partition",
        ] {
            assert!(
                !execute.contains(forbidden),
                "long-pattern request execution must not contain {forbidden}"
            );
        }
        assert!(execute.contains("query_observed"));
        assert!(execute.contains("request.pinned_epoch()"));
        assert!(execute.contains("SnapshotRetired"));
        assert!(execute.contains("provider_policy_binding_is_exact"));
    }

    #[test]
    // req: REP-002, REP-003
    fn exact_provider_runtime_requires_only_snapshot_authority() {
        let source = production_source();
        assert!(source.contains("storage: ProjectionReadSource"));
        for forbidden in [
            "SharedRedbOperationalPorts",
            "ApplicationExportSnapshotPort",
            "read_application_export_entity_page",
        ] {
            assert!(!source.contains(forbidden), "provider holds {forbidden}");
        }
        let rebuild = source
            .split_once("fn read_complete_tokenized_partition")
            .expect("tokenized rebuild")
            .1
            .split_once("fn rebuild_nullable_predicate_slot")
            .expect("next rebuild")
            .0;
        let compact = rebuild.split_whitespace().collect::<String>();
        assert!(
            compact.contains(
                "runtime.storage.pin_admitted_v1(&runtime.ownership_graph.snapshot_budget)"
            )
        );
        assert!(rebuild.contains("read_provider_entity_partition_records_v1(&request"));
    }

    #[test]
    fn worker_is_the_only_owner_of_rebuild_scans() {
        let worker = production_source()
            .split_once("fn refresh_registered_slots")
            .expect("worker")
            .1;
        assert_eq!(
            worker
                .matches("AuthoritativeScanReader::scan_index")
                .count(),
            0
        );
        assert_eq!(
            production_source()
                .matches("AuthoritativeScanReader::scan_index")
                .count(),
            0
        );
        assert_eq!(
            production_source()
                .matches("AuthoritativeScanReader::scan_entity_partition")
                .count(),
            0
        );
        assert_eq!(worker.matches("read_provider_index_page_v1").count(), 2);
        assert_eq!(
            worker
                .matches("read_provider_entity_partition_records_v1")
                .count(),
            2
        );
    }

    #[test]
    fn bounded_policy_admission_precedes_exact_measure_and_ordinal_state() {
        let read_partition = production_source()
            .split_once("fn read_complete_partition")
            .expect("partition reader")
            .1
            .split_once("fn push_index_component")
            .expect("partition reader boundary")
            .0;
        let admission = read_partition
            .find("authorize_projected_candidates")
            .expect("opaque policy admission");
        let retain = read_partition
            .find("rows.retain")
            .expect("deny rows before provider state");
        assert!(admission < retain);
        assert!(read_partition.contains("observed_entries > maximum_candidates"));

        let rebuild = production_source()
            .split_once("fn rebuild_slot")
            .expect("rebuild")
            .1
            .split_once("fn read_complete_partition")
            .expect("rebuild boundary")
            .0;
        assert!(
            rebuild.find("read_complete_partition").expect("admission")
                < rebuild
                    .find("ExactTextPartitionIndexV2::rebuild")
                    .expect("provider build")
        );

        let predicate_reader = production_source()
            .split_once("fn read_complete_predicate_partition")
            .expect("predicate partition reader")
            .1
            .split_once("fn recover_provider")
            .expect("predicate reader boundary")
            .0;
        let admission = predicate_reader
            .find("authorize_projected_candidates")
            .expect("predicate policy admission");
        let retain = predicate_reader
            .find("rows.retain")
            .expect("predicate deny before provider build");
        assert!(admission < retain);
        assert!(predicate_reader.contains("observed_entries > maximum_candidates"));

        let predicate_rebuild = production_source()
            .split_once("fn rebuild_predicate_slot")
            .expect("predicate rebuild")
            .1
            .split_once("fn read_complete_predicate_partition")
            .expect("predicate rebuild boundary")
            .0;
        assert!(
            predicate_rebuild
                .find("read_complete_predicate_partition")
                .expect("predicate admission")
                < predicate_rebuild
                    .find("ExactPredicatePartitionIndexV4::rebuild")
                    .expect("predicate provider build")
        );
        assert!(
            predicate_rebuild
                .find("read_complete_predicate_partition")
                .expect("nullable predicate admission")
                < predicate_rebuild
                    .find("ExactPredicatePartitionIndexV5::rebuild")
                    .expect("nullable predicate provider build")
        );
    }

    #[test]
    fn activation_checkpoint_binds_slot_history_and_every_provider_byte() {
        let slot = vec![0x41; SLOT_KEY_BYTES];
        let provider = b"canonical provider state";
        let bytes = encode_activation_checkpoint(&slot, 7, provider).expect("checkpoint");
        assert_eq!(
            decode_activation_checkpoint(&bytes, &slot, 7).expect("decode"),
            provider
        );

        let mut wrong_slot = slot.clone();
        wrong_slot[0] ^= 1;
        assert_eq!(
            decode_activation_checkpoint(&bytes, &wrong_slot, 7),
            Err(RebuildFailure::Integrity)
        );
        assert_eq!(
            decode_activation_checkpoint(&bytes, &slot, 8),
            Err(RebuildFailure::Integrity)
        );

        let mut corrupt = bytes;
        corrupt[CHECKPOINT_HEADER_BYTES] ^= 1;
        assert_eq!(
            decode_activation_checkpoint(&corrupt, &slot, 7),
            Err(RebuildFailure::Integrity)
        );
    }

    #[test]
    fn activation_checkpoint_rejects_truncation_trailing_bytes_and_wrong_format() {
        let slot = vec![0x52; SLOT_KEY_BYTES];
        let bytes = encode_activation_checkpoint(&slot, 11, b"state").expect("checkpoint");
        assert_eq!(
            decode_activation_checkpoint(&bytes[..bytes.len() - 1], &slot, 11),
            Err(RebuildFailure::Integrity)
        );
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert_eq!(
            decode_activation_checkpoint(&trailing, &slot, 11),
            Err(RebuildFailure::Integrity)
        );
        let mut unknown = bytes;
        unknown[5] = 2;
        assert_eq!(
            decode_activation_checkpoint(&unknown, &slot, 11),
            Err(RebuildFailure::Integrity)
        );
    }

    // req: FTS-007
    #[test]
    fn tokenized_transient_backoff_doubles_to_cap_and_resets_on_head_advance() {
        let head1 = CommitSequence::new(10).unwrap();
        let head2 = CommitSequence::new(11).unwrap();
        let base = Instant::now();
        let expected_ms = [25_u64, 50, 100, 200, 400, 800, 1_000, 1_000];
        let mut state: Option<TokenizedTransientBackoff> = None;
        for (idx, ms) in expected_ms.iter().enumerate() {
            let next = TokenizedTransientBackoff::next(state, head1, base);
            assert_eq!(next.attempts, u32::try_from(idx + 1).unwrap());
            assert_eq!(
                next.retry_after.duration_since(base),
                Duration::from_millis(*ms)
            );
            assert!(next.is_cooling_down(head1, base + Duration::from_millis(*ms - 1)));
            assert!(!next.is_cooling_down(head1, base + Duration::from_millis(*ms)));
            // Advancing to a new commit head clears cooldown immediately.
            assert!(!next.is_cooling_down(head2, base));
            state = Some(next);
        }
        // Advancing head resets attempt count back to 1 (25 ms).
        let reset = TokenizedTransientBackoff::next(state, head2, base);
        assert_eq!(reset.attempts, 1);
        assert_eq!(
            reset.retry_after.duration_since(base),
            Duration::from_millis(25)
        );
        // Saturated attempt counter stays capped cleanly without overflow.
        let saturated = TokenizedTransientBackoff::next(
            Some(TokenizedTransientBackoff {
                head: head1,
                attempts: u32::MAX,
                retry_after: base,
            }),
            head1,
            base,
        );
        assert_eq!(saturated.attempts, u32::MAX);
        assert_eq!(
            saturated.retry_after.duration_since(base),
            TOKENIZED_TRANSIENT_BACKOFF_MAX
        );
    }

    #[test]
    // req: FTS-002, FTS-007
    fn both_english_analyzers_charge_folded_bytes_and_refuse_overflow() {
        use riffdb_types::TextAnalyzerV1::{EnglishStemV1, EnglishStemV2};
        for analyzer in [EnglishStemV1, EnglishStemV2] {
            let cost = |max_field_term_bytes, total_terms, total_term_bytes| {
                tokenized_rebuild_lower_bound(
                    analyzer,
                    TokenizedRebuildWeight {
                        total_terms,
                        total_term_bytes,
                        max_field_term_bytes,
                        total_output_bytes: 7,
                    },
                )
            };
            assert_eq!(cost(54, 3, 54), Some(54 * 512 + 54 * 8 + 3 * 264 + 14));
            assert!(
                cost(1024, 4_200_000, 10 * 1024 * 1024).unwrap()
                    > riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES
            );
            assert_eq!(cost(u64::MAX, 0, 0), None);
        }
    }

    // req: FTS-007
    #[test]
    fn tokenized_rebuild_lower_bound_detects_over_budget_analyzer_work() {
        // 4,200,000 indexed terms across a partition expands past 1 GiB
        // inside `rebuild_admitted_v1` even though `SourceRowsWork` fits easily.
        let over = tokenized_rebuild_lower_bound(
            riffdb_types::TextAnalyzerV1::StandardV1,
            TokenizedRebuildWeight {
                total_terms: 4_200_000,
                total_term_bytes: 10 * 1024 * 1024,
                max_field_term_bytes: 10 * 1024,
                total_output_bytes: 1_000 * 64,
            },
        )
        .unwrap();
        assert!(over > riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES);

        // Realistic 2,000-doc multi-sentence English partition stays below 1 GiB.
        let realistic = tokenized_rebuild_lower_bound(
            riffdb_types::TextAnalyzerV1::StandardV1,
            TokenizedRebuildWeight {
                total_terms: 2_000 * 45,
                total_term_bytes: 2_000 * 280,
                max_field_term_bytes: 300,
                total_output_bytes: 2_000 * 320,
            },
        )
        .unwrap();
        assert!(
            realistic < riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES / 5
        );
    }
}

#[cfg(test)]
#[path = "exact_provider_clock_tests.rs"]
mod provider_clock_tests;

#[cfg(test)]
#[path = "exact_provider_retirement_tests.rs"]
mod retirement_tests;
