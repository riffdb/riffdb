//! Pure grammar/IR-v1 secondary-index derivation.
//!
//! This module is deliberately sealed until the coordinator carries the exact
//! validated command attempt into derivation by construction.

use std::collections::{BTreeMap, BTreeSet};

use riffdb_catalog::ResolvedExecutablePlan;
use riffdb_contract_ir::{
    AggregateSchema, BindingMode, DeleteCheckModeV1, EXECUTABLE_IR_VERSION_V1,
    EXECUTABLE_IR_VERSION_V2, EXECUTABLE_IR_VERSION_V3, EXECUTABLE_IR_VERSION_V4,
    EXECUTABLE_IR_VERSION_V5, EXECUTABLE_IR_VERSION_V6, EXECUTABLE_IR_VERSION_V7,
    EXECUTABLE_IR_VERSION_V8, EXECUTABLE_IR_VERSION_V9, EXECUTABLE_IR_VERSION_V10,
    EXECUTABLE_IR_VERSION_V11, EXECUTABLE_IR_VERSION_V12, EXECUTABLE_IR_VERSION_V13,
    EXECUTABLE_IR_VERSION_V14, EXECUTABLE_IR_VERSION_V15, EXECUTABLE_IR_VERSION_V16,
    EXECUTABLE_IR_VERSION_V17, EXECUTABLE_IR_VERSION_V18, EXECUTABLE_IR_VERSION_V19,
    EXECUTABLE_IR_VERSION_V20, EXECUTABLE_IR_VERSION_V21, EXECUTABLE_IR_VERSION_V22,
    EXECUTABLE_IR_VERSION_V23, EXECUTABLE_IR_VERSION_V24, EXECUTABLE_IR_VERSION_V25,
    EXECUTABLE_IR_VERSION_V26, EXECUTABLE_IR_VERSION_V27, EXECUTABLE_IR_VERSION_V28,
    ExecutionClass, GRAMMAR_VERSION_V1, GRAMMAR_VERSION_V2, GRAMMAR_VERSION_V3, GRAMMAR_VERSION_V4,
    GRAMMAR_VERSION_V5, GRAMMAR_VERSION_V6, GRAMMAR_VERSION_V7, GRAMMAR_VERSION_V8,
    GRAMMAR_VERSION_V9, GRAMMAR_VERSION_V10, GRAMMAR_VERSION_V11, GRAMMAR_VERSION_V12,
    GRAMMAR_VERSION_V13, GRAMMAR_VERSION_V14, GRAMMAR_VERSION_V15, GRAMMAR_VERSION_V16,
    GRAMMAR_VERSION_V17, GRAMMAR_VERSION_V18, GRAMMAR_VERSION_V19, GRAMMAR_VERSION_V20,
    GRAMMAR_VERSION_V21, GRAMMAR_VERSION_V22, GRAMMAR_VERSION_V23, GRAMMAR_VERSION_V24,
    GRAMMAR_VERSION_V25, GRAMMAR_VERSION_V26, GRAMMAR_VERSION_V27, GRAMMAR_VERSION_V28,
    IndexSchema, SchemaIr,
};

#[cfg(test)]
use riffdb_storage_api::command_write_set_upper_bound_v1;
use riffdb_storage_api::{
    AffectedEpochCurrentState, AffectedIndexEpochTargets, CascadeDeleteReserveV1,
    CascadeWithholdingV1, CommandCandidateAffectedEpochRead, CommandCandidateAwaitingCapacity,
    CommandCandidateAwaitingValidation, CommandCandidateCapacityReserved,
    CommandCandidateSequenceAssigned, CommandWriteSetPlanV1, CommandWriteShapeErrorV1,
    CommitIntent, DurableCodecError, EncodedWriteSetUpperBound, EncodedWriteSetUpperBoundResultV1,
    EntityMutation, EntityObservation, EntityTarget, EvaluatedCommand,
    IdempotencyLookupCandidatesV1, IndexEntryMutationV1, IndexEpochAdvanceError,
    IndexEpochAdvanceV1, IndexRangePrefixBuilder, IndexRangeTarget,
    MAX_AFFECTED_INDEX_EPOCH_TARGETS, MAX_COMMAND_READ_TARGETS, MAX_INDEX_DELTAS,
    MAX_INDEX_VALIDATION_POSITIONS, MAX_INDEX_WORK_UNITS, MAX_READ_SNAPSHOT_BYTES,
    PartitionIndexTarget, ReadSnapshot, SnapshotRequest, StorageError, StoredEntityRecordV1,
    StoredIndexEntryV2, TransactionCurrentState, UniqueIndexTarget, UniqueOccupancyKind,
    ValidatedCommandWriteSetShapeV1, VectorEvidenceReadRequestV1, VectorEvidenceReadTargetV1,
    VectorEvidenceTransitionPlanV1,
};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, EntityVersion, FieldId, IndexEntryKey, PartitionKey,
};

use crate::command_attempt::{
    PendingCommandAttempts, PostApplyCommandEvidence, RolledBackCandidateDisposition,
};
use crate::command_observation_policy::CascadeGroup;
#[cfg(test)]
use crate::command_validation::CheckedCandidateSeal;
use crate::command_validation::{
    CheckedAffectedEpochRead, CheckedCapacityReservation, CheckedDetachedStage,
    CheckedSequenceAssignment, CheckedStorageStage, CheckedValidatedCommand,
    StagedValidatedCommand,
};

const AFFECTED_CURRENT_STATE_FIXED_BYTES_V1: usize = 4;
const INDEX_RANGE_TARGET_FIXED_BYTES_V1: usize = 8;
const MAX_INDEX_EPOCH_POSITION_BYTES_V1: usize = 9;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct CommandIndexError {
    storage: Option<StorageError>,
    /// A visible count plus a cascade's reserve passed an index bound
    /// (ADR-0424 Amendment 6): the command fails at the resource limit.
    resource_limit: bool,
}

/// Coordinator-owned outcome of the bounded reverse-index discovery read.
pub(super) enum CascadeDiscoveryDecision {
    /// The discovery snapshot is already complete (no children or a declared
    /// restrict/cascade-limit failure).
    Complete,
    /// Exact child predecessors must be reread with the same range evidence in
    /// one consistent storage view, grouped by the delete binding that
    /// cascades to them.
    ReadPredecessors(Box<SnapshotRequest>, Vec<CascadeGroup>),
}

pub(super) fn lower_cascade_discovery(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
    discovery: &ReadSnapshot,
) -> Result<CascadeDiscoveryDecision, CommandIndexError> {
    let bounded_ranges = derive_delete_ranges(resolved, facts)?;
    if !discovery.cascade_predecessors().is_empty()
        || discovery.ranges().len() != bounded_ranges.len()
        || discovery
            .ranges()
            .iter()
            .zip(&bounded_ranges)
            .any(|(observation, (target, limit))| {
                observation.target() != target || observation.entries().len() > usize::from(*limit)
            })
    {
        return Err(CommandIndexError::internal_defect());
    }

    let plan = resolved.plan();
    let schema = resolved.bundle().bundle().schema();
    let mut child_targets = Vec::new();
    let mut groups = Vec::new();
    let mut has_cascade = false;
    for (slot, (plan_index, key)) in facts
        .binding_plan_indices()
        .iter()
        .zip(facts.binding_entity_keys())
        .enumerate()
    {
        let binding = plan
            .bindings()
            .get(*plan_index as usize)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if binding.mode() != BindingMode::Delete {
            continue;
        }
        let check = plan
            .delete_checks()
            .iter()
            .find(|check| check.binding() == binding.id())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let values = binding
            .key_schema()
            .decode_entity(key)
            .map_err(|_| CommandIndexError::internal_defect())?;
        let specifications = match check.mode() {
            DeleteCheckModeV1::NoInbound => Vec::new(),
            DeleteCheckModeV1::Restrict {
                source_entity,
                index_id,
            } => vec![(source_entity, index_id, 0, false)],
            DeleteCheckModeV1::Cascade { relationships } => {
                has_cascade = true;
                relationships
                    .into_iter()
                    .map(|relationship| {
                        (
                            relationship.source_entity(),
                            relationship.index_id(),
                            relationship.maximum(),
                            true,
                        )
                    })
                    .collect()
            }
        };
        let first_child = child_targets.len();
        for (source_entity, index_id, _maximum, cascade) in specifications {
            let expected = derive_delete_range_target(
                schema,
                facts.partition_key(),
                source_entity,
                index_id,
                &values,
            )?;
            let position = bounded_ranges
                .binary_search_by(|(target, _)| target.cmp(&expected))
                .map_err(|_| CommandIndexError::internal_defect())?;
            let range = discovery
                .ranges()
                .get(position)
                .ok_or_else(CommandIndexError::internal_defect)?;
            if !cascade {
                continue;
            }
            let source = schema
                .entity(source_entity)
                .ok_or_else(CommandIndexError::internal_defect)?;
            let index = source
                .indexes()
                .iter()
                .find(|index| index.id() == index_id)
                .ok_or_else(CommandIndexError::internal_defect)?;
            for entry in range.entries() {
                let decoded = index
                    .key_schema()
                    .decode_index(entry.key())
                    .map_err(|_| CommandIndexError::internal_defect())?;
                child_targets.push(
                    EntityTarget::new(source_entity, decoded.entity_key().clone())
                        .map_err(|_| CommandIndexError::internal_defect())?,
                );
            }
        }
        if child_targets.len() > first_child {
            groups.push(CascadeGroup {
                slot,
                positions: first_child..child_targets.len(),
            });
        }
    }
    if !has_cascade || child_targets.is_empty() {
        return Ok(CascadeDiscoveryDecision::Complete);
    }
    let discovery_ranges = derive_cascade_discovery_ranges(resolved, facts)?;
    let request = SnapshotRequest::new_with_cascade(
        discovery.plan().clone(),
        discovery
            .bindings()
            .iter()
            .map(|observation| observation.target().clone())
            .collect(),
        discovery
            .root_validations()
            .iter()
            .map(|observation| observation.target().clone())
            .collect(),
        child_targets,
        bounded_ranges,
    )
    .and_then(|request| request.with_cascade_discovery_ranges(&discovery_ranges))
    .map_err(|_| CommandIndexError::internal_defect())?;
    Ok(CascadeDiscoveryDecision::ReadPredecessors(
        Box::new(request),
        groups,
    ))
}

pub(super) fn derive_delete_range_target(
    schema: &riffdb_contract_ir::SchemaIr,
    partition_key: &PartitionKey,
    source_entity: riffdb_types::EntityTypeId,
    index_id: riffdb_types::IndexId,
    values: &[CanonicalValue],
) -> Result<IndexRangeTarget, CommandIndexError> {
    let source = schema
        .entity(source_entity)
        .ok_or_else(CommandIndexError::internal_defect)?;
    let index = source
        .indexes()
        .iter()
        .find(|index| index.id() == index_id)
        .ok_or_else(CommandIndexError::internal_defect)?;
    if values.is_empty() || values.len() > index.key_schema().components().len() {
        return Err(CommandIndexError::internal_defect());
    }
    let mut prefix = IndexRangePrefixBuilder::new(index_id);
    for (component, value) in index.key_schema().components().iter().zip(values) {
        push_storage_prefix_component(&mut prefix, component.codec(), value)?;
    }
    let prefix = prefix.finish();
    let ir_prefix = index
        .key_schema()
        .encode_index_prefix(values)
        .map_err(|_| CommandIndexError::internal_defect())?;
    if prefix.as_bytes() != ir_prefix.as_bytes() {
        return Err(CommandIndexError::internal_defect());
    }
    let owner = schema
        .aggregate_for_entity(source_entity)
        .ok_or_else(CommandIndexError::internal_defect)?;
    let source_partition = owning_partition_key(schema, partition_key, owner)?;
    Ok(IndexRangeTarget::new(source_partition, prefix))
}

impl CommandIndexError {
    pub(super) const fn internal_defect() -> Self {
        Self {
            storage: None,
            resource_limit: false,
        }
    }

    const fn resource_limit() -> Self {
        Self {
            storage: None,
            resource_limit: true,
        }
    }

    /// Whether a visible count plus a cascade's reserve passed an index
    /// bound (ADR-0424 Amendment 6).
    pub(super) const fn is_resource_limit(&self) -> bool {
        self.resource_limit
    }

    fn storage(error: StorageError) -> Self {
        Self {
            storage: Some(error),
            resource_limit: false,
        }
    }

    pub(super) fn into_storage(self) -> Option<StorageError> {
        self.storage
    }
}

impl std::fmt::Debug for CommandIndexError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CommandIndexError([REDACTED])")
    }
}

/// Derives every compiler-sealed reverse-index emptiness dependency.
///
/// The caller supplies only the move-only input proof. Index identities,
/// component codecs, partition routing, and prefixes all come from the exact
/// resolved plan and contract schema; no application range bytes cross this
/// boundary.
pub(super) fn derive_delete_ranges(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
) -> Result<Vec<(IndexRangeTarget, u16)>, CommandIndexError> {
    derive_delete_ranges_with_kind(resolved, facts).map(|ranges| {
        ranges
            .into_iter()
            .map(|(target, limit, _)| (target, limit))
            .collect()
    })
}

/// The delete bindings' cascade ranges, whose entries are cascade discovery
/// charged outside the read-state bound (ADR-0424 Amendment 5).
pub(super) fn derive_cascade_discovery_ranges(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
) -> Result<Vec<(IndexRangeTarget, usize)>, CommandIndexError> {
    derive_delete_ranges_with_kind(resolved, facts).map(|ranges| {
        ranges
            .into_iter()
            .filter_map(|(target, _, child_key_bytes)| {
                child_key_bytes.map(|key_bytes| (target, key_bytes))
            })
            .collect()
    })
}

fn derive_delete_ranges_with_kind(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
) -> Result<Vec<(IndexRangeTarget, u16, Option<usize>)>, CommandIndexError> {
    let plan = resolved.plan();
    if facts.binding_plan_indices().len() != facts.binding_entity_keys().len() {
        return Err(CommandIndexError::internal_defect());
    }
    let mut ranges = Vec::new();
    for (plan_index, key) in facts
        .binding_plan_indices()
        .iter()
        .zip(facts.binding_entity_keys())
    {
        let plan_index = *plan_index as usize;
        if plan
            .bindings()
            .get(plan_index)
            .ok_or_else(CommandIndexError::internal_defect)?
            .mode()
            != BindingMode::Delete
        {
            continue;
        }
        ranges.extend(delete_binding_ranges_with_kind(
            resolved,
            facts.partition_key(),
            plan_index,
            key,
        )?);
    }
    ranges.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    if ranges.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(CommandIndexError::internal_defect());
    }
    Ok(ranges)
}

/// The compiler-sealed reverse-index ranges, with entry limits, of one
/// delete binding's delete check over the row `key`.
pub(super) fn delete_binding_ranges(
    resolved: &ResolvedExecutablePlan,
    partition_key: &PartitionKey,
    plan_index: usize,
    key: &riffdb_types::EntityKey,
) -> Result<Vec<(IndexRangeTarget, u16)>, CommandIndexError> {
    delete_binding_ranges_with_kind(resolved, partition_key, plan_index, key).map(|ranges| {
        ranges
            .into_iter()
            .map(|(target, limit, _)| (target, limit))
            .collect()
    })
}

/// [`delete_binding_ranges`], each cascade relationship's discovery range
/// marked with its child entity's maximum encoded key bytes.
fn delete_binding_ranges_with_kind(
    resolved: &ResolvedExecutablePlan,
    partition_key: &PartitionKey,
    plan_index: usize,
    key: &riffdb_types::EntityKey,
) -> Result<Vec<(IndexRangeTarget, u16, Option<usize>)>, CommandIndexError> {
    let plan = resolved.plan();
    let schema = resolved.bundle().bundle().schema();
    let binding = plan
        .bindings()
        .get(plan_index)
        .ok_or_else(CommandIndexError::internal_defect)?;
    if binding.mode() != BindingMode::Delete {
        return Err(CommandIndexError::internal_defect());
    }
    let check = plan
        .delete_checks()
        .iter()
        .find(|check| check.binding() == binding.id())
        .ok_or_else(CommandIndexError::internal_defect)?;
    let specifications = match check.mode() {
        DeleteCheckModeV1::NoInbound => Vec::new(),
        DeleteCheckModeV1::Restrict {
            source_entity,
            index_id,
        } => vec![(source_entity, index_id, 1, None)],
        DeleteCheckModeV1::Cascade { relationships } => relationships
            .into_iter()
            .map(|relationship| {
                relationship
                    .maximum()
                    .checked_add(1)
                    .zip(
                        schema
                            .entity(relationship.source_entity())
                            .map(|child| child.primary_key().maximum_encoded_bytes()),
                    )
                    .map(|(limit, key_bytes)| {
                        (
                            relationship.source_entity(),
                            relationship.index_id(),
                            limit,
                            Some(key_bytes),
                        )
                    })
                    .ok_or_else(CommandIndexError::internal_defect)
            })
            .collect::<Result<Vec<_>, _>>()?,
    };
    let values = binding
        .key_schema()
        .decode_entity(key)
        .map_err(|_| CommandIndexError::internal_defect())?;
    specifications
        .into_iter()
        .map(|(source_entity, index_id, entry_limit, child_key_bytes)| {
            derive_delete_range_target(schema, partition_key, source_entity, index_id, &values)
                .map(|target| (target, entry_limit, child_key_bytes))
        })
        .collect()
}

pub(super) struct DerivedCommandIndexes {
    entry_mutations: Vec<IndexEntryMutationV1>,
    affected_targets: AffectedIndexEpochTargets,
    intra_command_unique_conflict: bool,
}

/// Move-only pure work produced from the exact normalized evaluation snapshot.
///
/// This value carries no storage candidate or commit authority.  The catalog's
/// transaction-current materialization must still prove that the writer view is
/// exactly the normalized snapshot before these positions and indexes may be
/// consumed.
pub(super) struct PreparedCommandBody {
    plan: riffdb_storage_api::ExecutablePlanRef,
    canonical_input_hash: riffdb_types::CanonicalInputHash,
    mutation_positions: Option<Box<[Option<usize>]>>,
    indexes: Option<DerivedCommandIndexes>,
    capsule: Option<riffdb_storage_api::PreparedCapsuleCommandFragmentsV1>,
}

impl PreparedCommandBody {
    pub(super) fn matches_attempt(
        &self,
        attempt: &crate::command_attempt::EvaluatedCommandAttempt,
    ) -> bool {
        self.plan == *attempt.resolved_plan().reference()
            && self.canonical_input_hash
                == attempt.commit_context().pending().canonical_input_hash()
    }

    pub(super) fn take_mutation_positions(&mut self) -> Option<Box<[Option<usize>]>> {
        self.mutation_positions.take()
    }

    pub(super) fn take_indexes(&mut self) -> Option<DerivedCommandIndexes> {
        self.indexes.take()
    }

    pub(super) fn take_capsule(
        &mut self,
    ) -> Option<riffdb_storage_api::PreparedCapsuleCommandFragmentsV1> {
        self.capsule.take()
    }
}

/// Performs only deterministic validation and index derivation against the
/// already-normalized evaluation snapshot.  The returned body is an
/// optimization hint until the sole writer freshly materializes an exact
/// transaction-current state for the same attempt.
pub(super) fn prepare_command_body(
    attempt: &crate::command_attempt::EvaluatedCommandAttempt,
) -> Result<Option<PreparedCommandBody>, CommandIndexError> {
    if attempt.resolved_plan().forward_shim().is_some() {
        return Ok(None);
    }
    let snapshot = attempt.materialized_snapshot().snapshot();
    let current = TransactionCurrentState::from_snapshot(snapshot)
        .map_err(|_| CommandIndexError::internal_defect())?;
    if !attempt.sealed_decision_evaluation_is_exact() {
        return Err(CommandIndexError::internal_defect());
    }
    let decision = crate::command_validation::validate_transaction_current_command_parts(
        attempt.resolved_plan(),
        attempt.normalized_input(),
        attempt.input_facts(),
        attempt.commit_context().pending().logical_time(),
        attempt.evaluated(),
        &current,
    )
    .map_err(|_| CommandIndexError::internal_defect())?;
    let mutation_positions = match decision {
        crate::command_validation::CheckedCommandDecision::ZeroMutation => {
            vec![None; attempt.resolved_plan().plan().bindings().len()].into_boxed_slice()
        }
        crate::command_validation::CheckedCommandDecision::NonZero(positions) => positions,
        crate::command_validation::CheckedCommandDecision::Rejected(_) => return Ok(None),
    };
    let indexes = if attempt.evaluated().mutations().is_empty() {
        DerivedCommandIndexes {
            entry_mutations: Vec::new(),
            affected_targets: AffectedIndexEpochTargets::new(Vec::new())
                .map_err(|_| CommandIndexError::internal_defect())?,
            intra_command_unique_conflict: false,
        }
    } else {
        match derive_grammar_v1_indexes(
            attempt.resolved_plan(),
            attempt.input_facts(),
            attempt.evaluated(),
            &current,
            &mutation_positions,
            attempt.commit_context().pending().partition_key(),
        ) {
            Ok(indexes) => indexes,
            // Staging derives it again and fails at the resource limit.
            Err(error) if error.is_resource_limit() => return Ok(None),
            Err(error) => return Err(error),
        }
    };
    let capsule = crate::command_records::prepare_sequence_free_capsule(
        attempt.resolved_plan(),
        attempt.evaluated(),
        &indexes.entry_mutations,
    )
    .map_err(|_| CommandIndexError::internal_defect())?;
    Ok(Some(PreparedCommandBody {
        plan: attempt.resolved_plan().reference().clone(),
        canonical_input_hash: attempt.commit_context().pending().canonical_input_hash(),
        mutation_positions: Some(mutation_positions),
        indexes: Some(indexes),
        capsule: Some(capsule),
    }))
}

fn current_observation_for_target<'a>(
    current: &'a TransactionCurrentState,
    target: &EntityTarget,
) -> Result<&'a EntityObservation, CommandIndexError> {
    let mut found = None;
    for observation in current
        .bindings()
        .iter()
        .chain(current.root_validations())
        .chain(current.cascade_predecessors())
        .filter(|observation| observation.target() == target)
    {
        if found.is_some_and(|prior| prior != observation) {
            return Err(CommandIndexError::internal_defect());
        }
        found = Some(observation);
    }
    found.ok_or_else(CommandIndexError::internal_defect)
}

fn record_field_value(record: &CanonicalRecord, field: FieldId) -> Option<&CanonicalValue> {
    record
        .fields()
        .binary_search_by_key(&field, |(candidate, _)| *candidate)
        .ok()
        .map(|position| &record.fields()[position].1)
}

fn vector_value(
    record: Option<&CanonicalRecord>,
    field: FieldId,
) -> Result<Option<&CanonicalValue>, CommandIndexError> {
    match record.and_then(|record| record_field_value(record, field)) {
        None | Some(CanonicalValue::Null) => Ok(None),
        Some(value @ CanonicalValue::Vector(_)) => Ok(Some(value)),
        Some(_) => Err(CommandIndexError::internal_defect()),
    }
}

fn next_entity_version(mutation: &EntityMutation) -> Result<EntityVersion, CommandIndexError> {
    match mutation {
        EntityMutation::Create(_) => Ok(EntityVersion::first()),
        EntityMutation::Replace {
            expected_version, ..
        } => expected_version
            .checked_next()
            .ok_or_else(CommandIndexError::internal_defect),
        EntityMutation::Delete {
            expected_version, ..
        } => Ok(*expected_version),
    }
}

fn derive_vector_evidence<C>(
    checked: &CheckedValidatedCommand<C>,
) -> Result<Vec<VectorEvidenceTransitionPlanV1>, CommandIndexError>
where
    C: CommandCandidateAwaitingValidation,
{
    let evaluated = checked.evaluated();
    let active_bundle = checked.resolved().active_bundle();
    let schema = active_bundle.bundle().schema();
    let mut targets = Vec::new();
    let hidden = evaluated.validation_request().hidden_cascade_targets();
    let reserved = evaluated.validation_request().cascade_reserve() != 0;
    let mut charged = 0usize;
    for mutation in evaluated.mutations() {
        let withheld = reserved && hidden.contains(&mutation.target());
        for production in schema
            .vector_production_specs()
            .iter()
            .filter(|spec| spec.entity() == mutation.target().entity_type_id())
        {
            targets.push(VectorEvidenceReadTargetV1::new(
                mutation.target().clone(),
                production.field(),
            ));
            if !withheld {
                charged += 1;
            }
        }
    }
    // A held hidden child's evidence targets are withheld and each cascade
    // relationship's maximum reserved, so a passed bound is a resource
    // limit no hidden child decides (ADR-0424 Amendment 7).
    if reserved {
        for (limit, child, _) in cascade_relationships(
            checked.resolved(),
            checked.attempt().input_facts(),
            checked.attempt().commit_intent().pending().partition_key(),
        )? {
            let productions = schema
                .vector_production_specs()
                .iter()
                .filter(|spec| spec.entity() == child.id())
                .count();
            charged = limit
                .checked_mul(productions)
                .and_then(|value| charged.checked_add(value))
                .ok_or_else(CommandIndexError::internal_defect)?;
        }
        if charged > riffdb_storage_api::MAX_VALIDATION_TARGETS {
            return Err(CommandIndexError::resource_limit());
        }
    }
    // A cascade's children follow the command's bindings in its mutations,
    // so the targets are read in canonical order, not mutation order.
    targets.sort_unstable();
    let request = VectorEvidenceReadRequestV1::new(targets)
        .map_err(|_| CommandIndexError::internal_defect())?;
    if request.targets().is_empty() {
        if evaluated.embedding_writes().is_empty() {
            return Ok(Vec::new());
        }
        return Err(CommandIndexError::internal_defect());
    }
    let current_evidence = checked
        .read_vector_evidence(&request)
        .map_err(CommandIndexError::storage)?;
    let schema_binding = evaluated.post_image_schema_binding().clone();
    let partition = checked.attempt().commit_intent().pending().partition_key();
    let provenance_id = checked.attempt().commit_intent().provenance_id();
    let mut matched_embedding_writes = 0usize;
    let mut transitions = Vec::new();

    for target in request.targets() {
        let mutation = evaluated
            .mutations()
            .iter()
            .find(|mutation| mutation.target() == target.target())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let production = schema
            .vector_production_spec(target.target().entity_type_id(), target.vector_field())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let vector_spec = schema
            .vector_field_spec(target.target().entity_type_id(), target.vector_field())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let observation = current_observation_for_target(checked.current(), target.target())?;
        let normalized_record = match (observation, checked.resolved().forward_shim()) {
            (EntityObservation::Present(record), Some(shim)) => Some(
                shim.normalize_stored_record_to_active(active_bundle, record)
                    .map_err(|_| CommandIndexError::internal_defect())?,
            ),
            _ => None,
        };
        let current_record = match (observation, normalized_record.as_ref()) {
            (EntityObservation::Absent(_), _) => None,
            (_, Some(normalized)) => Some(normalized.fields()),
            (EntityObservation::Present(record), None) => Some(record.fields()),
        };
        let embedding_write = evaluated.embedding_writes().iter().find(|write| {
            write.target() == target.target() && write.vector_field() == target.vector_field()
        });
        if let Some(write) = embedding_write {
            matched_embedding_writes = matched_embedding_writes
                .checked_add(1)
                .ok_or_else(CommandIndexError::internal_defect)?;
            if write.metadata() != production.metadata() {
                return Err(CommandIndexError::internal_defect());
            }
        }

        if mutation.is_delete() {
            if embedding_write.is_some() {
                return Err(CommandIndexError::internal_defect());
            }
            if let Some(prior) = current_evidence.get(target) {
                transitions.push(
                    VectorEvidenceTransitionPlanV1::delete(
                        prior,
                        vector_spec.stale_entity_count_threshold(),
                        provenance_id,
                        evaluated.plan().clone(),
                    )
                    .map_err(|_| CommandIndexError::internal_defect())?,
                );
            }
            continue;
        }

        let successor = mutation.post_image().fields();
        let current_vector = vector_value(current_record, target.vector_field())?;
        let successor_vector = vector_value(Some(successor), target.vector_field())?;
        if current_vector != successor_vector && embedding_write.is_none() {
            return Err(CommandIndexError::internal_defect());
        }
        if embedding_write.is_some() && successor_vector.is_none() {
            return Err(CommandIndexError::internal_defect());
        }
        let source_changed = matches!(mutation, EntityMutation::Create(_))
            || vector_spec.source_fields().iter().any(|field| {
                current_record.and_then(|record| record_field_value(record, *field))
                    != record_field_value(successor, *field)
            });
        if source_changed || embedding_write.is_some() {
            transitions.push(
                VectorEvidenceTransitionPlanV1::live(
                    target.target().clone(),
                    partition.clone(),
                    target.vector_field(),
                    vector_spec.stale_entity_count_threshold(),
                    next_entity_version(mutation)?,
                    current_evidence.get(target),
                    source_changed,
                    embedding_write.map(|write| write.metadata().clone()),
                    schema_binding.clone(),
                    provenance_id,
                    evaluated.plan().clone(),
                )
                .map_err(|_| CommandIndexError::internal_defect())?,
            );
        }
    }
    if matched_embedding_writes != evaluated.embedding_writes().len() {
        return Err(CommandIndexError::internal_defect());
    }
    Ok(transitions)
}

/// Exact semantically checked candidate retained after index derivation.
pub(super) struct CheckedCommitCandidate<S = ()> {
    authority: CheckedAttemptAuthority<S>,
    entry_mutations: Vec<IndexEntryMutationV1>,
    affected_targets: AffectedIndexEpochTargets,
    vector_evidence: Vec<VectorEvidenceTransitionPlanV1>,
    intra_command_unique_conflict: bool,
}

struct CheckedAttemptAuthority<S>(Box<CheckedValidatedCommand<S>>);

impl<S> CheckedCommitCandidate<S> {
    pub(super) fn entry_mutations(&self) -> &[IndexEntryMutationV1] {
        &self.entry_mutations
    }

    pub(super) const fn affected_targets(&self) -> &AffectedIndexEpochTargets {
        &self.affected_targets
    }

    pub(super) fn matches_intent(&self, intent: &CommitIntent) -> bool {
        let attempt = self.authority.0.attempt();
        attempt.has_exact_semantic_join() && intent == attempt.commit_intent()
    }

    pub(super) fn take_prepared_capsule(
        &mut self,
    ) -> Option<riffdb_storage_api::PreparedCapsuleCommandFragmentsV1> {
        self.authority.0.take_prepared_capsule()
    }
}

/// Consumes the sole post-validation authority and freezes the exact derived
/// index values that later write-plan construction must preserve.
pub(super) fn derive_checked_command_indexes<C>(
    mut checked: CheckedValidatedCommand<C>,
) -> Result<CheckedCommitCandidate<C::AffectedEpochRead>, CommandIndexError>
where
    C: CommandCandidateAwaitingValidation,
{
    let derived = if let Some(prepared) = checked.take_prepared_indexes() {
        prepared
    } else if checked.evaluated().mutations().is_empty() {
        DerivedCommandIndexes {
            entry_mutations: Vec::new(),
            affected_targets: AffectedIndexEpochTargets::new(Vec::new())
                .map_err(|_| CommandIndexError::internal_defect())?,
            intra_command_unique_conflict: false,
        }
    } else {
        derive_grammar_v1_indexes(
            checked.resolved(),
            checked.attempt().input_facts(),
            checked.evaluated(),
            checked.current(),
            checked.mutation_positions(),
            checked.attempt().commit_intent().pending().partition_key(),
        )?
    };
    let vector_evidence = derive_vector_evidence(&checked)?;
    let checked = checked.plan_validated(derived.affected_targets.clone());
    Ok(CheckedCommitCandidate {
        authority: CheckedAttemptAuthority(Box::new(checked)),
        entry_mutations: derived.entry_mutations,
        affected_targets: derived.affected_targets,
        vector_evidence,
        intra_command_unique_conflict: derived.intra_command_unique_conflict,
    })
}

/// Closed result of reading exact mutation-affected epoch positions.
pub(super) enum CheckedAffectedEpochDecision<C> {
    Ready(CheckedCommitCandidate<C>),
    Rejected(RolledBackCandidateDisposition),
    StorageFailure(StorageError),
}

impl<S> CheckedCommitCandidate<S>
where
    S: CommandCandidateAffectedEpochRead,
{
    pub(super) fn read_affected_epoch_current(
        self,
    ) -> CheckedAffectedEpochDecision<S::AwaitingCapacity> {
        let Self {
            authority,
            entry_mutations,
            affected_targets,
            vector_evidence,
            intra_command_unique_conflict,
        } = self;
        let CheckedAttemptAuthority(checked) = authority;
        match checked.read_affected_epoch_current() {
            CheckedAffectedEpochRead::Ready(checked) => {
                if intra_command_unique_conflict
                    || checked
                        .awaiting_capacity()
                        .affected_current()
                        .unique_occupancies()
                        .iter()
                        .any(|occupancy| occupancy.kind() == UniqueOccupancyKind::Conflict)
                {
                    return CheckedAffectedEpochDecision::Rejected(
                        checked.reject_unique_conflict(),
                    );
                }
                CheckedAffectedEpochDecision::Ready(CheckedCommitCandidate {
                    authority: CheckedAttemptAuthority(checked),
                    entry_mutations,
                    affected_targets,
                    vector_evidence,
                    intra_command_unique_conflict: false,
                })
            }
            CheckedAffectedEpochRead::StorageFailure(error) => {
                CheckedAffectedEpochDecision::StorageFailure(error)
            }
        }
    }
}

/// Closed result of deriving and reserving the exact sequence-free write plan.
pub(super) enum CheckedReserveDecision<P, C> {
    Reserved(CheckedCommitCandidate<C>),
    /// The command's own frozen sequence-free write plan exceeds the
    /// accepted aggregate cap. It is sized from this command alone, so no
    /// retry can fit (ADR-0039 Amendment 1).
    OwnWriteSetExceedsCap,
    BatchFull {
        prior: P,
        retry: Box<PendingCommandAttempts>,
    },
    ProvenanceIdCollision,
    EpochExhausted,
    StorageFailure(StorageError),
    Integrity,
}

enum SequenceFreeWriteSetSizing {
    Fits(EncodedWriteSetUpperBound),
    CapacityUnavailable,
    Integrity,
}

enum SequenceFreeWriteSetPreparation {
    Ready(Box<CommandWriteSetPlanV1>),
    CapacityUnavailable,
    Integrity,
}

fn classify_sequence_free_write_set_sizing(
    result: Result<EncodedWriteSetUpperBoundResultV1, DurableCodecError>,
) -> SequenceFreeWriteSetSizing {
    match result {
        Ok(EncodedWriteSetUpperBoundResultV1::Fits(bound)) => {
            SequenceFreeWriteSetSizing::Fits(bound)
        }
        Ok(EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_codec_origin)) => {
            SequenceFreeWriteSetSizing::CapacityUnavailable
        }
        Err(_) => SequenceFreeWriteSetSizing::Integrity,
    }
}

/// The reserve of a command's cascade relationships and the index deletes
/// its held hidden cascade children derived, marked in `entries` order; none
/// for a command without a cascade reserve (ADR-0424 Amendments 6 and 7).
fn cascade_withholding<S>(
    checked: &CheckedValidatedCommand<S>,
    entries: &[IndexEntryMutationV1],
) -> Result<CascadeWithholdingV1, CommandIndexError> {
    let evaluated = checked.evaluated();
    // A failure outcome, the cascade refusal among them, writes no mutation
    // and so withholds and reserves nothing.
    if evaluated.validation_request().cascade_reserve() == 0 || evaluated.mutations().is_empty() {
        return Ok(CascadeWithholdingV1::none());
    }
    let partition = checked.attempt().commit_intent().pending().partition_key();
    let reserve = cascade_write_reserve(
        checked.resolved(),
        checked.attempt().input_facts(),
        partition,
    )?;
    let hidden = evaluated.validation_request().hidden_cascade_targets();
    // Each held hidden child's index delete is charged to the relationship
    // that reserves its entity and index.
    let mut deletes = BTreeMap::new();
    for (key, generation, target) in cascade_predecessor_index_deletes(
        checked.resolved(),
        evaluated,
        checked.current(),
        partition,
    )? {
        if !hidden.contains(&target) {
            continue;
        }
        let slot = reserve
            .iter()
            .enumerate()
            .find_map(|(relationship, reserved)| {
                (reserved.entity_type() == target.entity_type_id())
                    .then(|| {
                        reserved
                            .index_ids()
                            .position(|index| index == generation.index_id())
                            .map(|index| (relationship, index))
                    })
                    .flatten()
            })
            .ok_or_else(CommandIndexError::internal_defect)?;
        if deletes.insert(key, slot).is_some() {
            return Err(CommandIndexError::internal_defect());
        }
    }
    let withheld: Vec<Option<(usize, usize)>> = entries
        .iter()
        .map(|entry| match entry {
            IndexEntryMutationV1::Delete(key) => deletes.get(key).copied(),
            IndexEntryMutationV1::Put(_) => None,
        })
        .collect();
    if withheld.iter().flatten().count() != deletes.len() {
        return Err(CommandIndexError::internal_defect());
    }
    Ok(CascadeWithholdingV1::new(reserve, withheld))
}

#[allow(clippy::too_many_arguments)]
fn prepare_sequence_free_write_set(
    intent: &CommitIntent,
    affected_targets: AffectedIndexEpochTargets,
    affected_current: AffectedEpochCurrentState,
    index_entries: Vec<IndexEntryMutationV1>,
    index_epochs: Vec<IndexEpochAdvanceV1>,
    vector_evidence: Vec<VectorEvidenceTransitionPlanV1>,
    withholding: CascadeWithholdingV1,
    audits: riffdb_storage_api::CommandAuditChargeV1,
) -> SequenceFreeWriteSetPreparation {
    let shape = match ValidatedCommandWriteSetShapeV1::new_with_cascade_reserve(
        intent,
        affected_targets,
        affected_current,
        index_entries,
        index_epochs,
        vector_evidence,
        withholding,
    ) {
        Ok(shape) => shape,
        // A visible write set past the per-command cap is the command's own
        // overflow, refused as its own capacity before any sequence.
        Err(CommandWriteShapeErrorV1::ExceedsCommandWriteCap) => {
            return SequenceFreeWriteSetPreparation::CapacityUnavailable;
        }
        Err(CommandWriteShapeErrorV1::Invalid(_)) => {
            return SequenceFreeWriteSetPreparation::Integrity;
        }
    };
    match classify_sequence_free_write_set_sizing(
        riffdb_storage_api::command_write_set_upper_bound_with_audits_v1(
            shape.intent(),
            shape.index_entries(),
            shape.index_epochs(),
            shape.vector_evidence(),
            shape.cascade_withholding(),
            audits,
        ),
    ) {
        SequenceFreeWriteSetSizing::Fits(bound) => SequenceFreeWriteSetPreparation::Ready(
            Box::new(CommandWriteSetPlanV1::from_validated_shape(shape, bound)),
        ),
        SequenceFreeWriteSetSizing::CapacityUnavailable => {
            SequenceFreeWriteSetPreparation::CapacityUnavailable
        }
        SequenceFreeWriteSetSizing::Integrity => SequenceFreeWriteSetPreparation::Integrity,
    }
}

impl<S> CheckedCommitCandidate<S>
where
    S: CommandCandidateAwaitingCapacity,
{
    pub(super) fn reserve_capacity(self) -> CheckedReserveDecision<S::Prior, S::CapacityReserved> {
        let Self {
            authority,
            entry_mutations,
            affected_targets,
            vector_evidence,
            intra_command_unique_conflict: _,
        } = self;
        let CheckedAttemptAuthority(checked) = authority;
        let retained = checked.awaiting_capacity();
        if retained.intent() != checked.attempt().commit_intent()
            || retained.affected_targets() != &affected_targets
            || retained.affected_current().observations().len() != affected_targets.as_slice().len()
            || retained.affected_current().unique_occupancies().len()
                != affected_targets.unique_targets().len()
        {
            drop(checked);
            return CheckedReserveDecision::Integrity;
        }
        let schema_binding = checked
            .attempt()
            .commit_intent()
            .evaluated()
            .post_image_schema_binding()
            .clone();
        let mut epoch_advances = Vec::with_capacity(affected_targets.as_slice().len());
        for (target, observation) in affected_targets
            .as_slice()
            .iter()
            .zip(retained.affected_current().observations())
        {
            if observation.target() != target {
                drop(checked);
                return CheckedReserveDecision::Integrity;
            }
            let advance = match IndexEpochAdvanceV1::new(
                target.clone(),
                schema_binding.clone(),
                observation.epoch(),
            ) {
                Ok(advance) => advance,
                Err(IndexEpochAdvanceError::Exhausted) => {
                    drop(checked);
                    return CheckedReserveDecision::EpochExhausted;
                }
            };
            epoch_advances.push(advance);
        }
        // A cascade's children are withheld from the sizing and charged at
        // each relationship's reserve (ADR-0424 Amendment 7).
        let Ok(withholding) = cascade_withholding(&checked, &entry_mutations) else {
            drop(checked);
            return CheckedReserveDecision::Integrity;
        };
        // The command's service audits are charged at their size (ADR-0039
        // Amendment 3 item 6); a command with none writes none.
        let audits = match checked.attempt().audited_lifecycle() {
            None => riffdb_storage_api::CommandAuditChargeV1::none(),
            Some(lifecycle) => match crate::audit_executor::command_audit_charge(
                lifecycle.started.as_ref(),
                checked.attempt().commit_intent().provenance_id(),
            ) {
                Ok(audits) => audits,
                Err(()) => {
                    drop(checked);
                    return CheckedReserveDecision::Integrity;
                }
            },
        };
        let write_plan = match prepare_sequence_free_write_set(
            checked.attempt().commit_intent(),
            affected_targets.clone(),
            retained.affected_current().clone(),
            entry_mutations.clone(),
            epoch_advances,
            vector_evidence.clone(),
            withholding,
            audits,
        ) {
            SequenceFreeWriteSetPreparation::Ready(write_plan) => *write_plan,
            SequenceFreeWriteSetPreparation::CapacityUnavailable => {
                drop(checked);
                return CheckedReserveDecision::OwnWriteSetExceedsCap;
            }
            SequenceFreeWriteSetPreparation::Integrity => {
                drop(checked);
                return CheckedReserveDecision::Integrity;
            }
        };
        let Ok(write_plan) =
            write_plan.with_checked_outcome_causation(checked.attempt().outcome_causation())
        else {
            return CheckedReserveDecision::Integrity;
        };
        let expected_write_plan = write_plan.clone();
        match checked.reserve_capacity(write_plan) {
            CheckedCapacityReservation::Reserved(checked)
                if checked.capacity_reserved().write_plan() == &expected_write_plan =>
            {
                CheckedReserveDecision::Reserved(CheckedCommitCandidate {
                    authority: CheckedAttemptAuthority(checked),
                    entry_mutations,
                    affected_targets,
                    vector_evidence,
                    intra_command_unique_conflict: false,
                })
            }
            CheckedCapacityReservation::Reserved(checked) => {
                drop(checked);
                CheckedReserveDecision::Integrity
            }
            CheckedCapacityReservation::BatchFull { prior, retry } => {
                CheckedReserveDecision::BatchFull { prior, retry }
            }
            // The command's own frame cannot fit an empty epoch: its own
            // overflow, refused before any sequence.
            CheckedCapacityReservation::ExceedsEmptyFrame => {
                CheckedReserveDecision::OwnWriteSetExceedsCap
            }
            CheckedCapacityReservation::ProvenanceIdCollision => {
                CheckedReserveDecision::ProvenanceIdCollision
            }
            CheckedCapacityReservation::StorageFailure(error) => {
                CheckedReserveDecision::StorageFailure(error)
            }
            CheckedCapacityReservation::Integrity => CheckedReserveDecision::Integrity,
        }
    }
}

/// Closed result of assigning an invisible transaction-local sequence.
pub(super) enum CheckedAssignDecision<C> {
    Assigned(CheckedCommitCandidate<C>),
    StorageFailure(StorageError),
    Integrity,
}

impl<S> CheckedCommitCandidate<S>
where
    S: CommandCandidateCapacityReserved,
{
    pub(super) fn assign_sequence(self) -> CheckedAssignDecision<S::SequenceAssigned> {
        let Self {
            authority,
            entry_mutations,
            affected_targets,
            vector_evidence,
            intra_command_unique_conflict: _,
        } = self;
        let CheckedAttemptAuthority(checked) = authority;
        let retained = checked.capacity_reserved();
        if retained.intent() != checked.attempt().commit_intent()
            || retained.write_plan().index_entries() != entry_mutations
            || retained.write_plan().affected_targets() != &affected_targets
            || retained.write_plan().vector_evidence() != vector_evidence
        {
            drop(checked);
            return CheckedAssignDecision::Integrity;
        }
        let expected_write_plan = retained.write_plan().clone();
        match checked.assign_sequence() {
            CheckedSequenceAssignment::Assigned(checked)
                if checked.sequence_assigned().write_plan() == &expected_write_plan =>
            {
                CheckedAssignDecision::Assigned(CheckedCommitCandidate {
                    authority: CheckedAttemptAuthority(checked),
                    entry_mutations,
                    affected_targets,
                    vector_evidence,
                    intra_command_unique_conflict: false,
                })
            }
            CheckedSequenceAssignment::Assigned(checked) => {
                drop(checked);
                CheckedAssignDecision::Integrity
            }
            CheckedSequenceAssignment::StorageFailure(error) => {
                CheckedAssignDecision::StorageFailure(error)
            }
            CheckedSequenceAssignment::Integrity => CheckedAssignDecision::Integrity,
        }
    }
}

/// Non-generic semantic evidence retained after staging and across engine commit.
pub(super) struct RetainedCheckedCommitCandidate {
    authority: RetainedCheckedAttemptAuthority,
    entry_mutations: Vec<IndexEntryMutationV1>,
    affected_targets: AffectedIndexEpochTargets,
}

/// Sequence-assigned semantic proof detached from its writer-owned batch.
/// Record construction may consume this value on a pure worker, but only the
/// separately retained storage reservation can authorize later group apply.
pub(super) struct DetachedCheckedCommitCandidate {
    reservation: riffdb_storage_api::DetachedCommandReservationV1,
    write_plan: CommandWriteSetPlanV1,
    prepared_capsule: Option<riffdb_storage_api::PreparedCapsuleCommandFragmentsV1>,
    retained: RetainedCheckedCommitCandidate,
}

impl DetachedCheckedCommitCandidate {
    pub(super) const fn reservation(&self) -> &riffdb_storage_api::DetachedCommandReservationV1 {
        &self.reservation
    }

    pub(super) const fn write_plan(&self) -> &CommandWriteSetPlanV1 {
        &self.write_plan
    }

    pub(super) fn take_prepared_capsule(
        &mut self,
    ) -> Option<riffdb_storage_api::PreparedCapsuleCommandFragmentsV1> {
        self.prepared_capsule.take()
    }

    pub(super) fn into_parts(
        self,
    ) -> (
        riffdb_storage_api::DetachedCommandReservationV1,
        RetainedCheckedCommitCandidate,
    ) {
        (self.reservation, self.retained)
    }

    pub(super) fn into_pending_after_group_rollback(self) -> Result<PendingCommandAttempts, ()> {
        self.retained.into_pending_after_group_rollback()
    }
}

pub(super) enum CheckedCandidateDetach<P> {
    Detached {
        prior: P,
        candidate: Box<DetachedCheckedCommitCandidate>,
    },
    StorageFailure(StorageError),
    Integrity,
}

/// Checked same-attempt evidence after private storage apply has consumed the
/// conflict capability.
pub(super) struct PostApplyCheckedCommitCandidate {
    evidence: PostApplyCommandEvidence,
}

impl PostApplyCheckedCommitCandidate {
    pub(super) const fn exact_intent(&self) -> &CommitIntent {
        self.evidence.exact_intent()
    }

    pub(super) const fn lookup_candidates(&self) -> &IdempotencyLookupCandidatesV1 {
        self.evidence.lookup_candidates()
    }

    pub(super) fn matches_terminal_outcome(
        &self,
        outcome: &riffdb_storage_api::StoredOutcomeV1,
    ) -> bool {
        self.evidence.matches_terminal_outcome(outcome)
    }

    pub(super) fn matches_terminal_failure(
        &self,
        failure: &riffdb_storage_api::StoredExecutionFailedV1,
    ) -> bool {
        self.evidence.matches_terminal_failure(failure)
    }

    pub(super) fn into_pending_after_proven_noncommit(self) -> PendingCommandAttempts {
        self.evidence.into_pending_after_proven_noncommit()
    }
}

enum RetainedCheckedAttemptAuthority {
    Validated(Box<StagedValidatedCommand>),
    #[cfg(test)]
    Fixture {
        _seal: CheckedCandidateSeal,
        intent: Box<CommitIntent>,
        lookup_candidates: IdempotencyLookupCandidatesV1,
    },
}

impl RetainedCheckedCommitCandidate {
    pub(super) fn audited_lifecycle(
        &self,
    ) -> Option<&crate::command_preparation::AuditedCommandLifecycle> {
        match &self.authority {
            RetainedCheckedAttemptAuthority::Validated(checked) => {
                checked.attempt().audited_lifecycle()
            }
            #[cfg(test)]
            RetainedCheckedAttemptAuthority::Fixture { .. } => None,
        }
    }

    #[cfg(test)]
    pub(super) fn entry_mutations(&self) -> &[IndexEntryMutationV1] {
        &self.entry_mutations
    }

    #[cfg(test)]
    pub(super) const fn affected_targets(&self) -> &AffectedIndexEpochTargets {
        &self.affected_targets
    }

    #[cfg(test)]
    pub(super) fn matches_intent(&self, intent: &CommitIntent) -> bool {
        match &self.authority {
            RetainedCheckedAttemptAuthority::Validated(checked) => {
                let attempt = checked.attempt();
                attempt.has_exact_semantic_join() && intent == attempt.commit_intent()
            }
            #[cfg(test)]
            RetainedCheckedAttemptAuthority::Fixture {
                intent: expected, ..
            } => expected.as_ref() == intent,
        }
    }

    pub(super) const fn exact_intent(&self) -> &CommitIntent {
        match &self.authority {
            RetainedCheckedAttemptAuthority::Validated(checked) => {
                checked.attempt().commit_intent()
            }
            #[cfg(test)]
            RetainedCheckedAttemptAuthority::Fixture { intent, .. } => intent,
        }
    }

    pub(super) const fn lookup_candidates(&self) -> &IdempotencyLookupCandidatesV1 {
        match &self.authority {
            RetainedCheckedAttemptAuthority::Validated(checked) => {
                checked.attempt().lookup_candidates()
            }
            #[cfg(test)]
            RetainedCheckedAttemptAuthority::Fixture {
                lookup_candidates, ..
            } => lookup_candidates,
        }
    }

    pub(super) fn into_pending_after_proven_noncommit(self) -> Result<PendingCommandAttempts, ()> {
        let Self {
            authority,
            entry_mutations,
            affected_targets,
        } = self;
        drop(entry_mutations);
        drop(affected_targets);
        match authority {
            RetainedCheckedAttemptAuthority::Validated(checked) => {
                Ok(checked.into_pending_after_proven_noncommit())
            }
            #[cfg(test)]
            RetainedCheckedAttemptAuthority::Fixture { .. } => Err(()),
        }
    }

    /// Releases retained semantic evidence after the enclosing uncommitted
    /// storage batch has been rolled back.
    pub(super) fn into_pending_after_group_rollback(self) -> Result<PendingCommandAttempts, ()> {
        self.into_pending_after_proven_noncommit()
    }

    /// Consumes the live attempt only after storage returned a complete private
    /// applied epoch, releasing its conflict lease while retaining uncertainty
    /// resolution evidence.
    pub(super) fn into_post_apply_evidence(self) -> Result<PostApplyCheckedCommitCandidate, ()> {
        let Self {
            authority,
            entry_mutations,
            affected_targets,
        } = self;
        drop(entry_mutations);
        drop(affected_targets);
        match authority {
            RetainedCheckedAttemptAuthority::Validated(checked) => checked
                .into_post_apply_evidence()
                .map(|evidence| PostApplyCheckedCommitCandidate { evidence }),
            #[cfg(test)]
            RetainedCheckedAttemptAuthority::Fixture { .. } => Err(()),
        }
    }

    #[cfg(test)]
    pub(super) fn for_record_graph_test(
        intent: CommitIntent,
        entry_mutations: Vec<IndexEntryMutationV1>,
        affected_targets: AffectedIndexEpochTargets,
    ) -> Self {
        let lookup_candidates =
            IdempotencyLookupCandidatesV1::new(vec![intent.pending().identity().clone()])
                .expect("one fixture lookup identity");
        Self {
            authority: RetainedCheckedAttemptAuthority::Fixture {
                _seal: CheckedCandidateSeal::for_record_graph_test(),
                intent: Box::new(intent),
                lookup_candidates,
            },
            entry_mutations,
            affected_targets,
        }
    }
}

/// Closed stage result retaining exact checked evidence on success only.
pub(super) enum CheckedCandidateStage<S> {
    Staged {
        storage: S,
        evidence: RetainedCheckedCommitCandidate,
    },
    StorageFailure(StorageError),
    Integrity,
}

impl<S> CheckedCommitCandidate<S>
where
    S: CommandCandidateSequenceAssigned,
{
    pub(super) fn assignment(&self) -> riffdb_storage_api::AssignedCommandSequence {
        self.authority.0.sequence_assigned().assignment()
    }

    pub(super) fn write_plan(&self) -> &CommandWriteSetPlanV1 {
        self.authority.0.sequence_assigned().write_plan()
    }

    pub(super) fn detach(mut self) -> CheckedCandidateDetach<S::Prior> {
        let assignment = self.assignment();
        let write_plan = self.write_plan().clone();
        let prepared_capsule = self.take_prepared_capsule();
        let Self {
            authority,
            entry_mutations,
            affected_targets,
            vector_evidence: _,
            intra_command_unique_conflict: _,
        } = self;
        let CheckedAttemptAuthority(checked) = authority;
        match checked.detach() {
            CheckedDetachedStage::Detached {
                prior,
                reservation,
                evidence,
            } if reservation.assignment() == assignment => CheckedCandidateDetach::Detached {
                prior,
                candidate: Box::new(DetachedCheckedCommitCandidate {
                    reservation,
                    write_plan,
                    prepared_capsule,
                    retained: RetainedCheckedCommitCandidate {
                        authority: RetainedCheckedAttemptAuthority::Validated(evidence),
                        entry_mutations,
                        affected_targets,
                    },
                }),
            },
            CheckedDetachedStage::Detached { prior, .. } => {
                drop(prior);
                CheckedCandidateDetach::Integrity
            }
            CheckedDetachedStage::StorageFailure(error) => {
                CheckedCandidateDetach::StorageFailure(error)
            }
            CheckedDetachedStage::Integrity => CheckedCandidateDetach::Integrity,
        }
    }

    pub(super) fn stage(
        self,
        records: riffdb_storage_api::AtomicCommandRecordSet,
    ) -> CheckedCandidateStage<S::Staged> {
        let Self {
            authority,
            entry_mutations,
            affected_targets,
            vector_evidence: _,
            intra_command_unique_conflict: _,
        } = self;
        let CheckedAttemptAuthority(checked) = authority;
        match checked.stage(records) {
            CheckedStorageStage::Staged { storage, evidence } => CheckedCandidateStage::Staged {
                storage,
                evidence: RetainedCheckedCommitCandidate {
                    authority: RetainedCheckedAttemptAuthority::Validated(evidence),
                    entry_mutations,
                    affected_targets,
                },
            },
            CheckedStorageStage::StorageFailure(error) => {
                CheckedCandidateStage::StorageFailure(error)
            }
            CheckedStorageStage::Integrity => CheckedCandidateStage::Integrity,
        }
    }
}

struct IndexDerivationBuilder {
    entry_mutations: Vec<IndexEntryMutationV1>,
    entry_keys: BTreeSet<IndexEntryKey>,
    affected_targets: BTreeSet<PartitionIndexTarget>,
    unique_targets: BTreeSet<UniqueIndexTarget>,
    unique_prefixes: BTreeSet<IndexRangeTarget>,
    intra_command_unique_conflict: bool,
    validation_positions: usize,
    index_work_units: usize,
    affected_current_semantic_bytes: usize,
    /// Index deltas charged against the bound: a cascade's reserve from the
    /// start, then each visible delta (ADR-0424 Amendment 6).
    charged_deltas: usize,
    /// Whether a cascade reserve is charged, so a passed bound is a
    /// resource-limit failure rather than a broken static proof.
    reserved: bool,
    /// Whether cascade children are being derived: their work is covered by
    /// the reserve and charges nothing more.
    deriving_cascade: bool,
}

/// The index work a cascade's children may derive, reserved at its declared
/// maximum in place of the children discovered (ADR-0424 Amendment 6).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct CascadeIndexReserve {
    /// `maximum + 1` per relationship and root.
    targets: usize,
    /// Each reserved child's one delta per index of its entity.
    deltas: usize,
    /// One index-epoch target per index of each relationship's child entity.
    generation_targets: usize,
    /// Those targets' affected-epoch state bytes.
    generation_bytes: usize,
}

/// The cascade reserve of every delete binding's cascade relationships,
/// from the plan, the schema and the submitted roots alone.
fn cascade_index_reserve(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
    command_partition: &PartitionKey,
) -> Result<CascadeIndexReserve, CommandIndexError> {
    let mut reserve = CascadeIndexReserve::default();
    let add = |total: usize, value: usize| {
        total
            .checked_add(value)
            .ok_or_else(CommandIndexError::internal_defect)
    };
    for (limit, child, partition) in cascade_relationships(resolved, facts, command_partition)? {
        let indexes = child.indexes().len();
        let target_bytes = partition
            .as_bytes()
            .len()
            .checked_add(INDEX_RANGE_TARGET_FIXED_BYTES_V1)
            .and_then(|bytes| bytes.checked_add(MAX_INDEX_EPOCH_POSITION_BYTES_V1))
            .and_then(|bytes| bytes.checked_mul(indexes))
            .ok_or_else(CommandIndexError::internal_defect)?;
        reserve.targets = add(reserve.targets, limit)?;
        reserve.deltas = add(
            reserve.deltas,
            limit
                .checked_mul(indexes)
                .ok_or_else(CommandIndexError::internal_defect)?,
        )?;
        reserve.generation_targets = add(reserve.generation_targets, indexes)?;
        reserve.generation_bytes = add(reserve.generation_bytes, target_bytes)?;
    }
    Ok(reserve)
}

/// Every delete binding's cascade relationships: `maximum + 1`, the child
/// entity and the partition its index entries are stored under.
fn cascade_relationships<'a>(
    resolved: &'a ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
    command_partition: &PartitionKey,
) -> Result<Vec<(usize, &'a riffdb_contract_ir::EntitySchema, PartitionKey)>, CommandIndexError> {
    let plan = resolved.plan();
    let schema = resolved.bundle().bundle().schema();
    let mut relationships = Vec::new();
    for plan_index in facts.binding_plan_indices() {
        let binding = plan
            .bindings()
            .get(*plan_index as usize)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if binding.mode() != BindingMode::Delete {
            continue;
        }
        let check = plan
            .delete_checks()
            .iter()
            .find(|check| check.binding() == binding.id())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let DeleteCheckModeV1::Cascade {
            relationships: cascade,
        } = check.mode()
        else {
            continue;
        };
        for relationship in cascade {
            let limit = usize::from(relationship.maximum())
                .checked_add(1)
                .ok_or_else(CommandIndexError::internal_defect)?;
            let child = schema
                .entity(relationship.source_entity())
                .ok_or_else(CommandIndexError::internal_defect)?;
            let partition = owning_partition_key(
                schema,
                command_partition,
                schema
                    .aggregate_for_entity(child.id())
                    .ok_or_else(CommandIndexError::internal_defect)?,
            )?;
            relationships.push((limit, child, partition));
        }
    }
    Ok(relationships)
}

impl IndexDerivationBuilder {
    fn new(
        binding_count: usize,
        root_count: usize,
        range_count: usize,
    ) -> Result<Self, CommandIndexError> {
        let validation_positions = binding_count
            .checked_add(root_count)
            .and_then(|value| value.checked_add(range_count))
            .ok_or_else(CommandIndexError::internal_defect)?;
        if validation_positions > MAX_COMMAND_READ_TARGETS
            || validation_positions > MAX_INDEX_WORK_UNITS
        {
            return Err(CommandIndexError::internal_defect());
        }
        Ok(Self {
            entry_mutations: Vec::with_capacity(validation_positions.min(MAX_INDEX_DELTAS)),
            entry_keys: BTreeSet::new(),
            affected_targets: BTreeSet::new(),
            unique_targets: BTreeSet::new(),
            unique_prefixes: BTreeSet::new(),
            intra_command_unique_conflict: false,
            validation_positions,
            index_work_units: validation_positions,
            affected_current_semantic_bytes: AFFECTED_CURRENT_STATE_FIXED_BYTES_V1,
            charged_deltas: 0,
            reserved: false,
            deriving_cascade: false,
        })
    }

    /// Charges a cascade's whole reserve before any visible work, so every
    /// later bound depends only on visible work and the declared maxima
    /// (ADR-0424 Amendment 6).
    fn charge_cascade_reserve(
        &mut self,
        reserve: CascadeIndexReserve,
    ) -> Result<(), CommandIndexError> {
        if reserve == CascadeIndexReserve::default() {
            return Ok(());
        }
        self.reserved = true;
        let positions = self
            .validation_positions
            .checked_add(reserve.generation_targets)
            .ok_or_else(CommandIndexError::internal_defect)?;
        let bytes = self
            .affected_current_semantic_bytes
            .checked_add(reserve.generation_bytes)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if reserve.deltas > MAX_INDEX_DELTAS
            || positions > MAX_INDEX_VALIDATION_POSITIONS
            || bytes > MAX_READ_SNAPSHOT_BYTES
        {
            return Err(CommandIndexError::resource_limit());
        }
        let work = reserve
            .deltas
            .checked_add(
                reserve
                    .generation_targets
                    .checked_mul(2)
                    .ok_or_else(CommandIndexError::internal_defect)?,
            )
            .ok_or_else(CommandIndexError::internal_defect)?;
        self.charge_work(work)?;
        self.charged_deltas = reserve.deltas;
        self.validation_positions = positions;
        self.affected_current_semantic_bytes = bytes;
        Ok(())
    }

    /// A passed bound: a resource-limit failure once a cascade reserve is charged,
    /// a broken static proof otherwise.
    const fn over_limit(&self) -> CommandIndexError {
        if self.reserved {
            CommandIndexError::resource_limit()
        } else {
            CommandIndexError::internal_defect()
        }
    }

    fn push_entry(&mut self, mutation: IndexEntryMutationV1) -> Result<(), CommandIndexError> {
        if self.entry_keys.contains(mutation.key())
            || self.entry_mutations.len() >= MAX_INDEX_DELTAS
        {
            return Err(CommandIndexError::internal_defect());
        }
        if !self.deriving_cascade {
            if self.charged_deltas >= MAX_INDEX_DELTAS {
                return Err(self.over_limit());
            }
            self.charge_work(1)?;
            self.charged_deltas += 1;
        }
        self.entry_keys.insert(mutation.key().clone());
        self.entry_mutations.push(mutation);
        Ok(())
    }

    fn insert_target(&mut self, target: PartitionIndexTarget) -> Result<(), CommandIndexError> {
        if self.affected_targets.contains(&target) {
            return Ok(());
        }
        if self.affected_targets.len() >= MAX_AFFECTED_INDEX_EPOCH_TARGETS {
            return Err(CommandIndexError::internal_defect());
        }
        if self.deriving_cascade {
            // Reserved at the declared maximum (ADR-0424 Amendment 6).
            self.affected_targets.insert(target);
            return Ok(());
        }
        let next_positions = self
            .validation_positions
            .checked_add(1)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if next_positions > MAX_INDEX_VALIDATION_POSITIONS {
            return Err(self.over_limit());
        }
        let observation_bytes = target
            .partition_key()
            .as_bytes()
            .len()
            .checked_add(INDEX_RANGE_TARGET_FIXED_BYTES_V1)
            .and_then(|bytes| bytes.checked_add(MAX_INDEX_EPOCH_POSITION_BYTES_V1))
            .ok_or_else(CommandIndexError::internal_defect)?;
        let next_bytes = self
            .affected_current_semantic_bytes
            .checked_add(observation_bytes)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if next_bytes > MAX_READ_SNAPSHOT_BYTES {
            return Err(self.over_limit());
        }
        self.charge_work(2)?;
        self.affected_targets.insert(target);
        self.validation_positions = next_positions;
        self.affected_current_semantic_bytes = next_bytes;
        Ok(())
    }

    fn insert_unique(&mut self, target: UniqueIndexTarget) -> Result<(), CommandIndexError> {
        if self.unique_targets.len() >= MAX_AFFECTED_INDEX_EPOCH_TARGETS
            || self.unique_targets.contains(&target)
        {
            return Err(CommandIndexError::internal_defect());
        }
        // Two distinct entities in one command writing the same unique value
        // share `target.prefix()` with distinct `expected_entry()` keys (F-72).
        // Record the collision so `read_affected_epoch_current` rejects cleanly
        // with `UniqueConflict` instead of writing duplicate unique rows.
        if !self.unique_prefixes.insert(target.prefix().clone()) {
            self.intra_command_unique_conflict = true;
            return Ok(());
        }
        let next_positions = self
            .validation_positions
            .checked_add(1)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if next_positions > MAX_INDEX_VALIDATION_POSITIONS {
            return Err(self.over_limit());
        }
        let observation_bytes = target
            .prefix()
            .prefix()
            .as_bytes()
            .len()
            .checked_add(target.expected_entry().as_bytes().len())
            .and_then(|bytes| bytes.checked_add(13))
            .ok_or_else(CommandIndexError::internal_defect)?;
        let next_bytes = self
            .affected_current_semantic_bytes
            .checked_add(observation_bytes)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if next_bytes > MAX_READ_SNAPSHOT_BYTES {
            return Err(self.over_limit());
        }
        self.charge_work(1)?;
        self.unique_targets.insert(target);
        self.validation_positions = next_positions;
        self.affected_current_semantic_bytes = next_bytes;
        Ok(())
    }

    fn charge_work(&mut self, units: usize) -> Result<(), CommandIndexError> {
        let next = self
            .index_work_units
            .checked_add(units)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if next > MAX_INDEX_WORK_UNITS {
            return Err(self.over_limit());
        }
        self.index_work_units = next;
        Ok(())
    }

    fn finish(mut self) -> Result<DerivedCommandIndexes, CommandIndexError> {
        self.entry_mutations
            .sort_unstable_by(|left, right| left.key().as_bytes().cmp(right.key().as_bytes()));
        if self
            .entry_mutations
            .windows(2)
            .any(|pair| pair[0].key().as_bytes() >= pair[1].key().as_bytes())
        {
            return Err(CommandIndexError::internal_defect());
        }
        let affected_targets = AffectedIndexEpochTargets::with_unique(
            self.affected_targets.into_iter().collect(),
            self.unique_targets.into_iter().collect(),
        )
        .map_err(|_| CommandIndexError::internal_defect())?;
        Ok(DerivedCommandIndexes {
            entry_mutations: self.entry_mutations,
            affected_targets,
            intra_command_unique_conflict: self.intra_command_unique_conflict,
        })
    }
}

// WP-606 per-version index-derivation audit gate.
//
// This whitelist is a fail-closed audit boundary in the commit coordinator:
// a grammar/IR pair is admitted only after a recorded audit of what the era
// changed and why `derive_grammar_v1_indexes` remains exact for it. Every
// admission below names its audit note and the evidence test that proves it.
// A NEW contract-ir era must NOT be added here without repeating this
// ceremony; the exhaustive boundary pin
// (`index_derivation_admits_exactly_the_audited_identity_pairs`) refuses
// anything beyond the audited set.
//
// Provenance (WP-606 git archaeology): V1..V6 were admitted incrementally
// with their version bumps (V5 `c2f78f77`, V6 `2ecea31c`). V7..V10 were
// introduced in contract-ir WITHOUT extending this gate — a silent gap, no
// deferred record existed — which sealed every mutating command on a V7+
// bundle (WP-598 escalation). Commit `44e4afa0` then extended the gate
// V7..V10 in one step with no per-version audit, outside its package's
// declared paths. WP-606 is the retroactive discharge of both: the notes and
// evidence tests below are the audit that earns each admission.
//
// Per-version audit notes (each references its evidence test in this file's
// test module unless stated otherwise):
//
// (V1..V6): the originally audited eras — base grammar, workflows/service
//   values (V2), fenced leases (V3), row policies (V4; evidence
//   `row_policy_ir_v4_preserves_ordinary_index_derivation`), bounded
//   collection commands and checked deletes (V5), the distinct
//   indexed-restrict delete outcome (V6). Vector-field specs require IR V6
//   (`SchemaIr::requires_ir_v6`) and therefore sit inside this audited set;
//   vector-typed fields are not index-key components, so they never enter
//   `index_values`. Delete-capable grammar starts at V5
//   (`CommandPlan::requires_ir_v5` — delete bindings), so ADR-0107's
//   delete-aware entry derivation (the `BindingMode::Delete` arm below,
//   emitting `IndexEntryMutationV1::Delete` per index) applies to every
//   admitted era from V5 on; V7+ deletes are pinned by
//   `secret_classified_v8_delete_derives_the_exact_old_index_keys`.
//
// (V7, V7) — current-row event policy anchors (ADR-0116). The era adds an
//   optional per-event `policy_anchor` in the EVENT schema and nothing else.
//   Derivation is correct because this function consumes only entity
//   schemas: `entity.indexes()`, `schema.unique_keys()`, and mutation
//   post-images; event schemas (and their anchors) have no path into
//   `index_values`, entry encoding, or affected-target derivation. Anchors
//   are consumed by the event policy machinery, never at index-derivation
//   time. Evidence: `event_policy_anchor_v7_leaves_index_derivation_exact`
//   (an anchored-event V7 bundle whose mutating command with an anchored
//   emit derives exactly the entity-index entries and nothing more).
//
// (V8, V8) — contextual secret field classification (ADR-0118). The era adds
//   schema-level secret classification and display-surface redaction.
//   ADR-0118 §3 explicitly keeps index participation working without read
//   visibility, and §4 keeps durable storage full-fidelity: stored index
//   entries are at-rest artifacts, not display surfaces, so derivation MUST
//   carry the exact classified bytes — and does, because classification is
//   schema metadata, not a value wrapper; `CanonicalValue` has no secret
//   variant for derivation to mishandle. Failure paths cannot echo entry
//   bytes (`CommandIndexError` debug-renders as `[REDACTED]`). Evidence:
//   `secret_classified_v8_index_entries_carry_exact_bytes_without_wrappers`
//   (byte-identical entry keys against the unclassified twin contract) and
//   `secret_classified_v8_delete_derives_the_exact_old_index_keys` (ADR-0107
//   delete format on a V8 bundle).
//
// (V9, V9) — compiler-owned workflow initialization (ADR-0119 prerequisites;
//   workflow initial states and self-transitions,
//   `WorkflowSchema::requires_ir_v9`). The era changes workflow schemas and
//   creation initialization; entity/index schemas and key codecs are
//   untouched. Compiler-initialized state values arrive in mutation
//   post-images exactly like `set` fields, so derivation reads them through
//   the same `index_values` path. Evidence:
//   `workflow_initialized_v9_create_derives_entries_including_initial_state`
//   (unit level, initial state flowing into an index key) and — coordinator
//   level, the WP-598 acceptance contract — the two un-ignored race
//   schedules in tests/command_semantics/command_concurrency.rs plus the
//   live zero-mutation pin
//   `framework_profile_declared_refusal_commits_terminally_on_the_v9_bundle`.
//
// (V10, V10) — the operator-only reimport invocation class (ADR-0119). The
//   era adds `CommandPlan::invocation_class`; entity/index schemas are
//   untouched, so ordinary application commands on a V10 bundle derive
//   exactly as on V9 (evidence:
//   `reimport_era_v10_application_commands_derive_ordinarily`). Reimport
//   commands deliberately COMMIT through ordinary commit semantics
//   (ADR-0119: the coordinator remains the only sequencer), but they cannot
//   REACH ordinary derivation through the application path: IR validation
//   forces server-derived idempotency and a create-only collection shape
//   (`validate_reimport_shape`), `CommandExecutionPreparation::new` refuses
//   any plan without caller-declared idempotency
//   (tests/command_preparation.rs
//   `reimport_authority_and_server_identity_cannot_enter_the_ordinary_constructor`,
//   `ordinary_command_authority_cannot_invoke_a_hidden_reimport_plan`,
//   `application_authority_cannot_route_a_reimport_plan_through_ordinary_preparation`),
//   and
//   the service layer never resolves reimport plans for application calls
//   (riffdb-service architecture pin on the `!plan.is_reimport()` filter).
//   The V10 evidence test additionally pins the reimport plan's structural
//   guarantees (Reimport class, no idempotency input, create-only bindings)
//   at this crate's boundary.
//
// (V11, V11) — explicit secret disclosure declarations (ADR-0118 Amendment
//   1 / WP-600). `SecretRevealSpecV1` is checked plan metadata over expression
//   and destination IDs already present in V10; it does not add, remove, or
//   reinterpret bindings, set instructions, event constructions, entity
//   schemas, index schemas, or mutation positions. Index derivation therefore
//   remains byte-for-byte the V10 algorithm. The exhaustive boundary test and
//   `secret_reveal_era_v11_application_commands_derive_ordinarily` fixture
//   jointly prevent admission without this local audit.
//
// (V12, V12) — optional vector ANN schema metadata (ADR-0091 / WP-594).
//   `VectorAnnSpecV1` carries only a per-organization routing threshold and
//   recall target for the derived projection plane. It changes no entity or
//   index schema, binding, instruction, mutation position, or key codec.
//   Authoritative index derivation is therefore byte-identical to V11. The
//   boundary test and `vector_ann_era_v12_application_commands_derive_ordinarily`
//   pin that conclusion locally rather than admitting the version broadly.
//
// (V14, V14) — explicit covering-index metadata (ADR-0133 / WP-654).
//   Unlike the intervening metadata-only versions, V14 deliberately changes
//   index values: it derives the exact covered record from the same
//   transaction-current entity post-image that owns the index key. A
//   covered-only change replaces the entry and advances the existing index
//   generation even when the key is unchanged. The V14 tests below pin that
//   new production rule while every V1-V13 index retains the canonical empty
//   covered record.
//
// (V15, V15) — authoritative production embedding writes (ADR-0136 / WP-596).
//   `SetEmbedding` assigns the declared vector field in the same entity
//   post-image consumed by this derivation, while carrying model identity and
//   version in a separately validated evidence intent. Vector fields cannot
//   participate in ordinary index key or cover schemas, so V15 changes no
//   index key/value codec and introduces no hidden index mutation. The
//   transaction-current evidence read and evidence transition are derived by
//   the adjacent vector-evidence stage, not trusted from the runtime intent.
//   Evidence: `production_embedding_v15_preserves_ordinary_index_derivation`
//   compiles and executes a real V15 mutation, pins its atomic evidence
//   intent, and derives exactly the ordinary scalar index transition.
// (V16, V16) — aggregate collection-byte proof (ADR-0147 / WP-679).
// - The successor changes command input admission metadata only. Index keys,
//   cover values, post-images, and transaction-current derivation are the
//   existing typed values after the service/runtime have enforced the sealed
//   aggregate ceiling.
// - The commit path neither observes nor recomputes caller byte budgets and
//   does not split, truncate, or otherwise reinterpret the atomic command.
//
// (V20, V20) — tokenized text-search declarations (ADR-0173 / WP-729).
// - `TextIndexSpecV1` is schema metadata for a rebuildable derived provider.
//   It adds no ordinary `IndexSchema`, binding, instruction, mutation, cover,
//   key codec, or authoritative write. Command index derivation is therefore
//   byte-identical to V19.
// - Evidence: `tokenized_text_v20_preserves_authoritative_index_derivation`
//   compiles a real V20 entity whose command also writes ordinary indexes and
//   proves those exact authoritative entries remain derivable.
//
// (V21, V21) — long-pattern declarations (ADR-0174 / WP-737).
// - `LongPatternSpecV1` likewise configures a rebuildable provider and does
//   not participate in the authoritative index catalog consumed here. The
//   command's ordinary index keys, covers, and epoch targets are unchanged.
// - Evidence: `long_pattern_v21_preserves_authoritative_index_derivation`
//   exercises a real V21 mutation and pins the same ordinary entry set.
//
// (V23, V23) — high-cardinality atomic collections (ADR-0177 / WP-745).
// - V23 changes only the compiler-proved maximum collection expansion and
//   complete mutation-instance accounting. It adds no index schema, key or
//   cover encoding, binding mode, or index derivation rule.
// - Existing index-delta, affected-prefix, validation-position, work, read-
//   state, and graph-byte ceilings remain authoritative. The 1,000-element
//   real-redb acceptance uses an unindexed child and proves that V23 reaches
//   this audited derivation path without inventing hidden index work.
const fn index_derivation_version_supported(grammar: u32, ir: u32) -> bool {
    matches!(
        (grammar, ir),
        (GRAMMAR_VERSION_V1, EXECUTABLE_IR_VERSION_V1)
            | (GRAMMAR_VERSION_V2, EXECUTABLE_IR_VERSION_V2)
            | (GRAMMAR_VERSION_V3, EXECUTABLE_IR_VERSION_V3)
            | (GRAMMAR_VERSION_V4, EXECUTABLE_IR_VERSION_V4)
            | (GRAMMAR_VERSION_V5, EXECUTABLE_IR_VERSION_V5)
            | (GRAMMAR_VERSION_V6, EXECUTABLE_IR_VERSION_V6)
            | (GRAMMAR_VERSION_V7, EXECUTABLE_IR_VERSION_V7)
            | (GRAMMAR_VERSION_V8, EXECUTABLE_IR_VERSION_V8)
            | (GRAMMAR_VERSION_V9, EXECUTABLE_IR_VERSION_V9)
            | (GRAMMAR_VERSION_V10, EXECUTABLE_IR_VERSION_V10)
            | (GRAMMAR_VERSION_V11, EXECUTABLE_IR_VERSION_V11)
            | (GRAMMAR_VERSION_V12, EXECUTABLE_IR_VERSION_V12)
            | (GRAMMAR_VERSION_V13, EXECUTABLE_IR_VERSION_V13)
            | (GRAMMAR_VERSION_V14, EXECUTABLE_IR_VERSION_V14)
            | (GRAMMAR_VERSION_V15, EXECUTABLE_IR_VERSION_V15)
            | (GRAMMAR_VERSION_V16, EXECUTABLE_IR_VERSION_V16)
            | (GRAMMAR_VERSION_V17, EXECUTABLE_IR_VERSION_V17)
            | (GRAMMAR_VERSION_V18, EXECUTABLE_IR_VERSION_V18)
            | (GRAMMAR_VERSION_V19, EXECUTABLE_IR_VERSION_V19)
            | (GRAMMAR_VERSION_V20, EXECUTABLE_IR_VERSION_V20)
            | (GRAMMAR_VERSION_V21, EXECUTABLE_IR_VERSION_V21)
            | (GRAMMAR_VERSION_V22, EXECUTABLE_IR_VERSION_V22)
            | (GRAMMAR_VERSION_V23, EXECUTABLE_IR_VERSION_V23)
            | (GRAMMAR_VERSION_V24, EXECUTABLE_IR_VERSION_V24)
            | (GRAMMAR_VERSION_V25, EXECUTABLE_IR_VERSION_V25)
            | (GRAMMAR_VERSION_V26, EXECUTABLE_IR_VERSION_V26)
            | (GRAMMAR_VERSION_V27, EXECUTABLE_IR_VERSION_V27)
            | (GRAMMAR_VERSION_V28, EXECUTABLE_IR_VERSION_V28)
    )
}

fn derive_grammar_v1_indexes(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
    evaluated: &EvaluatedCommand,
    current: &TransactionCurrentState,
    mutation_positions: &[Option<usize>],
    command_partition: &PartitionKey,
) -> Result<DerivedCommandIndexes, CommandIndexError> {
    let executing_bundle = resolved.bundle().bundle();
    let active_validated = resolved.active_bundle();
    let bundle = active_validated.bundle();
    let plan = resolved.plan();
    let request = evaluated.validation_request();
    if !index_derivation_version_supported(
        executing_bundle.grammar_version(),
        executing_bundle.ir_version(),
    ) || !index_derivation_version_supported(bundle.grammar_version(), bundle.ir_version())
        || plan.execution_class() != ExecutionClass::IdempotentMutation
        || resolved.reference() != evaluated.plan()
        || request.plan() != evaluated.plan()
        || evaluated.mutations().is_empty()
        || facts.binding_entity_keys().len() != request.binding_targets().len()
        || facts.binding_entity_keys().len() != current.bindings().len()
        || facts.binding_entity_keys().len() != mutation_positions.len()
        || facts.root_validation_entity_keys().len() != request.root_validation_targets().len()
        || facts.root_validation_entity_keys().len() != current.root_validations().len()
    {
        return Err(CommandIndexError::internal_defect());
    }
    for (slot, (((plan_index, key), target), observation)) in facts
        .root_validation_plan_indices()
        .iter()
        .zip(facts.root_validation_entity_keys())
        .zip(request.root_validation_targets())
        .zip(current.root_validations())
        .enumerate()
    {
        let read = plan
            .root_validation_reads()
            .get(*plan_index as usize)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if facts.root_validation_element_ordinals().get(slot).is_none()
            || read.entity_type() != target.entity_type_id()
            || target.key() != key
            || observation.target() != target
        {
            return Err(CommandIndexError::internal_defect());
        }
    }

    // A cascade's children are charged at its declared maximum, in place of
    // those discovered (ADR-0424 Amendment 6).
    let reserve = if request.cascade_reserve() == 0 {
        CascadeIndexReserve::default()
    } else {
        cascade_index_reserve(resolved, facts, command_partition)?
    };
    if reserve.targets != request.cascade_reserve() {
        return Err(CommandIndexError::internal_defect());
    }
    let cascade_positions = if reserve.targets == 0 {
        request.cascade_targets().len()
    } else {
        reserve.targets
    };
    let mut builder = IndexDerivationBuilder::new(
        request
            .binding_targets()
            .len()
            .checked_add(cascade_positions)
            .ok_or_else(CommandIndexError::internal_defect)?,
        request.root_validation_targets().len(),
        request.range_targets().len(),
    )?;
    builder.charge_cascade_reserve(reserve)?;
    let schema_binding = resolved.active_schema_binding();
    for (binding_position, plan_index) in facts.binding_plan_indices().iter().enumerate() {
        let Some(mutation_position) = mutation_positions[binding_position] else {
            continue;
        };
        let binding = plan
            .bindings()
            .get(*plan_index as usize)
            .ok_or_else(CommandIndexError::internal_defect)?;
        let mutation = &evaluated.mutations()[mutation_position];
        let entity = bundle
            .schema()
            .entity(binding.entity_type())
            .ok_or_else(CommandIndexError::internal_defect)?;
        if binding.key_schema() != entity.primary_key() {
            return Err(CommandIndexError::internal_defect());
        }
        // ADR-0170: this binding's aggregate, which may not be the command's.
        let owner_partition = owning_partition_key(
            bundle.schema(),
            command_partition,
            bundle
                .schema()
                .aggregate_for_entity(entity.id())
                .ok_or_else(CommandIndexError::internal_defect)?,
        )?;
        let command_partition = &owner_partition;

        let normalized_current = match (
            &current.bindings()[binding_position],
            resolved.forward_shim(),
        ) {
            (EntityObservation::Present(record), Some(shim)) => Some(
                shim.normalize_stored_record_to_active(active_validated, record)
                    .map_err(|_| CommandIndexError::internal_defect())?,
            ),
            _ => None,
        };
        let current_record = match (
            binding.mode(),
            &current.bindings()[binding_position],
            normalized_current.as_ref(),
        ) {
            (BindingMode::Create, EntityObservation::Absent(_), _) => None,
            (BindingMode::InitOrMutate, EntityObservation::Absent(_), _) => None,
            (
                BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
                EntityObservation::Present(_),
                Some(normalized),
            ) => Some(normalized.fields()),
            (
                BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize,
                EntityObservation::Present(record),
                None,
            ) => Some(record.fields()),
            (BindingMode::ObserveOrInitialize, EntityObservation::Absent(_), _) => None,
            (
                BindingMode::Mutate | BindingMode::Delete,
                EntityObservation::Present(_),
                Some(normalized),
            ) => Some(normalized.fields()),
            (
                BindingMode::Mutate | BindingMode::Delete,
                EntityObservation::Present(record),
                None,
            ) => Some(record.fields()),
            (
                BindingMode::Read | BindingMode::Create | BindingMode::Mutate | BindingMode::Delete,
                _,
                _,
            ) => {
                return Err(CommandIndexError::internal_defect());
            }
        };
        for index in entity.indexes() {
            if binding.mode() == BindingMode::Delete {
                let old_values = index_values(
                    index,
                    current_record.ok_or_else(CommandIndexError::internal_defect)?,
                )?;
                let old_key = index
                    .key_schema()
                    .encode_index(&old_values, mutation.target().key().clone())
                    .map_err(|_| CommandIndexError::internal_defect())?;
                builder.push_entry(IndexEntryMutationV1::Delete(old_key))?;
                insert_generation(index, &old_values, command_partition, &mut builder)?;
                continue;
            }
            let is_unique = active_validated.is_unique_index(index.id());
            let index_layout_epoch = active_validated
                .index_layout_epoch(index.id())
                .ok_or_else(CommandIndexError::internal_defect)?;
            let index_schema_binding = riffdb_storage_api::DurableIndexSchemaBindingV1::new(
                schema_binding.lineage().clone(),
                entity.id(),
                index.id(),
                riffdb_storage_api::IndexLayoutEpoch::new(index_layout_epoch),
            );
            let new_values = index_values(index, mutation.post_image().fields())?;
            let new_covered = covered_values(index, mutation.post_image().fields())?;
            let new_key = index
                .key_schema()
                .encode_index(&new_values, mutation.target().key().clone())
                .map_err(|_| CommandIndexError::internal_defect())?;
            match current_record {
                None => {
                    if is_unique {
                        insert_unique_target(
                            index,
                            &new_values,
                            command_partition,
                            new_key.clone(),
                            &mut builder,
                        )?;
                    }
                    builder.push_entry(IndexEntryMutationV1::Put(
                        StoredIndexEntryV2::new(
                            new_key,
                            index_schema_binding,
                            new_covered,
                            command_partition.clone(),
                        )
                        .map_err(|_| CommandIndexError::internal_defect())?,
                    ))?;
                    insert_generation(index, &new_values, command_partition, &mut builder)?;
                }
                Some(record) => {
                    let old_values = index_values(index, record)?;
                    let old_key = index
                        .key_schema()
                        .encode_index(&old_values, mutation.target().key().clone())
                        .map_err(|_| CommandIndexError::internal_defect())?;
                    let old_covered = covered_values(index, record)?;
                    if old_key == new_key && old_covered == new_covered {
                        continue;
                    }
                    if is_unique {
                        insert_unique_target(
                            index,
                            &new_values,
                            command_partition,
                            new_key.clone(),
                            &mut builder,
                        )?;
                    }
                    if old_key != new_key {
                        builder.push_entry(IndexEntryMutationV1::Delete(old_key))?;
                    }
                    builder.push_entry(IndexEntryMutationV1::Put(
                        StoredIndexEntryV2::new(
                            new_key,
                            index_schema_binding,
                            new_covered,
                            command_partition.clone(),
                        )
                        .map_err(|_| CommandIndexError::internal_defect())?,
                    ))?;
                    insert_generation(index, &old_values, command_partition, &mut builder)?;
                    insert_generation(index, &new_values, command_partition, &mut builder)?;
                }
            }
        }
    }
    builder.deriving_cascade = builder.reserved;
    for (key, generation, _) in
        cascade_predecessor_index_deletes(resolved, evaluated, current, command_partition)?
    {
        builder.push_entry(IndexEntryMutationV1::Delete(key))?;
        builder.insert_target(generation)?;
    }
    builder.finish()
}

/// The partition key an index entry is stored under: its **owning aggregate's**,
/// not necessarily the command's.
///
/// ADR-0170 admits a command whose bindings span two aggregates on one
/// partition route. A partition key is namespaced by its aggregate, and startup
/// validation resolves an index entry's expected namespace from the index
/// owner's aggregate (`validate_persisted_key`'s `PartitionIndex` arm), so an
/// entry for a binding outside the command's locality aggregate has to carry
/// that aggregate's key. Using the command's key for everything wrote state
/// that the next startup refused to open.
///
/// The route *values* are identical by construction — the compiler refuses a
/// command whose bindings derive different partition routes — so this decodes
/// the command's key under its own aggregate's schema and re-encodes the same
/// values under the owner's. For a single-aggregate command the owner is the
/// command's aggregate and the key is returned unchanged, so nothing about an
/// existing contract's durable bytes moves.
pub(super) fn owning_partition_key(
    schema: &SchemaIr,
    command_partition: &PartitionKey,
    owner: &AggregateSchema,
) -> Result<PartitionKey, CommandIndexError> {
    schema
        .rebind_partition_key(command_partition, owner.id())
        .ok_or_else(CommandIndexError::internal_defect)
}

fn insert_unique_target(
    index: &IndexSchema,
    values: &[CanonicalValue],
    command_partition: &PartitionKey,
    expected_entry: IndexEntryKey,
    builder: &mut IndexDerivationBuilder,
) -> Result<(), CommandIndexError> {
    let prefix = index
        .key_schema()
        .encode_index_prefix(values)
        .map_err(|_| CommandIndexError::internal_defect())?;
    let mut storage_prefix = IndexRangePrefixBuilder::new(index.id());
    for (component, value) in index.key_schema().components().iter().zip(values) {
        push_storage_prefix_component(&mut storage_prefix, component.codec(), value)?;
    }
    let storage = storage_prefix.finish();
    if storage.as_bytes() != prefix.as_bytes() {
        return Err(CommandIndexError::internal_defect());
    }
    builder.insert_unique(
        UniqueIndexTarget::new(
            IndexRangeTarget::new(command_partition.clone(), storage),
            expected_entry,
        )
        .map_err(|_| CommandIndexError::internal_defect())?,
    )
}

fn index_values(
    index: &IndexSchema,
    record: &CanonicalRecord,
) -> Result<Vec<CanonicalValue>, CommandIndexError> {
    riffdb_contract_ir::encode_operational_index_values_v1(index, record)
        .map_err(|_| CommandIndexError::internal_defect())
}

fn covered_values(
    index: &IndexSchema,
    record: &CanonicalRecord,
) -> Result<CanonicalRecord, CommandIndexError> {
    riffdb_contract_ir::encode_operational_index_cover_v1(index, record)
        .map_err(|_| CommandIndexError::internal_defect())
}

/// Every cascade predecessor's index deletes, each with the index-epoch
/// target it advances and the predecessor it deletes, in cascade target
/// order.
fn cascade_predecessor_index_deletes<'a>(
    resolved: &ResolvedExecutablePlan,
    evaluated: &'a EvaluatedCommand,
    current: &TransactionCurrentState,
    command_partition: &PartitionKey,
) -> Result<Vec<(IndexEntryKey, PartitionIndexTarget, &'a EntityTarget)>, CommandIndexError> {
    let active_validated = resolved.active_bundle();
    let bundle = active_validated.bundle();
    let mut deletes = Vec::new();
    for (target, observation) in evaluated
        .validation_request()
        .cascade_targets()
        .iter()
        .zip(current.cascade_predecessors())
    {
        let EntityObservation::Present(record) = observation else {
            return Err(CommandIndexError::internal_defect());
        };
        let mutation = evaluated
            .mutations()
            .iter()
            .find(|mutation| mutation.target() == target)
            .ok_or_else(CommandIndexError::internal_defect)?;
        if !mutation.is_delete() {
            return Err(CommandIndexError::internal_defect());
        }
        let entity = bundle
            .schema()
            .entity(target.entity_type_id())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let normalized_cascade = match resolved.forward_shim() {
            Some(shim) => Some(
                shim.normalize_stored_record_to_active(active_validated, record)
                    .map_err(|_| CommandIndexError::internal_defect())?,
            ),
            None => None,
        };
        let cascade_fields = normalized_cascade
            .as_ref()
            .map_or_else(|| record.fields(), StoredEntityRecordV1::fields);
        let owner_aggregate = bundle
            .schema()
            .aggregate_for_entity(entity.id())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let owner_partition =
            owning_partition_key(bundle.schema(), command_partition, owner_aggregate)?;
        for index in entity.indexes() {
            let old_values = index_values(index, cascade_fields)?;
            let old_key = index
                .key_schema()
                .encode_index(&old_values, target.key().clone())
                .map_err(|_| CommandIndexError::internal_defect())?;
            deletes.push((
                old_key,
                generation_target(index, &old_values, &owner_partition)?,
                target,
            ));
        }
    }
    Ok(deletes)
}

/// The cascade children a command's delete bindings may stage, reserved at
/// each relationship's declared maximum from the plan, the schema and the
/// submitted roots alone (ADR-0424 Amendment 7).
fn cascade_write_reserve(
    resolved: &ResolvedExecutablePlan,
    facts: &riffdb_invariant::CommandTargetFacts,
    command_partition: &PartitionKey,
) -> Result<Vec<CascadeDeleteReserveV1>, CommandIndexError> {
    let schema = resolved.active_bundle().bundle().schema();
    let mut reserve = Vec::new();
    for (limit, child, partition) in cascade_relationships(resolved, facts, command_partition)? {
        let child = schema
            .entity(child.id())
            .ok_or_else(CommandIndexError::internal_defect)?;
        let vector_fields = schema
            .vector_production_specs()
            .iter()
            .filter(|spec| spec.entity() == child.id())
            .map(|spec| spec.field())
            .collect();
        reserve.push(CascadeDeleteReserveV1::new(
            limit,
            child.id(),
            child.primary_key().maximum_encoded_bytes(),
            child
                .indexes()
                .iter()
                .map(|index| index.key_schema().maximum_encoded_bytes())
                .collect(),
            child
                .indexes()
                .iter()
                .map(|index| PartitionIndexTarget::new(partition.clone(), index.id()))
                .collect(),
            vector_fields,
            partition.clone(),
        ));
    }
    Ok(reserve)
}

fn generation_target(
    index: &IndexSchema,
    values: &[CanonicalValue],
    partition: &PartitionKey,
) -> Result<PartitionIndexTarget, CommandIndexError> {
    if values.len() != index.key_schema().components().len() {
        return Err(CommandIndexError::internal_defect());
    }
    let mut storage_prefix = IndexRangePrefixBuilder::new(index.id());
    for (component, value) in index.key_schema().components().iter().zip(values) {
        push_storage_prefix_component(&mut storage_prefix, component.codec(), value)?;
    }
    let ir_prefix = index
        .key_schema()
        .encode_index_prefix(values)
        .map_err(|_| CommandIndexError::internal_defect())?;
    let storage = storage_prefix.finish();
    if storage.index_id() != ir_prefix.index_id() || storage.as_bytes() != ir_prefix.as_bytes() {
        return Err(CommandIndexError::internal_defect());
    }
    Ok(PartitionIndexTarget::new(partition.clone(), index.id()))
}

fn insert_generation(
    index: &IndexSchema,
    values: &[CanonicalValue],
    partition: &PartitionKey,
    builder: &mut IndexDerivationBuilder,
) -> Result<(), CommandIndexError> {
    builder.insert_target(generation_target(index, values, partition)?)
}

fn push_storage_prefix_component(
    builder: &mut IndexRangePrefixBuilder,
    codec: riffdb_contract_ir::KeyComponentCodecV1,
    value: &CanonicalValue,
) -> Result<(), CommandIndexError> {
    if codec == riffdb_contract_ir::KeyComponentCodecV1::OrderedBytes {
        let CanonicalValue::Bytes(value) = value else {
            return Err(CommandIndexError::internal_defect());
        };
        return builder
            .push_ordered_bytes(value.as_bytes())
            .map(|_| ())
            .map_err(|_| CommandIndexError::internal_defect());
    }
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
        | CanonicalValue::Vector(_) => return Err(CommandIndexError::internal_defect()),
    };
    result
        .map(|_| ())
        .map_err(|_| CommandIndexError::internal_defect())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use riffdb_catalog::ValidatedContractBundle;
    use riffdb_contract_compiler::compile_contract_source;
    use riffdb_contract_ir::{EntitySchema, RecordSchema};
    use riffdb_invariant::derive_input_command_facts;
    use riffdb_runtime::{ExecutionResult, TransactionContext, execute_command};
    use riffdb_storage_api::{
        CommandWriteClassBreakdownV1, DurableCodecErrorKind, DurableKeySchemaBindingV1,
        EntityTarget, EvaluationBudget, ExecutablePlanRef, IdempotencyIdentity,
        IdempotencyKeyDigest, MAX_STAGED_WRITE_BYTES, PreEvaluationCommitContext, ReadSnapshot,
        SnapshotRequest, StoredAdmittedProvenanceClaimsV1, StoredEntityRecordV1,
        StoredPendingAdmissionV1,
    };
    use riffdb_types::{
        ActorId, ActorKind, AdmittedActorContext, AggregateTypeId, CanonicalInputHash,
        CanonicalList, CanonicalValue, CanonicalVector, DatabaseId, Date, DigestKeyId,
        EntityVersion, Environment, FieldId, IndexEntryKeyBuilder, IndexId, LogicalTime,
        MAX_CANONICAL_DOCUMENT_BYTES, PartitionKeyBuilder, ProvenanceId, RequestId, TenantScope,
        Timestamp, hash_partition_key,
    };

    use super::*;

    // WP-606/WP-594 boundary pin. A synthetic version tuple is not constructible
    // through any public path — `ContractIrBundle` construction validates the
    // version tuple against the same closed list — so the boundary is pinned
    // exhaustively on the audit gate itself: the supported set is EXACTLY the
    // identity pairs of the audited eras. Admitting a new era must flip this
    // test deliberately, alongside a fresh per-version audit note above the
    // gate.
    #[test]
    fn index_derivation_admits_exactly_the_audited_identity_pairs() {
        for grammar in 0..=GRAMMAR_VERSION_V28 + 1 {
            for ir in 0..=EXECUTABLE_IR_VERSION_V28 + 1 {
                let audited_identity_pair =
                    grammar == ir && (GRAMMAR_VERSION_V1..=GRAMMAR_VERSION_V28).contains(&grammar);
                assert_eq!(
                    index_derivation_version_supported(grammar, ir),
                    audited_identity_pair,
                    "gate must admit exactly the audited identity pairs; \
                     diverged at ({grammar}, {ir})"
                );
            }
        }
    }

    const INDEXED_SOURCE: &str = r#"
contract IndexedRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    return Created { row: row }
  }
  command ChangeRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    mutate Row(id) as row else Missing {}
    require nonnegative: row.score >= 0 else NegativeScore {}
    overwrite row.tenant = tenant
    overwrite row.category = category
    overwrite row.score = score
    return Changed { row: row }
  }
}
"#;

    const COVERED_INDEXED_SOURCE: &str = r#"
contract IndexedRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field score: i64
    index by_tenant_category (tenant, category) cover (score)
    index by_score (score)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    return Created { row: row }
  }
  command ChangeRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    mutate Row(id) as row else Missing {}
    require nonnegative: row.score >= 0 else NegativeScore {}
    overwrite row.tenant = tenant
    overwrite row.category = category
    overwrite row.score = score
    return Changed { row: row }
  }
}
"#;

    const ROW_POLICY_INDEXED_SOURCE: &str = r#"
contract PolicyIndexedRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  row policy RowAccess on Row {
    allow read when tenant == principal.id
    allow create when tenant == principal.id
    allow update when tenant == principal.id
    allow delete when tenant == principal.id
  }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    return Created { row: row }
  }
}
"#;

    const SCALAR_SOURCE: &str = r#"
contract ScalarPrefixes version 1 {
  enum State { Ready, Stopped }
  entity Scalar {
    key (id: uuid)
    field flag: bool
    field unsigned: u64
    field signed: i64
    field at: timestamp
    field day: date
    field status: State
    field other_id: uuid
    field blob: bytes<16>
    field text: string<16>
    index by_all (flag, unsigned, signed, at, day, status, other_id, blob, text)
  }
  aggregate Scalars {
    root Scalar
    partition_by id
    conflict_key (id)
  }
}
"#;

    const OPERATIONAL_INDEX_SOURCE: &str = r#"
contract OperationalIndexes version 1 {
  entity Document {
    key (id: uuid)
    field deleted_at: optional<timestamp>
    field title: string<32>
    index by_deleted (deleted_at, id) presence(deleted_at)
    index by_title (title, id) text_key(title, binary_utf8_v1)
  }
}
"#;

    const RESTRICT_DELETE_SOURCE: &str = r#"
contract DeleteRestrict version 1 {
  entity Parent {
    key (tenant_id: uuid, parent_id: uuid)
    delete_policy restrict Child.by_parent
  }
  entity Child {
    key (tenant_id: uuid, parent_id: uuid, child_id: uuid)
    index by_parent (tenant_id, parent_id)
    reference parent (tenant_id, parent_id) -> Parent(tenant_id, parent_id)
  }
  aggregate Owned {
    root Parent
    child Child
    partition_by tenant_id
    conflict_key (tenant_id)
  }
  bulk command DeleteParents {
    input request_id: uuid
    input tenant_id: uuid
    input parent_ids: list<uuid, 1..8>
    idempotency_key request_id
    for parent_id in parent_ids {
      delete Parent(tenant_id, parent_id) as parent else Missing {} restrict Referenced {}
    }
    return Deleted {}
  }
}
"#;

    struct Fixture {
        resolved: ResolvedExecutablePlan,
        input: CanonicalRecord,
        evaluated: EvaluatedCommand,
        intent: CommitIntent,
        current: TransactionCurrentState,
        partition: PartitionKey,
    }

    fn uuid_bytes(fill: u8) -> [u8; 16] {
        let mut bytes = [fill; 16];
        bytes[6] = 0x70 | (fill & 0x0f);
        bytes[8] = 0x80 | (fill & 0x3f);
        bytes
    }

    fn fixture(
        command_name: &str,
        request_key: &str,
        next: ([u8; 16], &str, i64),
        old: Option<([u8; 16], &str, i64)>,
    ) -> Fixture {
        fixture_from_source(INDEXED_SOURCE, command_name, request_key, next, old)
    }

    fn fixture_from_source(
        source: &str,
        command_name: &str,
        request_key: &str,
        next: ([u8; 16], &str, i64),
        old: Option<([u8; 16], &str, i64)>,
    ) -> Fixture {
        let compiled = compile_contract_source(source).expect("indexed source compiles");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("indexed bundle validates");
        let plan = bundle
            .bundle()
            .commands()
            .iter()
            .find(|candidate| candidate.name() == command_name)
            .expect("fixture command");
        let reference = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let input = named_record(
            plan.input().record(),
            &[
                ("request_key", string(request_key)),
                ("id", CanonicalValue::Uuid([0x11; 16])),
                ("tenant", CanonicalValue::Uuid(next.0)),
                ("category", string(next.1)),
                ("score", CanonicalValue::I64(next.2)),
            ],
        );
        let facts = derive_input_command_facts(plan, input.clone()).expect("input facts");
        let target = EntityTarget::new(
            plan.bindings()[0].entity_type(),
            facts.binding_entity_keys()[0].clone(),
        )
        .expect("binding target");
        let entity = bundle
            .bundle()
            .schema()
            .entity(target.entity_type_id())
            .expect("row schema");
        let observation = old.map_or_else(
            || EntityObservation::Absent(target.clone()),
            |old| {
                EntityObservation::Present(
                    StoredEntityRecordV1::new(
                        target.clone(),
                        EntityVersion::first(),
                        plan.contract_version(),
                        DurableKeySchemaBindingV1::from_plan(&reference),
                        entity_record(
                            entity,
                            &target,
                            &[
                                ("tenant", CanonicalValue::Uuid(old.0)),
                                ("category", string(old.1)),
                                ("score", CanonicalValue::I64(old.2)),
                            ],
                        ),
                    )
                    .expect("stored row"),
                )
            },
        );
        let request = SnapshotRequest::new(reference.clone(), vec![target], Vec::new(), Vec::new())
            .expect("snapshot request");
        let snapshot = ReadSnapshot::new(
            &request,
            None,
            vec![observation.clone()],
            Vec::new(),
            Vec::new(),
        )
        .expect("snapshot");
        let actor = AdmittedActorContext::new(
            ActorId::new("command-index-test").expect("actor"),
            ActorKind::Service,
            TenantScope::Global,
            None,
        );
        let logical_time = LogicalTime::new(Timestamp::new(100, 2).expect("logical time"));
        let context = TransactionContext::new(
            RequestId::from_unix_milliseconds_and_random(1, [0x31; 10]).expect("request ID"),
            actor.clone(),
            reference.clone(),
            logical_time,
            facts.partition_key().clone(),
        );
        let ExecutionResult::CommitRequired(evaluated) = execute_command(
            bundle.bundle(),
            &input,
            &snapshot,
            &context,
            EvaluationBudget::v1(),
        )
        .expect("command evaluates") else {
            panic!("fixture command must commit")
        };
        let current = TransactionCurrentState::new(
            evaluated.validation_request(),
            vec![observation],
            Vec::new(),
            Vec::new(),
        )
        .expect("transaction-current state");
        let identity = IdempotencyIdentity::new(
            DatabaseId::from_bytes(uuid_bytes(0x41)).expect("database ID"),
            Environment::new("test").expect("environment"),
            TenantScope::Global,
            actor.principal_id().clone(),
            reference.contract_lineage().clone(),
            reference.command_id(),
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key ID"),
                [0x42; 32],
            ),
        );
        let pending = StoredPendingAdmissionV1::new(
            identity,
            CanonicalInputHash::from_bytes([0x43; 32]),
            RequestId::from_bytes(uuid_bytes(0x44)).expect("admission request ID"),
            reference.clone(),
            logical_time,
            actor,
            facts.partition_key().clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("pending admission");
        let pre_evaluation = PreEvaluationCommitContext::new(
            pending,
            hash_partition_key(facts.partition_key().as_bytes()),
            Vec::new(),
        )
        .expect("pre-evaluation context");
        let intent = CommitIntent::new(
            pre_evaluation,
            evaluated.clone(),
            ProvenanceId::from_bytes(uuid_bytes(0x45)).expect("provenance ID"),
        )
        .expect("commit intent");
        Fixture {
            resolved: crate::test_support::resolve_genesis_plan(&bundle, &reference)
                .expect("resolved plan"),
            input,
            evaluated,
            intent,
            current,
            partition: facts.partition_key().clone(),
        }
    }

    /// WP-606 generic evidence-fixture builder: like `fixture_from_source`
    /// but with caller-supplied input fields and optional present-row
    /// fields, so per-era contracts with different command shapes (deletes,
    /// compiler-initialized workflow creates) reuse the exact same
    /// evaluation path.
    fn custom_fixture_from_source(
        source: &str,
        command_name: &str,
        input_fields: &[(&str, CanonicalValue)],
        old: Option<&[(&str, CanonicalValue)]>,
    ) -> Fixture {
        let compiled = compile_contract_source(source).expect("evidence source compiles");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("evidence bundle validates");
        let plan = bundle
            .bundle()
            .commands()
            .iter()
            .find(|candidate| candidate.name() == command_name)
            .expect("evidence command");
        let reference = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let input = named_record(plan.input().record(), input_fields);
        let facts = derive_input_command_facts(plan, input.clone()).expect("input facts");
        let target = EntityTarget::new(
            plan.bindings()[0].entity_type(),
            facts.binding_entity_keys()[0].clone(),
        )
        .expect("binding target");
        let entity = bundle
            .bundle()
            .schema()
            .entity(target.entity_type_id())
            .expect("row schema");
        let observation = old.map_or_else(
            || EntityObservation::Absent(target.clone()),
            |old| {
                EntityObservation::Present(
                    StoredEntityRecordV1::new(
                        target.clone(),
                        EntityVersion::first(),
                        plan.contract_version(),
                        DurableKeySchemaBindingV1::from_plan(&reference),
                        entity_record(entity, &target, old),
                    )
                    .expect("stored row"),
                )
            },
        );
        let request = SnapshotRequest::new(reference.clone(), vec![target], Vec::new(), Vec::new())
            .expect("snapshot request");
        let snapshot = ReadSnapshot::new(
            &request,
            None,
            vec![observation.clone()],
            Vec::new(),
            Vec::new(),
        )
        .expect("snapshot");
        let actor = AdmittedActorContext::new(
            ActorId::new("command-index-test").expect("actor"),
            ActorKind::Service,
            TenantScope::Global,
            None,
        );
        let logical_time = LogicalTime::new(Timestamp::new(100, 2).expect("logical time"));
        let context = TransactionContext::new(
            RequestId::from_unix_milliseconds_and_random(1, [0x31; 10]).expect("request ID"),
            actor.clone(),
            reference.clone(),
            logical_time,
            facts.partition_key().clone(),
        );
        let ExecutionResult::CommitRequired(evaluated) = execute_command(
            bundle.bundle(),
            &input,
            &snapshot,
            &context,
            EvaluationBudget::v1(),
        )
        .expect("command evaluates") else {
            panic!("evidence command must commit")
        };
        let current = TransactionCurrentState::new(
            evaluated.validation_request(),
            vec![observation],
            Vec::new(),
            Vec::new(),
        )
        .expect("transaction-current state");
        let identity = IdempotencyIdentity::new(
            DatabaseId::from_bytes(uuid_bytes(0x41)).expect("database ID"),
            Environment::new("test").expect("environment"),
            TenantScope::Global,
            actor.principal_id().clone(),
            reference.contract_lineage().clone(),
            reference.command_id(),
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key ID"),
                [0x42; 32],
            ),
        );
        let pending = StoredPendingAdmissionV1::new(
            identity,
            CanonicalInputHash::from_bytes([0x43; 32]),
            RequestId::from_bytes(uuid_bytes(0x44)).expect("admission request ID"),
            reference.clone(),
            logical_time,
            actor,
            facts.partition_key().clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("pending admission");
        let pre_evaluation = PreEvaluationCommitContext::new(
            pending,
            hash_partition_key(facts.partition_key().as_bytes()),
            Vec::new(),
        )
        .expect("pre-evaluation context");
        let intent = CommitIntent::new(
            pre_evaluation,
            evaluated.clone(),
            ProvenanceId::from_bytes(uuid_bytes(0x45)).expect("provenance ID"),
        )
        .expect("commit intent");
        Fixture {
            resolved: crate::test_support::resolve_genesis_plan(&bundle, &reference)
                .expect("resolved plan"),
            input,
            evaluated,
            intent,
            current,
            partition: facts.partition_key().clone(),
        }
    }

    fn delete_fixture_from_source(
        source: &str,
        command_name: &str,
        request_key: &str,
        old: ([u8; 16], &str, i64),
    ) -> Fixture {
        custom_fixture_from_source(
            source,
            command_name,
            &[
                ("request_key", string(request_key)),
                (
                    "ids",
                    CanonicalValue::List(
                        CanonicalList::new(vec![CanonicalValue::Uuid([0x11; 16])])
                            .expect("bounded delete id list"),
                    ),
                ),
            ],
            Some(&[
                ("tenant", CanonicalValue::Uuid(old.0)),
                ("category", string(old.1)),
                ("score", CanonicalValue::I64(old.2)),
            ]),
        )
    }

    fn workflow_fixture_from_source(
        source: &str,
        command_name: &str,
        request_key: &str,
        next: ([u8; 16], &str),
    ) -> Fixture {
        custom_fixture_from_source(
            source,
            command_name,
            &[
                ("request_key", string(request_key)),
                ("id", CanonicalValue::Uuid([0x11; 16])),
                ("tenant", CanonicalValue::Uuid(next.0)),
                ("category", string(next.1)),
            ],
            None,
        )
    }

    fn named_record(schema: &RecordSchema, supplied: &[(&str, CanonicalValue)]) -> CanonicalRecord {
        let supplied = supplied.iter().cloned().collect::<BTreeMap<_, _>>();
        CanonicalRecord::new(
            schema
                .fields()
                .iter()
                .map(|field| {
                    (
                        field.id(),
                        supplied
                            .get(field.name())
                            .cloned()
                            .unwrap_or_else(|| panic!("missing field {}", field.name())),
                    )
                })
                .collect(),
        )
        .expect("canonical named record")
    }

    fn entity_record(
        entity: &EntitySchema,
        target: &EntityTarget,
        supplied: &[(&str, CanonicalValue)],
    ) -> CanonicalRecord {
        let supplied = supplied.iter().cloned().collect::<BTreeMap<_, _>>();
        let key_values = entity
            .primary_key()
            .decode_entity(target.key())
            .expect("entity key");
        CanonicalRecord::new(
            entity
                .record()
                .fields()
                .iter()
                .map(|field| {
                    let value = entity
                        .primary_key_fields()
                        .iter()
                        .position(|candidate| *candidate == field.id())
                        .map(|position| key_values[position].clone())
                        .or_else(|| supplied.get(field.name()).cloned())
                        .unwrap_or_else(|| panic!("missing entity field {}", field.name()));
                    (field.id(), value)
                })
                .collect(),
        )
        .expect("canonical entity record")
    }

    fn string(value: &str) -> CanonicalValue {
        CanonicalValue::string(value).expect("bounded string")
    }

    fn index<'a>(fixture: &'a Fixture, name: &str) -> &'a IndexSchema {
        fixture.resolved.bundle().bundle().schema().entities()[0]
            .indexes()
            .iter()
            .find(|index| index.name() == name)
            .expect("named index")
    }

    fn expected_generation_ids(indexes: &[&IndexSchema]) -> BTreeSet<IndexId> {
        indexes.iter().map(|index| index.id()).collect()
    }

    fn actual_generation_ids(derived: &DerivedCommandIndexes) -> BTreeSet<IndexId> {
        derived
            .affected_targets
            .as_slice()
            .iter()
            .map(PartitionIndexTarget::index_id)
            .collect()
    }

    fn actual_entry_kinds(derived: &DerivedCommandIndexes) -> BTreeSet<(Vec<u8>, bool)> {
        derived
            .entry_mutations
            .iter()
            .map(|mutation| {
                (
                    mutation.key().as_bytes().to_vec(),
                    matches!(mutation, IndexEntryMutationV1::Put(_)),
                )
            })
            .collect()
    }

    fn synthetic_index_entries(
        fixture: &Fixture,
        count: u64,
        covered_payload_bytes: usize,
    ) -> Vec<IndexEntryMutationV1> {
        let covered_values = CanonicalRecord::new(vec![(
            FieldId::first(),
            CanonicalValue::bytes(vec![0x5a; covered_payload_bytes])
                .expect("bounded covered bytes"),
        )])
        .expect("bounded covered record");
        let entity_key = fixture.intent.evaluated().mutations()[0]
            .target()
            .key()
            .clone();
        let mut entries = (0..count)
            .map(|ordinal| {
                let index_id = IndexId::new(17).expect("index ID");
                let mut key = IndexEntryKeyBuilder::new(index_id);
                key.push_u64(ordinal).expect("unique index component");
                let key = key.finish(entity_key.clone()).expect("synthetic index key");
                let entity_id = fixture.intent.evaluated().mutations()[0]
                    .target()
                    .entity_type_id();
                StoredIndexEntryV2::new(
                    key,
                    riffdb_storage_api::DurableIndexSchemaBindingV1::new(
                        fixture.intent.evaluated().plan().contract_lineage().clone(),
                        entity_id,
                        index_id,
                        riffdb_storage_api::IndexLayoutEpoch::new(std::num::NonZeroU64::MIN),
                    ),
                    covered_values.clone(),
                    fixture.intent.pending().partition_key().clone(),
                )
                .map(IndexEntryMutationV1::Put)
                .expect("synthetic index entry")
            })
            .collect::<Vec<_>>();
        entries.sort_by(|left, right| left.key().as_bytes().cmp(right.key().as_bytes()));
        entries
    }

    fn validate_synthetic_shape(
        fixture: &Fixture,
        entries: Vec<IndexEntryMutationV1>,
    ) -> Result<ValidatedCommandWriteSetShapeV1, riffdb_storage_api::StorageValueError> {
        let affected_targets =
            AffectedIndexEpochTargets::new(Vec::new()).expect("empty affected targets");
        let affected_current = AffectedEpochCurrentState::new(&affected_targets, Vec::new())
            .expect("empty affected current");
        ValidatedCommandWriteSetShapeV1::new(
            &fixture.intent,
            affected_targets,
            affected_current,
            entries,
            Vec::new(),
        )
    }

    fn prepare_synthetic_write_set(
        fixture: &Fixture,
        entries: Vec<IndexEntryMutationV1>,
    ) -> SequenceFreeWriteSetPreparation {
        let affected_targets =
            AffectedIndexEpochTargets::new(Vec::new()).expect("empty affected targets");
        let affected_current = AffectedEpochCurrentState::new(&affected_targets, Vec::new())
            .expect("empty affected current");
        prepare_sequence_free_write_set(
            &fixture.intent,
            affected_targets,
            affected_current,
            entries,
            Vec::new(),
            Vec::new(),
            CascadeWithholdingV1::none(),
            riffdb_storage_api::CommandAuditChargeV1::unknown_maximum(),
        )
    }

    // A visible write set past the semantic staged bound is the command's
    // own overflow: ResourceLimit before any sequence, never an integrity
    // stop (ADR-0424 Amendment 7).
    #[test]
    fn semantic_aggregate_failure_is_the_commands_own_capacity_overflow() {
        const CANONICAL_RECORD_OVERHEAD: usize = 16;

        let fixture = fixture("CreateRow", "semantic-over", ([0x21; 16], "new", 10), None);
        let pending_before = fixture.intent.pending().clone();
        let entries = synthetic_index_entries(
            &fixture,
            17,
            MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_RECORD_OVERHEAD,
        );

        assert_eq!(
            validate_synthetic_shape(&fixture, entries.clone())
                .expect_err("semantic aggregate must reject the complete valid shape"),
            riffdb_storage_api::StorageValueError::LimitExceeded
        );
        assert!(matches!(
            command_write_set_upper_bound_v1(&fixture.intent, &entries, &[]),
            Ok(EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_))
        ));
        assert!(matches!(
            prepare_synthetic_write_set(&fixture, entries),
            SequenceFreeWriteSetPreparation::CapacityUnavailable
        ));
        assert_eq!(fixture.intent.pending(), &pending_before);
    }

    #[test]
    // req: REP-007
    fn prefix_evidence_capacity_is_refused_before_sequence_assignment() {
        const ENTRY_COUNT: u64 = 17;
        const CANONICAL_RECORD_OVERHEAD: usize = 16;

        let fixture = fixture("CreateRow", "encoded-over", ([0x21; 16], "new", 10), None);
        let maximum_payload = MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_RECORD_OVERHEAD;
        let mut valid = 0usize;
        let mut invalid = maximum_payload + 1;
        while valid + 1 < invalid {
            let candidate = valid + (invalid - valid) / 2;
            if validate_synthetic_shape(
                &fixture,
                synthetic_index_entries(&fixture, ENTRY_COUNT, candidate),
            )
            .is_ok()
            {
                valid = candidate;
            } else {
                invalid = candidate;
            }
        }

        let entries = synthetic_index_entries(&fixture, ENTRY_COUNT, valid);
        let shape = validate_synthetic_shape(&fixture, entries.clone())
            .expect("largest tuned semantic shape fits");
        assert!(shape.semantic_classes().total().expect("checked total") <= MAX_STAGED_WRITE_BYTES);
        assert!(matches!(
            command_write_set_upper_bound_v1(
                shape.intent(),
                shape.index_entries(),
                shape.index_epochs(),
            ),
            Ok(EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_))
        ));
        drop(shape);

        let pending_before = fixture.intent.pending().clone();
        assert!(matches!(
            prepare_synthetic_write_set(&fixture, entries),
            SequenceFreeWriteSetPreparation::CapacityUnavailable
        ));
        assert_eq!(fixture.intent.pending(), &pending_before);

        // V7 duplicates the complete index post-images. The semantic ceiling
        // still holds, but the complete encoded reservation is now tighter.
        // Find its exact capacity edge and prove ordinary plans still pass.
        let mut fitting = 0;
        let mut exceeding = valid;
        while fitting + 1 < exceeding {
            let candidate = fitting + (exceeding - fitting) / 2;
            let entries = synthetic_index_entries(&fixture, ENTRY_COUNT, candidate);
            if matches!(
                command_write_set_upper_bound_v1(&fixture.intent, &entries, &[]),
                Ok(EncodedWriteSetUpperBoundResultV1::Fits(_))
            ) {
                fitting = candidate;
            } else {
                exceeding = candidate;
            }
        }
        assert!(fitting > 0);
        assert!(matches!(
            prepare_synthetic_write_set(
                &fixture,
                synthetic_index_entries(&fixture, ENTRY_COUNT, fitting)
            ),
            SequenceFreeWriteSetPreparation::Ready(_)
        ));
        assert!(matches!(
            prepare_synthetic_write_set(
                &fixture,
                synthetic_index_entries(&fixture, ENTRY_COUNT, exceeding)
            ),
            SequenceFreeWriteSetPreparation::CapacityUnavailable
        ));
        assert_eq!(fixture.intent.pending(), &pending_before);
    }

    #[test]
    fn fitting_sizing_is_retained_and_codec_errors_remain_integrity() {
        let classes = CommandWriteClassBreakdownV1::new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0)
            .expect("one-byte class breakdown");
        let bound = EncodedWriteSetUpperBound::new(classes).expect("nonzero bound");
        let SequenceFreeWriteSetSizing::Fits(retained) = classify_sequence_free_write_set_sizing(
            Ok(EncodedWriteSetUpperBoundResultV1::Fits(bound)),
        ) else {
            panic!("fitting bound must be retained")
        };
        assert_eq!(retained, bound);

        for kind in [
            DurableCodecErrorKind::IncompatibleFormat,
            DurableCodecErrorKind::CorruptData,
            DurableCodecErrorKind::LimitExceeded,
            DurableCodecErrorKind::InvariantViolation,
            DurableCodecErrorKind::ReservationExceeded,
            DurableCodecErrorKind::UnexpectedRecordType,
        ] {
            assert!(matches!(
                classify_sequence_free_write_set_sizing(Err(DurableCodecError::new(kind))),
                SequenceFreeWriteSetSizing::Integrity
            ));
        }
    }

    #[test]
    fn create_puts_each_index_with_empty_covered_values_and_all_new_prefixes() {
        let fixture = fixture("CreateRow", "create-1", ([0x21; 16], "new", 10), None);
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("create indexes");
        assert_eq!(derived.entry_mutations.len(), 2);
        assert!(
            derived
                .entry_mutations
                .windows(2)
                .all(|pair| { pair[0].key().as_bytes() < pair[1].key().as_bytes() })
        );
        for mutation in &derived.entry_mutations {
            let IndexEntryMutationV1::Put(record) = mutation else {
                panic!("create must only put")
            };
            assert!(record.covered_values().is_empty());
            assert_eq!(record.partition_key(), &fixture.partition);
            assert!(
                record
                    .schema_binding()
                    .matches_plan_and_index(fixture.resolved.reference(), record.key().index_id())
            );
        }
        let tenant = index(&fixture, "by_tenant_category");
        let score = index(&fixture, "by_score");
        let entity_key = fixture.evaluated.mutations()[0].target().key().clone();
        assert_eq!(
            actual_entry_kinds(&derived),
            BTreeSet::from([
                (
                    tenant
                        .key_schema()
                        .encode_index(
                            &[CanonicalValue::Uuid([0x21; 16]), string("new")],
                            entity_key.clone(),
                        )
                        .expect("tenant index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
                (
                    score
                        .key_schema()
                        .encode_index(&[CanonicalValue::I64(10)], entity_key)
                        .expect("score index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
            ])
        );
        assert_eq!(
            actual_generation_ids(&derived),
            expected_generation_ids(&[tenant, score])
        );
        assert_eq!(derived.affected_targets.as_slice().len(), 2);
        assert!(
            derived
                .affected_targets
                .as_slice()
                .iter()
                .all(|target| target.partition_key() == &fixture.partition)
        );
    }

    #[test]
    fn v14_create_derives_only_declared_cover_fields_from_the_post_image() {
        let fixture = fixture_from_source(
            COVERED_INDEXED_SOURCE,
            "CreateRow",
            "cover-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("V14 create indexes");
        let entity = &fixture.resolved.bundle().bundle().schema().entities()[0];
        let score = entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "score")
            .expect("score field")
            .id();
        let entries = derived
            .entry_mutations
            .iter()
            .filter_map(|mutation| match mutation {
                IndexEntryMutationV1::Put(record) => Some(record),
                IndexEntryMutationV1::Delete(_) => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 2);
        let covered = entries
            .iter()
            .find(|record| record.key().index_id() == index(&fixture, "by_tenant_category").id())
            .expect("covered entry");
        assert_eq!(
            covered.covered_values().fields(),
            &[(score, CanonicalValue::I64(10))]
        );
        let uncovered = entries
            .iter()
            .find(|record| record.key().index_id() == index(&fixture, "by_score").id())
            .expect("uncovered entry");
        assert!(uncovered.covered_values().is_empty());
    }

    #[test]
    fn v14_covered_only_change_replaces_same_key_and_advances_generation() {
        let fixture = fixture_from_source(
            COVERED_INDEXED_SOURCE,
            "ChangeRow",
            "cover-update-1",
            ([0x21; 16], "same", 11),
            Some(([0x21; 16], "same", 10)),
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("V14 covered update indexes");
        let cover_index = index(&fixture, "by_tenant_category");
        let cover_mutations = derived
            .entry_mutations
            .iter()
            .filter(|mutation| mutation.key().index_id() == cover_index.id())
            .collect::<Vec<_>>();
        assert_eq!(cover_mutations.len(), 1, "same key is replaced in place");
        let IndexEntryMutationV1::Put(replacement) = cover_mutations[0] else {
            panic!("covered-only update must put replacement")
        };
        assert_eq!(
            replacement.covered_values().fields()[0].1,
            CanonicalValue::I64(11)
        );
        assert!(
            derived
                .affected_targets
                .as_slice()
                .iter()
                .any(|target| target.index_id() == cover_index.id())
        );
    }

    const PRODUCTION_EMBEDDING_INDEXED_SOURCE: &str = r#"
contract ProductionEmbeddingIndexedRows version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field category: string<32>
    field title: string<256>
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
    index by_category (category)
  }
  aggregate Documents { root Document partition_by org_id conflict_key (org_id, doc_id) }
  command UpdateDocumentEmbedding {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input category: string<32>
    input embedding: vector<4>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_key
    mutate Document(org_id, doc_id) as doc else Missing {}
    require recategorized: doc.category != category else Unchanged {}
    set doc.category = category checked_by recategorized
    embed doc.embedding = embedding from (submitted_model, submitted_version)
    return Updated { document: doc }
  }
}
"#;

    #[test]
    fn production_embedding_v15_preserves_ordinary_index_derivation() {
        let old_vector = CanonicalVector::new(vec![0.0, 0.0, 0.0, 0.0]).expect("old vector");
        let new_vector = CanonicalVector::new(vec![0.1, 0.2, 0.3, 0.4]).expect("new vector");
        let fixture = custom_fixture_from_source(
            PRODUCTION_EMBEDDING_INDEXED_SOURCE,
            "UpdateDocumentEmbedding",
            &[
                ("request_key", string("embedding-update-1")),
                ("org_id", CanonicalValue::Uuid([0x11; 16])),
                ("doc_id", CanonicalValue::Uuid([0x12; 16])),
                ("category", string("new")),
                ("embedding", CanonicalValue::Vector(new_vector.clone())),
                ("submitted_model", string("embed-v1")),
                ("submitted_version", string("2026-08-21")),
            ],
            Some(&[
                ("category", string("old")),
                ("title", string("Authoritative vectors")),
                ("embedding", CanonicalValue::Vector(old_vector)),
            ]),
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        assert_eq!(fixture.evaluated.embedding_writes().len(), 1);
        let write = &fixture.evaluated.embedding_writes()[0];
        assert_eq!(write.metadata().model_identity(), "embed-v1");
        assert_eq!(write.metadata().model_version(), "2026-08-21");
        let vector_field = fixture.resolved.bundle().bundle().schema().entities()[0]
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "embedding")
            .expect("embedding field")
            .id();
        assert_eq!(write.vector_field(), vector_field);
        assert!(
            fixture.evaluated.mutations()[0]
                .post_image()
                .fields()
                .fields()
                .binary_search_by_key(&vector_field, |(field, _)| *field)
                .ok()
                .and_then(|index| {
                    fixture.evaluated.mutations()[0]
                        .post_image()
                        .fields()
                        .fields()
                        .get(index)
                })
                .is_some_and(|(_, value)| value == &CanonicalValue::Vector(new_vector))
        );

        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("V15 embedding metadata cannot perturb scalar index derivation");
        let category = index(&fixture, "by_category");
        let entity_key = fixture.evaluated.mutations()[0].target().key().clone();
        assert_eq!(
            actual_entry_kinds(&derived),
            BTreeSet::from([
                (
                    category
                        .key_schema()
                        .encode_index(&[string("old")], entity_key.clone())
                        .expect("old category index key")
                        .as_bytes()
                        .to_vec(),
                    false,
                ),
                (
                    category
                        .key_schema()
                        .encode_index(&[string("new")], entity_key)
                        .expect("new category index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
            ])
        );
        assert_eq!(
            actual_generation_ids(&derived),
            expected_generation_ids(&[category])
        );
    }

    #[test]
    fn row_policy_ir_v4_preserves_ordinary_index_derivation() {
        let fixture = fixture_from_source(
            ROW_POLICY_INDEXED_SOURCE,
            "CreateRow",
            "policy-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("row-policy contracts retain ordinary index semantics");
        assert_eq!(derived.entry_mutations.len(), 2);
    }

    // WP-606 V7 audit evidence: the era adds event policy anchors (ADR-0116)
    // in the EVENT schema only. Entity index derivation must be untouched by
    // an anchored emit in the same mutating command.
    const ANCHORED_EVENT_INDEXED_SOURCE: &str = r#"
contract AnchoredEventRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  event RowTouched {
    partition_by (id)
    policy_anchor current Row(id: id)
    id: uuid
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  row policy RowAccess on Row {
    allow read when true
    allow create when true
  }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    emit RowTouched { id: id }
    return Created { row: row }
  }
}
"#;

    #[test]
    fn event_policy_anchor_v7_leaves_index_derivation_exact() {
        let fixture = fixture_from_source(
            ANCHORED_EVENT_INDEXED_SOURCE,
            "CreateRow",
            "anchored-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        // Non-empty trigger: this bundle must sit exactly at the V7 era.
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        assert!(
            fixture
                .resolved
                .bundle()
                .bundle()
                .schema()
                .events()
                .iter()
                .any(|event| event.policy_anchor().is_some()),
            "the V7 evidence bundle must carry an anchored event"
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("anchored-event contracts retain ordinary index derivation");
        let tenant = index(&fixture, "by_tenant_category");
        let score = index(&fixture, "by_score");
        let entity_key = fixture.evaluated.mutations()[0].target().key().clone();
        assert_eq!(
            actual_entry_kinds(&derived),
            BTreeSet::from([
                (
                    tenant
                        .key_schema()
                        .encode_index(
                            &[CanonicalValue::Uuid([0x21; 16]), string("new")],
                            entity_key.clone(),
                        )
                        .expect("tenant index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
                (
                    score
                        .key_schema()
                        .encode_index(&[CanonicalValue::I64(10)], entity_key)
                        .expect("score index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
            ]),
            "the anchored event must contribute zero index entries"
        );
        assert_eq!(
            actual_generation_ids(&derived),
            expected_generation_ids(&[tenant, score])
        );
        assert_eq!(derived.affected_targets.as_slice().len(), 2);
    }

    // WP-606 V8 audit evidence: secret classification (ADR-0118) is schema
    // metadata. §3 keeps index participation working and §4 keeps durable
    // storage full-fidelity, so a secret index component must derive
    // byte-identical entry keys to its unclassified twin.
    const SECRET_INDEXED_SOURCE: &str = r#"
contract SecretIndexedRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field secret category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    return Created {}
  }
}
"#;

    #[test]
    fn secret_classified_v8_index_entries_carry_exact_bytes_without_wrappers() {
        let secret = fixture_from_source(
            SECRET_INDEXED_SOURCE,
            "CreateRow",
            "secret-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        // Non-empty trigger: the classification alone must place the bundle
        // at the V8 era. Falsifier transcript (WP-606): with `secret`
        // removed this assertion fails at 1 != 8.
        assert_eq!(
            secret.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            secret.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        let derived = derive_grammar_v1_indexes(
            &secret.resolved,
            &derive_input_command_facts(secret.resolved.plan(), secret.input.clone())
                .expect("fixture input facts"),
            &secret.evaluated,
            &secret.current,
            &[Some(0)],
            &secret.partition,
        )
        .expect("secret-classified contracts retain ordinary index derivation");

        // Full fidelity: byte-identical entry keys to the unclassified twin
        // contract under identical input. Classification must not wrap,
        // redact, or perturb a single at-rest byte.
        let twin = fixture(
            "CreateRow",
            "secret-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        let twin_derived = derive_grammar_v1_indexes(
            &twin.resolved,
            &derive_input_command_facts(twin.resolved.plan(), twin.input.clone())
                .expect("fixture input facts"),
            &twin.evaluated,
            &twin.current,
            &[Some(0)],
            &twin.partition,
        )
        .expect("unclassified twin derivation");
        assert_eq!(
            actual_entry_kinds(&derived),
            actual_entry_kinds(&twin_derived),
            "secret classification must not alter derived entry bytes"
        );
        let category = index(&secret, "by_tenant_category");
        let entity_key = secret.evaluated.mutations()[0].target().key().clone();
        let expected_key = category
            .key_schema()
            .encode_index(
                &[CanonicalValue::Uuid([0x21; 16]), string("new")],
                entity_key,
            )
            .expect("secret index key");
        assert!(
            derived
                .entry_mutations
                .iter()
                .any(|mutation| mutation.key().as_bytes() == expected_key.as_bytes()),
            "the secret component's exact bytes must be present in the entry key"
        );
    }

    const SECRET_REVEAL_INDEXED_SOURCE: &str = r#"
contract SecretRevealIndexedRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field secret category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    return Created { row: row reveals row.category }
  }
}
"#;

    #[test]
    fn secret_reveal_era_v11_application_commands_derive_ordinarily() {
        let fixture = fixture_from_source(
            SECRET_REVEAL_INDEXED_SOURCE,
            "CreateRow",
            "secret-reveal-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        assert_eq!(fixture.resolved.plan().secret_reveals().len(), 1);
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("V11 reveal metadata cannot perturb index derivation");
        assert_eq!(derived.entry_mutations.len(), 2);
        assert_eq!(derived.affected_targets.as_slice().len(), 2);
    }

    const VECTOR_ANN_INDEXED_SOURCE: &str = r#"
contract VectorAnnIndexedRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  entity VectorRow {
    key (id: uuid)
    field category: string<32>
    vector_field embedding(3, cosine, (category), staleness_slo 60, ann_threshold 32, recall_target_bps 9500)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  command UpdateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    mutate Row(id) as row else Missing {}
    require nonnegative: row.score >= 0 else NegativeScore {}
    overwrite row.tenant = tenant
    overwrite row.category = category
    overwrite row.score = score
    return Updated { row: row }
  }
}
"#;

    #[test]
    fn vector_ann_era_v12_application_commands_derive_ordinarily() {
        let fixture = fixture_from_source(
            VECTOR_ANN_INDEXED_SOURCE,
            "UpdateRow",
            "vector-ann-update-1",
            ([0x21; 16], "new", 10),
            Some(([0x20; 16], "old", 9)),
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        assert_eq!(
            fixture
                .resolved
                .bundle()
                .bundle()
                .schema()
                .vector_ann_specs()
                .len(),
            1
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("V12 ANN metadata cannot perturb authoritative index derivation");
        assert_eq!(derived.entry_mutations.len(), 4);
        assert_eq!(derived.affected_targets.as_slice().len(), 2);
    }

    fn provider_era_index_fixture(declaration: &str, request_key: &str) -> Fixture {
        let source = INDEXED_SOURCE.replace(
            "    index by_score (score)",
            &format!("    index by_score (score)\n    {declaration}"),
        );
        fixture_from_source(
            &source,
            "CreateRow",
            request_key,
            ([0x21; 16], "new", 10),
            None,
        )
    }

    fn assert_provider_era_preserves_indexes(fixture: &Fixture) {
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("derived-provider metadata cannot perturb authoritative index derivation");
        assert_eq!(derived.entry_mutations.len(), 2);
        assert!(
            derived
                .entry_mutations
                .iter()
                .all(|mutation| matches!(mutation, IndexEntryMutationV1::Put(_)))
        );
        let tenant = index(fixture, "by_tenant_category");
        let score = index(fixture, "by_score");
        assert_eq!(
            actual_generation_ids(&derived),
            expected_generation_ids(&[tenant, score])
        );
    }

    #[test]
    fn tokenized_text_v20_preserves_authoritative_index_derivation() {
        let fixture = provider_era_index_fixture(
            "text_index search((category weight 1), analyzer keyword_v1, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 8, max_candidates 128, max_results 128)",
            "text-v20-create-1",
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        assert_provider_era_preserves_indexes(&fixture);
    }

    #[test]
    fn long_pattern_v21_preserves_authoritative_index_derivation() {
        let fixture = provider_era_index_fixture(
            "pattern_index by_category_pattern(category, profile binary_utf8_v1, operators (equals, starts_with, ends_with, contains, like, not_like), max_source_bytes 32, max_matched_bytes 32, max_rows 128, max_total_matched_bytes 4096, max_grams_per_row 32, max_distinct_grams 4096, max_postings 4096, max_postings_bytes 65536, max_pattern_bytes 32, max_pattern_atoms 32, max_candidates 128, max_verification_bytes 4096, max_results 128, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, retained_generations 4)",
            "pattern-v21-create-1",
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        assert_provider_era_preserves_indexes(&fixture);
    }

    // WP-606 V8 delete evidence: ADR-0107's delete-aware entry derivation on
    // a V8 bundle — the `BindingMode::Delete` arm derives one exact old-key
    // Delete per index, including a secret-classified component.
    const SECRET_DELETE_SOURCE: &str = r#"
contract SecretDeleteRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field secret category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
    delete_policy no_inbound
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  bulk command DeleteRows {
    input request_key: string<128>
    input ids: list<uuid, 1..4>
    idempotency_key request_key
    for row_id in ids {
      delete Row(row_id) as row else Missing {}
    }
    return Deleted {}
  }
}
"#;

    #[test]
    fn secret_classified_v8_delete_derives_the_exact_old_index_keys() {
        let fixture = delete_fixture_from_source(
            SECRET_DELETE_SOURCE,
            "DeleteRows",
            "secret-delete-1",
            ([0x21; 16], "old", 10),
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V8
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V8
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("delete derivation on the V8 bundle");
        let tenant = index(&fixture, "by_tenant_category");
        let score = index(&fixture, "by_score");
        let entity_key = fixture.evaluated.mutations()[0].target().key().clone();
        assert_eq!(
            actual_entry_kinds(&derived),
            BTreeSet::from([
                (
                    tenant
                        .key_schema()
                        .encode_index(
                            &[CanonicalValue::Uuid([0x21; 16]), string("old")],
                            entity_key.clone(),
                        )
                        .expect("old tenant index key")
                        .as_bytes()
                        .to_vec(),
                    false,
                ),
                (
                    score
                        .key_schema()
                        .encode_index(&[CanonicalValue::I64(10)], entity_key)
                        .expect("old score index key")
                        .as_bytes()
                        .to_vec(),
                    false,
                ),
            ]),
            "delete must derive exactly the old-key Delete per index (ADR-0107 format)"
        );
        assert_eq!(
            actual_generation_ids(&derived),
            expected_generation_ids(&[tenant, score])
        );
    }

    // WP-606 V9 audit evidence: compiler-owned workflow initialization. The
    // created row's state field is initialized by the compiler (no `set`),
    // and that value must flow into index derivation like any other field.
    const WORKFLOW_INITIALIZED_SOURCE: &str = r#"
contract WorkflowInitializedRows version 1 {
  enum RowState { Ready, Stopped }
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field state: RowState
    index by_tenant_category (tenant, category)
    index by_state (state)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  workflow RowLifecycle {
    entity Row
    state state
    initial Ready
    transition Stop from (Ready) to Stopped
  }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    return Created { row: row }
  }
}
"#;

    #[test]
    fn workflow_initialized_v9_create_derives_entries_including_initial_state() {
        let fixture = workflow_fixture_from_source(
            WORKFLOW_INITIALIZED_SOURCE,
            "CreateRow",
            "workflow-create-1",
            ([0x21; 16], "new"),
        );
        // Non-empty trigger: the declared initial state alone must place the
        // bundle at the V9 era.
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("workflow-initialized create derivation on the V9 bundle");
        let schema = fixture.resolved.bundle().bundle().schema();
        let enumeration = schema
            .enums()
            .iter()
            .find(|enumeration| enumeration.name() == "RowState")
            .expect("RowState enum");
        let ready = CanonicalValue::Enum {
            type_id: enumeration.id(),
            variant_id: enumeration
                .variants()
                .iter()
                .find(|variant| variant.name() == "Ready")
                .expect("Ready variant")
                .id(),
        };
        let tenant = index(&fixture, "by_tenant_category");
        let state = index(&fixture, "by_state");
        let entity_key = fixture.evaluated.mutations()[0].target().key().clone();
        assert_eq!(
            actual_entry_kinds(&derived),
            BTreeSet::from([
                (
                    tenant
                        .key_schema()
                        .encode_index(
                            &[CanonicalValue::Uuid([0x21; 16]), string("new")],
                            entity_key.clone(),
                        )
                        .expect("tenant index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
                (
                    state
                        .key_schema()
                        .encode_index(&[ready], entity_key)
                        .expect("initial-state index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
            ]),
            "the compiler-initialized workflow state must derive its index entry"
        );
    }

    // WP-606 V10 audit evidence: the reimport invocation class (ADR-0119)
    // changes no entity/index surface. Application commands on a V10 bundle
    // derive ordinarily, and the bundle's reimport plan carries the exact
    // structural guarantees that keep it out of the ordinary application
    // path (server-derived idempotency, create-only shape, Reimport class).
    const REIMPORT_ERA_SOURCE: &str = r#"
contract ReimportEraRows version 1 {
  entity Row {
    key (id: uuid)
    field tenant: uuid
    field category: string<32>
    field score: i64
    index by_tenant_category (tenant, category)
    index by_score (score)
  }
  aggregate Rows { root Row partition_by id conflict_key (id) }
  row policy RowAccess on Row {
    allow read when true
    allow create when true
  }
  command CreateRow {
    input request_key: string<128>
    input id: uuid
    input tenant: uuid
    input category: string<32>
    input score: i64
    idempotency_key request_key
    create Row(id) as row else AlreadyExists {}
    set row.tenant = tenant
    set row.category = category
    set row.score = score
    return Created { row: row }
  }
  reimport command ReconstituteRows {
    input records: list<Row, 1..8>
    reconstitute Row from records else RowExists {}
    return RowsReconstituted {}
  }
}
"#;

    #[test]
    fn reimport_era_v10_application_commands_derive_ordinarily() {
        let fixture = fixture_from_source(
            REIMPORT_ERA_SOURCE,
            "CreateRow",
            "reimport-era-create-1",
            ([0x21; 16], "new", 10),
            None,
        );
        // Non-empty trigger: the reimport command alone must place the
        // bundle at the V10 era.
        assert_eq!(
            fixture.resolved.bundle().bundle().grammar_version(),
            GRAMMAR_VERSION_V25
        );
        assert_eq!(
            fixture.resolved.bundle().bundle().ir_version(),
            EXECUTABLE_IR_VERSION_V25
        );
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("application commands on the V10 bundle derive ordinarily");
        assert_eq!(derived.entry_mutations.len(), 2);
        assert_eq!(derived.affected_targets.as_slice().len(), 2);

        // Class-routing structural pins: the reimport plan cannot satisfy
        // the ordinary preparation path (no caller-declared idempotency),
        // is create-only by IR validation, and is marked Reimport. The
        // ordinary-constructor refusals themselves are pinned in
        // tests/command_preparation.rs.
        let reimport = fixture
            .resolved
            .bundle()
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "ReconstituteRows")
            .expect("reimport plan");
        assert!(reimport.is_reimport());
        assert!(
            reimport.idempotency_input().is_none(),
            "reimport idempotency must be server-derived"
        );
        assert!(
            reimport
                .bindings()
                .iter()
                .all(|binding| matches!(binding.mode(), BindingMode::Read | BindingMode::Create)),
            "reimport plans must stay create-only"
        );
        let application = fixture
            .resolved
            .bundle()
            .bundle()
            .commands()
            .iter()
            .find(|plan| plan.name() == "CreateRow")
            .expect("application plan");
        assert!(!application.is_reimport());
    }

    #[test]
    fn mutate_skips_unchanged_indexes_and_unions_changed_old_and_new_prefixes() {
        let unchanged = fixture(
            "ChangeRow",
            "unchanged-1",
            ([0x21; 16], "old", 10),
            Some(([0x21; 16], "old", 10)),
        );
        let unchanged = derive_grammar_v1_indexes(
            &unchanged.resolved,
            &derive_input_command_facts(unchanged.resolved.plan(), unchanged.input.clone())
                .expect("fixture input facts"),
            &unchanged.evaluated,
            &unchanged.current,
            &[Some(0)],
            &unchanged.partition,
        )
        .expect("unchanged indexes");
        assert!(unchanged.entry_mutations.is_empty());
        assert!(unchanged.affected_targets.as_slice().is_empty());

        let changed = fixture(
            "ChangeRow",
            "changed-1",
            ([0x21; 16], "new", 20),
            Some(([0x21; 16], "old", 10)),
        );
        let derived = derive_grammar_v1_indexes(
            &changed.resolved,
            &derive_input_command_facts(changed.resolved.plan(), changed.input.clone())
                .expect("fixture input facts"),
            &changed.evaluated,
            &changed.current,
            &[Some(0)],
            &changed.partition,
        )
        .expect("changed indexes");
        assert_eq!(derived.entry_mutations.len(), 4);
        assert_eq!(
            derived
                .entry_mutations
                .iter()
                .filter(|mutation| matches!(mutation, IndexEntryMutationV1::Delete(_)))
                .count(),
            2
        );
        assert_eq!(
            derived
                .entry_mutations
                .iter()
                .filter(|mutation| matches!(mutation, IndexEntryMutationV1::Put(_)))
                .count(),
            2
        );
        let tenant = index(&changed, "by_tenant_category");
        let score = index(&changed, "by_score");
        let entity_key = changed.evaluated.mutations()[0].target().key().clone();
        assert!(
            derived
                .entry_mutations
                .windows(2)
                .all(|pair| pair[0].key().as_bytes() < pair[1].key().as_bytes())
        );
        for mutation in &derived.entry_mutations {
            if let IndexEntryMutationV1::Put(record) = mutation {
                assert!(record.covered_values().is_empty());
                assert_eq!(record.partition_key(), &changed.partition);
            }
        }
        assert_eq!(
            actual_entry_kinds(&derived),
            BTreeSet::from([
                (
                    tenant
                        .key_schema()
                        .encode_index(
                            &[CanonicalValue::Uuid([0x21; 16]), string("old")],
                            entity_key.clone(),
                        )
                        .expect("old tenant index key")
                        .as_bytes()
                        .to_vec(),
                    false,
                ),
                (
                    tenant
                        .key_schema()
                        .encode_index(
                            &[CanonicalValue::Uuid([0x21; 16]), string("new")],
                            entity_key.clone(),
                        )
                        .expect("new tenant index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
                (
                    score
                        .key_schema()
                        .encode_index(&[CanonicalValue::I64(10)], entity_key.clone())
                        .expect("old score index key")
                        .as_bytes()
                        .to_vec(),
                    false,
                ),
                (
                    score
                        .key_schema()
                        .encode_index(&[CanonicalValue::I64(20)], entity_key)
                        .expect("new score index key")
                        .as_bytes()
                        .to_vec(),
                    true,
                ),
            ])
        );
        assert_eq!(
            actual_generation_ids(&derived),
            expected_generation_ids(&[tenant, score])
        );
        assert_eq!(derived.affected_targets.as_slice().len(), 2);
    }

    // req: DEP-001
    #[test]
    fn storage_prefix_builder_matches_ir_for_every_v1_key_scalar() {
        let compiled = compile_contract_source(SCALAR_SOURCE).expect("scalar source compiles");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("scalar bundle validates");
        let schema = bundle.bundle().schema();
        let index = &schema.entities()[0].indexes()[0];
        let enumeration = &schema.enums()[0];
        let values = vec![
            CanonicalValue::Bool(true),
            CanonicalValue::U64(7),
            CanonicalValue::I64(-8),
            CanonicalValue::Timestamp(Timestamp::new(-9, 10).expect("timestamp")),
            CanonicalValue::Date(Date::new(-11)),
            CanonicalValue::Enum {
                type_id: enumeration.id(),
                variant_id: enumeration.variants()[0].id(),
            },
            CanonicalValue::Uuid([0x12; 16]),
            CanonicalValue::bytes(vec![0, 1, 2]).expect("bytes"),
            string("exact"),
        ];
        let mut builder = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        let partition = schema.aggregates()[0]
            .keys()
            .partition_schema()
            .encode_partition(&[CanonicalValue::Uuid([0x12; 16])])
            .expect("partition key");
        for length in 1..=values.len() {
            let target = derive_delete_range_target(
                schema,
                &partition,
                schema.entities()[0].id(),
                index.id(),
                &values[..length],
            )
            .expect("cross-checked delete prefix");
            assert_eq!(
                target.prefix().as_bytes(),
                index
                    .key_schema()
                    .encode_index_prefix(&values[..length])
                    .expect("independent IR prefix")
                    .as_bytes()
            );
            assert_eq!(target.generation_target().partition_key(), &partition);
        }
        let mut oversized = values.clone();
        oversized.push(CanonicalValue::Bool(false));
        for invalid in [&[][..], oversized.as_slice(), &[CanonicalValue::U64(1)][..]] {
            assert!(
                derive_delete_range_target(
                    schema,
                    &partition,
                    schema.entities()[0].id(),
                    index.id(),
                    invalid,
                )
                .is_err(),
                "empty, oversized and mistyped prefixes must fail closed"
            );
        }
        insert_generation(index, &values, &partition, &mut builder)
            .expect("cross-checked generation");
        let derived = builder.finish().expect("derived generation");
        assert_eq!(derived.affected_targets.as_slice().len(), 1);
        assert_eq!(
            actual_generation_ids(&derived),
            BTreeSet::from([index.id()])
        );
    }

    #[test]
    fn restrict_delete_ranges_are_exact_per_element_reverse_index_prefixes() {
        let compiled =
            compile_contract_source(RESTRICT_DELETE_SOURCE).expect("restrict source compiles");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("restrict bundle validates");
        let plan = bundle
            .bundle()
            .commands()
            .iter()
            .find(|command| command.name() == "DeleteParents")
            .expect("delete command");
        let reference = ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            plan.command_id(),
            plan.plan_hash(),
        );
        let tenant = CanonicalValue::Uuid(uuid_bytes(0x11));
        let parents = [
            CanonicalValue::Uuid(uuid_bytes(0x21)),
            CanonicalValue::Uuid(uuid_bytes(0x22)),
        ];
        let input = named_record(
            plan.input().record(),
            &[
                ("request_id", CanonicalValue::Uuid(uuid_bytes(0x31))),
                ("tenant_id", tenant.clone()),
                (
                    "parent_ids",
                    CanonicalValue::List(
                        CanonicalList::new(parents.to_vec()).expect("parent list"),
                    ),
                ),
            ],
        );
        let facts = derive_input_command_facts(plan, input).expect("delete input facts");
        let resolved = crate::test_support::resolve_genesis_plan(&bundle, &reference)
            .expect("resolved delete plan");

        let ranges =
            derive_delete_ranges(&resolved, &facts).expect("compiler-sealed restrict ranges");

        assert_eq!(ranges.len(), 2);
        let child = bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Child")
            .expect("child entity");
        let index = child
            .indexes()
            .iter()
            .find(|index| index.name() == "by_parent")
            .expect("reverse index");
        for ((range, limit), parent) in ranges.iter().zip(parents) {
            assert_eq!(*limit, 1);
            let expected = index
                .key_schema()
                .encode_index_prefix(&[tenant.clone(), parent])
                .expect("expected reverse prefix");
            assert_eq!(range.prefix().index_id(), index.id());
            assert_eq!(range.prefix().as_bytes(), expected.as_bytes());
            assert_eq!(
                range.generation_target().partition_key(),
                facts.partition_key()
            );
        }
    }

    // req: TXN-001, TXN-042, ID-002
    #[test]
    fn derive_delete_range_target_rebinds_owner_namespace_and_fails_closed_on_missing_owner_or_inconsistent_codec()
     {
        const CROSS_AGGREGATE_SOURCE: &str = r#"
contract FleetCrossAggregate version 1 {
  entity Vehicle {
    key (fleet_id: uuid, vehicle_id: uuid)
  }
  entity WorkOrder {
    key (fleet_id: uuid, work_order_id: uuid)
    field vehicle_id: uuid
    index by_vehicle (fleet_id, vehicle_id)
  }
  entity Orphan {
    key (fleet_id: uuid, orphan_id: uuid)
    field vehicle_id: uuid
    index by_vehicle (fleet_id, vehicle_id)
  }
  entity Mismatched {
    key (numeric_route: u64, row_id: uuid)
    field fleet_id: uuid
    field vehicle_id: uuid
    index by_vehicle (fleet_id, vehicle_id)
  }
  aggregate Vehicles {
    root Vehicle
    partition_by fleet_id
    conflict_key (fleet_id)
  }
  aggregate WorkOrders {
    root WorkOrder
    partition_by fleet_id
    conflict_key (fleet_id)
  }
  aggregate MismatchedAgg {
    root Mismatched
    partition_by numeric_route
    conflict_key (numeric_route)
  }
}
"#;
        let compiled =
            compile_contract_source(CROSS_AGGREGATE_SOURCE).expect("cross-aggregate compiles");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("cross-aggregate validates");
        let schema = bundle.bundle().schema();

        let vehicles_agg = schema
            .aggregates()
            .iter()
            .find(|agg| agg.name() == "Vehicles")
            .expect("Vehicles aggregate");
        let work_orders_agg = schema
            .aggregates()
            .iter()
            .find(|agg| agg.name() == "WorkOrders")
            .expect("WorkOrders aggregate");
        let work_order = schema
            .entities()
            .iter()
            .find(|entity| entity.name() == "WorkOrder")
            .expect("WorkOrder entity");
        let orphan = schema
            .entities()
            .iter()
            .find(|entity| entity.name() == "Orphan")
            .expect("Orphan entity");
        let mismatched = schema
            .entities()
            .iter()
            .find(|entity| entity.name() == "Mismatched")
            .expect("Mismatched entity");

        let fleet = CanonicalValue::Uuid(uuid_bytes(0x51));
        let vehicle = CanonicalValue::Uuid(uuid_bytes(0x52));
        let vehicle_partition = vehicles_agg
            .keys()
            .partition_schema()
            .encode_partition(std::slice::from_ref(&fleet))
            .expect("vehicle partition");
        let expected_work_order_partition = work_orders_agg
            .keys()
            .partition_schema()
            .encode_partition(std::slice::from_ref(&fleet))
            .expect("work-order partition");

        // Same-route cross-aggregate lookup rebinds to WorkOrders' namespace.
        let target = derive_delete_range_target(
            schema,
            &vehicle_partition,
            work_order.id(),
            work_order.indexes()[0].id(),
            &[fleet.clone(), vehicle.clone()],
        )
        .expect("cross-aggregate delete range derives in owner namespace");
        assert_eq!(
            target.generation_target().partition_key(),
            &expected_work_order_partition
        );
        assert_ne!(
            target.generation_target().partition_key(),
            &vehicle_partition
        );

        // Missing owner fails closed (ADR-0363).
        assert_eq!(
            derive_delete_range_target(
                schema,
                &vehicle_partition,
                orphan.id(),
                orphan.indexes()[0].id(),
                &[fleet.clone(), vehicle.clone()],
            ),
            Err(CommandIndexError::internal_defect()),
            "missing aggregate owner must fail closed"
        );

        // Inconsistent partition codec fails closed (ADR-0363).
        assert_eq!(
            derive_delete_range_target(
                schema,
                &vehicle_partition,
                mismatched.id(),
                mismatched.indexes()[0].id(),
                &[fleet, vehicle],
            ),
            Err(CommandIndexError::internal_defect()),
            "inconsistent partition codec must fail closed"
        );
    }

    #[test]
    fn operational_index_values_and_storage_prefixes_share_the_sealed_codec() {
        let compiled =
            compile_contract_source(OPERATIONAL_INDEX_SOURCE).expect("operational source compiles");
        let bundle = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("operational bundle validates");
        let entity = &bundle.bundle().schema().entities()[0];
        let deleted = entity
            .indexes()
            .iter()
            .find(|index| index.name() == "by_deleted")
            .expect("presence index");
        let title = entity
            .indexes()
            .iter()
            .find(|index| index.name() == "by_title")
            .expect("text index");
        let deleted_field = entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "deleted_at")
            .expect("deleted field")
            .id();
        let title_field = entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "title")
            .expect("title field")
            .id();
        let id_field = entity
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "id")
            .expect("id field")
            .id();
        let id = CanonicalValue::Uuid([9; 16]);
        let explicit_null = CanonicalRecord::new(vec![
            (id_field, id.clone()),
            (deleted_field, CanonicalValue::Null),
        ])
        .expect("explicit-null record");
        let missing =
            CanonicalRecord::new(vec![(id_field, id.clone())]).expect("missing-field record");
        assert_eq!(
            index_values(deleted, &missing).expect("missing discriminator")[0],
            CanonicalValue::U64(riffdb_contract_ir::PRESENCE_MISSING_V1)
        );
        assert_eq!(
            index_values(deleted, &explicit_null).expect("null discriminator")[0],
            CanonicalValue::U64(riffdb_contract_ir::PRESENCE_NULL_V1)
        );

        let record = CanonicalRecord::new(vec![(id_field, id), (title_field, string("a\0title"))])
            .expect("text record");
        let values = index_values(title, &record).expect("ordered text values");
        let mut builder = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        let partition = PartitionKeyBuilder::new(AggregateTypeId::first())
            .finish()
            .expect("partition key");
        insert_generation(title, &values, &partition, &mut builder)
            .expect("storage prefix must match ordered IR prefix");
        assert_eq!(
            builder
                .finish()
                .expect("derived")
                .affected_targets
                .as_slice()
                .len(),
            1
        );
    }

    #[test]
    fn incremental_guards_reject_duplicate_deltas_and_each_exact_plus_one_bound() {
        let fixture = fixture("CreateRow", "bounds-1", ([0x21; 16], "new", 10), None);
        let generation_target =
            |index_id: IndexId| PartitionIndexTarget::new(fixture.partition.clone(), index_id);
        let derived = derive_grammar_v1_indexes(
            &fixture.resolved,
            &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                .expect("fixture input facts"),
            &fixture.evaluated,
            &fixture.current,
            &[Some(0)],
            &fixture.partition,
        )
        .expect("fixture indexes");
        let entry = derived.entry_mutations[0].clone();
        let mut duplicate = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        duplicate.push_entry(entry.clone()).expect("first key");
        assert_eq!(
            duplicate.push_entry(entry.clone()),
            Err(CommandIndexError::internal_defect())
        );

        let mut delta_limit = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        delta_limit.entry_mutations = vec![entry; MAX_INDEX_DELTAS - 1];
        delta_limit
            .push_entry(derived.entry_mutations[1].clone())
            .expect("exact delta bound");
        assert_eq!(delta_limit.entry_mutations.len(), MAX_INDEX_DELTAS);
        assert_eq!(
            delta_limit.push_entry(derived.entry_mutations[1].clone()),
            Err(CommandIndexError::internal_defect())
        );

        assert!(IndexDerivationBuilder::new(MAX_COMMAND_READ_TARGETS, 0, 0).is_ok());
        assert_eq!(
            IndexDerivationBuilder::new(MAX_COMMAND_READ_TARGETS, 1, 0)
                .err()
                .expect("positions over limit"),
            CommandIndexError::internal_defect()
        );
        let position_limit = IndexDerivationBuilder::new(MAX_COMMAND_READ_TARGETS, 0, 0)
            .expect("exact ordinary read positions");
        assert_eq!(
            position_limit.validation_positions,
            MAX_COMMAND_READ_TARGETS
        );

        let mut target_limit = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        let exact_work_targets = MAX_INDEX_WORK_UNITS / 2;
        for raw in 1..=u32::try_from(exact_work_targets).expect("u32 bound") {
            target_limit
                .insert_target(generation_target(IndexId::new(raw).expect("index ID")))
                .expect("exact affected-target bound");
        }
        assert_eq!(target_limit.affected_targets.len(), exact_work_targets);
        assert_eq!(
            target_limit.insert_target(generation_target(
                IndexId::new(u32::try_from(exact_work_targets + 1).expect("u32 bound"),)
                    .expect("index ID"),
            )),
            Err(CommandIndexError::internal_defect())
        );

        let exact_byte_target = generation_target(IndexId::first());
        let observation_bytes = exact_byte_target.partition_key().as_bytes().len()
            + INDEX_RANGE_TARGET_FIXED_BYTES_V1
            + MAX_INDEX_EPOCH_POSITION_BYTES_V1;
        let mut byte_limit = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        byte_limit.affected_current_semantic_bytes = MAX_READ_SNAPSHOT_BYTES - observation_bytes;
        byte_limit
            .insert_target(exact_byte_target)
            .expect("exact affected-current byte bound");
        assert_eq!(
            byte_limit.affected_current_semantic_bytes,
            MAX_READ_SNAPSHOT_BYTES
        );
        assert_eq!(
            byte_limit.insert_target(generation_target(IndexId::new(2).expect("index ID"))),
            Err(CommandIndexError::internal_defect())
        );
    }

    #[test]
    fn zero_mutation_and_missing_index_field_fail_closed() {
        let fixture = fixture("CreateRow", "invalid-1", ([0x21; 16], "new", 10), None);
        let empty = EvaluatedCommand::new(
            &ReadSnapshot::new(
                &SnapshotRequest::new(
                    fixture.resolved.reference().clone(),
                    fixture
                        .evaluated
                        .validation_request()
                        .binding_targets()
                        .to_vec(),
                    Vec::new(),
                    Vec::new(),
                )
                .expect("request"),
                None,
                fixture.current.bindings().to_vec(),
                Vec::new(),
                Vec::new(),
            )
            .expect("snapshot"),
            Vec::new(),
            fixture.evaluated.event_intents().to_vec(),
            fixture.evaluated.outcome().clone(),
            EvaluationBudget::v1(),
        )
        .expect("structural zero-mutation candidate");
        assert_eq!(
            derive_grammar_v1_indexes(
                &fixture.resolved,
                &derive_input_command_facts(fixture.resolved.plan(), fixture.input.clone())
                    .expect("fixture input facts"),
                &empty,
                &fixture.current,
                &[None],
                &fixture.partition,
            )
            .err(),
            Some(CommandIndexError::internal_defect())
        );

        let index = index(&fixture, "by_score");
        let missing = CanonicalRecord::new(Vec::new()).expect("empty record");
        assert_eq!(
            index_values(index, &missing),
            Err(CommandIndexError::internal_defect())
        );
    }

    #[test]
    fn intra_command_duplicate_unique_prefix_marks_unique_conflict() {
        let mut builder = IndexDerivationBuilder::new(0, 0, 0).expect("builder");
        let partition = PartitionKeyBuilder::new(AggregateTypeId::first())
            .finish()
            .expect("partition");
        let index_id = IndexId::new(1).expect("index");
        let mut prefix_builder = IndexRangePrefixBuilder::new(index_id);
        prefix_builder.push_u64(42).expect("u64");
        let prefix = IndexRangeTarget::new(partition, prefix_builder.finish());

        let mut entity_a = riffdb_types::EntityKeyBuilder::new(riffdb_types::EntityTypeId::first());
        entity_a.push_u64(1).expect("id a");
        let mut entity_b = riffdb_types::EntityKeyBuilder::new(riffdb_types::EntityTypeId::first());
        entity_b.push_u64(2).expect("id b");

        let mut entry_a = IndexEntryKeyBuilder::new(index_id);
        entry_a.push_u64(42).expect("u64");
        let entry_a = entry_a
            .finish(entity_a.finish().expect("entity a"))
            .expect("entry a");
        let mut entry_b = IndexEntryKeyBuilder::new(index_id);
        entry_b.push_u64(42).expect("u64");
        let entry_b = entry_b
            .finish(entity_b.finish().expect("entity b"))
            .expect("entry b");

        let first = UniqueIndexTarget::new(prefix.clone(), entry_a).expect("first unique");
        let second = UniqueIndexTarget::new(prefix, entry_b).expect("second unique");
        builder.insert_unique(first).expect("insert first unique");
        builder
            .insert_unique(second)
            .expect("duplicate unique prefix marks intra-command conflict (F-72)");
        let derived = builder.finish().expect("finish");
        assert!(derived.intra_command_unique_conflict);
    }
}
