//! Catalog-proved, process-local command record materialization.

#[path = "materialization_provider_admission.rs"]
mod provider_admission;
pub use provider_admission::ProviderDerivedEntityMaterializationErrorV1;
#[cfg(test)]
use provider_admission::materialize_derived_record_admitted_v1;

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;

use riffdb_contract_ir::{
    BindingMode, DeleteCheckModeV1, EntitySchema, KeySchema, MAX_DECLARATIONS_PER_KIND,
    RecordSchema, SchemaIr, ValueType, ValueTypeTag,
};
use riffdb_invariant::derive_input_command_facts;
use riffdb_storage_api::{
    EntityObservation, EntityObservationPosition, EntityTarget, ReadDependencies, ReadDependency,
    ReadSnapshot, StorageValueError, StoredEntityRecordV1, TransactionCurrentState,
};
use riffdb_types::{
    CanonicalEncodedValueV1, CanonicalRecord, CanonicalValue, CanonicalValueShapeV1,
    ContractVersion, DecimalSpec, EntityKey, FieldId, MAX_CANONICAL_DOCUMENT_BYTES,
    MAX_DECIMAL_PRECISION, MAX_RECORD_FIELDS, borrow_canonical_record_fields_v1,
};

use crate::ResolvedExecutablePlan;
use crate::lineage::{LineageMaterializationProof, RecordOwnerV1, WriterRelation};

const CANONICAL_NULL_FIELD_BYTES_V1: usize = 4 + 1 + 1;
const MAX_MATERIALIZATION_MASK_BYTES_V1: usize =
    riffdb_storage_api::MAX_COMMAND_READ_TARGETS * MAX_DECLARATIONS_PER_KIND.div_ceil(8);

const _: () = assert!(CANONICAL_NULL_FIELD_BYTES_V1 == 6);
const _: () = assert!(MAX_MATERIALIZATION_MASK_BYTES_V1 == 2_097_152);

/// Stable classification for catalog-owned command materialization failures.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CommandSnapshotMaterializationErrorKind {
    /// Snapshot structure, lineage authority, or retained proof state was invalid.
    Integrity,
    /// A descendant writer committed a schema value (such as an added enum
    /// variant) that is valid in `active_contract_version` (`v_active`) but
    /// unrepresentable in the executing predecessor plan (`v_old`).
    ContractMismatch {
        /// Currently active contract version for the lineage.
        active_contract_version: ContractVersion,
    },
}

impl CommandSnapshotMaterializationErrorKind {
    /// Returns fixed safe text without record, key, contract, or proof details.
    #[must_use]
    pub const fn safe_message(self) -> &'static str {
        match self {
            Self::Integrity => "command snapshot materialization integrity failure",
            Self::ContractMismatch { .. } => {
                "command snapshot materialization requires refreshing the contract"
            }
        }
    }
}

/// A typed redaction-safe command materialization failure.
#[derive(Clone, Eq, PartialEq)]
pub struct CommandSnapshotMaterializationError {
    kind: CommandSnapshotMaterializationErrorKind,
}

impl CommandSnapshotMaterializationError {
    const fn integrity() -> Self {
        Self {
            kind: CommandSnapshotMaterializationErrorKind::Integrity,
        }
    }

    const fn contract_mismatch(active_contract_version: ContractVersion) -> Self {
        Self {
            kind: CommandSnapshotMaterializationErrorKind::ContractMismatch {
                active_contract_version,
            },
        }
    }

    /// Returns the stable failure classification.
    #[must_use]
    pub const fn kind(&self) -> CommandSnapshotMaterializationErrorKind {
        self.kind
    }
}

impl From<StorageValueError> for CommandSnapshotMaterializationError {
    fn from(_: StorageValueError) -> Self {
        Self::integrity()
    }
}

impl fmt::Debug for CommandSnapshotMaterializationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CommandSnapshotMaterializationError")
            .field("kind", &self.kind)
            .finish()
    }
}

impl fmt::Display for CommandSnapshotMaterializationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.kind.safe_message())
    }
}

impl Error for CommandSnapshotMaterializationError {}

/// Catalog's closed result after validating and charging one raw command snapshot.
pub enum CommandSnapshotMaterialization {
    /// A complete lineage-normalized snapshot is ready for deterministic evaluation.
    Ready(MaterializedCommandSnapshot),
    /// Valid null expansion exceeded a command materialization limit.
    ResourceLimit(CommandSnapshotResourceLimitEvidence),
}

impl fmt::Debug for CommandSnapshotMaterialization {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ready(_) => {
                formatter.write_str("CommandSnapshotMaterialization::Ready([REDACTED])")
            }
            Self::ResourceLimit(_) => {
                formatter.write_str("CommandSnapshotMaterialization::ResourceLimit([REDACTED])")
            }
        }
    }
}

/// A complete normalized snapshot and the sole masks authorized for its recheck.
pub struct MaterializedCommandSnapshot {
    resolved_plan: ResolvedExecutablePlan,
    snapshot: ReadSnapshot,
    masks: SnapshotMasks,
    positions: SnapshotPositionMap,
}

impl MaterializedCommandSnapshot {
    /// Borrows the exact checked plan and its shared lineage proof.
    #[must_use]
    pub const fn resolved_plan(&self) -> &ResolvedExecutablePlan {
        &self.resolved_plan
    }

    /// Borrows the complete normalized snapshot accepted by the runtime.
    #[must_use]
    pub const fn snapshot(&self) -> &ReadSnapshot {
        &self.snapshot
    }

    /// Compares dependencies first, proves raw equality, and reapplies retained masks.
    pub fn materialize_transaction_current(
        &self,
        raw: TransactionCurrentState,
    ) -> Result<TransactionCurrentMaterialization, CommandSnapshotMaterializationError> {
        if compare_current_dependencies(&self.snapshot, &raw)? {
            return Ok(TransactionCurrentMaterialization::DependencyChanged);
        }
        // Unchanged dependencies prove every hidden row is still the exact
        // version the snapshot hid; the read answered it absent already.
        verify_current_against_normalized(
            &self.resolved_plan,
            &self.positions,
            &self.snapshot,
            &self.masks,
            &raw,
        )?;
        let state =
            normalize_transaction_current(&self.resolved_plan, &self.positions, &self.masks, raw)?;
        if state.bindings() != self.snapshot.bindings()
            || state.root_validations() != self.snapshot.root_validations()
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        Ok(TransactionCurrentMaterialization::Ready(
            MaterializedTransactionCurrentState { state },
        ))
    }
}

impl fmt::Debug for MaterializedCommandSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MaterializedCommandSnapshot([REDACTED])")
    }
}

/// Result of dependency-first transaction-current materialization.
pub enum TransactionCurrentMaterialization {
    /// At least one canonical absence, version, or range epoch changed.
    DependencyChanged,
    /// Dependencies and raw physical records were exact and masks were reapplied.
    Ready(MaterializedTransactionCurrentState),
}

impl fmt::Debug for TransactionCurrentMaterialization {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DependencyChanged => {
                formatter.write_str("TransactionCurrentMaterialization::DependencyChanged")
            }
            Self::Ready(_) => {
                formatter.write_str("TransactionCurrentMaterialization::Ready([REDACTED])")
            }
        }
    }
}

/// Opaque normalized transaction-current values for commit-time semantic use.
pub struct MaterializedTransactionCurrentState {
    state: TransactionCurrentState,
}

impl MaterializedTransactionCurrentState {
    /// Borrows the complete normalized current state.
    #[must_use]
    pub const fn state(&self) -> &TransactionCurrentState {
        &self.state
    }
}

impl fmt::Debug for MaterializedTransactionCurrentState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MaterializedTransactionCurrentState([REDACTED])")
    }
}

/// Minimal evidence retained after valid proof-authorized expansion overflow.
pub struct CommandSnapshotResourceLimitEvidence {
    resolved_plan: ResolvedExecutablePlan,
    raw_snapshot: ReadSnapshot,
    positions: SnapshotPositionMap,
}

impl CommandSnapshotResourceLimitEvidence {
    /// Borrows the exact checked plan and proof used for the failed expansion.
    #[must_use]
    pub const fn resolved_plan(&self) -> &ResolvedExecutablePlan {
        &self.resolved_plan
    }

    /// Borrows the original bounded raw snapshot; no normalized value is retained.
    #[must_use]
    pub const fn raw_snapshot(&self) -> &ReadSnapshot {
        &self.raw_snapshot
    }

    /// Rechecks dependencies, exact raw observations, and deterministic overflow.
    pub fn recheck_transaction_current(
        &self,
        raw: TransactionCurrentState,
    ) -> Result<ResourceLimitRecheck, CommandSnapshotMaterializationError> {
        if compare_current_dependencies(&self.raw_snapshot, &raw)? {
            return Ok(ResourceLimitRecheck::DependencyChanged);
        }
        verify_current_against_raw(&self.raw_snapshot, &raw)?;
        validate_snapshot_shape(&self.resolved_plan, &self.positions, &self.raw_snapshot)?;
        match analyze_snapshot(&self.resolved_plan, &self.positions, &self.raw_snapshot)? {
            SnapshotAnalysis::Ready(_) => Err(CommandSnapshotMaterializationError::integrity()),
            SnapshotAnalysis::ResourceLimit => Ok(ResourceLimitRecheck::Confirmed),
        }
    }
}

impl fmt::Debug for CommandSnapshotResourceLimitEvidence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandSnapshotResourceLimitEvidence([REDACTED])")
    }
}

/// Closed result of transaction-current resource-limit evidence revalidation.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum ResourceLimitRecheck {
    /// At least one canonical absence, version, or range epoch changed.
    DependencyChanged,
    /// Exact raw evidence reproduced the same valid expansion overflow.
    Confirmed,
}

impl ResolvedExecutablePlan {
    /// Validates, charges, and normalizes one storage-owned raw command snapshot.
    ///
    /// Rows a row policy hides were already answered absent and charged as
    /// missing keys by the read view that read them (ADR-0424 Amendment 1).
    pub fn materialize_command_snapshot(
        self,
        raw: ReadSnapshot,
    ) -> Result<CommandSnapshotMaterialization, CommandSnapshotMaterializationError> {
        let positions = SnapshotPositionMap::ordinary(&self);
        self.materialize_command_snapshot_with_positions(positions, raw)
    }

    /// The observation positions of one snapshot request, for deciding its
    /// present rows inside the read view (ADR-0424 Amendment 1).
    ///
    /// `input` is the canonical command input of a mutation; `None` gives a
    /// read-only command's ordinary positions. `request` is the exact request
    /// being read, after any indexed-selection resolution.
    pub fn command_policy_positions(
        &self,
        input: Option<&CanonicalRecord>,
        request: &riffdb_storage_api::SnapshotRequest,
    ) -> Result<CommandPolicyPositions, CommandSnapshotMaterializationError> {
        let positions = match input {
            Some(input) => SnapshotPositionMap::from_input_request(self, input, request)?,
            None => SnapshotPositionMap::ordinary(self),
        };
        Ok(CommandPolicyPositions { positions })
    }

    /// The plan index of the binding or root-validation read at `position`.
    #[must_use]
    pub fn command_policy_plan_index(
        &self,
        positions: &CommandPolicyPositions,
        position: EntityObservationPosition,
    ) -> Option<usize> {
        positions.positions.plan_index(position).ok()
    }

    /// One present cascade predecessor with its lineage-normalized fields,
    /// for its Read decision (ADR-0424 Amendment 2 item 3). Like
    /// [`Self::command_policy_observation`] it is not charged against the
    /// snapshot limits.
    pub fn command_policy_cascade_observation(
        &self,
        index: usize,
        record: &StoredEntityRecordV1,
        requested: &[FieldId],
    ) -> Result<CommandPolicyObservationV1, CommandSnapshotMaterializationError> {
        let entity = self
            .bundle()
            .bundle()
            .schema()
            .entity(record.target().entity_type_id())
            .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
        validate_entity_record_key(entity, record)?;
        Ok(CommandPolicyObservationV1 {
            position: EntityObservationPosition::CascadePredecessor(index),
            plan_index: index,
            entity_type: entity.id(),
            fields: projected_policy_fields(self, entity, record, requested)?,
        })
    }

    /// One present binding or root-validation row with its lineage-normalized
    /// fields, for row-policy observation authority (ADR-0424 decision 1).
    ///
    /// The record is normalized on its own and is not charged against the
    /// snapshot limits, so a row a policy hides cannot make the command's
    /// answer depend on its size.
    pub fn command_policy_observation(
        &self,
        positions: &CommandPolicyPositions,
        position: EntityObservationPosition,
        record: &StoredEntityRecordV1,
        requested: &[FieldId],
    ) -> Result<CommandPolicyObservationV1, CommandSnapshotMaterializationError> {
        policy_observation(self, &positions.positions, position, record, requested)
    }

    /// Validates and normalizes a mutation snapshot using its exact input-derived
    /// concrete binding positions.
    ///
    /// Collection plans have one compiler template but many concrete snapshot
    /// slots. The position map is re-derived here from the sealed plan and
    /// canonical input; callers cannot submit binding indices, keys, or range
    /// counts.
    pub fn materialize_command_snapshot_for_input(
        self,
        input: &CanonicalRecord,
        raw: ReadSnapshot,
    ) -> Result<CommandSnapshotMaterialization, CommandSnapshotMaterializationError> {
        let positions = SnapshotPositionMap::from_input(&self, input, &raw)?;
        self.materialize_command_snapshot_with_positions(positions, raw)
    }

    fn materialize_command_snapshot_with_positions(
        self,
        mut positions: SnapshotPositionMap,
        raw: ReadSnapshot,
    ) -> Result<CommandSnapshotMaterialization, CommandSnapshotMaterializationError> {
        positions.retain_cascade_positions(&raw)?;
        validate_snapshot_shape(&self, &positions, &raw)?;
        match analyze_snapshot(&self, &positions, &raw)? {
            SnapshotAnalysis::Ready(masks) => {
                let snapshot = normalize_snapshot(&self, &positions, &masks, raw)?;
                Ok(CommandSnapshotMaterialization::Ready(
                    MaterializedCommandSnapshot {
                        resolved_plan: self,
                        snapshot,
                        masks,
                        positions,
                    },
                ))
            }
            SnapshotAnalysis::ResourceLimit => Ok(CommandSnapshotMaterialization::ResourceLimit(
                CommandSnapshotResourceLimitEvidence {
                    resolved_plan: self,
                    raw_snapshot: raw,
                    positions,
                },
            )),
        }
    }
}

/// The observation positions of one snapshot request; see
/// [`ResolvedExecutablePlan::command_policy_positions`].
pub struct CommandPolicyPositions {
    positions: SnapshotPositionMap,
}

impl fmt::Debug for CommandPolicyPositions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("CommandPolicyPositions([REDACTED])")
    }
}

/// One present observation offered to row-policy observation authority.
///
/// The fields are the lineage-normalized record the runtime would see. The
/// value is redacted from `Debug` and carries no storage structure.
pub struct CommandPolicyObservationV1 {
    position: EntityObservationPosition,
    plan_index: usize,
    entity_type: riffdb_types::EntityTypeId,
    fields: CanonicalRecord,
}

impl CommandPolicyObservationV1 {
    /// Snapshot position of the observation.
    #[must_use]
    pub const fn position(&self) -> EntityObservationPosition {
        self.position
    }

    /// Plan index of its binding or root-validation read.
    #[must_use]
    pub const fn plan_index(&self) -> usize {
        self.plan_index
    }

    /// Observed entity type.
    #[must_use]
    pub const fn entity_type(&self) -> riffdb_types::EntityTypeId {
        self.entity_type
    }

    /// Consumes the observation to return its lineage-normalized policy fields.
    #[must_use]
    pub fn into_fields(self) -> CanonicalRecord {
        self.fields
    }
}

impl fmt::Debug for CommandPolicyObservationV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CommandPolicyObservationV1")
            .field("position", &self.position)
            .field("entity_type", &self.entity_type)
            .field("fields", &"[REDACTED]")
            .finish()
    }
}

fn policy_observation(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
    record: &StoredEntityRecordV1,
    requested: &[FieldId],
) -> Result<CommandPolicyObservationV1, CommandSnapshotMaterializationError> {
    if matches!(position, EntityObservationPosition::CascadePredecessor(_)) {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    let entity = entity_at_position(resolved, positions, position)?;
    if record.target().entity_type_id() != entity.id() {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    validate_record_key(resolved, positions, position, entity, record)?;
    Ok(CommandPolicyObservationV1 {
        position,
        plan_index: positions.plan_index(position)?,
        entity_type: entity.id(),
        fields: projected_policy_fields(resolved, entity, record, requested)?,
    })
}

fn projected_policy_fields(
    resolved: &ResolvedExecutablePlan,
    entity: &EntitySchema,
    record: &StoredEntityRecordV1,
    requested: &[FieldId],
) -> Result<CanonicalRecord, CommandSnapshotMaterializationError> {
    let analysis = analyze_record_fields(resolved, entity, record)?;
    let projected = record
        .project_fields(requested)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    let null_fill: Vec<FieldId> = analysis
        .mask
        .as_ref()
        .map(|mask| {
            entity
                .record()
                .fields()
                .iter()
                .enumerate()
                .filter(|(position, _)| mask.contains(*position))
                .map(|(_, field)| field.id())
                .collect()
        })
        .unwrap_or_default();
    riffdb_query_ir::normalize_absent_fields_record_v1(projected.fields(), requested, &null_fill)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())
}

struct InsertedNullMask {
    canonical_bits: Box<[u8]>,
}

impl InsertedNullMask {
    fn from_positions(
        field_count: usize,
        positions: &[usize],
    ) -> Result<Self, CommandSnapshotMaterializationError> {
        if positions.is_empty() {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        let mut canonical_bits = vec![0u8; field_count.div_ceil(8)];
        for position in positions {
            let byte = canonical_bits
                .get_mut(position / 8)
                .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
            *byte |= 1 << (position % 8);
        }
        let mask = Self {
            canonical_bits: canonical_bits.into_boxed_slice(),
        };
        if !mask.has_canonical_shape(field_count) {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        Ok(mask)
    }

    fn contains(&self, position: usize) -> bool {
        self.canonical_bits
            .get(position / 8)
            .is_some_and(|byte| byte & (1 << (position % 8)) != 0)
    }

    fn semantic_bytes(&self) -> usize {
        self.canonical_bits.len()
    }

    fn has_canonical_shape(&self, field_count: usize) -> bool {
        if self.canonical_bits.is_empty()
            || self.canonical_bits.len() != field_count.div_ceil(8)
            || !self.canonical_bits.iter().any(|byte| *byte != 0)
        {
            return false;
        }
        let used_bits = field_count % 8;
        used_bits == 0
            || self
                .canonical_bits
                .last()
                .is_some_and(|last| last & !((1u8 << used_bits) - 1) == 0)
    }
}

impl fmt::Debug for InsertedNullMask {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("InsertedNullMask([REDACTED])")
    }
}

struct SnapshotMasks {
    bindings: Box<[Option<InsertedNullMask>]>,
    root_validations: Box<[Option<InsertedNullMask>]>,
    cascade_predecessors: Box<[Option<InsertedNullMask>]>,
}

enum SnapshotAnalysis {
    Ready(SnapshotMasks),
    ResourceLimit,
}

struct SnapshotPositionMap {
    binding_plan_indices: Box<[usize]>,
    binding_keys: Option<Box<[EntityKey]>>,
    root_plan_indices: Box<[usize]>,
    root_keys: Option<Box<[EntityKey]>>,
    cascade_entity_types: Box<[riffdb_types::EntityTypeId]>,
    cascade_keys: Box<[EntityKey]>,
    expected_ranges: usize,
}

impl SnapshotPositionMap {
    fn ordinary(resolved: &ResolvedExecutablePlan) -> Self {
        Self {
            binding_plan_indices: (0..resolved.plan().bindings().len()).collect(),
            binding_keys: None,
            root_plan_indices: (0..resolved.plan().root_validation_reads().len()).collect(),
            root_keys: None,
            cascade_entity_types: Box::new([]),
            cascade_keys: Box::new([]),
            expected_ranges: 0,
        }
    }

    fn from_input(
        resolved: &ResolvedExecutablePlan,
        input: &CanonicalRecord,
        snapshot: &ReadSnapshot,
    ) -> Result<Self, CommandSnapshotMaterializationError> {
        Self::from_input_selecting(resolved, input, |selection, _| {
            selection
                .selected_key(snapshot)
                .map(Option::<&EntityKey>::cloned)
                .map_err(|_| CommandSnapshotMaterializationError::integrity())
        })
    }

    /// Positions of the exact request a read view reads: an indexed selection
    /// is already resolved there, so its selected key is the request's
    /// selected binding target when it has one.
    fn from_input_request(
        resolved: &ResolvedExecutablePlan,
        input: &CanonicalRecord,
        request: &riffdb_storage_api::SnapshotRequest,
    ) -> Result<Self, CommandSnapshotMaterializationError> {
        let map = Self::from_input_selecting(resolved, input, |_, input_facts| {
            let (binding, _) = resolved
                .plan()
                .indexed_selection()
                .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
            let unresolved = input_facts.binding_entity_keys().len();
            match request.binding_targets().len() {
                count if count == unresolved => Ok(None),
                count if Some(count) == unresolved.checked_add(1) => request
                    .binding_targets()
                    .get(binding.id().get() as usize)
                    .map(|target| Some(target.key().clone()))
                    .ok_or_else(CommandSnapshotMaterializationError::integrity),
                _ => Err(CommandSnapshotMaterializationError::integrity()),
            }
        })?;
        let keys_match = |keys: &Option<Box<[EntityKey]>>, targets: &[EntityTarget]| {
            keys.as_ref().is_some_and(|keys| {
                keys.len() == targets.len()
                    && keys
                        .iter()
                        .zip(targets)
                        .all(|(key, target)| key == target.key())
            })
        };
        if !keys_match(&map.binding_keys, request.binding_targets())
            || !keys_match(&map.root_keys, request.root_validation_targets())
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        Ok(map)
    }

    fn from_input_selecting(
        resolved: &ResolvedExecutablePlan,
        input: &CanonicalRecord,
        select: impl FnOnce(
            &riffdb_storage_api::IndexedSelectionRequest,
            &riffdb_invariant::InputDerivedCommandFacts,
        ) -> Result<Option<EntityKey>, CommandSnapshotMaterializationError>,
    ) -> Result<Self, CommandSnapshotMaterializationError> {
        let input_facts = derive_input_command_facts(resolved.plan(), input.clone())
            .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
        let selected_facts;
        let facts: &riffdb_invariant::CommandTargetFacts =
            if resolved.plan().indexed_selection().is_some() {
                let selection = riffdb_storage_api::IndexedSelectionRequest::from_plan(
                    resolved.plan(),
                    resolved.bundle().bundle().schema(),
                    input_facts.partition_key().clone(),
                    input_facts
                        .selection_prefix_values()
                        .ok_or_else(CommandSnapshotMaterializationError::integrity)?,
                )
                .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
                let selected = select(&selection, &input_facts)?;
                let selected = selected.as_ref();
                selected_facts = riffdb_invariant::resolve_selected_command_targets(
                    resolved.plan(),
                    resolved.bundle().bundle().schema(),
                    &input_facts,
                    selected,
                )
                .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
                &selected_facts
            } else {
                &input_facts
            };
        if facts.binding_plan_indices().len() != facts.binding_entity_keys().len()
            || facts.root_validation_plan_indices().len()
                != facts.root_validation_entity_keys().len()
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        let binding_plan_indices = facts
            .binding_plan_indices()
            .iter()
            .map(|index| {
                usize::try_from(*index)
                    .map_err(|_| CommandSnapshotMaterializationError::integrity())
            })
            .collect::<Result<Box<[_]>, _>>()?;
        let root_plan_indices = facts
            .root_validation_plan_indices()
            .iter()
            .map(|index| {
                usize::try_from(*index)
                    .map_err(|_| CommandSnapshotMaterializationError::integrity())
            })
            .collect::<Result<Box<[_]>, _>>()?;
        let mut expected_ranges = usize::from(resolved.plan().indexed_selection().is_some());
        for plan_index in &binding_plan_indices {
            let binding = resolved
                .plan()
                .bindings()
                .get(*plan_index)
                .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
            if binding.mode() != BindingMode::Delete {
                continue;
            }
            let check = resolved
                .plan()
                .delete_checks()
                .iter()
                .find(|check| check.binding() == binding.id())
                .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
            let additional_ranges = match check.mode() {
                DeleteCheckModeV1::Restrict { .. } => 1,
                DeleteCheckModeV1::Cascade { relationships } => relationships.len(),
                DeleteCheckModeV1::NoInbound => 0,
            };
            if additional_ranges != 0 {
                expected_ranges = expected_ranges
                    .checked_add(additional_ranges)
                    .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
            }
        }
        Ok(Self {
            binding_plan_indices,
            binding_keys: Some(facts.binding_entity_keys().to_vec().into_boxed_slice()),
            root_plan_indices,
            root_keys: Some(
                facts
                    .root_validation_entity_keys()
                    .to_vec()
                    .into_boxed_slice(),
            ),
            cascade_entity_types: Box::new([]),
            cascade_keys: Box::new([]),
            expected_ranges,
        })
    }

    fn retain_cascade_positions(
        &mut self,
        snapshot: &ReadSnapshot,
    ) -> Result<(), CommandSnapshotMaterializationError> {
        if !self.cascade_entity_types.is_empty() || !self.cascade_keys.is_empty() {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        self.cascade_entity_types = snapshot
            .cascade_predecessors()
            .iter()
            .map(|observation| observation.target().entity_type_id())
            .collect();
        self.cascade_keys = snapshot
            .cascade_predecessors()
            .iter()
            .map(|observation| observation.target().key().clone())
            .collect();
        Ok(())
    }

    fn plan_index(
        &self,
        position: EntityObservationPosition,
    ) -> Result<usize, CommandSnapshotMaterializationError> {
        match position {
            EntityObservationPosition::Binding(index) => self.binding_plan_indices.get(index),
            EntityObservationPosition::RootValidation(index) => self.root_plan_indices.get(index),
            EntityObservationPosition::CascadePredecessor(_) => None,
        }
        .copied()
        .ok_or_else(CommandSnapshotMaterializationError::integrity)
    }

    fn expected_key(&self, position: EntityObservationPosition) -> Option<&EntityKey> {
        match position {
            EntityObservationPosition::Binding(index) => {
                self.binding_keys.as_ref().and_then(|keys| keys.get(index))
            }
            EntityObservationPosition::RootValidation(index) => {
                self.root_keys.as_ref().and_then(|keys| keys.get(index))
            }
            EntityObservationPosition::CascadePredecessor(index) => self.cascade_keys.get(index),
        }
    }
}

impl fmt::Debug for SnapshotPositionMap {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SnapshotPositionMap([REDACTED])")
    }
}

struct RecordAnalysis {
    mask: Option<InsertedNullMask>,
    inserted_fields: usize,
    record_limit_exceeded: bool,
}

fn validate_snapshot_shape(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    snapshot: &ReadSnapshot,
) -> Result<(), CommandSnapshotMaterializationError> {
    if snapshot.plan() != resolved.reference()
        || snapshot.bindings().len() != positions.binding_plan_indices.len()
        || snapshot.root_validations().len() != positions.root_plan_indices.len()
        || snapshot.cascade_predecessors().len() != positions.cascade_entity_types.len()
        || snapshot.ranges().len() != positions.expected_ranges
    {
        return Err(CommandSnapshotMaterializationError::integrity());
    }

    for (index, observation) in snapshot.bindings().iter().enumerate() {
        let position = EntityObservationPosition::Binding(index);
        let binding = resolved
            .plan()
            .bindings()
            .get(positions.plan_index(position)?)
            .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
        if observation.target().entity_type_id() != binding.entity_type()
            || positions
                .expected_key(position)
                .is_some_and(|key| observation.target().key() != key)
            || executing_schema(resolved, binding.entity_type()).is_err()
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    for (index, observation) in snapshot.root_validations().iter().enumerate() {
        let position = EntityObservationPosition::RootValidation(index);
        let root = resolved
            .plan()
            .root_validation_reads()
            .get(positions.plan_index(position)?)
            .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
        if observation.target().entity_type_id() != root.entity_type()
            || positions
                .expected_key(position)
                .is_some_and(|key| observation.target().key() != key)
            || executing_schema(resolved, root.entity_type()).is_err()
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    for (index, observation) in snapshot.cascade_predecessors().iter().enumerate() {
        let position = EntityObservationPosition::CascadePredecessor(index);
        let entity_type = positions
            .cascade_entity_types
            .get(index)
            .copied()
            .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
        if observation.target().entity_type_id() != entity_type
            || positions.expected_key(position) != Some(observation.target().key())
            || executing_schema(resolved, entity_type).is_err()
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }

    // A binding or root-validation row the read view hid answers absent and
    // retains its present version as its dependency (ADR-0424 Amendment 1).
    let hidden_or_observed = |observation: &EntityObservation| match observation {
        EntityObservation::Absent(target) => {
            match snapshot.read_dependencies().entity_expectation(target) {
                Some(expected @ riffdb_storage_api::ExpectedEntityState::Present(_)) => {
                    ReadDependency::EntityObservation {
                        target: target.clone(),
                        expected,
                    }
                }
                _ => ReadDependency::from_entity(observation),
            }
        }
        EntityObservation::Present(_) => ReadDependency::from_entity(observation),
    };
    if !snapshot.passed_over_selection_targets().is_empty() {
        let Some((selection_binding, _)) = resolved.plan().indexed_selection() else {
            return Err(CommandSnapshotMaterializationError::integrity());
        };
        if snapshot
            .passed_over_selection_targets()
            .iter()
            .any(|target| target.entity_type_id() != selection_binding.entity_type())
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    let reconstructed = ReadDependencies::new(
        snapshot
            .bindings()
            .iter()
            .chain(snapshot.root_validations())
            .map(hidden_or_observed)
            .chain(
                // A cascade predecessor past a cut-off was never read and
                // has no dependency; one released by it keeps its version
                // (ADR-0424 Amendment 2).
                snapshot
                    .cascade_predecessors()
                    .iter()
                    .enumerate()
                    .filter(|(position, _)| {
                        snapshot
                            .unread_cascade_positions()
                            .binary_search(position)
                            .is_err()
                    })
                    .map(|(_, observation)| hidden_or_observed(observation)),
            )
            .chain(
                snapshot
                    .passed_over_selection_targets()
                    .iter()
                    .filter_map(|target| {
                        match snapshot.read_dependencies().entity_expectation(target) {
                            Some(
                                expected @ riffdb_storage_api::ExpectedEntityState::Present(_),
                            ) => Some(ReadDependency::EntityObservation {
                                target: target.clone(),
                                expected,
                            }),
                            _ => None,
                        }
                    }),
            )
            .chain(snapshot.ranges().iter().map(ReadDependency::from_range)),
    )?;
    if &reconstructed != snapshot.read_dependencies() {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    let mut physical_by_target = BTreeMap::new();
    for observation in snapshot
        .bindings()
        .iter()
        .chain(snapshot.root_validations())
        .chain(snapshot.cascade_predecessors())
    {
        if physical_by_target
            .insert(observation.target(), observation)
            .is_some_and(|prior| prior != observation)
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    Ok(())
}

fn analyze_snapshot(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    snapshot: &ReadSnapshot,
) -> Result<SnapshotAnalysis, CommandSnapshotMaterializationError> {
    let mut binding_masks = Vec::with_capacity(snapshot.bindings().len());
    let mut root_masks = Vec::with_capacity(snapshot.root_validations().len());
    let mut cascade_masks = Vec::with_capacity(snapshot.cascade_predecessors().len());
    let mut combined_bytes = snapshot.semantic_bytes();
    let mut structural_mask_bytes = 0usize;
    let mut resource_limit = false;

    for (position, observation) in snapshot.bindings().iter().enumerate() {
        let analysis = analyze_observation(
            resolved,
            positions,
            EntityObservationPosition::Binding(position),
            observation,
        )?;
        retain_analysis(
            analysis,
            &mut binding_masks,
            &mut root_masks,
            &mut cascade_masks,
            &mut combined_bytes,
            &mut structural_mask_bytes,
            &mut resource_limit,
        )?;
    }
    for (position, observation) in snapshot.root_validations().iter().enumerate() {
        let analysis = analyze_observation(
            resolved,
            positions,
            EntityObservationPosition::RootValidation(position),
            observation,
        )?;
        retain_analysis(
            analysis,
            &mut root_masks,
            &mut binding_masks,
            &mut cascade_masks,
            &mut combined_bytes,
            &mut structural_mask_bytes,
            &mut resource_limit,
        )?;
    }
    for (position, observation) in snapshot.cascade_predecessors().iter().enumerate() {
        // A predecessor withheld by a cut-off, never read or released to its
        // version, has no fields to analyze (ADR-0424 Amendment 2 item 4).
        if let EntityObservation::Absent(target) = observation
            && (snapshot
                .unread_cascade_positions()
                .binary_search(&position)
                .is_ok()
                || matches!(
                    snapshot.read_dependencies().entity_expectation(target),
                    Some(riffdb_storage_api::ExpectedEntityState::Present(_))
                ))
        {
            retain_analysis(
                RecordAnalysis {
                    mask: None,
                    inserted_fields: 0,
                    record_limit_exceeded: false,
                },
                &mut cascade_masks,
                &mut binding_masks,
                &mut root_masks,
                &mut combined_bytes,
                &mut structural_mask_bytes,
                &mut resource_limit,
            )?;
            continue;
        }
        let mut analysis = analyze_observation(
            resolved,
            positions,
            EntityObservationPosition::CascadePredecessor(position),
            observation,
        )?;
        // A hidden predecessor held for its delete record is charged outside
        // the read state, so neither its lineage nulls nor its mask are
        // charged (ADR-0424 Amendment 5).
        let held = snapshot
            .held_cascade_positions()
            .binary_search(&position)
            .is_ok();
        if held {
            analysis.inserted_fields = 0;
        }
        let mut uncharged_bytes = 0usize;
        retain_analysis(
            analysis,
            &mut cascade_masks,
            &mut binding_masks,
            &mut root_masks,
            if held {
                &mut uncharged_bytes
            } else {
                &mut combined_bytes
            },
            &mut structural_mask_bytes,
            &mut resource_limit,
        )?;
    }

    if structural_mask_bytes > MAX_MATERIALIZATION_MASK_BYTES_V1 {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    if resource_limit {
        Ok(SnapshotAnalysis::ResourceLimit)
    } else if binding_masks.len() == snapshot.bindings().len()
        && root_masks.len() == snapshot.root_validations().len()
        && cascade_masks.len() == snapshot.cascade_predecessors().len()
    {
        Ok(SnapshotAnalysis::Ready(SnapshotMasks {
            bindings: binding_masks.into_boxed_slice(),
            root_validations: root_masks.into_boxed_slice(),
            cascade_predecessors: cascade_masks.into_boxed_slice(),
        }))
    } else {
        Err(CommandSnapshotMaterializationError::integrity())
    }
}

#[allow(clippy::too_many_arguments)]
fn retain_analysis(
    analysis: RecordAnalysis,
    destination: &mut Vec<Option<InsertedNullMask>>,
    other_destination: &mut Vec<Option<InsertedNullMask>>,
    third_destination: &mut Vec<Option<InsertedNullMask>>,
    combined_bytes: &mut usize,
    structural_mask_bytes: &mut usize,
    resource_limit: &mut bool,
) -> Result<(), CommandSnapshotMaterializationError> {
    let mask_bytes = analysis
        .mask
        .as_ref()
        .map_or(0, InsertedNullMask::semantic_bytes);
    *structural_mask_bytes = structural_mask_bytes
        .checked_add(mask_bytes)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    let inserted_bytes = analysis
        .inserted_fields
        .checked_mul(CANONICAL_NULL_FIELD_BYTES_V1)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    *combined_bytes = combined_bytes
        .checked_add(inserted_bytes)
        .and_then(|total| total.checked_add(mask_bytes))
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;

    if analysis.record_limit_exceeded
        || *combined_bytes > riffdb_storage_api::MAX_READ_SNAPSHOT_BYTES
    {
        *resource_limit = true;
        destination.clear();
        other_destination.clear();
        third_destination.clear();
    } else if !*resource_limit {
        destination.push(analysis.mask);
    }
    Ok(())
}

fn analyze_observation(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
    observation: &EntityObservation,
) -> Result<RecordAnalysis, CommandSnapshotMaterializationError> {
    let EntityObservation::Present(record) = observation else {
        if matches!(
            position,
            EntityObservationPosition::RootValidation(_)
                | EntityObservationPosition::CascadePredecessor(_)
        ) {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        return Ok(RecordAnalysis {
            mask: None,
            inserted_fields: 0,
            record_limit_exceeded: false,
        });
    };
    let entity = entity_at_position(resolved, positions, position)?;
    analyze_record(resolved, positions, position, entity, record)
}

fn analyze_record(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
    entity: &EntitySchema,
    record: &StoredEntityRecordV1,
) -> Result<RecordAnalysis, CommandSnapshotMaterializationError> {
    let analysis = analyze_record_fields(resolved, entity, record)?;
    validate_record_key(resolved, positions, position, entity, record)?;
    Ok(analysis)
}

fn analyze_record_fields(
    resolved: &ResolvedExecutablePlan,
    entity: &EntitySchema,
    record: &StoredEntityRecordV1,
) -> Result<RecordAnalysis, CommandSnapshotMaterializationError> {
    analyze_record_fields_at(
        resolved.bundle(),
        resolved.lineage_proof(),
        resolved.executing_ordinal(),
        entity,
        record,
    )
}

fn analyze_record_fields_at(
    bundle: &crate::ValidatedContractBundle,
    lineage: &LineageMaterializationProof,
    ordinal: u16,
    entity: &EntitySchema,
    record: &StoredEntityRecordV1,
) -> Result<RecordAnalysis, CommandSnapshotMaterializationError> {
    let schema = entity.record();
    let fields = borrow_canonical_record_fields_v1(record.fields_encoded())
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    let owner = RecordOwnerV1::Entity(record.target().entity_type_id());
    let (relation, eligibility) = lineage
        .writer_materialization(owner, record.schema_binding(), ordinal)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    if eligibility
        .as_ref()
        .is_some_and(|mask| !mask.has_canonical_shape(schema.fields().len()))
    {
        return Err(CommandSnapshotMaterializationError::integrity());
    }

    let descendant_writer = if relation == WriterRelation::Descendant {
        let (_, writer_bundle) = lineage
            .exact_binding_member(record.schema_binding())
            .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
        let writer_entity = writer_bundle
            .bundle()
            .schema()
            .entity(record.target().entity_type_id())
            .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
        Some((writer_bundle, writer_entity))
    } else {
        None
    };

    let mut missing = Vec::new();
    for (position, field) in schema.fields().iter().enumerate() {
        let value = fields
            .binary_search_by_key(&field.id(), |(id, _)| *id)
            .ok()
            .map(|index| fields[index].1);
        let eligible = eligibility
            .as_ref()
            .is_some_and(|mask| mask.allows(position));
        if eligible && (relation != WriterRelation::Ancestor || !field.value_type().is_optional()) {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        if let Some(value) = value {
            if let Some((writer_bundle, writer_entity)) = descendant_writer {
                let writer_field = writer_entity
                    .record()
                    .field(field.id())
                    .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
                validate_static_encoded_value(
                    writer_bundle.bundle().schema(),
                    writer_field.value_type(),
                    value,
                )?;
                validate_static_encoded_value(bundle.bundle().schema(), field.value_type(), value)
                    .map_err(|_| {
                        CommandSnapshotMaterializationError::contract_mismatch(
                            lineage.terminal().contract_version(),
                        )
                    })?;
            } else {
                validate_static_encoded_value(bundle.bundle().schema(), field.value_type(), value)?;
            }
        } else {
            if relation != WriterRelation::Ancestor
                || !eligible
                || !field.value_type().is_optional()
            {
                return Err(CommandSnapshotMaterializationError::integrity());
            }
            missing.push(position);
            validate_static_value(
                bundle.bundle().schema(),
                field.value_type(),
                &CanonicalValue::Null,
            )?;
        }
    }
    let mask = if missing.is_empty() {
        None
    } else {
        Some(InsertedNullMask::from_positions(
            schema.fields().len(),
            &missing,
        )?)
    };
    let inserted_bytes = missing
        .len()
        .checked_mul(CANONICAL_NULL_FIELD_BYTES_V1)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    let expanded_bytes = record
        .fields_encoded_len()
        .checked_add(inserted_bytes)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    let expanded_fields = fields
        .len()
        .checked_add(missing.len())
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;

    Ok(RecordAnalysis {
        mask,
        inserted_fields: missing.len(),
        record_limit_exceeded: expanded_bytes > MAX_CANONICAL_DOCUMENT_BYTES
            || expanded_fields > MAX_RECORD_FIELDS,
    })
}

impl crate::ActiveCatalogSnapshot {
    /// Validates a complete writer post-image and materializes only optional
    /// fields proved by the existing catalog lineage for an exact derived plan.
    /// This consumes source bytes already bound to a validated snapshot/receipt;
    /// it never reads a newer entity or infers a missing writer/schema binding.
    pub fn materialize_derived_entity(
        &self,
        executing: &riffdb_storage_api::DurableKeySchemaBindingV1,
        record: StoredEntityRecordV1,
    ) -> Result<StoredEntityRecordV1, CommandSnapshotMaterializationError> {
        materialize_derived_record(self.lineage_proof(), executing, record)
    }
}

pub(crate) fn materialize_derived_record(
    lineage: &LineageMaterializationProof,
    executing: &riffdb_storage_api::DurableKeySchemaBindingV1,
    record: StoredEntityRecordV1,
) -> Result<StoredEntityRecordV1, CommandSnapshotMaterializationError> {
    let (_, writer) = lineage
        .exact_binding_member(record.schema_binding())
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    crate::command_prefix_entity::validate_record(writer, &record)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    let (ordinal, bundle) = lineage
        .exact_binding_member(executing)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    let entity = bundle
        .bundle()
        .schema()
        .entity(record.target().entity_type_id())
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    let analysis = analyze_record_fields_at(bundle, lineage, ordinal, entity, &record)?;
    validate_entity_record_key(entity, &record)?;
    if analysis.record_limit_exceeded {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    normalize_record(record, entity.record(), analysis.mask.as_ref())
}

/// Prefix evidence retains raw writer bytes; index derivation must use the
/// same eligible-null materialization as the executing command's read view.
pub(crate) fn materialize_prefix_index_predecessor(
    resolved: &ResolvedExecutablePlan,
    record: &StoredEntityRecordV1,
) -> Result<StoredEntityRecordV1, CommandSnapshotMaterializationError> {
    let entity = resolved
        .bundle()
        .bundle()
        .schema()
        .entity(record.target().entity_type_id())
        .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
    let analysis = analyze_record_fields(resolved, entity, record)?;
    validate_entity_record_key(entity, record)?;
    if analysis.record_limit_exceeded {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    normalize_record(record.clone(), entity.record(), analysis.mask.as_ref())
}

pub(crate) fn validate_static_value(
    schema: &SchemaIr,
    value_type: &ValueType,
    value: &CanonicalValue,
) -> Result<(), CommandSnapshotMaterializationError> {
    value_type
        .validate_value(value)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    if matches!(value, CanonicalValue::Null) {
        return Ok(());
    }
    if let Some(inner) = value_type.optional_inner() {
        return validate_static_value(schema, inner, value);
    }
    if let Some(enum_id) = value_type.enum_type_id() {
        let CanonicalValue::Enum {
            type_id,
            variant_id,
        } = value
        else {
            return Err(CommandSnapshotMaterializationError::integrity());
        };
        if *type_id != enum_id
            || schema
                .enumeration(enum_id)
                .is_none_or(|enumeration| !enumeration.contains_variant(*variant_id))
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    if let Some((element, _)) = value_type.list_parts() {
        let CanonicalValue::List(values) = value else {
            return Err(CommandSnapshotMaterializationError::integrity());
        };
        for value in values.values() {
            validate_static_value(schema, element, value)?;
        }
    }
    Ok(())
}

fn validate_static_encoded_value(
    schema: &SchemaIr,
    value_type: &ValueType,
    value: CanonicalEncodedValueV1<'_>,
) -> Result<(), CommandSnapshotMaterializationError> {
    use CanonicalValueShapeV1 as Shape;
    let shape = value
        .shape()
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    if matches!(shape, Shape::Null) {
        return validate_static_value(schema, value_type, &CanonicalValue::Null);
    }
    let value_type = value_type.optional_inner().unwrap_or(value_type);
    let valid = match (value_type.tag(), shape) {
        (ValueTypeTag::Bool, Shape::Bool)
        | (ValueTypeTag::I64, Shape::I64)
        | (ValueTypeTag::U64, Shape::U64)
        | (ValueTypeTag::Timestamp, Shape::Timestamp)
        | (ValueTypeTag::Date, Shape::Date)
        | (ValueTypeTag::Uuid, Shape::Uuid)
        | (ValueTypeTag::Record, Shape::Record) => true,
        (ValueTypeTag::Decimal, Shape::Decimal(spec)) => value_type.decimal_spec() == Some(spec),
        (ValueTypeTag::Money, Shape::Money(currency, spec)) => {
            value_type.currency() == Some(currency)
                && DecimalSpec::new(MAX_DECIMAL_PRECISION, 2).ok() == Some(spec)
        }
        (ValueTypeTag::String, Shape::String(bytes))
        | (ValueTypeTag::Bytes, Shape::Bytes(bytes)) => {
            value_type.byte_bound().is_some_and(|bound| bytes <= bound)
        }
        (ValueTypeTag::Enum, Shape::Enum(id, variant)) => {
            value_type.enum_type_id() == Some(id)
                && schema
                    .enumeration(id)
                    .is_some_and(|enumeration| enumeration.contains_variant(variant))
        }
        (ValueTypeTag::List, Shape::List(values)) => {
            let (element, maximum) = value_type
                .list_parts()
                .ok_or_else(CommandSnapshotMaterializationError::integrity)?;
            if values.len() > maximum {
                return Err(CommandSnapshotMaterializationError::integrity());
            }
            for value in values {
                validate_static_encoded_value(
                    schema,
                    element,
                    value.map_err(|_| CommandSnapshotMaterializationError::integrity())?,
                )?;
            }
            true
        }
        (ValueTypeTag::Vector, Shape::Vector(dim)) => value_type
            .vector_dimension()
            .is_some_and(|expected| expected.get() == dim),
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(CommandSnapshotMaterializationError::integrity())
    }
}

fn validate_record_key(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
    entity: &EntitySchema,
    record: &StoredEntityRecordV1,
) -> Result<(), CommandSnapshotMaterializationError> {
    let key_schema = match position {
        EntityObservationPosition::CascadePredecessor(_) => entity.primary_key(),
        EntityObservationPosition::Binding(_) | EntityObservationPosition::RootValidation(_) => {
            key_schema_at_position(resolved, positions, position)?
        }
    };
    if key_schema != entity.primary_key() {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    validate_entity_record_key(entity, record)
}

pub(crate) fn validate_entity_record_key(
    entity: &EntitySchema,
    record: &StoredEntityRecordV1,
) -> Result<(), CommandSnapshotMaterializationError> {
    let key_schema = entity.primary_key();
    let values = key_schema
        .decode_entity(record.target().key())
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    if values.len() != entity.primary_key_fields().len() {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    let fields = borrow_canonical_record_fields_v1(record.fields_encoded())
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    for (field_id, expected) in entity.primary_key_fields().iter().zip(values) {
        let index = fields
            .binary_search_by_key(field_id, |(id, _)| *id)
            .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
        if !fields[index]
            .1
            .matches_value(&expected)
            .map_err(|_| CommandSnapshotMaterializationError::integrity())?
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    Ok(())
}

fn normalize_snapshot(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    masks: &SnapshotMasks,
    raw: ReadSnapshot,
) -> Result<ReadSnapshot, CommandSnapshotMaterializationError> {
    raw.try_map_present_records(|position, record| {
        let schema = schema_at_position(resolved, positions, position)?;
        normalize_record(record, schema, mask_at(masks, position)?)
    })
}

fn normalize_transaction_current(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    masks: &SnapshotMasks,
    raw: TransactionCurrentState,
) -> Result<TransactionCurrentState, CommandSnapshotMaterializationError> {
    raw.try_map_present_records(|position, record| {
        let schema = schema_at_position(resolved, positions, position)?;
        normalize_record(record, schema, mask_at(masks, position)?)
    })
}

fn normalize_record(
    record: StoredEntityRecordV1,
    schema: &RecordSchema,
    mask: Option<&InsertedNullMask>,
) -> Result<StoredEntityRecordV1, CommandSnapshotMaterializationError> {
    if mask.is_some_and(|mask| !mask.has_canonical_shape(schema.fields().len())) {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    let mut schema_ids = Vec::with_capacity(schema.fields().len());
    let mut null_fill = Vec::new();
    for (position, field) in schema.fields().iter().enumerate() {
        let found = record
            .fields()
            .fields()
            .binary_search_by_key(&field.id(), |(id, _)| *id)
            .is_ok();
        let insert = mask.is_some_and(|mask| mask.contains(position));
        if found == insert || (!found && !field.value_type().is_optional()) {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
        schema_ids.push(field.id());
        if insert {
            null_fill.push(field.id());
        }
    }
    let normalized = riffdb_query_ir::normalize_absent_fields_v1(
        record.fields().fields(),
        &schema_ids,
        &null_fill,
    )
    .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    if null_fill.is_empty() {
        return Ok(record);
    }
    let mut fields = record.fields().fields().to_vec();
    for (field_id, value) in normalized {
        if null_fill.binary_search(&field_id).is_ok() {
            fields.push((field_id, value));
        }
    }
    let fields = CanonicalRecord::new(fields)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    StoredEntityRecordV1::new(
        record.target().clone(),
        record.entity_version(),
        record.written_by_contract(),
        record.schema_binding().clone(),
        fields,
    )
    .map_err(Into::into)
}

fn reconstruct_raw_record(
    record: &StoredEntityRecordV1,
    schema: &RecordSchema,
    mask: Option<&InsertedNullMask>,
) -> Result<StoredEntityRecordV1, CommandSnapshotMaterializationError> {
    if mask.is_some_and(|mask| !mask.has_canonical_shape(schema.fields().len())) {
        return Err(CommandSnapshotMaterializationError::integrity());
    }
    let mut fields = Vec::with_capacity(record.fields().len());
    for (field_id, value) in record.fields().fields() {
        let schema_position = schema
            .fields()
            .binary_search_by_key(field_id, |field| field.id())
            .ok();
        let remove = schema_position
            .is_some_and(|position| mask.is_some_and(|mask| mask.contains(position)));
        if remove {
            if value != &CanonicalValue::Null {
                return Err(CommandSnapshotMaterializationError::integrity());
            }
        } else {
            fields.push((*field_id, value.clone()));
        }
    }
    for (position, field) in schema.fields().iter().enumerate() {
        let present = record
            .fields()
            .fields()
            .binary_search_by_key(&field.id(), |(id, _)| *id)
            .is_ok();
        if !present
            || (mask.is_some_and(|mask| mask.contains(position))
                && !field.value_type().is_optional())
        {
            return Err(CommandSnapshotMaterializationError::integrity());
        }
    }
    let fields = CanonicalRecord::new(fields)
        .map_err(|_| CommandSnapshotMaterializationError::integrity())?;
    StoredEntityRecordV1::new(
        record.target().clone(),
        record.entity_version(),
        record.written_by_contract(),
        record.schema_binding().clone(),
        fields,
    )
    .map_err(Into::into)
}

fn compare_current_dependencies(
    snapshot: &ReadSnapshot,
    current: &TransactionCurrentState,
) -> Result<bool, CommandSnapshotMaterializationError> {
    validate_current_shape(snapshot, current)?;
    let current_dependencies = current.read_dependencies()?;
    Ok(&current_dependencies != snapshot.read_dependencies())
}

fn validate_current_shape(
    snapshot: &ReadSnapshot,
    current: &TransactionCurrentState,
) -> Result<(), CommandSnapshotMaterializationError> {
    let entity_shape_matches = snapshot.bindings().len() == current.bindings().len()
        && snapshot.root_validations().len() == current.root_validations().len()
        && snapshot.cascade_predecessors().len() == current.cascade_predecessors().len()
        && snapshot
            .bindings()
            .iter()
            .zip(current.bindings())
            .all(|(before, now)| before.target() == now.target())
        && snapshot
            .root_validations()
            .iter()
            .zip(current.root_validations())
            .all(|(before, now)| before.target() == now.target())
        && snapshot
            .cascade_predecessors()
            .iter()
            .zip(current.cascade_predecessors())
            .all(|(before, now)| before.target() == now.target());
    let range_shape_matches = snapshot.ranges().len() == current.ranges().len()
        && snapshot
            .ranges()
            .iter()
            .zip(current.ranges())
            .all(|(before, now)| before.target() == now.target());
    if entity_shape_matches && range_shape_matches {
        Ok(())
    } else {
        Err(CommandSnapshotMaterializationError::integrity())
    }
}

fn verify_current_against_normalized(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    snapshot: &ReadSnapshot,
    masks: &SnapshotMasks,
    current: &TransactionCurrentState,
) -> Result<(), CommandSnapshotMaterializationError> {
    for (position, (retained, raw)) in snapshot
        .bindings()
        .iter()
        .zip(current.bindings())
        .enumerate()
    {
        verify_raw_observation(
            resolved,
            positions,
            EntityObservationPosition::Binding(position),
            retained,
            mask_at(masks, EntityObservationPosition::Binding(position))?,
            raw,
        )?;
    }
    for (position, (retained, raw)) in snapshot
        .cascade_predecessors()
        .iter()
        .zip(current.cascade_predecessors())
        .enumerate()
    {
        let observation_position = EntityObservationPosition::CascadePredecessor(position);
        verify_raw_observation(
            resolved,
            positions,
            observation_position,
            retained,
            mask_at(masks, observation_position)?,
            raw,
        )?;
    }
    for (position, (retained, raw)) in snapshot
        .root_validations()
        .iter()
        .zip(current.root_validations())
        .enumerate()
    {
        verify_raw_observation(
            resolved,
            positions,
            EntityObservationPosition::RootValidation(position),
            retained,
            mask_at(masks, EntityObservationPosition::RootValidation(position))?,
            raw,
        )?;
    }
    Ok(())
}

fn verify_raw_observation(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
    retained: &EntityObservation,
    mask: Option<&InsertedNullMask>,
    raw: &EntityObservation,
) -> Result<(), CommandSnapshotMaterializationError> {
    match retained {
        EntityObservation::Absent(_) if mask.is_none() && retained == raw => Ok(()),
        EntityObservation::Present(record) => {
            let reconstructed = reconstruct_raw_record(
                record,
                schema_at_position(resolved, positions, position)?,
                mask,
            )?;
            if raw == &EntityObservation::Present(reconstructed) {
                Ok(())
            } else {
                Err(CommandSnapshotMaterializationError::integrity())
            }
        }
        EntityObservation::Absent(_) => Err(CommandSnapshotMaterializationError::integrity()),
    }
}

fn verify_current_against_raw(
    snapshot: &ReadSnapshot,
    current: &TransactionCurrentState,
) -> Result<(), CommandSnapshotMaterializationError> {
    if snapshot.bindings() == current.bindings()
        && snapshot.root_validations() == current.root_validations()
        && snapshot.cascade_predecessors() == current.cascade_predecessors()
    {
        Ok(())
    } else {
        Err(CommandSnapshotMaterializationError::integrity())
    }
}

fn mask_at(
    masks: &SnapshotMasks,
    position: EntityObservationPosition,
) -> Result<Option<&InsertedNullMask>, CommandSnapshotMaterializationError> {
    match position {
        EntityObservationPosition::Binding(index) => masks.bindings.get(index),
        EntityObservationPosition::RootValidation(index) => masks.root_validations.get(index),
        EntityObservationPosition::CascadePredecessor(index) => {
            masks.cascade_predecessors.get(index)
        }
    }
    .map(Option::as_ref)
    .ok_or_else(CommandSnapshotMaterializationError::integrity)
}

fn schema_at_position<'a>(
    resolved: &'a ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
) -> Result<&'a RecordSchema, CommandSnapshotMaterializationError> {
    Ok(entity_at_position(resolved, positions, position)?.record())
}

fn entity_at_position<'a>(
    resolved: &'a ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
) -> Result<&'a EntitySchema, CommandSnapshotMaterializationError> {
    let entity_type = entity_type_at_position(resolved, positions, position)?;
    resolved
        .bundle()
        .bundle()
        .schema()
        .entity(entity_type)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)
}

fn entity_type_at_position(
    resolved: &ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
) -> Result<riffdb_types::EntityTypeId, CommandSnapshotMaterializationError> {
    match position {
        EntityObservationPosition::Binding(_) => resolved
            .plan()
            .bindings()
            .get(positions.plan_index(position)?)
            .map(riffdb_contract_ir::BindingPlan::entity_type),
        EntityObservationPosition::RootValidation(_) => resolved
            .plan()
            .root_validation_reads()
            .get(positions.plan_index(position)?)
            .map(riffdb_contract_ir::RootValidationReadPlan::entity_type),
        EntityObservationPosition::CascadePredecessor(index) => {
            positions.cascade_entity_types.get(index).copied()
        }
    }
    .ok_or_else(CommandSnapshotMaterializationError::integrity)
}

fn key_schema_at_position<'a>(
    resolved: &'a ResolvedExecutablePlan,
    positions: &SnapshotPositionMap,
    position: EntityObservationPosition,
) -> Result<&'a KeySchema, CommandSnapshotMaterializationError> {
    match position {
        EntityObservationPosition::Binding(_) => resolved
            .plan()
            .bindings()
            .get(positions.plan_index(position)?)
            .map(riffdb_contract_ir::BindingPlan::key_schema),
        EntityObservationPosition::RootValidation(_) => resolved
            .plan()
            .root_validation_reads()
            .get(positions.plan_index(position)?)
            .map(riffdb_contract_ir::RootValidationReadPlan::key_schema),
        EntityObservationPosition::CascadePredecessor(index) => positions
            .cascade_entity_types
            .get(index)
            .and_then(|entity_type| resolved.bundle().bundle().schema().entity(*entity_type))
            .map(EntitySchema::primary_key),
    }
    .ok_or_else(CommandSnapshotMaterializationError::integrity)
}

fn executing_schema(
    resolved: &ResolvedExecutablePlan,
    entity_type: riffdb_types::EntityTypeId,
) -> Result<&RecordSchema, CommandSnapshotMaterializationError> {
    resolved
        .bundle()
        .bundle()
        .schema()
        .entity(entity_type)
        .map(riffdb_contract_ir::EntitySchema::record)
        .ok_or_else(CommandSnapshotMaterializationError::integrity)
}

#[cfg(test)]
mod tests {
    use riffdb_contract_compiler::{compile_contract_source, compile_contract_successor};
    use riffdb_storage_api::{
        DurableKeySchemaBindingV1, EntityObservation, EntityTarget, ExecutablePlanRef,
        ReadSnapshot, SnapshotRequest, StoredEntityRecordV1, TransactionCurrentState,
    };
    use riffdb_types::{
        CanonicalRecord, CanonicalValue, EntityKeyBuilder, EntityTypeId, EntityVersion, FieldId,
        MAX_CANONICAL_DOCUMENT_BYTES, encode_canonical_record,
    };

    use super::*;
    use crate::ValidatedContractBundle;
    use crate::lineage::LineageMaterializationProof;

    const UNKNOWN_FIELD: u32 = u32::MAX;

    fn source(version: u64, optional_note: bool, binding_count: usize) -> String {
        assert!(binding_count > 0);
        let note = if optional_note {
            "field note: optional<string<8>>"
        } else {
            ""
        };
        let inputs = (0..binding_count)
            .map(|index| format!("    input id_{index}: uuid\n"))
            .collect::<String>();
        let reads = (0..binding_count)
            .map(|index| {
                format!(
                    "    read Row(tenant, id_{index}) as row_{index} else Missing {{ id: id_{index} }}\n"
                )
            })
            .collect::<String>();
        format!(
            r#"
contract SnapshotMaterialization version {version} {{
  entity Row {{ key (tenant: uuid, id: uuid) field value: i64 {note} }}
  aggregate Rows {{ root Row partition_by tenant conflict_key (tenant) }}
  command Observe {{
    input tenant: uuid
{inputs}{reads}    return Found {{ value: row_0.value }}
  }}
}}
"#
        )
    }

    fn lineage(binding_count: usize) -> Vec<ValidatedContractBundle> {
        let genesis_source = source(1, false, binding_count);
        let genesis = compile_contract_source(&genesis_source).expect("genesis compiles");
        let successor = compile_contract_successor(&source(2, true, binding_count), &genesis)
            .expect("optional successor compiles");
        [genesis, successor]
            .into_iter()
            .map(|bundle| {
                ValidatedContractBundle::from_compiler_bundle(bundle).expect("catalog bundle")
            })
            .collect()
    }

    fn resolved_at(
        bundles: Vec<ValidatedContractBundle>,
        executing_index: usize,
    ) -> ResolvedExecutablePlan {
        let executing = bundles[executing_index].clone();
        let command = executing.bundle().commands().first().expect("command");
        let reference = ExecutablePlanRef::new(
            executing.lineage().clone(),
            executing.contract_version(),
            executing.bundle_hash(),
            command.command_id(),
            command.plan_hash(),
        );
        let proof =
            LineageMaterializationProof::from_forward_bundles(bundles).expect("lineage proof");
        executing
            .resolve_plan_with_proof(
                &reference,
                proof.clone(),
                u16::try_from(executing_index).expect("test ordinal"),
            )
            .expect("resolved plan")
    }

    fn binding(bundle: &ValidatedContractBundle) -> DurableKeySchemaBindingV1 {
        DurableKeySchemaBindingV1::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
        )
    }

    fn entity_type(bundle: &ValidatedContractBundle) -> EntityTypeId {
        bundle.bundle().schema().entities()[0].id()
    }

    fn uuid(seed: u8) -> [u8; 16] {
        let mut value = [0u8; 16];
        value[15] = seed;
        value
    }

    fn target(entity_type: EntityTypeId, seed: u8) -> EntityTarget {
        let mut key = EntityKeyBuilder::new(entity_type);
        key.push_uuid(&uuid(0xaa)).expect("bounded tenant UUID");
        key.push_uuid(&uuid(seed)).expect("bounded UUID key");
        EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("target")
    }

    fn fields(
        schema_bundle: &ValidatedContractBundle,
        entity_type: EntityTypeId,
        seed: u8,
        include_optional: bool,
        value: i64,
        unknown_payload: Option<usize>,
    ) -> CanonicalRecord {
        let schema = schema_bundle
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record();
        let mut fields = Vec::new();
        for field in schema.fields() {
            match field.name() {
                "tenant" => fields.push((field.id(), CanonicalValue::Uuid(uuid(0xaa)))),
                "id" => fields.push((field.id(), CanonicalValue::Uuid(uuid(seed)))),
                "value" => fields.push((field.id(), CanonicalValue::I64(value))),
                "note" if include_optional => fields.push((field.id(), CanonicalValue::Null)),
                "note" => {}
                unexpected => panic!("unexpected fixture field {unexpected}"),
            }
        }
        if let Some(payload) = unknown_payload {
            fields.push((
                FieldId::new(UNKNOWN_FIELD).expect("nonzero unknown field"),
                CanonicalValue::bytes(vec![0; payload]).expect("bounded bytes"),
            ));
        }
        CanonicalRecord::new(fields).expect("canonical fixture record")
    }

    fn record(
        writer: &ValidatedContractBundle,
        entity_type: EntityTypeId,
        seed: u8,
        entity_version: u64,
        include_optional: bool,
        value: i64,
        unknown_payload: Option<usize>,
    ) -> StoredEntityRecordV1 {
        StoredEntityRecordV1::new(
            target(entity_type, seed),
            EntityVersion::new(entity_version).expect("entity version"),
            writer.contract_version(),
            binding(writer),
            fields(
                writer,
                entity_type,
                seed,
                include_optional,
                value,
                unknown_payload,
            ),
        )
        .expect("stored fixture record")
    }

    // req: PRJ-001, PRJ-002, PRJ-004
    #[test]
    fn derived_postimages_use_exact_writer_validation_and_existing_lineage_null_fill() {
        let bundles = lineage(1);
        let entity = entity_type(&bundles[0]);
        let proof = LineageMaterializationProof::from_forward_bundles(bundles.clone()).unwrap();
        let executing = binding(&bundles[1]);
        let old = record(&bundles[0], entity, 1, 1, false, 7, None);
        let normalized = materialize_derived_record(&proof, &executing, old.clone()).unwrap();
        let resolved = resolved_at(bundles.clone(), 1);
        assert_eq!(
            normalized,
            materialize_prefix_index_predecessor(&resolved, &old).unwrap()
        );
        let complete = record(&bundles[1], entity, 1, 2, true, 8, None);
        assert_eq!(
            materialize_derived_record(&proof, &executing, complete.clone()).unwrap(),
            complete
        );
        let invalid = record(&bundles[1], entity, 1, 2, false, 8, None);
        assert!(materialize_derived_record(&proof, &executing, invalid).is_err());
        let extra = record(&bundles[0], entity, 1, 1, false, 7, Some(3));
        assert!(materialize_derived_record(&proof, &executing, extra).is_err());
        let substituted = StoredEntityRecordV1::new(
            old.target().clone(),
            old.entity_version(),
            old.written_by_contract(),
            old.schema_binding().clone(),
            fields(&bundles[0], entity, 2, false, 7, None),
        )
        .unwrap();
        assert!(materialize_derived_record(&proof, &executing, substituted).is_err());
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn admitted_derived_materialization_preserves_null_fill_and_final_field_capture() {
        use riffdb_types::exact_provider_budget_v1::ProviderBudget;
        let bundles = lineage(1);
        let entity = entity_type(&bundles[0]);
        let proof = LineageMaterializationProof::from_forward_bundles(bundles.clone()).unwrap();
        let executing = binding(&bundles[1]);
        let old = record(&bundles[0], entity, 1, 1, false, 7, None);
        let expected = materialize_derived_record(&proof, &executing, old.clone()).unwrap();
        let budget = ProviderBudget::new();
        let encoded = riffdb_storage_api::encode_entity_record_v1(&old).unwrap();
        let original = riffdb_storage_api::decode_provider_entity_record_admitted_v1(
            encoded.as_bytes(),
            &budget,
        )
        .unwrap();
        let output =
            materialize_derived_record_admitted_v1(&proof, &executing, &original, &budget).unwrap();
        assert_eq!(*output, expected);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
        let captured_fields = (*output).clone();
        drop(output);
        drop(original);
        assert!(budget.observation().unwrap().owned_bytes > 0);
        assert_eq!(captured_fields, expected);
        drop(captured_fields);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn admitted_derived_materialization_preserves_shared_noop_and_refuses_foreign_or_saturated_budget()
     {
        use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, ProviderBudget};
        let bundles = lineage(1);
        let entity = entity_type(&bundles[1]);
        let proof = LineageMaterializationProof::from_forward_bundles(bundles.clone()).unwrap();
        let executing = binding(&bundles[1]);
        let complete = record(&bundles[1], entity, 1, 2, true, 8, None);
        let budget = ProviderBudget::new();
        let encoded = riffdb_storage_api::encode_entity_record_v1(&complete).unwrap();
        let original = riffdb_storage_api::decode_provider_entity_record_admitted_v1(
            encoded.as_bytes(),
            &budget,
        )
        .unwrap();
        let before = budget.observation().unwrap();
        let output =
            materialize_derived_record_admitted_v1(&proof, &executing, &original, &budget).unwrap();
        assert!(original.same_allocation(&output));
        assert_eq!(
            budget.observation().unwrap().owned_bytes,
            before.owned_bytes
        );
        let foreign = ProviderBudget::new();
        assert!(
            materialize_derived_record_admitted_v1(&proof, &executing, &original, &foreign)
                .is_err()
        );
        assert_eq!(foreign.observation().unwrap().owned_bytes, 0);
        assert_eq!(foreign.observation().unwrap().reserved_bytes, 0);
        let now = budget.observation().unwrap();
        let pressure = budget
            .reserve(EXACT_PROVIDER_BUDGET_BYTES - now.fixed_owner_bytes - now.owned_bytes)
            .unwrap();
        let before = budget.observation().unwrap();
        assert!(matches!(
            materialize_derived_record_admitted_v1(&proof, &executing, &original, &budget),
            Err(ProviderDerivedEntityMaterializationErrorV1::Unavailable)
        ));
        assert_eq!(budget.observation().unwrap(), before);
        drop(pressure);
        drop(original);
        drop(output);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn admitted_derived_materialization_bounds_large_values_and_preserves_integrity_errors() {
        use riffdb_types::exact_provider_budget_v1::{BudgetUnavailable, ProviderBudget};
        let first = compile_contract_source(
            &source(1, false, 1).replace("field value: i64", "field value: string<262144>"),
        )
        .unwrap();
        let second = compile_contract_successor(
            &source(2, true, 1).replace("field value: i64", "field value: string<262144>"),
            &first,
        )
        .unwrap();
        let bundles = [first, second]
            .into_iter()
            .map(|bundle| ValidatedContractBundle::from_compiler_bundle(bundle).unwrap())
            .collect::<Vec<_>>();
        let proof = LineageMaterializationProof::from_forward_bundles(bundles.clone()).unwrap();
        let entity = entity_type(&bundles[0]);
        let fields = bundles[0].bundle().schema().entities()[0]
            .record()
            .fields()
            .iter()
            .map(|field| {
                let value = match field.name() {
                    "tenant" => CanonicalValue::Uuid(uuid(0xaa)),
                    "id" => CanonicalValue::Uuid(uuid(1)),
                    "value" => CanonicalValue::string("x".repeat(262144)).unwrap(),
                    _ => panic!("unexpected synthetic field"),
                };
                (field.id(), value)
            })
            .collect();
        let old = StoredEntityRecordV1::new(
            target(entity, 1),
            EntityVersion::first(),
            bundles[0].contract_version(),
            binding(&bundles[0]),
            CanonicalRecord::new(fields).unwrap(),
        )
        .unwrap();
        assert_eq!(
            provider_admission::maximum_work(&old, usize::MAX, 0),
            Err(BudgetUnavailable)
        );
        assert_eq!(
            provider_admission::maximum_work(&old, 1, u64::MAX),
            Err(BudgetUnavailable)
        );
        let budget = ProviderBudget::new();
        let encoded = riffdb_storage_api::encode_entity_record_v1(&old).unwrap();
        let original = riffdb_storage_api::decode_provider_entity_record_admitted_v1(
            encoded.as_bytes(),
            &budget,
        )
        .unwrap();
        let expected = materialize_derived_record(&proof, &binding(&bundles[1]), old).unwrap();
        let output = materialize_derived_record_admitted_v1(
            &proof,
            &binding(&bundles[1]),
            &original,
            &budget,
        )
        .unwrap();
        assert_eq!(*output, expected);
        let invalid_binding = DurableKeySchemaBindingV1::new(
            bundles[1].lineage().clone(),
            bundles[1].contract_version(),
            riffdb_types::ContractBundleHash::from_bytes([0xff; 32]),
        );
        assert!(matches!(
            materialize_derived_record_admitted_v1(&proof, &invalid_binding, &original, &budget),
            Err(ProviderDerivedEntityMaterializationErrorV1::Integrity)
        ));
        let fields = (*output).clone();
        drop(original);
        drop(output);
        assert!(budget.observation().unwrap().owned_bytes > 262144);
        assert_eq!(fields, expected);
        drop(fields);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    fn snapshot(
        resolved: &ResolvedExecutablePlan,
        observations: Vec<EntityObservation>,
    ) -> ReadSnapshot {
        let targets = observations
            .iter()
            .map(|observation| observation.target().clone())
            .collect();
        let request = SnapshotRequest::new(
            resolved.reference().clone(),
            targets,
            Vec::new(),
            Vec::new(),
        )
        .expect("snapshot request");
        ReadSnapshot::new(&request, None, observations, Vec::new(), Vec::new())
            .expect("bounded snapshot")
    }

    fn current(
        snapshot: &ReadSnapshot,
        observations: Vec<EntityObservation>,
    ) -> TransactionCurrentState {
        let request = snapshot.validation_request();
        TransactionCurrentState::new(&request, observations, Vec::new(), Vec::new())
            .expect("bounded current state")
    }

    fn payload_for_record_size(
        bundle: &ValidatedContractBundle,
        entity_type: EntityTypeId,
        seed: u8,
        desired_size: usize,
    ) -> usize {
        let empty = fields(bundle, entity_type, seed, false, 7, Some(0));
        let empty_size = encode_canonical_record(&empty).expect("encoding").len();
        let payload = desired_size
            .checked_sub(empty_size)
            .expect("desired fixture size has room for framing");
        let exact = fields(bundle, entity_type, seed, false, 7, Some(payload));
        assert_eq!(
            encode_canonical_record(&exact).expect("encoding").len(),
            desired_size
        );
        payload
    }

    #[test]
    // req: REP-007
    fn prefix_prior_index_uses_null_after_an_index_adding_migration() {
        let mut bundles = lineage(1);
        let parent = bundles.last().unwrap();
        let indexed_source = source(3, true, 1).replace(
            "field note: optional<string<8>>",
            "field note: optional<string<8>> index by_note(note) presence(note)",
        );
        let indexed = ValidatedContractBundle::from_compiler_bundle(
            compile_contract_successor(&indexed_source, parent.bundle()).unwrap(),
        )
        .unwrap();
        // The history driver validates durable migration evidence before this
        // bounded proof constructor; supply its exact edge in this unit fixture.
        let edges = [(
            (parent.bundle_hash(), indexed.bundle_hash()),
            riffdb_types::MigrationBundleHash::from_bytes([0x4d; 32]),
        )]
        .into_iter()
        .collect();
        let raw = record(&bundles[0], entity_type(&bundles[0]), 1, 1, false, 7, None);
        bundles.push(indexed.clone());
        let proof = LineageMaterializationProof::from_historical_bundles(
            bundles,
            &edges,
            &mut &std::collections::BTreeMap::new(),
        )
        .unwrap();
        let command = &indexed.bundle().commands()[0];
        let reference = ExecutablePlanRef::new(
            indexed.lineage().clone(),
            indexed.contract_version(),
            indexed.bundle_hash(),
            command.command_id(),
            command.plan_hash(),
        );
        let resolved = indexed
            .resolve_plan_with_proof(&reference, proof, 2)
            .unwrap();
        let logical = materialize_prefix_index_predecessor(&resolved, &raw).unwrap();
        let index = &indexed.bundle().schema().entities()[0].indexes()[0];
        let raw_values =
            riffdb_contract_ir::encode_operational_index_values_v1(index, raw.fields()).unwrap();
        let logical_values =
            riffdb_contract_ir::encode_operational_index_values_v1(index, logical.fields())
                .unwrap();
        assert_eq!(
            raw_values[0],
            CanonicalValue::U64(riffdb_contract_ir::PRESENCE_MISSING_V1)
        );
        assert_eq!(
            logical_values[0],
            CanonicalValue::U64(riffdb_contract_ir::PRESENCE_NULL_V1)
        );
        assert_ne!(
            index
                .key_schema()
                .encode_index(&raw_values, raw.target().key().clone())
                .unwrap(),
            index
                .key_schema()
                .encode_index(&logical_values, raw.target().key().clone())
                .unwrap()
        );
    }

    #[test]
    // req: REP-007
    fn prefix_index_materialization_keeps_raw_identity_and_requires_lineage_eligibility() {
        let bundles = lineage(1);
        let entity = entity_type(&bundles[0]);
        let raw = record(&bundles[0], entity, 1, 1, false, 7, None);
        let raw_hash = riffdb_storage_api::derive_entity_record_hash_v1(&raw).unwrap();
        let resolved = resolved_at(bundles.clone(), 1);
        let materialized = materialize_prefix_index_predecessor(&resolved, &raw).unwrap();
        assert_eq!(
            materialized.fields(),
            &fields(&bundles[1], entity, 1, true, 7, None)
        );
        assert_eq!(materialized.schema_binding(), raw.schema_binding());
        assert_eq!(
            riffdb_storage_api::derive_entity_record_hash_v1(&raw).unwrap(),
            raw_hash
        );
        assert_ne!(
            riffdb_storage_api::derive_entity_record_hash_v1(&materialized).unwrap(),
            raw_hash
        );
        let exact_omission = record(&bundles[1], entity, 1, 1, false, 7, None);
        assert!(materialize_prefix_index_predecessor(&resolved, &exact_omission).is_err());
        let wrong_key_fields = StoredEntityRecordV1::new(
            raw.target().clone(),
            raw.entity_version(),
            raw.written_by_contract(),
            raw.schema_binding().clone(),
            fields(&bundles[0], entity, 2, false, 7, None),
        )
        .unwrap();
        assert!(materialize_prefix_index_predecessor(&resolved, &wrong_key_fields).is_err());
    }

    #[test]
    fn ancestor_omission_materializes_once_and_reapplies_after_exact_raw_equality() {
        let bundles = lineage(1);
        let writer = bundles[0].clone();
        let entity_type = entity_type(&writer);
        let raw_record = record(&writer, entity_type, 1, 9, false, 41, Some(3));
        let resolved = resolved_at(bundles, 1);
        let raw_snapshot = snapshot(
            &resolved,
            vec![EntityObservation::Present(raw_record.clone())],
        );
        let raw_dependencies = raw_snapshot.read_dependencies().clone();

        let CommandSnapshotMaterialization::Ready(materialized) = resolved
            .materialize_command_snapshot(raw_snapshot)
            .expect("authorized ancestor normalization")
        else {
            panic!("small expansion must fit");
        };
        assert_eq!(
            materialized.resolved_plan().reference(),
            materialized.snapshot().plan()
        );
        assert_eq!(
            materialized.snapshot().read_dependencies(),
            &raw_dependencies
        );
        let normalized = match &materialized.snapshot().bindings()[0] {
            EntityObservation::Present(record) => record,
            EntityObservation::Absent(_) => panic!("present fixture"),
        };
        let note = materialized
            .resolved_plan()
            .bundle()
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "note")
            .expect("added note");
        assert_eq!(
            normalized
                .fields()
                .fields()
                .binary_search_by_key(&note.id(), |(id, _)| *id)
                .ok()
                .map(|index| &normalized.fields().fields()[index].1),
            Some(&CanonicalValue::Null)
        );
        let unknown = FieldId::new(UNKNOWN_FIELD).expect("unknown field");
        let raw_unknown = raw_record
            .fields()
            .fields()
            .binary_search_by_key(&unknown, |(id, _)| *id)
            .ok()
            .map(|index| &raw_record.fields().fields()[index].1);
        let normalized_unknown = normalized
            .fields()
            .fields()
            .binary_search_by_key(&unknown, |(id, _)| *id)
            .ok()
            .map(|index| &normalized.fields().fields()[index].1);
        assert_eq!(normalized_unknown, raw_unknown);

        let raw_current = current(
            materialized.snapshot(),
            vec![EntityObservation::Present(raw_record.clone())],
        );
        let TransactionCurrentMaterialization::Ready(normalized_current) = materialized
            .materialize_transaction_current(raw_current)
            .expect("exact raw current")
        else {
            panic!("dependency remained equal");
        };
        assert_eq!(
            normalized_current.state().bindings(),
            materialized.snapshot().bindings()
        );

        let changed_version = record(&writer, entity_type, 1, 10, false, 99, None);
        let changed = current(
            materialized.snapshot(),
            vec![EntityObservation::Present(changed_version)],
        );
        assert!(matches!(
            materialized
                .materialize_transaction_current(changed)
                .expect("changed dependency is not an integrity fault"),
            TransactionCurrentMaterialization::DependencyChanged
        ));

        let foreign_changed = StoredEntityRecordV1::new(
            target(entity_type, 1),
            EntityVersion::new(10).expect("changed version"),
            writer.contract_version(),
            DurableKeySchemaBindingV1::new(
                riffdb_types::ContractLineage::new("ForeignCurrent").expect("lineage"),
                writer.contract_version(),
                writer.bundle_hash(),
            ),
            fields(&writer, entity_type, 1, false, 99, None),
        )
        .expect("structural changed record");
        let changed = current(
            materialized.snapshot(),
            vec![EntityObservation::Present(foreign_changed)],
        );
        assert!(matches!(
            materialized
                .materialize_transaction_current(changed)
                .expect("dependency change must precede writer normalization"),
            TransactionCurrentMaterialization::DependencyChanged
        ));

        let drift = record(&writer, entity_type, 1, 9, false, 42, None);
        let drift = current(
            materialized.snapshot(),
            vec![EntityObservation::Present(drift)],
        );
        assert_eq!(
            materialized
                .materialize_transaction_current(drift)
                .expect_err("same-version physical drift is integrity")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );

        let wrong_hash = StoredEntityRecordV1::new(
            raw_record.target().clone(),
            raw_record.entity_version(),
            raw_record.written_by_contract(),
            DurableKeySchemaBindingV1::new(
                writer.lineage().clone(),
                writer.contract_version(),
                riffdb_types::ContractBundleHash::from_bytes([0xd1; 32]),
            ),
            raw_record.fields().clone(),
        )
        .expect("wrong-hash structural record");
        let successor = materialized.resolved_plan().bundle().clone();
        let wrong_writer = StoredEntityRecordV1::new(
            raw_record.target().clone(),
            raw_record.entity_version(),
            successor.contract_version(),
            binding(&successor),
            raw_record.fields().clone(),
        )
        .expect("wrong-writer structural record");
        let mut unknown_drift_fields = raw_record.fields().fields().to_vec();
        let unknown = FieldId::new(UNKNOWN_FIELD).expect("unknown field");
        let unknown_index = unknown_drift_fields
            .binary_search_by_key(&unknown, |(id, _)| *id)
            .expect("unknown field position");
        unknown_drift_fields[unknown_index].1 =
            CanonicalValue::bytes(vec![0, 0, 1]).expect("unknown bytes");
        let unknown_drift = StoredEntityRecordV1::new(
            raw_record.target().clone(),
            raw_record.entity_version(),
            raw_record.written_by_contract(),
            raw_record.schema_binding().clone(),
            CanonicalRecord::new(unknown_drift_fields).expect("unknown drift fields"),
        )
        .expect("unknown-drift structural record");
        for (case, drift) in [
            ("schema binding hash", wrong_hash),
            ("writer version and schema binding", wrong_writer),
            ("unknown field bytes", unknown_drift),
        ] {
            let drift = current(
                materialized.snapshot(),
                vec![EntityObservation::Present(drift)],
            );
            assert_eq!(
                materialized
                    .materialize_transaction_current(drift)
                    .expect_err(case)
                    .kind(),
                CommandSnapshotMaterializationErrorKind::Integrity,
                "equal-version {case} drift must be integrity"
            );
        }
        assert_eq!(
            format!("{materialized:?}"),
            "MaterializedCommandSnapshot([REDACTED])"
        );
        assert_eq!(
            format!("{normalized_current:?}"),
            "MaterializedTransactionCurrentState([REDACTED])"
        );
    }

    #[test]
    fn exact_descendant_foreign_and_required_omissions_fail_closed_or_preserve_unknowns() {
        let bundles = lineage(1);
        let genesis = bundles[0].clone();
        let successor = bundles[1].clone();
        let entity_type = entity_type(&genesis);

        let exact_missing = record(&successor, entity_type, 2, 1, false, 7, None);
        let exact_plan = resolved_at(bundles.clone(), 1);
        let error = exact_plan
            .materialize_command_snapshot(snapshot(
                &resolved_at(bundles.clone(), 1),
                vec![EntityObservation::Present(exact_missing)],
            ))
            .expect_err("same-version omission has no null-fill authority");
        assert_eq!(
            error.kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );

        let descendant = record(&successor, entity_type, 3, 1, true, 8, None);
        let old_plan_for_snapshot = resolved_at(bundles.clone(), 0);
        let old_snapshot = snapshot(
            &old_plan_for_snapshot,
            vec![EntityObservation::Present(descendant)],
        );
        let CommandSnapshotMaterialization::Ready(old_view) = old_plan_for_snapshot
            .materialize_command_snapshot(old_snapshot)
            .expect("complete descendant record is allowed")
        else {
            panic!("no expansion needed");
        };
        let retained = match &old_view.snapshot().bindings()[0] {
            EntityObservation::Present(record) => record,
            EntityObservation::Absent(_) => panic!("present descendant"),
        };
        let note_id = successor
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "note")
            .expect("note")
            .id();
        assert!(
            retained
                .fields()
                .fields()
                .binary_search_by_key(&note_id, |(id, _)| *id)
                .is_ok(),
            "unknown descendant field must remain present"
        );

        let successor_schema = successor
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("successor entity")
            .record();
        let descendant_missing_old_field = CanonicalRecord::new(
            successor_schema
                .fields()
                .iter()
                .filter_map(|field| match field.name() {
                    "tenant" => Some((field.id(), CanonicalValue::Uuid(uuid(0xaa)))),
                    "id" => Some((field.id(), CanonicalValue::Uuid(uuid(12)))),
                    "note" => Some((field.id(), CanonicalValue::Null)),
                    "value" => None,
                    unexpected => panic!("unexpected descendant field {unexpected}"),
                })
                .collect(),
        )
        .expect("descendant partial fields");
        let descendant_missing_old_field = StoredEntityRecordV1::new(
            target(entity_type, 12),
            EntityVersion::new(1).expect("version"),
            successor.contract_version(),
            binding(&successor),
            descendant_missing_old_field,
        )
        .expect("structural descendant record");
        let old_plan = resolved_at(bundles.clone(), 0);
        let raw = snapshot(
            &old_plan,
            vec![EntityObservation::Present(descendant_missing_old_field)],
        );
        assert_eq!(
            old_plan
                .materialize_command_snapshot(raw)
                .expect_err("descendant omission of an executing field is integrity")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );

        let schema = genesis
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record();
        let id_field = schema
            .fields()
            .iter()
            .find(|field| field.name() == "id")
            .expect("id")
            .id();
        let missing_required_fields =
            CanonicalRecord::new(vec![(id_field, CanonicalValue::Uuid(uuid(4)))])
                .expect("partial record");
        let missing_required = StoredEntityRecordV1::new(
            target(entity_type, 4),
            EntityVersion::new(1).expect("version"),
            genesis.contract_version(),
            binding(&genesis),
            missing_required_fields,
        )
        .expect("structural stored record");
        let plan = resolved_at(bundles.clone(), 1);
        let raw = snapshot(&plan, vec![EntityObservation::Present(missing_required)]);
        assert_eq!(
            plan.materialize_command_snapshot(raw)
                .expect_err("required genesis field cannot be synthesized")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );

        let optional_genesis_compiled =
            compile_contract_source(&source(1, true, 1)).expect("optional genesis");
        let optional_genesis =
            ValidatedContractBundle::from_compiler_bundle(optional_genesis_compiled)
                .expect("catalog optional genesis");
        let optional_entity = self::entity_type(&optional_genesis);
        let missing_genesis_optional =
            record(&optional_genesis, optional_entity, 13, 1, false, 7, None);
        let optional_genesis_plan = resolved_at(vec![optional_genesis], 0);
        let raw = snapshot(
            &optional_genesis_plan,
            vec![EntityObservation::Present(missing_genesis_optional)],
        );
        assert_eq!(
            optional_genesis_plan
                .materialize_command_snapshot(raw)
                .expect_err("genesis optional omission has no ancestry authority")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );

        let foreign_binding = DurableKeySchemaBindingV1::new(
            riffdb_types::ContractLineage::new("Foreign").expect("lineage"),
            genesis.contract_version(),
            genesis.bundle_hash(),
        );
        let foreign = StoredEntityRecordV1::new(
            target(entity_type, 5),
            EntityVersion::new(1).expect("version"),
            genesis.contract_version(),
            foreign_binding,
            fields(&genesis, entity_type, 5, false, 7, None),
        )
        .expect("structural foreign record");
        let plan = resolved_at(bundles, 1);
        let raw = snapshot(&plan, vec![EntityObservation::Present(foreign)]);
        assert_eq!(
            plan.materialize_command_snapshot(raw)
                .expect_err("foreign writer is integrity")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );
    }

    #[test]
    fn eligible_but_present_field_retains_no_actual_mask_charge() {
        let bundles = lineage(1);
        let genesis = bundles[0].clone();
        let successor = bundles[1].clone();
        let entity_type = entity_type(&genesis);
        let note_id = successor
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "note")
            .expect("note")
            .id();
        let mut physical = fields(&genesis, entity_type, 6, false, 7, None)
            .fields()
            .to_vec();
        physical.push((note_id, CanonicalValue::Null));
        let physical = CanonicalRecord::new(physical).expect("canonical physical fields");
        let record = StoredEntityRecordV1::new(
            target(entity_type, 6),
            EntityVersion::new(1).expect("version"),
            genesis.contract_version(),
            binding(&genesis),
            physical,
        )
        .expect("stored record");
        let plan = resolved_at(bundles, 1);
        let raw = snapshot(&plan, vec![EntityObservation::Present(record)]);
        let SnapshotAnalysis::Ready(masks) =
            analyze_snapshot(&plan, &SnapshotPositionMap::ordinary(&plan), &raw).expect("analysis")
        else {
            panic!("no insertion means no expansion limit");
        };
        assert!(masks.bindings[0].is_none());
    }

    #[test]
    fn multiple_insertions_add_exact_six_byte_fields_in_canonical_order() {
        let genesis_source = source(1, false, 1);
        let genesis_compiled = compile_contract_source(&genesis_source).expect("genesis");
        let successor_source = source(2, false, 1).replace(
            "field value: i64",
            "field value: i64 field note: optional<string<8>> field tag: optional<i64>",
        );
        let successor_compiled = compile_contract_successor(&successor_source, &genesis_compiled)
            .expect("two-field successor");
        let bundles = [genesis_compiled, successor_compiled]
            .into_iter()
            .map(|bundle| {
                ValidatedContractBundle::from_compiler_bundle(bundle).expect("catalog bundle")
            })
            .collect::<Vec<_>>();
        let writer = bundles[0].clone();
        let entity_type = entity_type(&writer);
        let raw_record = record(&writer, entity_type, 11, 1, false, 7, Some(0));
        let raw_record_bytes = encode_canonical_record(raw_record.fields())
            .expect("raw encoding")
            .len();
        let plan = resolved_at(bundles, 1);
        let raw = snapshot(&plan, vec![EntityObservation::Present(raw_record)]);
        let SnapshotAnalysis::Ready(masks) =
            analyze_snapshot(&plan, &SnapshotPositionMap::ordinary(&plan), &raw).expect("analysis")
        else {
            panic!("small expansion fits");
        };
        assert_eq!(
            masks.bindings[0]
                .as_ref()
                .expect("two exact insertions")
                .semantic_bytes(),
            1
        );
        let CommandSnapshotMaterialization::Ready(materialized) = plan
            .materialize_command_snapshot(raw)
            .expect("normalization")
        else {
            panic!("small expansion fits");
        };
        let EntityObservation::Present(record) = &materialized.snapshot().bindings()[0] else {
            panic!("present record");
        };
        assert_eq!(
            encode_canonical_record(record.fields())
                .expect("normalized encoding")
                .len(),
            raw_record_bytes + 2 * CANONICAL_NULL_FIELD_BYTES_V1
        );
        assert!(
            record
                .fields()
                .fields()
                .windows(2)
                .all(|pair| pair[0].0 < pair[1].0)
        );
        let optional_ids = materialized
            .resolved_plan()
            .bundle()
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record()
            .fields()
            .iter()
            .filter(|field| field.value_type().is_optional())
            .map(|field| field.id())
            .collect::<Vec<_>>();
        assert_eq!(optional_ids.len(), 2);
        for field_id in optional_ids {
            let index = record
                .fields()
                .fields()
                .binary_search_by_key(&field_id, |(id, _)| *id)
                .expect("inserted field");
            assert_eq!(record.fields().fields()[index].1, CanonicalValue::Null);
        }
    }

    #[test]
    fn actual_masks_require_exact_length_nonempty_bits_and_zero_high_bits() {
        assert!(
            !InsertedNullMask {
                canonical_bits: Box::from([0u8]),
            }
            .has_canonical_shape(4)
        );
        assert!(
            !InsertedNullMask {
                canonical_bits: Box::from([1u8, 0]),
            }
            .has_canonical_shape(4)
        );
        assert!(
            !InsertedNullMask {
                canonical_bits: Box::from([0b1000_0000u8]),
            }
            .has_canonical_shape(4)
        );
        assert!(
            InsertedNullMask::from_positions(9, &[0, 8])
                .expect("canonical mask")
                .has_canonical_shape(9)
        );
    }

    #[test]
    fn one_actual_insertion_in_a_4096_field_schema_charges_exactly_518_bytes() {
        let mask = InsertedNullMask::from_positions(MAX_DECLARATIONS_PER_KIND, &[4095])
            .expect("maximum-width one-bit mask");
        assert_eq!(mask.semantic_bytes(), 512);
        let analysis = RecordAnalysis {
            mask: Some(mask),
            inserted_fields: 1,
            record_limit_exceeded: false,
        };
        let mut destination = Vec::new();
        let mut other = Vec::new();
        let mut third = Vec::new();
        let mut combined_bytes = 0;
        let mut structural_mask_bytes = 0;
        let mut resource_limit = false;
        retain_analysis(
            analysis,
            &mut destination,
            &mut other,
            &mut third,
            &mut combined_bytes,
            &mut structural_mask_bytes,
            &mut resource_limit,
        )
        .expect("checked maximum-width charge");
        assert_eq!(structural_mask_bytes, 512);
        assert_eq!(combined_bytes, CANONICAL_NULL_FIELD_BYTES_V1 + 512);
        assert_eq!(combined_bytes, 518);
        assert!(!resource_limit);
        assert_eq!(destination.len(), 1);
    }

    fn root_source(version: u64, optional_note: bool) -> String {
        let note = if optional_note {
            "field note: optional<string<8>>"
        } else {
            ""
        };
        format!(
            r#"
contract RootMaterialization version {version} {{
  entity Root {{
    key (tenant: uuid, root_id: uuid)
    field total: i64
    {note}
  }}
  entity Child {{
    key (tenant: uuid, root_id: uuid, child_id: uuid)
    field amount: i64
  }}
  aggregate Family {{
    root Root
    child Child
    partition_by tenant
    conflict_key (tenant, root_id)
    invariant non_negative: total >= 0
  }}
  command Change {{
    input request_key: string<128>
    input tenant: uuid
    input root_id: uuid
    input child_id: uuid
    input amount: i64
    idempotency_key request_key
    mutate Child(tenant, root_id, child_id) as child_row else Missing {{}}
    overwrite child_row.amount = amount
    return Changed {{ amount: child_row.amount }}
  }}
}}
"#
        )
    }

    fn target_with_components(entity_type: EntityTypeId, values: &[[u8; 16]]) -> EntityTarget {
        let mut key = EntityKeyBuilder::new(entity_type);
        for value in values {
            key.push_uuid(value).expect("bounded UUID key");
        }
        EntityTarget::new(entity_type, key.finish().expect("entity key")).expect("target")
    }

    #[test]
    fn binding_and_root_masks_remain_positionally_aligned_across_both_applications() {
        let genesis_compiled =
            compile_contract_source(&root_source(1, false)).expect("root genesis");
        let successor_compiled =
            compile_contract_successor(&root_source(2, true), &genesis_compiled)
                .expect("root optional successor");
        let bundles = [genesis_compiled, successor_compiled]
            .into_iter()
            .map(|bundle| {
                ValidatedContractBundle::from_compiler_bundle(bundle).expect("catalog bundle")
            })
            .collect::<Vec<_>>();
        let genesis = bundles[0].clone();
        let successor = bundles[1].clone();
        let root_schema = genesis
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Root")
            .expect("root");
        let child_schema = genesis
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Child")
            .expect("child");
        let tenant = uuid(0xa1);
        let root_id = uuid(0xa2);
        let child_id = uuid(0xa3);
        let child_fields = CanonicalRecord::new(
            child_schema
                .record()
                .fields()
                .iter()
                .map(|field| {
                    let value = match field.name() {
                        "tenant" => CanonicalValue::Uuid(tenant),
                        "root_id" => CanonicalValue::Uuid(root_id),
                        "child_id" => CanonicalValue::Uuid(child_id),
                        "amount" => CanonicalValue::I64(4),
                        unexpected => panic!("unexpected child field {unexpected}"),
                    };
                    (field.id(), value)
                })
                .collect(),
        )
        .expect("child fields");
        let child_record = StoredEntityRecordV1::new(
            target_with_components(child_schema.id(), &[tenant, root_id, child_id]),
            EntityVersion::new(3).expect("version"),
            genesis.contract_version(),
            binding(&genesis),
            child_fields,
        )
        .expect("child record");
        let root_fields = CanonicalRecord::new(
            root_schema
                .record()
                .fields()
                .iter()
                .map(|field| {
                    let value = match field.name() {
                        "tenant" => CanonicalValue::Uuid(tenant),
                        "root_id" => CanonicalValue::Uuid(root_id),
                        "total" => CanonicalValue::I64(4),
                        unexpected => panic!("unexpected root field {unexpected}"),
                    };
                    (field.id(), value)
                })
                .collect(),
        )
        .expect("root fields");
        let root_record = StoredEntityRecordV1::new(
            target_with_components(root_schema.id(), &[tenant, root_id]),
            EntityVersion::new(5).expect("version"),
            genesis.contract_version(),
            binding(&genesis),
            root_fields,
        )
        .expect("root record");
        let plan = resolved_at(bundles, 1);
        assert_eq!(plan.plan().bindings().len(), 1);
        assert_eq!(plan.plan().root_validation_reads().len(), 1);
        let request = SnapshotRequest::new(
            plan.reference().clone(),
            vec![child_record.target().clone()],
            vec![root_record.target().clone()],
            Vec::new(),
        )
        .expect("snapshot request");
        let raw = ReadSnapshot::new(
            &request,
            None,
            vec![EntityObservation::Present(child_record.clone())],
            vec![EntityObservation::Present(root_record.clone())],
            Vec::new(),
        )
        .expect("raw snapshot");
        let SnapshotAnalysis::Ready(masks) =
            analyze_snapshot(&plan, &SnapshotPositionMap::ordinary(&plan), &raw).expect("analysis")
        else {
            panic!("small root expansion fits");
        };
        assert!(masks.bindings[0].is_none());
        assert!(masks.root_validations[0].is_some());

        let CommandSnapshotMaterialization::Ready(materialized) = plan
            .materialize_command_snapshot(raw)
            .expect("root normalization")
        else {
            panic!("small root expansion fits");
        };
        let note_id = successor
            .bundle()
            .schema()
            .entity(root_schema.id())
            .expect("successor root")
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "note")
            .expect("note")
            .id();
        let EntityObservation::Present(normalized_root) =
            &materialized.snapshot().root_validations()[0]
        else {
            panic!("present root");
        };
        assert!(
            normalized_root
                .fields()
                .fields()
                .binary_search_by_key(&note_id, |(id, _)| *id)
                .is_ok()
        );
        let validation_request = materialized.snapshot().validation_request();
        let raw_current = TransactionCurrentState::new(
            &validation_request,
            vec![EntityObservation::Present(child_record)],
            vec![EntityObservation::Present(root_record)],
            Vec::new(),
        )
        .expect("raw current");
        let TransactionCurrentMaterialization::Ready(current) = materialized
            .materialize_transaction_current(raw_current)
            .expect("root reapplication")
        else {
            panic!("dependencies equal");
        };
        assert_eq!(
            current.state().root_validations(),
            materialized.snapshot().root_validations()
        );
    }

    #[test]
    fn absent_root_integrity_dominates_an_earlier_binding_overflow() {
        let genesis_compiled =
            compile_contract_source(&root_source(1, false)).expect("root genesis");
        let successor_source = root_source(2, true).replace(
            "field amount: i64",
            "field amount: i64 field child_note: optional<string<8>>",
        );
        let successor_compiled = compile_contract_successor(&successor_source, &genesis_compiled)
            .expect("root and child optional successor");
        let bundles = [genesis_compiled, successor_compiled]
            .into_iter()
            .map(|bundle| {
                ValidatedContractBundle::from_compiler_bundle(bundle).expect("catalog bundle")
            })
            .collect::<Vec<_>>();
        let writer = bundles[0].clone();
        let child = writer
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Child")
            .expect("child");
        let root = writer
            .bundle()
            .schema()
            .entities()
            .iter()
            .find(|entity| entity.name() == "Root")
            .expect("root");
        let tenant = uuid(0xb1);
        let root_id = uuid(0xb2);
        let child_id = uuid(0xb3);
        let physical_child_fields = |payload: usize| {
            let mut values = child
                .record()
                .fields()
                .iter()
                .map(|field| {
                    let value = match field.name() {
                        "tenant" => CanonicalValue::Uuid(tenant),
                        "root_id" => CanonicalValue::Uuid(root_id),
                        "child_id" => CanonicalValue::Uuid(child_id),
                        "amount" => CanonicalValue::I64(4),
                        unexpected => panic!("unexpected child field {unexpected}"),
                    };
                    (field.id(), value)
                })
                .collect::<Vec<_>>();
            values.push((
                FieldId::new(UNKNOWN_FIELD).expect("unknown field"),
                CanonicalValue::bytes(vec![0; payload]).expect("bounded payload"),
            ));
            CanonicalRecord::new(values).expect("physical child fields")
        };
        let empty_size = encode_canonical_record(&physical_child_fields(0))
            .expect("empty payload encoding")
            .len();
        let desired_raw = MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_NULL_FIELD_BYTES_V1 + 1;
        let payload = desired_raw
            .checked_sub(empty_size)
            .expect("record framing leaves payload room");
        let child_fields = physical_child_fields(payload);
        assert_eq!(
            encode_canonical_record(&child_fields)
                .expect("child encoding")
                .len(),
            desired_raw
        );
        let child_record = StoredEntityRecordV1::new(
            target_with_components(child.id(), &[tenant, root_id, child_id]),
            EntityVersion::new(1).expect("version"),
            writer.contract_version(),
            binding(&writer),
            child_fields,
        )
        .expect("overflowing child source record");
        let root_target = target_with_components(root.id(), &[tenant, root_id]);
        let plan = resolved_at(bundles, 1);
        let request = SnapshotRequest::new(
            plan.reference().clone(),
            vec![child_record.target().clone()],
            vec![root_target.clone()],
            Vec::new(),
        )
        .expect("snapshot request");
        let raw = ReadSnapshot::new(
            &request,
            None,
            vec![EntityObservation::Present(child_record)],
            vec![EntityObservation::Absent(root_target)],
            Vec::new(),
        )
        .expect("structural raw snapshot");
        assert_eq!(
            plan.materialize_command_snapshot(raw)
                .expect_err("root absence must dominate earlier valid overflow")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );
    }

    #[test]
    fn later_integrity_failure_dominates_an_earlier_valid_overflow() {
        let bundles = lineage(2);
        let writer = bundles[0].clone();
        let entity_type = entity_type(&writer);
        let payload = payload_for_record_size(
            &writer,
            entity_type,
            9,
            MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_NULL_FIELD_BYTES_V1 + 1,
        );
        let overflow = record(&writer, entity_type, 9, 1, false, 7, Some(payload));
        let foreign_binding = DurableKeySchemaBindingV1::new(
            riffdb_types::ContractLineage::new("Foreign").expect("lineage"),
            writer.contract_version(),
            writer.bundle_hash(),
        );
        let foreign = StoredEntityRecordV1::new(
            target(entity_type, 10),
            EntityVersion::new(1).expect("version"),
            writer.contract_version(),
            foreign_binding,
            fields(&writer, entity_type, 10, false, 7, None),
        )
        .expect("foreign structural record");
        let schema = writer
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record();
        let value_id = schema
            .fields()
            .iter()
            .find(|field| field.name() == "value")
            .expect("value field")
            .id();
        let mut wrong_type_fields = fields(&writer, entity_type, 11, false, 7, None)
            .fields()
            .to_vec();
        let value_index = wrong_type_fields
            .binary_search_by_key(&value_id, |(id, _)| *id)
            .expect("value position");
        wrong_type_fields[value_index].1 = CanonicalValue::Bool(true);
        let wrong_type = StoredEntityRecordV1::new(
            target(entity_type, 11),
            EntityVersion::new(1).expect("version"),
            writer.contract_version(),
            binding(&writer),
            CanonicalRecord::new(wrong_type_fields).expect("wrong-type physical record"),
        )
        .expect("structural wrong-type record");

        let id_field = schema
            .fields()
            .iter()
            .find(|field| field.name() == "id")
            .expect("id field")
            .id();
        let mut mismatched_key_fields = fields(&writer, entity_type, 12, false, 7, None)
            .fields()
            .to_vec();
        let id_index = mismatched_key_fields
            .binary_search_by_key(&id_field, |(id, _)| *id)
            .expect("id position");
        mismatched_key_fields[id_index].1 = CanonicalValue::Uuid(uuid(13));
        let mismatched_key = StoredEntityRecordV1::new(
            target(entity_type, 12),
            EntityVersion::new(1).expect("version"),
            writer.contract_version(),
            binding(&writer),
            CanonicalRecord::new(mismatched_key_fields).expect("mismatched key fields"),
        )
        .expect("structural key-mismatch record");

        for (case, invalid) in [
            ("foreign writer", foreign),
            ("wrong known-field type", wrong_type),
            ("primary-key field mismatch", mismatched_key),
        ] {
            let plan = resolved_at(bundles.clone(), 1);
            let raw = snapshot(
                &plan,
                vec![
                    EntityObservation::Present(overflow.clone()),
                    EntityObservation::Present(invalid),
                ],
            );
            assert_eq!(
                plan.materialize_command_snapshot(raw)
                    .expect_err(case)
                    .kind(),
                CommandSnapshotMaterializationErrorKind::Integrity,
                "{case} must dominate an earlier valid overflow"
            );
        }
    }

    fn enum_source(version: u64, optional_note: bool) -> String {
        let note = if optional_note {
            "field note: optional<string<8>>"
        } else {
            ""
        };
        format!(
            r#"
contract EnumMaterialization version {version} {{
  enum State {{ Open, Closed }}
  entity Row {{
    key (tenant: uuid, id: uuid)
    field value: i64
    field status: State
    field history: list<State, 4>
    {note}
  }}
  aggregate Rows {{ root Row partition_by tenant conflict_key (tenant) }}
  command Observe {{
    input tenant: uuid
    input first_id: uuid
    input second_id: uuid
    read Row(tenant, first_id) as first else MissingFirst {{}}
    read Row(tenant, second_id) as second else MissingSecond {{}}
    return Found {{ value: first.value }}
  }}
}}
"#
        )
    }

    #[test]
    fn enum_membership_and_nested_list_validation_dominate_earlier_overflow() {
        let genesis_compiled =
            compile_contract_source(&enum_source(1, false)).expect("enum genesis");
        let successor_compiled =
            compile_contract_successor(&enum_source(2, true), &genesis_compiled)
                .expect("enum optional successor");
        let bundles = [genesis_compiled, successor_compiled]
            .into_iter()
            .map(|bundle| {
                ValidatedContractBundle::from_compiler_bundle(bundle).expect("catalog bundle")
            })
            .collect::<Vec<_>>();
        let writer = bundles[0].clone();
        let row = writer.bundle().schema().entities().first().expect("row");
        let state = writer
            .bundle()
            .schema()
            .enums()
            .first()
            .expect("state enum");
        let valid_variant = state.variants().first().expect("Open").id();
        let invalid_variant = riffdb_types::EnumVariantId::new(u32::MAX).expect("invalid variant");
        assert!(!state.contains_variant(invalid_variant));
        let physical_fields = |seed: u8,
                               direct_variant: riffdb_types::EnumVariantId,
                               nested_variant: riffdb_types::EnumVariantId,
                               payload: Option<usize>| {
            let mut values = row
                .record()
                .fields()
                .iter()
                .map(|field| {
                    let value = match field.name() {
                        "tenant" => CanonicalValue::Uuid(uuid(0xaa)),
                        "id" => CanonicalValue::Uuid(uuid(seed)),
                        "value" => CanonicalValue::I64(7),
                        "status" => CanonicalValue::Enum {
                            type_id: state.id(),
                            variant_id: direct_variant,
                        },
                        "history" => CanonicalValue::list(vec![CanonicalValue::Enum {
                            type_id: state.id(),
                            variant_id: nested_variant,
                        }])
                        .expect("bounded history"),
                        unexpected => panic!("unexpected enum fixture field {unexpected}"),
                    };
                    (field.id(), value)
                })
                .collect::<Vec<_>>();
            if let Some(payload) = payload {
                values.push((
                    FieldId::new(UNKNOWN_FIELD).expect("unknown field"),
                    CanonicalValue::bytes(vec![0; payload]).expect("bounded payload"),
                ));
            }
            CanonicalRecord::new(values).expect("enum physical fields")
        };
        let empty = physical_fields(21, valid_variant, valid_variant, Some(0));
        let empty_size = encode_canonical_record(&empty).expect("encoding").len();
        let desired_raw = MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_NULL_FIELD_BYTES_V1 + 1;
        let payload = desired_raw.checked_sub(empty_size).expect("payload room");
        let overflow_fields = physical_fields(21, valid_variant, valid_variant, Some(payload));
        let overflow = StoredEntityRecordV1::new(
            target(row.id(), 21),
            EntityVersion::new(1).expect("version"),
            writer.contract_version(),
            binding(&writer),
            overflow_fields,
        )
        .expect("overflow record");

        for (case, direct_variant, nested_variant) in [
            ("direct invalid enum", invalid_variant, valid_variant),
            ("nested invalid enum", valid_variant, invalid_variant),
        ] {
            let invalid = StoredEntityRecordV1::new(
                target(row.id(), 22),
                EntityVersion::new(1).expect("version"),
                writer.contract_version(),
                binding(&writer),
                physical_fields(22, direct_variant, nested_variant, None),
            )
            .expect("structural invalid-enum record");
            let plan = resolved_at(bundles.clone(), 1);
            let raw = snapshot(
                &plan,
                vec![
                    EntityObservation::Present(overflow.clone()),
                    EntityObservation::Present(invalid),
                ],
            );
            assert_eq!(
                plan.materialize_command_snapshot(raw)
                    .expect_err(case)
                    .kind(),
                CommandSnapshotMaterializationErrorKind::Integrity,
                "{case} must dominate an earlier valid overflow"
            );
        }
    }

    #[test]
    fn per_record_exact_limit_succeeds_and_equal_plus_one_retains_only_raw_evidence() {
        let bundles = lineage(1);
        let writer = bundles[0].clone();
        let entity_type = entity_type(&writer);
        let exact_payload = payload_for_record_size(
            &writer,
            entity_type,
            7,
            MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_NULL_FIELD_BYTES_V1,
        );
        let exact_record = record(&writer, entity_type, 7, 1, false, 7, Some(exact_payload));
        let exact_plan = resolved_at(bundles.clone(), 1);
        let exact_snapshot = snapshot(&exact_plan, vec![EntityObservation::Present(exact_record)]);
        let CommandSnapshotMaterialization::Ready(exact) = exact_plan
            .materialize_command_snapshot(exact_snapshot)
            .expect("exact record limit")
        else {
            panic!("exact record limit must be accepted");
        };
        let EntityObservation::Present(exact_record) = &exact.snapshot().bindings()[0] else {
            panic!("present record");
        };
        assert_eq!(
            encode_canonical_record(exact_record.fields())
                .expect("normalized encoding")
                .len(),
            MAX_CANONICAL_DOCUMENT_BYTES
        );

        let overflow_payload = payload_for_record_size(
            &writer,
            entity_type,
            8,
            MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_NULL_FIELD_BYTES_V1 + 1,
        );
        let overflow_record = record(&writer, entity_type, 8, 1, false, 7, Some(overflow_payload));
        let overflow_plan = resolved_at(bundles, 1);
        let raw_snapshot = snapshot(
            &overflow_plan,
            vec![EntityObservation::Present(overflow_record.clone())],
        );
        let raw_bytes = raw_snapshot.semantic_bytes();
        let CommandSnapshotMaterialization::ResourceLimit(evidence) = overflow_plan
            .materialize_command_snapshot(raw_snapshot)
            .expect("valid over-limit expansion")
        else {
            panic!("one byte over record limit must retain resource evidence");
        };
        assert_eq!(evidence.raw_snapshot().semantic_bytes(), raw_bytes);
        let raw_current = current(
            evidence.raw_snapshot(),
            vec![EntityObservation::Present(overflow_record.clone())],
        );
        assert_eq!(
            evidence
                .recheck_transaction_current(raw_current)
                .expect("same raw evidence"),
            ResourceLimitRecheck::Confirmed
        );

        let changed = record(&writer, entity_type, 8, 2, false, 7, Some(overflow_payload));
        let changed = current(
            evidence.raw_snapshot(),
            vec![EntityObservation::Present(changed)],
        );
        assert_eq!(
            evidence
                .recheck_transaction_current(changed)
                .expect("dependency change"),
            ResourceLimitRecheck::DependencyChanged
        );

        let drift = record(&writer, entity_type, 8, 1, false, 8, Some(overflow_payload));
        let drift = current(
            evidence.raw_snapshot(),
            vec![EntityObservation::Present(drift)],
        );
        assert_eq!(
            evidence
                .recheck_transaction_current(drift)
                .expect_err("same-version raw resource evidence drift is integrity")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );
        let wrong_binding = StoredEntityRecordV1::new(
            overflow_record.target().clone(),
            overflow_record.entity_version(),
            overflow_record.written_by_contract(),
            DurableKeySchemaBindingV1::new(
                writer.lineage().clone(),
                writer.contract_version(),
                riffdb_types::ContractBundleHash::from_bytes([0xe1; 32]),
            ),
            overflow_record.fields().clone(),
        )
        .expect("wrong-binding resource record");
        let wrong_binding = current(
            evidence.raw_snapshot(),
            vec![EntityObservation::Present(wrong_binding)],
        );
        assert_eq!(
            evidence
                .recheck_transaction_current(wrong_binding)
                .expect_err("equal-version resource schema drift is integrity")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );
        assert_eq!(
            format!("{evidence:?}"),
            "CommandSnapshotResourceLimitEvidence([REDACTED])"
        );
    }

    fn aggregate_snapshot(
        bundles: &[ValidatedContractBundle],
        last_payload_adjustment: usize,
    ) -> (ResolvedExecutablePlan, ReadSnapshot, Vec<EntityObservation>) {
        const POSITIONS: usize = 16;
        let writer = &bundles[0];
        let entity_type = entity_type(writer);
        let large_payload = payload_for_record_size(
            writer,
            entity_type,
            20,
            MAX_CANONICAL_DOCUMENT_BYTES - CANONICAL_NULL_FIELD_BYTES_V1,
        );
        let plan = resolved_at(bundles.to_vec(), 1);
        let mut observations = (0..POSITIONS - 1)
            .map(|index| {
                EntityObservation::Present(record(
                    writer,
                    entity_type,
                    20 + u8::try_from(index).expect("seed"),
                    1,
                    false,
                    7,
                    Some(large_payload),
                ))
            })
            .collect::<Vec<_>>();
        observations.push(EntityObservation::Present(record(
            writer,
            entity_type,
            40,
            1,
            false,
            7,
            Some(0),
        )));
        let baseline = snapshot(&plan, observations.clone());
        let mask_bytes = POSITIONS;
        let inserted_bytes = POSITIONS * CANONICAL_NULL_FIELD_BYTES_V1;
        let desired_raw = riffdb_storage_api::MAX_READ_SNAPSHOT_BYTES - mask_bytes - inserted_bytes
            + last_payload_adjustment;
        let final_payload = desired_raw
            .checked_sub(baseline.semantic_bytes())
            .expect("baseline leaves room for the final payload");
        observations[POSITIONS - 1] = EntityObservation::Present(record(
            writer,
            entity_type,
            40,
            1,
            false,
            7,
            Some(final_payload),
        ));
        let snapshot = snapshot(&plan, observations.clone());
        assert_eq!(snapshot.semantic_bytes(), desired_raw);
        (plan, snapshot, observations)
    }

    #[test]
    fn combined_snapshot_and_exact_actual_masks_freeze_sixteen_mib_boundary() {
        let bundles = lineage(16);
        let (exact_plan, exact_snapshot, _) = aggregate_snapshot(&bundles, 0);
        let CommandSnapshotMaterialization::Ready(exact) = exact_plan
            .materialize_command_snapshot(exact_snapshot)
            .expect("exact combined limit")
        else {
            panic!("exactly 16 MiB must be accepted");
        };
        assert_eq!(
            exact.snapshot().semantic_bytes() + 16,
            riffdb_storage_api::MAX_READ_SNAPSHOT_BYTES
        );

        let (overflow_plan, overflow_snapshot, observations) = aggregate_snapshot(&bundles, 1);
        let CommandSnapshotMaterialization::ResourceLimit(evidence) = overflow_plan
            .materialize_command_snapshot(overflow_snapshot)
            .expect("valid aggregate overflow")
        else {
            panic!("combined limit plus one must reject");
        };
        let current = current(evidence.raw_snapshot(), observations);
        assert_eq!(
            evidence
                .recheck_transaction_current(current)
                .expect("deterministic overflow reproduction"),
            ResourceLimitRecheck::Confirmed
        );

        let (malformed_plan, _, mut malformed_observations) =
            aggregate_snapshot(&bundles, 16 * 7 - 1);
        let writer = &bundles[0];
        let entity_type = entity_type(writer);
        let id_field = writer
            .bundle()
            .schema()
            .entity(entity_type)
            .expect("entity")
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "id")
            .expect("id field")
            .id();
        let EntityObservation::Present(last) = &malformed_observations[15] else {
            panic!("present last observation");
        };
        let mut mismatched_fields = last.fields().fields().to_vec();
        let id_index = mismatched_fields
            .binary_search_by_key(&id_field, |(id, _)| *id)
            .expect("id position");
        mismatched_fields[id_index].1 = CanonicalValue::Uuid(uuid(41));
        let mismatched = StoredEntityRecordV1::new(
            last.target().clone(),
            last.entity_version(),
            last.written_by_contract(),
            last.schema_binding().clone(),
            CanonicalRecord::new(mismatched_fields).expect("mismatched fields"),
        )
        .expect("structural mismatch");
        malformed_observations[15] = EntityObservation::Present(mismatched);
        let malformed_snapshot = snapshot(&malformed_plan, malformed_observations);
        assert_eq!(
            malformed_snapshot.semantic_bytes(),
            riffdb_storage_api::MAX_READ_SNAPSHOT_BYTES - 1
        );
        assert_eq!(
            malformed_plan
                .materialize_command_snapshot(malformed_snapshot)
                .expect_err("later key mismatch must dominate aggregate overflow")
                .kind(),
            CommandSnapshotMaterializationErrorKind::Integrity
        );
    }
    mod indexed_selection {
        use super::*;
        include!("materialization_selection_tests.rs");
    }
}
