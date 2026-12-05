//! Observation authority for every protected row a command observes (ADR-0424).
//!
//! Before the runtime evaluates a command, each present observation of a
//! protected entity is authorized by its binding's operation class: a `read`
//! binding by Read; `mutate`, `init_or_mutate` and `observe_or_initialize` by
//! Update with the current row as both current and successor; `delete` by
//! Delete; a root-validation read that lists accessed fields by Read. A denied
//! `read`, `mutate` or `delete` observation is answered as absent (decision 2)
//! unless the principal may Read the same row, which refuses as today; every
//! other denial refuses the whole command. The runtime stays policy-free: the
//! read view that reads each row decides it through [`ObservationDecider`]
//! and answers a hidden row as a missing key, charged as one (Amendment 1),
//! and the transaction-current verifier re-proves every decision.

use riffdb_catalog::{CommandPolicyObservationV1, CommandPolicyPositions, ResolvedExecutablePlan};
use riffdb_contract_ir::{
    BindingMode, RowPolicyExpressionNodeV1, RowPolicyOperandV1, RowPolicyOperationV1,
    RowPolicyValueSourceV1,
};
use riffdb_policy::AuthorizedCommandRowPolicyContextV1;
use riffdb_storage_api::{
    EntityObservationPosition, IndexRangeTarget, MAX_STAGED_WRITE_BYTES, SnapshotCascadeCutOff,
    SnapshotCascadeDecision, SnapshotObservationDecider, SnapshotPolicyEvidence, SnapshotRequest,
    SnapshotRowVisibility, StorageError, StorageErrorKind, StoredEntityRecordV1,
    TransactionCurrentPolicyLookupV1, TransactionCurrentPolicyRequestV1,
    TransactionCurrentPolicyStateV1,
};
use riffdb_types::{CanonicalRecord, CapabilityRowPolicyOperationV1, EntityTypeId, PartitionKey};

use crate::command_validation::{capability_matches_policy_context, entity_is_policy_protected};

/// One delete binding's cascade predecessors, in cascade target order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CascadeGroup {
    /// The delete binding's snapshot slot.
    pub(crate) slot: usize,
    /// Its predecessors' positions among the request's cascade targets.
    pub(crate) positions: std::ops::Range<usize>,
}

/// How a denied observation is answered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DenialAnswer {
    /// A `read` binding: the row is absent.
    Absent,
    /// A `mutate` or `delete` binding: absent unless the principal may Read it.
    AbsentUnlessReadable,
    /// An initialized binding or a root-validation read: refuse the command.
    Refuse,
}

/// The authority decision for one observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ObservationOutcome {
    Visible,
    Hidden,
    Refused,
}

/// One protected present observation and the decision taken for it.
struct ObservationEntry {
    entity: EntityTypeId,
    operation: RowPolicyOperationV1,
    answer: DenialAnswer,
    fields: CanonicalRecord,
    outcome: ObservationOutcome,
}

/// Every decision taken before evaluation, retained for the verifier.
#[derive(Default)]
pub(crate) struct ObservationDecisions {
    entries: Vec<ObservationEntry>,
    binds_protected: bool,
}

#[cfg(test)]
impl ObservationDecisions {
    /// The field ids each retained entry holds, in entry order.
    pub(crate) fn retained_fields_for_test(&self) -> Vec<Vec<riffdb_types::FieldId>> {
        self.entries
            .iter()
            .map(|entry| {
                entry
                    .fields
                    .fields()
                    .iter()
                    .map(|(field, _)| *field)
                    .collect()
            })
            .collect()
    }
}

impl std::fmt::Debug for ObservationDecisions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ObservationDecisions([REDACTED])")
    }
}

/// Result of observation authority before evaluation.
pub(crate) enum ObservationVerdict {
    /// Evaluate the snapshot whose hidden rows the read view answered absent.
    Proceed(ObservationDecisions),
    /// The command is refused with `AuthorizationDenied`, nothing persisted.
    Refused,
}

/// Result of re-proving retained decisions in a later read view.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ObservationRecheck {
    /// The capability still matches and every decision is unchanged.
    Unchanged,
    /// At least one decision differs: a dependency change, never a denial.
    Changed,
    /// The current capability is missing or no longer matches.
    Denied,
}

fn binding_answer(mode: BindingMode) -> Option<(RowPolicyOperationV1, DenialAnswer)> {
    match mode {
        BindingMode::Read => Some((RowPolicyOperationV1::Read, DenialAnswer::Absent)),
        BindingMode::Mutate => Some((
            RowPolicyOperationV1::Update,
            DenialAnswer::AbsentUnlessReadable,
        )),
        BindingMode::Delete => Some((
            RowPolicyOperationV1::Delete,
            DenialAnswer::AbsentUnlessReadable,
        )),
        BindingMode::InitOrMutate | BindingMode::ObserveOrInitialize => {
            Some((RowPolicyOperationV1::Update, DenialAnswer::Refuse))
        }
        // A create binding's present row only answers its duplicate outcome:
        // occupancy, the accepted bounded inference (decision 7).
        BindingMode::Create => None,
    }
}

const fn capability_operation(operation: RowPolicyOperationV1) -> CapabilityRowPolicyOperationV1 {
    match operation {
        RowPolicyOperationV1::Read => CapabilityRowPolicyOperationV1::Read,
        RowPolicyOperationV1::Create => CapabilityRowPolicyOperationV1::Create,
        RowPolicyOperationV1::Update => CapabilityRowPolicyOperationV1::Update,
        RowPolicyOperationV1::Delete => CapabilityRowPolicyOperationV1::Delete,
    }
}

/// Whether the plan binds any protected entity, including a protected root
/// read for its accessed fields.
pub(crate) fn plan_binds_protected(resolved: &ResolvedExecutablePlan) -> bool {
    let plan = resolved.plan();
    plan.bindings()
        .iter()
        .any(|binding| entity_is_policy_protected(resolved, binding.entity_type()))
        || plan.root_validation_reads().iter().any(|read| {
            !read.accessed_fields().is_empty()
                && entity_is_policy_protected(resolved, read.entity_type())
        })
}

/// Whether any row policy over an entity the plan binds or validates reads
/// relationship rows (an indexed `exists`). Those rows are policy evidence,
/// outside the read set, so binding keys cannot prove such a command
/// independent of the commands staged before it in one writer group.
pub(crate) fn plan_reads_relationship_evidence(resolved: &ResolvedExecutablePlan) -> bool {
    let plan = resolved.plan();
    let policies = resolved.bundle().bundle().row_policies().policies();
    let reads_relationship = |entity: EntityTypeId| {
        policies.iter().any(|policy| {
            policy.entity() == entity
                && policy.rules().iter().any(|rule| {
                    rule.nodes()
                        .iter()
                        .any(|node| matches!(node, RowPolicyExpressionNodeV1::IndexedExists { .. }))
                })
        })
    };
    plan.bindings()
        .iter()
        .any(|binding| reads_relationship(binding.entity_type()))
        || plan
            .root_validation_reads()
            .iter()
            .any(|read| reads_relationship(read.entity_type()))
}

/// Decision 3: the capability's row-policy grant must name every protected
/// bound entity's policy with every operation decision 1 needs. Checked from
/// the plan alone, before any snapshot read.
pub(crate) fn grant_covers_plan(
    resolved: &ResolvedExecutablePlan,
    context: Option<&AuthorizedCommandRowPolicyContextV1>,
) -> bool {
    let plan = resolved.plan();
    let mut needs = Vec::new();
    for binding in plan.bindings() {
        if !entity_is_policy_protected(resolved, binding.entity_type()) {
            continue;
        }
        needs.push((
            binding.entity_type(),
            binding_answer(binding.mode()).map(|(operation, _)| operation),
        ));
    }
    for read in plan.root_validation_reads() {
        if !read.accessed_fields().is_empty()
            && entity_is_policy_protected(resolved, read.entity_type())
        {
            needs.push((read.entity_type(), Some(RowPolicyOperationV1::Read)));
        }
    }
    if needs.is_empty() {
        return true;
    }
    let Some(context) = context else {
        return false;
    };
    let lineage = resolved.reference().contract_lineage();
    needs.into_iter().all(|(entity, operation)| {
        context.protects(entity)
            && context
                .internal_authority()
                .internal_grant()
                .bindings()
                .iter()
                .find(|binding| binding.lineage() == lineage && binding.entity_type() == entity)
                .is_some_and(|binding| {
                    operation.is_none_or(|operation| {
                        binding
                            .operations()
                            .contains(&capability_operation(operation))
                    })
                })
    })
}

/// The entry decision 1 authorizes for one present observation, if the
/// observation is protected and its binding is decided here.
fn select_entry(
    resolved: &ResolvedExecutablePlan,
    observation: CommandPolicyObservationV1,
) -> Result<Option<ObservationEntry>, ()> {
    let plan = resolved.plan();
    if !entity_is_policy_protected(resolved, observation.entity_type()) {
        return Ok(None);
    }
    let (operation, answer) = match observation.position() {
        EntityObservationPosition::Binding(_) => {
            let binding = plan.bindings().get(observation.plan_index()).ok_or(())?;
            // Indexed selection keeps its Update transition over the
            // selected row in the verifier (decision 7).
            if plan
                .indexed_selection()
                .is_some_and(|(selection, _)| selection.entity_type() == binding.entity_type())
            {
                return Ok(None);
            }
            let Some(decided) = binding_answer(binding.mode()) else {
                return Ok(None);
            };
            decided
        }
        EntityObservationPosition::RootValidation(_) => {
            let read = plan
                .root_validation_reads()
                .get(observation.plan_index())
                .ok_or(())?;
            if read.accessed_fields().is_empty() {
                return Ok(None);
            }
            (RowPolicyOperationV1::Read, DenialAnswer::Refuse)
        }
        EntityObservationPosition::CascadePredecessor(_) => return Ok(None),
    };
    Ok(Some(ObservationEntry {
        entity: observation.entity_type(),
        operation,
        answer,
        fields: policy_fields(resolved, observation.entity_type(), observation.fields())?,
        outcome: ObservationOutcome::Visible,
    }))
}

/// The row restricted to the fields the entity's row policy reads, which is
/// all a decision (and its recheck) evaluates. The retained bytes per entry
/// are therefore bounded by the declared sizes of the policy's operand
/// fields, never by the rest of the row.
fn policy_fields(
    resolved: &ResolvedExecutablePlan,
    entity: EntityTypeId,
    row: &CanonicalRecord,
) -> Result<CanonicalRecord, ()> {
    let mut referenced = Vec::new();
    for policy in resolved
        .bundle()
        .bundle()
        .row_policies()
        .policies()
        .iter()
        .filter(|policy| policy.entity() == entity)
    {
        for node in policy.rules().iter().flat_map(|rule| rule.nodes()) {
            let operands: &[RowPolicyOperandV1] = match node {
                RowPolicyExpressionNodeV1::Operand(operand) => std::slice::from_ref(operand),
                RowPolicyExpressionNodeV1::IndexedExists { arguments, .. } => arguments,
                _ => &[],
            };
            for operand in operands {
                if let RowPolicyValueSourceV1::RowField(field) = operand.source() {
                    referenced.push(*field);
                }
            }
        }
    }
    CanonicalRecord::new(
        row.fields()
            .iter()
            .filter(|(field, _)| referenced.contains(field))
            .cloned()
            .collect(),
    )
    .map_err(|_| ())
}

/// Lookups of one entry: its operation's, then Read's when a denial of a
/// mutate or delete row depends on whether the principal may read it.
fn entry_lookups(
    context: &AuthorizedCommandRowPolicyContextV1,
    entry: &ObservationEntry,
) -> (
    Option<Vec<TransactionCurrentPolicyLookupV1>>,
    Option<Vec<TransactionCurrentPolicyLookupV1>>,
) {
    let lookups = |operation| {
        let lookups = context
            .relationship_lookups(
                entry.entity,
                operation,
                Some(&entry.fields),
                Some(&entry.fields),
            )
            .ok()?;
        lookups
            .iter()
            .map(|lookup| {
                TransactionCurrentPolicyLookupV1::new(
                    lookup.target_entity(),
                    lookup.index_id(),
                    lookup.partition().clone(),
                    lookup.index_prefix().to_vec(),
                )
                .ok()
            })
            .collect::<Option<Vec<_>>>()
    };
    let primary = lookups(entry.operation);
    let read = (entry.answer == DenialAnswer::AbsentUnlessReadable)
        .then(|| lookups(RowPolicyOperationV1::Read))
        .flatten();
    (primary, read)
}

/// The closed policy request for every entry, in entry order.
fn policy_request(
    context: &AuthorizedCommandRowPolicyContextV1,
    entries: &[ObservationEntry],
) -> Result<TransactionCurrentPolicyRequestV1, ()> {
    let mut all = Vec::new();
    for entry in entries {
        let (primary, read) = entry_lookups(context, entry);
        all.extend(primary.into_iter().flatten());
        all.extend(read.into_iter().flatten());
    }
    TransactionCurrentPolicyRequestV1::new(
        context
            .internal_authority()
            .internal_principal()
            .capability_id(),
        all,
    )
    .map_err(|_| ())
}

/// Decides every entry from positional relationship evidence.
fn decide(
    context: &AuthorizedCommandRowPolicyContextV1,
    entries: &[ObservationEntry],
    evidence: &[bool],
) -> Result<Vec<ObservationOutcome>, ()> {
    let mut evidence = evidence;
    let mut outcomes = Vec::with_capacity(entries.len());
    for entry in entries {
        let (primary, read) = entry_lookups(context, entry);
        let mut allows = |operation, lookups: Option<Vec<TransactionCurrentPolicyLookupV1>>| {
            let Some(lookups) = lookups else {
                // The grant lacks this operation, or the policy cannot derive
                // its lookups: the operation does not authorize the row.
                return Ok(false);
            };
            let (selected, remaining) = evidence.split_at_checked(lookups.len()).ok_or(())?;
            evidence = remaining;
            Ok(context.allows_transition(
                entry.entity,
                operation,
                Some(&entry.fields),
                Some(&entry.fields),
                selected,
            ))
        };
        let allowed = allows(entry.operation, primary)?;
        let readable = if entry.answer == DenialAnswer::AbsentUnlessReadable {
            allows(RowPolicyOperationV1::Read, read)?
        } else {
            false
        };
        outcomes.push(match (allowed, entry.answer) {
            (true, _) => ObservationOutcome::Visible,
            (false, DenialAnswer::Absent) => ObservationOutcome::Hidden,
            (false, DenialAnswer::AbsentUnlessReadable) if readable => ObservationOutcome::Refused,
            (false, DenialAnswer::AbsentUnlessReadable) => ObservationOutcome::Hidden,
            (false, DenialAnswer::Refuse) => ObservationOutcome::Refused,
        });
    }
    if !evidence.is_empty() {
        return Err(());
    }
    Ok(outcomes)
}

/// Decides every present protected row inside the read view that reads it
/// (ADR-0424 decisions 1 and 2, Amendment 1).
///
/// A hidden or refused row is answered to storage as hidden, so it is charged
/// as a missing key and, for a delete binding, its delete check reads no
/// entries. A refusal is remembered and refuses the command after the read.
pub(crate) struct ObservationDecider<'a> {
    resolved: &'a ResolvedExecutablePlan,
    context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
    input: Option<&'a CanonicalRecord>,
    partition: Option<&'a PartitionKey>,
    require_capability: bool,
    binds_protected: bool,
    /// The plan index of each binding position the input derives, for a
    /// mutation whose binding targets the input alone determines (no indexed
    /// selection). A read that decides only create occupancy maps its
    /// binding positions through these instead of deriving the policy
    /// position map, which it never otherwise needs.
    input_binding_plan_indices: Option<&'a [u32]>,
    /// The delete bindings the attempt's cascade discovery showed, when this
    /// read continues that discovery; `None` for a first read.
    shown_deletes: Option<&'a [usize]>,
    /// The delete bindings whose predecessors this read decides, in cascade
    /// target order; empty for a read that continues no discovery.
    cascade_groups: &'a [CascadeGroup],
    cascade: Vec<CascadeGroupState>,
    cascade_bytes: usize,
    held_hidden_bytes: usize,
    positions: Option<CommandPolicyPositions>,
    entries: Vec<ObservationEntry>,
    unread_ranges: Vec<IndexRangeTarget>,
    shown_now: Vec<usize>,
    refused: bool,
    discovery_changed: bool,
}

/// The real delete records one cascade binding's predecessors stage so far
/// (ADR-0424 Amendment 2 item 4).
#[derive(Clone, Copy, Default)]
struct CascadeGroupState {
    bytes: usize,
    hidden_bytes: usize,
    cut: bool,
}

/// The decisions one decided read took.
pub(crate) struct ObservationRead {
    pub(crate) verdict: ObservationVerdict,
    /// Delete bindings this read showed, so a later read of the same attempt
    /// can tell whether its discovery still holds.
    pub(crate) shown_deletes: Vec<usize>,
    /// This read decided a delete binding differently from the attempt's
    /// cascade discovery: a visibility change between the two reads, which
    /// the attempt answers as a changed decision (ADR-0424 decision 4) by
    /// evaluating again.
    pub(crate) discovery_changed: bool,
}

impl<'a> ObservationDecider<'a> {
    /// A mutation's decider. `shown_deletes` is `Some` when this read
    /// continues a cascade discovery of the same attempt, with the delete
    /// bindings that discovery showed.
    pub(crate) fn for_mutation(
        resolved: &'a ResolvedExecutablePlan,
        context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
        input: &'a CanonicalRecord,
        partition: &'a PartitionKey,
        shown_deletes: Option<&'a [usize]>,
        cascade_groups: &'a [CascadeGroup],
        input_binding_plan_indices: &'a [u32],
    ) -> Self {
        let mut decider = Self::new(
            resolved,
            context,
            Some(input),
            Some(partition),
            false,
            shown_deletes,
        );
        decider.cascade_groups = cascade_groups;
        if resolved.plan().indexed_selection().is_none() {
            decider.input_binding_plan_indices = Some(input_binding_plan_indices);
        }
        decider
    }

    /// The read-only lane's decider, which also proves the stored capability
    /// in the same read view before any row is read (decision 5). The lane
    /// keeps no read set and no recheck, so it retains no row.
    pub(crate) fn for_read_only(
        resolved: &'a ResolvedExecutablePlan,
        context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
    ) -> Self {
        Self::new(resolved, context, None, None, true, None)
    }

    fn new(
        resolved: &'a ResolvedExecutablePlan,
        context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
        input: Option<&'a CanonicalRecord>,
        partition: Option<&'a PartitionKey>,
        require_capability: bool,
        shown_deletes: Option<&'a [usize]>,
    ) -> Self {
        Self {
            resolved,
            context,
            input,
            partition,
            require_capability,
            binds_protected: plan_binds_protected(resolved),
            input_binding_plan_indices: None,
            shown_deletes,
            cascade_groups: &[],
            cascade: Vec::new(),
            cascade_bytes: 0,
            held_hidden_bytes: 0,
            positions: None,
            entries: Vec::new(),
            unread_ranges: Vec::new(),
            shown_now: Vec::new(),
            refused: false,
            discovery_changed: false,
        }
    }

    /// Whether reads need this decider at all: the plan binds a protected
    /// entity, creates a row whose occupancy enters as occupancy only, or the
    /// read decides cascade predecessors (ADR-0424 Amendment 2).
    pub(crate) fn decides(&self) -> bool {
        self.binds_protected
            || !self.cascade_groups.is_empty()
            || self
                .resolved
                .plan()
                .bindings()
                .iter()
                .any(|binding| binding.mode() == BindingMode::Create)
    }

    /// The decisions of the finished read. Decided cascade predecessors are
    /// rechecked like any protected observation.
    pub(crate) fn into_read(self) -> ObservationRead {
        #[cfg(feature = "test-fixtures")]
        if let (Some(context), false) = (self.context, self.cascade_groups.is_empty()) {
            count_cascade_read(
                context
                    .internal_authority()
                    .internal_principal()
                    .capability_id(),
            );
        }
        let verdict = if !self.binds_protected && self.entries.is_empty() {
            ObservationVerdict::Proceed(ObservationDecisions::default())
        } else if self.refused {
            ObservationVerdict::Refused
        } else {
            ObservationVerdict::Proceed(ObservationDecisions {
                entries: self.entries,
                binds_protected: true,
            })
        };
        ObservationRead {
            verdict,
            shown_deletes: self.shown_now,
            discovery_changed: self.discovery_changed,
        }
    }

    /// A read that continues a discovery and decides a delete binding
    /// differently from it stops before any dependent read.
    fn changed_discovery(&mut self) -> Result<SnapshotRowVisibility, StorageError> {
        self.discovery_changed = true;
        Err(StorageError::new(StorageErrorKind::Unavailable, None))
    }

    fn outcome(
        &self,
        entry: &ObservationEntry,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<ObservationOutcome, StorageError> {
        let Some(context) = self.context else {
            // Coverage is decision 3's refusal at admission; a present
            // protected row without a row-policy context is refused.
            return Ok(ObservationOutcome::Refused);
        };
        let entries = std::slice::from_ref(entry);
        let request = policy_request(context, entries).map_err(|()| invariant())?;
        let relationships = if request.lookups().is_empty() {
            Vec::new()
        } else {
            match read_entry_evidence(evidence, &request)? {
                Some(state) => state.relationship_exists().to_vec(),
                // An over-wide relationship probe proves nothing, exactly as
                // it proves nothing for a missing key: the row is denied.
                None => return Ok(denied_outcome(entry)),
            }
        };
        decide(context, entries, &relationships)
            .map_err(|()| invariant())?
            .pop()
            .ok_or_else(invariant)
    }
}

impl SnapshotObservationDecider for ObservationDecider<'_> {
    fn begin(
        &mut self,
        request: &SnapshotRequest,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<(), StorageError> {
        // A read that decides only create occupancy needs no policy position
        // map: its binding positions come from the input's facts.
        let occupancy_only = !self.binds_protected
            && self.cascade_groups.is_empty()
            && self
                .input_binding_plan_indices
                .is_some_and(|indices| indices.len() == request.binding_targets().len());
        self.positions = if self.decides() && !occupancy_only {
            Some(
                self.resolved
                    .command_policy_positions(self.input, request)
                    .map_err(|_| invariant())?,
            )
        } else {
            None
        };
        self.entries.clear();
        self.unread_ranges.clear();
        self.shown_now.clear();
        self.refused = false;
        self.discovery_changed = false;
        self.cascade = vec![CascadeGroupState::default(); self.cascade_groups.len()];
        self.cascade_bytes = 0;
        self.held_hidden_bytes = 0;
        if !self.binds_protected || !self.require_capability {
            return Ok(());
        }
        // The read-only lane proves the stored capability in this view before
        // reading any row, so no later read failure answers before the proof
        // (decision 5).
        let Some(context) = self.context else {
            self.refused = true;
            return Ok(());
        };
        let request = policy_request(context, &[]).map_err(|()| invariant())?;
        let state = evidence.read_policy_evidence(&request)?;
        if !state
            .capability()
            .is_some_and(|capability| capability_matches_policy_context(context, capability))
        {
            self.refused = true;
        }
        Ok(())
    }

    fn decide(
        &mut self,
        position: EntityObservationPosition,
        record: &StoredEntityRecordV1,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotRowVisibility, StorageError> {
        // A create binding's present row enters as occupancy only, its
        // version retained and its fields unread, so it answers the
        // duplicate outcome whatever its size or visibility (Amendment 2
        // item 2).
        if let EntityObservationPosition::Binding(index) = position {
            let plan_index = match (&self.positions, self.input_binding_plan_indices) {
                (Some(positions), _) => self
                    .resolved
                    .command_policy_plan_index(positions, position)
                    .ok_or_else(invariant)?,
                (None, Some(indices)) => *indices.get(index).ok_or_else(invariant)? as usize,
                (None, None) => return Err(invariant()),
            };
            if self
                .resolved
                .plan()
                .bindings()
                .get(plan_index)
                .ok_or_else(invariant)?
                .mode()
                == BindingMode::Create
            {
                return Ok(SnapshotRowVisibility::Hidden);
            }
        }
        if !self.binds_protected {
            return Ok(SnapshotRowVisibility::Visible);
        }
        let observation = self
            .resolved
            .command_policy_observation(
                self.positions.as_ref().ok_or_else(invariant)?,
                position,
                record,
            )
            .map_err(|_| invariant())?;
        let plan_index = observation.plan_index();
        let Some(mut entry) = select_entry(self.resolved, observation).map_err(|()| invariant())?
        else {
            return Ok(SnapshotRowVisibility::Visible);
        };
        let outcome = self.outcome(&entry, evidence)?;
        entry.outcome = outcome;
        self.refused |= outcome == ObservationOutcome::Refused;
        if let EntityObservationPosition::Binding(index) = position
            && self
                .resolved
                .plan()
                .bindings()
                .get(plan_index)
                .is_some_and(|binding| binding.mode() == BindingMode::Delete)
        {
            let shown_before = self.shown_deletes.map(|shown| shown.contains(&index));
            if outcome == ObservationOutcome::Visible {
                if shown_before == Some(false) {
                    // Discovery hid this row, so its children are not among
                    // the predecessors this read was asked for.
                    return self.changed_discovery();
                }
                self.shown_now.push(index);
            } else if shown_before == Some(true) {
                // Discovery showed this row and read its predecessors under
                // that decision; this read cannot stand.
                return self.changed_discovery();
            } else {
                let partition = self.partition.ok_or_else(invariant)?;
                let ranges = crate::command_index::delete_binding_ranges(
                    self.resolved,
                    partition,
                    plan_index,
                    record.target().key(),
                )
                .map_err(|_| invariant())?;
                self.unread_ranges
                    .extend(ranges.into_iter().map(|(target, _)| target));
            }
        }
        // The read-only lane has no recheck, so it retains no row; the
        // mutating lanes retain only the fields the policy reads.
        if !self.require_capability {
            self.entries.push(entry);
        }
        Ok(match outcome {
            ObservationOutcome::Visible => SnapshotRowVisibility::Visible,
            ObservationOutcome::Hidden | ObservationOutcome::Refused => {
                SnapshotRowVisibility::Hidden
            }
        })
    }

    fn decide_cascade(
        &mut self,
        index: usize,
        record: &StoredEntityRecordV1,
        semantic_bytes: usize,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotCascadeDecision, StorageError> {
        let group = self
            .cascade_groups
            .iter()
            .position(|group| group.positions.contains(&index))
            .ok_or_else(invariant)?;
        // Item 3: a protected predecessor is decided by Read. Without a
        // row-policy context, or with a grant that does not name the policy,
        // nothing shows it, so it is hidden; that decision cannot change, so
        // it is retained for the recheck only under a context.
        // Amendment 4: a hidden predecessor's Delete is decided with its
        // Read, and one the principal may not delete cuts off its binding.
        let entity = record.target().entity_type_id();
        let (hidden, deletable) = if entity_is_policy_protected(self.resolved, entity) {
            match self.context {
                None => (true, false),
                Some(_) => {
                    let observation = self
                        .resolved
                        .command_policy_cascade_observation(index, record)
                        .map_err(|_| invariant())?;
                    let fields = policy_fields(self.resolved, entity, observation.fields())
                        .map_err(|()| invariant())?;
                    let mut read = ObservationEntry {
                        entity,
                        operation: RowPolicyOperationV1::Read,
                        answer: DenialAnswer::Absent,
                        fields,
                        outcome: ObservationOutcome::Visible,
                    };
                    read.outcome = self.outcome(&read, evidence)?;
                    let hidden = read.outcome != ObservationOutcome::Visible;
                    let delete = if hidden {
                        let mut delete = ObservationEntry {
                            entity,
                            operation: RowPolicyOperationV1::Delete,
                            answer: DenialAnswer::Absent,
                            fields: read.fields.clone(),
                            outcome: ObservationOutcome::Visible,
                        };
                        delete.outcome = self.outcome(&delete, evidence)?;
                        Some(delete)
                    } else {
                        None
                    };
                    self.entries.push(read);
                    let deletable = match delete {
                        Some(delete) => {
                            let deletable = delete.outcome == ObservationOutcome::Visible;
                            self.entries.push(delete);
                            deletable
                        }
                        None => true,
                    };
                    (hidden, deletable)
                }
            }
        } else {
            (false, true)
        };
        // Item 4: every predecessor stages a real delete record. When the
        // records staged so far pass the staged write bound, the most recent
        // binding that holds a hidden predecessor is cut off and answers its
        // cascade refusal, releasing its held prior images; later bindings
        // continue under the same bound. Visible-only cascades stay with the
        // read-state and staging bounds.
        let state = self.cascade.get_mut(group).ok_or_else(invariant)?;
        state.bytes = state
            .bytes
            .checked_add(semantic_bytes)
            .ok_or_else(invariant)?;
        if hidden {
            state.hidden_bytes = state
                .hidden_bytes
                .checked_add(semantic_bytes)
                .ok_or_else(invariant)?;
            self.held_hidden_bytes = self
                .held_hidden_bytes
                .checked_add(semantic_bytes)
                .ok_or_else(invariant)?;
        }
        self.cascade_bytes = self
            .cascade_bytes
            .checked_add(semantic_bytes)
            .ok_or_else(invariant)?;
        let mut cut_offs = Vec::new();
        if !deletable && !self.cascade[group].cut {
            let state = &mut self.cascade[group];
            state.cut = true;
            self.cascade_bytes -= state.bytes;
            self.held_hidden_bytes -= state.hidden_bytes;
            let group = &self.cascade_groups[group];
            cut_offs.push(SnapshotCascadeCutOff {
                binding: group.slot,
                positions: group.positions.clone(),
            });
        }
        while self.cascade_bytes > MAX_STAGED_WRITE_BYTES {
            let Some(cut) = (0..=group).rev().find(|candidate| {
                let state = &self.cascade[*candidate];
                state.hidden_bytes > 0 && !state.cut
            }) else {
                break;
            };
            let state = &mut self.cascade[cut];
            state.cut = true;
            self.cascade_bytes -= state.bytes;
            self.held_hidden_bytes -= state.hidden_bytes;
            let group = &self.cascade_groups[cut];
            cut_offs.push(SnapshotCascadeCutOff {
                binding: group.slot,
                positions: group.positions.clone(),
            });
        }
        #[cfg(feature = "test-fixtures")]
        if let Some(context) = self.context {
            record_hidden_cascade_high_water(
                context
                    .internal_authority()
                    .internal_principal()
                    .capability_id(),
                self.held_hidden_bytes,
            );
        }
        Ok(SnapshotCascadeDecision {
            visibility: if hidden {
                SnapshotRowVisibility::Hidden
            } else {
                SnapshotRowVisibility::Visible
            },
            cut_offs,
        })
    }

    fn reads_range_entries(&self, target: &IndexRangeTarget) -> bool {
        !self.unread_ranges.contains(target)
    }

    fn finish(&mut self, _evidence: &mut dyn SnapshotPolicyEvidence) -> Result<(), StorageError> {
        Ok(())
    }
}

/// Reads one entry's relationship evidence; `None` when a probe matches more
/// entries than the evidence bound, which proves nothing.
fn read_entry_evidence(
    evidence: &mut dyn SnapshotPolicyEvidence,
    request: &TransactionCurrentPolicyRequestV1,
) -> Result<Option<TransactionCurrentPolicyStateV1>, StorageError> {
    match evidence.read_policy_evidence(request) {
        Ok(state) => Ok(Some(state)),
        Err(error) if error.kind() == StorageErrorKind::LimitExceeded => Ok(None),
        Err(error) => Err(error),
    }
}

/// The answer for an entry whose authority cannot be proven: its operation
/// denies and the principal is not shown to read it.
const fn denied_outcome(entry: &ObservationEntry) -> ObservationOutcome {
    match entry.answer {
        DenialAnswer::Absent | DenialAnswer::AbsentUnlessReadable => ObservationOutcome::Hidden,
        DenialAnswer::Refuse => ObservationOutcome::Refused,
    }
}

fn invariant() -> StorageError {
    StorageError::new(StorageErrorKind::InvariantViolation, None)
}

/// Decision 4: re-proves every retained decision over transaction-current
/// relationship evidence and the current capability record. The rows are the
/// retained snapshot rows: unchanged read dependencies, proven by the caller
/// first, make them the transaction-current rows.
pub(crate) fn recheck_observations(
    context: Option<&AuthorizedCommandRowPolicyContextV1>,
    decisions: &ObservationDecisions,
    mut read: impl FnMut(
        &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError>,
) -> Result<ObservationRecheck, StorageError> {
    if !decisions.binds_protected {
        return Ok(ObservationRecheck::Unchanged);
    }
    let Some(context) = context else {
        return Ok(ObservationRecheck::Denied);
    };
    let request = policy_request(context, &decisions.entries).map_err(|()| invariant())?;
    let (state, whole) = match read(&request) {
        Ok(state) => (state, true),
        // One probe matches more entries than the evidence bound. Read the
        // capability alone and each entry's evidence alone, deciding the
        // over-wide entry exactly as the read view did.
        Err(error) if error.kind() == StorageErrorKind::LimitExceeded => (
            read(&policy_request(context, &[]).map_err(|()| invariant())?)?,
            false,
        ),
        Err(error) => return Err(error),
    };
    if !state
        .capability()
        .is_some_and(|capability| capability_matches_policy_context(context, capability))
    {
        return Ok(ObservationRecheck::Denied);
    }
    let outcomes = if whole {
        decide(context, &decisions.entries, state.relationship_exists())
            .map_err(|()| invariant())?
    } else {
        let mut outcomes = Vec::with_capacity(decisions.entries.len());
        for entry in &decisions.entries {
            let entries = std::slice::from_ref(entry);
            let request = policy_request(context, entries).map_err(|()| invariant())?;
            let relationships = if request.lookups().is_empty() {
                Some(Vec::new())
            } else {
                let mut reader = RecheckEvidence(&mut read);
                read_entry_evidence(&mut reader, &request)?
                    .map(|state| state.relationship_exists().to_vec())
            };
            outcomes.push(match relationships {
                Some(relationships) => decide(context, entries, &relationships)
                    .map_err(|()| invariant())?
                    .pop()
                    .ok_or_else(invariant)?,
                None => denied_outcome(entry),
            });
        }
        outcomes
    };
    if decisions
        .entries
        .iter()
        .zip(outcomes)
        .any(|(entry, outcome)| entry.outcome != outcome)
    {
        #[cfg(feature = "test-fixtures")]
        count_changed_recheck(
            context
                .internal_authority()
                .internal_principal()
                .capability_id(),
        );
        return Ok(ObservationRecheck::Changed);
    }
    Ok(ObservationRecheck::Unchanged)
}

/// The verifier's evidence reader as the read view's closed evidence trait.
struct RecheckEvidence<'a, F>(&'a mut F);

impl<F> SnapshotPolicyEvidence for RecheckEvidence<'_, F>
where
    F: FnMut(
        &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError>,
{
    fn read_policy_evidence(
        &mut self,
        request: &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
        (self.0)(request)
    }
}

#[cfg(feature = "test-fixtures")]
static CHANGED_RECHECKS: std::sync::Mutex<Vec<(riffdb_types::CapabilityId, u64)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(feature = "test-fixtures")]
fn count_changed_recheck(capability: riffdb_types::CapabilityId) {
    let mut counts = CHANGED_RECHECKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match counts
        .iter_mut()
        .find(|(candidate, _)| *candidate == capability)
    {
        Some((_, count)) => *count += 1,
        None => counts.push((capability, 1)),
    }
}

/// Count of observation rechecks under `capability` that found a changed
/// decision and sent the command back to reevaluate. Fixture-only evidence
/// that the verifier, not a later evaluation, produced an answer; keyed by
/// capability so tests running on other threads never share a count.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn changed_observation_rechecks_for_test(capability: riffdb_types::CapabilityId) -> u64 {
    CHANGED_RECHECKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|(candidate, _)| *candidate == capability)
        .map_or(0, |(_, count)| *count)
}

#[cfg(feature = "test-fixtures")]
static CASCADE_READS: std::sync::Mutex<Vec<(riffdb_types::CapabilityId, u64)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(feature = "test-fixtures")]
fn count_cascade_read(capability: riffdb_types::CapabilityId) {
    let mut counts = CASCADE_READS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match counts
        .iter_mut()
        .find(|(candidate, _)| *candidate == capability)
    {
        Some((_, count)) => *count += 1,
        None => counts.push((capability, 1)),
    }
}

/// Count of decided cascade predecessor reads under `capability`. Each
/// attempt of a delete reads its cascade once, so this is fixture-only
/// evidence of how many read sets a command's answer was decided across;
/// keyed by capability so tests running on other threads never share a
/// count.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn cascade_reads_for_test(capability: riffdb_types::CapabilityId) -> u64 {
    CASCADE_READS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|(candidate, _)| *candidate == capability)
        .map_or(0, |(_, count)| *count)
}

#[cfg(feature = "test-fixtures")]
static HIDDEN_CASCADE_HIGH_WATER: std::sync::Mutex<Vec<(riffdb_types::CapabilityId, usize)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(feature = "test-fixtures")]
fn record_hidden_cascade_high_water(capability: riffdb_types::CapabilityId, bytes: usize) {
    let mut marks = HIDDEN_CASCADE_HIGH_WATER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match marks
        .iter_mut()
        .find(|(candidate, _)| *candidate == capability)
    {
        Some((_, mark)) => *mark = (*mark).max(bytes),
        None => marks.push((capability, bytes)),
    }
}

/// The most bytes of hidden cascade predecessors any read under
/// `capability` held for their delete records at once (ADR-0424
/// Amendment 2). Fixture-only evidence of the cut-off, keyed by capability
/// so tests running on other threads never share a value.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn hidden_cascade_high_water_for_test(capability: riffdb_types::CapabilityId) -> usize {
    HIDDEN_CASCADE_HIGH_WATER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .find(|(candidate, _)| *candidate == capability)
        .map_or(0, |(_, bytes)| *bytes)
}

/// Decides a scripted test snapshot's present rows as a storage read view
/// would, refusing evidence reads; a scripted snapshot hides no row.
#[cfg(test)]
pub(crate) fn decide_scripted_snapshot(
    request: &SnapshotRequest,
    snapshot: &riffdb_storage_api::ReadSnapshot,
    decider: &mut dyn SnapshotObservationDecider,
) -> Result<(), StorageError> {
    struct NoEvidence;
    impl SnapshotPolicyEvidence for NoEvidence {
        fn read_policy_evidence(
            &mut self,
            _: &TransactionCurrentPolicyRequestV1,
        ) -> Result<TransactionCurrentPolicyStateV1, StorageError> {
            Err(invariant())
        }
    }
    let concrete = if request.indexed_selection().is_some() {
        request
            .resolve_indexed_selection(
                snapshot
                    .ranges()
                    .first()
                    .and_then(|range| range.entries().first()),
            )
            .map_err(|_| invariant())?
    } else {
        request.clone()
    };
    decider.begin(&concrete, &mut NoEvidence)?;
    let bindings = snapshot
        .bindings()
        .iter()
        .enumerate()
        .map(|(index, row)| (EntityObservationPosition::Binding(index), row));
    let roots = snapshot
        .root_validations()
        .iter()
        .enumerate()
        .map(|(index, row)| (EntityObservationPosition::RootValidation(index), row));
    for (position, observation) in bindings.chain(roots) {
        if let riffdb_storage_api::EntityObservation::Present(record) = observation
            && decider.decide(position, record, &mut NoEvidence)? == SnapshotRowVisibility::Hidden
        {
            return Err(invariant());
        }
    }
    decider.finish(&mut NoEvidence)
}
