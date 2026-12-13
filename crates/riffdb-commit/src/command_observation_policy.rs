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
    BindingMode, DeleteCheckModeV1, RowPolicyExpressionNodeV1, RowPolicyOperationV1,
};
use riffdb_policy::{
    AuthorizedCommandRowPolicyContextV1, CommandPolicyView, CommandRowPolicyContextErrorV1,
    RowPolicyVerdictV1,
};
use riffdb_storage_api::{
    EntityObservationPosition, EntityTarget, ExpectedEntityState, IndexEpochPosition,
    IndexRangeTarget, MAX_SELECTION_POLICY_INSPECTIONS_V1, ReadSnapshot, SnapshotCascadeCutOff,
    SnapshotCascadeDecision, SnapshotObservationDecider, SnapshotPolicyEvidence, SnapshotRequest,
    SnapshotRowVisibility, StorageError, StorageErrorKind, StoredEntityRecordV1,
    TransactionCurrentPolicyLookupV1, TransactionCurrentPolicyRequestV1,
    TransactionCurrentPolicyStateV1,
};
use riffdb_types::{
    CanonicalRecord, CapabilityRowPolicyOperationV1, CommitSequence, EntityTypeId, EntityVersion,
    PartitionKey,
};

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
#[derive(Clone)]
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
    /// A policy `Integrity` verdict or relationship-plan defect occurred for
    /// this request (`ADR-0428` decision 5): fail only this request without
    /// stopping the commit coordinator.
    PolicyDefect,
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

/// Whether any row policy over an entity the plan binds, validates, or
/// cascades to reads relationship rows (an indexed `exists`). Those rows are
/// policy evidence, outside the read set, so binding keys cannot prove such a
/// command independent of the commands staged before it in one writer group.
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
        || plan.delete_checks().iter().any(|check| match check.mode() {
            DeleteCheckModeV1::Cascade { relationships } => relationships
                .into_iter()
                .any(|relationship| reads_relationship(relationship.source_entity())),
            _ => false,
        })
}

/// Decision 3: the capability's row-policy grant must name every protected
/// bound entity's policy with every operation decision 1 needs. Checked from
/// the plan alone, before any snapshot read.
pub(crate) fn grant_covers_plan(
    resolved: &ResolvedExecutablePlan,
    view: &CommandPolicyView,
) -> bool {
    let context = view.protected_context();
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
                .is_some_and(|(selection, _)| selection.id() == binding.id())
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
        fields: observation.into_fields(),
        outcome: ObservationOutcome::Visible,
    }))
}

/// Sorted union of the selected policy's row operands.
fn policy_fields(
    context: Option<&AuthorizedCommandRowPolicyContextV1>,
    entity: EntityTypeId,
) -> Vec<riffdb_types::FieldId> {
    context.map_or_else(Vec::new, |context| context.row_field_ids(entity))
}

type EntryLookupPair = (
    Option<Vec<TransactionCurrentPolicyLookupV1>>,
    Option<Vec<TransactionCurrentPolicyLookupV1>>,
);

/// Lookups of one entry: its operation's, then Read's when a denial of a
/// mutate or delete row depends on whether the principal may read it.
fn entry_lookups(
    context: &AuthorizedCommandRowPolicyContextV1,
    entry: &ObservationEntry,
) -> Result<EntryLookupPair, ()> {
    let lookups = |operation| -> Result<Option<Vec<TransactionCurrentPolicyLookupV1>>, ()> {
        let lookups = match context.relationship_lookups(
            entry.entity,
            operation,
            Some(&entry.fields),
            Some(&entry.fields),
        ) {
            Ok(lookups) => lookups,
            // A plan that cannot derive its own relationship lookups is an
            // integrity defect, never a policy denial.
            Err(CommandRowPolicyContextErrorV1::InvalidRelationshipPlan) => return Err(()),
            Err(
                CommandRowPolicyContextErrorV1::MissingOperationBinding
                | CommandRowPolicyContextErrorV1::StaleOrInconsistentAuthority,
            ) => return Ok(None),
        };
        let mut converted = Vec::with_capacity(lookups.len());
        for lookup in lookups {
            converted.push(
                TransactionCurrentPolicyLookupV1::new(
                    lookup.target_entity(),
                    lookup.index_id(),
                    lookup.partition().clone(),
                    lookup.index_prefix().to_vec(),
                )
                .map_err(|_| ())?,
            );
        }
        Ok(Some(converted))
    };
    let primary = lookups(entry.operation)?;
    let read = if entry.answer == DenialAnswer::AbsentUnlessReadable {
        lookups(RowPolicyOperationV1::Read)?
    } else {
        None
    };
    Ok((primary, read))
}

/// The deduplicated policy lookups for every entry, plus the positional
/// map back to each entry's lookups.
fn deduplicated_policy_lookups(
    context: &AuthorizedCommandRowPolicyContextV1,
    entries: &[ObservationEntry],
) -> Result<(Vec<TransactionCurrentPolicyLookupV1>, Vec<usize>), ()> {
    let mut unique = Vec::new();
    let mut positions = Vec::new();
    for entry in entries {
        let (primary, read) = entry_lookups(context, entry)?;
        for lookup in primary
            .into_iter()
            .flatten()
            .chain(read.into_iter().flatten())
        {
            let index = match unique.iter().position(|known| known == &lookup) {
                Some(index) => index,
                None => {
                    let index = unique.len();
                    unique.push(lookup);
                    index
                }
            };
            positions.push(index);
        }
    }
    Ok((unique, positions))
}

/// The closed policy request for every entry, in entry order.
fn policy_request(
    context: &AuthorizedCommandRowPolicyContextV1,
    entries: &[ObservationEntry],
) -> Result<TransactionCurrentPolicyRequestV1, ()> {
    let mut all = Vec::new();
    for entry in entries {
        let (primary, read) = entry_lookups(context, entry)?;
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
        let (primary, read) = entry_lookups(context, entry)?;
        let mut allows = |operation, lookups: Option<Vec<TransactionCurrentPolicyLookupV1>>| {
            let Some(lookups) = lookups else {
                // The grant lacks this operation, or the policy cannot derive
                // its lookups: the operation does not authorize the row.
                return Ok(false);
            };
            let (selected, remaining) = evidence.split_at_checked(lookups.len()).ok_or(())?;
            evidence = remaining;
            match context.allows_transition(
                entry.entity,
                operation,
                Some(&entry.fields),
                Some(&entry.fields),
                selected,
            ) {
                RowPolicyVerdictV1::Allow => Ok(true),
                RowPolicyVerdictV1::Deny => Ok(false),
                RowPolicyVerdictV1::Integrity => Err(()),
            }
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
    positions: Option<CommandPolicyPositions>,
    selection_entries: Vec<ObservationEntry>,
    selection_hidden_work: usize,
    empty_selection: Option<&'a EmptySelectionWitness>,
    selection_view_changed: bool,
    probe_memo: Vec<(TransactionCurrentPolicyLookupV1, Option<bool>)>,
    entries: Vec<ObservationEntry>,
    unread_ranges: Vec<IndexRangeTarget>,
    shown_now: Vec<usize>,
    refused: bool,
    policy_defect: bool,
    discovery_changed: bool,
}

/// Whether an undeletable hidden child cut off one cascade binding
/// (ADR-0424 Amendment 4). Held prior images are bounded by the declared
/// maxima, never by a byte cut-off (ADR-0424 Amendment 7).
#[derive(Clone, Copy, Default)]
struct CascadeGroupState {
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
    /// Hidden candidates examined over all selection scans of this request.
    pub(crate) selection_hidden_work: usize,
    /// An exhausted empty window no longer describes the verification view.
    pub(crate) selection_view_changed: bool,
}

impl ObservationRead {
    pub(crate) fn selection_ceiling_reached(&self) -> bool {
        self.selection_hidden_work == MAX_SELECTION_POLICY_INSPECTIONS_V1
    }

    pub(crate) const fn is_policy_defect(&self) -> bool {
        matches!(self.verdict, ObservationVerdict::PolicyDefect)
    }
}

/// A completed empty candidate window, sealed to the exact application read view.
pub(crate) struct EmptySelectionWitness {
    target: IndexRangeTarget,
    epoch: IndexEpochPosition,
    observed_through: Option<CommitSequence>,
    hidden: Vec<(EntityTarget, EntityVersion)>,
    decisions: Vec<ObservationEntry>,
}

impl EmptySelectionWitness {
    pub(crate) fn new(snapshot: &ReadSnapshot, read: ObservationRead) -> Option<Self> {
        let [range] = snapshot.ranges() else {
            return None;
        };
        let ObservationVerdict::Proceed(decisions) = read.verdict else {
            return None;
        };
        if !range.entries().is_empty() || !decisions.binds_protected {
            return None;
        }
        let hidden = snapshot
            .passed_over_selection_targets()
            .iter()
            .map(
                |target| match snapshot.read_dependencies().entity_expectation(target) {
                    Some(ExpectedEntityState::Present(version)) => Some((target.clone(), version)),
                    _ => None,
                },
            )
            .collect::<Option<Vec<_>>>()?;
        let decisions = decisions
            .entries
            .into_iter()
            .filter(|entry| entry.outcome == ObservationOutcome::Hidden)
            .collect::<Vec<_>>();
        if decisions.len() != hidden.len() {
            return None;
        }
        Some(Self {
            target: range.target().clone(),
            epoch: range.epoch(),
            observed_through: snapshot.observed_through(),
            hidden,
            decisions,
        })
    }
}

impl<'a> ObservationDecider<'a> {
    /// A mutation's decider. `shown_deletes` is `Some` when this read
    /// continues a cascade discovery of the same attempt, with the delete
    /// bindings that discovery showed.
    pub(crate) fn for_mutation(
        resolved: &'a ResolvedExecutablePlan,
        view: &'a CommandPolicyView,
        input: &'a CanonicalRecord,
        partition: &'a PartitionKey,
        shown_deletes: Option<&'a [usize]>,
        cascade_groups: &'a [CascadeGroup],
        input_binding_plan_indices: &'a [u32],
    ) -> Self {
        let mut decider = Self::new(
            resolved,
            view.protected_context(),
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
        view: &'a CommandPolicyView,
    ) -> Self {
        Self::new(resolved, view.protected_context(), None, None, true, None)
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
            positions: None,
            selection_entries: Vec::new(),
            selection_hidden_work: 0,
            empty_selection: None,
            selection_view_changed: false,
            probe_memo: Vec::new(),
            entries: Vec::new(),
            unread_ranges: Vec::new(),
            shown_now: Vec::new(),
            refused: false,
            policy_defect: false,
            discovery_changed: false,
        }
    }

    pub(crate) fn with_selection_state(
        mut self,
        hidden_work: usize,
        empty_selection: Option<&'a EmptySelectionWitness>,
    ) -> Self {
        self.selection_hidden_work = hidden_work;
        self.empty_selection = empty_selection;
        self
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

    /// The decisions of the finished read. Decided cascade predecessors and
    /// inspected selection candidates are rechecked like any protected observation.
    pub(crate) fn into_read(mut self) -> ObservationRead {
        self.selection_entries.extend(self.entries);
        let entries = self.selection_entries;
        let verdict = if self.policy_defect {
            ObservationVerdict::PolicyDefect
        } else if !self.binds_protected && entries.is_empty() {
            ObservationVerdict::Proceed(ObservationDecisions::default())
        } else if self.refused {
            ObservationVerdict::Refused
        } else {
            ObservationVerdict::Proceed(ObservationDecisions {
                entries,
                binds_protected: true,
            })
        };
        ObservationRead {
            verdict,
            shown_deletes: self.shown_now,
            discovery_changed: self.discovery_changed,
            selection_hidden_work: self.selection_hidden_work,
            selection_view_changed: self.selection_view_changed,
        }
    }

    fn record_policy_defect(&mut self) -> StorageError {
        self.policy_defect = true;
        invariant()
    }

    /// A read that continues a discovery and decides a delete binding
    /// differently from it stops before any dependent read.
    fn changed_discovery(&mut self) -> Result<SnapshotRowVisibility, StorageError> {
        self.discovery_changed = true;
        Err(StorageError::new(StorageErrorKind::Unavailable, None))
    }

    fn outcome(
        &mut self,
        entry: &ObservationEntry,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<ObservationOutcome, StorageError> {
        let Some(context) = self.context else {
            // Coverage is decision 3's refusal at admission; a present
            // protected row without a row-policy context is refused.
            return Ok(ObservationOutcome::Refused);
        };
        let entries = std::slice::from_ref(entry);
        let request = match policy_request(context, entries) {
            Ok(request) => request,
            Err(()) => return Err(self.record_policy_defect()),
        };
        let relationships = if request.lookups().is_empty() {
            Vec::new()
        } else {
            let mut uncached = Vec::new();
            for lookup in request.lookups() {
                if !self.probe_memo.iter().any(|(known, _)| known == lookup)
                    && !uncached.contains(lookup)
                {
                    uncached.push(lookup.clone());
                }
            }
            if !uncached.is_empty() {
                let capability_id = context
                    .internal_authority()
                    .internal_principal()
                    .capability_id();
                let batch_req =
                    match TransactionCurrentPolicyRequestV1::new(capability_id, uncached.clone()) {
                        Ok(req) => req,
                        Err(_) => return Err(self.record_policy_defect()),
                    };
                match read_entry_evidence(evidence, &batch_req)? {
                    Some(state) => {
                        for (lookup, exists) in uncached
                            .into_iter()
                            .zip(state.relationship_exists().iter().copied())
                        {
                            self.probe_memo.push((lookup, Some(exists)));
                        }
                    }
                    None => {
                        for lookup in uncached {
                            let single_req = match TransactionCurrentPolicyRequestV1::new(
                                capability_id,
                                vec![lookup.clone()],
                            ) {
                                Ok(req) => req,
                                Err(_) => return Err(self.record_policy_defect()),
                            };
                            let value = read_entry_evidence(evidence, &single_req)?
                                .and_then(|state| state.relationship_exists().first().copied());
                            self.probe_memo.push((lookup, value));
                        }
                    }
                }
            }
            let mut resolved = Vec::with_capacity(request.lookups().len());
            for lookup in request.lookups() {
                match self
                    .probe_memo
                    .iter()
                    .find(|(known, _)| known == lookup)
                    .and_then(|(_, exists)| *exists)
                {
                    Some(exists) => resolved.push(exists),
                    // An over-wide relationship probe proves nothing, exactly as
                    // it proves nothing for a missing key: the row is denied.
                    None => return Ok(denied_outcome(entry)),
                }
            }
            resolved
        };
        match decide(context, entries, &relationships) {
            Ok(mut outcomes) => match outcomes.pop() {
                Some(outcome) => Ok(outcome),
                None => Err(self.record_policy_defect()),
            },
            Err(()) => Err(self.record_policy_defect()),
        }
    }
}

impl SnapshotObservationDecider for ObservationDecider<'_> {
    fn enforces_row_policy(&self) -> bool {
        self.decides()
    }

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
                    .map_err(|_| self.record_policy_defect())?,
            )
        } else {
            None
        };
        self.entries.clear();
        self.unread_ranges.clear();
        self.shown_now.clear();
        self.discovery_changed = false;
        self.cascade = vec![CascadeGroupState::default(); self.cascade_groups.len()];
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
        let request = policy_request(context, &[]).map_err(|()| self.record_policy_defect())?;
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
        if !self.decides() {
            return Ok(SnapshotRowVisibility::Visible);
        }
        // A create binding's present row enters as occupancy only, its
        // version retained and its fields unread, so it answers the
        // duplicate outcome whatever its size or visibility (Amendment 2
        // item 2).
        if let EntityObservationPosition::Binding(index) = position {
            let plan_index = match (&self.positions, self.input_binding_plan_indices) {
                (Some(positions), _) => {
                    match self.resolved.command_policy_plan_index(positions, position) {
                        Some(index) => index,
                        None => return Err(self.record_policy_defect()),
                    }
                }
                (None, Some(indices)) => match indices.get(index) {
                    Some(index) => *index as usize,
                    None => return Err(self.record_policy_defect()),
                },
                (None, None) => return Err(self.record_policy_defect()),
            };
            let Some(binding) = self.resolved.plan().bindings().get(plan_index) else {
                return Err(self.record_policy_defect());
            };
            if binding.mode() == BindingMode::Create {
                return Ok(SnapshotRowVisibility::Hidden);
            }
        }
        if !self.binds_protected {
            return Ok(SnapshotRowVisibility::Visible);
        }
        let Some(positions) = self.positions.as_ref() else {
            return Err(self.record_policy_defect());
        };
        let observation = self
            .resolved
            .command_policy_observation(
                positions,
                position,
                record,
                &policy_fields(self.context, record.target().entity_type_id()),
            )
            .map_err(|_| self.record_policy_defect())?;
        let plan_index = observation.plan_index();
        let Some(mut entry) =
            select_entry(self.resolved, observation).map_err(|()| self.record_policy_defect())?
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
                let Some(partition) = self.partition else {
                    return Err(self.record_policy_defect());
                };
                let ranges = crate::command_index::delete_binding_ranges(
                    self.resolved,
                    partition,
                    plan_index,
                    record.target().key(),
                )
                .map_err(|_| self.record_policy_defect())?;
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
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotCascadeDecision, StorageError> {
        let Some(group) = self
            .cascade_groups
            .iter()
            .position(|group| group.positions.contains(&index))
        else {
            return Err(self.record_policy_defect());
        };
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
                        .command_policy_cascade_observation(
                            index,
                            record,
                            &policy_fields(self.context, entity),
                        )
                        .map_err(|_| self.record_policy_defect())?;
                    let fields = observation.into_fields();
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
        // Amendment 7: a held hidden prior image is charged in no write bound
        // and cuts off nothing; it is bounded by the cascade's declared
        // maximum. Only an undeletable hidden child cuts off its binding
        // (Amendment 4).
        let Some(state) = self.cascade.get_mut(group) else {
            return Err(self.record_policy_defect());
        };
        let mut cut_offs = Vec::new();
        if !deletable && !state.cut {
            state.cut = true;
            let group = &self.cascade_groups[group];
            cut_offs.push(SnapshotCascadeCutOff {
                binding: group.slot,
                positions: group.positions.clone(),
            });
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

    fn filters_indexed_selection(&self) -> bool {
        self.resolved
            .plan()
            .indexed_selection()
            .is_some_and(|(binding, _)| {
                entity_is_policy_protected(self.resolved, binding.entity_type())
            })
    }

    fn decide_selection_candidate(
        &mut self,
        record: &StoredEntityRecordV1,
        retain_passed_over: bool,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotRowVisibility, StorageError> {
        if !self.filters_indexed_selection() {
            return Ok(SnapshotRowVisibility::Visible);
        }
        if self.context.is_none() {
            self.refused = true;
            return Ok(SnapshotRowVisibility::Hidden);
        }
        let observation = self
            .resolved
            .command_policy_cascade_observation(
                0,
                record,
                &policy_fields(self.context, record.target().entity_type_id()),
            )
            .map_err(|_| self.record_policy_defect())?;
        let entity = observation.entity_type();
        let fields = observation.into_fields();
        let mut entry = ObservationEntry {
            entity,
            operation: RowPolicyOperationV1::Update,
            // ADR-0425 decision 1: eligibility is Update alone; a readable
            // candidate the principal may not update is passed over, never refused.
            answer: DenialAnswer::Absent,
            fields,
            outcome: ObservationOutcome::Visible,
        };
        let outcome = self.outcome(&entry, evidence)?;
        entry.outcome = outcome;
        if !self.require_capability
            && (outcome == ObservationOutcome::Visible || retain_passed_over)
        {
            self.selection_entries.push(entry);
        }
        Ok(match outcome {
            ObservationOutcome::Visible => SnapshotRowVisibility::Visible,
            ObservationOutcome::Hidden | ObservationOutcome::Refused => {
                SnapshotRowVisibility::Hidden
            }
        })
    }

    fn discard_passed_over_selection_candidates(&mut self) {
        self.selection_entries
            .retain(|entry| entry.outcome == ObservationOutcome::Visible);
    }

    fn remaining_selection_hidden_work(&self) -> usize {
        MAX_SELECTION_POLICY_INSPECTIONS_V1 - self.selection_hidden_work
    }

    fn charge_selection_hidden_work(&mut self, count: usize) {
        self.selection_hidden_work = self
            .selection_hidden_work
            .saturating_add(count)
            .min(MAX_SELECTION_POLICY_INSPECTIONS_V1);
    }

    fn reuse_empty_selection(
        &mut self,
        target: &IndexRangeTarget,
        epoch: IndexEpochPosition,
        observed_through: Option<CommitSequence>,
    ) -> Option<Vec<(EntityTarget, EntityVersion)>> {
        let witness = self.empty_selection?;
        if &witness.target != target
            || witness.epoch != epoch
            || witness.observed_through != observed_through
        {
            self.selection_view_changed = self.remaining_selection_hidden_work() == 0;
            return None;
        }
        self.selection_entries.clone_from(&witness.decisions);
        Some(witness.hidden.clone())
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

pub(crate) enum ObservationRecheckError {
    Integrity,
    Storage(StorageError),
}

impl ObservationRecheckError {
    pub(crate) fn into_storage_error(self) -> StorageError {
        match self {
            Self::Integrity => invariant(),
            Self::Storage(error) => error,
        }
    }
}

/// Decision 4: re-proves every retained decision over transaction-current
/// relationship evidence and the current capability record. The rows are the
/// retained snapshot rows: unchanged read dependencies, proven by the caller
/// first, make them the transaction-current rows.
pub(crate) fn recheck_observations(
    view: &CommandPolicyView,
    decisions: &ObservationDecisions,
    mut read: impl FnMut(
        &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError>,
) -> Result<ObservationRecheck, ObservationRecheckError> {
    if !decisions.binds_protected {
        return Ok(ObservationRecheck::Unchanged);
    }
    let Some(context) = view.protected_context() else {
        return Ok(ObservationRecheck::Denied);
    };
    let capability_id = context
        .internal_authority()
        .internal_principal()
        .capability_id();
    let (lookups, positions) = deduplicated_policy_lookups(context, &decisions.entries)
        .map_err(|()| ObservationRecheckError::Integrity)?;
    let has_current_authority = |state: &TransactionCurrentPolicyStateV1| {
        state
            .capability()
            .is_some_and(|capability| capability_matches_policy_context(context, capability))
    };
    let mut relationships = Vec::with_capacity(lookups.len());
    let mut whole = true;
    // Hidden selection witnesses have their own ceiling. Keep each storage
    // request within its existing bound and recheck all batches in this same
    // transaction. Even a policy with no probes rechecks the capability.
    let batches = lookups
        .chunks(riffdb_storage_api::MAX_VALIDATION_TARGETS)
        .chain(lookups.is_empty().then_some(&[][..]));
    for batch in batches {
        let request = TransactionCurrentPolicyRequestV1::new(capability_id, batch.to_vec())
            .map_err(|_| ObservationRecheckError::Integrity)?;
        match read(&request) {
            Ok(state) => {
                if !has_current_authority(&state) {
                    return Ok(ObservationRecheck::Denied);
                }
                if state.relationship_exists().len() != batch.len() {
                    return Err(ObservationRecheckError::Integrity);
                }
                relationships.extend_from_slice(state.relationship_exists());
            }
            Err(error) if error.kind() == StorageErrorKind::LimitExceeded => {
                whole = false;
                break;
            }
            Err(error) => return Err(ObservationRecheckError::Storage(error)),
        }
    }
    let outcomes = if whole {
        let mut expanded = Vec::with_capacity(positions.len());
        for index in positions {
            expanded.push(
                *relationships
                    .get(index)
                    .ok_or(ObservationRecheckError::Integrity)?,
            );
        }
        decide(context, &decisions.entries, &expanded)
            .map_err(|()| ObservationRecheckError::Integrity)?
    } else {
        // An over-wide relationship probe is decided like it was in the
        // read view. Reload the capability and evaluate each entry separately.
        let request =
            policy_request(context, &[]).map_err(|()| ObservationRecheckError::Integrity)?;
        let state = read(&request).map_err(ObservationRecheckError::Storage)?;
        if !has_current_authority(&state) {
            return Ok(ObservationRecheck::Denied);
        }
        let mut outcomes = Vec::with_capacity(decisions.entries.len());
        for entry in &decisions.entries {
            let entries = std::slice::from_ref(entry);
            let request = policy_request(context, entries)
                .map_err(|()| ObservationRecheckError::Integrity)?;
            let relationships = if request.lookups().is_empty() {
                Some(Vec::new())
            } else {
                let mut reader = RecheckEvidence(&mut read);
                read_entry_evidence(&mut reader, &request)
                    .map_err(ObservationRecheckError::Storage)?
                    .map(|state| state.relationship_exists().to_vec())
            };
            outcomes.push(match relationships {
                Some(relationships) => decide(context, entries, &relationships)
                    .map_err(|()| ObservationRecheckError::Integrity)?
                    .pop()
                    .ok_or(ObservationRecheckError::Integrity)?,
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
    let concrete = if let Some(selection) = request.indexed_selection() {
        if selection.is_candidate_window() {
            request
                .resolve_candidate_window()
                .map_err(|_| invariant())?
        } else {
            request
                .resolve_indexed_selection(
                    snapshot
                        .ranges()
                        .first()
                        .and_then(|range| range.entries().first()),
                )
                .map_err(|_| invariant())?
        }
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
