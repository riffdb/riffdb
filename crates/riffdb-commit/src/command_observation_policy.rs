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
use riffdb_contract_ir::{BindingMode, RowPolicyExpressionNodeV1, RowPolicyOperationV1};
use riffdb_policy::AuthorizedCommandRowPolicyContextV1;
use riffdb_storage_api::{
    EntityObservationPosition, IndexRangeTarget, SnapshotObservationDecider,
    SnapshotPolicyEvidence, SnapshotRequest, SnapshotRowVisibility, StorageError, StorageErrorKind,
    StoredEntityRecordV1, TransactionCurrentPolicyLookupV1, TransactionCurrentPolicyRequestV1,
    TransactionCurrentPolicyStateV1,
};
use riffdb_types::{CanonicalRecord, CapabilityRowPolicyOperationV1, EntityTypeId, PartitionKey};

use crate::command_validation::{capability_matches_policy_context, entity_is_policy_protected};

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
        fields: observation.fields().clone(),
        outcome: ObservationOutcome::Visible,
    }))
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
    shown_deletes: &'a [usize],
    positions: Option<CommandPolicyPositions>,
    entries: Vec<ObservationEntry>,
    unread_ranges: Vec<IndexRangeTarget>,
    shown_now: Vec<usize>,
    refused: bool,
    capability_checked: bool,
    discovery_changed: bool,
}

/// The decisions one decided read took.
pub(crate) struct ObservationRead {
    pub(crate) verdict: ObservationVerdict,
    /// Delete bindings this read showed, so a later read of the same attempt
    /// that hides one fails rather than reading under a stale decision.
    pub(crate) shown_deletes: Vec<usize>,
    /// This read hid a delete binding the attempt's cascade discovery showed:
    /// a visibility change between the two reads, which the attempt answers
    /// as a changed decision (ADR-0424 decision 4) by evaluating again.
    pub(crate) discovery_changed: bool,
}

impl<'a> ObservationDecider<'a> {
    /// A mutation's decider. `shown_deletes` are the delete bindings an
    /// earlier read of the same attempt showed (its cascade discovery).
    pub(crate) fn for_mutation(
        resolved: &'a ResolvedExecutablePlan,
        context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
        input: &'a CanonicalRecord,
        partition: &'a PartitionKey,
        shown_deletes: &'a [usize],
    ) -> Self {
        Self::new(
            resolved,
            context,
            Some(input),
            Some(partition),
            false,
            shown_deletes,
        )
    }

    /// The read-only lane's decider, which also proves the stored capability
    /// in the same read view (decision 5).
    pub(crate) fn for_read_only(
        resolved: &'a ResolvedExecutablePlan,
        context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
    ) -> Self {
        Self::new(resolved, context, None, None, true, &[])
    }

    fn new(
        resolved: &'a ResolvedExecutablePlan,
        context: Option<&'a AuthorizedCommandRowPolicyContextV1>,
        input: Option<&'a CanonicalRecord>,
        partition: Option<&'a PartitionKey>,
        require_capability: bool,
        shown_deletes: &'a [usize],
    ) -> Self {
        Self {
            resolved,
            context,
            input,
            partition,
            require_capability,
            binds_protected: plan_binds_protected(resolved),
            shown_deletes,
            positions: None,
            entries: Vec::new(),
            unread_ranges: Vec::new(),
            shown_now: Vec::new(),
            refused: false,
            capability_checked: false,
            discovery_changed: false,
        }
    }

    /// Whether reads need this decider at all.
    pub(crate) const fn decides(&self) -> bool {
        self.binds_protected
    }

    /// The decisions of the finished read.
    pub(crate) fn into_read(self) -> ObservationRead {
        let verdict = if !self.binds_protected {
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
        let request = policy_request(context, entries).map_err(|()| invariant())?;
        let state = if self.require_capability || !request.lookups().is_empty() {
            Some(evidence.read_policy_evidence(&request)?)
        } else {
            None
        };
        if self.require_capability {
            self.capability_checked = true;
            if !state
                .as_ref()
                .and_then(TransactionCurrentPolicyStateV1::capability)
                .is_some_and(|capability| capability_matches_policy_context(context, capability))
            {
                return Ok(ObservationOutcome::Refused);
            }
        }
        let relationships = state.as_ref().map_or(
            &[][..],
            TransactionCurrentPolicyStateV1::relationship_exists,
        );
        decide(context, entries, relationships)
            .map_err(|()| invariant())?
            .pop()
            .ok_or_else(invariant)
    }
}

impl SnapshotObservationDecider for ObservationDecider<'_> {
    fn begin(&mut self, request: &SnapshotRequest) -> Result<(), StorageError> {
        self.positions = if self.binds_protected {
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
        self.capability_checked = false;
        self.discovery_changed = false;
        Ok(())
    }

    fn decide(
        &mut self,
        position: EntityObservationPosition,
        record: &StoredEntityRecordV1,
        evidence: &mut dyn SnapshotPolicyEvidence,
    ) -> Result<SnapshotRowVisibility, StorageError> {
        if !self.binds_protected {
            return Ok(SnapshotRowVisibility::Visible);
        }
        let positions = self.positions.as_ref().ok_or_else(invariant)?;
        let observation = self
            .resolved
            .command_policy_observation(positions, position, record)
            .map_err(|_| invariant())?;
        let plan_index = observation.plan_index();
        let Some(mut entry) = select_entry(self.resolved, observation).map_err(|()| invariant())?
        else {
            return Ok(SnapshotRowVisibility::Visible);
        };
        let outcome = self.outcome(&entry, evidence)?;
        entry.outcome = outcome;
        self.refused |= outcome == ObservationOutcome::Refused;
        self.entries.push(entry);
        if let EntityObservationPosition::Binding(index) = position
            && self
                .resolved
                .plan()
                .bindings()
                .get(plan_index)
                .is_some_and(|binding| binding.mode() == BindingMode::Delete)
        {
            if outcome == ObservationOutcome::Visible {
                self.shown_now.push(index);
            } else if self.shown_deletes.contains(&index) {
                // The row was shown to this attempt's cascade discovery in an
                // earlier view and is hidden now: its predecessors were read
                // under the earlier decision, so this read stops here and the
                // attempt treats the change as a changed decision.
                self.discovery_changed = true;
                return Err(StorageError::new(StorageErrorKind::Unavailable, None));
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
        Ok(match outcome {
            ObservationOutcome::Visible => SnapshotRowVisibility::Visible,
            ObservationOutcome::Hidden | ObservationOutcome::Refused => {
                SnapshotRowVisibility::Hidden
            }
        })
    }

    fn reads_range_entries(&self, target: &IndexRangeTarget) -> bool {
        !self.unread_ranges.contains(target)
    }

    fn finish(&mut self, evidence: &mut dyn SnapshotPolicyEvidence) -> Result<(), StorageError> {
        if !self.binds_protected || !self.require_capability || self.capability_checked {
            return Ok(());
        }
        // The read-only lane proves the stored capability in this view even
        // when no protected row was present (decision 5).
        let Some(context) = self.context else {
            self.refused = true;
            return Ok(());
        };
        let request = policy_request(context, &[]).map_err(|()| invariant())?;
        let state = evidence.read_policy_evidence(&request)?;
        self.capability_checked = true;
        if !state
            .capability()
            .is_some_and(|capability| capability_matches_policy_context(context, capability))
        {
            self.refused = true;
        }
        Ok(())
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
    read: impl FnOnce(
        &TransactionCurrentPolicyRequestV1,
    ) -> Result<TransactionCurrentPolicyStateV1, StorageError>,
) -> Result<ObservationRecheck, StorageError> {
    if !decisions.binds_protected {
        return Ok(ObservationRecheck::Unchanged);
    }
    let Some(context) = context else {
        return Ok(ObservationRecheck::Denied);
    };
    let Ok(request) = policy_request(context, &decisions.entries) else {
        return Err(StorageError::new(
            riffdb_storage_api::StorageErrorKind::InvariantViolation,
            None,
        ));
    };
    let state = read(&request)?;
    if !state
        .capability()
        .is_some_and(|capability| capability_matches_policy_context(context, capability))
    {
        return Ok(ObservationRecheck::Denied);
    }
    let Ok(outcomes) = decide(context, &decisions.entries, state.relationship_exists()) else {
        return Err(StorageError::new(
            riffdb_storage_api::StorageErrorKind::InvariantViolation,
            None,
        ));
    };
    if decisions
        .entries
        .iter()
        .zip(outcomes)
        .any(|(entry, outcome)| entry.outcome != outcome)
    {
        #[cfg(feature = "test-fixtures")]
        CHANGED_RECHECKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return Ok(ObservationRecheck::Changed);
    }
    Ok(ObservationRecheck::Unchanged)
}

#[cfg(feature = "test-fixtures")]
static CHANGED_RECHECKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Process-wide count of observation rechecks that found a changed decision
/// and sent the command back to reevaluate. Fixture-only evidence that the
/// verifier, not a later evaluation, produced an answer.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
#[must_use]
pub fn changed_observation_rechecks_for_test() -> u64 {
    CHANGED_RECHECKS.load(std::sync::atomic::Ordering::Relaxed)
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
    decider.begin(&concrete)?;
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
