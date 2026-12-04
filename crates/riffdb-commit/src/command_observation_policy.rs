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
//! caller masks the materialized snapshot with the hidden positions returned
//! here, and the transaction-current verifier re-proves every decision.

use riffdb_catalog::{CommandPolicyObservationV1, ResolvedExecutablePlan};
use riffdb_contract_ir::{BindingMode, RowPolicyExpressionNodeV1, RowPolicyOperationV1};
use riffdb_policy::AuthorizedCommandRowPolicyContextV1;
use riffdb_storage_api::{
    EntityObservationPosition, StorageError, TransactionCurrentPolicyLookupV1,
    TransactionCurrentPolicyRequestV1, TransactionCurrentPolicyStateV1,
};
use riffdb_types::{CanonicalRecord, CapabilityRowPolicyOperationV1, EntityTypeId};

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
    binding_position: Option<usize>,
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

impl ObservationDecisions {
    /// Binding positions answered as absent, ascending.
    pub(crate) fn hidden_bindings(&self) -> Vec<usize> {
        let mut hidden = self
            .entries
            .iter()
            .filter(|entry| entry.outcome == ObservationOutcome::Hidden)
            .filter_map(|entry| entry.binding_position)
            .collect::<Vec<_>>();
        hidden.sort_unstable();
        hidden.dedup();
        hidden
    }

    fn refused(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.outcome == ObservationOutcome::Refused)
    }
}

/// Result of observation authority before evaluation.
pub(crate) enum ObservationVerdict {
    /// Evaluate with the listed hidden bindings masked as absent.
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

/// Selects the protected present observations decision 1 authorizes.
fn select_entries(
    resolved: &ResolvedExecutablePlan,
    observations: Vec<CommandPolicyObservationV1>,
) -> Result<Vec<ObservationEntry>, ()> {
    let plan = resolved.plan();
    let selection_entity = plan
        .indexed_selection()
        .map(|(binding, _)| binding.entity_type());
    let mut entries = Vec::new();
    for observation in observations {
        if !entity_is_policy_protected(resolved, observation.entity_type()) {
            continue;
        }
        let (binding_position, operation, answer) = match observation.position() {
            EntityObservationPosition::Binding(position) => {
                let binding = plan.bindings().get(observation.plan_index()).ok_or(())?;
                // Indexed selection keeps its Update transition over the
                // selected row in the verifier (decision 7).
                if selection_entity == Some(binding.entity_type()) {
                    continue;
                }
                let Some((operation, answer)) = binding_answer(binding.mode()) else {
                    continue;
                };
                (Some(position), operation, answer)
            }
            EntityObservationPosition::RootValidation(_) => {
                let read = plan
                    .root_validation_reads()
                    .get(observation.plan_index())
                    .ok_or(())?;
                if read.accessed_fields().is_empty() {
                    continue;
                }
                (None, RowPolicyOperationV1::Read, DenialAnswer::Refuse)
            }
            EntityObservationPosition::CascadePredecessor(_) => continue,
        };
        entries.push(ObservationEntry {
            binding_position,
            entity: observation.entity_type(),
            operation,
            answer,
            fields: observation.fields().clone(),
            outcome: ObservationOutcome::Visible,
        });
    }
    Ok(entries)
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

/// Failure of observation authority before evaluation.
pub(crate) enum ObservationAuthorityError {
    Integrity,
}

/// Prepared observation authority awaiting its policy evidence.
pub(crate) struct PendingObservationAuthority {
    entries: Vec<ObservationEntry>,
    request: Option<TransactionCurrentPolicyRequestV1>,
    binds_protected: bool,
}

impl PendingObservationAuthority {
    /// Selects the protected present observations and derives the one closed
    /// request for their relationship evidence.
    pub(crate) fn new(
        resolved: &ResolvedExecutablePlan,
        context: Option<&AuthorizedCommandRowPolicyContextV1>,
        observations: Vec<CommandPolicyObservationV1>,
    ) -> Result<Self, ObservationAuthorityError> {
        let binds_protected = plan_binds_protected(resolved);
        let entries = select_entries(resolved, observations)
            .map_err(|()| ObservationAuthorityError::Integrity)?;
        let request = match context {
            Some(context) if binds_protected => Some(
                policy_request(context, &entries)
                    .map_err(|()| ObservationAuthorityError::Integrity)?,
            ),
            _ => None,
        };
        Ok(Self {
            entries,
            request,
            binds_protected,
        })
    }

    /// The closed request whose evidence decides these entries, when the plan
    /// binds a protected entity under a row-policy context.
    pub(crate) const fn request(&self) -> Option<&TransactionCurrentPolicyRequestV1> {
        self.request.as_ref()
    }

    /// Whether deciding needs any stored relationship evidence.
    pub(crate) fn needs_evidence(&self) -> bool {
        self.request
            .as_ref()
            .is_some_and(|request| !request.lookups().is_empty())
    }

    /// Decides every entry. `state` is the evidence for [`Self::request`];
    /// `require_capability` additionally refuses unless the stored capability
    /// is present and matches (the read-only lane's same-view proof).
    pub(crate) fn decide(
        mut self,
        context: Option<&AuthorizedCommandRowPolicyContextV1>,
        state: Option<&TransactionCurrentPolicyStateV1>,
        require_capability: bool,
    ) -> Result<ObservationVerdict, ObservationAuthorityError> {
        if !self.binds_protected {
            return Ok(ObservationVerdict::Proceed(ObservationDecisions::default()));
        }
        let Some(context) = context else {
            // Coverage is decision 3's refusal at admission. With no present
            // protected observation there is nothing to hide here, and the
            // transaction-current recheck denies the missing authority before
            // any outcome is released.
            if self.entries.is_empty() && !require_capability {
                return Ok(ObservationVerdict::Proceed(ObservationDecisions {
                    entries: self.entries,
                    binds_protected: true,
                }));
            }
            return Ok(ObservationVerdict::Refused);
        };
        if require_capability
            && !state
                .and_then(TransactionCurrentPolicyStateV1::capability)
                .is_some_and(|capability| capability_matches_policy_context(context, capability))
        {
            return Ok(ObservationVerdict::Refused);
        }
        let evidence = state.map_or(
            &[][..],
            TransactionCurrentPolicyStateV1::relationship_exists,
        );
        let outcomes = decide(context, &self.entries, evidence)
            .map_err(|()| ObservationAuthorityError::Integrity)?;
        for (entry, outcome) in self.entries.iter_mut().zip(outcomes) {
            entry.outcome = outcome;
        }
        let decisions = ObservationDecisions {
            entries: self.entries,
            binds_protected: true,
        };
        if decisions.refused() {
            return Ok(ObservationVerdict::Refused);
        }
        Ok(ObservationVerdict::Proceed(decisions))
    }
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
