//! Per-entity row authority, policy-scoped views, view-construction tokens,
//! administrative read authority, and the single row-decision function
//! (`ADR-0428` decisions 1 to 3).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use riffdb_auth::PrincipalFactBindingV1;
use riffdb_contract_ir::{
    ContractBundle, RowPolicyExpressionNodeV1, RowPolicyOperandV1, RowPolicyOperationV1,
    RowPolicyValueSourceV1,
};
#[cfg(feature = "test-fixtures")]
use riffdb_contract_ir::{RowPolicyPlanV1, SchemaIr};
use riffdb_types::{
    CanonicalRecord, CanonicalValue, CapabilityId, CapabilityRowPolicyGrantV1,
    CapabilityRowPolicyOperationV1, ContractBundleHash, EntityKey, EntityTypeId, EventId, FieldId,
    OwnedCapacityLifecycleV1,
};

use crate::row_policy::{
    AuthorizedEntityPolicyV1, NodeValue, ProjectedCandidateAdmissionState, RowPolicyDecisionV1,
    RowPolicyFaultV1, evaluate_row_policy, operand_fields, pair_evidence, relationship_plans,
    required_indexed_relationship_probes, revalidate_row_policy_proof, row_entity_key,
};
use crate::{
    AuthorizedApplicationExportV1, AuthorizedApplicationQuery, AuthorizedCommandExecution,
    AuthorizedCommandRowPolicyContextV1, AuthorizedEventReleaseProofV1,
    AuthorizedIndexedRelationshipLookupV1, AuthorizedOperation, AuthorizedProjectedRowAdmissionV1,
    AuthorizedRowPolicyAuthority, CommandRowPolicyContextErrorV1, EventPolicyCandidateV1,
    EventPolicyReleaseDecisionV1, MAX_PROJECTED_POLICY_OBSERVATIONS_V1,
    ProjectedPolicyCandidateObservationV1, QueryRowPolicyContextErrorV1, RowPolicyDenyReasonV1,
    RowPolicyIntegrityFaultV1, RowPolicyVerdictV1,
};

/// Zero-sized token proving that row authorities were resolved by
/// `riffdb-policy` for this request (`ADR-0428` decision 2).
///
/// Its sole constructor is `pub(crate)` in `riffdb-policy`, so no caller
/// outside `riffdb-policy` can fabricate a [`PolicyScopedView`] or invoke a
/// token-gated raw read.
#[derive(Debug, Eq, PartialEq)]
pub struct ViewConstructionToken {
    _private: (),
}

impl ViewConstructionToken {
    pub(crate) const fn mint() -> Self {
        Self { _private: () }
    }
}

/// Proof constructed exclusively by `riffdb-policy` resolvers that one entity
/// in a plan has no row policy filtering it for this caller (`ADR-0428`
/// decision 1).
#[derive(Debug, Eq, PartialEq)]
pub struct UnprotectedRowAuthorityProofV1 {
    _private: (),
}

impl UnprotectedRowAuthorityProofV1 {
    pub(crate) const fn mint() -> Self {
        Self { _private: () }
    }
}

/// Whole-database administrative read authority (`ADR-0428` decision 1).
///
/// No capability carrying a row-policy grant and no application-principal
/// operation can obtain this value.
#[derive(Debug, Eq, PartialEq)]
pub struct AdministrativeReadAuthorityV1 {
    _private: (),
}

impl AdministrativeReadAuthorityV1 {
    pub(crate) const fn mint() -> Self {
        Self { _private: () }
    }
}

/// Compiled row-policy authority for one protected entity in a plan.
#[derive(Eq, PartialEq)]
pub struct AuthorizedEntityRowPolicyV1 {
    entity: EntityTypeId,
    policy: AuthorizedEntityPolicyV1,
    principal: PrincipalFactBindingV1,
}

impl std::fmt::Debug for AuthorizedEntityRowPolicyV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthorizedEntityRowPolicyV1")
            .field("entity", &self.entity)
            .field("policy", &self.policy.policy.name())
            .field("principal_facts", &"[REDACTED]")
            .finish()
    }
}

/// One resolved per-entity row authority (`ADR-0428` decision 1).
#[derive(Eq, PartialEq)]
pub enum RowAuthorityV1 {
    /// The entity is governed by a compiled row policy for this caller.
    Policy(Box<AuthorizedEntityRowPolicyV1>),
    /// The resolver proved no row policy filters this entity for this caller.
    Unprotected(UnprotectedRowAuthorityProofV1),
}

impl RowAuthorityV1 {
    /// Whether this entity is governed by a row policy.
    #[must_use]
    pub const fn is_policy(&self) -> bool {
        matches!(self, Self::Policy(_))
    }

    /// Whether this entity was proven unprotected by the resolver.
    #[must_use]
    pub const fn is_unprotected(&self) -> bool {
        matches!(self, Self::Unprotected(_))
    }
}

impl std::fmt::Debug for RowAuthorityV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Policy(policy) => formatter.debug_tuple("Policy").field(policy).finish(),
            Self::Unprotected(_) => formatter.write_str("Unprotected"),
        }
    }
}

/// Non-optional per-entity authorities resolved for every entity a request's
/// plan reads (`ADR-0428` decision 1).
#[derive(Eq, PartialEq)]
pub struct PlanRowAuthoritiesV1 {
    bundle: Option<ContractBundleHash>,
    authority: Option<AuthorizedRowPolicyAuthority>,
    authorities: BTreeMap<EntityTypeId, RowAuthorityV1>,
    lineage: Option<riffdb_query_ir::QueryLineageMaterializationV1>,
    ownership_lifecycle: OwnedCapacityLifecycleV1,
}

impl std::fmt::Debug for PlanRowAuthoritiesV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PlanRowAuthoritiesV1")
            .field(
                "entities",
                &self
                    .authorities
                    .iter()
                    .map(|(entity, authority)| (*entity, authority.is_policy()))
                    .collect::<Vec<_>>(),
            )
            .field("has_row_policy_grant", &self.authority.is_some())
            .finish()
    }
}

impl PlanRowAuthoritiesV1 {
    /// Resolved authority for `entity`, or `None` when `entity` is outside the
    /// resolved plan.
    #[must_use]
    pub fn authority_for(&self, entity: EntityTypeId) -> Option<&RowAuthorityV1> {
        self.authorities.get(&entity)
    }

    /// Whether `entity` is governed by a row policy in this plan.
    #[must_use]
    pub fn protects(&self, entity: EntityTypeId) -> bool {
        self.authorities
            .get(&entity)
            .is_some_and(RowAuthorityV1::is_policy)
    }

    /// Whether any entity in this plan is governed by a row policy.
    #[must_use]
    pub fn has_protected_entity(&self) -> bool {
        self.authorities.values().any(RowAuthorityV1::is_policy)
    }

    /// Whether the authorizing capability carried a V4 row-policy grant (or
    /// any entity in a test fixture is governed by a row policy).
    #[must_use]
    pub fn has_row_policy_grant(&self) -> bool {
        self.authority.is_some() || self.has_protected_entity()
    }

    /// Iterates every entity covered by this resolved plan.
    pub fn entities(&self) -> impl Iterator<Item = EntityTypeId> + '_ {
        self.authorities.keys().copied()
    }
}

/// Policy-scoped view authority required by every public read, delivery, and
/// command-observation port (`ADR-0428` decision 2).
///
/// Its sole constructor consumes [`PlanRowAuthoritiesV1`] and a
/// [`ViewConstructionToken`] returned by a `riffdb-policy` resolver.
#[derive(Eq, PartialEq)]
pub struct PolicyScopedView {
    authorities: PlanRowAuthoritiesV1,
    token: ViewConstructionToken,
}

impl std::fmt::Debug for PolicyScopedView {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PolicyScopedView")
            .field("authorities", &self.authorities)
            .finish()
    }
}

/// Failure while evaluating a single row read through [`decide_row_read_v1`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowDecisionErrorV1<E> {
    /// The compiled relationship plan could not be derived for this row.
    PlanDefect,
    /// Storage failed while probing indexed-relationship evidence.
    EvidenceLookup(E),
}

/// Failure while observing one projected candidate row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProjectedCandidateObservationErrorV1<E> {
    /// Policy, candidate order, or bound error.
    Policy(QueryRowPolicyContextErrorV1),
    /// Storage failed while probing indexed-relationship evidence.
    EvidenceLookup(E),
}

/// Closed authority resolved for an application export operation by its bound
/// scope (`ADR-0428` decisions 1 and 4).
#[derive(Debug, Eq, PartialEq)]
pub enum ApplicationExportReadAuthorityV1 {
    /// Principal-filtered export: every entity and event passes through a
    /// policy-scoped view.
    PolicyScoped(Box<PolicyScopedView>),
    /// V5 whole-application export: administrative authority unavailable to
    /// any capability carrying a row-policy grant.
    WholeApplication(AdministrativeReadAuthorityV1),
}

/// Non-optional command row-policy authority resolved for one command attempt.
#[derive(Eq, PartialEq)]
pub enum CommandRowAuthoritiesV1 {
    /// Capability carries a row-policy grant and every binding resolved.
    Protected(Box<AuthorizedCommandRowPolicyContextV1>),
    /// Capability carries no row-policy grant (unprotected/operator caller).
    Unprotected(UnprotectedRowAuthorityProofV1),
}

impl std::fmt::Debug for CommandRowAuthoritiesV1 {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protected(ctx) => formatter.debug_tuple("Protected").field(ctx).finish(),
            Self::Unprotected(_) => formatter.write_str("Unprotected"),
        }
    }
}

/// Policy-scoped view for command observation and coordinator recheck.
#[derive(Debug, Eq, PartialEq)]
pub struct CommandPolicyView {
    authorities: CommandRowAuthoritiesV1,
    token: ViewConstructionToken,
}

impl CommandPolicyView {
    /// Sole constructor: requires resolved command authorities and a
    /// resolver-minted [`ViewConstructionToken`].
    #[must_use]
    pub const fn new(authorities: CommandRowAuthoritiesV1, token: ViewConstructionToken) -> Self {
        Self { authorities, token }
    }

    /// Returns the resolver-minted view-construction token.
    #[must_use]
    pub const fn token(&self) -> &ViewConstructionToken {
        &self.token
    }

    /// Returns the underlying resolved command authorities.
    #[must_use]
    pub const fn authorities(&self) -> &CommandRowAuthoritiesV1 {
        &self.authorities
    }

    /// Returns the protected command context when the caller holds a row-policy
    /// grant.
    #[must_use]
    pub const fn protected_context(&self) -> Option<&AuthorizedCommandRowPolicyContextV1> {
        match &self.authorities {
            CommandRowAuthoritiesV1::Protected(context) => Some(context),
            CommandRowAuthoritiesV1::Unprotected(_) => None,
        }
    }

    /// Whether the command is governed by a row-policy grant.
    #[must_use]
    pub const fn is_protected(&self) -> bool {
        matches!(self.authorities, CommandRowAuthoritiesV1::Protected(_))
    }

    /// Fixture-only unprotected command view for cross-crate unit tests.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    #[must_use]
    pub const fn test_unprotected_fixture() -> Self {
        Self {
            authorities: CommandRowAuthoritiesV1::Unprotected(
                UnprotectedRowAuthorityProofV1::mint(),
            ),
            token: ViewConstructionToken::mint(),
        }
    }

    /// Fixture-only protected command view wrapping a test context.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    #[must_use]
    pub fn test_protected_fixture(context: AuthorizedCommandRowPolicyContextV1) -> Self {
        Self {
            authorities: CommandRowAuthoritiesV1::Protected(Box::new(context)),
            token: ViewConstructionToken::mint(),
        }
    }

    /// Fixture-only mutation stripping compiled relationship plans to exercise
    /// plan-defect fail-closed behavior at commit time.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    #[must_use]
    pub fn test_fixture_without_relationship_plans(self) -> Self {
        match self.authorities {
            CommandRowAuthoritiesV1::Protected(context) => Self {
                authorities: CommandRowAuthoritiesV1::Protected(Box::new(
                    context.test_fixture_without_relationship_plans(),
                )),
                token: self.token,
            },
            CommandRowAuthoritiesV1::Unprotected(proof) => Self {
                authorities: CommandRowAuthoritiesV1::Unprotected(proof),
                token: self.token,
            },
        }
    }
}

/// The single shared row-policy read decision function (`ADR-0428` decision 3).
///
/// Evaluates `authority` over `row` by asking `lookup_exists` for any
/// compiler-declared indexed-relationship probes. Storage supplies only
/// evidence and evaluates no policy expression of its own.
pub fn decide_row_read_v1<E, F>(
    authority: &RowAuthorityV1,
    row: &CanonicalRecord,
    lookup_exists: F,
) -> Result<RowPolicyVerdictV1, RowDecisionErrorV1<E>>
where
    F: FnMut(&AuthorizedIndexedRelationshipLookupV1) -> Result<bool, E>,
{
    let RowAuthorityV1::Policy(selected) = authority else {
        return Ok(RowPolicyVerdictV1::Allow);
    };
    let evidence = collect_read_relationship_evidence(selected, row, lookup_exists)?;
    #[cfg(feature = "test-fixtures")]
    if crate::defect_fixture::fires(
        selected.principal.principal_id(),
        crate::defect_fixture::RowPolicyDefectFixtureV1::Integrity,
    ) {
        return Ok(RowPolicyVerdictV1::Integrity);
    }
    let Some(evidence) = evidence else {
        return Ok(RowPolicyVerdictV1::Deny);
    };
    let verdict = evaluate_row_policy(
        &selected.policy.policy,
        RowPolicyOperationV1::Read,
        row,
        &selected.principal,
        &evidence,
    )
    .verdict();
    #[cfg(feature = "test-fixtures")]
    if verdict == RowPolicyVerdictV1::Deny
        && !evidence.is_empty()
        && crate::leak_fixture::is_armed(
            selected.principal.principal_id(),
            crate::leak_fixture::LeakClassFixtureV1::PartitionWidth,
        )
    {
        return Ok(RowPolicyVerdictV1::Integrity);
    }
    Ok(verdict)
}

/// Shared lookup derivation and evidence collection for both row reads and
/// anchored event release (`ADR-0428` decision 3).
///
/// Returns `Ok(None)` when the probe derivation itself yields a policy denial
/// (e.g., missing principal fact), which denies the row without touching
/// storage.
fn collect_read_relationship_evidence<E, F>(
    selected: &AuthorizedEntityRowPolicyV1,
    row: &CanonicalRecord,
    mut lookup_exists: F,
) -> Result<Option<Vec<crate::IndexedRelationshipEvidenceV1>>, RowDecisionErrorV1<E>>
where
    F: FnMut(&AuthorizedIndexedRelationshipLookupV1) -> Result<bool, E>,
{
    #[cfg(feature = "test-fixtures")]
    if crate::defect_fixture::fires(
        selected.principal.principal_id(),
        crate::defect_fixture::RowPolicyDefectFixtureV1::PlanDefect,
    ) {
        return Err(RowDecisionErrorV1::PlanDefect);
    }
    let probes = match required_indexed_relationship_probes(
        &selected.policy.policy,
        RowPolicyOperationV1::Read,
        row,
        &selected.principal,
    ) {
        Ok(probes) => probes,
        Err(RowPolicyFaultV1::Deny(_)) => return Ok(None),
        Err(RowPolicyFaultV1::Integrity(_)) => return Err(RowDecisionErrorV1::PlanDefect),
    };
    let mut exists_values = Vec::with_capacity(probes.len());
    for probe in &probes {
        let relation = selected
            .policy
            .relationships
            .get(&(probe.target_entity(), probe.index_id()))
            .ok_or(RowDecisionErrorV1::PlanDefect)?;
        let partition = relation
            .partition(probe.arguments())
            .ok_or(RowDecisionErrorV1::PlanDefect)?;
        let index_prefix = relation
            .index_schema
            .encode_index_prefix(probe.arguments())
            .map_err(|_| RowDecisionErrorV1::PlanDefect)?
            .as_bytes()
            .to_vec();
        let lookup = AuthorizedIndexedRelationshipLookupV1::new(
            relation.target_entity,
            relation.index_id,
            partition,
            index_prefix,
        );
        let exists = lookup_exists(&lookup).map_err(RowDecisionErrorV1::EvidenceLookup)?;
        exists_values.push(exists);
    }
    let evidence = pair_evidence(probes, &exists_values).ok_or(RowDecisionErrorV1::PlanDefect)?;
    Ok(Some(evidence))
}

impl PolicyScopedView {
    /// Sole constructor: binds resolved per-entity authorities with the
    /// resolver-minted [`ViewConstructionToken`].
    #[must_use]
    pub const fn new(authorities: PlanRowAuthoritiesV1, token: ViewConstructionToken) -> Self {
        Self { authorities, token }
    }

    /// Attaches catalog-proved lineage absent-field null-fill rules to this
    /// policy-scoped view (`ADR-0428` decision 6).
    #[must_use]
    pub fn with_lineage_materialization(
        mut self,
        lineage: riffdb_query_ir::QueryLineageMaterializationV1,
    ) -> Self {
        self.authorities.lineage = Some(lineage);
        self
    }

    /// Resolves the lineage-proven absent-field null-fill slice for a stored
    /// row's writer binding, or `&[]` when no historical lineage rule applies.
    #[must_use]
    pub fn null_fill_for_writer(
        &self,
        entity: EntityTypeId,
        writer_version: riffdb_types::ContractVersion,
        writer_bundle_hash: ContractBundleHash,
    ) -> &[FieldId] {
        self.authorities
            .lineage
            .as_ref()
            .and_then(|lineage| lineage.entity_rule(entity))
            .and_then(|rule| rule.null_fill_for_writer(writer_version, writer_bundle_hash))
            .unwrap_or(&[])
    }

    /// Returns the resolver-minted view-construction token.
    #[must_use]
    pub const fn token(&self) -> &ViewConstructionToken {
        &self.token
    }

    /// Returns the resolved per-entity authorities.
    #[must_use]
    pub const fn authorities(&self) -> &PlanRowAuthoritiesV1 {
        &self.authorities
    }

    /// Returns the resolved authority for `entity`, or `None` if `entity` is
    /// outside this view's resolved plan.
    #[must_use]
    pub fn authority_for(&self, entity: EntityTypeId) -> Option<&RowAuthorityV1> {
        self.authorities.authority_for(entity)
    }

    /// Whether `entity` is governed by a row policy in this view.
    #[must_use]
    pub fn protects(&self, entity: EntityTypeId) -> bool {
        self.authorities.protects(entity)
    }

    /// Whether any entity in this view is governed by a row policy.
    #[must_use]
    pub fn has_protected_entity(&self) -> bool {
        self.authorities.has_protected_entity()
    }

    /// Whether the authorizing capability carried a V4 row-policy grant.
    #[must_use]
    pub fn has_row_policy_grant(&self) -> bool {
        self.authorities.has_row_policy_grant()
    }

    /// Principal ID of the capability governing this view (fixture-only).
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn principal_id(&self) -> Option<&riffdb_types::ActorId> {
        if let Some(authority) = self.authorities.authority.as_ref() {
            return Some(authority.internal_principal().principal_id());
        }
        self.authorities
            .authorities
            .values()
            .find_map(|authority| match authority {
                RowAuthorityV1::Policy(selected) => Some(selected.principal.principal_id()),
                RowAuthorityV1::Unprotected(_) => None,
            })
    }

    /// Exact current capability identity for shipped policy-scoped views.
    #[doc(hidden)]
    #[must_use]
    pub fn internal_capability_identity(&self) -> Option<(CapabilityId, NonZeroU64)> {
        self.authorities.authority.as_ref().map(|authority| {
            (
                authority.internal_principal().capability_id(),
                authority.internal_principal().revision(),
            )
        })
    }

    /// Exact V4 grant which must still match at the final storage safe point.
    #[doc(hidden)]
    #[must_use]
    pub fn internal_row_policy_grant(&self) -> Option<&CapabilityRowPolicyGrantV1> {
        self.authorities
            .authority
            .as_ref()
            .map(AuthorizedRowPolicyAuthority::internal_grant)
    }

    /// Exact current capability and selected policy identity for disposable ANN reuse.
    #[doc(hidden)]
    pub fn internal_vector_cache_identity(&self, entity: EntityTypeId) -> Option<Vec<u8>> {
        let (capability, revision) = self.internal_capability_identity()?;
        let RowAuthorityV1::Policy(selected) = self.authorities.authority_for(entity)? else {
            return None;
        };
        let grant = self.internal_row_policy_grant()?;
        let mut bytes = Vec::with_capacity(96 + selected.policy.policy.name().len());
        bytes.extend_from_slice(self.authorities.bundle?.as_bytes());
        bytes.extend_from_slice(capability.as_bytes());
        bytes.extend_from_slice(&revision.get().to_be_bytes());
        bytes.extend_from_slice(grant.application_role_hash().as_bytes());
        bytes.extend_from_slice(&entity.to_be_bytes());
        bytes.extend_from_slice(selected.policy.policy.name().as_bytes());
        Some(bytes)
    }

    /// Sorted field union required to evaluate the selected Read policy for `entity`.
    #[doc(hidden)]
    pub fn read_field_ids(&self, entity: EntityTypeId) -> Vec<FieldId> {
        let mut fields = match self.authorities.authority_for(entity) {
            Some(RowAuthorityV1::Policy(selected)) => {
                operand_fields(&selected.policy, Some(RowPolicyOperationV1::Read))
                    .collect::<Vec<_>>()
            }
            _ => Vec::new(),
        };
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    /// Read operands and primary-key components required to verify an event anchor.
    #[doc(hidden)]
    pub fn event_anchor_field_ids(&self, entity: EntityTypeId) -> Vec<FieldId> {
        let mut fields = self.read_field_ids(entity);
        if let Some(RowAuthorityV1::Policy(selected)) = self.authorities.authority_for(entity) {
            fields.extend_from_slice(&selected.policy.primary_key_fields);
            fields.sort_unstable();
            fields.dedup();
        }
        fields
    }

    /// Conservative indexed-relationship target entities for `entity`.
    #[doc(hidden)]
    pub fn internal_relationship_entities(
        &self,
        entity: EntityTypeId,
    ) -> impl Iterator<Item = EntityTypeId> + '_ {
        let relationships = match self.authorities.authority_for(entity) {
            Some(RowAuthorityV1::Policy(selected)) => Some(&selected.policy.relationships),
            _ => None,
        };
        relationships
            .into_iter()
            .flat_map(|map| map.keys().map(|(target, _)| *target))
    }

    /// Native workspace required before copying a provider row or evaluating
    /// its read policy.
    #[doc(hidden)]
    pub fn provider_work_bound_v1(
        &self,
        entity: EntityTypeId,
        row: &CanonicalRecord,
        mut scope: riffdb_types::OwnedCapacityInspectionScopeV1<'_>,
    ) -> Result<u64, riffdb_types::exact_provider_budget_v1::BudgetUnavailable> {
        use riffdb_types::exact_provider_budget_v1::BudgetUnavailable;
        fn capacity<T: riffdb_types::InspectOwnedCapacityV1>(
            value: &T,
            scope: riffdb_types::OwnedCapacityInspectionScopeV1<'_>,
        ) -> Result<u64, BudgetUnavailable> {
            riffdb_types::OwnedCapacityInspectionV1::preview(value, scope)
                .map(|report| report.unshared_bytes())
                .map_err(|_| BudgetUnavailable)
        }
        let encoded = u64::try_from(
            riffdb_types::canonical_record_encoded_len(row).map_err(|_| BudgetUnavailable)?,
        )
        .map_err(|_| BudgetUnavailable)?;
        let mut bound = capacity(row, scope.reborrow())?
            .checked_mul(4)
            .and_then(|bytes| {
                encoded
                    .checked_mul(4)
                    .and_then(|encoded| bytes.checked_add(encoded))
            })
            .and_then(|bytes| bytes.checked_add(32 * 1024))
            .ok_or(BudgetUnavailable)?;
        let Some(RowAuthorityV1::Policy(selected)) = self.authorities.authority_for(entity) else {
            return Ok(bound);
        };
        let mut add = |bytes: u64| -> Result<(), BudgetUnavailable> {
            bound = bound.checked_add(bytes).ok_or(BudgetUnavailable)?;
            Ok(())
        };
        add(u64::try_from(selected.policy.policy.name().len())
            .map_err(|_| BudgetUnavailable)?
            .checked_mul(4)
            .ok_or(BudgetUnavailable)?)?;
        for rule in selected
            .policy
            .policy
            .rules()
            .iter()
            .filter(|rule| rule.operation() == RowPolicyOperationV1::Read)
        {
            add(u64::try_from(rule.nodes().len())
                .map_err(|_| BudgetUnavailable)?
                .checked_mul((4 * std::mem::size_of::<NodeValue>()) as u64)
                .ok_or(BudgetUnavailable)?)?;
            let mut operand = |operand: &RowPolicyOperandV1| -> Result<(), BudgetUnavailable> {
                let value = match operand.source() {
                    RowPolicyValueSourceV1::RowField(field) => row
                        .fields()
                        .binary_search_by_key(field, |(candidate, _)| *candidate)
                        .ok()
                        .map(|index| &row.fields()[index].1),
                    RowPolicyValueSourceV1::PrincipalFact(name) => selected
                        .principal
                        .internal_facts()
                        .internal_fact(name)
                        .map(|fact| fact.internal_value()),
                    RowPolicyValueSourceV1::Constant(value) => Some(value),
                    RowPolicyValueSourceV1::PrincipalId | RowPolicyValueSourceV1::PrincipalKind => {
                        None
                    }
                };
                let bytes =
                    value.map_or(Ok(4096_u64), |value| capacity(value, scope.reborrow()))?;
                add(bytes
                    .checked_mul(4)
                    .and_then(|bytes| {
                        bytes.checked_add((8 * std::mem::size_of::<CanonicalValue>() + 256) as u64)
                    })
                    .ok_or(BudgetUnavailable)?)
            };
            for node in rule.nodes() {
                match node {
                    RowPolicyExpressionNodeV1::Operand(value) => operand(value)?,
                    RowPolicyExpressionNodeV1::IndexedExists { arguments, .. } => {
                        for value in arguments {
                            operand(value)?;
                        }
                    }
                    _ => {}
                }
            }
            for node in rule.nodes() {
                if matches!(node, RowPolicyExpressionNodeV1::IndexedExists { .. }) {
                    let metadata = 4
                        * (std::mem::size_of::<crate::IndexedRelationshipProbeV1>()
                            + std::mem::size_of::<crate::IndexedRelationshipEvidenceV1>()
                            + std::mem::size_of::<AuthorizedIndexedRelationshipLookupV1>())
                        + 8 * (riffdb_types::MAX_KEY_BYTES + 256);
                    add(u64::try_from(metadata).map_err(|_| BudgetUnavailable)?)?;
                }
            }
        }
        Ok(bound)
    }

    /// Evaluates the single shared row decision (`decide_row_read_v1`) for
    /// `entity`. An entity outside this view's resolved plan fails closed with
    /// [`RowPolicyVerdictV1::Integrity`].
    #[doc(hidden)]
    pub fn decide_row_read<E, F>(
        &self,
        entity: EntityTypeId,
        row: &CanonicalRecord,
        lookup_exists: F,
    ) -> Result<RowPolicyVerdictV1, RowDecisionErrorV1<E>>
    where
        F: FnMut(&AuthorizedIndexedRelationshipLookupV1) -> Result<bool, E>,
    {
        let Some(authority) = self.authorities.authority_for(entity) else {
            return Ok(RowPolicyVerdictV1::Integrity);
        };
        decide_row_read_v1(authority, row, lookup_exists)
    }

    /// Decides release of one compiler-anchored event using the same shared
    /// probe, evidence, and evaluation pipeline as [`decide_row_read_v1`].
    #[doc(hidden)]
    pub fn decide_event_release<E, F>(
        &self,
        candidate: &EventPolicyCandidateV1,
        row: &CanonicalRecord,
        lookup_exists: F,
    ) -> Result<EventPolicyReleaseDecisionV1, RowDecisionErrorV1<E>>
    where
        F: FnMut(&AuthorizedIndexedRelationshipLookupV1) -> Result<bool, E>,
    {
        let event_id = candidate.event_id();
        let source_key = candidate.source_key();
        let entity = source_key.entity_type_id();
        let selected = match self.authorities.authority_for(entity) {
            Some(RowAuthorityV1::Unprotected(_)) => {
                return Ok(EventPolicyReleaseDecisionV1::AllowUnprotected(
                    UnprotectedRowAuthorityProofV1::mint(),
                ));
            }
            Some(RowAuthorityV1::Policy(selected)) => selected,
            None => {
                return Ok(EventPolicyReleaseDecisionV1::Deny(
                    RowPolicyDenyReasonV1::MissingRule,
                ));
            }
        };
        if selected.policy.policy.name() != candidate.read_policy().as_str() {
            return Ok(EventPolicyReleaseDecisionV1::Deny(
                RowPolicyDenyReasonV1::MissingRule,
            ));
        }
        if row_entity_key(&selected.policy, row).as_ref() != Some(source_key) {
            return Ok(EventPolicyReleaseDecisionV1::Integrity(
                RowPolicyIntegrityFaultV1::InvalidPlanOrRow,
            ));
        }
        let evidence = collect_read_relationship_evidence(selected, row, lookup_exists)?;
        #[cfg(feature = "test-fixtures")]
        if crate::defect_fixture::fires(
            selected.principal.principal_id(),
            crate::defect_fixture::RowPolicyDefectFixtureV1::Integrity,
        ) {
            return Ok(EventPolicyReleaseDecisionV1::Integrity(
                RowPolicyIntegrityFaultV1::InvalidPlanOrRow,
            ));
        }
        let Some(evidence) = evidence else {
            return Ok(EventPolicyReleaseDecisionV1::Deny(
                RowPolicyDenyReasonV1::MissingOrInvalidPrincipalFact,
            ));
        };
        Ok(
            match evaluate_row_policy(
                &selected.policy.policy,
                RowPolicyOperationV1::Read,
                row,
                &selected.principal,
                &evidence,
            ) {
                RowPolicyDecisionV1::Allow(row_policy) => EventPolicyReleaseDecisionV1::Allow(
                    AuthorizedEventReleaseProofV1::new(event_id, source_key.clone(), row_policy),
                ),
                RowPolicyDecisionV1::Deny(reason) => EventPolicyReleaseDecisionV1::Deny(reason),
                RowPolicyDecisionV1::Integrity(fault) => {
                    EventPolicyReleaseDecisionV1::Integrity(fault)
                }
            },
        )
    }

    /// Re-evaluates one event release proof at the final safe point.
    #[doc(hidden)]
    pub fn revalidate_event_release<E, F>(
        &self,
        prior: &AuthorizedEventReleaseProofV1,
        event_id: EventId,
        source_key: &EntityKey,
        row: &CanonicalRecord,
        lookup_exists: F,
    ) -> Result<EventPolicyReleaseDecisionV1, RowDecisionErrorV1<E>>
    where
        F: FnMut(&AuthorizedIndexedRelationshipLookupV1) -> Result<bool, E>,
    {
        if prior.event_id() != event_id || prior.source_key() != source_key {
            return Ok(EventPolicyReleaseDecisionV1::Deny(
                RowPolicyDenyReasonV1::StaleAuthority,
            ));
        }
        let Some(RowAuthorityV1::Policy(selected)) =
            self.authorities.authority_for(source_key.entity_type_id())
        else {
            return Ok(EventPolicyReleaseDecisionV1::Deny(
                RowPolicyDenyReasonV1::StaleAuthority,
            ));
        };
        if row_entity_key(&selected.policy, row).as_ref() != Some(source_key) {
            return Ok(EventPolicyReleaseDecisionV1::Deny(
                RowPolicyDenyReasonV1::StaleAuthority,
            ));
        }
        let evidence = collect_read_relationship_evidence(selected, row, lookup_exists)?;
        let Some(evidence) = evidence else {
            return Ok(EventPolicyReleaseDecisionV1::Deny(
                RowPolicyDenyReasonV1::StaleAuthority,
            ));
        };
        Ok(
            match revalidate_row_policy_proof(
                prior.row_policy_proof(),
                &selected.policy.policy,
                Some(row),
                None,
                &selected.principal,
                &evidence,
            ) {
                RowPolicyDecisionV1::Allow(row_policy) => EventPolicyReleaseDecisionV1::Allow(
                    AuthorizedEventReleaseProofV1::new(event_id, source_key.clone(), row_policy),
                ),
                RowPolicyDecisionV1::Deny(reason) => EventPolicyReleaseDecisionV1::Deny(reason),
                RowPolicyDecisionV1::Integrity(fault) => {
                    EventPolicyReleaseDecisionV1::Integrity(fault)
                }
            },
        )
    }

    /// Authorizes an unprotected projected read for `entity` without per-row
    /// authoritative reloads. Fails closed unless this view explicitly holds
    /// [`RowAuthorityV1::Unprotected`] for `entity`.
    #[doc(hidden)]
    pub fn authorize_unprotected_projected_admission(
        &self,
        entity: EntityTypeId,
    ) -> Result<AuthorizedProjectedRowAdmissionV1, QueryRowPolicyContextErrorV1> {
        match self.authorities.authority_for(entity) {
            Some(RowAuthorityV1::Unprotected(_)) => {
                Ok(AuthorizedProjectedRowAdmissionV1::unprotected(entity))
            }
            _ => Err(QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet),
        }
    }

    /// Starts streaming projected candidate admission for `entity` over this
    /// policy-scoped view.
    #[doc(hidden)]
    pub fn begin_projected_candidate_admission(
        &self,
        entity: EntityTypeId,
        expected_candidates: usize,
    ) -> Result<ProjectedCandidateAdmission<'_>, QueryRowPolicyContextErrorV1> {
        if expected_candidates > MAX_PROJECTED_POLICY_OBSERVATIONS_V1 {
            return Err(QueryRowPolicyContextErrorV1::ProjectedAdmissionLimit);
        }
        let authority = self
            .authorities
            .authority_for(entity)
            .ok_or(QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet)?;
        Ok(ProjectedCandidateAdmission {
            authority,
            state: ProjectedCandidateAdmissionState::new(entity, expected_candidates),
        })
    }

    /// Evaluates a complete batch of authoritative observations for `entity`.
    #[doc(hidden)]
    pub fn authorize_projected_candidates(
        &self,
        entity: EntityTypeId,
        observations: Vec<ProjectedPolicyCandidateObservationV1>,
    ) -> Result<AuthorizedProjectedRowAdmissionV1, QueryRowPolicyContextErrorV1> {
        if observations.len() > MAX_PROJECTED_POLICY_OBSERVATIONS_V1 {
            return Err(QueryRowPolicyContextErrorV1::ProjectedAdmissionLimit);
        }
        let mut admission = self.begin_projected_candidate_admission(entity, observations.len())?;
        for observation in observations {
            admission.observe_precomputed(observation)?;
        }
        Ok(admission.finish())
    }

    /// Fixture-only constructor for cross-crate unit tests over no-relationship
    /// policies. Compiled out of shipped binaries.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    pub fn test_fixture(
        principal: PrincipalFactBindingV1,
        policies: Vec<RowPolicyPlanV1>,
        schema: &SchemaIr,
    ) -> Result<Self, QueryRowPolicyContextErrorV1> {
        let mut authorities = BTreeMap::new();
        for entity in schema.entities() {
            authorities.insert(
                entity.id(),
                RowAuthorityV1::Unprotected(UnprotectedRowAuthorityProofV1::mint()),
            );
        }
        for policy in policies {
            if policy.rules().iter().any(|rule| {
                rule.nodes()
                    .iter()
                    .any(|node| matches!(node, RowPolicyExpressionNodeV1::IndexedExists { .. }))
            }) {
                return Err(QueryRowPolicyContextErrorV1::InvalidRelationshipPlan);
            }
            let entity_id = policy.entity();
            let entity = schema
                .entity(entity_id)
                .ok_or(QueryRowPolicyContextErrorV1::InvalidRelationshipPlan)?;
            if matches!(authorities.get(&entity_id), Some(RowAuthorityV1::Policy(_))) {
                return Err(QueryRowPolicyContextErrorV1::InvalidRelationshipPlan);
            }
            authorities.insert(
                entity_id,
                RowAuthorityV1::Policy(Box::new(AuthorizedEntityRowPolicyV1 {
                    entity: entity_id,
                    policy: AuthorizedEntityPolicyV1 {
                        policy,
                        relationships: BTreeMap::new(),
                        primary_key_fields: entity.primary_key_fields().to_vec(),
                        primary_key: entity.primary_key().clone(),
                    },
                    principal: principal.clone(),
                })),
            );
        }
        Ok(Self::new(
            PlanRowAuthoritiesV1 {
                bundle: None,
                authority: None,
                authorities,
                lineage: None,
                ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
            },
            ViewConstructionToken::mint(),
        ))
    }

    /// Fixture-only unprotected view for cross-crate unit tests covering
    /// `entities`. Compiled out of shipped binaries.
    #[cfg(feature = "test-fixtures")]
    #[doc(hidden)]
    #[must_use]
    pub fn test_unprotected_fixture(entities: impl IntoIterator<Item = EntityTypeId>) -> Self {
        let authorities = entities
            .into_iter()
            .map(|entity| {
                (
                    entity,
                    RowAuthorityV1::Unprotected(UnprotectedRowAuthorityProofV1::mint()),
                )
            })
            .collect();
        Self::new(
            PlanRowAuthoritiesV1 {
                bundle: None,
                authority: None,
                authorities,
                lineage: None,
                ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
            },
            ViewConstructionToken::mint(),
        )
    }
}

/// Streaming projected candidate admission bound to one [`RowAuthorityV1`].
#[doc(hidden)]
pub struct ProjectedCandidateAdmission<'a> {
    authority: &'a RowAuthorityV1,
    state: ProjectedCandidateAdmissionState,
}

impl ProjectedCandidateAdmission<'_> {
    /// Observes one candidate key and optional current row using the single
    /// shared row-decision function [`decide_row_read_v1`].
    #[doc(hidden)]
    pub fn observe_row<E, F>(
        &mut self,
        key: EntityKey,
        current: Option<&CanonicalRecord>,
        lookup_exists: F,
    ) -> Result<bool, ProjectedCandidateObservationErrorV1<E>>
    where
        F: FnMut(&AuthorizedIndexedRelationshipLookupV1) -> Result<bool, E>,
    {
        if !self.state.accepts_next_key(&key) {
            return Err(ProjectedCandidateObservationErrorV1::Policy(
                QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet,
            ));
        }
        let allowed = match current {
            None => false,
            Some(row) => match decide_row_read_v1(self.authority, row, lookup_exists) {
                Ok(RowPolicyVerdictV1::Allow) => true,
                Ok(RowPolicyVerdictV1::Deny) => false,
                Ok(RowPolicyVerdictV1::Integrity) => {
                    return Err(ProjectedCandidateObservationErrorV1::Policy(
                        QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet,
                    ));
                }
                Err(RowDecisionErrorV1::PlanDefect) => {
                    return Err(ProjectedCandidateObservationErrorV1::Policy(
                        QueryRowPolicyContextErrorV1::InvalidRelationshipPlan,
                    ));
                }
                Err(RowDecisionErrorV1::EvidenceLookup(error)) => {
                    return Err(ProjectedCandidateObservationErrorV1::EvidenceLookup(error));
                }
            },
        };
        self.state
            .record_decision(key, allowed)
            .map_err(ProjectedCandidateObservationErrorV1::Policy)?;
        Ok(allowed)
    }

    fn observe_precomputed(
        &mut self,
        observation: ProjectedPolicyCandidateObservationV1,
    ) -> Result<bool, QueryRowPolicyContextErrorV1> {
        let (key, current) = observation.into_parts();
        if !self.state.accepts_next_key(&key) {
            return Err(QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet);
        }
        let allowed = match current {
            None => false,
            Some((row, relationship_exists)) => {
                let mut iter = relationship_exists.into_iter();
                match decide_row_read_v1(self.authority, &row, |_| {
                    iter.next()
                        .ok_or(QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet)
                }) {
                    Ok(RowPolicyVerdictV1::Allow) if iter.next().is_none() => true,
                    Ok(RowPolicyVerdictV1::Deny) if iter.next().is_none() => false,
                    _ => return Err(QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet),
                }
            }
        };
        self.state.record_decision(key, allowed)?;
        Ok(allowed)
    }

    /// Seals the complete observed key prefix without retaining row values.
    #[must_use]
    pub fn finish(self) -> AuthorizedProjectedRowAdmissionV1 {
        self.state.finish()
    }
}

/// Resolves non-optional per-entity row authorities and a
/// [`ViewConstructionToken`] for one authorized application query (`ADR-0428`
/// decisions 1 and 2).
#[doc(hidden)]
pub fn resolve_query_row_authorities(
    authorization: &AuthorizedApplicationQuery,
    bundle: &ContractBundle,
) -> Result<(PlanRowAuthoritiesV1, ViewConstructionToken), QueryRowPolicyContextErrorV1> {
    if authorization.target().lineage() != bundle.lineage()
        || authorization.target().version() != bundle.contract_version()
        || authorization.target().bundle_hash() != bundle.bundle_hash()
    {
        return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    let entities = authorization
        .target()
        .accesses()
        .iter()
        .map(|access| access.entity_type_id())
        .collect::<BTreeSet<_>>();
    let authorities = resolve_entity_authorities(
        authorization.internal_row_policy_authority(),
        bundle,
        entities,
        false,
    )?;
    Ok((
        PlanRowAuthoritiesV1 {
            bundle: Some(bundle.bundle_hash()),
            authority: authorization.internal_row_policy_authority().cloned(),
            authorities,
            lineage: None,
            ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
        },
        ViewConstructionToken::mint(),
    ))
}

/// Resolves non-optional per-entity row authorities and a
/// [`ViewConstructionToken`] for one authorized vector state inspection.
#[doc(hidden)]
pub fn resolve_vector_inspection_row_authorities(
    authorization: &AuthorizedOperation,
    bundle: &ContractBundle,
    entity: EntityTypeId,
) -> Result<(PlanRowAuthoritiesV1, ViewConstructionToken), QueryRowPolicyContextErrorV1> {
    let requirement = authorization
        .request()
        .vector_inspection_requirement()
        .ok_or(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority)?;
    if requirement.lineage != bundle.lineage() || requirement.entity_type_id != entity {
        return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    let authorities = resolve_entity_authorities(
        authorization.internal_row_policy_authority(),
        bundle,
        [entity],
        true,
    )?;
    Ok((
        PlanRowAuthoritiesV1 {
            bundle: Some(bundle.bundle_hash()),
            authority: authorization.internal_row_policy_authority().cloned(),
            authorities,
            lineage: None,
            ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
        },
        ViewConstructionToken::mint(),
    ))
}

/// Resolves the bound read authority for one authorized application export
/// (`ADR-0428` decisions 1 and 4).
#[doc(hidden)]
pub fn resolve_application_export_authority(
    authorization: &AuthorizedApplicationExportV1,
    bundle: &ContractBundle,
) -> Result<ApplicationExportReadAuthorityV1, QueryRowPolicyContextErrorV1> {
    if authorization.request().selection().lineage() != bundle.lineage() {
        return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    if authorization.request().selection().scope()
        == riffdb_types::CapabilityApplicationExportScopeV1::WholeApplication
    {
        if authorization.internal_row_policy_authority().is_some() {
            return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
        }
        return Ok(ApplicationExportReadAuthorityV1::WholeApplication(
            AdministrativeReadAuthorityV1::mint(),
        ));
    }
    let authority = authorization
        .internal_row_policy_authority()
        .ok_or(QueryRowPolicyContextErrorV1::MissingReadBinding)?;
    let entities = bundle
        .schema()
        .entities()
        .iter()
        .map(|entity| entity.id())
        .collect::<BTreeSet<_>>();
    let authorities = resolve_entity_authorities(Some(authority), bundle, entities, true)?;
    Ok(ApplicationExportReadAuthorityV1::PolicyScoped(Box::new(
        PolicyScopedView::new(
            PlanRowAuthoritiesV1 {
                bundle: Some(bundle.bundle_hash()),
                authority: Some(authority.clone()),
                authorities,
                lineage: None,
                ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
            },
            ViewConstructionToken::mint(),
        ),
    )))
}

/// Resolves non-optional per-entity row authorities and a
/// [`ViewConstructionToken`] for contextual hydration.
#[doc(hidden)]
pub fn resolve_contextual_row_authorities(
    authorization: &AuthorizedOperation,
    bundle: &ContractBundle,
    entities: &[EntityTypeId],
) -> Result<(PlanRowAuthoritiesV1, ViewConstructionToken), QueryRowPolicyContextErrorV1> {
    let target = authorization
        .request()
        .contextual_subscription_target()
        .ok_or(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority)?;
    if target.lineage() != bundle.lineage()
        || target.version() != bundle.contract_version()
        || target.bundle_hash() != bundle.bundle_hash()
        || entities.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    let authorities = resolve_entity_authorities(
        authorization.internal_row_policy_authority(),
        bundle,
        entities.iter().copied(),
        false,
    )?;
    Ok((
        PlanRowAuthoritiesV1 {
            bundle: Some(bundle.bundle_hash()),
            authority: authorization.internal_row_policy_authority().cloned(),
            authorities,
            lineage: None,
            ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
        },
        ViewConstructionToken::mint(),
    ))
}

/// Resolves non-optional per-entity row authorities and a
/// [`ViewConstructionToken`] for durable event-consumer delivery and
/// contextual reactions.
#[doc(hidden)]
pub fn resolve_event_row_authorities(
    authorization: &AuthorizedOperation,
    bundle: &ContractBundle,
    entities: &[EntityTypeId],
) -> Result<(PlanRowAuthoritiesV1, ViewConstructionToken), QueryRowPolicyContextErrorV1> {
    let target = authorization
        .request()
        .event_delivery_target()
        .ok_or(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority)?;
    if target.lineage() != bundle.lineage()
        || target.version() != bundle.contract_version()
        || target.bundle_hash() != bundle.bundle_hash()
        || entities.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    let authorities = resolve_event_entity_authorities(
        authorization.internal_row_policy_authority(),
        bundle,
        entities,
    )?;
    Ok((
        PlanRowAuthoritiesV1 {
            bundle: Some(bundle.bundle_hash()),
            authority: authorization.internal_row_policy_authority().cloned(),
            authorities,
            lineage: None,
            ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
        },
        ViewConstructionToken::mint(),
    ))
}

/// Resolves non-optional per-entity row authorities and a
/// [`ViewConstructionToken`] for bounded event replay or tail.
#[doc(hidden)]
pub fn resolve_event_replay_row_authorities(
    authorization: &AuthorizedOperation,
    bundle: &ContractBundle,
    entities: &[EntityTypeId],
) -> Result<(PlanRowAuthoritiesV1, ViewConstructionToken), QueryRowPolicyContextErrorV1> {
    let (lineage, version) = authorization
        .request()
        .event_replay_contract()
        .ok_or(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority)?;
    if lineage != bundle.lineage()
        || version != bundle.contract_version()
        || entities.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    let authorities = resolve_event_entity_authorities(
        authorization.internal_row_policy_authority(),
        bundle,
        entities,
    )?;
    Ok((
        PlanRowAuthoritiesV1 {
            bundle: Some(bundle.bundle_hash()),
            authority: authorization.internal_row_policy_authority().cloned(),
            authorities,
            lineage: None,
            ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
        },
        ViewConstructionToken::mint(),
    ))
}

/// Resolves non-optional command row-policy authorities and a
/// [`ViewConstructionToken`] for command execution and observation.
#[doc(hidden)]
pub fn resolve_command_row_authorities(
    authorization: &AuthorizedCommandExecution,
    bundle: &ContractBundle,
) -> Result<(CommandRowAuthoritiesV1, ViewConstructionToken), CommandRowPolicyContextErrorV1> {
    let Some(authority) = authorization.internal_row_policy_authority() else {
        return Ok((
            CommandRowAuthoritiesV1::Unprotected(UnprotectedRowAuthorityProofV1::mint()),
            ViewConstructionToken::mint(),
        ));
    };
    if authorization.lineage() != bundle.lineage()
        || authorization.version() != bundle.contract_version()
    {
        return Err(CommandRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
    }
    let mut policies = BTreeMap::new();
    for binding in authority
        .internal_grant()
        .bindings()
        .iter()
        .filter(|binding| binding.lineage() == bundle.lineage())
    {
        let policy = bundle
            .row_policies()
            .policies()
            .iter()
            .find(|policy| {
                policy.name() == binding.policy_name().as_str()
                    && policy.entity() == binding.entity_type()
            })
            .cloned()
            .ok_or(CommandRowPolicyContextErrorV1::StaleOrInconsistentAuthority)?;
        let relationships = relationship_plans(bundle, &policy)
            .map_err(|_| CommandRowPolicyContextErrorV1::InvalidRelationshipPlan)?;
        let entity_schema = bundle
            .schema()
            .entity(binding.entity_type())
            .ok_or(CommandRowPolicyContextErrorV1::InvalidRelationshipPlan)?;
        if policies
            .insert(
                binding.entity_type(),
                AuthorizedEntityPolicyV1 {
                    policy,
                    relationships,
                    primary_key_fields: entity_schema.primary_key_fields().to_vec(),
                    primary_key: entity_schema.primary_key().clone(),
                },
            )
            .is_some()
        {
            return Err(CommandRowPolicyContextErrorV1::StaleOrInconsistentAuthority);
        }
    }
    Ok((
        CommandRowAuthoritiesV1::Protected(Box::new(AuthorizedCommandRowPolicyContextV1::new(
            authority.clone(),
            policies,
        ))),
        ViewConstructionToken::mint(),
    ))
}

/// Resolves administrative whole-database read authority for non-row-policy
/// administrative operations (`ADR-0428` decision 1).
///
/// Fails closed if the capability carries any row-policy grant.
#[doc(hidden)]
pub fn resolve_administrative_read_authority(
    authorization: &AuthorizedOperation,
) -> Result<AdministrativeReadAuthorityV1, QueryRowPolicyContextErrorV1> {
    if authorization.internal_row_policy_authority().is_some()
        || !matches!(
            crate::row_policy_operation_class(authorization.operation()),
            crate::RowPolicyOperationClassV1::RefusedWithRowPolicyGrant
                | crate::RowPolicyOperationClassV1::Administrative
        )
    {
        return Err(QueryRowPolicyContextErrorV1::MissingReadBinding);
    }
    Ok(AdministrativeReadAuthorityV1::mint())
}

fn resolve_event_entity_authorities(
    authority: Option<&AuthorizedRowPolicyAuthority>,
    bundle: &ContractBundle,
    entities: &[EntityTypeId],
) -> Result<BTreeMap<EntityTypeId, RowAuthorityV1>, QueryRowPolicyContextErrorV1> {
    let mut all_entities = entities.iter().copied().collect::<BTreeSet<_>>();
    if let Some(authority) = authority {
        for binding in authority.internal_grant().bindings() {
            let entity = binding.entity_type();
            if binding.lineage() == bundle.lineage()
                && binding
                    .operations()
                    .contains(&CapabilityRowPolicyOperationV1::Read)
                && bundle.schema().events().iter().any(|event| {
                    event
                        .policy_anchor()
                        .is_some_and(|anchor| anchor.source_entity() == entity)
                })
            {
                all_entities.insert(entity);
            }
        }
    } else {
        // For an unrestricted non-row-policy caller, every event anchor entity
        // in the bundle is resolved as Unprotected so partition scans over
        // neighbouring events do not fail closed on an unlisted anchor entity.
        for event in bundle.schema().events() {
            if let Some(anchor) = event.policy_anchor() {
                all_entities.insert(anchor.source_entity());
            }
        }
    }
    resolve_entity_authorities(authority, bundle, all_entities, false)
}

fn resolve_entity_authorities(
    authority: Option<&AuthorizedRowPolicyAuthority>,
    bundle: &ContractBundle,
    entities: impl IntoIterator<Item = EntityTypeId>,
    require_grant_for_protected: bool,
) -> Result<BTreeMap<EntityTypeId, RowAuthorityV1>, QueryRowPolicyContextErrorV1> {
    let mut resolved = BTreeMap::new();
    for entity in entities {
        let protected = bundle
            .row_policies()
            .policies()
            .iter()
            .any(|policy| policy.entity() == entity);
        let Some(authority) = authority else {
            if require_grant_for_protected && protected {
                return Err(QueryRowPolicyContextErrorV1::MissingReadBinding);
            }
            resolved.insert(
                entity,
                RowAuthorityV1::Unprotected(UnprotectedRowAuthorityProofV1::mint()),
            );
            continue;
        };
        let binding = authority
            .internal_grant()
            .bindings()
            .iter()
            .find(|binding| {
                binding.lineage() == bundle.lineage() && binding.entity_type() == entity
            });
        let Some(binding) = binding else {
            if protected {
                return Err(QueryRowPolicyContextErrorV1::MissingReadBinding);
            }
            resolved.insert(
                entity,
                RowAuthorityV1::Unprotected(UnprotectedRowAuthorityProofV1::mint()),
            );
            continue;
        };
        if !binding
            .operations()
            .contains(&CapabilityRowPolicyOperationV1::Read)
        {
            return Err(QueryRowPolicyContextErrorV1::MissingReadBinding);
        }
        let policy = bundle
            .row_policies()
            .policies()
            .iter()
            .find(|policy| {
                policy.name() == binding.policy_name().as_str() && policy.entity() == entity
            })
            .cloned()
            .ok_or(QueryRowPolicyContextErrorV1::StaleOrInconsistentAuthority)?;
        let relationships = relationship_plans(bundle, &policy)
            .map_err(|_| QueryRowPolicyContextErrorV1::InvalidRelationshipPlan)?;
        let entity_schema = bundle
            .schema()
            .entity(entity)
            .ok_or(QueryRowPolicyContextErrorV1::InvalidRelationshipPlan)?;
        resolved.insert(
            entity,
            RowAuthorityV1::Policy(Box::new(AuthorizedEntityRowPolicyV1 {
                entity,
                policy: AuthorizedEntityPolicyV1 {
                    policy,
                    relationships,
                    primary_key_fields: entity_schema.primary_key_fields().to_vec(),
                    primary_key: entity_schema.primary_key().clone(),
                },
                principal: authority.internal_principal().clone(),
            })),
        );
    }
    Ok(resolved)
}

riffdb_types::inspect_owned_capacity_struct_v1!(AuthorizedEntityRowPolicyV1 {
    owned: [policy, principal],
    inline: [entity]
});

impl riffdb_types::InspectOwnedCapacityV1 for RowAuthorityV1 {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1<'_>,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        match self {
            Self::Policy(policy) => policy.inspect_owned_capacity(inspection),
            Self::Unprotected(_) => Ok(()),
        }
    }
}

riffdb_types::inspect_owned_capacity_struct_v1!(PlanRowAuthoritiesV1 {
    owned: [bundle, authority, authorities, lineage],
    inline: [],
    lifecycle: ownership_lifecycle
});

impl riffdb_types::InspectOwnedCapacityV1 for PolicyScopedView {
    fn allocation_lifecycle(&self) -> Option<&OwnedCapacityLifecycleV1> {
        self.authorities.allocation_lifecycle()
    }

    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1<'_>,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        self.authorities.inspect_owned_capacity(inspection)
    }
}

#[cfg(test)]
mod row_authority_tests {
    use super::*;
    use riffdb_types::{
        ActorId, ActorKind, Audience, CapabilityPrincipalFactsV1, DatabaseId, EntityKeyBuilder,
        Environment, FieldId, TenantScope, Timestamp, encode_canonical_record,
    };

    fn test_principal() -> PrincipalFactBindingV1 {
        PrincipalFactBindingV1::new(
            CapabilityId::from_unix_milliseconds_and_random(1, [5; 10]).unwrap(),
            NonZeroU64::MIN,
            DatabaseId::from_unix_milliseconds_and_random(1, [1; 10]).unwrap(),
            Environment::new("test").unwrap(),
            ActorId::new("reader").unwrap(),
            ActorKind::Human,
            vec![Audience::new("test").unwrap()],
            TenantScope::Global,
            Timestamp::new(1, 0).unwrap(),
            Timestamp::new(100, 0).unwrap(),
            CapabilityPrincipalFactsV1::empty(),
        )
        .unwrap()
    }

    fn key(entity: EntityTypeId, value: u64) -> EntityKey {
        let mut key = EntityKeyBuilder::new(entity);
        key.push_u64(value).unwrap();
        key.finish().unwrap()
    }

    fn unprotected_view(entity: EntityTypeId) -> PolicyScopedView {
        PolicyScopedView::new(
            PlanRowAuthoritiesV1 {
                bundle: None,
                authority: None,
                authorities: BTreeMap::from([(
                    entity,
                    RowAuthorityV1::Unprotected(UnprotectedRowAuthorityProofV1::mint()),
                )]),
                lineage: None,
                ownership_lifecycle: OwnedCapacityLifecycleV1::default(),
            },
            ViewConstructionToken::mint(),
        )
    }

    // req: OQ-040, PRJ-004
    #[test]
    fn provider_policy_work_bound_covers_large_row_encoding_and_preserves_decision() {
        let inspection_budget = riffdb_types::exact_provider_budget_v1::ProviderBudget::new();
        let mut inspection_work = inspection_budget
            .reserve(riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
            .unwrap();
        let entity = EntityTypeId::first();
        let view = unprotected_view(entity);
        let row = CanonicalRecord::new(vec![(
            FieldId::first(),
            CanonicalValue::string("x".repeat(262144)).unwrap(),
        )])
        .unwrap();
        let bound = view
            .provider_work_bound_v1(entity, &row, inspection_work.inspection_scope().unwrap())
            .unwrap();
        let encoded = encode_canonical_record(&row).unwrap();
        let report = riffdb_types::OwnedCapacityInspectionV1::preview(
            &row,
            inspection_work.inspection_scope().unwrap(),
        )
        .unwrap();
        assert!(bound > report.unshared_bytes() + (encoded.capacity() * 2) as u64);
        assert_eq!(
            view.decide_row_read::<(), _>(entity, &row, |_| Ok(false)),
            Ok(RowPolicyVerdictV1::Allow)
        );
        assert!(bound < riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES);
    }

    // req: VEC-007
    #[test]
    fn owned_sorted_admission_preserves_exact_coverage_and_absent_row_denial() {
        let entity = EntityTypeId::new(1).unwrap();
        let view = unprotected_view(entity);
        let keys = (0..32)
            .map(|value| key(entity, value))
            .collect::<BTreeSet<_>>();
        let observations = keys
            .iter()
            .enumerate()
            .map(|(position, key)| {
                if position % 2 == 0 {
                    ProjectedPolicyCandidateObservationV1::current(
                        key.clone(),
                        CanonicalRecord::new(vec![]).unwrap(),
                        vec![],
                    )
                } else {
                    ProjectedPolicyCandidateObservationV1::missing(key.clone())
                }
            })
            .collect();
        let proof = view
            .authorize_projected_candidates(entity, observations)
            .unwrap();
        assert!(proof.covers(entity, &keys));
        assert!(!proof.covers(EntityTypeId::new(2).unwrap(), &keys));
        for (position, key) in keys.iter().enumerate() {
            assert_eq!(proof.admits(key), position % 2 == 0);
        }
        let missing = key(entity, 100);
        assert!(!proof.admits(&missing));
        let mut different = keys.clone();
        different.pop_first();
        assert!(!proof.covers(entity, &different));
        different.insert(missing);
        assert!(!proof.covers(entity, &different));
        let _ = test_principal();
    }

    // req: VEC-007
    #[test]
    fn owned_admission_rejects_duplicate_reversed_and_wrong_entity_candidates() {
        let entity = EntityTypeId::new(1).unwrap();
        let view = unprotected_view(entity);
        let first = key(entity, 1);
        let second = key(entity, 2);
        for keys in [
            vec![first.clone(), first],
            vec![second, key(entity, 1)],
            vec![key(EntityTypeId::new(2).unwrap(), 1)],
        ] {
            let observations = keys
                .into_iter()
                .map(ProjectedPolicyCandidateObservationV1::missing)
                .collect();
            assert_eq!(
                view.authorize_projected_candidates(entity, observations)
                    .unwrap_err(),
                QueryRowPolicyContextErrorV1::InvalidProjectedCandidateSet
            );
        }
    }

    // req: RAP-006, RAP-017
    #[test]
    fn administrative_read_authority_rejects_policy_scoped_and_discovery_operations() {
        use crate::decision::{CheckedCapabilityValidity, CurrentAuthorizationIdentity};
        use crate::{Obligations, OperationRequest, OutputClassification};
        use riffdb_types::{
            CommitSequence, ContractLineage, ContractVersion, ProjectionId, TenantScope,
        };

        let database_id = DatabaseId::from_unix_milliseconds_and_random(1, [0x41; 10]).unwrap();
        let environment = Environment::new("test").unwrap();
        let obligations = Obligations::new(
            TenantScope::Global,
            None,
            None,
            None,
            None,
            None,
            OutputClassification::PublicMetadata,
        );
        let identity = CurrentAuthorizationIdentity::new(
            CapabilityId::from_unix_milliseconds_and_random(1, [0x42; 10]).unwrap(),
            NonZeroU64::MIN,
            ActorId::new("admin").unwrap(),
            ActorKind::Human,
            CheckedCapabilityValidity::new(
                Timestamp::new(0, 0).unwrap(),
                Timestamp::new(1_000, 0).unwrap(),
            ),
            None,
            true,
        );
        let allowed = AuthorizedOperation::new(
            database_id,
            environment.clone(),
            OperationRequest::get_commit(CommitSequence::new(1).unwrap()),
            obligations.clone(),
            identity.clone(),
        );
        assert!(resolve_administrative_read_authority(&allowed).is_ok());

        for disallowed in [
            OperationRequest::get_health(),
            OperationRequest::get_active_contract(),
            OperationRequest::get_projection_status(
                ContractLineage::new("test.lineage").unwrap(),
                ContractVersion::new(1).unwrap(),
                ProjectionId::new(1).unwrap(),
            ),
        ] {
            let authorization = AuthorizedOperation::new(
                database_id,
                environment.clone(),
                disallowed,
                obligations.clone(),
                identity.clone(),
            );
            assert_eq!(
                resolve_administrative_read_authority(&authorization).unwrap_err(),
                QueryRowPolicyContextErrorV1::MissingReadBinding
            );
        }
    }
}
