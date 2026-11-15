//! Bounded active lineage serving window (`CatalogServingWindowV1`, `[v_floor ..= v_active]`).

use std::fmt;

use riffdb_contract_ir::{AggregateKeyPlan, EntitySchema, EventPartitionSchema, KeySchema};
use riffdb_storage_api::{QueryModuleRepository, ReactiveModuleRepository};
use riffdb_types::{
    ContractBundleHash, ContractLineage, ContractVersion, QueryModuleHash, ReactiveModuleHash,
};

use crate::{
    CatalogError, CatalogErrorKind, ValidatedContractBundle, ValidatedQueryModule,
    ValidatedReactiveModule,
};

/// Maximum consecutive active lineage versions retained in a serving window.
pub const MAX_ACTIVE_SERVING_VERSIONS: usize = 8;

/// One validated contract version member and its pinned query/reactive artifacts
/// within [`CatalogServingWindowV1`].
#[derive(Clone)]
pub struct ServingVersionMemberV1 {
    bundle: ValidatedContractBundle,
    query_module: Option<ValidatedQueryModule>,
    reactive_modules: Vec<ValidatedReactiveModule>,
}

impl ServingVersionMemberV1 {
    /// Constructs one serving-window member after verifying pinned module ownership.
    pub fn new(
        bundle: ValidatedContractBundle,
        query_module: Option<ValidatedQueryModule>,
        reactive_modules: Vec<ValidatedReactiveModule>,
    ) -> Result<Self, CatalogError> {
        if let Some(module) = query_module.as_ref() {
            let inner = module.module();
            if inner.contract_lineage() != bundle.lineage()
                || inner.contract_version() != bundle.contract_version()
                || inner.contract_hash() != bundle.bundle_hash()
            {
                return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
            }
        }
        for reactive in &reactive_modules {
            let plan = reactive.plan();
            if plan.contract_lineage() != bundle.lineage()
                || plan.contract_version() != bundle.contract_version()
                || plan.contract_hash() != bundle.bundle_hash()
            {
                return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
            }
        }
        Ok(Self {
            bundle,
            query_module,
            reactive_modules,
        })
    }

    /// Checked contract bundle for this serving version.
    #[must_use]
    pub const fn bundle(&self) -> &ValidatedContractBundle {
        &self.bundle
    }

    /// Application contract version.
    #[must_use]
    pub fn contract_version(&self) -> ContractVersion {
        self.bundle.contract_version()
    }

    /// Canonical bundle hash.
    #[must_use]
    pub fn bundle_hash(&self) -> ContractBundleHash {
        self.bundle.bundle_hash()
    }

    /// Active query module pinned to this exact contract version, when published.
    #[must_use]
    pub const fn query_module(&self) -> Option<&ValidatedQueryModule> {
        self.query_module.as_ref()
    }

    /// Verified reactive modules pinned to this exact contract version.
    #[must_use]
    pub fn reactive_modules(&self) -> &[ValidatedReactiveModule] {
        &self.reactive_modules
    }
}

impl fmt::Debug for ServingVersionMemberV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServingVersionMemberV1")
            .field("contract_version", &self.contract_version())
            .field("bundle", &"[CHECKED]")
            .field("has_query_module", &self.query_module.is_some())
            .field("reactive_module_count", &self.reactive_modules.len())
            .finish()
    }
}

/// Bounded consecutive active lineage serving window `[v_floor ..= v_active]`.
#[derive(Clone)]
pub struct CatalogServingWindowV1 {
    lineage: ContractLineage,
    floor_version: ContractVersion,
    active_version: ContractVersion,
    members: Vec<ServingVersionMemberV1>,
}

impl CatalogServingWindowV1 {
    /// Constructs a checked serving window of `1..=MAX_ACTIVE_SERVING_VERSIONS`
    /// consecutive lineage members in ascending version order.
    pub fn new(members: Vec<ServingVersionMemberV1>) -> Result<Self, CatalogError> {
        if members.is_empty() || members.len() > MAX_ACTIVE_SERVING_VERSIONS {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        }
        let lineage = members[0].bundle().lineage().clone();
        for member in &members {
            if member.bundle().lineage() != &lineage {
                return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
            }
        }
        for pair in members.windows(2) {
            let parent = pair[0].bundle();
            let candidate = pair[1].bundle();
            if !transition_preserves_serving_floor(parent, candidate) {
                return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
            }
        }
        let floor_version = members[0].contract_version();
        let active_version = members[members.len() - 1].contract_version();
        Ok(Self {
            lineage,
            floor_version,
            active_version,
            members,
        })
    }

    /// Lineage shared by every serving-window member.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Lowest admitted contract version in the serving window (`v_floor`).
    #[must_use]
    pub const fn floor_version(&self) -> ContractVersion {
        self.floor_version
    }

    /// Highest admitted contract version in the serving window (`v_active`).
    #[must_use]
    pub const fn active_version(&self) -> ContractVersion {
        self.active_version
    }

    /// Number of retained versions in `[v_floor ..= v_active]`.
    #[must_use]
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Always false; a checked serving window retains at least `v_active`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Consecutive serving-window members in ascending contract-version order.
    #[must_use]
    pub fn members(&self) -> &[ServingVersionMemberV1] {
        &self.members
    }

    /// Terminal active serving-window member (`v_active`).
    #[must_use]
    pub fn active_member(&self) -> &ServingVersionMemberV1 {
        &self.members[self.members.len() - 1]
    }

    /// Looks up a serving-window member by `ContractVersion`.
    #[must_use]
    pub fn member_for_version(&self, version: ContractVersion) -> Option<&ServingVersionMemberV1> {
        let index = self
            .members
            .binary_search_by_key(&version, ServingVersionMemberV1::contract_version)
            .ok()?;
        self.members.get(index)
    }

    /// Looks up a serving-window member by exact `(ContractVersion, ContractBundleHash)`.
    #[must_use]
    pub fn member_for_exact(
        &self,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    ) -> Option<&ServingVersionMemberV1> {
        self.member_for_version(version)
            .filter(|member| member.bundle_hash() == bundle_hash)
    }

    /// Looks up a pinned active query module across `[v_floor ..= v_active]`.
    #[must_use]
    pub fn member_for_query_module(
        &self,
        module_hash: QueryModuleHash,
    ) -> Option<(&ServingVersionMemberV1, &ValidatedQueryModule)> {
        self.members.iter().find_map(|member| {
            let module = member.query_module()?;
            (module.identity() == module_hash).then_some((member, module))
        })
    }

    /// Resolves a stored query module hash when its owning contract bundle lies
    /// within `[v_floor ..= v_active]`.
    pub fn resolve_query_module_in_window<Q: QueryModuleRepository>(
        &self,
        query_repo: &Q,
        module_hash: QueryModuleHash,
    ) -> Result<Option<(ValidatedContractBundle, ValidatedQueryModule)>, CatalogError> {
        if let Some((member, module)) = self.member_for_query_module(module_hash) {
            return Ok(Some((member.bundle().clone(), module.clone())));
        }
        let Some(stored) = query_repo.read_query_module(module_hash)? else {
            return Ok(None);
        };
        if stored.contract_lineage() != &self.lineage {
            return Ok(None);
        }
        let Some(member) =
            self.member_for_exact(stored.contract_version(), stored.contract_bundle_hash())
        else {
            return Ok(None);
        };
        let validated = ValidatedQueryModule::from_stored(&stored, member.bundle())
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
        Ok(Some((member.bundle().clone(), validated)))
    }

    /// Resolves a stored reactive module hash when its owning contract bundle lies
    /// within `[v_floor ..= v_active]`.
    pub fn resolve_reactive_module_in_window<
        Q: QueryModuleRepository,
        R: ReactiveModuleRepository,
    >(
        &self,
        query_repo: &Q,
        reactive_repo: &R,
        module_hash: ReactiveModuleHash,
    ) -> Result<Option<(ValidatedContractBundle, ValidatedReactiveModule)>, CatalogError> {
        for member in &self.members {
            if let Some(reactive) = member
                .reactive_modules()
                .iter()
                .find(|candidate| candidate.identity() == module_hash)
            {
                return Ok(Some((member.bundle().clone(), reactive.clone())));
            }
        }
        let Some(stored) = reactive_repo.read_reactive_module(module_hash)? else {
            return Ok(None);
        };
        if stored.contract_lineage() != &self.lineage {
            return Ok(None);
        }
        let Some(member) =
            self.member_for_exact(stored.contract_version(), stored.contract_bundle_hash())
        else {
            return Ok(None);
        };
        let mut dependencies = Vec::with_capacity(stored.query_module_hashes().len());
        for dependency in stored.query_module_hashes() {
            let stored_query = query_repo
                .read_query_module(*dependency)?
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
            dependencies.push(
                ValidatedQueryModule::from_stored(&stored_query, member.bundle())
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?,
            );
        }
        let validated =
            ValidatedReactiveModule::from_stored(&stored, member.bundle(), &dependencies)
                .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
        Ok(Some((member.bundle().clone(), validated)))
    }
}

impl fmt::Debug for CatalogServingWindowV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogServingWindowV1")
            .field("lineage", &"[REDACTED]")
            .field("floor_version", &self.floor_version)
            .field("active_version", &self.active_version)
            .field("member_count", &self.members.len())
            .finish()
    }
}

/// Returns true when advancing `parent -> candidate` preserves `v_floor` across
/// `Compatible`, `RequiresExplicitVersion`, Gate A additive migrations, and Gate B
/// symbolic renames preserving numeric `StableIdentity`, and false on destructive
/// Gate B/C steps (`retire`, `replace`, variant-collapsing `map enum`, `rekey`,
/// `repartition`, or `conflict` domain change).
#[must_use]
pub fn transition_preserves_serving_floor(
    parent: &ValidatedContractBundle,
    candidate: &ValidatedContractBundle,
) -> bool {
    let Some(parent_ref) = candidate.bundle().parent() else {
        return false;
    };
    if parent.lineage() != candidate.lineage()
        || parent_ref.contract_version() != parent.contract_version()
        || parent_ref.bundle_hash() != parent.bundle_hash()
        || candidate.contract_version() <= parent.contract_version()
    {
        return false;
    }

    let parent_schema = parent.bundle().schema();
    let candidate_schema = candidate.bundle().schema();

    // Every existing enum and enum variant ID must remain present (no retire or
    // variant-collapsing `map enum`; pure Gate B symbolic renames preserve IDs).
    for old_enum in parent_schema.enums() {
        let Some(next_enum) = candidate_schema.enumeration(old_enum.id()) else {
            return false;
        };
        for old_variant in old_enum.variants() {
            if !next_enum
                .variants()
                .iter()
                .any(|variant| variant.id() == old_variant.id())
            {
                return false;
            }
        }
    }

    // Every existing entity, its primary-key layout, its aggregate ownership,
    // and every existing field ID + ValueType must remain intact.
    for old_entity in parent_schema.entities() {
        let Some(next_entity) = candidate_schema.entity(old_entity.id()) else {
            return false;
        };
        if !entity_key_layout_compatible(old_entity, next_entity) {
            return false;
        }
        if parent_schema
            .aggregate_for_entity(old_entity.id())
            .map(riffdb_contract_ir::AggregateSchema::id)
            != candidate_schema
                .aggregate_for_entity(old_entity.id())
                .map(riffdb_contract_ir::AggregateSchema::id)
        {
            return false;
        }
        for old_field in old_entity.record().fields() {
            let Some(next_field) = next_entity.record().field(old_field.id()) else {
                return false;
            };
            if old_field.value_type() != next_field.value_type() {
                return false;
            }
        }
    }

    // Every existing aggregate must preserve root, existing children, partition
    // derivation, and conflict derivation (no repartition or conflict change).
    for old_aggregate in parent_schema.aggregates() {
        let Some(next_aggregate) = candidate_schema.aggregate(old_aggregate.id()) else {
            return false;
        };
        if old_aggregate.root() != next_aggregate.root()
            || old_aggregate
                .children()
                .iter()
                .any(|child| !next_aggregate.children().contains(child))
            || !aggregate_keys_compatible(old_aggregate.keys(), next_aggregate.keys())
        {
            return false;
        }
    }

    // Every existing event and payload field ID + ValueType must remain intact.
    for old_event in parent_schema.events() {
        let Some(next_event) = candidate_schema.event(old_event.id()) else {
            return false;
        };
        if !event_partition_compatible(old_event.partition(), next_event.partition()) {
            return false;
        }
        for old_field in old_event.payload().fields() {
            let Some(next_field) = next_event.payload().field(old_field.id()) else {
                return false;
            };
            if old_field.value_type() != next_field.value_type() {
                return false;
            }
        }
    }

    // Every existing application command and declared outcome ID + field types
    // must remain intact (no retired command/outcome or incompatible input/outcome).
    for old_command in parent.bundle().commands() {
        if old_command.is_reimport() {
            continue;
        }
        let Some(next_command) = candidate.bundle().command(old_command.command_id()) else {
            return false;
        };
        if next_command.is_reimport()
            || old_command.idempotency_input() != next_command.idempotency_input()
            || old_command.success_outcome() != next_command.success_outcome()
        {
            return false;
        }
        for old_input in old_command.input().record().fields() {
            let Some(next_input) = next_command.input().record().field(old_input.id()) else {
                return false;
            };
            if old_input.value_type() != next_input.value_type() {
                return false;
            }
        }
        for old_outcome in old_command.outcomes() {
            let Some(next_outcome) = next_command
                .outcomes()
                .iter()
                .find(|outcome| outcome.id() == old_outcome.id())
            else {
                return false;
            };
            for old_field in old_outcome.payload().fields() {
                let Some(next_field) = next_outcome.payload().field(old_field.id()) else {
                    return false;
                };
                if old_field.value_type() != next_field.value_type() {
                    return false;
                }
            }
        }
    }

    // Every existing projection ID and its group/measure layout must remain intact
    // (replacement projections allocate a new ID and retire the old ID -> false).
    let next_projections = candidate.bundle().projections();
    for old_projection in parent.bundle().projections() {
        let Some(next_projection) = next_projections
            .iter()
            .find(|projection| projection.projection_id() == old_projection.projection_id())
        else {
            return false;
        };
        let old_group = old_projection.group_schema();
        let next_group = next_projection.group_schema();
        if old_group.codec_version() != next_group.codec_version()
            || old_group.group_components().len() != next_group.group_components().len()
            || old_group
                .group_components()
                .iter()
                .zip(next_group.group_components())
                .any(|(left, right)| {
                    left.value_type() != right.value_type()
                        || left.maximum_framed_bytes() != right.maximum_framed_bytes()
                        || left
                            .enum_variants()
                            .iter()
                            .any(|variant| !right.enum_variants().contains(variant))
                })
        {
            return false;
        }
        for old_measure in old_group.measures().fields() {
            let Some(next_measure) = next_group.measures().field(old_measure.id()) else {
                return false;
            };
            if old_measure.value_type() != next_measure.value_type() {
                return false;
            }
        }
    }

    true
}

pub(crate) fn entity_key_layout_compatible(old: &EntitySchema, next: &EntitySchema) -> bool {
    old.primary_key_fields() == next.primary_key_fields()
        && key_schema_layout_compatible(old.primary_key(), next.primary_key())
}

pub(crate) fn key_schema_layout_compatible(old: &KeySchema, next: &KeySchema) -> bool {
    if old.purpose() != next.purpose()
        || old.codec_version() != next.codec_version()
        || old.maximum_encoded_bytes() != next.maximum_encoded_bytes()
        || old.components().len() != next.components().len()
    {
        return false;
    }
    for (left, right) in old.components().iter().zip(next.components()) {
        if left.value_type() != right.value_type()
            || left.codec() != right.codec()
            || left.maximum_payload_bytes() != right.maximum_payload_bytes()
            || left
                .enum_variants()
                .iter()
                .any(|variant| !right.enum_variants().contains(variant))
        {
            return false;
        }
    }
    match (old.entity_key_schema(), next.entity_key_schema()) {
        (None, None) => true,
        (Some(left), Some(right)) => key_schema_layout_compatible(left, right),
        _ => false,
    }
}

fn aggregate_keys_compatible(old: &AggregateKeyPlan, next: &AggregateKeyPlan) -> bool {
    key_schema_layout_compatible(old.partition_schema(), next.partition_schema())
        && key_schema_layout_compatible(old.conflict_schema(), next.conflict_schema())
        && old.expressions() == next.expressions()
        && old.partition_expression() == next.partition_expression()
        && old.conflict_expressions() == next.conflict_expressions()
}

fn event_partition_compatible(
    old: Option<&EventPartitionSchema>,
    next: Option<&EventPartitionSchema>,
) -> bool {
    match (old, next) {
        (None, None | Some(_)) => true,
        (Some(_), None) => false,
        (Some(left), Some(right)) => {
            left.fields() == right.fields()
                && key_schema_layout_compatible(left.key_schema(), right.key_schema())
        }
    }
}
