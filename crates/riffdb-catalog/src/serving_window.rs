//! Bounded active lineage serving window (`CatalogServingWindowV1`, `[v_floor ..= v_active]`).

use std::fmt;

use riffdb_contract_ir::contract_transition_preserves_serving_floor;
pub(crate) use riffdb_contract_ir::{
    entity_key_layout_compatible, index_cover_superset_compatible, index_key_layout_compatible,
};
use riffdb_storage_api::{QueryModuleRepository, ReactiveModuleRepository};
use riffdb_types::{
    ContractBundleHash, ContractLineage, ContractVersion, QueryModuleHash, ReactiveModuleHash,
};

use crate::{
    CatalogError, CatalogErrorKind, ValidatedContractBundle, ValidatedQueryModule,
    ValidatedReactiveModule,
};

pub use riffdb_storage_api::MAX_ACTIVE_SERVING_VERSIONS;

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
    lineage_bundles: Vec<ValidatedContractBundle>,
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
        let lineage_bundles = members
            .iter()
            .map(|member| member.bundle().clone())
            .collect();
        Ok(Self {
            lineage,
            floor_version,
            active_version,
            members,
            lineage_bundles,
        })
    }

    /// Attaches the complete installed lineage bundles (genesis through active)
    /// so query modules compiled with complete-lineage presence proofs decode
    /// across schema evolution.
    #[must_use]
    pub fn with_lineage_bundles(mut self, lineage_bundles: Vec<ValidatedContractBundle>) -> Self {
        if !lineage_bundles.is_empty() {
            self.lineage_bundles = lineage_bundles;
        }
        self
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
        let validated = ValidatedQueryModule::from_stored_with_lineage(
            &stored,
            member.bundle(),
            &self.lineage_bundles,
        )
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
                ValidatedQueryModule::from_stored_with_lineage(
                    &stored_query,
                    member.bundle(),
                    &self.lineage_bundles,
                )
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
    contract_transition_preserves_serving_floor(parent.bundle(), candidate.bundle(), None)
}
