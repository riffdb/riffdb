//! Checked immutable bundles and exact executable-plan resolution.

mod capacity;
mod enum_names;
pub use enum_names::ContractEnumVariantNameTable;
#[cfg(test)]
mod capacity_tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use riffdb_contract_ir::{
    BUNDLE_FORMAT_VERSION_V1, BUNDLE_FORMAT_VERSION_V2, BUNDLE_FORMAT_VERSION_V3,
    BUNDLE_FORMAT_VERSION_V4, BUNDLE_FORMAT_VERSION_V5, BUNDLE_FORMAT_VERSION_V6,
    BUNDLE_FORMAT_VERSION_V7, BUNDLE_FORMAT_VERSION_V8, BUNDLE_FORMAT_VERSION_V9,
    BUNDLE_FORMAT_VERSION_V10, BUNDLE_FORMAT_VERSION_V11, BUNDLE_FORMAT_VERSION_V12,
    BUNDLE_FORMAT_VERSION_V13, BUNDLE_FORMAT_VERSION_V14, BUNDLE_FORMAT_VERSION_V15,
    BUNDLE_FORMAT_VERSION_V16, BUNDLE_FORMAT_VERSION_V17, BUNDLE_FORMAT_VERSION_V18,
    BUNDLE_FORMAT_VERSION_V19, BUNDLE_FORMAT_VERSION_V20, BUNDLE_FORMAT_VERSION_V21,
    BUNDLE_FORMAT_VERSION_V22, BUNDLE_FORMAT_VERSION_V23, BUNDLE_FORMAT_VERSION_V24,
    BUNDLE_FORMAT_VERSION_V25, BUNDLE_FORMAT_VERSION_V26, BUNDLE_FORMAT_VERSION_V27,
    BUNDLE_FORMAT_VERSION_V28, CommandPlan, ContractBundle, EXECUTABLE_IR_VERSION_V1,
    EXECUTABLE_IR_VERSION_V2, EXECUTABLE_IR_VERSION_V3, EXECUTABLE_IR_VERSION_V4,
    EXECUTABLE_IR_VERSION_V5, EXECUTABLE_IR_VERSION_V6, EXECUTABLE_IR_VERSION_V7,
    EXECUTABLE_IR_VERSION_V8, EXECUTABLE_IR_VERSION_V9, EXECUTABLE_IR_VERSION_V10,
    EXECUTABLE_IR_VERSION_V11, EXECUTABLE_IR_VERSION_V12, EXECUTABLE_IR_VERSION_V13,
    EXECUTABLE_IR_VERSION_V14, EXECUTABLE_IR_VERSION_V15, EXECUTABLE_IR_VERSION_V16,
    EXECUTABLE_IR_VERSION_V17, EXECUTABLE_IR_VERSION_V18, EXECUTABLE_IR_VERSION_V19,
    EXECUTABLE_IR_VERSION_V20, EXECUTABLE_IR_VERSION_V21, EXECUTABLE_IR_VERSION_V22,
    EXECUTABLE_IR_VERSION_V23, EXECUTABLE_IR_VERSION_V24, EXECUTABLE_IR_VERSION_V25,
    EXECUTABLE_IR_VERSION_V26, EXECUTABLE_IR_VERSION_V27, EXECUTABLE_IR_VERSION_V28,
    GRAMMAR_VERSION_V1, GRAMMAR_VERSION_V2, GRAMMAR_VERSION_V3, GRAMMAR_VERSION_V4,
    GRAMMAR_VERSION_V5, GRAMMAR_VERSION_V6, GRAMMAR_VERSION_V7, GRAMMAR_VERSION_V8,
    GRAMMAR_VERSION_V9, GRAMMAR_VERSION_V10, GRAMMAR_VERSION_V11, GRAMMAR_VERSION_V12,
    GRAMMAR_VERSION_V13, GRAMMAR_VERSION_V14, GRAMMAR_VERSION_V15, GRAMMAR_VERSION_V16,
    GRAMMAR_VERSION_V17, GRAMMAR_VERSION_V18, GRAMMAR_VERSION_V19, GRAMMAR_VERSION_V20,
    GRAMMAR_VERSION_V21, GRAMMAR_VERSION_V22, GRAMMAR_VERSION_V23, GRAMMAR_VERSION_V24,
    GRAMMAR_VERSION_V25, GRAMMAR_VERSION_V26, GRAMMAR_VERSION_V27, GRAMMAR_VERSION_V28,
    MCP_COMMAND_NAME_REGISTRY_VERSION_V2, McpCommandToolNameV2,
};
use riffdb_query_ir::{
    QueryAccessProgramV1, QueryEntityLineageRuleV1, QueryIndexLineageRuleV1,
    QueryLineageMaterializationV1, QueryWriterMaterializationV1,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, CatalogRepository, DurableKeySchemaBindingV1, ExecutablePlanRef,
    QueryModuleRepository, ReactiveModuleRepository, StoredContractBundleV1,
};
use riffdb_types::{
    CommandId, ContractBundleHash, ContractLineage, ContractVersion, PlanHash, ReactiveModuleHash,
};

use crate::lineage::{LineageMaterializationProof, RecordOwnerV1, WriterRelation};
use crate::{
    CatalogError, CatalogErrorKind, CatalogServingWindowV1, MAX_ACTIVE_SERVING_VERSIONS,
    ServingVersionMemberV1, ValidatedQueryModule, ValidatedReactiveModule,
    transition_preserves_serving_floor,
};

/// Shared enum display-name table for one published contract schema.
///
/// Built once when the validated bundle is decoded and shared for the lifetime
/// of that catalog publication (bounded by the catalog's existing caches).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ContractEnumVariantNames(
    riffdb_types::OwnedCapacitySharedV1<ContractEnumVariantNameTable>,
);
impl From<BTreeMap<(u32, u32), String>> for ContractEnumVariantNames {
    fn from(names: BTreeMap<(u32, u32), String>) -> Self {
        Self(riffdb_types::OwnedCapacitySharedV1::new(names.into()))
    }
}
impl std::ops::Deref for ContractEnumVariantNames {
    type Target = ContractEnumVariantNameTable;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl AsRef<ContractEnumVariantNameTable> for ContractEnumVariantNames {
    fn as_ref(&self) -> &ContractEnumVariantNameTable {
        &self.0
    }
}
impl ContractEnumVariantNames {
    /// Whether two borrowed owners retain the same immutable table allocation.
    #[must_use]
    pub fn same_allocation(&self, other: &Self) -> bool {
        self.0.same_allocation(&other.0)
    }
}
impl riffdb_types::InspectOwnedCapacityV1 for ContractEnumVariantNames {
    fn inspect_owned_capacity(
        &self,
        inspection: &mut riffdb_types::OwnedCapacityInspectionV1,
    ) -> Result<(), riffdb_types::OwnedCapacityInspectionErrorV1> {
        inspection.visit(&self.0)
    }
}

struct ValidatedContractBundleInner {
    bundle: ContractBundle,
    enum_variant_names: ContractEnumVariantNames,
    /// Precomputed index layout epochs keyed by `IndexId::get()` (built once on decode).
    index_layout_epochs: BTreeMap<u32, u64>,
    /// Precomputed unique index IDs (`IndexId::get()`, built once on decode).
    unique_index_ids: BTreeSet<u32>,
    lifecycle: riffdb_types::OwnedCapacityLifecycleV1,
}

/// A canonical bundle that has passed catalog-owned activation revalidation.
#[derive(Clone)]
pub struct ValidatedContractBundle(
    riffdb_types::OwnedCapacitySharedV1<ValidatedContractBundleInner>,
);

impl ValidatedContractBundle {
    /// Re-decodes a checked compiler result at the catalog trust boundary.
    pub fn from_compiler_bundle(bundle: ContractBundle) -> Result<Self, CatalogError> {
        Self::decode(bundle.canonical_bytes())
    }

    /// Decodes exact canonical bytes and revalidates catalog-owned metadata.
    pub fn decode(bytes: &[u8]) -> Result<Self, CatalogError> {
        let bundle =
            ContractBundle::decode(bytes).map_err(|error| CatalogError::from_ir(&error))?;
        validate_supported_versions(&bundle)?;
        validate_command_registry(&bundle)?;
        let enum_variant_names = ContractEnumVariantNames::from(build_enum_variant_names(&bundle));
        let (index_layout_epochs, unique_index_ids) = build_index_metadata(&bundle)?;
        Ok(Self(riffdb_types::OwnedCapacitySharedV1::new(
            ValidatedContractBundleInner {
                bundle,
                enum_variant_names,
                index_layout_epochs,
                unique_index_ids,
                lifecycle: riffdb_types::OwnedCapacityLifecycleV1::default(),
            },
        )))
    }

    /// Validates storage's opaque identity against decoded canonical content.
    pub fn from_stored(stored: &StoredContractBundleV1) -> Result<Self, CatalogError> {
        let bundle = Self::decode(stored.canonical_bytes())?;
        if bundle.lineage() != stored.lineage()
            || bundle.contract_version() != stored.contract_version()
            || bundle.bundle_hash() != stored.bundle_hash()
        {
            return Err(CatalogError::new(CatalogErrorKind::BundleIdentityConflict));
        }
        Ok(bundle)
    }

    /// Borrows the complete checked immutable IR bundle.
    #[must_use]
    pub fn bundle(&self) -> &ContractBundle {
        &self.0.bundle
    }

    /// Exact contract lineage.
    #[must_use]
    pub fn lineage(&self) -> &ContractLineage {
        self.0.bundle.lineage()
    }

    /// Application contract version.
    #[must_use]
    pub fn contract_version(&self) -> ContractVersion {
        self.0.bundle.contract_version()
    }

    /// Hash of the canonical immutable bytes.
    #[must_use]
    pub fn bundle_hash(&self) -> ContractBundleHash {
        self.0.bundle.bundle_hash()
    }

    /// Shared enum display names for this publication (pointer-stable while held).
    #[must_use]
    pub fn enum_variant_names(&self) -> &ContractEnumVariantNames {
        &self.0.enum_variant_names
    }

    /// Precomputed physical index layout epoch for `index_id` (O(log I), zero hashing).
    #[must_use]
    pub fn index_layout_epoch(
        &self,
        index_id: riffdb_types::IndexId,
    ) -> Option<std::num::NonZeroU64> {
        self.0
            .index_layout_epochs
            .get(&index_id.get())
            .copied()
            .and_then(std::num::NonZeroU64::new)
    }

    /// Returns true if `index_id` is declared as a unique secondary index in this bundle.
    #[must_use]
    pub fn is_unique_index(&self, index_id: riffdb_types::IndexId) -> bool {
        self.0.unique_index_ids.contains(&index_id.get())
    }

    /// Constructs the IR-opaque storage representation without operational metadata.
    pub fn to_stored(&self) -> Result<StoredContractBundleV1, CatalogError> {
        StoredContractBundleV1::new(
            self.lineage().clone(),
            self.contract_version(),
            self.bundle_hash(),
            self.0.bundle.canonical_bytes().to_vec(),
        )
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))
    }

    pub(crate) fn resolve_plan_with_proof(
        &self,
        reference: &ExecutablePlanRef,
        lineage_proof: riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
        executing_ordinal: u16,
    ) -> Result<ResolvedExecutablePlan, CatalogError> {
        let ordinal_names_self = lineage_proof
            .exact_member(self.contract_version(), self.bundle_hash())
            .is_some_and(|(ordinal, bundle)| {
                ordinal == executing_ordinal
                    && bundle.lineage() == self.lineage()
                    && bundle.bundle().canonical_bytes() == self.bundle().canonical_bytes()
            });
        if self.lineage() != reference.contract_lineage()
            || self.contract_version() != reference.contract_version()
            || self.bundle_hash() != reference.contract_bundle_hash()
            || !ordinal_names_self
        {
            return Err(CatalogError::new(CatalogErrorKind::UnknownExecutablePlan));
        }
        let plan = self
            .0
            .bundle
            .command(reference.command_id())
            .filter(|plan| plan.plan_hash() == reference.command_plan_hash())
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
        Ok(ResolvedExecutablePlan {
            reference: reference.clone(),
            plan: riffdb_types::OwnedCapacitySharedV1::new(plan.clone()),
            bundle: self.clone(),
            lineage_proof,
            executing_ordinal,
            forward_shim: None,
        })
    }
}

fn build_enum_variant_names(bundle: &ContractBundle) -> BTreeMap<(u32, u32), String> {
    bundle
        .schema()
        .enums()
        .iter()
        .flat_map(|enumeration| {
            enumeration.variants().iter().map(move |variant| {
                (
                    (enumeration.id().get(), variant.id().get()),
                    variant.name().to_owned(),
                )
            })
        })
        .collect()
}

fn build_index_metadata(
    bundle: &ContractBundle,
) -> Result<(BTreeMap<u32, u64>, BTreeSet<u32>), CatalogError> {
    let schema = bundle.schema();
    let mut epochs = BTreeMap::new();
    for entity in schema.entities() {
        for index in entity.indexes() {
            let epoch = riffdb_contract_ir::compute_index_layout_epoch_v1(schema, entity, index)
                .map_err(|error| CatalogError::from_ir(&error))?;
            epochs.insert(index.id().get(), epoch.get());
        }
    }
    let unique_ids = schema
        .unique_keys()
        .iter()
        .map(|unique| unique.index_id().get())
        .collect();
    Ok((epochs, unique_ids))
}

impl fmt::Debug for ValidatedContractBundle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedContractBundle")
            .field("lineage", &"[REDACTED]")
            .field("contract_version", &self.contract_version())
            .field("bundle_hash", &"[REDACTED]")
            .field("canonical_bytes", &"[REDACTED]")
            .finish()
    }
}

/// One exact checked historical executable command plan.
#[derive(Clone)]
pub struct ResolvedExecutablePlan {
    reference: ExecutablePlanRef,
    plan: riffdb_types::OwnedCapacitySharedV1<CommandPlan>,
    bundle: ValidatedContractBundle,
    lineage_proof: riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
    executing_ordinal: u16,
    forward_shim: Option<riffdb_types::OwnedCapacitySharedV1<crate::ForwardCommandShimV1>>,
}

impl ResolvedExecutablePlan {
    /// Complete immutable durable plan reference.
    #[must_use]
    pub const fn reference(&self) -> &ExecutablePlanRef {
        &self.reference
    }

    /// Checked executable command plan.
    #[must_use]
    pub fn plan(&self) -> &CommandPlan {
        self.plan.as_ref()
    }

    /// Bundle whose canonical bytes own this plan.
    #[must_use]
    pub const fn bundle(&self) -> &ValidatedContractBundle {
        &self.bundle
    }

    /// Terminal active bundle (`v_active`) of the catalog lineage owning this plan.
    #[must_use]
    pub fn active_bundle(&self) -> &ValidatedContractBundle {
        self.lineage_proof.terminal()
    }

    /// Terminal active schema binding (`v_active`) for committed entity and index writes.
    #[must_use]
    pub fn active_schema_binding(&self) -> DurableKeySchemaBindingV1 {
        let active = self.active_bundle();
        DurableKeySchemaBindingV1::new(
            active.lineage().clone(),
            active.contract_version(),
            active.bundle_hash(),
        )
    }

    /// Compiler-synthesized `v_old -> ... -> v_active` forward command shim when
    /// executing a predecessor plan inside `[v_floor .. v_active)`.
    #[must_use]
    pub fn forward_shim(&self) -> Option<&crate::ForwardCommandShimV1> {
        self.forward_shim.as_deref()
    }

    pub(crate) fn lineage_proof(
        &self,
    ) -> &riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof> {
        &self.lineage_proof
    }

    pub(crate) const fn executing_ordinal(&self) -> u16 {
        self.executing_ordinal
    }
}

impl fmt::Debug for ResolvedExecutablePlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedExecutablePlan")
            .field("reference", &"[REDACTED]")
            .field("plan", &"[CHECKED]")
            .field("lineage_proof", &"[CHECKED]")
            .field("lineage_bundle_count", &self.lineage_proof.bundle_count())
            .field("executing_ordinal", &self.executing_ordinal)
            .field("has_forward_shim", &self.forward_shim.is_some())
            .finish()
    }
}

/// Published active-catalog contents. Immutable after construction; shared via
/// [`ActiveCatalogSnapshot`]'s outer `Arc`.
struct ActiveCatalogPublished {
    pointer: ActiveCatalogPointerV1,
    bundle: ValidatedContractBundle,
    lineage_proof: riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof>,
    serving_floor_ordinal: u16,
    active_plans: riffdb_types::OwnedCapacitySharedV1<ActiveCommandPlanMap>,
    serving_shims: riffdb_types::OwnedCapacitySharedV1<ServingCommandShimMap>,
    lifecycle: riffdb_types::OwnedCapacityLifecycleV1,
}

struct ActiveCommandPlanMap {
    plans: BTreeMap<CommandId, riffdb_types::OwnedCapacitySharedV1<CommandPlan>>,
    lifecycle: riffdb_types::OwnedCapacityLifecycleV1,
}

struct ServingCommandShimMap {
    shims: BTreeMap<u16, riffdb_types::OwnedCapacitySharedV1<crate::ForwardCommandShimV1>>,
    lifecycle: riffdb_types::OwnedCapacityLifecycleV1,
}

/// Current active pointer paired with its exact checked immutable bundle.
///
/// Clone is an `Arc` increment: publication replaces the Arc; readers share one
/// snapshot until the next activation.
#[derive(Clone)]
pub struct ActiveCatalogSnapshot {
    published: riffdb_types::OwnedCapacitySharedV1<ActiveCatalogPublished>,
}

impl ActiveCatalogSnapshot {
    /// Reads and validates the current active pointer and immutable bundle.
    pub fn read<R: CatalogRepository>(repository: &R) -> Result<Option<Self>, CatalogError> {
        let Some(pointer) = repository.read_active_catalog()? else {
            return Ok(None);
        };
        let lineage_proof = LineageMaterializationProof::load_active(repository, &pointer)
            .map_err(map_stored_lineage_error)?;
        let bundle = lineage_proof.terminal().clone();
        if bundle.lineage() != pointer.lineage()
            || bundle.contract_version() != pointer.contract_version()
            || bundle.bundle_hash() != pointer.bundle_hash()
        {
            return Err(CatalogError::new(
                CatalogErrorKind::InvalidHistoricalEvidence,
            ));
        }
        let persisted_floor = repository.read_serving_floor_version(pointer.lineage())?;
        let (serving_floor_ordinal, serving_shims) =
            compute_serving_floor_and_shims(repository, lineage_proof.bundles(), persisted_floor)?;
        let active_plans = bundle
            .bundle()
            .commands()
            .iter()
            .map(|plan| {
                (
                    plan.command_id(),
                    riffdb_types::OwnedCapacitySharedV1::new(plan.clone()),
                )
            })
            .collect();
        Ok(Some(Self {
            published: riffdb_types::OwnedCapacitySharedV1::new(ActiveCatalogPublished {
                pointer,
                bundle,
                lineage_proof,
                serving_floor_ordinal,
                active_plans: riffdb_types::OwnedCapacitySharedV1::new(ActiveCommandPlanMap {
                    plans: active_plans,
                    lifecycle: riffdb_types::OwnedCapacityLifecycleV1::default(),
                }),
                serving_shims: riffdb_types::OwnedCapacitySharedV1::new(ServingCommandShimMap {
                    shims: serving_shims,
                    lifecycle: riffdb_types::OwnedCapacityLifecycleV1::default(),
                }),
                lifecycle: riffdb_types::OwnedCapacityLifecycleV1::default(),
            }),
        }))
    }

    /// True when both values share one published snapshot (Arc identity).
    #[must_use]
    pub fn same_publication_as(&self, other: &Self) -> bool {
        self.published.same_allocation(&other.published)
    }

    /// Exact durable active pointer.
    #[must_use]
    pub fn pointer(&self) -> &ActiveCatalogPointerV1 {
        &self.published.pointer
    }

    /// Checked active bundle.
    #[must_use]
    pub fn bundle(&self) -> &ValidatedContractBundle {
        &self.published.bundle
    }

    /// Every activated bundle of the active lineage, genesis first and the
    /// active bundle last. Deploy counts vector productions over them
    /// (ADR-0039 Amendment 3 item 5).
    #[must_use]
    pub fn lineage_bundles(&self) -> &[ValidatedContractBundle] {
        self.published.lineage_proof.bundles()
    }

    pub(crate) fn lineage_proof(
        &self,
    ) -> &riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof> {
        &self.published.lineage_proof
    }

    /// Resolves one exact plan through this already validated active lineage
    /// proof without rereading or redecoding the catalog.
    pub(crate) fn resolve_plan(
        &self,
        reference: &ExecutablePlanRef,
    ) -> Result<ResolvedExecutablePlan, CatalogError> {
        let (ordinal, bundle) = self
            .published
            .lineage_proof
            .exact_member(
                reference.contract_version(),
                reference.contract_bundle_hash(),
            )
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
        if usize::from(ordinal) + 1 == self.published.lineage_proof.bundle_count()
            && let Some(plan) = self
                .published
                .active_plans
                .plans
                .get(&reference.command_id())
            && plan.plan_hash() == reference.command_plan_hash()
        {
            return Ok(ResolvedExecutablePlan {
                reference: reference.clone(),
                plan: (plan).clone(),
                bundle: bundle.clone(),
                lineage_proof: self.published.lineage_proof.clone(),
                executing_ordinal: ordinal,
                forward_shim: None,
            });
        }
        let mut resolved = bundle.resolve_plan_with_proof(
            reference,
            self.published.lineage_proof.clone(),
            ordinal,
        )?;
        resolved.forward_shim = self.published.serving_shims.shims.get(&ordinal).cloned();
        Ok(resolved)
    }

    /// Resolves a command owned by this exact active bundle.
    pub fn resolve_active_command(
        &self,
        command_id: CommandId,
        command_plan_hash: PlanHash,
    ) -> Result<ResolvedExecutablePlan, CatalogError> {
        self.resolve_plan(&ExecutablePlanRef::new(
            self.pointer().lineage().clone(),
            self.pointer().contract_version(),
            self.pointer().bundle_hash(),
            command_id,
            command_plan_hash,
        ))
    }

    /// Resolves an executable command plan owned by any bundle inside the active
    /// serving window `[v_floor ..= v_active]`, attaching its `ForwardCommandShimV1`
    /// when `version < v_active`.
    pub fn resolve_serving_command(
        &self,
        version: ContractVersion,
        command_id: CommandId,
        command_plan_hash: PlanHash,
    ) -> Result<ResolvedExecutablePlan, CatalogError> {
        let bundle = self
            .serving_window_bundle(version)
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
        self.resolve_plan(&ExecutablePlanRef::new(
            bundle.lineage().clone(),
            bundle.contract_version(),
            bundle.bundle_hash(),
            command_id,
            command_plan_hash,
        ))
    }

    /// Resolves an exact [`ExecutablePlanRef`] only if it belongs to `[v_floor ..= v_active]`.
    pub fn resolve_serving_plan(
        &self,
        reference: &ExecutablePlanRef,
    ) -> Result<ResolvedExecutablePlan, CatalogError> {
        if reference.contract_lineage() != self.pointer().lineage()
            || self
                .serving_window_exact_bundle(
                    reference.contract_version(),
                    reference.contract_bundle_hash(),
                )
                .is_none()
        {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        }
        self.resolve_plan(reference)
    }

    /// Resolves any historical [`ExecutablePlanRef`] in the active lineage
    /// (including retired versions `< v_floor`) for read-only replay/inspection.
    pub fn resolve_lineage_plan(
        &self,
        reference: &ExecutablePlanRef,
    ) -> Result<ResolvedExecutablePlan, CatalogError> {
        if reference.contract_lineage() != self.pointer().lineage() {
            return Err(CatalogError::new(CatalogErrorKind::UnknownExecutablePlan));
        }
        self.resolve_plan(reference)
    }

    /// Lowest admitted contract version in the active serving window (`v_floor`).
    #[must_use]
    pub fn serving_floor_version(&self) -> ContractVersion {
        self.published.lineage_proof.bundles()[usize::from(self.published.serving_floor_ordinal)]
            .contract_version()
    }

    /// Consecutive validated bundles in `[v_floor ..= v_active]` in ascending version order.
    #[must_use]
    pub fn serving_window_bundles(&self) -> &[ValidatedContractBundle] {
        &self.published.lineage_proof.bundles()[usize::from(self.published.serving_floor_ordinal)..]
    }

    /// Resolves a serving-window member bundle by `ContractVersion` within `[v_floor ..= v_active]`.
    #[must_use]
    pub fn serving_window_bundle(
        &self,
        version: ContractVersion,
    ) -> Option<&ValidatedContractBundle> {
        let slice = self.serving_window_bundles();
        let index = slice
            .binary_search_by_key(&version, ValidatedContractBundle::contract_version)
            .ok()?;
        slice.get(index)
    }

    /// Resolves a serving-window member bundle by exact `(ContractVersion, ContractBundleHash)`.
    #[must_use]
    pub fn serving_window_exact_bundle(
        &self,
        version: ContractVersion,
        bundle_hash: ContractBundleHash,
    ) -> Option<&ValidatedContractBundle> {
        self.serving_window_bundle(version)
            .filter(|bundle| bundle.bundle_hash() == bundle_hash)
    }

    /// Resolves any historical or active bundle in the active lineage by `ContractVersion`.
    #[must_use]
    pub fn lineage_bundle(&self, version: ContractVersion) -> Option<&ValidatedContractBundle> {
        let bundles = self.published.lineage_proof.bundles();
        let index = bundles
            .binary_search_by_key(&version, ValidatedContractBundle::contract_version)
            .ok()?;
        bundles.get(index)
    }

    /// Projects a durable `DeclaredOutcome` committed under `source_version` to
    /// `target_version`'s declared `OutcomeSchema` by numeric `StableIdentity`,
    /// applying composed forward entity shims when `source_version < target_version`
    /// and omitting unknown newer fields when `source_version > target_version`.
    pub fn project_declared_outcome_for_command(
        &self,
        source_version: ContractVersion,
        target_version: ContractVersion,
        command_id: CommandId,
        outcome_id: riffdb_types::OutcomeId,
        value: &riffdb_types::CanonicalRecord,
    ) -> Result<(riffdb_types::OutcomeId, riffdb_types::CanonicalRecord), CatalogError> {
        if source_version == target_version {
            return Ok((outcome_id, value.clone()));
        }
        let outcome = riffdb_storage_api::DeclaredOutcome::new(outcome_id, value.clone())
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
        let source_bundle = self
            .lineage_bundle(source_version)
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
        let target_bundle = self
            .lineage_bundle(target_version)
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
        let source_plan = source_bundle
            .bundle()
            .command(command_id)
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
        let target_plan = target_bundle
            .bundle()
            .command(command_id)
            .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
        let partial_shim = if source_version < target_version {
            let bundles = self.published.lineage_proof.bundles();
            let source_ordinal = bundles
                .binary_search_by_key(&source_version, ValidatedContractBundle::contract_version)
                .ok()
                .and_then(|idx| u16::try_from(idx).ok());
            source_ordinal
                .and_then(|ordinal| self.published.serving_shims.shims.get(&ordinal))
                .map(|full_shim| {
                    let hops = full_shim
                        .hops()
                        .iter()
                        .filter(|hop| hop.target_version() <= target_version)
                        .cloned()
                        .collect();
                    crate::ForwardCommandShimV1::new(
                        source_version,
                        DurableKeySchemaBindingV1::new(
                            target_bundle.lineage().clone(),
                            target_bundle.contract_version(),
                            target_bundle.bundle_hash(),
                        ),
                        hops,
                    )
                })
        } else {
            None
        };
        let projected = crate::project_declared_outcome(
            target_bundle,
            source_plan,
            target_plan,
            partial_shim.as_ref(),
            &outcome,
        )?;
        Ok((projected.outcome_id(), projected.value().clone()))
    }

    /// Loads the complete [`CatalogServingWindowV1`] with each member's pinned active query module.
    pub fn load_serving_window<Q: QueryModuleRepository>(
        &self,
        query_repo: &Q,
    ) -> Result<CatalogServingWindowV1, CatalogError> {
        let lineage_bundles = self.lineage_bundles();
        let mut members = Vec::with_capacity(self.serving_window_bundles().len());
        for bundle in self.serving_window_bundles() {
            let query_module =
                load_member_active_query_module(query_repo, bundle, lineage_bundles)?;
            members.push(ServingVersionMemberV1::new(
                bundle.clone(),
                query_module,
                Vec::new(),
            )?);
        }
        Ok(CatalogServingWindowV1::new(members)?.with_lineage_bundles(lineage_bundles.to_vec()))
    }

    /// Loads [`CatalogServingWindowV1`] and binds verified reactive modules by hash to their owning members.
    pub fn load_serving_window_with_reactive<
        Q: QueryModuleRepository,
        R: ReactiveModuleRepository,
    >(
        &self,
        query_repo: &Q,
        reactive_repo: &R,
        reactive_hashes: &[ReactiveModuleHash],
    ) -> Result<CatalogServingWindowV1, CatalogError> {
        let mut reactive_by_version: BTreeMap<ContractVersion, Vec<ValidatedReactiveModule>> =
            BTreeMap::new();
        for hash in reactive_hashes {
            let stored = reactive_repo
                .read_reactive_module(*hash)?
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
            if stored.contract_lineage() != self.pointer().lineage() {
                return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
            }
            let bundle = self
                .serving_window_exact_bundle(
                    stored.contract_version(),
                    stored.contract_bundle_hash(),
                )
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch))?;
            let mut dependencies = Vec::with_capacity(stored.query_module_hashes().len());
            for dependency in stored.query_module_hashes() {
                let stored_query = query_repo
                    .read_query_module(*dependency)?
                    .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
                dependencies.push(
                    ValidatedQueryModule::from_stored_with_lineage(
                        &stored_query,
                        bundle,
                        self.lineage_bundles(),
                    )
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?,
                );
            }
            let validated = ValidatedReactiveModule::from_stored(&stored, bundle, &dependencies)
                .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
            reactive_by_version
                .entry(bundle.contract_version())
                .or_default()
                .push(validated);
        }
        let lineage_bundles = self.lineage_bundles();
        let mut members = Vec::with_capacity(self.serving_window_bundles().len());
        for bundle in self.serving_window_bundles() {
            let query_module =
                load_member_active_query_module(query_repo, bundle, lineage_bundles)?;
            let reactive = reactive_by_version
                .remove(&bundle.contract_version())
                .unwrap_or_default();
            members.push(ServingVersionMemberV1::new(
                bundle.clone(),
                query_module,
                reactive,
            )?);
        }
        Ok(CatalogServingWindowV1::new(members)?.with_lineage_bundles(lineage_bundles.to_vec()))
    }

    /// Attaches catalog-proved [`QueryLineageMaterializationV1`] rules (`NullFillMask`
    /// optional-field materialization and allowed lineage writer bindings) to a query
    /// program bound to any version in `[v_floor ..= v_active]`.
    pub fn bind_query_program(
        &self,
        program: &QueryAccessProgramV1,
    ) -> Result<QueryAccessProgramV1, CatalogError> {
        if program.contract().lineage() != self.pointer().lineage() {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        }
        let Some((executing_ordinal, executing_bundle)) =
            self.published.lineage_proof.exact_member(
                program.contract().version(),
                program.contract().bundle_hash(),
            )
        else {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        };
        if executing_ordinal < self.published.serving_floor_ordinal {
            return Err(CatalogError::new(CatalogErrorKind::ActiveCatalogMismatch));
        }

        let mut entities = BTreeSet::new();
        for access in program.authorization() {
            let entity = executing_bundle
                .bundle()
                .schema()
                .entities()
                .iter()
                .find(|entity| entity.name() == access.entity())
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
            entities.insert(entity.id());
        }
        for step in program.steps() {
            entities.insert(step.internal_entity_id());
        }

        let mut entity_rules = Vec::with_capacity(entities.len());
        for entity_id in entities {
            let rule = self
                .entity_lineage_rule_for_ordinal(executing_ordinal, executing_bundle, entity_id)
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidBundle))?;
            entity_rules.push(rule);
        }

        let materialization =
            QueryLineageMaterializationV1::new(self.pointer().bundle_hash(), entity_rules);
        Ok(program
            .clone()
            .with_lineage_materialization(materialization))
    }

    fn entity_lineage_rule_for_ordinal(
        &self,
        executing_ordinal: u16,
        executing_bundle: &ValidatedContractBundle,
        entity_id: riffdb_types::EntityTypeId,
    ) -> Option<QueryEntityLineageRuleV1> {
        let executing_entity = executing_bundle.bundle().schema().entity(entity_id)?;
        let mut allowed_writers = Vec::new();
        for (writer_index, writer_bundle) in
            self.published.lineage_proof.bundles().iter().enumerate()
        {
            let Some(writer_entity) = writer_bundle.bundle().schema().entity(entity_id) else {
                continue;
            };
            let keys_compatible = if writer_index <= usize::from(executing_ordinal) {
                crate::serving_window::entity_key_layout_compatible(writer_entity, executing_entity)
            } else {
                crate::serving_window::entity_key_layout_compatible(executing_entity, writer_entity)
            };
            if !keys_compatible {
                continue;
            }
            let writer_binding = DurableKeySchemaBindingV1::new(
                writer_bundle.lineage().clone(),
                writer_bundle.contract_version(),
                writer_bundle.bundle_hash(),
            );
            let Ok((relation, mask)) = self.published.lineage_proof.writer_materialization(
                RecordOwnerV1::Entity(entity_id),
                &writer_binding,
                executing_ordinal,
            ) else {
                continue;
            };
            let mut null_fill_fields = Vec::new();
            let mut fields_compatible = true;
            for (position, schema_field) in executing_entity.record().fields().iter().enumerate() {
                let eligible = mask.as_ref().is_some_and(|m| m.allows(position));
                if eligible {
                    if relation != WriterRelation::Ancestor
                        || !schema_field.value_type().is_optional()
                    {
                        fields_compatible = false;
                        break;
                    }
                    null_fill_fields.push(schema_field.id());
                } else if !writer_entity.record().field(schema_field.id()).is_some_and(
                    |writer_field| writer_field.value_type() == schema_field.value_type(),
                ) {
                    fields_compatible = false;
                    break;
                }
            }
            if fields_compatible {
                allowed_writers.push(QueryWriterMaterializationV1::new(
                    writer_bundle.contract_version(),
                    writer_bundle.bundle_hash(),
                    null_fill_fields,
                ));
            }
        }
        let executing_schema = executing_bundle.bundle().schema();
        let mut index_rules = Vec::with_capacity(executing_entity.indexes().len());
        for executing_index in executing_entity.indexes() {
            let mut key_epochs = Vec::new();
            let mut cover_epochs = Vec::new();
            for (writer_index_ord, writer_bundle) in
                self.published.lineage_proof.bundles().iter().enumerate()
            {
                let writer_schema = writer_bundle.bundle().schema();
                let Some(writer_entity) = writer_schema.entity(entity_id) else {
                    continue;
                };
                let Some(writer_index) = writer_entity
                    .indexes()
                    .iter()
                    .find(|candidate| candidate.id() == executing_index.id())
                else {
                    continue;
                };
                let key_compat = if writer_index_ord <= usize::from(executing_ordinal) {
                    crate::serving_window::index_key_layout_compatible(
                        writer_schema,
                        writer_entity,
                        writer_index,
                        executing_schema,
                        executing_entity,
                        executing_index,
                    )
                } else {
                    crate::serving_window::index_key_layout_compatible(
                        executing_schema,
                        executing_entity,
                        executing_index,
                        writer_schema,
                        writer_entity,
                        writer_index,
                    )
                };
                if !key_compat {
                    continue;
                }
                let Some(epoch) = writer_bundle.index_layout_epoch(writer_index.id()) else {
                    continue;
                };
                key_epochs.push(epoch);
                if crate::serving_window::index_cover_superset_compatible(
                    executing_entity,
                    executing_index,
                    writer_entity,
                    writer_index,
                ) {
                    cover_epochs.push(epoch);
                }
            }
            index_rules.push(QueryIndexLineageRuleV1::new(
                executing_index.id(),
                key_epochs,
                cover_epochs,
            ));
        }
        Some(
            QueryEntityLineageRuleV1::new(entity_id, allowed_writers).with_index_rules(index_rules),
        )
    }

    /// Returns the catalog-proved entity lineage null-fill rule for `entity_id`
    /// under the active contract version (`ADR-0428` decision 6).
    #[must_use]
    pub fn active_entity_lineage_rule(
        &self,
        entity_id: riffdb_types::EntityTypeId,
    ) -> Option<QueryEntityLineageRuleV1> {
        self.entity_lineage_rule_for_bundle(
            self.pointer().contract_version(),
            self.pointer().bundle_hash(),
            entity_id,
        )
    }

    /// Returns the catalog-proved lineage materialization envelope covering
    /// every entity in a pinned `(target_version, target_bundle_hash)` member
    /// of this lineage (`ADR-0428` decision 6).
    #[must_use]
    pub fn lineage_materialization_for_bundle(
        &self,
        target_version: ContractVersion,
        target_bundle_hash: ContractBundleHash,
    ) -> Option<QueryLineageMaterializationV1> {
        let (target_ordinal, target_bundle) = self
            .published
            .lineage_proof
            .exact_member(target_version, target_bundle_hash)?;
        let rules = target_bundle
            .bundle()
            .schema()
            .entities()
            .iter()
            .filter_map(|entity| {
                self.entity_lineage_rule_for_ordinal(target_ordinal, target_bundle, entity.id())
            })
            .collect();
        Some(QueryLineageMaterializationV1::new(
            target_bundle_hash,
            rules,
        ))
    }

    /// Returns the catalog-proved lineage materialization envelope covering
    /// every entity in the active contract version (`ADR-0428` decision 6).
    #[must_use]
    pub fn active_lineage_materialization(&self) -> QueryLineageMaterializationV1 {
        self.lineage_materialization_for_bundle(
            self.pointer().contract_version(),
            self.pointer().bundle_hash(),
        )
        .unwrap_or_else(|| {
            QueryLineageMaterializationV1::new(self.pointer().bundle_hash(), Vec::new())
        })
    }

    /// Returns the catalog-proved entity lineage null-fill rule for `entity_id`
    /// under a pinned `(target_version, target_bundle_hash)` member of this
    /// lineage (`ADR-0428` decision 6).
    #[must_use]
    pub fn entity_lineage_rule_for_bundle(
        &self,
        target_version: ContractVersion,
        target_bundle_hash: ContractBundleHash,
        entity_id: riffdb_types::EntityTypeId,
    ) -> Option<QueryEntityLineageRuleV1> {
        let (target_ordinal, target_bundle) = self
            .published
            .lineage_proof
            .exact_member(target_version, target_bundle_hash)?;
        self.entity_lineage_rule_for_ordinal(target_ordinal, target_bundle, entity_id)
    }

    /// Returns the sorted `FieldId` slice of optional event payload fields
    /// proven added after `(writer_version, writer_bundle_hash)` up to
    /// `(target_version, target_bundle_hash)` (`ADR-0428` decision 6).
    #[must_use]
    pub fn event_null_fill_for_bundle_writer(
        &self,
        target_version: ContractVersion,
        target_bundle_hash: ContractBundleHash,
        event_type_id: riffdb_types::EventTypeId,
        writer_version: ContractVersion,
        writer_bundle_hash: ContractBundleHash,
    ) -> Option<Vec<riffdb_types::FieldId>> {
        let (target_ordinal, target_bundle) = self
            .published
            .lineage_proof
            .exact_member(target_version, target_bundle_hash)?;
        let target_event = target_bundle.bundle().schema().event(event_type_id)?;
        let writer_binding = DurableKeySchemaBindingV1::new(
            self.pointer().lineage().clone(),
            writer_version,
            writer_bundle_hash,
        );
        let (relation, mask) = self
            .published
            .lineage_proof
            .writer_materialization(
                RecordOwnerV1::Event(event_type_id),
                &writer_binding,
                target_ordinal,
            )
            .ok()?;
        let mut null_fill = Vec::new();
        if relation == WriterRelation::Ancestor {
            for (position, field) in target_event.payload().fields().iter().enumerate() {
                if mask.as_ref().is_some_and(|m| m.allows(position))
                    && field.value_type().is_optional()
                {
                    null_fill.push(field.id());
                }
            }
        }
        Some(null_fill)
    }

    /// Returns whether `actual_epoch` is a catalog-proved compatible physical
    /// `index_layout_epoch` (key-compatible and cover-superset) for `selected_bundle`
    /// within `[v_floor ..= v_active]`.
    #[must_use]
    pub fn allows_scan_index_layout_epoch(
        &self,
        selected_bundle: &ValidatedContractBundle,
        entity_id: riffdb_types::EntityTypeId,
        selected_index: &riffdb_contract_ir::IndexSchema,
        actual_epoch: std::num::NonZeroU64,
    ) -> bool {
        if selected_bundle.lineage() != self.pointer().lineage() {
            return false;
        }
        let Some((selected_ordinal, _)) = self.published.lineage_proof.exact_member(
            selected_bundle.contract_version(),
            selected_bundle.bundle_hash(),
        ) else {
            return false;
        };
        if selected_ordinal < self.published.serving_floor_ordinal {
            return false;
        }
        let selected_schema = selected_bundle.bundle().schema();
        let Some(selected_entity) = selected_schema.entity(entity_id) else {
            return false;
        };
        for (writer_ord, writer_bundle) in self.published.lineage_proof.bundles().iter().enumerate()
        {
            let writer_schema = writer_bundle.bundle().schema();
            let Some(writer_entity) = writer_schema.entity(entity_id) else {
                continue;
            };
            let Some(writer_index) = writer_entity
                .indexes()
                .iter()
                .find(|candidate| candidate.id() == selected_index.id())
            else {
                continue;
            };
            let key_compat = if writer_ord <= usize::from(selected_ordinal) {
                crate::serving_window::index_key_layout_compatible(
                    writer_schema,
                    writer_entity,
                    writer_index,
                    selected_schema,
                    selected_entity,
                    selected_index,
                )
            } else {
                crate::serving_window::index_key_layout_compatible(
                    selected_schema,
                    selected_entity,
                    selected_index,
                    writer_schema,
                    writer_entity,
                    writer_index,
                )
            };
            if !key_compat
                || !crate::serving_window::index_cover_superset_compatible(
                    selected_entity,
                    selected_index,
                    writer_entity,
                    writer_index,
                )
            {
                continue;
            }
            if writer_bundle
                .index_layout_epoch(writer_index.id())
                .is_some_and(|epoch| epoch == actual_epoch)
            {
                return true;
            }
        }
        false
    }
}

fn compute_serving_floor_and_shims<R: CatalogRepository>(
    repository: &R,
    bundles: &[ValidatedContractBundle],
    persisted_floor: Option<ContractVersion>,
) -> Result<
    (
        u16,
        BTreeMap<u16, riffdb_types::OwnedCapacitySharedV1<crate::ForwardCommandShimV1>>,
    ),
    CatalogError,
> {
    let Some(active_index) = bundles.len().checked_sub(1) else {
        return Err(CatalogError::new(
            CatalogErrorKind::InvalidHistoricalEvidence,
        ));
    };
    let cap_floor = (active_index + 1).saturating_sub(MAX_ACTIVE_SERVING_VERSIONS);
    let mut floor_index = cap_floor;
    if let Some(persisted) = persisted_floor {
        let persisted_index = bundles
            .binary_search_by_key(&persisted, ValidatedContractBundle::contract_version)
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
        floor_index = floor_index.max(persisted_index);
    }

    let initial_floor = floor_index;
    let mut hop_tables: Vec<Option<crate::ForwardStepTableV1>> =
        vec![None; active_index.saturating_sub(initial_floor)];
    for index in initial_floor..active_index {
        let parent = &bundles[index];
        let candidate = &bundles[index + 1];
        if !transition_preserves_serving_floor(parent, candidate) {
            floor_index = index + 1;
            continue;
        }
        let migration = if let Some(edge) =
            repository.read_contract_migration_edge(parent.bundle_hash())?
        {
            let migration_hash = edge.retirement().artifacts().migration();
            if let Some(bytes) = repository.read_contract_migration_bundle(migration_hash)? {
                let decoded = riffdb_contract_ir::MigrationBundleV1::decode(&bytes)
                    .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
                if decoded.bundle_hash() != migration_hash {
                    return Err(CatalogError::new(
                        CatalogErrorKind::InvalidHistoricalEvidence,
                    ));
                }
                Some(decoded)
            } else {
                None
            }
        } else {
            None
        };
        match crate::ForwardStepTableV1::from_hop(parent, candidate, migration.as_ref()) {
            Some(step_table) => {
                let slot = index - initial_floor;
                if let Some(target_slot) = hop_tables.get_mut(slot) {
                    *target_slot = Some(step_table);
                }
            }
            None => {
                floor_index = index + 1;
            }
        }
    }

    let active_bundle = &bundles[active_index];
    let active_binding = DurableKeySchemaBindingV1::new(
        active_bundle.lineage().clone(),
        active_bundle.contract_version(),
        active_bundle.bundle_hash(),
    );
    let mut shims = BTreeMap::new();
    for (index, member_bundle) in bundles
        .iter()
        .enumerate()
        .take(active_index)
        .skip(floor_index)
    {
        let mut hops = Vec::with_capacity(active_index - index);
        for hop_index in index..active_index {
            let step = hop_tables
                .get(hop_index - initial_floor)
                .and_then(Option::as_ref)
                .cloned()
                .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
            hops.push(step);
        }
        let ordinal = u16::try_from(index)
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
        shims.insert(
            ordinal,
            riffdb_types::OwnedCapacitySharedV1::new(crate::ForwardCommandShimV1::new(
                member_bundle.contract_version(),
                active_binding.clone(),
                hops,
            )),
        );
    }

    let floor_ordinal = u16::try_from(floor_index)
        .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    Ok((floor_ordinal, shims))
}

fn load_member_active_query_module<Q: QueryModuleRepository>(
    query_repo: &Q,
    bundle: &ValidatedContractBundle,
    lineage_bundles: &[ValidatedContractBundle],
) -> Result<Option<ValidatedQueryModule>, CatalogError> {
    let Some(pointer) = query_repo.read_active_query_module(
        bundle.lineage(),
        bundle.contract_version(),
        bundle.bundle_hash(),
    )?
    else {
        return Ok(None);
    };
    let stored = query_repo
        .read_query_module(pointer.module_hash())?
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    let validated =
        ValidatedQueryModule::from_stored_with_lineage(&stored, bundle, lineage_bundles)
            .map_err(|_| CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence))?;
    Ok(Some(validated))
}

fn map_stored_lineage_error(error: CatalogError) -> CatalogError {
    match error.kind() {
        CatalogErrorKind::ActiveCatalogMismatch
        | CatalogErrorKind::InvalidHistoricalEvidence
        | CatalogErrorKind::LineageBundleCountLimit
        | CatalogErrorKind::LineageCanonicalBytesLimit
        | CatalogErrorKind::LineageMaterializationProofLimit => {
            CatalogError::new(CatalogErrorKind::InvalidHistoricalEvidence)
        }
        CatalogErrorKind::InvalidBundle
        | CatalogErrorKind::UnsupportedBundleVersion
        | CatalogErrorKind::InvalidCommandRegistry
        | CatalogErrorKind::IncompatibleContract
        | CatalogErrorKind::BundleIdentityConflict
        | CatalogErrorKind::UnknownExecutablePlan
        | CatalogErrorKind::InvalidHistoricalKey
        | CatalogErrorKind::Storage => error,
    }
}

impl fmt::Debug for ActiveCatalogSnapshot {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ActiveCatalogSnapshot")
            .field("pointer", &"[REDACTED]")
            .field("bundle", &"[CHECKED]")
            .field("lineage_proof", &"[CHECKED]")
            .finish()
    }
}

// Keep the field name visible for architecture boundary tests.
const _: () = {
    let _ = |published: &ActiveCatalogPublished| {
        let _: &riffdb_types::OwnedCapacitySharedV1<LineageMaterializationProof> =
            &published.lineage_proof;
    };
};

/// Resolves a complete historical plan through the bounded catalog read port.
pub fn resolve_executable_plan<R: CatalogRepository>(
    repository: &R,
    reference: &ExecutablePlanRef,
) -> Result<ResolvedExecutablePlan, CatalogError> {
    let active = ActiveCatalogSnapshot::read(repository)?
        .ok_or_else(|| CatalogError::new(CatalogErrorKind::UnknownExecutablePlan))?;
    if active.pointer().lineage() != reference.contract_lineage() {
        return Err(CatalogError::new(CatalogErrorKind::UnknownExecutablePlan));
    }
    active.resolve_plan(reference)
}

fn validate_supported_versions(bundle: &ContractBundle) -> Result<(), CatalogError> {
    let versions = (
        bundle.format_version(),
        bundle.grammar_version(),
        bundle.ir_version(),
    );
    if !matches!(
        versions,
        (
            BUNDLE_FORMAT_VERSION_V1,
            GRAMMAR_VERSION_V1,
            EXECUTABLE_IR_VERSION_V1
        ) | (
            BUNDLE_FORMAT_VERSION_V2,
            GRAMMAR_VERSION_V2,
            EXECUTABLE_IR_VERSION_V2
        ) | (
            BUNDLE_FORMAT_VERSION_V3,
            GRAMMAR_VERSION_V3,
            EXECUTABLE_IR_VERSION_V3
        ) | (
            BUNDLE_FORMAT_VERSION_V4,
            GRAMMAR_VERSION_V4,
            EXECUTABLE_IR_VERSION_V4
        ) | (
            BUNDLE_FORMAT_VERSION_V5,
            GRAMMAR_VERSION_V5,
            EXECUTABLE_IR_VERSION_V5
        ) | (
            BUNDLE_FORMAT_VERSION_V6,
            GRAMMAR_VERSION_V6,
            EXECUTABLE_IR_VERSION_V6
        ) | (
            BUNDLE_FORMAT_VERSION_V7,
            GRAMMAR_VERSION_V7,
            EXECUTABLE_IR_VERSION_V7
        ) | (
            BUNDLE_FORMAT_VERSION_V8,
            GRAMMAR_VERSION_V8,
            EXECUTABLE_IR_VERSION_V8
        ) | (
            BUNDLE_FORMAT_VERSION_V9,
            GRAMMAR_VERSION_V9,
            EXECUTABLE_IR_VERSION_V9
        ) | (
            BUNDLE_FORMAT_VERSION_V10,
            GRAMMAR_VERSION_V10,
            EXECUTABLE_IR_VERSION_V10
        ) | (
            BUNDLE_FORMAT_VERSION_V11,
            GRAMMAR_VERSION_V11,
            EXECUTABLE_IR_VERSION_V11
        ) | (
            BUNDLE_FORMAT_VERSION_V12,
            GRAMMAR_VERSION_V12,
            EXECUTABLE_IR_VERSION_V12
        ) | (
            BUNDLE_FORMAT_VERSION_V13,
            GRAMMAR_VERSION_V13,
            EXECUTABLE_IR_VERSION_V13
        ) | (
            BUNDLE_FORMAT_VERSION_V14,
            GRAMMAR_VERSION_V14,
            EXECUTABLE_IR_VERSION_V14
        ) | (
            BUNDLE_FORMAT_VERSION_V15,
            GRAMMAR_VERSION_V15,
            EXECUTABLE_IR_VERSION_V15
        ) | (
            BUNDLE_FORMAT_VERSION_V16,
            GRAMMAR_VERSION_V16,
            EXECUTABLE_IR_VERSION_V16
        ) | (
            BUNDLE_FORMAT_VERSION_V17,
            GRAMMAR_VERSION_V17,
            EXECUTABLE_IR_VERSION_V17
        ) | (
            BUNDLE_FORMAT_VERSION_V18,
            GRAMMAR_VERSION_V18,
            EXECUTABLE_IR_VERSION_V18
        ) | (
            BUNDLE_FORMAT_VERSION_V19,
            GRAMMAR_VERSION_V19,
            EXECUTABLE_IR_VERSION_V19
        ) | (
            BUNDLE_FORMAT_VERSION_V20,
            GRAMMAR_VERSION_V20,
            EXECUTABLE_IR_VERSION_V20
        ) | (
            BUNDLE_FORMAT_VERSION_V21,
            GRAMMAR_VERSION_V21,
            EXECUTABLE_IR_VERSION_V21
        ) | (
            BUNDLE_FORMAT_VERSION_V22,
            GRAMMAR_VERSION_V22,
            EXECUTABLE_IR_VERSION_V22
        ) | (
            BUNDLE_FORMAT_VERSION_V23,
            GRAMMAR_VERSION_V23,
            EXECUTABLE_IR_VERSION_V23
        ) | (
            BUNDLE_FORMAT_VERSION_V24,
            GRAMMAR_VERSION_V24,
            EXECUTABLE_IR_VERSION_V24
        ) | (
            BUNDLE_FORMAT_VERSION_V25,
            GRAMMAR_VERSION_V25,
            EXECUTABLE_IR_VERSION_V25
        ) | (
            BUNDLE_FORMAT_VERSION_V26,
            GRAMMAR_VERSION_V26,
            EXECUTABLE_IR_VERSION_V26
        ) | (
            BUNDLE_FORMAT_VERSION_V27,
            GRAMMAR_VERSION_V27,
            EXECUTABLE_IR_VERSION_V27
        ) | (
            BUNDLE_FORMAT_VERSION_V28,
            GRAMMAR_VERSION_V28,
            EXECUTABLE_IR_VERSION_V28
        )
    ) {
        return Err(CatalogError::new(
            CatalogErrorKind::UnsupportedBundleVersion,
        ));
    }
    Ok(())
}

fn validate_command_registry(bundle: &ContractBundle) -> Result<(), CatalogError> {
    let registry = bundle.mcp_command_names();
    let application_commands = bundle
        .commands()
        .iter()
        .filter(|command| !command.is_reimport())
        .collect::<Vec<_>>();
    if registry.version() != MCP_COMMAND_NAME_REGISTRY_VERSION_V2
        || registry.lineage() != bundle.lineage()
        || registry.source_contract_name() != bundle.lineage().as_str()
        || registry.entries().len() != application_commands.len()
    {
        return Err(CatalogError::new(CatalogErrorKind::InvalidCommandRegistry));
    }

    let mut names = BTreeSet::new();
    for (entry, command) in registry.entries().iter().zip(application_commands) {
        if entry.command_id() != command.command_id()
            || entry.source_command_name() != command.name()
            || McpCommandToolNameV2::new_checked(
                registry.source_contract_name(),
                command.name(),
                entry.tool_name().as_str(),
            )
            .is_err()
            || !names.insert(entry.tool_name().as_str())
        {
            return Err(CatalogError::new(CatalogErrorKind::InvalidCommandRegistry));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use riffdb_contract_compiler::compile_contract_source;

    use super::*;

    #[test]
    fn production_embedding_v15_crosses_the_catalog_version_boundary() {
        let compiled = compile_contract_source(
            r#"
contract CatalogEmbedding version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
  }
  aggregate Documents { root Document partition_by org_id conflict_key (org_id, doc_id) }
  command SetDocumentEmbedding {
    input request_id: string<128>
    input org_id: uuid
    input doc_id: uuid
    input embedding: vector<4>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    mutate Document(org_id, doc_id) as doc else Missing {}
    embed doc.embedding = embedding from (submitted_model, submitted_version)
    return Embedded { document: doc }
  }
}
"#,
        )
        .expect("V15 production embedding contract compiles");
        let validated = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("V15 bundle crosses the catalog trust boundary");
        assert_eq!(
            validated.bundle().format_version(),
            BUNDLE_FORMAT_VERSION_V15
        );
        assert_eq!(validated.bundle().grammar_version(), GRAMMAR_VERSION_V15);
        assert_eq!(validated.bundle().ir_version(), EXECUTABLE_IR_VERSION_V15);
    }

    #[test]
    fn text_index_v20_crosses_the_catalog_version_boundary() {
        let validated = ValidatedContractBundle::decode(include_bytes!(
            "../../../fixtures/compiler/text-index/bundle.bin"
        ))
        .expect("V20 text-index bundle crosses the catalog trust boundary");
        assert_eq!(
            validated.bundle().format_version(),
            BUNDLE_FORMAT_VERSION_V20
        );
        assert_eq!(validated.bundle().grammar_version(), GRAMMAR_VERSION_V20);
        assert_eq!(validated.bundle().ir_version(), EXECUTABLE_IR_VERSION_V20);
    }

    #[test]
    fn long_pattern_v21_crosses_the_catalog_version_boundary() {
        let compiled = compile_contract_source(
            r#"
contract CatalogLongPattern version 1 {
  entity Experiment {
    key (scope: string<32>, experiment_id: u64)
    field name: string<500>
    pattern_index by_name(
      name,
      profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike),
      max_source_bytes 500,
      max_matched_bytes 9000,
      max_rows 65535,
      max_total_matched_bytes 268435456,
      max_grams_per_row 500,
      max_distinct_grams 65535,
      max_postings 1048576,
      max_postings_bytes 67108864,
      max_pattern_bytes 500,
      max_pattern_atoms 500,
      max_candidates 65535,
      max_verification_bytes 268435456,
      max_results 65534,
      staleness_slo 60,
      replay_age_seconds 86400,
      replay_bytes 1073741824,
      replay_backlog 100000,
      retained_generations 8
    )
  }
}
"#,
        )
        .expect("V21 long-pattern contract compiles");
        let validated = ValidatedContractBundle::from_compiler_bundle(compiled)
            .expect("V21 bundle crosses the catalog trust boundary");
        assert_eq!(
            validated.bundle().format_version(),
            BUNDLE_FORMAT_VERSION_V21
        );
        assert_eq!(validated.bundle().grammar_version(), GRAMMAR_VERSION_V21);
        assert_eq!(validated.bundle().ir_version(), EXECUTABLE_IR_VERSION_V21);
    }

    #[test]
    fn secret_reveal_v11_bundle_is_catalog_validated_with_exact_plan_metadata() {
        let validated = ValidatedContractBundle::decode(include_bytes!(
            "../../../fixtures/compiler/secret-reveal/bundle.bin"
        ))
        .expect("the pinned V11 reveal bundle must cross the catalog trust boundary");
        assert_eq!(
            validated.bundle().format_version(),
            BUNDLE_FORMAT_VERSION_V11
        );
        assert_eq!(validated.bundle().commands()[0].secret_reveals().len(), 1);
    }

    #[test]
    fn cascade_v13_bundle_activates_with_runtime_support() {
        let validated = ValidatedContractBundle::decode(include_bytes!(
            "../../../fixtures/compiler/cascade/bundle.bin"
        ))
        .expect("WP-626 activates the accepted V13 cascade runtime");
        assert_eq!(
            validated.bundle().format_version(),
            BUNDLE_FORMAT_VERSION_V13
        );
    }

    #[test]
    fn startup_reclassifies_only_broken_or_over_limit_active_lineage() {
        for kind in [
            CatalogErrorKind::ActiveCatalogMismatch,
            CatalogErrorKind::InvalidHistoricalEvidence,
            CatalogErrorKind::LineageBundleCountLimit,
            CatalogErrorKind::LineageCanonicalBytesLimit,
            CatalogErrorKind::LineageMaterializationProofLimit,
        ] {
            assert_eq!(
                map_stored_lineage_error(CatalogError::new(kind)).kind(),
                CatalogErrorKind::InvalidHistoricalEvidence
            );
        }

        for kind in [
            CatalogErrorKind::InvalidBundle,
            CatalogErrorKind::UnsupportedBundleVersion,
            CatalogErrorKind::InvalidCommandRegistry,
            CatalogErrorKind::IncompatibleContract,
            CatalogErrorKind::BundleIdentityConflict,
            CatalogErrorKind::UnknownExecutablePlan,
            CatalogErrorKind::InvalidHistoricalKey,
            CatalogErrorKind::Storage,
        ] {
            assert_eq!(
                map_stored_lineage_error(CatalogError::new(kind)).kind(),
                kind
            );
        }
    }
}
