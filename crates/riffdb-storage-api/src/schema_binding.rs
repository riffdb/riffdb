//! IR-opaque durable ownership of persisted key schemas.

use std::num::NonZeroU64;

use riffdb_types::{ContractBundleHash, ContractLineage, ContractVersion, EntityTypeId, IndexId};

use crate::{ExecutablePlanRef, StorageValueError};

/// Deterministic physical layout epoch of one secondary index.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct IndexLayoutEpoch(NonZeroU64);

impl IndexLayoutEpoch {
    /// Wraps one non-zero deterministic index layout epoch.
    #[must_use]
    pub const fn new(value: NonZeroU64) -> Self {
        Self(value)
    }

    /// Returns the raw non-zero epoch.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Returns the underlying [`NonZeroU64`].
    #[must_use]
    pub const fn as_non_zero(self) -> NonZeroU64 {
        self.0
    }
}

/// Stable physical schema ownership for one persisted [`crate::StoredIndexEntryV2`].
///
/// Unlike [`DurableKeySchemaBindingV1`], this binding identifies the contract
/// lineage, owning entity type, index ID, and physical index layout epoch so
/// compatible contract evolutions and symbolic renames share secondary-index
/// entries without rewriting or spuriously tripping integrity checks.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurableIndexSchemaBindingV1 {
    lineage: ContractLineage,
    entity_type_id: EntityTypeId,
    index_id: IndexId,
    index_layout_epoch: IndexLayoutEpoch,
}

impl DurableIndexSchemaBindingV1 {
    /// Constructs an IR-opaque stable index-layout binding.
    #[must_use]
    pub const fn new(
        lineage: ContractLineage,
        entity_type_id: EntityTypeId,
        index_id: IndexId,
        index_layout_epoch: IndexLayoutEpoch,
    ) -> Self {
        Self {
            lineage,
            entity_type_id,
            index_id,
            index_layout_epoch,
        }
    }

    /// Borrows the exact contract lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Returns the stable owning entity type ID.
    #[must_use]
    pub const fn entity_type_id(&self) -> EntityTypeId {
        self.entity_type_id
    }

    /// Returns the stable index ID.
    #[must_use]
    pub const fn index_id(&self) -> IndexId {
        self.index_id
    }

    /// Returns the physical index layout epoch.
    #[must_use]
    pub const fn index_layout_epoch(&self) -> IndexLayoutEpoch {
        self.index_layout_epoch
    }

    /// Returns whether this binding matches the executing plan's lineage and key index ID.
    #[must_use]
    pub fn matches_plan_and_index(&self, plan: &ExecutablePlanRef, index_id: IndexId) -> bool {
        self.lineage == *plan.contract_lineage() && self.index_id == index_id
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.lineage
            .as_bytes()
            .len()
            .checked_add(4 + 4 + 4 + 8)
            .ok_or(StorageValueError::SizeOverflow)
    }
}

/// Exact immutable bundle whose key schema owns one persisted key post-image.
///
/// The entity or index owner ID is retained by the surrounding record. This
/// value selects the exact retained bundle without importing or interpreting IR.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurableKeySchemaBindingV1 {
    lineage: ContractLineage,
    contract_version: ContractVersion,
    bundle_hash: ContractBundleHash,
}

impl DurableKeySchemaBindingV1 {
    /// Constructs an exact IR-opaque retained-bundle reference.
    #[must_use]
    pub const fn new(
        lineage: ContractLineage,
        contract_version: ContractVersion,
        bundle_hash: ContractBundleHash,
    ) -> Self {
        Self {
            lineage,
            contract_version,
            bundle_hash,
        }
    }

    /// Derives the only binding accepted for post-images from this plan.
    #[must_use]
    pub fn from_plan(plan: &ExecutablePlanRef) -> Self {
        Self::new(
            plan.contract_lineage().clone(),
            plan.contract_version(),
            plan.contract_bundle_hash(),
        )
    }

    /// Borrows the exact contract lineage.
    #[must_use]
    pub const fn lineage(&self) -> &ContractLineage {
        &self.lineage
    }

    /// Returns the exact contract version.
    #[must_use]
    pub const fn contract_version(&self) -> ContractVersion {
        self.contract_version
    }

    /// Returns the immutable bundle hash.
    #[must_use]
    pub const fn bundle_hash(&self) -> ContractBundleHash {
        self.bundle_hash
    }

    /// Returns whether this binding is exactly the executing plan's bundle.
    #[must_use]
    pub fn matches_plan(&self, plan: &ExecutablePlanRef) -> bool {
        self.lineage == *plan.contract_lineage()
            && self.contract_version == plan.contract_version()
            && self.bundle_hash == plan.contract_bundle_hash()
    }

    pub(crate) fn semantic_bytes(&self) -> Result<usize, StorageValueError> {
        self.lineage
            .as_bytes()
            .len()
            .checked_add(4 + 8 + 32)
            .ok_or(StorageValueError::SizeOverflow)
    }
}
