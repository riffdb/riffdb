//! Closed private source conversion workspace, admitted before allocation.
use super::*;
use riffdb_types::{
    OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1, OwnedCapacityInspectionV1,
    exact_provider_budget_v1::{ProviderBudget, Reservation},
};
use std::{
    mem::{align_of, size_of},
    ops::Deref,
};

pub(super) struct SourceRowsWork {
    budget: ProviderBudget,
    generation: Option<ProjectionGeneration>,
    has_prior_epoch: bool,
    // Last: callers' guarded source data is destroyed before work release.
    work: Reservation,
}
pub(super) struct GuardedSourceRows<T> {
    rows: T,
    work: SourceRowsWork,
}
impl<T> GuardedSourceRows<T> {
    pub(super) fn into_parts(self) -> (T, SourceRowsWork) {
        (self.rows, self.work)
    }

    pub(super) const fn reserved_bytes(&self) -> u64 {
        self.work.work.reserved_bytes()
    }
}
impl<T> Deref for GuardedSourceRows<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.rows
    }
}

fn tree<K, V>(count: usize) -> Result<u64, RebuildFailure> {
    let bytes = size_of::<K>()
        .checked_add(size_of::<V>())
        .and_then(|bytes| bytes.checked_mul(11))
        .and_then(|bytes| bytes.checked_add(256 + align_of::<K>() + align_of::<V>()))
        .and_then(|node| {
            count
                .checked_add(1)
                .and_then(|count| count.checked_mul(node))
        })
        .and_then(|bytes| bytes.checked_mul(2))
        .and_then(|bytes| bytes.checked_add(4096))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or(RebuildFailure::Transient)?;
    Ok(bytes)
}
impl SourceRowsWork {
    pub(super) fn new(budget: &ProviderBudget) -> Result<Self, RebuildFailure> {
        Self::new_inner(budget, None, false)
    }

    pub(super) fn new_for_generation(
        budget: &ProviderBudget,
        generation: ProjectionGeneration,
        has_prior_epoch: bool,
    ) -> Result<Self, RebuildFailure> {
        Self::new_inner(budget, Some(generation), has_prior_epoch)
    }

    fn new_inner(
        budget: &ProviderBudget,
        generation: Option<ProjectionGeneration>,
        has_prior_epoch: bool,
    ) -> Result<Self, RebuildFailure> {
        let initial = OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1 + 32 * 1024;
        let work = budget.reserve(initial).map_err(|_| {
            if let Some(generation) = generation
                && budget
                    .usable_limit_bytes()
                    .is_ok_and(|usable| initial > usable)
            {
                RebuildFailure::Capacity(generation)
            } else {
                RebuildFailure::Transient
            }
        })?;
        Ok(Self {
            budget: budget.clone(),
            generation,
            has_prior_epoch,
            work,
        })
    }

    fn sole_rebuild_exhausted(&self) -> bool {
        // The exact-provider runtime holds one permanent `CUSTODY_WORK_BYTES`
        // reservation for checkpoint directory custody across the daemon's
        // lifetime; exclude that fixed runtime overhead when checking whether
        // any other work is competing for the shared provider budget.
        let fixed_runtime_reserved = self
            .work
            .reserved_bytes()
            .saturating_add(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES);
        !self.has_prior_epoch
            && self.budget.observation().is_ok_and(|obs| {
                obs.reserved_bytes <= fixed_runtime_reserved
                    && obs.active_owners <= 1
                    && obs.retiring_owners == 0
            })
    }

    pub(super) fn classify_storage_admission_error(
        &self,
        error: riffdb_storage_api::StorageError,
        generation: ProjectionGeneration,
    ) -> RebuildFailure {
        match error.kind() {
            riffdb_storage_api::StorageErrorKind::LimitExceeded => {
                RebuildFailure::Capacity(generation)
            }
            riffdb_storage_api::StorageErrorKind::Unavailable => {
                // Storage reads (key page, policy admission, or record load)
                // map `BudgetUnavailable` to `StorageErrorKind::Unavailable`.
                // When this rebuild is the sole owner of all admitted bytes
                // and less than one scan window remains in the whole budget,
                // retrying at the same frontier cannot succeed.
                const STORAGE_READ_HEADROOM_BYTES: u64 = 64 * 1024 * 1024;
                let near_whole_budget = self
                    .budget
                    .usable_limit_bytes()
                    .ok()
                    .zip(self.budget.observation().ok())
                    .is_some_and(|(usable_limit, obs)| {
                        obs.reserved_bytes
                            .saturating_add(obs.owned_bytes)
                            .saturating_add(STORAGE_READ_HEADROOM_BYTES)
                            >= usable_limit
                    });
                if self.sole_rebuild_exhausted() && near_whole_budget {
                    RebuildFailure::Capacity(generation)
                } else {
                    RebuildFailure::Transient
                }
            }
            _ => RebuildFailure::Integrity,
        }
    }

    fn classify_reservation_failure(&self, requested_bytes: u64) -> RebuildFailure {
        let Some(generation) = self.generation else {
            return RebuildFailure::Transient;
        };
        let Ok(usable_limit) = self.budget.usable_limit_bytes() else {
            return RebuildFailure::Transient;
        };
        let exceeds_whole_budget = match self.work.reserved_bytes().checked_add(requested_bytes) {
            Some(total_needed) => total_needed > usable_limit,
            None => true,
        };
        if exceeds_whole_budget || self.sole_rebuild_exhausted() {
            return RebuildFailure::Capacity(generation);
        }
        RebuildFailure::Transient
    }

    fn classify_overflow(&self) -> RebuildFailure {
        self.generation
            .map_or(RebuildFailure::Transient, RebuildFailure::Capacity)
    }

    fn grow(&mut self, bytes: u64) -> Result<(), RebuildFailure> {
        let additional = self
            .budget
            .reserve(bytes)
            .map_err(|_| self.classify_reservation_failure(bytes))?;
        self.work
            .absorb(additional)
            .map_err(|_| RebuildFailure::Transient)
    }
    pub(super) fn reserve_policy(
        &mut self,
        policy: &riffdb_policy::PolicyScopedView,
        entity: riffdb_types::EntityTypeId,
        row: &riffdb_types::CanonicalRecord,
    ) -> Result<(), RebuildFailure> {
        let bytes = policy
            .provider_work_bound_v1(
                entity,
                row,
                self.work
                    .inspection_scope()
                    .map_err(|_| RebuildFailure::Transient)?,
            )
            .map_err(|_| RebuildFailure::Transient)?;
        self.grow(bytes)
    }
    pub(super) fn reserve_tree<K, V>(&mut self, count: usize) -> Result<(), RebuildFailure> {
        self.grow(tree::<K, V>(count)?)
    }
    pub(super) fn key_decode(
        &self,
        key_bytes: usize,
        components: usize,
    ) -> Result<Reservation, RebuildFailure> {
        // Decoding builds bounded scalar components and a copied entity key;
        // subsequent temporary key/target clones live inside this work scope.
        let bytes = components
            .checked_mul(size_of::<CanonicalValue>())
            .and_then(|bytes| bytes.checked_mul(8))
            .and_then(|bytes| {
                key_bytes
                    .checked_mul(8)
                    .and_then(|keys| bytes.checked_add(keys))
            })
            .and_then(|bytes| bytes.checked_add(32 * 1024))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or(RebuildFailure::Transient)?;
        self.budget
            .reserve(bytes)
            .map_err(|_| RebuildFailure::Transient)
    }
    pub(super) fn reserve_row(
        &mut self,
        fields: &CanonicalRecord,
        profiles: usize,
        outputs: usize,
        key_bytes: usize,
    ) -> Result<(), RebuildFailure> {
        // Census scratch was admitted by new(). Canonical values have no shared
        // children; inspect capacities independently of their encoded size.
        let report = OwnedCapacityInspectionV1::preview(
            fields,
            self.work
                .inspection_scope()
                .map_err(|_| RebuildFailure::Transient)?,
        )
        .map_err(|_| RebuildFailure::Transient)?;
        if !report.shared_allocations().is_empty() {
            return Err(RebuildFailure::Transient);
        }
        let heap = report.unshared_bytes();
        drop(report);
        // Values dictionary, reference cells, projected output, text/filter
        // copies and mutation conversion overlap within the same bounded pass.
        // Six complete native value forests cover their private deep copies.
        let bytes = heap
            .checked_mul(6)
            .and_then(|bytes| {
                bytes.checked_add(tree::<FieldId, CanonicalValue>(fields.len()).ok()?)
            })
            .and_then(|bytes| {
                bytes.checked_add(tree::<FieldId, ExactReferenceCellV1>(profiles).ok()?)
            })
            .and_then(|bytes| {
                outputs
                    .checked_mul(size_of::<(FieldId, CanonicalValue)>())
                    .and_then(|slots| slots.checked_mul(4))
                    .and_then(|slots| u64::try_from(slots).ok())
                    .and_then(|slots| bytes.checked_add(slots))
            })
            .and_then(|bytes| bytes.checked_add(tree::<EntityKey, ExactTextSourceRow>(2).ok()?))
            .and_then(|bytes| {
                bytes.checked_add(tree::<EntityKey, ExactPredicateProviderRowV1>(2).ok()?)
            })
            .and_then(|bytes| {
                key_bytes
                    .checked_mul(8)
                    .and_then(|keys| u64::try_from(keys).ok())
                    .and_then(|keys| bytes.checked_add(keys))
            })
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| self.classify_overflow())?;
        self.grow(bytes)
    }

    /// Reserves conservative native capacity for one retained row in
    /// `read_complete_tokenized_partition` (`BTreeMap<EntityKey, (Vec<(FieldId, String)>,
    /// CanonicalRecord)>` followed by `Vec<TokenizedTextMutationV1>`).
    pub(super) fn reserve_tokenized_row(
        &mut self,
        fields: &CanonicalRecord,
        text_fields: usize,
        outputs: usize,
        key_bytes: usize,
    ) -> Result<(), RebuildFailure> {
        let report = OwnedCapacityInspectionV1::preview(
            fields,
            self.work
                .inspection_scope()
                .map_err(|_| RebuildFailure::Transient)?,
        )
        .map_err(|_| RebuildFailure::Transient)?;
        if !report.shared_allocations().is_empty() {
            return Err(RebuildFailure::Transient);
        }
        let heap = report.unshared_bytes();
        drop(report);
        // Amortized BTreeMap node overhead per entry (worst-case 50% fill factor
        // across B=6 nodes, >2x margin; initial root node is reserved upfront via
        // `reserve_tree`), plus Vec growth slack for text fields, output record,
        // `TokenizedTextMutationV1`, key copies, and three native value forests
        // (`heap` already carries `allocation_upper_bound`'s 2x + 256 slack per
        // allocation, and tokenized retention keeps only text + output subsets
        // then moves them into `TokenizedTextMutationV1`).
        let tree_entry = size_of::<EntityKey>()
            .checked_add(size_of::<(Vec<(FieldId, String)>, CanonicalRecord)>())
            .and_then(|entry| entry.checked_mul(4))
            .and_then(|entry| entry.checked_add(128))
            .and_then(|entry| u64::try_from(entry).ok())
            .ok_or_else(|| self.classify_overflow())?;
        let text_slots = text_fields
            .checked_mul(size_of::<(FieldId, String)>())
            .and_then(|slots| slots.checked_mul(4))
            .and_then(|slots| u64::try_from(slots).ok())
            .ok_or_else(|| self.classify_overflow())?;
        let output_slots = outputs
            .checked_mul(size_of::<(FieldId, CanonicalValue)>())
            .and_then(|slots| slots.checked_mul(4))
            .and_then(|slots| u64::try_from(slots).ok())
            .ok_or_else(|| self.classify_overflow())?;
        let mutation_slots = size_of::<TokenizedTextMutationV1>()
            .checked_mul(4)
            .and_then(|slots| u64::try_from(slots).ok())
            .ok_or_else(|| self.classify_overflow())?;
        let key_copies = key_bytes
            .checked_mul(8)
            .and_then(|keys| u64::try_from(keys).ok())
            .ok_or_else(|| self.classify_overflow())?;
        let bytes = heap
            .checked_mul(3)
            .and_then(|bytes| bytes.checked_add(tree_entry))
            .and_then(|bytes| bytes.checked_add(text_slots))
            .and_then(|bytes| bytes.checked_add(output_slots))
            .and_then(|bytes| bytes.checked_add(mutation_slots))
            .and_then(|bytes| bytes.checked_add(key_copies))
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| self.classify_overflow())?;
        self.grow(bytes)
    }
    pub(super) fn reserve_keys<'a>(
        &mut self,
        keys: impl Iterator<Item = &'a EntityKey>,
    ) -> Result<(), RebuildFailure> {
        for key in keys {
            self.reserve_key(key.as_bytes().len())?;
        }
        Ok(())
    }
    pub(super) fn reserve_key(&mut self, key_bytes: usize) -> Result<(), RebuildFailure> {
        let bytes =
            tree::<EntityKey, Option<riffdb_storage_api::AdmittedProviderEntityRecordV1>>(2)?
                .checked_add(
                    u64::try_from(size_of::<EntityKey>() * 8)
                        .map_err(|_| RebuildFailure::Transient)?,
                )
                .and_then(|bytes| {
                    u64::try_from(key_bytes)
                        .ok()
                        .and_then(|keys| keys.checked_mul(8))
                        .and_then(|keys| bytes.checked_add(keys))
                })
                .ok_or(RebuildFailure::Transient)?;
        self.grow(bytes)
    }
    pub(super) fn guard<T>(self, rows: T) -> GuardedSourceRows<T> {
        GuardedSourceRows { rows, work: self }
    }
}
