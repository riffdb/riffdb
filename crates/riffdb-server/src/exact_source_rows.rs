//! Closed private source conversion workspace, admitted before allocation.
use super::*;
use riffdb_types::{
    OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1, OwnedCapacityInspectionV1,
    exact_provider_budget_v1::{BudgetReserveFailure, ProviderBudget, Reservation},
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
        let work = budget.try_reserve_observed(initial).map_err(|failure| {
            if let Some(generation) = generation
                && !failure.refused
                && initial > failure.usable_limit_bytes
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

    fn classify_observed_failure(
        &self,
        requested_bytes: u64,
        failure: BudgetReserveFailure,
    ) -> RebuildFailure {
        let Some(generation) = self.generation else {
            return RebuildFailure::Transient;
        };
        if failure.refused {
            return RebuildFailure::Transient;
        }
        // 1. This rebuild's own accumulated row work plus the requested bytes
        //    cannot fit inside the whole usable provider budget regardless of
        //    what other work exists.
        let self_exceeds_whole_budget = self
            .work
            .reserved_bytes()
            .checked_add(requested_bytes)
            .is_none_or(|needed| needed > failure.usable_limit_bytes);
        if self_exceeds_whole_budget {
            return RebuildFailure::Capacity(generation);
        }
        // 2. Atomic sole-rebuild check using the counters captured under the
        //    exact same accounting lock that refused admission: when no other
        //    reservations (beyond the daemon's fixed `CUSTODY_WORK_BYTES`), no
        //    other provider owners, and no prior epoch on this slot exist, AND
        //    `reserved + owned + requested` strictly exceeds `usable_limit`,
        //    every admitted byte belongs to this single rebuild.
        let fixed_runtime_reserved = self
            .work
            .reserved_bytes()
            .saturating_add(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES);
        let sole_exceeds_whole_budget = !self.has_prior_epoch
            && failure.counters.reserved_bytes <= fixed_runtime_reserved
            && failure.counters.active_owners <= 1
            && failure.counters.retiring_owners == 0
            && failure
                .counters
                .reserved_bytes
                .checked_add(failure.counters.owned_bytes)
                .and_then(|used| used.checked_add(requested_bytes))
                .is_none_or(|total| total > failure.usable_limit_bytes);
        if sole_exceeds_whole_budget {
            return RebuildFailure::Capacity(generation);
        }
        RebuildFailure::Transient
    }

    pub(super) fn classify_storage_admission_error(
        &self,
        error: riffdb_storage_api::StorageError,
        generation: ProjectionGeneration,
        before_refusal_seq: u32,
        call_scratch_cap: u64,
    ) -> RebuildFailure {
        match error.kind() {
            riffdb_storage_api::StorageErrorKind::LimitExceeded => {
                RebuildFailure::Capacity(generation)
            }
            riffdb_storage_api::StorageErrorKind::Unavailable => {
                // Only classify as `Capacity` when a real `ProviderBudget`
                // refusal occurred during this storage call AND the atomic
                // snapshot captured under the `Accounting` lock at refusal time
                // confirms sole ownership (`active_owners <= 1`,
                // `retiring_owners == 0`, `!has_prior_epoch`) with no competing
                // reservation beyond this call's bounded scratch.
                let Some(snapshot) = self.budget.last_refusal_since(before_refusal_seq) else {
                    return RebuildFailure::Transient;
                };
                let fixed_runtime_reserved = self
                    .work
                    .reserved_bytes()
                    .saturating_add(crate::exact_provider_checkpoint_custody::CUSTODY_WORK_BYTES);
                let max_expected_reserved = fixed_runtime_reserved.saturating_add(call_scratch_cap);
                let post_unwind_sole = self.budget.observation().is_ok_and(|obs| {
                    obs.reserved_bytes <= fixed_runtime_reserved
                        && obs.active_owners <= 1
                        && obs.retiring_owners == 0
                });
                if !self.has_prior_epoch
                    && snapshot.sole_owner
                    && snapshot.reserved_bytes_floor <= max_expected_reserved
                    && post_unwind_sole
                {
                    RebuildFailure::Capacity(generation)
                } else {
                    RebuildFailure::Transient
                }
            }
            _ => RebuildFailure::Integrity,
        }
    }

    /// Runs a fallible storage admission call with a 1-shot confirmation retry
    /// whenever the first failure looks like sole-rebuild budget exhaustion,
    /// eliminating any sub-scratch transient contention flake without masking
    /// genuine whole-budget refusal.
    pub(super) fn run_storage_admission<T>(
        &self,
        generation: ProjectionGeneration,
        call_scratch_cap: u64,
        mut op: impl FnMut() -> Result<T, riffdb_storage_api::StorageError>,
    ) -> Result<T, RebuildFailure> {
        let before_seq = self.budget.budget_refusal_seq();
        match op() {
            Ok(value) => Ok(value),
            Err(error) => {
                let first = self.classify_storage_admission_error(
                    error,
                    generation,
                    before_seq,
                    call_scratch_cap,
                );
                if matches!(first, RebuildFailure::Capacity(_)) {
                    let retry_seq = self.budget.budget_refusal_seq();
                    match op() {
                        Ok(value) => Ok(value),
                        Err(retry_error) => Err(self.classify_storage_admission_error(
                            retry_error,
                            generation,
                            retry_seq,
                            call_scratch_cap,
                        )),
                    }
                } else {
                    Err(first)
                }
            }
        }
    }

    fn classify_overflow(&self) -> RebuildFailure {
        self.generation
            .map_or(RebuildFailure::Transient, RebuildFailure::Capacity)
    }

    fn grow(&mut self, bytes: u64) -> Result<(), RebuildFailure> {
        let additional = self
            .budget
            .try_reserve_observed(bytes)
            .map_err(|failure| self.classify_observed_failure(bytes, failure))?;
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
