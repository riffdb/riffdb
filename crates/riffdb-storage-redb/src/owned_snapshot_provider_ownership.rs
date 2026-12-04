//! Native source ownership charged before retaining it in an exact provider.

use riffdb_storage_api::{StorageError, StorageErrorKind};
use riffdb_types::exact_provider_budget_v1::{ProviderBudget, SharedOwnershipCharge};

use super::RedbOwnedSnapshot;
use crate::error::storage_error;
use crate::store::RedbReadAccess;

static NATIVE_PROVIDER_ADMISSION: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// One bounded numerical plan covers both provider discovery and attachment.
/// Lock order is global admission, stable sharing-family guards, then engine
/// attachment guards and provider accounting.
pub(crate) fn native_provider_admission_gate()
-> Result<std::sync::MutexGuard<'static, ()>, StorageError> {
    NATIVE_PROVIDER_ADMISSION
        .lock()
        .map_err(|_| storage_error(StorageErrorKind::Unavailable))
}

pub(crate) struct ProviderSnapshotOwnership {
    // The final retirement ticket also retains this fixed source charge.
    // Actual engine owners separately share each physical cache charge.
    _source: SharedOwnershipCharge,
    // Last: queued native descriptors retain the numerical source charge until
    // bounded retirement has released their actual physical allocations.
    _retirement: crate::locator_memory::LocatorOwner,
}

impl ProviderSnapshotOwnership {
    pub(crate) fn belongs_to(&self, budget: &ProviderBudget) -> bool {
        self._source.belongs_to(budget)
    }

    pub(crate) fn admit(
        access: &RedbReadAccess,
        derived_engine: Option<
            &riffdb_types::OwnedCapacitySharedV1<crate::engine_owner::EngineOwner<redb::Database>>,
        >,
        budget: &ProviderBudget,
    ) -> Result<riffdb_types::OwnedCapacitySharedV1<Self>, StorageError> {
        let root = match access {
            RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) => (root).clone(),
            RedbReadAccess::Composite(view) => view.checkpoint_root_shared(),
        };
        let primary_engine = root
            .engine_custody()
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        let resolver = root.history_resolver_shared();
        let resolver_bound = resolver
            .map(|resolver| {
                u64::try_from(resolver.retained_charge_bound())
                    .map_err(|_| storage_error(StorageErrorKind::LimitExceeded))
            })
            .transpose()?;
        let view_metadata = match access {
            RedbReadAccess::Composite(view) => Some(view.as_ref()),
            _ => None,
        };
        // Only this newly allocated source capsule is unique. Actual engines,
        // cached root handles, extent custody and views own shared attachments.
        let allowance: u64 = 32 * 1024;
        // Reserve final-release ownership before attaching any provider charge.
        // This uses the existing native owner quota and allocation-free queue.
        let retirement = crate::locator_memory::LocatorOwner::try_new_with_bytes(
            &crate::locator_memory::NativeLocatorPool::global(),
            crate::locator_memory::LocatorAllocationClass::Ordinary,
            std::mem::size_of::<ProviderSnapshotOwnership>() + 64,
        )?;
        let _admission = native_provider_admission_gate()?;
        // Two closed sharing domains at most: original receipt sources and the
        // composite overlay. Each admission consults cached physical counters.
        let mut families = match access {
            RedbReadAccess::Composite(view) => [
                view.changelog_suffix()
                    .provider_ownership_family()?
                    .cloned(),
                view.overlay().provider_ownership_family().cloned(),
            ],
            _ => [None, None],
        };
        if matches!(&families, [Some(first), Some(second)] if first.same_family(second)) {
            families[1] = None;
        }
        let [first, second] = &families;
        let mut family_guards = [
            first
                .as_ref()
                .map(|family| {
                    family
                        .lock()
                        .map_err(|_| storage_error(StorageErrorKind::Unavailable))
                })
                .transpose()?,
            second
                .as_ref()
                .map(|family| {
                    family
                        .lock()
                        .map_err(|_| storage_error(StorageErrorKind::Unavailable))
                })
                .transpose()?,
        ];
        let family_needed = family_guards
            .iter()
            .flatten()
            .try_fold(0_u64, |bytes, family| {
                let needed = family
                    .provider_ownership_needed(budget)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
                bytes
                    .checked_add(needed)
                    .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))
            })?;
        let primary_needed = primary_engine.provider_ownership_needed(budget)?;
        let derived_needed = match derived_engine {
            Some(derived) if !primary_engine.is_writable_owner(derived) => {
                derived.provider_ownership_needed(budget)?
            }
            _ => 0,
        };
        let root_needed = root.provider_metadata_needed(budget)?;
        let resolver_needed = resolver
            .zip(resolver_bound)
            .map(|(resolver, bound)| {
                resolver
                    .provider_metadata_cell()
                    .provider_ownership_needed(bound, budget)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            })
            .transpose()?
            .unwrap_or(0);
        let view_needed = view_metadata
            .map(|view| view.provider_metadata_needed(budget))
            .transpose()?
            .unwrap_or(0);
        let total = allowance
            .checked_add(family_needed)
            .and_then(|bytes| bytes.checked_add(primary_needed))
            .and_then(|bytes| bytes.checked_add(derived_needed))
            .and_then(|bytes| bytes.checked_add(root_needed))
            .and_then(|bytes| bytes.checked_add(resolver_needed))
            .and_then(|bytes| bytes.checked_add(view_needed))
            .ok_or_else(|| storage_error(StorageErrorKind::LimitExceeded))?;
        // The entire incremental plan fits before its first immutable lifecycle
        // attachment. Every later operation only splits this admitted allowance.
        let mut work = budget
            .reserve(total)
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        let [first, second] = &mut family_guards;
        let first_plan = first
            .as_mut()
            .map(|family| {
                family
                    .prepare_provider_ownership(&mut work, budget)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            })
            .transpose()?;
        let second_plan = second
            .as_mut()
            .map(|family| {
                family
                    .prepare_provider_ownership(&mut work, budget)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            })
            .transpose()?;
        let family_plans = [first_plan, second_plan];
        // Keep both bounded engine slots locked and all new charges PRIVATE
        // until every remaining plan piece has passed its fallible preparation.
        let primary_plan = primary_engine.prepare_provider_ownership_from(&mut work, budget)?;
        let derived_plan = match derived_engine {
            Some(derived) if !primary_engine.is_writable_owner(derived) => {
                Some(derived.prepare_provider_ownership_from(&mut work, budget)?)
            }
            _ => None,
        };
        let root_plan = root.prepare_provider_metadata_from(&mut work, budget)?;
        let resolver_plan = resolver
            .zip(resolver_bound)
            .map(|(resolver, bound)| {
                resolver
                    .provider_metadata_cell()
                    .prepare_provider_ownership_from(bound, &mut work, budget)
                    .map_err(|_| storage_error(StorageErrorKind::Unavailable))
            })
            .transpose()?;
        let view_plan = view_metadata
            .map(|view| view.prepare_provider_metadata_from(&mut work, budget))
            .transpose()?;
        let source = work
            .commit()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        retirement.attach_provider_charge(source.clone())?;
        // Allocate the complete source owner before the first visible cut.
        // Every remaining operation only transfers already prepared ownership.
        let ownership = riffdb_types::OwnedCapacitySharedV1::new(ProviderSnapshotOwnership {
            _source: source,
            _retirement: retirement,
        });
        for plan in family_plans.into_iter().flatten() {
            plan.commit();
        }
        primary_plan.commit();
        if let Some(derived_plan) = derived_plan {
            derived_plan.commit();
        }
        root_plan.commit();
        if let Some(plan) = resolver_plan {
            plan.commit();
        }
        if let Some(plan) = view_plan {
            plan.commit();
        }
        Ok(ownership)
    }
}

impl RedbOwnedSnapshot {
    pub(super) fn admit_provider_ownership_v1(
        &self,
        budget: &ProviderBudget,
    ) -> Result<riffdb_types::OwnedCapacitySharedV1<ProviderSnapshotOwnership>, StorageError> {
        if let Some(ownership) = &self.provider_ownership {
            if ownership.belongs_to(budget) {
                return Ok((ownership).clone());
            }
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        self.verify_snapshot_custody()?;
        if self.derived.is_some() != self._derived_engine.is_some() {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        ProviderSnapshotOwnership::admit(&self.access, self._derived_engine.as_ref(), budget)
    }

    /// First-party exact providers retain native source ownership in the same
    /// aggregate budget as their own state.
    #[doc(hidden)]
    pub fn with_provider_ownership_admitted_v1(
        mut self,
        budget: &ProviderBudget,
    ) -> Result<Self, StorageError> {
        let ownership = self.admit_provider_ownership_v1(budget)?;
        self.provider_ownership = Some(ownership);
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    include!("owned_snapshot_overlay_ownership_tests.rs");
    include!("owned_snapshot_metadata_ownership_tests.rs");
    include!("owned_snapshot_root_weak_tests.rs");
    use super::*;
    use crate::locator_memory::LocatorAllocationClass;
    use riffdb_storage_api::OwnedSnapshotReader;
    use riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES;

    fn fixture() -> (
        crate::test_path::ScopedDirectory,
        crate::RedbStore,
        RedbOwnedSnapshot,
    ) {
        let (segment, bytes) = crate::derived::follower_indexes::segment(
            vec![crate::derived::follower_indexes::capsule(
                riffdb_types::CommitSequence::first(),
            )],
            None,
        );
        let scope = crate::test_path::ScopedDirectory::new("provider-native-generation");
        let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
        store.initialize_database(segment.database_id()).unwrap();
        let write = store.shared.database.begin_write().unwrap();
        write
            .open_table(crate::layout::COMMITS)
            .unwrap()
            .insert(
                crate::keys::encode_application_sequence_key(riffdb_types::CommitSequence::first())
                    .as_slice(),
                bytes.as_bytes(),
            )
            .unwrap();
        // ADR-0420: the segment's locator rows commit with its COMMITS row.
        crate::command_locators::insert_segment_rows(
            &write,
            &crate::command_locators::segment_rows(&segment).unwrap(),
        )
        .unwrap();
        write.commit().unwrap();
        store.shared.republish_test_root().unwrap();
        let ports = crate::RedbOperationalPorts {
            shared: store.shared.clone(),
        };
        let snapshot = ports.open_owned_snapshot().unwrap();
        drop(ports);
        (scope, store, snapshot)
    }

    fn checkpoint_composite_fixture() -> (
        crate::test_path::ScopedDirectory,
        crate::RedbStore,
        RedbOwnedSnapshot,
        crate::checkpoint_root::CheckpointRootOwner,
    ) {
        use crate::derived::follower_indexes::{capsule, segment};
        use riffdb_types::{AdministrationSequence, CommitSequence};
        let first = CommitSequence::first();
        let second = CommitSequence::new(2).unwrap();
        let (base_segment, base_bytes) = segment(vec![capsule(first)], None);
        let (suffix_segment, suffix_bytes) =
            segment(vec![capsule(second)], Some(base_segment.segment_digest()));
        let scope = crate::test_path::ScopedDirectory::new("provider-checkpoint-composite");
        let mut store = crate::RedbStore::open(scope.join("db.redb")).unwrap();
        // A Fresh V3 store; the base command and its allocators are planted
        // under one direct receipt, so the receipt tail covers them.
        store
            .initialize_database(base_segment.database_id())
            .unwrap();
        let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
            &store.shared.database,
            crate::RedbCommitProfile::Standard,
            riffdb_storage_api::ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        )
        .unwrap();
        write
            .open_table(crate::layout::COMMITS)
            .unwrap()
            .insert(
                crate::keys::encode_application_sequence_key(first).as_slice(),
                base_bytes.as_bytes(),
            )
            .unwrap();
        let application = crate::codec::encode_application_sequence_allocator_v1(
            riffdb_storage_api::ApplicationSequenceAllocator::Next(second),
        )
        .unwrap();
        let administration = crate::codec::encode_administration_sequence_allocator_v1(
            riffdb_storage_api::AdministrationSequenceAllocator::Next(
                AdministrationSequence::new(3).unwrap(),
            ),
        )
        .unwrap();
        {
            let mut metadata = write.open_table(crate::layout::META).unwrap();
            metadata
                .insert(
                    crate::layout::META_APPLICATION_SEQUENCE,
                    application.as_bytes(),
                )
                .unwrap();
            metadata
                .insert(
                    crate::layout::META_ADMINISTRATION_SEQUENCE,
                    administration.as_bytes(),
                )
                .unwrap();
        }
        write.finish().unwrap().commit_for_test().unwrap();
        store
            .shared
            .register_history_resolver(base_segment.database_id());
        let ports = crate::RedbOperationalPorts {
            shared: store.shared.clone(),
        };
        let root = ports.begin_read().unwrap().into_shared().unwrap();
        let base_view = riffdb_types::OwnedCapacitySharedV1::new(
            crate::composite_view::RedbCompositeViewBuilder::from_root(root.clone(), [0; 32])
                .unwrap()
                .freeze(),
        );
        let database_id = base_segment.database_id();
        let mut stage =
            crate::composite_view::RedbCompositeMutationStage::from_published(&base_view).unwrap();
        let next_application = crate::codec::encode_application_sequence_allocator_v1(
            riffdb_storage_api::ApplicationSequenceAllocator::Next(CommitSequence::new(3).unwrap()),
        )
        .unwrap();
        let next_administration = crate::codec::encode_administration_sequence_allocator_v1(
            riffdb_storage_api::AdministrationSequenceAllocator::Next(
                AdministrationSequence::new(5).unwrap(),
            ),
        )
        .unwrap();
        for (key, prior, next) in [
            (
                crate::layout::META_APPLICATION_SEQUENCE,
                application.as_bytes(),
                next_application.as_bytes(),
            ),
            (
                crate::layout::META_ADMINISTRATION_SEQUENCE,
                administration.as_bytes(),
                next_administration.as_bytes(),
            ),
        ] {
            stage
                .apply(
                    &crate::journal::JournalMutation::replace(
                        crate::journal::JournalTable::Meta,
                        key.as_bytes().to_vec(),
                        prior,
                        next.to_vec(),
                    )
                    .unwrap(),
                )
                .unwrap();
        }
        stage
            .apply(
                &crate::journal::JournalMutation::put(
                    crate::journal::JournalTable::Commits,
                    crate::keys::encode_application_sequence_key(second).to_vec(),
                    suffix_bytes.as_bytes().to_vec(),
                )
                .unwrap(),
            )
            .unwrap();
        let _ = suffix_segment;
        let view = stage
            .seal_encoded_frame(
                riffdb_storage_api::CompositeFrameKindV1::Command,
                database_id,
                Some(first),
                Some(second),
                AdministrationSequence::new(2),
                AdministrationSequence::new(4),
                1,
                suffix_bytes.as_bytes().len(),
                [0; 32],
                [1; 32],
            )
            .unwrap();
        let snapshot = RedbOwnedSnapshot::from_read_access(RedbReadAccess::Composite(
            riffdb_types::OwnedCapacitySharedV1::new(view),
        ));
        (scope, store, snapshot, root)
    }

    // req: OQ-040, TXN-042, STO-032
    #[test]
    fn separate_provider_sources_share_one_physical_engine_cache_owner() {
        use riffdb_storage_api::AuthoritativePointReader;
        const SOURCE_CONTROL_ROOM: u64 = 64 * 1024;
        let (_scope, store, snapshot) = fixture();
        let command = crate::command_authority::command_member_at_access(
            &snapshot.access,
            riffdb_types::CommitSequence::first(),
        )
        .unwrap()
        .unwrap();
        let outcome = command.base().outcome().clone();
        let provenance = command.base().provenance().clone();
        drop(command);
        let budget = ProviderBudget::new();
        let first = snapshot
            .with_provider_ownership_admitted_v1(&budget)
            .unwrap();
        let before = budget.observation().unwrap();
        // The second source shares the exact existing root and actual engine. Only its separate bounded control owner is new.
        let second = RedbOwnedSnapshot::from_read_access(first.access.clone());
        let other_build = budget
            .reserve(
                EXACT_PROVIDER_BUDGET_BYTES
                    - before.fixed_owner_bytes
                    - before.owned_bytes
                    - before.reserved_bytes
                    - SOURCE_CONTROL_ROOM,
            )
            .unwrap();
        let second = second
            .with_provider_ownership_admitted_v1(&budget)
            .expect("the same physical engine cache has already been admitted");
        let after = budget.observation().unwrap();
        assert!(after.owned_bytes >= before.owned_bytes);
        assert!(after.owned_bytes - before.owned_bytes <= SOURCE_CONTROL_ROOM);
        drop(other_build);
        drop(first);
        drop(store);
        assert_eq!(
            second.read_stored_outcome(outcome.identity()).unwrap(),
            Some(outcome)
        );
        assert_eq!(
            second.read_provenance(provenance.provenance_id()).unwrap(),
            Some(provenance)
        );
        assert!(budget.observation().unwrap().owned_bytes > 0);
        drop(second);
        let pool = crate::locator_memory::NativeLocatorPool::global();
        for _ in 0..4096 {
            if budget.observation().unwrap().owned_bytes == 0 {
                break;
            }
            pool.drain_retired_step();
        }
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040, TXN-042
    #[test]
    fn foreign_provider_graph_cannot_reuse_an_attached_engine_charge() {
        let (_scope, _store, snapshot) = fixture();
        let first = ProviderBudget::new();
        let owner = snapshot
            .clone()
            .with_provider_ownership_admitted_v1(&first)
            .unwrap();
        let before = first.observation().unwrap().owned_bytes;
        let foreign = ProviderBudget::new();
        assert_eq!(
            snapshot
                .with_provider_ownership_admitted_v1(&foreign)
                .err()
                .unwrap()
                .kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(foreign.observation().unwrap().owned_bytes, 0);
        assert_eq!(foreign.observation().unwrap().reserved_bytes, 0);
        assert_eq!(first.observation().unwrap().owned_bytes, before);
        drop(owner);
    }

    // req: OQ-040, TXN-042
    #[test]
    fn provider_native_snapshot_pressure_refuses_without_retaining_a_source() {
        let (_scope, _store, snapshot) = fixture();
        let budget = ProviderBudget::new();
        let fixed = budget.observation().unwrap().fixed_owner_bytes;
        let occupied = budget.reserve(EXACT_PROVIDER_BUDGET_BYTES - fixed).unwrap();
        assert_eq!(
            snapshot
                .with_provider_ownership_admitted_v1(&budget)
                .err()
                .unwrap()
                .kind(),
            StorageErrorKind::Unavailable
        );
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        drop(occupied);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    // req: OQ-040, TXN-042
    #[test]
    fn provider_source_charge_survives_bounded_native_descriptor_retirement() {
        use crate::locator_memory::{
            ChargedLocatorAllocation, LocatorOwner, LocatorRetireContents, NativeLocatorPool,
        };
        struct DeferredSource {
            remaining: usize,
        }
        impl LocatorRetireContents for DeferredSource {
            fn retire_one(&mut self) -> bool {
                self.remaining = self.remaining.saturating_sub(1);
                self.remaining == 0
            }
        }
        let pool = NativeLocatorPool::isolated_for_tests();
        let native = ChargedLocatorAllocation::try_new(
            &pool,
            LocatorAllocationClass::Ordinary,
            2048,
            || Ok(DeferredSource { remaining: 513 }),
        )
        .unwrap();
        let budget = ProviderBudget::new();
        let source = budget.reserve(512).unwrap().commit().unwrap();
        let retirement = LocatorOwner::try_new(&pool, LocatorAllocationClass::Ordinary).unwrap();
        retirement.attach_provider_charge(source.clone()).unwrap();
        let ownership = ProviderSnapshotOwnership {
            _source: source,
            _retirement: retirement,
        };
        drop(native);
        drop(ownership);
        assert_eq!(budget.observation().unwrap().owned_bytes, 512);
        assert!(pool.drain_retired_step());
        assert_eq!(
            budget.observation().unwrap().owned_bytes,
            512,
            "final source release cannot uncharge physical descriptors still in bounded retirement"
        );
        for _ in 0..8 {
            pool.drain_retired_step();
        }
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
    }
}
