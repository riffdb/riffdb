//! Process-local, bounded custody of a selected derived provider's V3 tail.
//! These pins grant reads only. Restart falls back to the validated checkpoint
//! and available history; no process-local claim is persisted as replay proof.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use riffdb_storage_api::{
    ChangelogCursorErrorV3, ChangelogHistoryPointV3, ChangelogHistoryStateV3, ChangelogLineageV3,
    ChangelogReceiptCursorV3, ReplicationSourceHoldIdV1, StorageError, StorageErrorKind,
};
use riffdb_types::CommitSequence;

use crate::error::storage_error;
use crate::store::RedbReadAccess;

const MAX_DERIVED_SOURCE_PINS: usize = 2048;
const MAX_ONLINE_MIGRATION_HOLDS: usize = 64;

struct Position {
    lineage: ChangelogLineageV3,
    point: ChangelogHistoryPointV3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OnlineMigrationHoldEntry {
    pub(crate) lineage: ChangelogLineageV3,
    pub(crate) point: ChangelogHistoryPointV3,
    pub(crate) application_frontier: Option<CommitSequence>,
}

#[derive(Default)]
struct Pins {
    live: Vec<Weak<Position>>,
    migration_holds: BTreeMap<ReplicationSourceHoldIdV1, OnlineMigrationHoldEntry>,
    // A reclamation reservation is conservative even when its engine outcome
    // is unknown. No later registration may retroactively veto that deletion.
    reserved_floor: Option<(ChangelogLineageV3, ChangelogHistoryPointV3)>,
}

#[derive(Default)]
pub(crate) struct DerivedSourcePins(Mutex<Pins>);

impl DerivedSourcePins {
    fn register(
        &self,
        lineage: ChangelogLineageV3,
        point: ChangelogHistoryPointV3,
    ) -> Result<Arc<Position>, StorageError> {
        let mut pins = self.0.lock().map_err(|_| integrity())?;
        if pins.reserved_floor.is_some_and(|(owner, floor)| {
            same_chain(owner, lineage) && point.sequence() < floor.sequence()
        }) {
            return Err(storage_error(StorageErrorKind::HistoryPruned));
        }
        pins.live.retain(|pin| pin.strong_count() != 0);
        if pins.live.len() == MAX_DERIVED_SOURCE_PINS {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        let position = Arc::new(Position { lineage, point });
        pins.live.push(Arc::downgrade(&position));
        Ok(position)
    }

    pub(crate) fn register_migration_hold(
        &self,
        hold_id: ReplicationSourceHoldIdV1,
        lineage: ChangelogLineageV3,
        point: ChangelogHistoryPointV3,
        application_frontier: Option<CommitSequence>,
    ) -> Result<(), StorageError> {
        let mut pins = self.0.lock().map_err(|_| integrity())?;
        if pins.reserved_floor.is_some_and(|(owner, floor)| {
            same_chain(owner, lineage) && point.sequence() < floor.sequence()
        }) {
            return Err(storage_error(StorageErrorKind::HistoryPruned));
        }
        if !pins.migration_holds.contains_key(&hold_id)
            && pins.migration_holds.len() >= MAX_ONLINE_MIGRATION_HOLDS
        {
            return Err(storage_error(StorageErrorKind::LimitExceeded));
        }
        pins.migration_holds.insert(
            hold_id,
            OnlineMigrationHoldEntry {
                lineage,
                point,
                application_frontier,
            },
        );
        Ok(())
    }

    pub(crate) fn release_migration_hold(
        &self,
        hold_id: &ReplicationSourceHoldIdV1,
    ) -> Result<bool, StorageError> {
        let mut pins = self.0.lock().map_err(|_| integrity())?;
        Ok(pins.migration_holds.remove(hold_id).is_some())
    }

    pub(crate) fn migration_hold(
        &self,
        hold_id: &ReplicationSourceHoldIdV1,
    ) -> Result<Option<OnlineMigrationHoldEntry>, StorageError> {
        let pins = self.0.lock().map_err(|_| integrity())?;
        Ok(pins.migration_holds.get(hold_id).copied())
    }

    pub(crate) fn migration_application_floor_in_incarnation(
        &self,
        incarnation: u64,
    ) -> Result<Option<u64>, StorageError> {
        let pins = self.0.lock().map_err(|_| integrity())?;
        Ok(pins
            .migration_holds
            .values()
            .filter(|entry| entry.lineage.history_incarnation() == incarnation)
            .map(|entry| entry.application_frontier.map_or(0, CommitSequence::get))
            .min())
    }

    pub(crate) fn reclamation(&self) -> Result<Reclamation<'_>, StorageError> {
        self.0.lock().map(Reclamation).map_err(|_| integrity())
    }
}

/// Held from floor selection through the engine outcome. Registration never
/// holds this mutex while acquiring a writer gate or opening a new read root.
pub(crate) struct Reclamation<'a>(MutexGuard<'a, Pins>);

impl Reclamation<'_> {
    pub(crate) fn oldest(&mut self, lineage: ChangelogLineageV3) -> Option<u64> {
        self.0.live.retain(|pin| pin.strong_count() != 0);
        let live_oldest = self
            .0
            .live
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|pin| pin.lineage.continues_into(lineage))
            .map(|pin| pin.point.sequence().get())
            .min();
        let migration_oldest = self
            .0
            .migration_holds
            .values()
            .filter(|entry| entry.lineage.continues_into(lineage))
            .map(|entry| entry.point.sequence().get())
            .min();
        match (live_oldest, migration_oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    pub(crate) fn reserve(
        &mut self,
        lineage: ChangelogLineageV3,
        floor: ChangelogHistoryPointV3,
    ) -> Option<(ChangelogLineageV3, ChangelogHistoryPointV3)> {
        self.0.reserved_floor.replace((lineage, floor))
    }

    pub(crate) fn restore(
        &mut self,
        previous: Option<(ChangelogLineageV3, ChangelogHistoryPointV3)>,
    ) {
        self.0.reserved_floor = previous;
    }
}

/// One immutable validated source view and an exact, retained resume position.
/// Clones share one bounded registration. Dropping the last clone releases it.
#[derive(Clone)]
pub struct RedbDerivedSourcePin {
    access: Option<RedbReadAccess>,
    history: ChangelogHistoryStateV3,
    position: Arc<Position>,
    pins: Arc<DerivedSourcePins>,
    provider_ownership: Option<
        riffdb_types::OwnedCapacitySharedV1<
            crate::owned_snapshot::provider_ownership::ProviderSnapshotOwnership,
        >,
    >,
}

impl RedbDerivedSourcePin {
    pub(crate) fn capture(
        access: RedbReadAccess,
        pins: Arc<DerivedSourcePins>,
    ) -> Result<Self, ChangelogCursorErrorV3> {
        let history = crate::changelog_v3_cursor::history(&access)?;
        // Attached follower roots may legitimately retain only the exact applied
        // receipt hash and no SourceOnly history rows. `history` has already
        // validated that special root shape. It supports a full snapshot rebuild,
        // but cannot prove deltas; a missing row in nonempty history still fails.
        if let RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) = &access {
            use redb::ReadableTableMetadata;
            if root
                .open_table(crate::changelog_v3_activation::HISTORY)
                .map_err(crate::error::table_error)?
                .is_empty()
                .map_err(crate::error::precommit_storage_error)?
            {
                return Err(storage_error(StorageErrorKind::HistoryPruned).into());
            }
        }
        // Also prove the exact terminal receipt against its advertised hash and
        // frontier, rather than upgrading an advisory observation into proof.
        drop(crate::changelog_v3_cursor::open(
            &access,
            history.lineage(),
            history.tail(),
        )?);
        let position = pins.register(history.lineage(), history.tail())?;
        Ok(Self {
            access: Some(access),
            history,
            position,
            pins,
            provider_ownership: None,
        })
    }

    pub(crate) fn capture_admitted_v1(
        access: RedbReadAccess,
        pins: Arc<DerivedSourcePins>,
        snapshot_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
        work_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
        ownership: riffdb_types::OwnedCapacitySharedV1<
            crate::owned_snapshot::provider_ownership::ProviderSnapshotOwnership,
        >,
    ) -> Result<Self, ChangelogCursorErrorV3> {
        if !ownership.belongs_to(snapshot_budget) {
            return Err(integrity().into());
        }
        let history = crate::changelog_v3_cursor::history_admitted_v1(&access, work_budget)?;
        // Attached follower roots may legitimately retain only the exact applied
        // receipt hash and no SourceOnly history rows. `history` has already
        // validated that special root shape. It supports a full snapshot rebuild,
        // but cannot prove deltas; a missing row in nonempty history still fails.
        if let RedbReadAccess::Current(root) | RedbReadAccess::Durable(root) = &access {
            use redb::ReadableTableMetadata;
            if root
                .open_table(crate::changelog_v3_activation::HISTORY)
                .map_err(crate::error::table_error)?
                .is_empty()
                .map_err(crate::error::precommit_storage_error)?
            {
                return Err(storage_error(StorageErrorKind::HistoryPruned).into());
            }
        }
        // Also prove the exact terminal receipt against its advertised hash and
        // frontier, rather than upgrading an advisory observation into proof.
        drop(crate::changelog_v3_cursor::open_admitted_v1(
            &access,
            history.lineage(),
            history.tail(),
            work_budget,
        )?);
        let position = pins.register(history.lineage(), history.tail())?;
        Ok(Self {
            access: Some(access),
            history,
            position,
            pins,
            provider_ownership: Some(ownership),
        })
    }

    /// Drops the retained snapshot read view and its `ProviderSnapshotOwnership`
    /// while keeping the registered resume position and reclamation floor
    /// (`ADR-0437` Decision 3). An idle provider slot retains this detached pin
    /// so it pins zero composite overlays and can still serve as `previous` in
    /// [`Self::receipts_after_admitted_v1`].
    #[must_use]
    pub fn into_detached(mut self) -> Self {
        self.access = None;
        self.provider_ownership = None;
        self
    }

    /// Exact immutable lineage and retained history observed by this view.
    #[must_use]
    pub const fn history(&self) -> ChangelogHistoryStateV3 {
        self.history
    }

    /// Resume position retained until the last clone is released.
    #[must_use]
    pub fn position(&self) -> ChangelogHistoryPointV3 {
        self.position.point
    }

    /// Reads complete checked successors from this immutable view. Source
    /// substitution, missing history, and invalid hash/frontier resumes refuse.
    pub fn receipts_after(
        &self,
        previous: &Self,
    ) -> Result<Box<dyn ChangelogReceiptCursorV3>, ChangelogCursorErrorV3> {
        // An epoch step between the two views continues the previous
        // lineage (ADR-0403 decisions 1 and 6); the cursor then reads the
        // step itself. Any other lineage change is foreign.
        if !previous
            .history
            .lineage()
            .continues_into(self.history.lineage())
            || !Arc::ptr_eq(&self.pins, &previous.pins)
        {
            return Err(ChangelogCursorErrorV3::ForeignLineage);
        }
        let Some(access) = &self.access else {
            return Err(storage_error(StorageErrorKind::Unavailable).into());
        };
        crate::changelog_v3_cursor::open(access, self.history.lineage(), previous.position())
    }

    #[doc(hidden)]
    pub fn receipts_after_admitted_v1(
        &self,
        previous: &Self,
        work_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<Box<dyn ChangelogReceiptCursorV3>, ChangelogCursorErrorV3> {
        // An epoch step between the two views continues the previous
        // lineage (ADR-0403 decisions 1 and 6); the cursor then reads the
        // step itself. Any other lineage change is foreign.
        if !previous
            .history
            .lineage()
            .continues_into(self.history.lineage())
            || !Arc::ptr_eq(&self.pins, &previous.pins)
        {
            return Err(ChangelogCursorErrorV3::ForeignLineage);
        }
        let Some(access) = &self.access else {
            return Err(storage_error(StorageErrorKind::Unavailable).into());
        };
        crate::changelog_v3_cursor::open_admitted_v1(
            access,
            self.history.lineage(),
            previous.position(),
            work_budget,
        )
    }

    /// Retains a proved interior position after a bounded worker pass. The
    /// caller cannot invent an intermediate application frontier inside a receipt.
    pub fn at(&self, point: ChangelogHistoryPointV3) -> Result<Self, ChangelogCursorErrorV3> {
        let Some(access) = &self.access else {
            return Err(storage_error(StorageErrorKind::Unavailable).into());
        };
        drop(crate::changelog_v3_cursor::open(
            access,
            self.history.lineage(),
            point,
        )?);
        let position = self.pins.register(self.history.lineage(), point)?;
        Ok(Self {
            access: Some(access.clone()),
            history: self.history,
            position,
            pins: self.pins.clone(),
            provider_ownership: self.provider_ownership.clone(),
        })
    }
    #[doc(hidden)]
    pub fn at_admitted_v1(
        &self,
        point: ChangelogHistoryPointV3,
        snapshot_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
        work_budget: &riffdb_types::exact_provider_budget_v1::ProviderBudget,
    ) -> Result<Self, ChangelogCursorErrorV3> {
        let Some(access) = &self.access else {
            return Err(storage_error(StorageErrorKind::Unavailable).into());
        };
        let ownership = match &self.provider_ownership {
            Some(ownership) if ownership.belongs_to(snapshot_budget) => (ownership).clone(),
            Some(_) => return Err(integrity().into()),
            None => crate::owned_snapshot::provider_ownership::ProviderSnapshotOwnership::admit(
                access,
                None,
                snapshot_budget,
            )?,
        };
        drop(crate::changelog_v3_cursor::open_admitted_v1(
            access,
            self.history.lineage(),
            point,
            work_budget,
        )?);
        let position = self.pins.register(self.history.lineage(), point)?;
        Ok(Self {
            access: Some(access.clone()),
            history: self.history,
            position,
            pins: self.pins.clone(),
            provider_ownership: Some(ownership),
        })
    }
}

/// Whether two lineages are one chain of epoch steps (ADR-0403 decision 1):
/// a pin or hold taken before a step still guards the history after it.
fn same_chain(a: ChangelogLineageV3, b: ChangelogLineageV3) -> bool {
    a.continues_into(b) || b.continues_into(a)
}

fn integrity() -> StorageError {
    storage_error(StorageErrorKind::InvariantViolation)
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: PRJ-002, PRJ-004
    #[test]
    fn derived_source_pin_population_is_bounded_and_last_clone_releases_custody() {
        let (_scope, _ports, states) = crate::changelog_v3_control_tests::fixture();
        let source = states[0];
        let pins = DerivedSourcePins::default();
        let mut live = (0..MAX_DERIVED_SOURCE_PINS)
            .map(|_| pins.register(source.lineage(), source.tail()).unwrap())
            .collect::<Vec<_>>();
        assert!(
            matches!(pins.register(source.lineage(), source.tail()), Err(error) if error.kind() == StorageErrorKind::LimitExceeded)
        );
        let retained = (live.last().unwrap()).clone();
        live.pop();
        assert!(pins.register(source.lineage(), source.tail()).is_err());
        drop(retained);
        assert!(pins.register(source.lineage(), source.tail()).is_ok());
    }

    /// ADR-0403 decision 1: a pin or online-migration hold taken before an
    /// epoch step still floors reclamation after it, and a reclamation
    /// reservation made after a step still refuses a pin below it taken at
    /// the pre-step lineage. Another incarnation's pin never floors it.
    // req: CPC-027, PRJ-002
    #[test]
    fn a_pin_taken_before_an_epoch_step_still_floors_reclamation() {
        let (_scope, _ports, states) = crate::changelog_v3_control_tests::fixture();
        let lineage = states[0].lineage();
        let stepped = ChangelogLineageV3::new_with_catalog(
            lineage.database_id(),
            lineage.history_incarnation(),
            lineage.leadership_epoch().checked_next().unwrap(),
            lineage.catalog_digest(),
        )
        .unwrap();
        let foreign = ChangelogLineageV3::new_with_catalog(
            lineage.database_id(),
            lineage.history_incarnation() + 1,
            stepped.leadership_epoch(),
            lineage.catalog_digest(),
        )
        .unwrap();
        let old = states[1].tail();
        let later = states[3].tail();
        let pins = DerivedSourcePins::default();
        let pinned = pins.register(lineage, old).unwrap();
        assert_eq!(
            pins.reclamation().unwrap().oldest(stepped),
            Some(old.sequence().get())
        );
        assert_eq!(pins.reclamation().unwrap().oldest(foreign), None);
        drop(pinned);
        let hold = ReplicationSourceHoldIdV1::new([0x4d; 16]).unwrap();
        pins.register_migration_hold(hold, lineage, old, None)
            .unwrap();
        assert_eq!(
            pins.reclamation().unwrap().oldest(stepped),
            Some(old.sequence().get())
        );
        assert!(pins.release_migration_hold(&hold).unwrap());
        pins.reclamation().unwrap().reserve(stepped, later);
        assert!(
            matches!(pins.register(lineage, old), Err(error) if error.kind() == StorageErrorKind::HistoryPruned)
        );
        assert!(pins.register(lineage, later).is_ok());
    }

    // req: PRJ-002, PRJ-004
    #[test]
    fn derived_source_registration_and_reclamation_have_two_safe_orders() {
        let (_scope, _ports, states) = crate::changelog_v3_control_tests::fixture();
        let pins = Arc::new(DerivedSourcePins::default());
        let lineage = states[0].lineage();
        let old = states[1].tail();
        let later = states[3].tail();
        let selected = pins.register(lineage, old).unwrap();
        assert_eq!(
            pins.reclamation().unwrap().oldest(lineage),
            Some(old.sequence().get())
        );
        drop(selected);
        // Hold the reclamation critical section while another thread enters
        // registration. The channel orders the attempts; no sleeps decide it.
        let mut reclaim = pins.reclamation().unwrap();
        let (entered, observed) = std::sync::mpsc::sync_channel(0);
        let worker_pins = pins.clone();
        let worker = std::thread::spawn(move || {
            assert!(worker_pins.0.try_lock().is_err());
            entered.send(()).unwrap();
            worker_pins.register(lineage, old)
        });
        observed.recv().unwrap();
        assert_eq!(reclaim.oldest(lineage), None);
        reclaim.reserve(lineage, later);
        drop(reclaim);
        assert!(
            matches!(worker.join().unwrap(), Err(error) if error.kind() == StorageErrorKind::HistoryPruned)
        );
        assert!(pins.register(lineage, later).is_ok());
    }

    // req: RAP-006, RAP-007, FTS-007
    #[test]
    fn detached_derived_source_pin_releases_snapshot_ownership_and_resumes_delta() {
        use riffdb_storage_api::OwnedSnapshotReader;
        use riffdb_types::exact_provider_budget_v1::ProviderBudget;

        let (_scope, ports, states) = crate::changelog_v3_control_tests::fixture();
        let snapshot_budget = ProviderBudget::new();
        let work_budget = ProviderBudget::new();
        let lineage = states[0].lineage();

        let snap_1 = ports
            .open_owned_snapshot()
            .unwrap()
            .with_provider_ownership_admitted_v1(&snapshot_budget)
            .unwrap();
        let attached_1 = snap_1
            .pin_derived_source_admitted_v1(&snapshot_budget, &work_budget)
            .unwrap();
        let tail_1 = attached_1.position();
        drop(snap_1);

        // Attached pin holds snapshot ownership in `snapshot_budget` (both the
        // live engine/root attachments and its own 32 KiB ownership capsule)
        // and charges zero bytes to `work_budget`.
        let attached_bytes = snapshot_budget.observation().unwrap().owned_bytes;
        assert!(attached_bytes > 0);
        assert_eq!(work_budget.observation().unwrap().owned_bytes, 0);

        // Detaching drops `RedbReadAccess` and `ProviderSnapshotOwnership`
        // immediately (releasing its capsule charge while `ports` stays open,
        // and holding zero references to any engine or composite overlay),
        // while preserving reclamation flooring and V3 delta resume capability.
        let detached_1 = attached_1.into_detached();
        assert!(
            snapshot_budget.observation().unwrap().owned_bytes < attached_bytes,
            "detaching must immediately release the pin's ProviderSnapshotOwnership capsule"
        );
        assert_eq!(work_budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(
            ports
                .shared
                .derived_source_pins
                .reclamation()
                .unwrap()
                .oldest(lineage),
            Some(tail_1.sequence().get())
        );

        // Detached pin refuses direct read/re-anchor calls cleanly as Unavailable.
        assert!(matches!(
            detached_1.receipts_after(&detached_1),
            Err(ChangelogCursorErrorV3::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable
        ));
        assert!(matches!(
            detached_1.receipts_after_admitted_v1(&detached_1, &work_budget),
            Err(ChangelogCursorErrorV3::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable
        ));
        assert!(matches!(
            detached_1.at(tail_1),
            Err(ChangelogCursorErrorV3::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable
        ));
        assert!(matches!(
            detached_1.at_admitted_v1(tail_1, &snapshot_budget, &work_budget),
            Err(ChangelogCursorErrorV3::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable
        ));

        // A freshly attached successor pin opens a V3 delta cursor against the
        // detached `previous` pin cleanly.
        let snap_2 = ports
            .open_owned_snapshot()
            .unwrap()
            .with_provider_ownership_admitted_v1(&snapshot_budget)
            .unwrap();
        let attached_2 = snap_2
            .pin_derived_source_admitted_v1(&snapshot_budget, &work_budget)
            .unwrap();
        let mut cursor = attached_2
            .receipts_after_admitted_v1(&detached_1, &work_budget)
            .unwrap();
        assert!(
            cursor
                .next_receipt_admitted_v1(&work_budget)
                .unwrap()
                .is_none()
        );
        drop(cursor);
        drop(attached_2);
        drop(snap_2);

        // Grab a clone of `derived_source_pins`, then drop `ports` completely
        // while keeping `detached_1` alive: `snapshot_budget` must drop all the
        // way to 0 bytes (proving `detached_1` pins neither engine caches nor
        // any composite read view), while the reclamation floor stays pinned
        // until `detached_1` itself drops.
        let pins = std::sync::Arc::clone(&ports.shared.derived_source_pins);
        drop(ports);
        assert_eq!(snapshot_budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(
            pins.reclamation().unwrap().oldest(lineage),
            Some(tail_1.sequence().get())
        );
        drop(detached_1);
        assert_eq!(pins.reclamation().unwrap().oldest(lineage), None);
    }
}
