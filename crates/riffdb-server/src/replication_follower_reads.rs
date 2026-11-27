//! One completed-prefix publication. Readers never acquire a writer or latest root.
#[path = "replication_follower_read_catalog.rs"]
mod catalog;
use riffdb_catalog::ActiveCatalogSnapshot;
use riffdb_projection::{ProjectionNotifier, ProjectionSchemaRegistry};
use riffdb_service::{
    ApplicationHeadNotificationPort, ApplicationHeadObservation, ApplicationHeadWaitError,
    MAX_APPLICATION_HEAD_WAITERS,
};
use riffdb_storage_api::{
    CapabilityLookupResult, CapabilityReader, ChangelogHistoryStateV3, OwnedSnapshotReader,
    StorageError, StorageErrorKind, StoredCapabilityRecordV1,
};
use riffdb_storage_redb::RedbOwnedSnapshot;
use riffdb_types::{CapabilityId, CapabilityTokenDigest, CommitSequence};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::watch;

/// Immutable semantic reads and checked catalog from one completed follower prefix.
/// Internal request drivers must bound pin lifetimes and drain them at shutdown.
pub struct FollowerReadView {
    pub(crate) history: ChangelogHistoryStateV3,
    pub(crate) snapshot: RedbOwnedSnapshot,
    pub(crate) catalog: Option<ActiveCatalogSnapshot>,
    pub(crate) source_head: Option<riffdb_service::ReplicationSourceHead>,
    pub(crate) acknowledged: Option<riffdb_storage_api::ChangelogHistoryPointV3>,
}
impl FollowerReadView {
    /// Local acknowledgement recorded at this exact read pin. It may lag the
    /// applied head after restart and is never inferred from source emission.
    pub fn acknowledged(&self) -> Option<riffdb_storage_api::ChangelogHistoryPointV3> {
        self.acknowledged
    }
    /// Last source-head report validated against this completed frame. Absence
    /// means unknown source progress, not zero lag. This never supplies freshness.
    pub fn source_head(&self) -> Option<riffdb_service::ReplicationSourceHead> {
        self.source_head
    }
    /// Exact durable history bound to every read in this view.
    pub fn history(&self) -> ChangelogHistoryStateV3 {
        self.history
    }
    /// Immutable semantic storage reads from this completed prefix.
    pub fn snapshot(&self) -> &RedbOwnedSnapshot {
        &self.snapshot
    }
    /// Catalog checked by its semantic owner at this prefix.
    pub fn catalog(&self) -> Option<&ActiveCatalogSnapshot> {
        self.catalog.as_ref()
    }
}
impl std::fmt::Debug for FollowerReadView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FollowerReadView([redacted])")
    }
}
/// Cloneable observation only. Publication failure/withdrawal is fail-closed even
/// if an older immutable pin remains alive in an already admitted request.
#[derive(Clone)]
pub struct FollowerReadSnapshots {
    receiver: watch::Receiver<Option<Arc<FollowerReadView>>>,
}
impl FollowerReadSnapshots {
    /// Pins the latest completed prefix, or refuses after withdrawal.
    pub fn latest(&self) -> Result<Arc<FollowerReadView>, StorageError> {
        self.receiver.borrow().clone().ok_or_else(unavailable)
    }
    /// Register before checking a freshness condition; watch retains changes
    /// across cancellation and never requires a polling sleep to avoid lost wakeups.
    pub async fn changed(&mut self) -> Result<Arc<FollowerReadView>, StorageError> {
        self.receiver.changed().await.map_err(|_| unavailable())?;
        self.receiver
            .borrow_and_update()
            .clone()
            .ok_or_else(unavailable)
    }
}
impl FollowerReadSnapshots {
    /// Register-before-read waits on this publication's application head.
    pub(crate) fn application_head_notification(&self) -> HeadNotification<FollowerReadView> {
        HeadNotification::new(self.receiver.clone(), |view| {
            view.history.tail().frontier().application()
        })
    }
}

/// Wakes authoritative read-after-commit queries when a published completed
/// prefix covers their floor. Waiters are bounded process-wide; a dropped wake
/// (completion, timeout, or cancellation) releases its slot.
pub(crate) struct HeadNotification<V> {
    receiver: watch::Receiver<Option<Arc<V>>>,
    head: fn(&V) -> Option<CommitSequence>,
    waiters: Arc<AtomicUsize>,
}

impl<V> HeadNotification<V> {
    fn new(
        receiver: watch::Receiver<Option<Arc<V>>>,
        head: fn(&V) -> Option<CommitSequence>,
    ) -> Self {
        Self {
            receiver,
            head,
            waiters: Arc::new(AtomicUsize::new(0)),
        }
    }
}

struct WaiterSlot(Arc<AtomicUsize>);

impl WaiterSlot {
    fn acquire(waiters: &Arc<AtomicUsize>) -> Result<Self, ApplicationHeadWaitError> {
        waiters
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                (held < MAX_APPLICATION_HEAD_WAITERS).then_some(held + 1)
            })
            .map(|_| Self(Arc::clone(waiters)))
            .map_err(|_| ApplicationHeadWaitError::CapacityExceeded)
    }
}

impl Drop for WaiterSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<V: Send + Sync + 'static> ApplicationHeadNotificationPort for HeadNotification<V> {
    fn observe(
        &self,
        floor: CommitSequence,
    ) -> Result<ApplicationHeadObservation, ApplicationHeadWaitError> {
        let head = self.head;
        let covers = move |view: &V| head(view) >= Some(floor);
        let mut receiver = self.receiver.clone();
        // Marking the current publication seen registers the wait: any later
        // publication, even one before the wake is first polled, completes it.
        let covered = match receiver.borrow_and_update().as_deref() {
            None => return Err(ApplicationHeadWaitError::Unavailable),
            Some(view) => covers(view),
        };
        if covered {
            return Ok(ApplicationHeadObservation::Reached);
        }
        let slot = WaiterSlot::acquire(&self.waiters)?;
        Ok(ApplicationHeadObservation::Pending(Box::pin(async move {
            let _slot = slot;
            let published = receiver
                .wait_for(|current| current.as_deref().is_none_or(covers))
                .await
                .map_err(|_| ApplicationHeadWaitError::Unavailable)?;
            if published.is_some() {
                Ok(())
            } else {
                Err(ApplicationHeadWaitError::Unavailable)
            }
        })))
    }
}

impl std::fmt::Debug for FollowerReadSnapshots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FollowerReadSnapshots([redacted])")
    }
}
impl OwnedSnapshotReader for FollowerReadSnapshots {
    type Snapshot<'a> = RedbOwnedSnapshot;

    fn open_owned_snapshot(&self) -> Result<Self::Snapshot<'_>, StorageError> {
        Ok(self.latest()?.snapshot.clone())
    }
}
impl CapabilityReader for FollowerReadSnapshots {
    fn read_capability(
        &self,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
        self.latest()?.snapshot.read_capability(capability_id)
    }

    fn resolve_capability_digests(
        &self,
        candidates: &[CapabilityTokenDigest],
    ) -> Result<CapabilityLookupResult, StorageError> {
        self.latest()?
            .snapshot
            .resolve_capability_digests(candidates)
    }
    // Every authorization samples the live publication. An immutable pin cannot
    // certify that no newer capability revision has become visible.
}
pub(super) struct Publication {
    projections: Option<ProjectionPublication>,
    sender: watch::Sender<Option<Arc<FollowerReadView>>>,
}
impl Publication {
    pub(super) fn new() -> Self {
        let (sender, _) = watch::channel(None);
        Self {
            sender,
            projections: None,
        }
    }
    pub(super) fn readers(&self) -> FollowerReadSnapshots {
        FollowerReadSnapshots {
            receiver: self.sender.subscribe(),
        }
    }
    pub(super) fn attempt(&self) -> Attempt {
        Attempt {
            sender: self.sender.clone(),
            projections: self
                .projections
                .as_ref()
                .map(|p| (p.notifier.clone(), p.empty.clone())),
            armed: true,
        }
    }
    pub(super) fn projection_notifier(&mut self) -> Result<ProjectionNotifier, StorageError> {
        if let Some(published) = &self.projections {
            return Ok(published.notifier.clone());
        }
        let view = self.sender.borrow().clone().ok_or_else(unavailable)?;
        let registry = crate::projection_adapter::active_projection_registry(view.snapshot())
            .map_err(|_| unavailable())?;
        let empty = ProjectionSchemaRegistry::new(Vec::new()).map_err(|_| unavailable())?;
        let notifier = ProjectionNotifier::from_registry(&registry);
        self.projections = Some(ProjectionPublication {
            notifier: notifier.clone(),
            registry,
            empty,
            pointer: view.catalog().map(|catalog| catalog.pointer().clone()),
        });
        Ok(notifier)
    }
    pub(super) fn publish(
        &mut self,
        view: FollowerReadView,
        changed: &[riffdb_types::ProjectionIdentity],
    ) -> Result<(), StorageError> {
        let previous = self.sender.borrow().clone();
        if let Some(previous) = previous {
            if !succeeds(previous.history, view.history) {
                return Err(StorageError::new(StorageErrorKind::CorruptData, None));
            }
            if previous.history == view.history {
                return Ok(());
            }
        }
        if let Some(projections) = &mut self.projections {
            let pointer = view.catalog().map(|catalog| catalog.pointer().clone());
            if pointer != projections.pointer {
                let registry =
                    crate::projection_adapter::active_projection_registry(view.snapshot())
                        .map_err(|_| unavailable())?;
                projections
                    .notifier
                    .synchronize_registry(&registry)
                    .map_err(|_| unavailable())?;
                projections.registry = registry;
                projections.pointer = pointer;
            }
        }
        drop(self.sender.send_replace(Some(Arc::new(view))));
        if let Some(projections) = &self.projections {
            for identity in changed {
                if projections.registry.get(identity).is_some() {
                    projections
                        .notifier
                        .notify(identity)
                        .map_err(|_| unavailable())?;
                }
            }
        }
        Ok(())
    }
    pub(super) fn withdraw(&self) {
        drop(self.sender.send_replace(None));
        if let Some(p) = &self.projections {
            let _ = p.notifier.synchronize_registry(&p.empty);
        }
    }
}
impl Drop for Publication {
    fn drop(&mut self) {
        self.withdraw();
    }
}
/// Any failed or cancelled receiver operation withdraws the live read publication.
/// Ordinary transient retries disarm this guard after restoring the sole owner.
struct ProjectionPublication {
    notifier: ProjectionNotifier,
    registry: ProjectionSchemaRegistry,
    empty: ProjectionSchemaRegistry,
    pointer: Option<riffdb_storage_api::ActiveCatalogPointerV1>,
}
pub(super) struct Attempt {
    projections: Option<(ProjectionNotifier, ProjectionSchemaRegistry)>,
    sender: watch::Sender<Option<Arc<FollowerReadView>>>,
    armed: bool,
}
impl Attempt {
    pub(super) fn complete(&mut self) {
        self.armed = false;
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        if self.armed {
            drop(self.sender.send_replace(None));
            if let Some((notifier, empty)) = &self.projections {
                let _ = notifier.synchronize_registry(empty);
            }
        }
    }
}
fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

/// Whether a view of `next` may replace the published view of `previous`:
/// the same history or a later point of it, whose lineage may have moved up
/// only by an applied epoch step (ADR-0403 decision 6), never to another
/// database, incarnation or catalog.
fn succeeds(previous: ChangelogHistoryStateV3, next: ChangelogHistoryStateV3) -> bool {
    previous.lineage().continues_into(next.lineage())
        && previous.tail().sequence() <= next.tail().sequence()
        && (previous.tail().sequence() != next.tail().sequence() || previous == next)
}

#[cfg(test)]
mod publication_order_tests {
    use super::*;
    use riffdb_storage_api::{
        ChangelogHistoryPointV3, ChangelogLineageV3, ChangelogTransactionSequence,
        LeadershipEpochV1,
    };
    use riffdb_types::{AdministrationSequence, DatabaseId, DualFrontier};

    fn history(incarnation: u64, epoch: u64, tail: u64) -> ChangelogHistoryStateV3 {
        let lineage = ChangelogLineageV3::new_with_catalog(
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x33; 10]).unwrap(),
            incarnation,
            LeadershipEpochV1::new(epoch).unwrap(),
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap();
        let point = |sequence: u64| {
            ChangelogHistoryPointV3::new(
                ChangelogTransactionSequence::new(sequence).unwrap(),
                [u8::try_from(sequence).unwrap(); 32],
                DualFrontier::new(None, AdministrationSequence::new(sequence)),
            )
        };
        ChangelogHistoryStateV3::new(lineage, point(1), point(tail), point(1)).unwrap()
    }

    /// A follower that applies an epoch step keeps publishing reads: the
    /// stepped view succeeds the one before it (ADR-0403 decision 6). A view
    /// of another incarnation, a lower epoch or an earlier point never does.
    // req: CPC-027
    #[test]
    fn a_view_after_an_epoch_step_succeeds_the_view_before_it() {
        assert!(succeeds(history(1, 1, 5), history(1, 2, 6)));
        assert!(succeeds(history(1, 1, 5), history(1, 1, 5)));
        assert!(succeeds(history(1, 1, 5), history(1, 1, 7)));
        assert!(!succeeds(history(1, 2, 5), history(1, 1, 6)), "epoch down");
        assert!(!succeeds(history(1, 1, 5), history(2, 1, 6)), "incarnation");
        assert!(!succeeds(history(1, 1, 6), history(1, 2, 5)), "point back");
    }
}

#[cfg(test)]
#[path = "replication_follower_head_notification_tests.rs"]
mod head_notification_tests;
