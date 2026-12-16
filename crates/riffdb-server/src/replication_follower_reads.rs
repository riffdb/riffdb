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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
/// Atomic observation of the follower's durable journal tail and the validated
/// source head carried by that exact batch (`ADR-0422` decisions 4 and 5).
/// Keeping both in one watch slot ensures health and statistics never observe
/// an advanced journal tail paired with a stale source head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DurableJournalObservation {
    pub(crate) history: ChangelogHistoryStateV3,
    pub(crate) source_head: Option<riffdb_service::ReplicationSourceHead>,
}

/// Cloneable observation only. Publication failure/withdrawal is fail-closed even
/// if an older immutable pin remains alive in an already admitted request.
#[derive(Clone)]
pub struct FollowerReadSnapshots {
    receiver: watch::Receiver<Option<Arc<FollowerReadView>>>,
    durable: watch::Receiver<Option<DurableJournalObservation>>,
    source_stalled: Arc<AtomicBool>,
}
impl FollowerReadSnapshots {
    /// Whether the receiver has reported its source stalled: under a control
    /// plane, a follower whose source has refused it as behind an epoch step
    /// for a bounded number of reconnects. Its source head is then unknown,
    /// so its replication health is degraded until a frame arrives.
    pub fn source_stalled(&self) -> bool {
        self.source_stalled.load(Ordering::Acquire)
    }
    /// Pins the latest completed prefix, or refuses after withdrawal.
    pub fn latest(&self) -> Result<Arc<FollowerReadView>, StorageError> {
        self.receiver.borrow().clone().ok_or_else(unavailable)
    }
    /// ADR-0422 decision 4: the follower's synced journal tail history, which
    /// materialized read views may trail. Control-plane frontier reports
    /// describe this (`ADR-0387` annex 4.1). Never a read pin; `None` once
    /// publication is withdrawn.
    pub fn journal_tail_history(&self) -> Option<ChangelogHistoryStateV3> {
        // Before the first frame since start, the published view is the
        // durable state; withdrawal clears both.
        let durable = (*self.durable.borrow()).map(|obs| obs.history);
        durable.or_else(|| self.latest().ok().map(|view| view.history))
    }

    /// Explicitly recorded atomic `(journal_tail, source_head)` observation
    /// since start (`None` before any batch or initial view has been recorded).
    pub(crate) fn recorded_journal_observation(&self) -> Option<DurableJournalObservation> {
        *self.durable.borrow()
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
    state: Arc<std::sync::Mutex<PublicationState>>,
    sender: watch::Sender<Option<Arc<FollowerReadView>>>,
    durable: watch::Sender<Option<DurableJournalObservation>>,
    source_stalled: Arc<AtomicBool>,
}

struct PublicationState {
    projections: Option<ProjectionPublication>,
}

/// Thread-safe handle allowing the background follower projection worker
/// (`ADR-0392` decision 12) to publish refreshed `<db>.derived` read snapshots
/// and wake projection waiters without touching `Custody<RedbFollowerApplier>`.
#[derive(Clone)]
pub(super) struct ProjectionRefreshPublisher {
    state: Arc<std::sync::Mutex<PublicationState>>,
    sender: watch::Sender<Option<Arc<FollowerReadView>>>,
}

impl ProjectionRefreshPublisher {
    /// Atomically publishes a refreshed `<db>.derived` read view for the
    /// currently published authoritative history, never advancing `history` ahead
    /// of `FollowerReceiver` and never resurrecting a withdrawn publication.
    /// Returns `Ok(true)` if published, or `Ok(false)` if skipped because the
    /// receiver withdrew or already published a different authoritative history.
    pub(super) fn publish_projection_refresh(
        &self,
        mut view: FollowerReadView,
        changed: &[riffdb_types::ProjectionIdentity],
    ) -> Result<bool, StorageError> {
        let Ok(mut state) = self.state.lock() else {
            return Err(unavailable());
        };
        let Some(previous) = self.sender.borrow().clone() else {
            // Respect silent-at-`C` / withdrawn publication: never publish
            // ahead of the receiver's own initial authoritative publication.
            return Ok(false);
        };
        if previous.history != view.history {
            // Authoritative `history` advancement is owned exclusively by
            // `FollowerReceiver`; retry once the worker observes the receiver's
            // current published history.
            return Ok(false);
        }
        if changed.is_empty() {
            return Ok(false);
        }
        if view.source_head.is_none() {
            view.source_head = previous.source_head;
        }
        if let Some(projections) = &mut state.projections {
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
        let target_history = view.history;
        let replacement = Arc::new(view);
        let published = self.sender.send_if_modified(|slot| match slot.as_ref() {
            Some(current) if current.history == target_history => {
                *slot = Some(Arc::clone(&replacement));
                true
            }
            _ => false,
        });
        if !published {
            return Ok(false);
        }
        if let Some(projections) = &state.projections {
            for identity in changed {
                if projections.registry.get(identity).is_some() {
                    projections
                        .notifier
                        .notify(identity)
                        .map_err(|_| unavailable())?;
                }
            }
        }
        Ok(true)
    }
}

/// Records the follower's durable history and its validated source head
/// atomically as each batch becomes durable, ahead of its read publication;
/// owned by the receiver's apply step.
#[derive(Clone)]
pub(super) struct DurableHistoryRecorder(watch::Sender<Option<DurableJournalObservation>>);

impl DurableHistoryRecorder {
    /// Keeps the latest durable history and its paired validated source head:
    /// a later point, or the same point after an applied epoch step; never an
    /// earlier one.
    pub(super) fn record(
        &self,
        history: ChangelogHistoryStateV3,
        source_head: Option<riffdb_service::ReplicationSourceHead>,
    ) {
        self.0.send_if_modified(|current| {
            if let Some(existing) = current {
                if !succeeds(existing.history, history) {
                    return false;
                }
                if existing.history == history && existing.source_head == source_head {
                    return false;
                }
            }
            *current = Some(DurableJournalObservation {
                history,
                source_head,
            });
            true
        });
    }

    /// Seeds or advances durable history from a materialized read view without
    /// overwriting an existing observation at the same or a later journal tail.
    fn record_from_published(
        &self,
        history: ChangelogHistoryStateV3,
        source_head: Option<riffdb_service::ReplicationSourceHead>,
    ) {
        self.0.send_if_modified(|current| {
            if let Some(existing) = current
                && (!succeeds(existing.history, history) || existing.history == history)
            {
                return false;
            }
            *current = Some(DurableJournalObservation {
                history,
                source_head,
            });
            true
        });
    }
}
impl Publication {
    pub(super) fn new() -> Self {
        let (sender, _) = watch::channel(None);
        let (durable, _) = watch::channel(None);
        Self {
            sender,
            durable,
            state: Arc::new(std::sync::Mutex::new(PublicationState {
                projections: None,
            })),
            source_stalled: Arc::new(AtomicBool::new(false)),
        }
    }
    pub(super) fn projection_refresh_publisher(&self) -> ProjectionRefreshPublisher {
        ProjectionRefreshPublisher {
            state: Arc::clone(&self.state),
            sender: self.sender.clone(),
        }
    }
    pub(super) fn readers(&self) -> FollowerReadSnapshots {
        FollowerReadSnapshots {
            receiver: self.sender.subscribe(),
            durable: self.durable.subscribe(),
            source_stalled: Arc::clone(&self.source_stalled),
        }
    }
    /// Sets whether the source is reported stalled; true only when this
    /// call reported a stall that was not already reported.
    pub(super) fn set_source_stalled(&self, stalled: bool) -> bool {
        self.source_stalled.swap(stalled, Ordering::AcqRel) != stalled && stalled
    }
    pub(super) fn durable_recorder(&self) -> DurableHistoryRecorder {
        DurableHistoryRecorder(self.durable.clone())
    }
    pub(super) fn attempt(&self) -> Attempt {
        let projections = self.state.lock().ok().and_then(|state| {
            state
                .projections
                .as_ref()
                .map(|p| (p.notifier.clone(), p.empty.clone()))
        });
        Attempt {
            sender: self.sender.clone(),
            projections,
            on_withdraw: None,
            armed: true,
        }
    }
    pub(super) fn projection_notifier(&mut self) -> Result<ProjectionNotifier, StorageError> {
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        if let Some(published) = &state.projections {
            return Ok(published.notifier.clone());
        }
        let empty = ProjectionSchemaRegistry::new(Vec::new()).map_err(|_| unavailable())?;
        if let Some(view) = self.sender.borrow().clone() {
            let registry = crate::projection_adapter::active_projection_registry(view.snapshot())
                .map_err(|_| unavailable())?;
            let notifier = ProjectionNotifier::from_registry(&registry);
            state.projections = Some(ProjectionPublication {
                notifier: notifier.clone(),
                registry,
                empty,
                pointer: view.catalog().map(|catalog| catalog.pointer().clone()),
            });
            return Ok(notifier);
        }
        // Silent-at-`C` follower startup (`ADR-0380` decision 14): no read
        // view is published yet so every application read is refused, while
        // the projection notifier starts empty and synchronizes on the first
        // published view once `C` is held.
        let notifier = ProjectionNotifier::from_registry(&empty);
        let registry = ProjectionSchemaRegistry::new(Vec::new()).map_err(|_| unavailable())?;
        state.projections = Some(ProjectionPublication {
            notifier: notifier.clone(),
            registry,
            empty,
            pointer: None,
        });
        Ok(notifier)
    }
    pub(super) fn publish(
        &mut self,
        view: FollowerReadView,
        changed: &[riffdb_types::ProjectionIdentity],
    ) -> Result<(), StorageError> {
        let mut state = self.state.lock().map_err(|_| unavailable())?;
        let previous = self.sender.borrow().clone();
        if let Some(previous) = previous {
            if !succeeds(previous.history, view.history) {
                return Err(StorageError::new(StorageErrorKind::CorruptData, None));
            }
            if previous.history == view.history
                && previous.source_head == view.source_head
                && changed.is_empty()
            {
                return Ok(());
            }
        }
        if let Some(projections) = &mut state.projections {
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
        // A published view is durable; the recorder is usually ahead.
        self.durable_recorder()
            .record_from_published(view.history, view.source_head);
        drop(self.sender.send_replace(Some(Arc::new(view))));
        if let Some(projections) = &state.projections {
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
        self.durable.send_replace(None);
        if let Ok(state) = self.state.lock()
            && let Some(p) = &state.projections
        {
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
    on_withdraw: Option<Box<dyn FnOnce() + Send>>,
    armed: bool,
}
impl Attempt {
    pub(super) fn on_withdraw(mut self, hook: impl FnOnce() + Send + 'static) -> Self {
        self.on_withdraw = Some(Box::new(hook));
        self
    }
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
            if let Some(hook) = self.on_withdraw.take() {
                hook();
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
        ChangelogHistoryStateV3::new_unstepped_for_test(lineage, point(1), point(tail), point(1))
            .unwrap()
    }

    /// A follower that applies an epoch step keeps publishing reads: the
    /// stepped view succeeds the one before it (ADR-0403 decision 6). A view
    /// of another incarnation, a lower epoch or an earlier point never does.
    // req: CPC-027
    #[test]
    fn a_view_after_an_epoch_step_succeeds_the_view_before_it() {
        a_view_after_an_epoch_step_succeeds_the_view_before_it_inner();
    }

    /// ADR-0387 annex 4.1: the control plane reports the durable received
    /// frontier. A frame durable ahead of its publication is reported at once;
    /// an earlier history never replaces a later one, a stepped one does, and
    /// withdrawal reports nothing.
    // req: CPC-027, REP-003
    #[test]
    fn the_reported_history_is_durable_ahead_of_publication() {
        let publication = Publication::new();
        let reads = publication.readers();
        let recorder = publication.durable_recorder();
        assert_eq!(reads.journal_tail_history(), None);
        recorder.record(history(1, 1, 5), None);
        assert_eq!(
            reads.journal_tail_history(),
            Some(history(1, 1, 5)),
            "trails publication"
        );
        recorder.record(history(1, 1, 4), None);
        assert_eq!(
            reads.journal_tail_history(),
            Some(history(1, 1, 5)),
            "never back"
        );
        recorder.record(history(1, 2, 6), None);
        assert_eq!(
            reads.journal_tail_history(),
            Some(history(1, 2, 6)),
            "after a step"
        );
        publication.withdraw();
        assert_eq!(reads.journal_tail_history(), None);
    }

    fn a_view_after_an_epoch_step_succeeds_the_view_before_it_inner() {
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
