//! Bounded continuous receive/apply custody, below the application boundary.
#[path = "replication_follower_reads.rs"]
mod reads;
pub use reads::{FollowerReadSnapshots, FollowerReadView};

#[path = "replication_follower_worker.rs"]
mod worker;
use super::*;
use crate::replication_bootstrap::projection_tail::FollowerProjectionTail;
use riffdb_service::{
    ReplicationFailure as Failure, ReplicationItem, ReplicationItemSource, ReplicationPhase,
    ReplicationRequest, ReplicationSourcePort,
};
use riffdb_storage_api::{
    ChangelogFrameV3, ChangelogHistoryPointV3 as Point, ChangelogLineageV3,
    MAX_CHANGELOG_FRAME_BYTES, MAX_STAGED_COMMANDS, ReplicationSourceHoldIdV1 as HoldId,
};
pub use worker::RunningFollowerReceiver;

const REPORT_FRAMES: u8 = 32;

impl BootstrapReceiverBuildJob {
    /// Retains the same construction slot and sole validated applier through
    /// publication into continuous tail custody. The first request attaches only
    /// after persisting a local acknowledgement at the manifest fence.
    pub async fn publish_and_follow(self, path: PathBuf) -> Result<FollowerReceiver, StorageError> {
        let startup_inputs = self.inputs.clone();
        let (owner, manifest) = self.publish_owner(path).await?.separate();
        Ok(FollowerReceiver::new(
            owner,
            startup_inputs,
            manifest.fence().history().lineage(),
            manifest.fence().hold_id(),
            Some(manifest),
        ))
    }
}
impl BootstrapReceiverJobs {
    /// Revalidates an existing follower under the receiver slot before reconnect.
    /// Expected identity and stable hold ID come from operator configuration;
    /// positions come exclusively from validated local durable state. Managed
    /// jobs recover the saved bootstrap manifest from their repository; offline
    /// callers supply it to recover an uncertain initial attachment.
    pub async fn reopen_follower(
        &self,
        path: PathBuf,
        inputs: StartupValidationInputs,
        lineage: ChangelogLineageV3,
        hold_id: HoldId,
        bootstrap: Option<Manifest>,
    ) -> Result<FollowerReceiver, StorageError> {
        let owner = Custody {
            value: (),
            repository: self.repository.clone(),
            permit: Arc::clone(&self.capacity)
                .try_acquire_owned()
                .map_err(|_| unavailable())?,
            cancellation: Arc::new(AtomicBool::new(false)),
            deadline: Instant::now() + LIFETIME,
        };
        let repository = owner.repository.clone();
        let receiver_inputs = inputs.clone();
        let owner = run_step(owner, move |(), cancellation| {
            if bootstrap.is_some_and(|manifest| {
                manifest.fence().history().lineage() != lineage
                    || manifest.fence().hold_id() != hold_id
            }) {
                return Err(corrupt());
            }
            let checked = crate::startup::open_redb_follower_startup_cancellable(
                &path,
                inputs,
                Arc::clone(cancellation),
            )
            .map_err(|error| match error {
                crate::startup::RedbStartupError::Storage(error) => error,
                _ => corrupt(),
            })?;
            let history = checked.applier.durable_history()?;
            let retained = repository
                .as_ref()
                .map(|repository| repository.attachment_manifest())
                .transpose()?
                .flatten();
            if retained.is_some_and(|retained| {
                retained.fence().history().lineage() != lineage
                    || retained.fence().hold_id() != hold_id
                    || bootstrap.is_some_and(|supplied| supplied != retained)
            }) {
                return Err(corrupt());
            }
            let bootstrap = retained.or(bootstrap);
            if history.lineage() != lineage {
                return Err(corrupt());
            }
            let attachment = match bootstrap {
                Some(manifest) if history.tail() == manifest.fence().history().tail() => {
                    Some(manifest)
                }
                Some(manifest)
                    if history.tail().sequence()
                        <= manifest.fence().history().tail().sequence() =>
                {
                    return Err(corrupt());
                }
                _ => None,
            };
            Ok((checked, attachment))
        })
        .await?;
        let (owner, attachment) = owner.separate();
        Ok(FollowerReceiver::new(
            owner,
            receiver_inputs,
            lineage,
            hold_id,
            attachment,
        ))
    }
}

/// Move-only continuous receiver. Every step retains at most one frame and
/// performs blocking storage work outside the async runtime. Cancellation,
/// malformed frames, storage errors and terminal refusals fuse this handle and
/// require validated local reopen. Transient peer unavailability retains the
/// existing durable owner for exact retry, while still returning the refusal.
/// Neither durable progress nor this owner grants application serving readiness.
pub struct FollowerReceiver {
    owner: Option<Custody<RedbFollowerApplier>>,
    startup_inputs: StartupValidationInputs,
    online_migration: Option<crate::follower_online_migration::FollowerOnlineMigrationTracker>,
    stream: Option<TailStream>,
    lineage: ChangelogLineageV3,
    hold_id: HoldId,
    promised_epoch: Arc<std::sync::atomic::AtomicU64>,
    voter_exclusion: Option<Arc<crate::replication_source::VoterExclusionFence>>,
    auto_failover: Option<crate::replication_source::AutoFailoverCoordinator>,
    lease_duration: Option<Duration>,
    attachment: Option<Manifest>,
    report_pending: bool,
    immediate_ack_flush: bool,
    projection: Option<FollowerProjectionTail>,
    reads: reads::Publication,
    startup: Option<crate::startup::FollowerStartupEvidence>,
    source_head: Option<riffdb_service::ReplicationSourceHead>,
    pending_cutover: Option<(Vec<u8>, Option<riffdb_service::ReplicationSourceHead>)>,
    /// Earliest next acknowledgement renewal while a cutover is pending.
    renewal_due: Option<Instant>,
    #[cfg(test)]
    received_barrier: Option<(
        tokio::sync::oneshot::Sender<Vec<u8>>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
}
struct TailStream {
    source: Box<dyn ReplicationItemSource>,
    /// Taken before the open was sent: no later than its acknowledgement.
    opened_at: Instant,
    deadline: Instant,
    claim_pending: bool,
    frames: u8,
}
/// Outcome of one stream open that kept the durable owner.
enum Opened {
    Stream(TailStream),
    /// Stopped, or the open ran out of its deadline.
    Idle,
    /// Refused locally before any network use.
    Refused(Failure),
    Failed(Failure),
}
impl FollowerReceiver {
    /// Pins checked local authority for restricted promotion recovery. This
    /// neither connects nor publishes ordinary reads or projection workers.
    pub(crate) async fn prepare_promotion_retry(
        &mut self,
    ) -> Result<
        (
            riffdb_storage_api::ChangelogHistoryStateV3,
            riffdb_storage_api::ReplicationFollowerStateV3,
            riffdb_storage_redb::RedbOwnedSnapshot,
        ),
        StorageError,
    > {
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        owner.deadline = Instant::now() + LIFETIME;
        let returned = run_step(owner, |applier, cancellation| {
            check_cancel(cancellation)?;
            let captured = applier.capture_read_progress_snapshot()?;
            Ok((applier, captured))
        })
        .await?;
        let (owner, captured) = returned.separate();
        self.owner = Some(owner);
        Ok(captured)
    }

    fn new(
        owner: Custody<crate::startup::CheckedRedbFollowerStartup>,
        startup_inputs: StartupValidationInputs,
        lineage: ChangelogLineageV3,
        hold_id: HoldId,
        attachment: Option<Manifest>,
    ) -> Self {
        let Custody {
            value,
            repository,
            permit,
            cancellation,
            deadline,
        } = owner;
        let (applier, startup) = value.into_parts();
        let promised_epoch = applier.promised_epoch_handle();
        let owner = Custody {
            value: applier,
            repository,
            permit,
            cancellation,
            deadline,
        };
        Self {
            owner: Some(owner),
            startup_inputs,
            online_migration: Some(
                crate::follower_online_migration::FollowerOnlineMigrationTracker::default(),
            ),
            startup: Some(startup),
            source_head: None,
            pending_cutover: None,
            renewal_due: None,
            #[cfg(test)]
            received_barrier: None,
            stream: None,
            lineage,
            hold_id,
            promised_epoch,
            voter_exclusion: None,
            auto_failover: None,
            lease_duration: None,
            attachment,
            report_pending: true,
            immediate_ack_flush: false,
            projection: Some(FollowerProjectionTail::default()),
            reads: reads::Publication::new(),
        }
    }

    pub(crate) fn take_immediate_ack_flush(&mut self) -> bool {
        std::mem::take(&mut self.immediate_ack_flush)
    }

    /// Returns a shared handle to the follower's monotonic promised leadership
    /// epoch fence (`ADR-0337` Decision 2).
    #[must_use]
    pub fn promised_epoch_handle(&self) -> Arc<std::sync::atomic::AtomicU64> {
        Arc::clone(&self.promised_epoch)
    }

    /// Monotonically advances the follower's promised leadership epoch fence
    /// (`ADR-0337` Decision 2), rejecting any subsequent frame from a lower epoch.
    pub fn record_promised_leadership_epoch(
        &self,
        epoch: riffdb_types::LeadershipEpochV1,
    ) -> riffdb_types::LeadershipEpochV1 {
        let prev = self
            .promised_epoch
            .fetch_max(epoch.get(), std::sync::atomic::Ordering::SeqCst);
        riffdb_types::LeadershipEpochV1::new(prev.max(epoch.get())).unwrap_or(epoch)
    }

    pub(crate) fn set_voter_exclusion(
        &mut self,
        voter_exclusion: Option<Arc<crate::replication_source::VoterExclusionFence>>,
    ) {
        self.voter_exclusion = voter_exclusion;
    }

    pub(crate) fn set_auto_failover(
        &mut self,
        auto_failover: Option<crate::replication_source::AutoFailoverCoordinator>,
    ) {
        if let Some(ref coord) = auto_failover {
            self.lease_duration = Some(coord.lease_duration());
        }
        self.stream = None;
        self.auto_failover = auto_failover;
        self.bound_backfill_slices();
    }

    fn bound_backfill_slices(&mut self) {
        let lease = self.renewal_lease();
        if let Some(tracker) = self.online_migration.as_mut() {
            tracker.set_lease_duration(lease);
        }
    }

    pub(crate) fn set_lease_duration(&mut self, lease_duration: Option<Duration>) {
        self.lease_duration = lease_duration;
        self.bound_backfill_slices();
    }

    pub(crate) fn has_pending_cutover(&self) -> bool {
        self.pending_cutover.is_some()
    }

    /// While a cutover frame waits on local backfill no frames are read. The
    /// election baseline is then the last frame received or the last
    /// acknowledgement renewal the primary answered, and the normal election
    /// timeout applies from it (`F-48`). While the cutover is pending a `true`
    /// answer is given at most once per election timeout, so the per-slice
    /// backfill loop cannot flood the election.
    pub(crate) fn should_start_auto_failover_election(&mut self, now: Instant) -> bool {
        let pending_cutover = self.pending_cutover.is_some();
        // A renewal this voter sent may still be counted by the primary for
        // one lease period (plus the skew margin) after it was sent, and the
        // vote would be refused until then. The election is submitted as soon
        // as that exclusion has lapsed instead of being spent on a refusal and
        // paced a whole election timeout later.
        if pending_cutover
            && let (Some(exclusion), Some(next)) = (
                self.voter_exclusion.as_ref(),
                self.lineage.leadership_epoch().checked_next(),
            )
            && exclusion.blocks_vote(next.get(), now.into())
        {
            return false;
        }
        self.auto_failover.as_mut().is_some_and(|coord| {
            if pending_cutover {
                coord.should_start_election_during_cutover_backfill(now.into())
            } else {
                coord.should_start_election(now.into())
            }
        })
    }

    pub(crate) fn auto_failover_poll_interval(&self) -> Option<Duration> {
        let d = self
            .auto_failover
            .as_ref()
            .map(crate::replication_source::AutoFailoverCoordinator::lease_duration)
            .or(self.lease_duration)?;
        Some((d / 6).max(Duration::from_millis(10)))
    }

    /// Evaluates whether the configured `AutoFailoverCoordinator` election timeout
    /// has elapsed without primary activity at `now`. When true, monotonically
    /// advances the follower's promised leadership epoch to `lineage.leadership_epoch() + 1`
    /// (`ADR-0337` Decision 2 & Decision 3) and returns the candidate epoch.
    pub(crate) fn poll_auto_failover_election(
        &mut self,
        now: Instant,
    ) -> Option<riffdb_types::LeadershipEpochV1> {
        if !self.should_start_auto_failover_election(now) {
            return None;
        }
        let next_epoch = self.lineage.leadership_epoch().checked_next()?;
        let promised = self.record_promised_leadership_epoch(next_epoch);
        Some(promised)
    }

    /// Transfers the matching startup proof once, with a live read publication.
    pub(crate) async fn prepare_service(
        &mut self,
    ) -> Result<
        (
            crate::startup::FollowerStartupEvidence,
            FollowerReadSnapshots,
            riffdb_projection::ProjectionNotifier,
        ),
        StorageError,
    > {
        let reads = self.prepare_readers().await?;
        let startup = self.startup.take().ok_or_else(unavailable)?;
        let notifier = self.reads.projection_notifier()?;
        Ok((startup, reads, notifier))
    }

    /// Seeds a read-only publication from the fully validated startup owner.
    /// No application writer, mutable root, or readiness claim is released.
    pub async fn prepare_readers(&mut self) -> Result<FollowerReadSnapshots, StorageError> {
        let mut attempt = self.reads.attempt();
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        check_cancel(&owner.cancellation)?;
        owner.deadline = Instant::now() + LIFETIME;
        let mut projection = self.projection.take().ok_or_else(unavailable)?;
        let returned = run_step(owner, move |applier, _| {
            let view = projection.capture_read_view(&applier)?;
            Ok((applier, (projection, view)))
        })
        .await?;
        let (owner, (projection, view)) = returned.separate();
        self.reads.publish(view, &[])?;
        self.projection = Some(projection);
        self.owner = Some(owner);
        attempt.complete();
        Ok(self.reads.readers())
    }

    /// Applies and locally acknowledges one exact successor, or returns `None`
    /// at a bounded connection end. The next step reconnects from local durable
    /// state. The peer must own verified confidential transport and credentials.
    /// Reports are batched at 32 frames or EOF; control-only hold receipts never
    /// create a new report by themselves, preventing idle acknowledgement churn.
    pub async fn advance(
        &mut self,
        peer: &dyn ReplicationSourcePort,
    ) -> Result<Option<Point>, Failure> {
        self.advance_until_stopped(peer, &mut worker::StopSignal::unobserved())
            .await
    }

    async fn advance_until_stopped(
        &mut self,
        peer: &dyn ReplicationSourcePort,
        stop: &mut worker::StopSignal,
    ) -> Result<Option<Point>, Failure> {
        let mut publication_attempt = self.reads.attempt();
        if self.lineage.leadership_epoch().get()
            < self
                .promised_epoch
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::StaleEpoch,
            ));
        }
        // Ownership leaves self before every possible wait. A cancelled caller
        // cannot regain an applier whose blocking operation may still be running.
        let mut owner = self.owner.take().ok_or_else(busy)?;
        let stream = self.stream.take();
        check_cancel(&owner.cancellation).map_err(storage)?;
        owner.deadline = Instant::now() + LIFETIME;
        // F-48: If a cutover frame arrived while backfill was still in progress,
        // drive one bounded backfill slice per step (refreshing `owner.deadline`
        // each step) before accepting any new stream frames.
        if let Some((pending_bytes, pending_head)) = self.pending_cutover.take() {
            let mut projection = self.projection.take().ok_or_else(busy)?;
            let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
            let startup_inputs = self.startup_inputs.clone();
            let returned = run_step(owner, move |applier, cancellation| {
                refuse_reserved_catalog(&pending_bytes)?;
                let frame = ChangelogFrameV3::decode(&pending_bytes).map_err(|_| corrupt())?;
                let covered = Point::from_receipt(frame.receipts().last().ok_or_else(corrupt)?)
                    .map_err(|_| corrupt())?;
                let meaningful = frame
                    .receipts()
                    .iter()
                    .any(crate::replication_source::receipt_requires_tail_ack_flush);
                let changes = projection.plan(&frame)?;
                check_cancel(cancellation)?;
                match online_migration.apply_frame_with_parallel_migration(
                    applier,
                    &pending_bytes,
                    &frame,
                    &startup_inputs,
                    cancellation,
                )? {
                    crate::follower_online_migration::FollowerMigrationApplyOutcome::Applied {
                        mut applier,
                        covered: applied,
                        swapped_generation,
                    } => {
                        drop(frame);
                        check_cancel(cancellation)?;
                        let changed = if swapped_generation {
                            projection = FollowerProjectionTail::default();
                            Vec::new()
                        } else {
                            projection.replay(&mut applier, changes, cancellation)?
                        };
                        if applied != covered || applier.acknowledge_durable_position()? != applied
                        {
                            return Err(corrupt());
                        }
                        let mut view = projection.capture_read_view(&applier)?;
                        view.source_head = pending_head;
                        Ok((
                            applier,
                            (
                                Some((applied, meaningful, swapped_generation, view, changed)),
                                None,
                                projection,
                                online_migration,
                            ),
                        ))
                    }
                    crate::follower_online_migration::FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                        applier,
                        prefix_applied: _,
                        pending_cutover_bytes,
                    } => Ok((
                        applier,
                        (
                            None,
                            Some((pending_cutover_bytes, pending_head)),
                            projection,
                            online_migration,
                        ),
                    )),
                }
            })
            .await
            .map_err(storage)?;
            let (mut owner, (completed, still_pending, projection, online_migration)) =
                returned.separate();
            self.projection = Some(projection);
            self.online_migration = Some(online_migration);
            if let Some(pending) = still_pending {
                self.pending_cutover = Some(pending);
                let Some(lease) = self.renewal_lease() else {
                    // No lease to keep: the unread stream is simply retained.
                    self.stream = stream.filter(|stream| Instant::now() < stream.deadline);
                    self.owner = Some(owner);
                    publication_attempt.complete();
                    return Ok(None);
                };
                // Once the election is due the primary is presumed gone: no
                // further renewal is sent, so the voter exclusion of the last
                // one lapses and this voter can vote, for itself or another.
                let sent = Instant::now();
                let renew = self.renewal_due.is_none_or(|due| sent >= due)
                    && self
                        .auto_failover
                        .as_ref()
                        .is_none_or(|coord| !coord.should_start_election(sent.into()));
                if renew {
                    // The backfill reads no frames, but a leased primary
                    // still needs this voter's acknowledgement renewed. A
                    // fresh stream opened from the durable position renews
                    // exactly that: the position held before the cutover,
                    // never the cutover itself. The request is bound to this
                    // follower's lineage and epoch, so only the primary of
                    // the current epoch serves it; its first item (the frame
                    // this follower already holds, or a clean end) is that
                    // primary's authenticated answer and moves the election
                    // baseline. The item is discarded and the stream dropped:
                    // nothing is applied, and no lease, vote or promised
                    // epoch is touched (`F-48`). The backfill goes on either
                    // way. The schedule is measured from the send instant and
                    // derived in `replication_source::lease`.
                    use crate::replication_source::lease;
                    self.renewal_due = Some(sent + lease::backfill_renewal_interval(lease));
                    let (returned, opened) = self
                        .open_stream(
                            owner,
                            peer,
                            stop,
                            Some(lease::backfill_renewal_open_timeout(lease)),
                        )
                        .await?;
                    owner = returned;
                    let mut answered = false;
                    if let Opened::Stream(mut renewal) = opened {
                        let read_deadline =
                            Instant::now() + lease::backfill_renewal_answer_timeout(lease);
                        answered = matches!(
                            stop.network(async {
                                tokio::time::timeout_at(read_deadline, renewal.source.next_item())
                                    .await
                            })
                            .await,
                            Some(Ok(Ok(Some(ReplicationItem::Frame(_)) | None)))
                        );
                    }
                    if answered && let Some(coord) = self.auto_failover.as_mut() {
                        coord.record_answered_renewal(Instant::now().into());
                    }
                }
                self.owner = Some(owner);
                publication_attempt.complete();
                return Ok(None);
            }
            let (applied, meaningful, swapped_generation, view, changed) =
                completed.ok_or_else(|| storage(corrupt()))?;
            if let Some(mut stream) = stream {
                if stream.claim_pending {
                    owner = retire_scratch(owner).await.map_err(storage)?;
                    self.attachment = None;
                    self.report_pending = false;
                    stream.claim_pending = false;
                }
                self.report_pending |= meaningful;
                stream.frames = stream.frames.saturating_add(1).min(REPORT_FRAMES);
                if !swapped_generation
                    && Instant::now() < stream.deadline
                    && (!self.report_pending || stream.frames < REPORT_FRAMES)
                {
                    self.stream = Some(stream);
                }
            } else {
                self.report_pending |= meaningful;
            }
            if let Some(coord) = self.auto_failover.as_mut() {
                coord.record_primary_activity(Instant::now().into());
            }
            self.reads.publish(view, &changed).map_err(storage)?;
            self.source_head = pending_head;
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(Some(applied));
        }
        let mut stream = match stream {
            Some(stream) => stream,
            None => {
                let (returned, opened) = self.open_stream(owner, peer, stop, None).await?;
                owner = returned;
                match opened {
                    Opened::Stream(stream) => stream,
                    Opened::Idle => {
                        self.owner = Some(owner);
                        publication_attempt.complete();
                        return Ok(None);
                    }
                    Opened::Refused(error) => {
                        self.owner = Some(owner);
                        publication_attempt.complete();
                        return Err(error);
                    }
                    Opened::Failed(error) => {
                        if transient(error) {
                            self.owner = Some(owner);
                            publication_attempt.complete();
                        }
                        return Err(error);
                    }
                }
            }
        };
        let has_pending_backfill = self.online_migration.as_ref().is_some_and(
            crate::follower_online_migration::FollowerOnlineMigrationTracker::has_pending_backfill,
        );
        let base_deadline = match self
            .auto_failover
            .as_ref()
            .map(crate::replication_source::AutoFailoverCoordinator::lease_duration)
            .or(self.lease_duration)
        {
            Some(lease) => stream
                .deadline
                .min(Instant::now() + ((lease * 2) / 3).max(Duration::from_millis(50))),
            None => stream.deadline,
        };
        let item_deadline = if has_pending_backfill {
            base_deadline.min(Instant::now() + Duration::from_millis(200))
        } else {
            base_deadline
        };
        let result = if Instant::now() >= item_deadline {
            None
        } else {
            stop.network(async {
                tokio::time::timeout_at(item_deadline, stream.source.next_item()).await
            })
            .await
            .and_then(Result::ok)
        };
        let Some(result) = result else {
            // If an online migration stage still has pending backfill batches,
            // advance one bounded slice here while retaining the live stream
            // (until `base_deadline`) so frame arrivals, acknowledgements, and
            // lease renewals keep flowing without stream teardown churn (F-48).
            if has_pending_backfill {
                let remaining_until_base = base_deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_secs(2));
                let lease_cap = self
                    .auto_failover
                    .as_ref()
                    .map(crate::replication_source::AutoFailoverCoordinator::lease_duration)
                    .or(self.lease_duration)
                    .map_or(Duration::from_secs(2), |lease| lease / 3);
                let step_budget = remaining_until_base
                    .min(lease_cap)
                    .max(Duration::from_millis(25));
                owner.deadline = Instant::now() + LIFETIME;
                let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
                let returned = run_step(owner, move |applier, cancellation| match online_migration
                    .advance_pending_backfill_step(&applier, cancellation, step_budget)
                {
                    Ok(_) => Ok((applier, (online_migration, Ok(())))),
                    Err(err)
                        if matches!(
                            err.kind(),
                            riffdb_storage_api::StorageErrorKind::Unavailable
                                | riffdb_storage_api::StorageErrorKind::LimitExceeded
                        ) =>
                    {
                        Ok((applier, (online_migration, Err(err))))
                    }
                    Err(err) => Err(err),
                })
                .await
                .map_err(storage)?;
                let (next_owner, (online_migration, step_outcome)) = returned.separate();
                self.online_migration = Some(online_migration);
                self.owner = Some(next_owner);
                // Only retain the open stream if `base_deadline` has not elapsed
                // during the backfill slice; otherwise let the next iteration
                // reconnect promptly so verified primary liveness refreshes (F-48).
                if Instant::now() < base_deadline && step_outcome.is_ok() {
                    self.stream = Some(stream);
                }
                publication_attempt.complete();
                return Ok(None);
            }
            // No storage work has started for this receive. Expiry closes only
            // the network stream; an uncertain claim remains pending for retry.
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(None);
        };
        let item = match result {
            Ok(item) => item,
            Err(error) => {
                // A failed network read has performed no local apply. Keep
                // the exact durable writer only for the closed transient class.
                if transient(error) {
                    self.owner = Some(owner);
                    publication_attempt.complete();
                }
                return Err(error);
            }
        };
        let Some(ReplicationItem::Frame(bytes)) = item else {
            if item.is_some() {
                return Err(storage(corrupt()));
            }
            if self.lineage.leadership_epoch().get()
                < self
                    .promised_epoch
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(Failure::Source(
                    riffdb_service::ReplicationStreamErrorV3::StaleEpoch,
                ));
            }
            // F-193: a verified clean EOF (Ok(None)) arrives only after the
            // authenticated primary accepted the handshake and closed the idle
            // stream cleanly (unlike HTTP/2 headers-only open or refusals).
            if let Some(coord) = self.auto_failover.as_mut() {
                coord.record_primary_activity(Instant::now().into());
            }
            if stream.claim_pending {
                owner = retire_scratch(owner).await.map_err(storage)?;
                self.attachment = None;
                self.report_pending = false;
            } else if self.report_pending {
                // Clean EOF from the source after emitting meaningful frames:
                // reconnect immediately to report the durable ack rather than
                // waiting the idle EOF retry interval.
                self.immediate_ack_flush = true;
            }
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(None);
        };
        if bytes.is_empty() || bytes.len() > MAX_CHANGELOG_FRAME_BYTES {
            return Err(storage(corrupt()));
        }
        refuse_reserved_catalog(&bytes).map_err(storage)?;
        if let Some(coord) = self.auto_failover.as_mut() {
            coord.record_primary_activity(Instant::now().into());
        }
        if self.lineage.leadership_epoch().get()
            < self
                .promised_epoch
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::StaleEpoch,
            ));
        }
        #[cfg(test)]
        if let Some((received, release)) = self.received_barrier.take() {
            let _ = received.send(bytes.to_vec());
            release.await.map_err(|_| busy())?;
        }
        // A frame received at the connection boundary gets its own bounded
        // storage step, without extending that connection's network lifetime.
        owner.deadline = Instant::now() + LIFETIME;
        let mut projection = self.projection.take().ok_or_else(busy)?;
        let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
        let startup_inputs = self.startup_inputs.clone();
        let source_head = bytes.source_head();
        let previous_head = self.source_head;
        let returned = run_step(owner, move |applier, cancellation| {
            refuse_reserved_catalog(&bytes)?;
            let frame = ChangelogFrameV3::decode(&bytes).map_err(|_| corrupt())?;
            let covered = Point::from_receipt(frame.receipts().last().ok_or_else(corrupt)?)
                .map_err(|_| corrupt())?;
            if covered.sequence() <= applier.durable_position()?.sequence() {
                return Err(corrupt());
            }
            validate_source_head(source_head, previous_head, covered)?;
            let meaningful = frame
                .receipts()
                .iter()
                .any(crate::replication_source::receipt_requires_tail_ack_flush);
            let changes = projection.plan(&frame)?;
            check_cancel(cancellation)?;
            match online_migration.apply_frame_with_parallel_migration(
                applier,
                &bytes,
                &frame,
                &startup_inputs,
                cancellation,
            )? {
                crate::follower_online_migration::FollowerMigrationApplyOutcome::Applied {
                    mut applier,
                    covered: applied,
                    swapped_generation,
                } => {
                    drop(frame);
                    check_cancel(cancellation)?;
                    let changed = if swapped_generation {
                        projection = FollowerProjectionTail::default();
                        Vec::new()
                    } else {
                        projection.replay(&mut applier, changes, cancellation)?
                    };
                    if applied != covered || applier.acknowledge_durable_position()? != applied {
                        return Err(corrupt());
                    }
                    let mut view = projection.capture_read_view(&applier)?;
                    view.source_head = source_head;
                    Ok((
                        applier,
                        (
                            Some((applied, meaningful, swapped_generation, view, changed)),
                            None,
                            projection,
                            online_migration,
                        ),
                    ))
                }
                crate::follower_online_migration::FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                    mut applier,
                    prefix_applied,
                    pending_cutover_bytes,
                } => {
                    drop(frame);
                    let prefix_view = if let Some(prefix_point) = prefix_applied {
                        if applier.acknowledge_durable_position()? != prefix_point {
                            return Err(corrupt());
                        }
                        let mut view = projection.capture_read_view(&applier)?;
                        view.source_head = source_head;
                        Some(view)
                    } else {
                        None
                    };
                    Ok((
                        applier,
                        (
                            None,
                            Some((pending_cutover_bytes, prefix_view)),
                            projection,
                            online_migration,
                        ),
                    ))
                }
            }
        })
        .await
        .map_err(storage)?;
        let (mut owner, (completed, pending_cutover, projection, online_migration)) =
            returned.separate();
        self.projection = Some(projection);
        self.online_migration = Some(online_migration);
        if let Some(coord) = self.auto_failover.as_mut() {
            coord.record_primary_activity(Instant::now().into());
        }
        if let Some((pending_bytes, prefix_view)) = pending_cutover {
            if let Some(view) = prefix_view {
                self.reads.publish(view, &[]).map_err(storage)?;
            }
            self.pending_cutover = Some((pending_bytes, source_head));
            match self.renewal_lease() {
                // The acknowledgement this stream's open carried is the last
                // one the primary has; renewals are scheduled from it and the
                // stream, which is not read again, is dropped.
                Some(lease) => {
                    self.renewal_due = Some(
                        stream.opened_at
                            + crate::replication_source::lease::backfill_renewal_interval(lease),
                    );
                }
                None if Instant::now() < stream.deadline => self.stream = Some(stream),
                None => {}
            }
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(None);
        }
        let (applied, meaningful, swapped_generation, view, changed) =
            completed.ok_or_else(|| storage(corrupt()))?;
        if stream.claim_pending {
            owner = retire_scratch(owner).await.map_err(storage)?;
            self.attachment = None;
            self.report_pending = false;
            stream.claim_pending = false;
        }
        self.report_pending |= meaningful;
        stream.frames = stream.frames.saturating_add(1).min(REPORT_FRAMES);
        if !swapped_generation
            && Instant::now() < stream.deadline
            && (!self.report_pending || stream.frames < REPORT_FRAMES)
        {
            self.stream = Some(stream);
        }
        self.reads.publish(view, &changed).map_err(storage)?;
        self.source_head = source_head;
        self.owner = Some(owner);
        publication_attempt.complete();
        Ok(Some(applied))
    }

    /// Opens one stream from the durable position, which is also this
    /// follower's acknowledgement of it. Storage failure fuses the receiver;
    /// every network outcome returns the owner.
    async fn open_stream(
        &mut self,
        owner: Custody<RedbFollowerApplier>,
        peer: &dyn ReplicationSourcePort,
        stop: &mut worker::StopSignal,
        open_timeout: Option<Duration>,
    ) -> Result<(Custody<RedbFollowerApplier>, Opened), Failure> {
        let opened_at = Instant::now();
        let lineage = self.lineage;
        let attachment = self.attachment;
        let returned = run_step(owner, move |mut applier, flag| {
            let history = applier.durable_history()?;
            if history.lineage() != lineage
                || attachment
                    .is_some_and(|manifest| history.tail() != manifest.fence().history().tail())
            {
                return Err(corrupt());
            }
            let position = applier.resume_stream()?;
            check_cancel(flag)?;
            if applier.acknowledge_durable_position()? != position {
                return Err(corrupt());
            }
            Ok((applier, position))
        })
        .await
        .map_err(storage)?;
        let (owner, position) = returned.separate();
        // Once the election is due the primary is presumed gone, and this
        // voter stops renewing its acknowledgement: every renewal records a
        // vote exclusion before it is sent, sent or not, so a voter retrying a
        // dead primary would refuse every vote, its own included, forever.
        // It still listens on an unacknowledged tail stream, so a primary
        // that is only slow is heard again; its first answer moves the
        // election baseline and renewals resume.
        let election_due = self
            .auto_failover
            .as_ref()
            .is_some_and(|coord| coord.should_start_election(opened_at.into()));
        let phase = match self.attachment {
            Some(manifest) => ReplicationPhase::Attach {
                manifest: manifest.encode().map_err(|_| storage(corrupt()))?,
            },
            None if election_due => ReplicationPhase::Tail,
            None if self.report_pending
                || self.auto_failover.is_some()
                || self.lease_duration.is_some() =>
            {
                ReplicationPhase::Follower {
                    hold_id: *self.hold_id.as_bytes(),
                }
            }
            None => ReplicationPhase::Tail,
        };
        // Only an acknowledging open reports the durable position.
        let reports_position = !matches!(phase, ReplicationPhase::Tail);
        let request = ReplicationRequest {
            database_id: lineage.database_id(),
            history_incarnation: lineage.history_incarnation(),
            leadership_epoch: lineage.leadership_epoch().get(),
            phase,
            after_sequence: position.sequence().get(),
            after_hash: position.history_hash(),
            after_frontier: position.frontier(),
            readable_format: ChangelogFrameV3::IDENTITY.to_owned(),
            catalog_digest: lineage.catalog_digest(),
            maximum_frame_bytes: MAX_CHANGELOG_FRAME_BYTES as u64,
            maximum_transitions: MAX_STAGED_COMMANDS as u64,
        };
        if matches!(
            request.phase,
            ReplicationPhase::Follower { .. } | ReplicationPhase::Attach { .. }
        ) && let Some(exclusion) = &self.voter_exclusion
            && !exclusion.record_acknowledgement_exclusion(
                lineage.leadership_epoch().get(),
                std::time::Instant::now(),
            )
        {
            return Ok((
                owner,
                Opened::Refused(Failure::Source(
                    riffdb_service::ReplicationStreamErrorV3::StaleEpoch,
                )),
            ));
        }
        let deadline = owner.deadline;
        let open_deadline = match open_timeout.map(|timeout| opened_at + timeout) {
            Some(capped) => deadline.min(capped),
            None => match self.renewal_lease() {
                Some(lease) => {
                    deadline.min(Instant::now() + ((lease * 2) / 3).max(Duration::from_millis(50)))
                }
                None => deadline.min(Instant::now() + Duration::from_secs(30)),
            },
        };
        let opened = match stop
            .network(async { tokio::time::timeout_at(open_deadline, peer.open(request)).await })
            .await
        {
            Some(Ok(Ok(source))) => Opened::Stream(TailStream {
                source,
                opened_at,
                deadline: open_deadline,
                claim_pending: self.report_pending && reports_position,
                frames: 0,
            }),
            Some(Ok(Err(error))) => Opened::Failed(error),
            None | Some(Err(_)) => Opened::Idle,
        };
        Ok((owner, opened))
    }

    /// The lease period this follower renews its acknowledgement within.
    fn renewal_lease(&self) -> Option<Duration> {
        self.auto_failover
            .as_ref()
            .map(crate::replication_source::AutoFailoverCoordinator::lease_duration)
            .or(self.lease_duration)
    }

    /// Drains the owned applier outside the async runtime, without writing the
    /// source CLEAN lifecycle. Cancellation retains capacity until close ends.
    pub async fn close(mut self) -> Result<(), StorageError> {
        self.reads.withdraw();
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        self.stream.take();
        owner.deadline = Instant::now() + LIFETIME;
        run_step(owner, |applier, _| applier.close()).await?;
        Ok(())
    }
}
fn validate_source_head(
    head: Option<riffdb_service::ReplicationSourceHead>,
    previous: Option<riffdb_service::ReplicationSourceHead>,
    covered: Point,
) -> Result<(), StorageError> {
    let Some(head) = head else {
        return Ok(());
    };
    let covers = |frontier: riffdb_types::DualFrontier, prior| {
        frontier == prior || frontier.advances_from(prior)
    };
    if head.transaction_sequence() < covered.sequence().get()
        || !covers(head.frontier(), covered.frontier())
        || (head.transaction_sequence() == covered.sequence().get()
            && head.frontier() != covered.frontier())
        || previous.is_some_and(|prior| {
            head.transaction_sequence() < prior.transaction_sequence()
                || !covers(head.frontier(), prior.frontier())
                || (head.transaction_sequence() == prior.transaction_sequence()
                    && head.frontier() != prior.frontier())
        })
    {
        return Err(corrupt());
    }
    Ok(())
}

async fn retire_scratch(
    mut owner: Custody<RedbFollowerApplier>,
) -> Result<Custody<RedbFollowerApplier>, StorageError> {
    let Some(repository) = owner.repository.clone() else {
        return Ok(owner);
    };
    owner.deadline = Instant::now() + LIFETIME;
    run_step(owner, move |mut applier, cancellation| {
        check_cancel(cancellation)?;
        applier.retire_bootstrap_scratch(&repository)?;
        Ok(applier)
    })
    .await
}
impl std::fmt::Debug for FollowerReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FollowerReceiver([redacted])")
    }
}
fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}
/// ADR-0399: a peer frame naming exactly the reserved catalog V1 or V2 is
/// another release's format. It is refused before the frame is decoded, so
/// the typed refusal (`create_new_database`) is the same whether or not the
/// build compiles the frozen-vector decoders; any other bytes are decoded and
/// refused as corruption when damaged.
fn refuse_reserved_catalog(bytes: &[u8]) -> Result<(), StorageError> {
    if ChangelogFrameV3::declares_reserved_catalog(bytes) {
        return Err(StorageError::incompatible_format(
            riffdb_storage_api::FormatRemedy::CreateNewDatabase,
            riffdb_storage_api::FormatRefusalCause::EarlierRelease,
        ));
    }
    Ok(())
}
fn storage(error: StorageError) -> Failure {
    Failure::Source(riffdb_storage_api::ChangelogCursorErrorV3::Storage(error).into())
}
fn transient(error: Failure) -> bool {
    matches!(
        error,
        Failure::Unavailable
            | Failure::Source(riffdb_service::ReplicationStreamErrorV3::Unavailable)
    )
}
fn busy() -> Failure {
    Failure::Unavailable
}

#[cfg(test)]
#[path = "replication_follower_receiver_tests.rs"]
mod tests;
