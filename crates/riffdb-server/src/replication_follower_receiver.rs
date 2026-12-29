//! Bounded continuous receive/apply custody, below the application boundary.
#[path = "replication_follower_projection_worker.rs"]
mod projection_worker;
#[path = "replication_follower_reads.rs"]
mod reads;
pub use reads::{FollowerReadSnapshots, FollowerReadView};

#[path = "replication_follower_worker.rs"]
mod worker;
use super::*;
use crate::replication_bootstrap::projection_tail::FollowerProjectionTail;
use futures_util::FutureExt as _;
use riffdb_service::{
    ReplicationFailure as Failure, ReplicationItem, ReplicationItemSource, ReplicationPhase,
    ReplicationRequest, ReplicationSourcePort,
};
use riffdb_storage_api::{
    ChangelogAttributionV3, ChangelogFrameV3, ChangelogHistoryPointV3 as Point, ChangelogLineageV3,
    MAX_CHANGELOG_FRAME_BYTES, MAX_STAGED_COMMANDS, ReplicationSourceHoldIdV1 as HoldId,
};
use std::collections::VecDeque;
pub use worker::RunningFollowerReceiver;

/// Test fixtures only: while the test's stream hold keeps `first` back and
/// `RIFFDB_TEST_STREAM_RECEIVED` names a file, takes every item the transport
/// has delivered into the stream's lookahead, as an unheld receiver would
/// read them, and appends the highest application frontier received so far
/// to that file whenever it rises. A test that releases the hold only once
/// every write it made has been received makes the batches that follow see
/// a fully delivered backlog, which batching alone never waits for (ADR-0415
/// decision 1). Taking stops at the stream's end or failure, which keeps its
/// place in the lookahead, and after `RECEIVED_LOOKAHEAD` items; the watch
/// gives up after two minutes, as the hold does.
#[cfg(feature = "test-fixtures")]
async fn receive_while_held(stream: &mut TailStream, first: &[u8]) {
    const RECEIVED_LOOKAHEAD: usize = 1_024;
    let Some(path) = std::env::var_os("RIFFDB_TEST_STREAM_RECEIVED") else {
        return;
    };
    let frontier = |bytes: &[u8]| {
        ChangelogFrameV3::decode(bytes).ok().and_then(|frame| {
            frame
                .receipts()
                .iter()
                .filter_map(|receipt| receipt.binding().covered_frontier.application())
                .map(|sequence| sequence.get())
                .max()
        })
    };
    let mut highest = frontier(first).unwrap_or_default();
    let mut reported = None;
    let mut taking = true;
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(10));
    for _ in 0..12_000 {
        while taking && stream.lookahead.len() < RECEIVED_LOOKAHEAD {
            let Some(item) = stream.source.next_item().now_or_never() else {
                break;
            };
            match &item {
                Ok(Some(ReplicationItem::Frame(bytes))) => {
                    highest = highest.max(frontier(bytes).unwrap_or_default());
                }
                _ => taking = false,
            }
            stream.lookahead.push_back(item);
        }
        if reported != Some(highest) {
            reported = Some(highest);
            if let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
            {
                use std::io::Write as _;
                let _ = writeln!(file, "{highest}");
            }
        }
        if !crate::control_plane_host::fixture::stream_hold_raised() {
            return;
        }
        tick.tick().await;
    }
}

/// At most this many durable frames wait for one acknowledgement.
const REPORT_FRAMES: u8 = 32;
/// How long a stream may stay quiet before a follower acknowledges, on that
/// open stream, the durable frames it has not yet acknowledged. Frames that
/// arrive within it coalesce into one acknowledgement (ADR-0413 decision 1).
const ACKNOWLEDGEMENT_QUIET: Duration = Duration::from_millis(20);
/// How often an idle control-plane follower checks whether a new primary was
/// designated so a half-open stream to a paused or silently blackholed former
/// primary is dropped and re-targeted promptly instead of waiting for the
/// 15-minute stream lifetime.
const DESIGNEE_CHECK_INTERVAL: Duration = Duration::from_millis(100);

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
            deadline: seam_ports::now() + LIFETIME,
        };
        let repository = owner.repository.clone();
        let receiver_inputs = inputs.clone();
        let commit_profile = self.commit_profile;
        let extent_profile = self.extent_profile;
        let cache_profile = self.cache_profile;
        let owner = run_step(owner, move |(), cancellation| {
            // A bootstrap installs the source's current state, which may be
            // the configured lineage after epoch steps (ADR-0403 decision
            // 6); `validate_manifest` already refused one below this
            // member's vote when it was installed.
            if bootstrap.is_some_and(|manifest| {
                !lineage.continues_into(manifest.fence().history().lineage())
                    || manifest.fence().hold_id() != hold_id
            }) {
                return Err(corrupt());
            }
            // ADR-0380 decision 16: if a previous run committed `C` on the
            // follower's stage before crashing prior to rename, finish the
            // rename now (retaining the prepared marker -> silent-at-`C`).
            crate::follower_online_migration::resolve_follower_prepared_cutover_at_startup(&path)?;
            let checked = crate::startup::open_redb_follower_startup_with_all_profiles_cancellable(
                &path,
                inputs,
                commit_profile,
                extent_profile,
                cache_profile,
                Arc::clone(cancellation),
            )
            .map_err(|error| match error {
                crate::startup::RedbStartupError::Storage(error) => error,
                _ => corrupt(),
            })?;
            let history = checked.applier.journal_tail_history()?;
            let retained = repository
                .as_ref()
                .map(|repository| repository.attachment_manifest())
                .transpose()?
                .flatten();
            // A retained manifest is pending at its fence or at a later point
            // this store tailed to across an epoch step (ADR-0403 decision
            // 6): the store's applied lineage continues from the manifest's.
            // Under a control plane `lineage` is that applied lineage, which
            // may already be past the manifest's epoch.
            if retained.is_some_and(|retained| {
                !retained
                    .fence()
                    .history()
                    .lineage()
                    .continues_into(history.lineage())
                    || retained.fence().hold_id() != hold_id
                    || bootstrap.is_some_and(|supplied| supplied != retained)
            }) {
                return Err(corrupt());
            }
            let bootstrap = retained.or(bootstrap);
            // The configured lineage, or that lineage after epoch steps this
            // follower applied (ADR-0403 decisions 6 and 7).
            if !lineage.continues_into(history.lineage()) {
                return Err(corrupt());
            }
            // An attachment is confirmed by retiring the bootstrap scratch,
            // at the open the source accepted. While the repository still
            // retains its manifest it is pending, even past the fence: a
            // receiver fenced by its vote tails across an epoch step before
            // it attaches (ADR-0403 decision 6). A supplied manifest alone
            // is pending only at its fence.
            let attachment = match bootstrap {
                Some(manifest) if !leads_to(manifest.fence().history().tail(), history.tail()) => {
                    return Err(corrupt());
                }
                Some(manifest)
                    if retained.is_some()
                        || history.tail() == manifest.fence().history().tail() =>
                {
                    Some(manifest)
                }
                _ => None,
            };
            Ok((checked, (attachment, history.lineage())))
        })
        .await?;
        let (owner, (attachment, applied_lineage)) = owner.separate();
        Ok(FollowerReceiver::new(
            owner,
            receiver_inputs,
            applied_lineage,
            hold_id,
            attachment,
        ))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SuffixProbeState {
    Idle,
    Armed,
    Probed,
}

/// Move-only continuous receiver. Every step retains at most one frame and
/// performs blocking storage work outside the async runtime. Cancellation,
/// malformed frames, storage errors and terminal refusals fuse this handle and
/// require validated local reopen. Transient peer unavailability retains the
/// existing durable owner for exact retry, while still returning the refusal.
/// Neither durable progress nor this owner grants application serving readiness.
pub struct FollowerReceiver {
    /// Dedicated background follower projection worker (`ADR-0392` decision 12).
    /// Declared BEFORE `owner` so it drops and releases its `Arc<SharedRedb>`
    /// before the applier closes. Wrapped in a mutex so terminal failures and
    /// async cancellation stop it via `Attempt::on_withdraw` immediately.
    projection_worker: Arc<std::sync::Mutex<Option<projection_worker::FollowerProjectionWorker>>>,
    owner: Option<Custody<RedbFollowerApplier>>,
    startup_inputs: StartupValidationInputs,
    online_migration: Option<crate::follower_online_migration::FollowerOnlineMigrationTracker>,
    stream: Option<TailStream>,
    lineage: ChangelogLineageV3,
    hold_id: HoldId,
    /// The control-plane vote cell, when a control plane is configured: a
    /// frame of an epoch below the persisted vote is neither applied nor
    /// acknowledged once received (ADR-0387 decision 6a).
    vote: Option<Arc<riffdb_commit::ControlVoteCell>>,
    attachment: Option<Manifest>,
    /// The last receive ended a stream that could not carry its owed
    /// acknowledgement, so the reopen that acknowledges is owed now.
    reopen_to_acknowledge: bool,
    /// A prompt reopen was taken and no acknowledgement has travelled on a
    /// stream since: a repeat is paced, so a source with no acknowledgement
    /// half cannot make the worker spin.
    reopened_promptly: bool,
    /// The stream just ended on a designee's `Fork` anchor sent alone: the
    /// only answer that starts a crossing (ADR-0410 Amendment 5 decision 3).
    fork_anchor_offered: bool,
    /// State of the non-acknowledging `Follower` suffix probe sent to a `Fork`
    /// designee after a vote-fenced `Tail` open was answered `HistoryDiverged`
    /// (ADR-0410 Amendment 8 decisions 2 & 5, CPC-006).
    suffix_probe: SuffixProbeState,
    /// The header epoch of the last frame applied: the first frame of
    /// another header epoch is applied alone (ADR-0415 decision 2).
    applied_header_epoch: Option<u64>,
    projection: Option<FollowerProjectionTail>,
    reads: reads::Publication,
    /// Zero-polling notification fired by `FollowerJournalRuntime` whenever an
    /// in-place follower checkpoint commits to redb (`ADR-0422` decision 5).
    materialized_notify: Arc<tokio::sync::Notify>,
    /// Last `RedbFollowerApplier::materialized_version()` published into `reads`.
    published_materialized_version: u64,
    /// Coalesced projection tail changes for journaled batches awaiting their
    /// in-place checkpoint commit into redb (`ADR-0422` decision 5).
    pending_projection_changes:
        Option<crate::replication_bootstrap::projection_tail::ProjectionTailChanges>,
    /// True if a silent-at-`C` marker was cleared on a journaled batch whose
    /// read view will publish once materialized.
    pending_cleared_silent_marker: bool,
    startup: Option<crate::startup::FollowerStartupEvidence>,
    source_head: Option<riffdb_service::ReplicationSourceHead>,
    pending_cutover: Option<(Vec<u8>, Option<riffdb_service::ReplicationSourceHead>)>,
    /// True while one or more offline `ContractMigrationBatch` frames have been
    /// durably applied ahead of `ContractMigrationCutover`, so read views and
    /// projection replay stay on the last consistent predecessor prefix until
    /// cutover completes (`ADR-0380` decision 20, `MIG-023`).
    offline_migration_in_flight: bool,
    /// Last cutover reports sent on stream open (`ADR-0380` decisions 2 and 8).
    cutover_reports: riffdb_service::CutoverStreamReportsV1,
    /// Latest prepare refusal to report on the next stream open (`ADR-0380`
    /// decision 8).
    prepare_refused: Option<riffdb_service::CutoverPrepareRefusalV1>,
    /// Sticky health-degradation flag after a follower stage fails trial apply
    /// (`ADR-0380` decision 8, `CQA-010`), cleared only when the follower
    /// subsequently completes or prepares a cutover or restarts cleanly.
    prepare_trial_failed: bool,
    /// Active durable prepared marker (`RDBOMPV1`) while this follower's store
    /// is at `P` awaiting `CutoverHeld` (`ADR-0380` decisions 8 and 10).
    prepared_marker: Option<riffdb_storage_api::OnlineMigrationPreparedMarkerV1>,
    /// Active durable prepared marker while this follower's store is ALREADY
    /// at `C` (`ADR-0380` decision 14): refuses ALL application requests
    /// (including reads) until `C` is held or abandoned.
    silent_unheld_cutover: Option<riffdb_storage_api::OnlineMigrationPreparedMarkerV1>,
    /// True when cutover reports changed (`stage_ready`, `prepared`,
    /// `prepare_refused`, or `CutoverHeld` activation) and the follower should
    /// reopen promptly without retry backoff.
    reopen_for_cutover_report: bool,
    #[cfg(test)]
    received_barrier: Option<(
        tokio::sync::oneshot::Sender<Vec<u8>>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    /// A durable frame's reads a test's publication hold kept back, with
    /// the projection changes they owe.
    #[cfg(feature = "test-fixtures")]
    held_publication: Option<(FollowerReadView, Vec<riffdb_types::ProjectionIdentity>)>,
}
struct TailStream {
    source: Box<dyn ReplicationItemSource>,
    /// The acknowledgement half of a `Follower` or `Attach` stream.
    acknowledgements: Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>>,
    /// The lineage the stream's handshake bound; every acknowledgement on
    /// it names a point of this lineage, under this epoch.
    lineage: ChangelogLineageV3,
    deadline: SeamInstant,
    claim_pending: bool,
    /// Durable frames applied from this stream and not yet acknowledged.
    frames: u8,
    /// The latest durable point not yet acknowledged on this stream.
    owed: Option<Point>,
    /// The control-plane designee `(node_id, epoch)` active when this stream
    /// opened, so an idle follower drops a half-open stream to a paused or
    /// silently partitioned predecessor as soon as a new designation applies.
    designee: Option<(
        riffdb_storage_api::control_store::ControlNodeIdV1,
        riffdb_types::LeadershipEpochV1,
    )>,
    /// Items already taken from the transport but not yet applied: a frame
    /// that ended a batch, or one a batch left for the next (ADR-0415). In
    /// production it holds at most one batch's frames and one further item;
    /// under test fixtures, `receive_while_held` fills it with up to
    /// `RECEIVED_LOOKAHEAD` items while the test's stream hold is raised.
    lookahead: VecDeque<Result<Option<ReplicationItem>, Failure>>,
}
impl TailStream {
    /// Records `frames` durable frames applied from this stream in one batch:
    /// a batch counts as its frames toward the acknowledgement bound.
    fn applied(&mut self, point: Point, frames: usize) {
        let frames = u8::try_from(frames).unwrap_or(REPORT_FRAMES);
        self.frames = self.frames.saturating_add(frames).min(REPORT_FRAMES);
        self.owed = Some(point);
    }
}
/// Outcome of one stream open that kept the durable owner.
enum Opened {
    Stream(Box<TailStream>),
    /// Stopped, or the open ran out of its deadline.
    Idle,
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
        let mut worker_guard = WorkerFuseGuard::new(&self.projection_worker);
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        owner.deadline = seam_ports::now() + LIFETIME;
        let returned = run_step(owner, |applier, cancellation| {
            check_cancel(cancellation)?;
            let captured = applier.capture_read_progress_snapshot()?;
            Ok((applier, captured))
        })
        .await?;
        let (owner, captured) = returned.separate();
        self.owner = Some(owner);
        worker_guard.disarm();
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
        let materialized_notify = Arc::new(tokio::sync::Notify::new());
        let notify_waker = Arc::clone(&materialized_notify);
        applier.set_materialized_waker(Arc::new(move || notify_waker.notify_one()));
        let published_materialized_version = applier.materialized_version();
        let reads = reads::Publication::new();
        let projection_worker = Arc::new(std::sync::Mutex::new(
            applier.projection_ports().ok().map(|ports| {
                projection_worker::FollowerProjectionWorker::spawn(
                    ports,
                    reads.projection_refresh_publisher(),
                )
            }),
        ));
        let owner = Custody {
            value: applier,
            repository,
            permit,
            cancellation,
            deadline,
        };
        Self {
            projection_worker,
            owner: Some(owner),
            startup_inputs,
            online_migration: Some(
                crate::follower_online_migration::FollowerOnlineMigrationTracker::default(),
            ),
            startup: Some(startup),
            source_head: None,
            pending_cutover: None,
            offline_migration_in_flight: false,
            cutover_reports: riffdb_service::CutoverStreamReportsV1::NONE,
            prepare_refused: None,
            prepare_trial_failed: false,
            prepared_marker: None,
            silent_unheld_cutover: None,
            reopen_for_cutover_report: false,
            #[cfg(test)]
            received_barrier: None,
            #[cfg(feature = "test-fixtures")]
            held_publication: None,
            stream: None,
            lineage,
            hold_id,
            vote: None,
            attachment,
            reopen_to_acknowledge: false,
            reopened_promptly: false,
            fork_anchor_offered: false,
            suffix_probe: SuffixProbeState::Idle,
            applied_header_epoch: None,
            projection: Some(FollowerProjectionTail::default()),
            reads,
            materialized_notify,
            published_materialized_version,
            pending_projection_changes: None,
            pending_cleared_silent_marker: false,
        }
    }

    fn wake_projection_worker(&self, catalog_changed: bool) {
        if let Ok(guard) = self.projection_worker.lock()
            && let Some(worker) = guard.as_ref()
        {
            worker.wake(catalog_changed);
        }
    }

    async fn stop_projection_worker_async(&mut self) {
        let taken = self
            .projection_worker
            .lock()
            .ok()
            .and_then(|mut guard| guard.take());
        if let Some(worker) = taken {
            worker.stop_async().await;
        }
    }

    async fn rebind_projection_worker_async(
        &mut self,
        ports: riffdb_storage_redb::RedbFollowerProjectionPorts,
    ) {
        self.stop_projection_worker_async().await;
        let fresh = projection_worker::FollowerProjectionWorker::spawn(
            ports,
            self.reads.projection_refresh_publisher(),
        );
        if let Ok(mut guard) = self.projection_worker.lock() {
            *guard = Some(fresh);
        }
    }

    /// Fences this receiver by the control plane's vote cell.
    pub(crate) fn set_control_vote(&mut self, vote: Option<Arc<riffdb_commit::ControlVoteCell>>) {
        self.vote = vote;
    }

    /// Whether `error` is a source's stale-epoch refusal of a follower under
    /// a control plane: a follower behind the source's epoch step, which
    /// reconnects rather than fails (only a foreign lineage is terminal).
    pub(crate) fn behind_a_step(&self, error: Failure) -> bool {
        self.under_control_plane()
            && error == Failure::Source(riffdb_service::ReplicationStreamErrorV3::StaleEpoch)
    }

    /// Whether `error` on an open, stream read, or acknowledgement keeps the
    /// local store and read publication intact: transient refusals, a
    /// control-plane stale-epoch step, `BehindForkAnchor`, `TruncateSuffix`
    /// (whose worker branch restarts to rebuild under the designee's receipt),
    /// or `HistoryDiverged` (whose worker branch probes or retries at bounded
    /// backoff per ADR-0410 Amendment 8 decision 5).
    fn keeps_publication_on_failure(&self, error: Failure) -> bool {
        transient(error)
            || self.behind_a_step(error)
            || (self.under_control_plane()
                && matches!(
                    error,
                    Failure::BehindForkAnchor | Failure::TruncateSuffix | Failure::HistoryDiverged
                ))
    }

    /// Reports, or clears, a source that keeps refusing this follower as
    /// behind its epoch step. A newly reported stall degrades the replication
    /// health component and writes one operational event; repeated reports
    /// of the same stall write nothing.
    pub(crate) fn report_source_stall(&self, stalled: bool) {
        if self
            .reads
            .set_source_stalled(stalled || self.prepare_trial_failed)
            && stalled
        {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::FollowerBehindEpochStep {
                    attempts: worker::STALL_REPORT_ATTEMPTS,
                },
            );
        }
    }

    /// Degrades the replication health component for a source that keeps
    /// refusing this follower for another reason; its event is the worker's
    /// (RDB-LOG-0309). The next accepted attempt clears it.
    pub(crate) fn report_source_refusal(&self) {
        let _ = self.reads.set_source_stalled(true);
    }

    /// Whether this receiver runs under a configured control plane.
    pub(crate) fn under_control_plane(&self) -> bool {
        self.vote.is_some()
    }

    /// Whether the persisted vote maps above this receiver's epoch. The
    /// receiver then pauses: it applies and acknowledges nothing of that
    /// epoch, but keeps its durable store and published reads, so the
    /// frontier reports a designation reads stay answerable.
    pub(crate) fn fenced_by_vote(&self) -> bool {
        !self.vote_admits_lineage()
    }

    /// Whether a frame of this receiver's epoch may be applied or
    /// acknowledged now: no persisted vote maps above it.
    fn vote_admits_lineage(&self) -> bool {
        self.vote
            .as_ref()
            .is_none_or(|vote| vote.admits_frame_epoch(self.lineage.leadership_epoch()))
    }

    /// Whether a received frame headed by `epoch` may be applied: no
    /// persisted vote maps above it (ADR-0403 decision 6).
    fn vote_admits_epoch(&self, epoch: u64) -> bool {
        vote_admits_epoch(self.vote.as_deref(), epoch)
    }

    /// Moves the receiver's epoch to `applied`, the lineage of the history it
    /// just applied and published, once an epoch step moved it up (ADR-0403
    /// decision 6): the vote fence then reads the stepped epoch. Never
    /// moves to another incarnation or down.
    fn follow_applied_lineage(&mut self, applied: riffdb_storage_api::ChangelogLineageV3) {
        if self.lineage.continues_into(applied) {
            self.lineage = applied;
        }
    }

    /// Whether the stream that just ended carried a designee's `Fork` anchor
    /// alone, which the generation crosses in place (ADR-0410 Amendment 5
    /// decision 3). Taken once.
    pub(crate) fn take_fork_anchor_offered(&mut self) -> bool {
        std::mem::take(&mut self.fork_anchor_offered)
    }

    /// Resets the suffix probe state after a stream accepted or closed cleanly.
    pub(crate) fn clear_suffix_probe(&mut self) {
        self.suffix_probe = SuffixProbeState::Idle;
    }

    /// Advances the suffix probe state when a control-plane follower receives
    /// `HistoryDiverged` (ADR-0410 Amendment 8 decisions 2 & 5).
    ///
    /// Returns `true` when the previous open was a vote-fenced `Tail` open and
    /// this node's applied `Fork` designation matches this store's incarnation,
    /// arming an immediate non-acknowledging `Follower { hold_id }` probe so a
    /// quorum or rebootstrap-permitted designee can commit its `DiscardSuffix`
    /// receipt and answer `TruncateSuffix`.
    ///
    /// Returns `false` when the `Follower { hold_id }` probe itself was
    /// answered `HistoryDiverged` (e.g., local-ack mode awaiting `riffdb
    /// follower rebootstrap`) or when no matching `Fork` anchor is applied;
    /// when a matching `Fork` anchor is applied, it re-arms for the next
    /// bounded-backoff reopen so a later `rebootstrap` permission is picked up.
    pub(crate) fn advance_suffix_probe_on_diverged(&mut self) -> bool {
        let matches_fork = self.under_control_plane()
            && self.attachment.is_none()
            && self.fenced_by_vote()
            && crate::control_plane_host::applied_fork_anchor().is_some_and(
                |(_, fork_incarnation, _, _)| {
                    fork_incarnation == self.lineage.history_incarnation()
                },
            );
        if !matches_fork {
            self.suffix_probe = SuffixProbeState::Idle;
            return false;
        }
        match self.suffix_probe {
            SuffixProbeState::Idle => {
                self.suffix_probe = SuffixProbeState::Armed;
                true
            }
            SuffixProbeState::Probed => {
                self.suffix_probe = SuffixProbeState::Armed;
                false
            }
            SuffixProbeState::Armed => false,
        }
    }

    pub(crate) fn has_pending_cutover(&self) -> bool {
        self.pending_cutover.is_some()
    }

    /// Whether a cutover report transition (`stage_ready`, `prepared`,
    /// `prepare_refused`, or `CutoverHeld` activation) requires an immediate
    /// stream reopen (`ADR-0380` decisions 2, 8 and 10).
    pub(crate) fn take_cutover_report_reopen(&mut self) -> bool {
        std::mem::take(&mut self.reopen_for_cutover_report)
    }

    /// Whether this follower holds a durable prepared marker awaiting a
    /// `CutoverHeld` notice or successor stream (`ADR-0380` decision 10):
    /// retries without exponential backoff while the primary swaps.
    pub(crate) fn is_prepared_awaiting_held(&self) -> bool {
        self.prepared_marker.is_some() || self.silent_unheld_cutover.is_some()
    }

    /// The prepared marker of a silent-at-`C` follower (`ADR-0380` decision
    /// 14), if this follower's store is at an unheld `C`.
    pub(crate) fn silent_unheld_cutover(
        &self,
    ) -> Option<&riffdb_storage_api::OnlineMigrationPreparedMarkerV1> {
        self.silent_unheld_cutover.as_ref()
    }

    /// Whether the receive that just ended owes an acknowledging reopen now
    /// (ADR-0413 decision 3: within the 20 ms bound, not the retry pacing).
    /// Granted once until an acknowledgement travels on a stream again, so a
    /// source that never carries acknowledgements is paced like any other.
    pub(crate) fn take_prompt_reopen(&mut self) -> bool {
        if !std::mem::take(&mut self.reopen_to_acknowledge) || self.reopened_promptly {
            return false;
        }
        self.reopened_promptly = true;
        true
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
        let mut attempt = self
            .reads
            .attempt()
            .on_withdraw(worker_fuse_hook(&self.projection_worker));
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        check_cancel(&owner.cancellation)?;
        owner.deadline = seam_ports::now() + LIFETIME;
        let mut projection = self.projection.take().ok_or_else(unavailable)?;
        let returned = run_step(owner, move |applier, _| {
            let history = applier.journal_tail_history()?;
            let version = applier.materialized_version();
            let marker =
                riffdb_storage_redb::read_active_follower_prepared_marker(applier.database_path())?;
            let silent_marker = marker
                .as_ref()
                .filter(|m| m.cutover().position() == history.tail())
                .cloned();
            let prepared_marker = marker
                .as_ref()
                .filter(|m| {
                    m.lineage() == history.lineage() && m.cutover().predecessor() == history.tail()
                })
                .cloned();
            let view = if silent_marker.is_some() {
                None
            } else {
                Some(projection.capture_read_view(&applier)?)
            };
            Ok((
                applier,
                (
                    projection,
                    history,
                    view,
                    silent_marker,
                    prepared_marker,
                    version,
                ),
            ))
        })
        .await?;
        let (owner, (projection, history, view, silent_marker, prepared_marker, version)) =
            returned.separate();
        self.published_materialized_version = version;
        self.silent_unheld_cutover = silent_marker;
        self.prepared_marker = prepared_marker;
        if let Some(view) = view {
            self.reads.publish(view, &[])?;
            self.wake_projection_worker(true);
        } else {
            // Silent-at-`C` (`ADR-0380` decision 14): record durable history
            // for frontier reports while keeping read views unpublished so
            // every application read is refused until `C` is held or
            // abandoned.
            self.reads.durable_recorder().record(history, None);
        }
        self.projection = Some(projection);
        self.owner = Some(owner);
        attempt.complete();
        Ok(self.reads.readers())
    }

    /// Applies and locally acknowledges one exact successor, or returns `None`
    /// at a bounded connection end. The next step reconnects from local durable
    /// state. The peer must own verified confidential transport and credentials.
    /// Every durable frame, whatever its receipts, is acknowledged on the open
    /// stream after at most 32 frames or 20 ms of quiet (ADR-0413).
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
        #[cfg(feature = "test-fixtures")]
        self.release_held_publication().map_err(storage)?;
        let mut publication_attempt = self
            .reads
            .attempt()
            .on_withdraw(worker_fuse_hook(&self.projection_worker));
        // Ownership leaves self before every possible wait. A cancelled caller
        // cannot regain an applier whose blocking operation may still be running.
        let mut owner = self.owner.take().ok_or_else(busy)?;
        let stream = self.stream.take();
        check_cancel(&owner.cancellation).map_err(storage)?;
        owner.deadline = seam_ports::now() + LIFETIME;
        // F-48: If a cutover frame arrived while backfill was still in progress,
        // drive one bounded backfill slice per step (refreshing `owner.deadline`
        // each step) before accepting any new stream frames.
        if let Some((pending_bytes, pending_head)) = self.pending_cutover.take() {
            // Stop predecessor projection worker before a potential ADR-0380
            // generation swap so its `Arc<SharedRedb>` is released prior to
            // `applier.close()` and successor reopen.
            self.stop_projection_worker_async().await;
            let mut projection = self.projection.take().ok_or_else(busy)?;
            let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
            let startup_inputs = self.startup_inputs.clone();
            let durable = self.reads.durable_recorder();
            let materialized_notify_cutover = Arc::clone(&self.materialized_notify);
            let returned = run_step(owner, move |applier, cancellation| {
                refuse_reserved_catalog(&pending_bytes)?;
                let frame = ChangelogFrameV3::decode(&pending_bytes).map_err(|_| corrupt())?;
                let covered = Point::from_receipt(frame.receipts().last().ok_or_else(corrupt)?)
                    .map_err(|_| corrupt())?;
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
                        durable.record(applier.journal_tail_history()?, pending_head);
                        check_cancel(cancellation)?;
                        if swapped_generation {
                            let notify_waker = Arc::clone(&materialized_notify_cutover);
                            applier.set_materialized_waker(Arc::new(move || notify_waker.notify_one()));
                        }
                        let changed = if swapped_generation {
                            projection = FollowerProjectionTail::default();
                            projection.replay(
                                &mut applier,
                                crate::replication_bootstrap::projection_tail::ProjectionTailChanges::catalog_changed(),
                                cancellation,
                            )?
                        } else {
                            if changes.is_catalog_changed() {
                                projection.invalidate_catalog();
                            }
                            Vec::new()
                        };
                        let worker_ports = applier.projection_ports()?;
                        // The apply recorded the local acknowledgement.
                        if applied != covered {
                            return Err(corrupt());
                        }
                        let mut view = projection.capture_read_view(&applier)?;
                        view.source_head = pending_head;
                        let version = applier.materialized_version();
                        Ok((
                            applier,
                            (
                                Some((
                                    applied,
                                    swapped_generation,
                                    view,
                                    changed,
                                    version,
                                    changes.is_catalog_changed(),
                                )),
                                None,
                                worker_ports,
                                projection,
                                online_migration,
                            ),
                        ))
                    }
                    crate::follower_online_migration::FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                        applier,
                        prefix_applied: _,
                        pending_cutover_bytes,
                    } => {
                        durable.record(applier.journal_tail_history()?, pending_head);
                        let worker_ports = applier.projection_ports()?;
                        Ok((
                            applier,
                            (
                                None,
                                Some((pending_cutover_bytes, pending_head)),
                                worker_ports,
                                projection,
                                online_migration,
                            ),
                        ))
                    }
                }
            })
            .await
            .map_err(storage)?;
            let (mut owner, (completed, still_pending, worker_ports, projection, online_migration)) =
                returned.separate();
            self.projection = Some(projection);
            self.online_migration = Some(online_migration);
            self.rebind_projection_worker_async(worker_ports).await;
            if let Some(pending) = still_pending {
                self.pending_cutover = Some(pending);
                // The unread stream is simply retained.
                self.stream = stream.filter(|stream| seam_ports::now() < stream.deadline);
                self.owner = Some(owner);
                publication_attempt.complete();
                return Ok(None);
            }
            let (applied, swapped_generation, view, changed, version, catalog_changed) =
                completed.ok_or_else(|| storage(corrupt()))?;
            self.published_materialized_version = version;
            self.pending_projection_changes = None;
            self.pending_cleared_silent_marker = false;
            if let Some(mut stream) = stream {
                if stream.claim_pending {
                    owner = retire_scratch(owner).await.map_err(storage)?;
                    self.attachment = None;
                    stream.claim_pending = false;
                }
                stream.applied(applied, 1);
                if !swapped_generation && seam_ports::now() < stream.deadline {
                    self.stream = Some(stream);
                }
            }
            let applied_lineage = view.history().lineage();
            self.reads.publish(view, &changed).map_err(storage)?;
            if !swapped_generation {
                self.wake_projection_worker(catalog_changed);
            }
            self.follow_applied_lineage(applied_lineage);
            self.source_head = pending_head;
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(Some(applied));
        }
        let mut stream = match stream {
            Some(stream) => stream,
            None => {
                let (returned, opened) = self.open_stream(owner, peer, stop).await?;
                owner = returned;
                match opened {
                    Opened::Stream(stream) => *stream,
                    Opened::Idle => {
                        self.owner = Some(owner);
                        publication_attempt.complete();
                        return Ok(None);
                    }
                    Opened::Failed(error) => {
                        if self.keeps_publication_on_failure(error) {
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
        let base_deadline = stream.deadline;
        let mut acknowledgement_deadline = None;
        let result = loop {
            if self.under_control_plane()
                && crate::control_plane_host::designee_identity() != stream.designee
            {
                self.reopen_to_acknowledge = true;
                self.owner = Some(owner);
                publication_attempt.complete();
                return Ok(None);
            }
            // ADR-0413 decision 1 & ADR-0422 Amendment 1 decision 1: an
            // acknowledging open stream sends its `ReplicationAcknowledgement`
            // immediately once a durable batch is owed, before projection
            // replay and without waiting for `ACKNOWLEDGEMENT_QUIET` or further
            // transport frames.
            if stream.frames >= REPORT_FRAMES || self.acknowledgement_sendable(&stream) {
                if let Err(error) = self.acknowledge_on_stream(&mut stream, stop).await {
                    return self.acknowledgement_failed(owner, error, publication_attempt);
                }
                acknowledgement_deadline = None;
            }
            if self.pending_projection_changes.is_some()
                && owner.value.materialized_version() != self.published_materialized_version
            {
                owner = self
                    .publish_materialized_if_advanced(owner)
                    .await
                    .map_err(storage)?;
            }
            // An item a previous batch already took from the transport is
            // next, without waiting.
            if let Some(item) = stream.lookahead.pop_front() {
                break Some(item);
            }
            // A stream that cannot carry the owed acknowledgement (tail-only or
            // opened before an epoch step) waits only for the quiet window
            // before reopening; an acknowledging stream only falls through here
            // if a concurrent vote temporarily held back the immediate send.
            let acknowledgement_owed = self.acknowledgement_sendable(&stream);
            let reopen_owed = self.stream_cannot_acknowledge(&stream);
            if acknowledgement_owed || reopen_owed {
                acknowledgement_deadline
                    .get_or_insert_with(|| seam_ports::now() + ACKNOWLEDGEMENT_QUIET);
            } else {
                acknowledgement_deadline = None;
            }
            let item_deadline = if has_pending_backfill {
                base_deadline.min(seam_ports::now() + Duration::from_millis(200))
            } else {
                base_deadline
            };
            let item_deadline = if self.under_control_plane() {
                item_deadline.min(seam_ports::now() + DESIGNEE_CHECK_INTERVAL)
            } else {
                item_deadline
            };
            let item_deadline = if let Some(ack_deadline) = acknowledgement_deadline {
                item_deadline.min(ack_deadline)
            } else {
                item_deadline
            };
            let waiting_materialization = self.pending_projection_changes.is_some();
            enum WaitOutcome {
                Item(Result<Option<ReplicationItem>, Failure>),
                TimedOut,
                Materialized,
                #[cfg(feature = "test-fixtures")]
                GenerationRestart,
            }
            let received = if seam_ports::now() >= item_deadline {
                Some(WaitOutcome::TimedOut)
            } else {
                // A pending pull dropped at its deadline keeps the stream.
                let materialized_notify = Arc::clone(&self.materialized_notify);
                stop.network(async {
                    let item = seam_ports::timeout_at(item_deadline, stream.source.next_item());
                    // A test's generation restart or an in-place follower
                    // checkpoint commit ends the wait promptly without polling.
                    #[cfg(feature = "test-fixtures")]
                    let outcome = async {
                        tokio::select! {
                            biased;
                            item = item => match item {
                                Ok(res) => WaitOutcome::Item(res),
                                Err(_) => WaitOutcome::TimedOut,
                            },
                            () = crate::control_plane_host::fixture::generation_restart_pending() => {
                                WaitOutcome::GenerationRestart
                            }
                            () = materialized_notify.notified(), if waiting_materialization => {
                                WaitOutcome::Materialized
                            }
                        }
                    };
                    #[cfg(not(feature = "test-fixtures"))]
                    let outcome = async {
                        tokio::select! {
                            biased;
                            item = item => match item {
                                Ok(res) => WaitOutcome::Item(res),
                                Err(_) => WaitOutcome::TimedOut,
                            },
                            () = materialized_notify.notified(), if waiting_materialization => {
                                WaitOutcome::Materialized
                            }
                        }
                    };
                    outcome.await
                })
                .await
            };
            match received {
                Some(WaitOutcome::Item(result)) => break Some(result),
                // Stopped: the owner returns; the stream closes.
                None => break None,
                Some(WaitOutcome::Materialized) => {
                    if self.pending_projection_changes.is_some()
                        && owner.value.materialized_version() != self.published_materialized_version
                    {
                        owner = self
                            .publish_materialized_if_advanced(owner)
                            .await
                            .map_err(storage)?;
                    }
                    if seam_ports::now() < item_deadline {
                        continue;
                    }
                }
                #[cfg(feature = "test-fixtures")]
                Some(WaitOutcome::GenerationRestart) => break None,
                Some(WaitOutcome::TimedOut) => {}
            }
            if self.under_control_plane()
                && crate::control_plane_host::designee_identity() != stream.designee
            {
                self.reopen_to_acknowledge = true;
                self.owner = Some(owner);
                publication_attempt.complete();
                return Ok(None);
            }
            // The window ended quiet: acknowledge on the open stream, never
            // by reopening it, and keep receiving.
            if acknowledgement_owed {
                if let Err(error) = self.acknowledge_on_stream(&mut stream, stop).await {
                    return self.acknowledgement_failed(owner, error, publication_attempt);
                }
                acknowledgement_deadline = None;
                if !has_pending_backfill && seam_ports::now() < base_deadline {
                    continue;
                }
            } else if reopen_owed {
                // A stream that cannot carry the owed acknowledgement (a
                // tail-only stream, or one opened before an epoch step this
                // follower applied since) ends once the vote admits it; the
                // next open acknowledges the durable position, unpaced once.
                self.reopen_to_acknowledge = true;
                self.owner = Some(owner);
                publication_attempt.complete();
                return Ok(None);
            } else if self.under_control_plane()
                && !has_pending_backfill
                && seam_ports::now() < base_deadline
            {
                // The designee check fired while the stream is still bound to
                // the current designee: keep the healthy stream open.
                continue;
            }
            break None;
        };
        let Some(result) = result else {
            // If an online migration stage still has pending backfill batches,
            // advance one bounded slice here while retaining the live stream
            // (until `base_deadline`) so frame arrivals and acknowledgements
            // keep flowing without stream teardown churn (F-48).
            if has_pending_backfill {
                let remaining_until_base = base_deadline
                    .saturating_duration_since(seam_ports::now())
                    .min(Duration::from_secs(2));
                let step_budget = remaining_until_base.max(Duration::from_millis(25));
                owner.deadline = seam_ports::now() + LIFETIME;
                let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
                let returned = run_step(owner, move |applier, cancellation| match online_migration
                    .advance_pending_backfill_step(&applier, cancellation, step_budget)
                {
                    Ok(_) => {
                        let ready = applier
                            .journal_tail_position()
                            .ok()
                            .and_then(|pos| online_migration.stage_ready_operation_id(pos));
                        Ok((applier, (online_migration, Ok(()), ready)))
                    }
                    Err(err)
                        if matches!(
                            err.kind(),
                            riffdb_storage_api::StorageErrorKind::Unavailable
                                | riffdb_storage_api::StorageErrorKind::LimitExceeded
                        ) =>
                    {
                        Ok((applier, (online_migration, Err(err), None)))
                    }
                    Err(err) => Err(err),
                })
                .await
                .map_err(storage)?;
                let (next_owner, (online_migration, step_outcome, now_ready)) = returned.separate();
                self.online_migration = Some(online_migration);
                self.owner = Some(next_owner);
                let ready_changed = now_ready != self.cutover_reports.stage_ready;
                if ready_changed {
                    self.reopen_for_cutover_report = true;
                }
                // Only retain the open stream if `base_deadline` has not elapsed
                // during the backfill slice and cutover readiness did not change.
                if !ready_changed && seam_ports::now() < base_deadline && step_outcome.is_ok() {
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
                // the exact durable writer and read publication for the
                // closed transient class and, under a control plane, a
                // stale-epoch step (CPC-027) or `BehindForkAnchor` (matching
                // `offers_anchor` below).
                if self.keeps_publication_on_failure(error) {
                    self.owner = Some(owner);
                    publication_attempt.complete();
                }
                return Err(error);
            }
        };
        let Some(ReplicationItem::Frame(bytes)) = item else {
            if let Some(ReplicationItem::CutoverHeld(held)) = item {
                // ADR-0380 decisions 8 and 10: a prepared follower (or a
                // silent-at-`C` follower) checks its vote under the report
                // lock, commits `C` on its stage, renames, reopens, replays
                // projections on the successor, deletes the marker, publishes
                // reads, and only then acknowledges `C` on the next open.
                self.stop_projection_worker_async().await;
                owner.deadline = seam_ports::now() + LIFETIME;
                let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
                let mut projection = self.projection.take().ok_or_else(busy)?;
                let startup_inputs = self.startup_inputs.clone();
                let vote = self.vote.clone();
                let durable = self.reads.durable_recorder();
                let materialized_notify_held = Arc::clone(&self.materialized_notify);
                let returned = run_step(owner, move |applier, cancellation| {
                    use crate::follower_online_migration::FollowerHeldApplyOutcome as Outcome;
                    match online_migration.apply_cutover_held_notice(
                        applier,
                        held,
                        vote.as_deref(),
                        &startup_inputs,
                        cancellation,
                    )? {
                        Outcome::NotPrepared(applier) => {
                            let worker_ports = applier.projection_ports()?;
                            Ok((
                                applier,
                                (None, worker_ports, projection, online_migration, false),
                            ))
                        }
                        Outcome::VoteFenced(applier) => {
                            let worker_ports = applier.projection_ports()?;
                            Ok((
                                applier,
                                (None, worker_ports, projection, online_migration, true),
                            ))
                        }
                        Outcome::Activated {
                            mut applier,
                            covered,
                            operation_id,
                        } => {
                            let notify_waker = Arc::clone(&materialized_notify_held);
                            applier.set_materialized_waker(Arc::new(move || {
                                notify_waker.notify_one()
                            }));
                            let applied_history = applier.journal_tail_history()?;
                            durable.record(applied_history, None);
                            projection = FollowerProjectionTail::default();
                            let changed = projection.replay(
                                &mut applier,
                                crate::replication_bootstrap::projection_tail::ProjectionTailChanges::catalog_changed(),
                                cancellation,
                            )?;
                            let view = projection.capture_read_view(&applier)?;
                            let version = applier.materialized_version();
                            let worker_ports = applier.projection_ports()?;
                            riffdb_storage_redb::discard_follower_prepared_marker(
                                applier.database_path(),
                                operation_id,
                            )?;
                            Ok((
                                applier,
                                (
                                    Some((
                                        covered,
                                        applied_history.lineage(),
                                        view,
                                        changed,
                                        version,
                                    )),
                                    worker_ports,
                                    projection,
                                    online_migration,
                                    false,
                                ),
                            ))
                        }
                    }
                })
                .await
                .map_err(storage)?;
                let (owner, (activated, worker_ports, projection, online_migration, fenced)) =
                    returned.separate();
                self.projection = Some(projection);
                self.online_migration = Some(online_migration);
                self.rebind_projection_worker_async(worker_ports).await;
                if let Some((covered, applied_lineage, view, changed, version)) = activated {
                    self.published_materialized_version = version;
                    self.pending_projection_changes = None;
                    self.pending_cleared_silent_marker = false;
                    self.prepared_marker = None;
                    self.silent_unheld_cutover = None;
                    self.prepare_refused = None;
                    self.reopen_for_cutover_report = true;
                    self.publish_received(view, changed).map_err(storage)?;
                    self.follow_applied_lineage(applied_lineage);
                    self.owner = Some(owner);
                    publication_attempt.complete();
                    return Ok(Some(covered));
                }
                self.owner = Some(owner);
                publication_attempt.complete();
                if fenced {
                    return Err(vote_fenced());
                }
                return Ok(None);
            }
            if item.is_some() {
                return Err(storage(corrupt()));
            }
            if !self.vote_admits_lineage() {
                self.owner = Some(owner);
                publication_attempt.complete();
                return Err(vote_fenced());
            }
            if stream.claim_pending {
                owner = retire_scratch(owner).await.map_err(storage)?;
                self.attachment = None;
            }
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(None);
        };
        if bytes.is_empty() || bytes.len() > MAX_CHANGELOG_FRAME_BYTES {
            return Err(storage(corrupt()));
        }
        refuse_reserved_catalog(&bytes).map_err(storage)?;
        // A control-plane designee in another incarnation answers this
        // follower's position with its `Fork` anchor alone (ADR-0410
        // decision 2), and a switchover target in this incarnation with its
        // switchover anchor alone at `S_handoff` (ADR-0387 Amendment 2 item
        // 6): nothing of it is applied here. The stream ends, with the store
        // kept, and that frame alone starts a crossing: the generation
        // restarts and crosses the anchor in place before it reopens
        // (Amendment 5 decision 3).
        if self.under_control_plane() && offers_anchor(&bytes, self.lineage) {
            self.fork_anchor_offered = true;
            self.owner = Some(owner);
            publication_attempt.complete();
            return Err(Failure::Source(
                riffdb_service::ReplicationStreamErrorV3::ForeignLineage,
            ));
        }
        // ADR-0403 decision 6: the header carries the sender's epoch; a frame
        // below the persisted vote is never applied. The stream is dropped and
        // the durable writer kept, so reports still read the frontier. The
        // full decode in the apply step binds this same header epoch, and
        // refuses bytes with no readable header.
        let frame_epoch = ChangelogFrameV3::peek_leadership_epoch(&bytes);
        // A test's hold on the stream: the frame is in hand, not yet durable,
        // so the vote check below runs only once the test releases it.
        #[cfg(feature = "test-fixtures")]
        receive_while_held(&mut stream, &bytes).await;
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::hold_received_frame(frame_epoch).await;
        if frame_epoch.is_some_and(|epoch| !self.vote_admits_epoch(epoch)) {
            self.owner = Some(owner);
            publication_attempt.complete();
            return Err(self.refuse_frame(frame_epoch));
        }
        #[cfg(test)]
        if let Some((received, release)) = self.received_barrier.take() {
            let _ = received.send(bytes.to_vec());
            release.await.map_err(|_| busy())?;
        }
        // ADR-0380 decision 8: a proposed `C` frame shipped while the primary
        // is `Proposed` carries `source_head == None` and a single
        // `ContractMigrationCutoverV1` receipt. Never commit `C` here: trial
        // apply on the ready stage, sync `RDBOMPV1` under the report lock, and
        // immediately reopen to report `prepared_cutover` (or `prepare_refused`).
        if bytes.source_head().is_none()
            && let Ok(decoded_frame) = ChangelogFrameV3::decode(&bytes)
            && crate::follower_online_migration::is_proposed_cutover_frame(&decoded_frame)
                .map_err(storage)?
        {
            let stream_epoch = stream.lineage.leadership_epoch();
            owner.deadline = seam_ports::now() + LIFETIME;
            let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
            let vote = self.vote.clone();
            let returned = run_step(owner, move |mut applier, _| {
                let outcome = online_migration.prepare_proposed_cutover_frame(
                    &mut applier,
                    &decoded_frame,
                    stream_epoch,
                    vote.as_deref(),
                )?;
                Ok((applier, (online_migration, outcome)))
            })
            .await
            .map_err(storage)?;
            let (owner, (online_migration, outcome)) = returned.separate();
            self.online_migration = Some(online_migration);
            match outcome {
                crate::follower_online_migration::FollowerPrepareOutcome::Prepared(marker) => {
                    self.prepared_marker = Some(*marker);
                    self.prepare_refused = None;
                    self.prepare_trial_failed = false;
                    self.reopen_for_cutover_report = true;
                }
                crate::follower_online_migration::FollowerPrepareOutcome::Refused {
                    refusal,
                    trial_failed,
                } => {
                    self.prepare_refused = Some(refusal);
                    self.reopen_for_cutover_report = true;
                    if trial_failed {
                        self.prepare_trial_failed = true;
                        let _ = self.reads.set_source_stalled(true);
                        crate::operational_logging::emit(
                            crate::operational_logging::OperationalEvent::FollowerCutoverPrepareRefused {
                                operation_id: refusal.operation_id,
                                attempt: refusal.attempt.get(),
                                reason: "trial_failed",
                            },
                        );
                    }
                }
            }
            self.owner = Some(owner);
            publication_attempt.complete();
            return Ok(None);
        }
        // ADR-0415 decision 1: frames the transport has already delivered
        // join this one, never waiting for one, up to the frames one
        // acknowledgement may still cover (REP-006). The first frame after
        // an attachment claim, and the first of another header epoch, are
        // applied alone (decision 2).
        let mut batch = vec![bytes];
        let limit = RedbFollowerApplier::MAX_BATCH_FRAMES
            .min(usize::from(REPORT_FRAMES.saturating_sub(stream.frames)));
        let refused_epoch = if (stream.claim_pending && self.attachment.is_some())
            || self.applied_header_epoch != frame_epoch
        {
            None
        } else {
            Self::gather_received(
                self.vote.clone(),
                &mut stream,
                &mut batch,
                frame_epoch,
                limit,
            )
            .await
        };
        // A received batch gets its own bounded storage step, without
        // extending that connection's network lifetime. If an online migration
        // stage is active or this single-frame batch carries a cutover, stop
        // the predecessor projection worker before `run_step` so `applier.close()`
        // and successor reopen never race with a live predecessor `SharedRedb`.
        let stop_worker_for_step = self
            .online_migration
            .as_ref()
            .is_some_and(|migration| migration.has_active_stage())
            || self.prepared_marker.is_some()
            || single_frame_carries_cutover(&batch);
        if stop_worker_for_step {
            self.stop_projection_worker_async().await;
        }
        owner.deadline = seam_ports::now() + LIFETIME;
        let mut projection = self.projection.take().ok_or_else(busy)?;
        let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
        let startup_inputs = self.startup_inputs.clone();
        let previous_head = self.source_head;
        let prior_offline_migration_in_flight = self.offline_migration_in_flight;
        let silent_cutover_op = self
            .silent_unheld_cutover
            .as_ref()
            .map(|marker| (marker.operation_id(), marker.cutover().position()));
        let durable = self.reads.durable_recorder();
        let published_materialized_version = self.published_materialized_version;
        let prior_pending_changes = self.pending_projection_changes.take();
        let prior_cleared_silent = std::mem::take(&mut self.pending_cleared_silent_marker);
        let materialized_notify_batch = Arc::clone(&self.materialized_notify);
        let returned = run_step(owner, move |applier, cancellation| {
            let max_journal_frame_bytes = applier.journal_max_frame_bytes();
            let (frames, leftover) =
                split_batch(&mut batch, frame_epoch, max_journal_frame_bytes)?;
            let durable_point = applier.journal_tail_position()?;
            let (mut covered, mut source_head) = (durable_point, previous_head);
            for (frame, bytes) in frames.iter().zip(&batch) {
                let point = Point::from_receipt(frame.receipts().last().ok_or_else(corrupt)?)
                    .map_err(|_| corrupt())?;
                if point.sequence() <= covered.sequence() {
                    return Err(corrupt());
                }
                validate_source_head(bytes.source_head(), source_head, point)?;
                covered = point;
                source_head = bytes.source_head();
            }
            let mut changes = projection.plan_batch(&frames)?;
            if let Some(prev) = prior_pending_changes {
                changes.merge(prev);
            }
            let touches_offline_migration = frames.iter().any(|frame| {
                frame.receipts().iter().any(|receipt| {
                    matches!(
                        receipt.attribution(),
                        ChangelogAttributionV3::ContractMigrationBatch
                            | ChangelogAttributionV3::ContractMigrationCutover
                    )
                })
            });
            check_cancel(cancellation)?;
            let views = batch.iter().map(|bytes| &**bytes).collect::<Vec<&[u8]>>();
            let outcome = online_migration.apply_batch_with_parallel_migration(
                applier,
                &views,
                &frames,
                &startup_inputs,
                cancellation,
            )?;
            drop(views);
            let applied_frames = frames.len();
            drop(frames);
            match outcome {
                crate::follower_online_migration::FollowerMigrationApplyOutcome::Applied {
                    mut applier,
                    covered: applied,
                    swapped_generation,
                } => {
                    if swapped_generation {
                        let notify_waker = Arc::clone(&materialized_notify_batch);
                        applier.set_materialized_waker(Arc::new(move || notify_waker.notify_one()));
                    }
                    let applied_history = applier.journal_tail_history()?;
                    durable.record(applied_history, source_head);
                    check_cancel(cancellation)?;
                    // The apply recorded the local durability boundary (journal
                    // tail on Standard, redb commit on Hardened).
                    if applied != covered {
                        return Err(corrupt());
                    }
                    // If this follower started silent-at-`C` and just applied
                    // a committed frame past `C` from the primary/designee,
                    // `C` is in the authoritative lineage: delete its marker.
                    let cleared_silent_marker = if let Some((op_id, cutover_pos)) = silent_cutover_op
                        && applied.sequence() > cutover_pos.sequence()
                    {
                        riffdb_storage_redb::discard_follower_prepared_marker(
                            applier.database_path(),
                            op_id,
                        )?;
                        true
                    } else {
                        false
                    };
                    let still_silent = silent_cutover_op.is_some() && !cleared_silent_marker;
                    let offline_in_flight = if swapped_generation {
                        false
                    } else if prior_offline_migration_in_flight || touches_offline_migration {
                        applier.drain_journal()?;
                        applier.has_incomplete_offline_migration_journal()?
                    } else {
                        false
                    };
                    let current_version = applier.materialized_version();
                    let standard_follower = applier.journal_max_frame_bytes().is_some();
                    // On Standard followers, defer projection replay and read-view
                    // publication out of the apply step so the open stream sends
                    // its acknowledgement immediately before catching up reads
                    // (`ADR-0422` Amendment 1 decision 1).
                    let materialized_advanced = swapped_generation
                        || (!standard_follower
                            && current_version != published_materialized_version);
                    let any_cleared_silent = cleared_silent_marker || prior_cleared_silent;
                    let (
                        published_view,
                        next_version,
                        next_pending,
                        next_cleared_silent,
                        wake_projection,
                    ) = if offline_in_flight || still_silent {
                        (None, published_materialized_version, None, false, None)
                    } else if materialized_advanced {
                        // ADR-0392 decision 12: ordinary follower frames never
                        // run projection replay on the acknowledgement path;
                        // only the ADR-0380 decision 10 generation swap replays
                        // projections synchronously before acknowledging `C`.
                        let (changed, wake_projection) =
                            if swapped_generation || any_cleared_silent {
                                projection = FollowerProjectionTail::default();
                                let changed = projection.replay(
                                    &mut applier,
                                    crate::replication_bootstrap::projection_tail::ProjectionTailChanges::catalog_changed(),
                                    cancellation,
                                )?;
                                (changed, None)
                            } else {
                                if changes.is_catalog_changed() {
                                    projection.invalidate_catalog();
                                }
                                (Vec::new(), Some(changes.is_catalog_changed()))
                            };
                        let mut view = projection.capture_read_view(&applier)?;
                        view.source_head = source_head;
                        let post_version = applier.materialized_version();
                        let still_lagging = applier.materialized_position()? != applied;
                        let remaining = still_lagging.then_some(changes);
                        (
                            Some((view, changed)),
                            post_version,
                            remaining,
                            false,
                            wake_projection,
                        )
                    } else {
                        // ADR-0422 decisions 1 and 5: batch is synced in the
                        // follower journal while the in-place checkpoint
                        // catches up asynchronously; acknowledge immediately
                        // without blocking on materialization or reads.
                        (
                            None,
                            published_materialized_version,
                            Some(changes),
                            any_cleared_silent,
                            None,
                        )
                    };
                    let worker_ports = (swapped_generation || stop_worker_for_step)
                        .then(|| applier.projection_ports())
                        .transpose()?;
                    let now_ready = online_migration.stage_ready_operation_id(applied);
                    Ok((
                        applier,
                        (
                            Some((
                                applied,
                                applied_history.lineage(),
                                swapped_generation,
                                offline_in_flight,
                                published_view,
                                cleared_silent_marker,
                                now_ready,
                                next_version,
                                next_pending,
                                next_cleared_silent,
                                wake_projection,
                            )),
                            None,
                            worker_ports,
                            projection,
                            online_migration,
                            (applied_frames, source_head, leftover),
                        ),
                    ))
                }
                crate::follower_online_migration::FollowerMigrationApplyOutcome::CutoverPendingBackfill {
                    applier,
                    prefix_applied,
                    pending_cutover_bytes,
                } => {
                    durable.record(applier.journal_tail_history()?, source_head);
                    let prefix_view = if let Some(prefix_point) = prefix_applied {
                        if applier.journal_tail_position()? != prefix_point {
                            return Err(corrupt());
                        }
                        let mut view = projection.capture_read_view(&applier)?;
                        view.source_head = source_head;
                        Some(view)
                    } else {
                        None
                    };
                    let worker_ports = stop_worker_for_step
                        .then(|| applier.projection_ports())
                        .transpose()?;
                    Ok((
                        applier,
                        (
                            None,
                            Some((pending_cutover_bytes, prefix_view)),
                            worker_ports,
                            projection,
                            online_migration,
                            (applied_frames, source_head, leftover),
                        ),
                    ))
                }
            }
        })
        .await
        .map_err(storage)?;
        let (
            mut owner,
            (
                completed,
                pending_cutover,
                worker_ports,
                projection,
                online_migration,
                (frames, source_head, leftover),
            ),
        ) = returned.separate();
        self.projection = Some(projection);
        self.online_migration = Some(online_migration);
        if let Some(ports) = worker_ports {
            self.rebind_projection_worker_async(ports).await;
        }
        // Frames a batch left keep their order ahead of anything taken since.
        for frame in leftover.into_iter().rev() {
            stream
                .lookahead
                .push_front(Ok(Some(ReplicationItem::Frame(frame))));
        }
        if let Some((pending_bytes, prefix_view)) = pending_cutover {
            if let Some(view) = prefix_view {
                self.reads.publish(view, &[]).map_err(storage)?;
            }
            self.pending_cutover = Some((pending_bytes, source_head));
            if refused_epoch.is_none() && seam_ports::now() < stream.deadline {
                self.stream = Some(stream);
            }
            self.owner = Some(owner);
            publication_attempt.complete();
            if let Some(epoch) = refused_epoch {
                return Err(self.refuse_frame(epoch));
            }
            return Ok(None);
        }
        let (
            applied,
            applied_lineage,
            swapped_generation,
            offline_in_flight,
            published_view,
            cleared_silent_marker,
            now_ready,
            next_version,
            next_pending,
            next_cleared_silent,
            wake_projection,
        ) = completed.ok_or_else(|| storage(corrupt()))?;
        self.published_materialized_version = next_version;
        self.pending_projection_changes = next_pending;
        self.pending_cleared_silent_marker = next_cleared_silent;
        self.offline_migration_in_flight = offline_in_flight;
        if cleared_silent_marker || swapped_generation {
            self.silent_unheld_cutover = None;
        }
        // Any committed frame past `P` clears stale prepared/refused reports
        // for `P` (`ADR-0380` decision 12).
        if self
            .prepared_marker
            .as_ref()
            .is_some_and(|m| m.cutover().predecessor() != applied)
        {
            self.prepared_marker = None;
            self.prepare_refused = None;
        }
        let ready_changed = now_ready != self.cutover_reports.stage_ready;
        if ready_changed {
            self.reopen_for_cutover_report = true;
        }
        if stream.claim_pending {
            owner = retire_scratch(owner).await.map_err(storage)?;
            self.attachment = None;
            stream.claim_pending = false;
        }
        stream.applied(applied, frames);
        self.applied_header_epoch = frame_epoch;
        if !ready_changed
            && refused_epoch.is_none()
            && !swapped_generation
            && seam_ports::now() < stream.deadline
        {
            self.stream = Some(stream);
        }
        if let Some((view, changed)) = published_view {
            self.publish_received(view, changed).map_err(storage)?;
        }
        if let Some(catalog_changed) = wake_projection {
            self.wake_projection_worker(catalog_changed);
        }
        self.follow_applied_lineage(applied_lineage);
        self.source_head = source_head;
        self.owner = Some(owner);
        publication_attempt.complete();
        // A frame the vote refused ended the batch: the frames before it are
        // durable and published, and the refusal is returned now.
        if let Some(epoch) = refused_epoch {
            return Err(self.refuse_frame(epoch));
        }
        Ok(Some(applied))
    }

    /// Takes, after `batch`'s first frame, the further frames `stream`'s
    /// transport has already delivered, never waiting for one: at most
    /// `limit` frames in all (never above
    /// [`RedbFollowerApplier::MAX_BATCH_FRAMES`]) within one frame's byte
    /// ceiling, all of the first frame's header `epoch`. An item that
    /// cannot join, a frame of another epoch among them, waits in the
    /// stream's lookahead. Returns the epoch of a frame the vote refuses: it
    /// is dropped, and it ends the batch (ADR-0415 decisions 1 and 2).
    async fn gather_received(
        vote: Option<Arc<riffdb_commit::ControlVoteCell>>,
        stream: &mut TailStream,
        batch: &mut Vec<riffdb_service::ReplicationFrame>,
        epoch: Option<u64>,
        limit: usize,
    ) -> Option<Option<u64>> {
        let mut bytes = batch.iter().map(|frame| frame.len()).sum::<usize>();
        while batch.len() < limit.min(RedbFollowerApplier::MAX_BATCH_FRAMES) {
            let item = match stream.lookahead.pop_front() {
                Some(item) => item,
                None => stream.source.next_item().now_or_never()?,
            };
            let frame = match item {
                Ok(Some(ReplicationItem::Frame(frame)))
                    if epoch.is_some()
                        && !frame.is_empty()
                        && bytes
                            .checked_add(frame.len())
                            .is_some_and(|total| total <= MAX_CHANGELOG_FRAME_BYTES)
                        && !ChangelogFrameV3::declares_reserved_catalog(&frame)
                        && ChangelogFrameV3::peek_leadership_epoch(&frame) == epoch =>
                {
                    frame
                }
                other => {
                    stream.lookahead.push_front(other);
                    return None;
                }
            };
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::hold_received_frame(epoch).await;
            if epoch.is_some_and(|epoch| !vote_admits_epoch(vote.as_deref(), epoch)) {
                return Some(epoch);
            }
            bytes += frame.len();
            batch.push(frame);
        }
        None
    }

    /// The refusal of a received frame the vote refused (ADR-0387 decision
    /// 6a), once the frames before it are durable.
    fn refuse_frame(&self, _epoch: Option<u64>) -> Failure {
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&format!(
            "frame-refused\t{}",
            _epoch.unwrap_or_default()
        ));
        vote_fenced()
    }

    /// Whether `stream` owes an acknowledgement it can carry now: it has an
    /// acknowledgement half, its handshake lineage is this follower's
    /// applied lineage, and no persisted vote maps above that epoch.
    fn acknowledgement_sendable(&self, stream: &TailStream) -> bool {
        stream.owed.is_some()
            && !stream.claim_pending
            && stream.acknowledgements.is_some()
            && stream.lineage == self.lineage
            && self.vote_admits_lineage()
    }

    /// Whether `stream` owes an acknowledgement it can never carry, while
    /// the vote would admit one on a stream opened now.
    fn stream_cannot_acknowledge(&self, stream: &TailStream) -> bool {
        stream.owed.is_some()
            && !stream.claim_pending
            && (stream.acknowledgements.is_none() || stream.lineage != self.lineage)
            && self.vote_admits_lineage()
    }

    /// Sends the owed acknowledgement on the open stream. It is sent only
    /// if, under the report lock that orders it against every frontier
    /// report, no persisted vote maps above the stream's epoch (ADR-0387
    /// decision 6a, as an acknowledging open is); otherwise it stays owed and
    /// nothing is sent. A refusal closes the stream.
    async fn acknowledge_on_stream(
        &mut self,
        stream: &mut TailStream,
        stop: &mut worker::StopSignal,
    ) -> Result<(), Failure> {
        if !self.acknowledgement_sendable(stream) {
            return Ok(());
        }
        let (Some(point), Some(acknowledgements)) = (stream.owed, stream.acknowledgements.as_mut())
        else {
            return Ok(());
        };
        let epoch = stream.lineage.leadership_epoch();
        if let Some(vote) = &self.vote
            && !vote.under_report_lock(|voted| voted.is_none_or(|voted| voted <= epoch))
        {
            return Ok(());
        }
        let deadline = stream.deadline;
        match stop
            .network(async {
                seam_ports::timeout_at(deadline, acknowledgements.acknowledge(point)).await
            })
            .await
        {
            Some(Ok(Ok(()))) => {
                stream.owed = None;
                stream.frames = 0;
                self.reopened_promptly = false;
                // OBL-0422-1 kill step 4: immediately after acknowledgement sent.
                #[cfg(feature = "test-fixtures")]
                riffdb_storage_redb::FollowerJournalFailpoint::AfterAckSent.trigger_if_armed();
                Ok(())
            }
            Some(Ok(Err(error))) => Err(error),
            None | Some(Err(_)) => Err(Failure::Unavailable),
        }
    }

    /// A refused or failed acknowledgement closes the stream. As for a
    /// failed receive, the durable writer is kept for the transient class
    /// and, under a control plane, for a stale-epoch refusal.
    fn acknowledgement_failed(
        &mut self,
        owner: Custody<RedbFollowerApplier>,
        error: Failure,
        mut publication_attempt: reads::Attempt,
    ) -> Result<Option<Point>, Failure> {
        if self.keeps_publication_on_failure(error) {
            self.owner = Some(owner);
            publication_attempt.complete();
        }
        Err(error)
    }

    /// Publishes the reads of a frame just made durable. Under a test's
    /// publication hold the view is kept back instead, the latest replacing
    /// an earlier one, so publication trails durability while frames keep
    /// arriving and being acknowledged; the next publication after the
    /// release carries every kept-back projection change.
    fn publish_received(
        &mut self,
        view: FollowerReadView,
        changed: Vec<riffdb_types::ProjectionIdentity>,
    ) -> Result<(), StorageError> {
        #[cfg(feature = "test-fixtures")]
        let changed = {
            let mut changed = changed;
            if let Some((_, held)) = self.held_publication.take() {
                for identity in held {
                    if !changed.contains(&identity) {
                        changed.push(identity);
                    }
                }
            }
            if crate::control_plane_host::fixture::publication_held(view.history().tail()) {
                self.held_publication = Some((view, changed));
                return Ok(());
            }
            changed
        };
        self.reads.publish(view, &changed)
    }

    /// Replays projections and publishes a fresh read view once the background
    /// in-place follower checkpoint has materialized a newer suffix into redb
    /// (`ADR-0422` decision 5). Never delays acknowledgements or closes the
    /// stream.
    async fn publish_materialized_if_advanced(
        &mut self,
        mut owner: Custody<RedbFollowerApplier>,
    ) -> Result<Custody<RedbFollowerApplier>, StorageError> {
        if self.offline_migration_in_flight || self.silent_unheld_cutover.is_some() {
            return Ok(owner);
        }
        let Some(changes) = self.pending_projection_changes.take() else {
            return Ok(owner);
        };
        let cleared_silent = std::mem::take(&mut self.pending_cleared_silent_marker);
        let mut projection = self.projection.take().ok_or_else(unavailable)?;
        let source_head = self.source_head;
        owner.deadline = seam_ports::now() + LIFETIME;
        let returned = run_step(owner, move |applier, _| {
            if cleared_silent || changes.is_catalog_changed() {
                projection.invalidate_catalog();
            }
            let mut view = projection.capture_read_view(&applier)?;
            view.source_head = source_head;
            let version = applier.materialized_version();
            let still_lagging =
                applier.materialized_position()? != applier.journal_tail_position()?;
            Ok((
                applier,
                (
                    projection,
                    view,
                    version,
                    still_lagging,
                    cleared_silent || changes.is_catalog_changed(),
                ),
            ))
        })
        .await?;
        let (owner, (projection, view, version, still_lagging, catalog_changed)) =
            returned.separate();
        self.projection = Some(projection);
        self.published_materialized_version = version;
        if still_lagging {
            self.pending_projection_changes = Some(changes);
        }
        self.publish_received(view, Vec::new())?;
        self.wake_projection_worker(catalog_changed);
        Ok(owner)
    }

    /// Test-only helper: waits for the Standard follower journal to materialize
    /// into redb, publishes the resulting authoritative read view, and waits for
    /// the background follower projection worker to catch up.
    #[cfg(test)]
    pub(crate) async fn drain_and_publish_for_test(&mut self) -> Result<(), StorageError> {
        let mut worker_guard = WorkerFuseGuard::new(&self.projection_worker);
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        owner.deadline = seam_ports::now() + LIFETIME;
        let returned = run_step(owner, |mut applier, _| {
            applier.drain_journal()?;
            Ok((applier, ()))
        })
        .await?;
        let (owner, ()) = returned.separate();
        let owner = self.publish_materialized_if_advanced(owner).await?;
        self.owner = Some(owner);
        worker_guard.disarm();
        self.wake_projection_worker(false);
        if let Ok(guard) = self.projection_worker.lock()
            && let Some(worker) = guard.as_ref()
        {
            worker.wait_idle();
        }
        Ok(())
    }

    /// Publishes a view a test's publication hold kept back, once released.
    #[cfg(feature = "test-fixtures")]
    fn release_held_publication(&mut self) -> Result<(), StorageError> {
        let Some((view, changed)) = self.held_publication.take() else {
            return Ok(());
        };
        if crate::control_plane_host::fixture::publication_held(view.history().tail()) {
            self.held_publication = Some((view, changed));
            return Ok(());
        }
        self.reads.publish(view, &changed)
    }

    /// Opens one stream from the durable position, which is also this
    /// follower's acknowledgement of it. Storage failure fuses the receiver;
    /// every network outcome returns the owner.
    async fn open_stream(
        &mut self,
        owner: Custody<RedbFollowerApplier>,
        peer: &dyn ReplicationSourcePort,
        stop: &mut worker::StopSignal,
    ) -> Result<(Custody<RedbFollowerApplier>, Opened), Failure> {
        // A test's hold on a pending attachment's open, before the vote is
        // read to decide how it opens. A stop ends it.
        #[cfg(feature = "test-fixtures")]
        if self.attachment.is_some()
            && stop
                .network(crate::control_plane_host::fixture::hold_attach_open())
                .await
                .is_none()
        {
            return Ok((owner, Opened::Idle));
        }
        let configured = self.lineage;
        let attachment = self.attachment;
        let mut online_migration = self.online_migration.take().ok_or_else(busy)?;
        let returned = run_step(owner, move |mut applier, flag| {
            let history = applier.journal_tail_history()?;
            // The receiver's lineage, or it after epoch steps applied since
            // (ADR-0403 decision 6). Requests carry the applied lineage.
            // A pending attachment's store is its manifest's fence, or a
            // later point it tailed to across an epoch step while its vote
            // fenced the fence's epoch (ADR-0403 decision 6).
            if !configured.continues_into(history.lineage())
                || attachment.is_some_and(|manifest| {
                    !leads_to(manifest.fence().history().tail(), history.tail())
                })
            {
                return Err(corrupt());
            }
            let position = applier.resume_stream()?;
            #[cfg(feature = "test-fixtures")]
            crate::control_plane_host::fixture::observe_frontier_report(
                position
                    .frontier()
                    .application()
                    .map_or(0, |head| head.get()),
            );
            check_cancel(flag)?;
            if applier.acknowledge_durable_position()? != position {
                return Err(corrupt());
            }
            online_migration.ensure_resumed_stage_at_position(&applier, position)?;
            let mut active_marker =
                riffdb_storage_redb::read_active_follower_prepared_marker(applier.database_path())?;
            if let Some(marker) = &active_marker
                && marker.cutover().predecessor() != position
                && marker.cutover().position() != position
            {
                let _ = riffdb_storage_redb::discard_follower_prepared_marker(
                    applier.database_path(),
                    marker.operation_id(),
                );
                active_marker = None;
            }
            let stage_ready = online_migration.stage_ready_operation_id(position);
            Ok((
                applier,
                (
                    position,
                    history.lineage(),
                    online_migration,
                    stage_ready,
                    active_marker,
                ),
            ))
        })
        .await
        .map_err(storage)?;
        let (owner, (position, lineage, online_migration, stage_ready, active_marker)) =
            returned.separate();
        self.online_migration = Some(online_migration);
        self.lineage = lineage;
        self.silent_unheld_cutover = active_marker
            .as_ref()
            .filter(|m| m.cutover().position() == position)
            .cloned();
        self.prepared_marker = active_marker
            .as_ref()
            .filter(|m| m.lineage() == lineage && m.cutover().predecessor() == position)
            .cloned();
        let prepared = self
            .prepared_marker
            .as_ref()
            .or(self.silent_unheld_cutover.as_ref())
            .and_then(crate::follower_online_migration::marker_to_attempt);
        if prepared.is_some() {
            self.prepare_refused = None;
        }
        // Every open acknowledges the durable position; later acknowledgements
        // travel on the open stream (ADR-0413 decision 2).
        let phase = match self.attachment {
            Some(manifest) => ReplicationPhase::Attach {
                manifest: manifest.encode().map_err(|_| storage(corrupt()))?,
            },
            None => ReplicationPhase::Follower {
                hold_id: *self.hold_id.as_bytes(),
            },
        };
        let mut reports_position = true;
        let cutover_reports = riffdb_service::CutoverStreamReportsV1 {
            stage_ready,
            prepared,
            refused: self.prepare_refused,
        };
        let mut request = ReplicationRequest {
            cutover_reports: if self.attachment.is_none() {
                cutover_reports
            } else {
                riffdb_service::CutoverStreamReportsV1::NONE
            },
            replication_protocol: riffdb_service::REPLICATION_PROTOCOL_REVISION,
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
        // An acknowledging open reports the durable position as this
        // member's acknowledgement. It is sent only if, under the report lock
        // that orders it against every frontier report, no persisted vote
        // maps above the frame's epoch (ADR-0387 annex 4.1, CPC-006).
        let mut suffix_probe = false;
        if reports_position
            && let Some(vote) = &self.vote
            && !vote.under_report_lock(|voted| {
                voted.is_none_or(|voted| voted <= lineage.leadership_epoch())
            })
        {
            // ADR-0410 Amendment 8 decisions 2 & 5: after a vote-fenced `Tail`
            // open to a `Fork` designee answered `HistoryDiverged`, probe once
            // with `Follower { hold_id }` (naming our registration hold so the
            // designee can commit its `DiscardSuffix` receipt and answer
            // `TruncateSuffix`) ONLY when our applied `Fork` anchor is in this
            // store's incarnation and below our tail. The probe never accepts a
            // stream or acknowledges any frame (preserving CPC-006).
            if self.suffix_probe == SuffixProbeState::Armed
                && self.attachment.is_none()
                && crate::control_plane_host::applied_fork_anchor().is_some_and(
                    |(_, fork_incarnation, fork_seq, _)| {
                        fork_incarnation == lineage.history_incarnation()
                            && position.sequence() > fork_seq
                    },
                )
            {
                self.suffix_probe = SuffixProbeState::Probed;
                request.cutover_reports = riffdb_service::CutoverStreamReportsV1::NONE;
                reports_position = false;
                suffix_probe = true;
            } else {
                // A follower behind a continued primary's epoch step tails
                // without acknowledging until it applies the step (ADR-0403
                // decision 6). So does a pending attachment: it acknowledges
                // nothing below its vote, and attaches once it has applied the
                // step, at the later point of the source's history it reached.
                request.phase = ReplicationPhase::Tail;
                request.cutover_reports = riffdb_service::CutoverStreamReportsV1::NONE;
                reports_position = false;
            }
        }
        if reports_position && self.attachment.is_none() {
            self.cutover_reports = request.cutover_reports;
        }
        // The open is bounded by 30 s; the stream it opens by the receiver's
        // 15-minute lifetime (`REP-003`). A follower ends a stream that
        // carries frames only at that lifetime, or when it owes an
        // acknowledgement the stream cannot carry; never on a timer of its
        // own, so delivery never waits on a reopen's acknowledgement.
        let deadline = owner.deadline;
        let opened_designee = crate::control_plane_host::designee_identity();
        let open_deadline = deadline.min(seam_ports::now() + Duration::from_secs(30));
        let opened = match stop
            .network(async { seam_ports::timeout_at(open_deadline, peer.open(request)).await })
            .await
        {
            Some(Ok(Ok(mut source))) if suffix_probe => {
                // A suffix probe only reads the designee's typed first-item
                // refusal (`TruncateSuffix` / `HistoryDiverged`) and drops the
                // stream without ever applying or acknowledging a frame.
                match stop
                    .network(async {
                        seam_ports::timeout_at(open_deadline, source.next_item()).await
                    })
                    .await
                {
                    Some(Ok(Err(error))) => Opened::Failed(error),
                    Some(Ok(Ok(_))) => Opened::Failed(Failure::Unavailable),
                    None | Some(Err(_)) => Opened::Idle,
                }
            }
            Some(Ok(Ok(mut source))) => Opened::Stream(Box::new(TailStream {
                acknowledgements: if reports_position {
                    source.take_acknowledgements()
                } else {
                    None
                },
                source,
                lineage,
                deadline,
                claim_pending: reports_position,
                frames: 0,
                owed: None,
                designee: opened_designee,
                lookahead: VecDeque::new(),
            })),
            Some(Ok(Err(error))) => Opened::Failed(error),
            None | Some(Err(_)) => Opened::Idle,
        };
        Ok((owner, opened))
    }

    /// Drains the owned applier outside the async runtime, without writing the
    /// source CLEAN lifecycle. Cancellation retains capacity until close ends.
    pub async fn close(mut self) -> Result<(), StorageError> {
        self.stop_projection_worker_async().await;
        self.reads.withdraw();
        let mut owner = self.owner.take().ok_or_else(unavailable)?;
        self.stream.take();
        owner.deadline = seam_ports::now() + LIFETIME;
        run_step(owner, |applier, _| applier.close()).await?;
        Ok(())
    }
}

fn worker_fuse_hook(
    slot: &Arc<std::sync::Mutex<Option<projection_worker::FollowerProjectionWorker>>>,
) -> impl FnOnce() + Send + 'static {
    let slot = Arc::clone(slot);
    move || {
        let taken = slot.lock().ok().and_then(|mut guard| guard.take());
        if let Some(mut worker) = taken {
            worker.stop_and_join();
        }
    }
}

struct WorkerFuseGuard {
    slot: Arc<std::sync::Mutex<Option<projection_worker::FollowerProjectionWorker>>>,
    armed: bool,
}

impl WorkerFuseGuard {
    fn new(
        slot: &Arc<std::sync::Mutex<Option<projection_worker::FollowerProjectionWorker>>>,
    ) -> Self {
        Self {
            slot: Arc::clone(slot),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WorkerFuseGuard {
    fn drop(&mut self) {
        if self.armed {
            let taken = self.slot.lock().ok().and_then(|mut guard| guard.take());
            if let Some(mut worker) = taken {
                worker.stop_and_join();
            }
        }
    }
}

fn single_frame_carries_cutover(batch: &[riffdb_service::ReplicationFrame]) -> bool {
    let [single] = batch else {
        return false;
    };
    let Ok(frame) = ChangelogFrameV3::decode(single) else {
        return false;
    };
    frame.receipts().iter().any(|receipt| {
        matches!(
            receipt.attribution(),
            ChangelogAttributionV3::ContractMigrationCutover
        )
    })
}
/// Decodes `batch` in order and keeps the frames applied together: the
/// first, then each further frame until one is applied alone or would exceed
/// one frame's receipt or transition ceiling. A frame carrying an
/// online-migration event or an epoch step is applied alone (ADR-0415
/// decision 2). Returns the kept frames, decoded, and the rest, undecoded.
fn split_batch(
    batch: &mut Vec<riffdb_service::ReplicationFrame>,
    epoch: Option<u64>,
    max_journal_frame_bytes: Option<usize>,
) -> Result<(Vec<ChangelogFrameV3>, Vec<riffdb_service::ReplicationFrame>), StorageError> {
    let mut frames = Vec::with_capacity(batch.len());
    let (mut receipts, mut transitions) = (0_usize, 0_u64);
    for bytes in batch.iter() {
        refuse_reserved_catalog(bytes)?;
        let frame = ChangelogFrameV3::decode(bytes).map_err(|_| corrupt())?;
        if Some(frame.binding().leadership_epoch()) != epoch {
            return Err(corrupt());
        }
        let oversized_for_journal =
            max_journal_frame_bytes.is_some_and(|ceiling| bytes.len() > ceiling);
        let alone = oversized_for_journal
            || frame
                .receipts()
                .iter()
                .any(|receipt| receipt.attribution() == ChangelogAttributionV3::EpochStep)
            || crate::follower_online_migration::carries_online_migration_event(&frame)?;
        receipts = receipts.saturating_add(frame.receipts().len());
        transitions = frame.receipts().iter().fold(transitions, |total, receipt| {
            total.saturating_add(receipt.transition_count())
        });
        if !frames.is_empty()
            && (alone || receipts > MAX_STAGED_COMMANDS || transitions > MAX_STAGED_COMMANDS as u64)
        {
            break;
        }
        frames.push(frame);
        if alone {
            break;
        }
    }
    let leftover = batch.split_off(frames.len());
    Ok((frames, leftover))
}

/// Whether `vote`, when a control plane persists one, admits a received
/// frame headed by `epoch` (ADR-0403 decision 6).
fn vote_admits_epoch(vote: Option<&riffdb_commit::ControlVoteCell>, epoch: u64) -> bool {
    let Some(epoch) = riffdb_storage_api::LeadershipEpochV1::new(epoch) else {
        return false;
    };
    vote.is_none_or(|vote| vote.admits_frame_epoch(epoch))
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
    owner.deadline = seam_ports::now() + LIFETIME;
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
/// Whether `later` is `earlier` or a later point of the same history: a
/// higher sequence, or the identical point.
fn leads_to(earlier: Point, later: Point) -> bool {
    later.sequence() > earlier.sequence() || later == earlier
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
/// Whether a stream failure is retried. `NotMember` is: a learner's hold is
/// a member's only once the primary applies the entry recording it (CPC-024),
/// and a source whose applied membership no longer records this node keeps
/// refusing it, which a retry cannot change. `NotDesignee` is: the next open
/// re-reads the applied designation and streams from the member it names
/// (ADR-0414 Amendment 3 decision 3).
fn transient(error: Failure) -> bool {
    matches!(
        error,
        Failure::Unavailable
            | Failure::NotMember
            | Failure::NotDesignee(_)
            | Failure::Source(riffdb_service::ReplicationStreamErrorV3::Unavailable)
    )
}
fn busy() -> Failure {
    Failure::Unavailable
}
/// Whether `bytes` is a designee's anchor sent alone to a follower on
/// `lineage`: a frame of another incarnation (a `Fork` anchor), or a frame
/// above the follower's epoch in its incarnation that holds exactly one
/// `Promotion` receipt directly after its predecessor (a lossless switchover
/// anchor; ADR-0387 Amendment 2 item 6). A history continues past such an
/// anchor only through epoch steps, so no other stream carries one.
fn offers_anchor(bytes: &[u8], lineage: ChangelogLineageV3) -> bool {
    if ChangelogFrameV3::peek_history_incarnation(bytes)
        .is_some_and(|incarnation| incarnation != lineage.history_incarnation())
    {
        return true;
    }
    if !ChangelogFrameV3::peek_leadership_epoch(bytes)
        .is_some_and(|epoch| epoch > lineage.leadership_epoch().get())
    {
        return false;
    }
    ChangelogFrameV3::decode(bytes).is_ok_and(|frame| {
        matches!(frame.receipts(), [anchor]
            if anchor.attribution() == riffdb_storage_api::ChangelogAttributionV3::Promotion
                && anchor
                    .binding()
                    .predecessor
                    .and_then(riffdb_storage_api::ChangelogTransactionSequence::checked_next)
                    == Some(anchor.binding().sequence))
    })
}

/// The receiver's persisted vote maps above its stream's epoch (ADR-0387
/// decision 6a): nothing more of that epoch is applied or acknowledged.
fn vote_fenced() -> Failure {
    Failure::Source(riffdb_service::ReplicationStreamErrorV3::StaleEpoch)
}

#[cfg(test)]
#[path = "replication_follower_receiver_tests.rs"]
mod tests;
