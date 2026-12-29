//! Bounded production replication over immutable publication pins and held artifacts.
#[path = "replication_source_bootstrap.rs"]
mod bootstrap;
use crate::replication_bootstrap::BootstrapSourceJobs;

use crate::replication_publication::ReplicationPublishedSnapshots;
use riffdb_service::{
    HeldCutoverV1, PrimaryFenceRequestV1, PrimaryFenceSourceEvidenceV2, ReplicationFailure,
    ReplicationFuture, ReplicationItemSource, ReplicationRequest, ReplicationSourcePort,
};
use riffdb_storage_api::{
    ChangelogFrameCursorV3, ChangelogHistoryPointV3, ChangelogLineageV3,
    ChangelogTransactionSequence, LeadershipEpochV1, ReplicationHandshakeV3,
};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const MAX_STREAMS: usize = 16;
const MAX_PREFETCH_FRAMES: usize = 64;
const PREFETCH_TARGET_BYTES: usize = 256 * 1024;
// A frame cannot be split. Retention is bounded by TARGET + one maximum
// frame, independently of history size; no batch changes wire framing.
// Each frame groups the complete receipts already published in the pinned
// view, within the V3 transition and byte ceilings (ADR-0186 section 3), and
// never waits to fill. A follower applies one storage transaction per frame
// (REP-002), so a backlog costs one local flush per group rather than one per
// source transaction; one-receipt framing capped follower apply below the
// rate of a group-committing primary.
#[derive(Default)]
struct FrameBatch {
    frames: VecDeque<riffdb_service::ReplicationFrame>,
    failure: Option<riffdb_errors::ReplicationStreamErrorV3>,
}

fn read_frame_batch(
    mut next: impl FnMut() -> Result<
        Option<riffdb_service::ReplicationFrame>,
        riffdb_errors::ReplicationStreamErrorV3,
    >,
) -> FrameBatch {
    let mut batch = FrameBatch::default();
    let mut bytes = 0;
    while batch.frames.len() < MAX_PREFETCH_FRAMES && bytes < PREFETCH_TARGET_BYTES {
        match next() {
            Ok(Some(frame)) => {
                bytes += frame.len();
                batch.frames.push_back(frame);
            }
            Ok(None) => break,
            Err(error) => {
                // Release the already validated prefix before reporting the
                // next frame's failure, matching one-at-a-time streaming.
                batch.failure = Some(error);
                break;
            }
        }
    }
    batch
}
// A stream ends only at its idle or lifetime limit, a failure or a refusal;
// followers acknowledge on the open stream (ADR-0413 decision 3).
pub(crate) const IDLE_LIMIT: Duration = Duration::from_secs(30);
const LIFETIME_LIMIT: Duration = Duration::from_secs(15 * 60);

async fn bounded_read<T: Send + 'static>(
    permit: Arc<OwnedSemaphorePermit>,
    read: impl FnOnce() -> T + Send + 'static,
) -> Result<T, riffdb_commit::seam_ports::SeamJoinError> {
    riffdb_commit::seam_ports::spawn_blocking(move || {
        let value = read();
        // Cancellation of the async waiter cannot free capacity while this
        // non-cancellable bounded storage read still runs.
        drop(permit);
        value
    })
    .await
}

/// The least time between two persisted advances of one hold (`ADR-0413`
/// Amendment 1 decision 3).
pub(crate) const HOLD_PERSIST_INTERVAL: Duration = Duration::from_secs(1);

use std::sync::Mutex as PointsMutex;

type HoldId = riffdb_storage_api::ReplicationSourceHoldIdV1;
type CountedMap = std::collections::BTreeMap<HoldId, (ChangelogLineageV3, ChangelogHistoryPointV3)>;

fn hold_limit() -> usize {
    usize::try_from(riffdb_storage_api::MAX_REPLICATION_SOURCE_HOLDS_V1).unwrap_or(usize::MAX)
}

/// The one rule a counted point changes by, under the caller's lock: never
/// backwards within one lineage, never back to an earlier epoch, and no new
/// hold past the hold limit. True when the counted point changed.
fn merge_point(
    points: &mut CountedMap,
    hold: HoldId,
    received_under: ChangelogLineageV3,
    point: ChangelogHistoryPointV3,
) -> bool {
    match points.get(&hold) {
        Some((lineage, current))
            if *lineage == received_under && current.sequence() >= point.sequence() =>
        {
            return false;
        }
        Some((lineage, _)) if lineage.leadership_epoch() > received_under.leadership_epoch() => {
            return false;
        }
        None if points.len() >= hold_limit() => return false,
        _ => {}
    }
    points.insert(hold, (received_under, point));
    true
}

/// Each registered follower hold's highest point acknowledged to this
/// primary process, with the source lineage (and so the leadership epoch) it
/// was received under (`ADR-0413` Amendment 1 decisions 1 and 2). Release
/// counts only these points, and only under the lineage they were received
/// under, so the set is empty at process start and counts nothing received
/// before an epoch step. A point is recorded only after the stream's
/// read-only checks; it never moves backwards within one lineage and never
/// back to an earlier epoch. At most one entry per hold, bounded by the
/// source's hold limit.
pub(crate) struct AcknowledgedPoints {
    points: PointsMutex<
        std::collections::BTreeMap<HoldId, (ChangelogLineageV3, ChangelogHistoryPointV3)>,
    >,
    database: Option<riffdb_types::DatabaseAlias>,
}

impl Default for AcknowledgedPoints {
    fn default() -> Self {
        Self {
            points: PointsMutex::new(std::collections::BTreeMap::new()),
            database: crate::seam_node_state::active_database_alias(),
        }
    }
}

impl AcknowledgedPoints {
    /// Records `point` for `hold`, received under `received_under`. True
    /// when the counted point changed.
    pub(crate) fn record(
        &self,
        hold: HoldId,
        received_under: ChangelogLineageV3,
        point: ChangelogHistoryPointV3,
    ) -> bool {
        let mut points = self
            .points
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let changed = merge_point(&mut points, hold, received_under, point);
        if changed {
            fixture_counted_points(&points);
            let _scope = crate::seam_node_state::enter_optional_database(self.database.clone());
            crate::control_plane_host::record_hold_ack(
                hold,
                received_under.leadership_epoch().get(),
                point.sequence().get(),
            );
        }
        changed
    }

    /// Every counted point, for one release or health observation.
    pub(crate) fn counted(&self) -> Vec<(HoldId, ChangelogLineageV3, ChangelogHistoryPointV3)> {
        self.points
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(hold, (lineage, point))| (*hold, *lineage, *point))
            .collect()
    }
}

/// The store's registration maintenance step judges a follower's budget
/// from these points, as health does (`ADR-0413` Amendment 1 decision 5).
impl riffdb_storage_redb::CountedAcknowledgementSource for AcknowledgedPoints {
    fn counted(&self) -> Vec<(HoldId, ChangelogLineageV3, ChangelogHistoryPointV3)> {
        AcknowledgedPoints::counted(self)
    }
}

/// Test-only evidence for `ADR-0413` Amendment 1 decision 1: with
/// `RIFFDB_TEST_ACKNOWLEDGED_POINTS=<file>`, each change of a counted point
/// replaces that file with one `<hold hex>\t<sequence>` line per counted
/// hold, so a real-daemon test can observe when the in-memory acknowledged
/// point reached a receipt. Written under the points lock, so the file never
/// goes backwards; replaced by rename, so a reader never sees a partial
/// file. Absent from default builds.
#[cfg(feature = "test-fixtures")]
fn fixture_counted_points(points: &CountedMap) {
    use std::fmt::Write as _;
    let Some(path) = std::env::var_os("RIFFDB_TEST_ACKNOWLEDGED_POINTS") else {
        return;
    };
    let mut text = String::new();
    for (hold, (_, point)) in points {
        for byte in hold.as_bytes() {
            let _ = write!(text, "{byte:02x}");
        }
        let _ = writeln!(text, "\t{}", point.sequence().get());
    }
    let path = std::path::PathBuf::from(path);
    let mut staged = path.clone().into_os_string();
    staged.push(".staged");
    if std::fs::write(&staged, text).is_ok() {
        let _ = std::fs::rename(&staged, &path);
    }
}

#[cfg(not(feature = "test-fixtures"))]
const fn fixture_counted_points(_points: &CountedMap) {}

/// Test-only fault for `ADR-0380` decision 5: with
/// `RIFFDB_TEST_ACKNOWLEDGEMENT_LINGER_MS=<ms>`, each detached
/// acknowledgement task waits that long after it applied, still holding the
/// source's jobs, as a task starved on a loaded host does. Absent from
/// default builds.
#[cfg(feature = "test-fixtures")]
async fn fixture_acknowledgement_linger() {
    let linger = std::env::var("RIFFDB_TEST_ACKNOWLEDGEMENT_LINGER_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok());
    if let Some(milliseconds) = linger {
        // The injected delay itself; it synchronizes nothing.
        tokio::time::sleep(Duration::from_millis(milliseconds)).await;
    }
}

/// How many times a graph's close began settling its replication source.
#[cfg(feature = "test-fixtures")]
pub(crate) static FIXTURE_SETTLES: (std::sync::Mutex<u64>, std::sync::Condvar) =
    (std::sync::Mutex::new(0), std::sync::Condvar::new());

/// Test-only observation for the bootstrap step fixture
/// (`RIFFDB_TEST_BOOTSTRAP_STEP_ACROSS_CLOSE`): a graph's close began
/// settling its replication source.
#[cfg(feature = "test-fixtures")]
fn fixture_observe_settle() {
    let (count, changed) = &FIXTURE_SETTLES;
    if let Ok(mut count) = count.lock() {
        *count += 1;
        changed.notify_all();
    }
}

/// One hold's latest unpersisted acknowledgement and where to persist it.
#[derive(Clone)]
struct PersistRequest {
    lineage: ChangelogLineageV3,
    point: ChangelogHistoryPointV3,
    publications: ReplicationPublishedSnapshots,
    hold_rows: Arc<crate::cutover_quorum::HoldRowGate>,
}

#[derive(Default)]
struct PersistSlot {
    pending: Option<PersistRequest>,
    running: bool,
    last: Option<riffdb_commit::seam_ports::SeamInstant>,
}

/// Persists each hold lazily to its in-memory point, off every
/// acknowledgement's path (`ADR-0413` Amendment 1 decision 3): at most once
/// per [`HOLD_PERSIST_INTERVAL`] per hold, and at clean close. One worker per
/// hold runs while a point is unpersisted; later points coalesce into its
/// next advance. A cutover freeze stops the persisted advance and the point
/// waits for the next acknowledgement; the in-memory point still advances. Each
/// advance is ADR-0296's closed acknowledgement operation through
/// `acknowledge_follower`, so its validation, the pure-hold-receipt rule
/// (decision 4) and the freeze admission are unchanged.
///
/// This route serves Hardened only, whose advance is the Immediate control
/// transaction decision 3 keeps. Under Standard an advance is instead offered
/// to the next transaction that already materializes the journal suffix or
/// closes the store, and appends no receipt (`ADR-0413` Amendment 2); see
/// [`request_hold_advance`].
///
/// Each worker holds the source's jobs, and with them the replication
/// artifact inventory and the store, so every worker ends before the graph
/// that owns the source releases its storage: [`Self::flush`] closes the
/// persistence, wakes each worker waiting out its interval, and waits for
/// them. A refused advance, a backstop's refusal during a cutover proposal
/// included (`ADR-0380` decision 5), is dropped and stops nothing.
pub(crate) struct HoldPersistence {
    slots: std::sync::Mutex<std::collections::BTreeMap<HoldId, PersistSlot>>,
    interval: Duration,
    /// Workers running, so close can wait until every advance settled.
    workers: tokio::sync::watch::Sender<usize>,
    /// Set once at clean close, under the slots lock: no worker starts after
    /// it, and a running one ends at its next step.
    closed: tokio::sync::watch::Sender<bool>,
}

impl Default for HoldPersistence {
    fn default() -> Self {
        Self::with_interval(fixture_persist_interval(HOLD_PERSIST_INTERVAL))
    }
}

/// Fixture-only hook for the process-level regression: with
/// `RIFFDB_TEST_HOLD_PERSIST_INTERVAL_MS`, a hold persists at most once per
/// that many milliseconds, so a worker is still waiting out its interval when
/// a cutover closes the predecessor. Absent from default builds.
#[cfg(feature = "test-fixtures")]
fn fixture_persist_interval(interval: Duration) -> Duration {
    std::env::var("RIFFDB_TEST_HOLD_PERSIST_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .map_or(interval, Duration::from_millis)
}

#[cfg(not(feature = "test-fixtures"))]
const fn fixture_persist_interval(interval: Duration) -> Duration {
    interval
}

/// Fixture-only hook for the process-level regression: with
/// `RIFFDB_TEST_HOLD_WRITE_IGNORES_FREEZE=1`, a Hardened lazy hold write
/// skips the cutover hold-row freeze, so one may reach the coordinator and
/// store backstops while a proposal is open (`ADR-0380` decision 5). Absent
/// from default builds.
#[cfg(feature = "test-fixtures")]
fn fixture_hold_write_ignores_freeze() -> bool {
    std::env::var_os("RIFFDB_TEST_HOLD_WRITE_IGNORES_FREEZE").is_some_and(|value| value == "1")
}

#[cfg(not(feature = "test-fixtures"))]
const fn fixture_hold_write_ignores_freeze() -> bool {
    false
}

impl HoldPersistence {
    fn with_interval(interval: Duration) -> Self {
        Self {
            slots: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            interval,
            workers: tokio::sync::watch::channel(0).0,
            closed: tokio::sync::watch::channel(false).0,
        }
    }

    fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<HoldId, PersistSlot>> {
        self.slots
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Asks for `hold` to persist through `point`. Never waits.
    fn request(
        self: &Arc<Self>,
        jobs: &Arc<BootstrapSourceJobs>,
        hold: HoldId,
        request: PersistRequest,
    ) {
        let mut slots = self.slots();
        if self.is_closed() {
            return;
        }
        if !slots.contains_key(&hold) && slots.len() >= hold_limit() {
            let now = riffdb_commit::seam_ports::now();
            let interval = self.interval;
            slots.retain(|_, slot| {
                slot.running
                    || slot.pending.is_some()
                    || slot.last.is_some_and(|last| now < last + interval)
            });
            if slots.len() >= hold_limit() {
                return;
            }
        }
        let slot = slots.entry(hold).or_default();
        let replace = slot.pending.as_ref().is_none_or(|pending| {
            pending.lineage != request.lineage
                || pending.point.sequence() <= request.point.sequence()
        });
        if replace {
            slot.pending = Some(request);
        }
        if slot.running {
            return;
        }
        slot.running = true;
        // Counted under the slots lock, so close either sees this worker or
        // this request sees close.
        self.workers.send_modify(|workers| *workers += 1);
        drop(slots);
        let persistence = Arc::clone(self);
        let jobs = Arc::clone(jobs);
        riffdb_commit::seam_ports::spawn(async move {
            persistence.run(&jobs, hold).await;
            // The jobs go before the count does: once close sees no worker,
            // none holds the source's jobs.
            drop(jobs);
            persistence
                .workers
                .send_modify(|workers| *workers = workers.saturating_sub(1));
        });
    }

    /// Waits until no worker runs: every requested advance was attempted.
    pub(crate) async fn settled(&self) {
        let mut workers = self.workers.subscribe();
        let _ = workers.wait_for(|workers| *workers == 0).await;
    }

    async fn run(&self, jobs: &Arc<BootstrapSourceJobs>, hold: HoldId) {
        loop {
            let wait = {
                let slots = self.slots();
                slots
                    .get(&hold)
                    .and_then(|slot| slot.last)
                    .map(|last| {
                        (last + self.interval)
                            .saturating_duration_since(riffdb_commit::seam_ports::now())
                    })
                    .unwrap_or_default()
            };
            if !wait.is_zero() {
                let mut closed = self.closed.subscribe();
                tokio::select! {
                    biased;
                    () = riffdb_commit::seam_ports::sleep(wait) => {}
                    _ = closed.wait_for(|closed| *closed) => {}
                }
            }
            let request = {
                let mut slots = self.slots();
                let Some(slot) = slots.get_mut(&hold) else {
                    return;
                };
                if self.is_closed() {
                    // Closed: the clean close persists the pending point.
                    slot.running = false;
                    return;
                }
                match slot.pending.take() {
                    Some(request) => {
                        slot.last = Some(riffdb_commit::seam_ports::now());
                        request
                    }
                    None => {
                        slot.running = false;
                        return;
                    }
                }
            };
            if !persist(jobs, hold, &request).await {
                // Frozen: keep the point unless a newer one arrived, and
                // stop; the next acknowledgement after the freeze asks again.
                let mut slots = self.slots();
                if let Some(slot) = slots.get_mut(&hold) {
                    if slot.pending.is_none() {
                        slot.pending = Some(request);
                    }
                    slot.running = false;
                }
                return;
            }
        }
    }

    /// Closes the persistence at clean close: no worker starts, each running
    /// one ends, and then every hold's unpersisted point persists now.
    pub(crate) async fn flush(&self, jobs: &Arc<BootstrapSourceJobs>) {
        {
            let _slots = self.slots();
            self.closed.send_replace(true);
        }
        self.settled().await;
        let pending = {
            let mut slots = self.slots();
            let now = riffdb_commit::seam_ports::now();
            slots
                .iter_mut()
                .filter_map(|(hold, slot)| {
                    let request = slot.pending.take()?;
                    slot.last = Some(now);
                    Some((*hold, request))
                })
                .collect::<Vec<_>>()
        };
        for (hold, request) in pending {
            persist(jobs, hold, &request).await;
        }
    }
}

/// Asks for `hold`'s persisted advance to `point`, off the acknowledgement's
/// path and without waiting. Under Standard the point is offered to the next
/// transaction that already materializes the journal or closes the store
/// (`ADR-0413` Amendment 2): the offer holds a cutover acknowledgement
/// admission, so none is offered while a proposal is open, whatever the
/// acknowledgement mode (`ADR-0380` decisions 5 and 8). Under Hardened the
/// lazy worker persists it (Amendment 1 decision 3).
///
/// An offer reads the persisted hold from a checkpoint root when its slot
/// does not yet know it, so it runs as a bounded read under the stream's
/// `permit`, off the async worker.
async fn request_hold_advance(
    jobs: &Arc<BootstrapSourceJobs>,
    hold: HoldId,
    lineage: ChangelogLineageV3,
    point: ChangelogHistoryPointV3,
    publications: &ReplicationPublishedSnapshots,
    hold_rows: &Arc<crate::cutover_quorum::HoldRowGate>,
    permit: &Arc<OwnedSemaphorePermit>,
) {
    if let Some(offers) = jobs.hold_advance_offers() {
        // Once this hold's slot already caches its persisted prior, offering a
        // newer point does only in-memory mutex work with zero redb I/O; avoid
        // a blocking-pool hop on every steady-state acknowledgement.
        if offers.knows_prior(hold) {
            let _ = offers.offer(hold, lineage, point, || {
                hold_rows
                    .admit_acknowledgement()
                    .map(|admission| Some(Box::new(admission) as Box<dyn Send + Sync>))
            });
            return;
        }
        let offers = offers.clone();
        let hold_rows = Arc::clone(hold_rows);
        // A failed offer only leaves the hold behind; the next
        // acknowledgement offers again.
        let _ = bounded_read(Arc::clone(permit), move || {
            offers.offer(hold, lineage, point, || {
                hold_rows
                    .admit_acknowledgement()
                    .map(|admission| Some(Box::new(admission) as Box<dyn Send + Sync>))
            })
        })
        .await;
        return;
    }
    jobs.hold_persistence().request(
        jobs,
        hold,
        PersistRequest {
            lineage,
            point,
            publications: publications.clone(),
            hold_rows: Arc::clone(hold_rows),
        },
    );
}

/// One persisted advance. False only when a cutover freeze stopped it
/// (`ADR-0380` decisions 5 and 8); a failure is dropped, and the next
/// acknowledgement asks again.
async fn persist(jobs: &Arc<BootstrapSourceJobs>, hold: HoldId, request: &PersistRequest) -> bool {
    let admission = request.hold_rows.admit_acknowledgement();
    if admission.is_none() && !fixture_hold_write_ignores_freeze() {
        return false;
    }
    #[cfg(feature = "test-fixtures")]
    if admission.is_some() {
        crate::online_cutover_probe::observe(
            crate::online_cutover_probe::OnlineCutoverTestPoint::AcknowledgementAdmitted,
            None,
        );
    }
    let _ = jobs
        .acknowledge_follower(
            hold,
            request.lineage,
            request.point,
            request.publications.clone(),
        )
        .await;
    drop(admission);
    true
}

/// Applies the registration write of an acknowledgement that attaches a
/// registration awaiting bootstrap (a delta switchover attach). During a
/// cutover proposal hold rows do not advance: the point is validated
/// read-only against the stored hold (`ADR-0380` decisions 5 and 8). An
/// acknowledgement admitted before the freeze holds its admission until it
/// finished, and the freeze waits for it before `P` is read, so no hold row
/// commits after `P`.
async fn acknowledge_or_validate(
    hold_rows: &crate::cutover_quorum::HoldRowGate,
    jobs: &Arc<BootstrapSourceJobs>,
    id: riffdb_storage_api::ReplicationSourceHoldIdV1,
    lineage: ChangelogLineageV3,
    point: ChangelogHistoryPointV3,
    publications: &ReplicationPublishedSnapshots,
    permit: &Arc<OwnedSemaphorePermit>,
) -> Result<(), ReplicationFailure> {
    let Some(admission) = hold_rows.admit_acknowledgement() else {
        // Only an attached hold validates under the freeze. Anything else is
        // retryable, as it was before the stream served the open first.
        let validated = bounded_read(
            Arc::clone(permit),
            jobs.follower_open_check(id, lineage, point),
        )
        .await
        .map_err(|_| ReplicationFailure::Unavailable)?;
        return match validated {
            Ok(true) => Ok(()),
            Ok(false)
            | Err(
                riffdb_storage_api::ChangelogCursorErrorV3::InvalidPosition
                | riffdb_storage_api::ChangelogCursorErrorV3::StaleEpoch
                | riffdb_storage_api::ChangelogCursorErrorV3::ForeignLineage,
            ) => Err(ReplicationFailure::Unavailable),
            Err(error) => Err(bootstrap::storage_failure(error)),
        };
    };
    #[cfg(feature = "test-fixtures")]
    crate::online_cutover_probe::observe(
        crate::online_cutover_probe::OnlineCutoverTestPoint::AcknowledgementAdmitted,
        None,
    );
    // The acknowledgement runs to its end in its own task even if its caller
    // is cancelled, and keeps its admission until then.
    let jobs = Arc::clone(jobs);
    let source = publications.clone();
    riffdb_commit::seam_ports::spawn(async move {
        let acknowledged = jobs.acknowledge_follower(id, lineage, point, source).await;
        drop(admission);
        acknowledged
    })
    .await
    .map_err(|_| ReplicationFailure::Unavailable)?
    .map_err(bootstrap::storage_failure)
}

pub(crate) struct PublishedReplicationSource {
    publications: ReplicationPublishedSnapshots,
    capacity: Arc<Semaphore>,
    /// Shared with the acknowledgement tasks an open spawns, so an
    /// acknowledgement outlives a cancelled open together with its admission.
    bootstrap: Arc<BootstrapSourceJobs>,
    cutover_quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
    /// The hold-row freeze of every acknowledgement mode (`ADR-0380`
    /// decisions 5 and 8); a quorum primary's is its report table's.
    hold_rows: Arc<crate::cutover_quorum::HoldRowGate>,
    /// Reads the latest held contract-migration cutover (`RDBOMHV1`, ADR-0380
    /// decision 15) for `PrimaryFenceSourceEvidenceV2`.
    latest_held_cutover: Option<Arc<dyn Fn() -> Option<HeldCutoverV1> + Send + Sync>>,
    /// Bound database scope so incoming gRPC replication stream opens execute
    /// against this database's isolated control plane (`ADR-0444`).
    database: Option<riffdb_types::DatabaseAlias>,
}

impl PublishedReplicationSource {
    /// Attaches a reader for the latest held contract-migration cutover so
    /// direct-fence proof carries `PrimaryFenceSourceEvidenceV2` (`ADR-0380`
    /// decision 15).
    pub(crate) fn with_latest_held_cutover(
        mut self,
        reader: impl Fn() -> Option<HeldCutoverV1> + Send + Sync + 'static,
    ) -> Self {
        self.latest_held_cutover = Some(Arc::new(reader));
        self
    }
    /// Records the cutover reports of registered follower opens and sends
    /// the held notice on open streams (`ADR-0380` decisions 2, 8 and 10).
    /// The source's hold rows then freeze with the table's proposals.
    pub(crate) fn with_cutover_quorum(
        mut self,
        cutover_quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
    ) -> Self {
        if let Some(quorum) = &cutover_quorum {
            self.hold_rows = Self::bound_hold_rows(quorum.hold_rows(), &self.bootstrap);
        }
        self.cutover_quorum = cutover_quorum;
        self
    }

    /// Binds the Standard profile's hold advance offers to `rows`, so its
    /// freeze withdraws them (`ADR-0413` Amendment 2 decision 2).
    fn bound_hold_rows(
        rows: Arc<crate::cutover_quorum::HoldRowGate>,
        bootstrap: &BootstrapSourceJobs,
    ) -> Arc<crate::cutover_quorum::HoldRowGate> {
        if let Some(offers) = bootstrap.hold_advance_offers() {
            rows.bind_hold_advance_offers(offers.clone());
        }
        rows
    }

    pub(crate) fn with_coordinator(
        mut self,
        coordinator: riffdb_commit::ControlPlaneExecutor,
    ) -> Self {
        self.bootstrap = Self::configure(self.bootstrap, |jobs| jobs.with_coordinator(coordinator));
        self
    }

    pub(crate) fn new(
        publications: ReplicationPublishedSnapshots,
        bootstrap: BootstrapSourceJobs,
    ) -> Self {
        let hold_rows =
            Self::bound_hold_rows(crate::cutover_quorum::HoldRowGate::new(), &bootstrap);
        Self {
            publications,
            bootstrap: Arc::new(bootstrap),
            capacity: Arc::new(Semaphore::new(MAX_STREAMS)),
            cutover_quorum: None,
            hold_rows,
            latest_held_cutover: None,
            database: crate::seam_node_state::active_database_alias(),
        }
    }

    /// Applies a builder step to the bootstrap jobs. The builders run while
    /// the source is composed, before any open shares the jobs; jobs already
    /// shared keep their configuration.
    fn configure(
        jobs: Arc<BootstrapSourceJobs>,
        step: impl FnOnce(BootstrapSourceJobs) -> BootstrapSourceJobs,
    ) -> Arc<BootstrapSourceJobs> {
        match Arc::try_unwrap(jobs) {
            Ok(jobs) => Arc::new(step(jobs)),
            Err(shared) => shared,
        }
    }

    pub(crate) fn subscribe_acknowledgements(&self) -> tokio::sync::watch::Receiver<u64> {
        self.bootstrap.subscribe_acknowledgements()
    }

    /// The points release and health count (`ADR-0413` Amendment 1).
    pub(crate) fn acknowledged_points(&self) -> Arc<AcknowledgedPoints> {
        Arc::clone(self.bootstrap.acknowledged_points())
    }

    /// The hold-row freeze a cutover proposal takes, whatever the
    /// acknowledgement mode (`ADR-0380` decisions 5 and 8).
    pub(crate) fn hold_rows(&self) -> Arc<crate::cutover_quorum::HoldRowGate> {
        Arc::clone(&self.hold_rows)
    }

    /// Persists every hold's unpersisted point at clean close (`ADR-0413`
    /// Amendment 1 decision 3). Cloneable before the source is handed to
    /// the transport.
    pub(crate) fn hold_flush(&self) -> HoldFlush {
        HoldFlush {
            jobs: Arc::clone(&self.bootstrap),
            streams: Arc::clone(&self.capacity),
        }
    }
}

/// The clean-close persisted advance of every hold, and the end of every
/// task that holds the source's jobs.
#[derive(Clone)]
pub(crate) struct HoldFlush {
    jobs: Arc<BootstrapSourceJobs>,
    /// The source's stream capacity. Every stream, each acknowledgement task
    /// it detaches and each bounded read they start holds one of its
    /// permits, and releases it only after its own share of the jobs.
    streams: Arc<Semaphore>,
}

impl HoldFlush {
    pub(crate) async fn flush(&self) {
        // Under Standard the store's final clean-close transaction carries
        // every due offer (`ADR-0413` Amendment 2 decision 1).
        if self.jobs.hold_advance_offers().is_some() {
            return;
        }
        let persistence = Arc::clone(self.jobs.hold_persistence());
        persistence.flush(&self.jobs).await;
    }

    /// Waits until no lazy hold worker, stream, detached acknowledgement,
    /// bounded read or bootstrap job runs, so none holds the source's
    /// artifact inventory or store past the graph that owns them: the next
    /// generation of a cutover opens them in this process (`ADR-0380`
    /// decision 5). The caller has stopped the graph's lifecycle and told
    /// every stream the source is unavailable; the stream and job capacities
    /// are then closed, so no stream or job starts after it.
    pub(crate) async fn settled(&self) {
        #[cfg(feature = "test-fixtures")]
        fixture_observe_settle();
        self.jobs.hold_persistence().settled().await;
        if let Ok(every) = Arc::clone(&self.streams)
            .acquire_many_owned(MAX_STREAMS as u32)
            .await
        {
            self.streams.close();
            drop(every);
        }
        // A bootstrap step whose stream the transport dropped, and the
        // custodian of a submitted acknowledgement whose waiter ended, hold
        // a job permit and the jobs, but no stream permit.
        self.jobs.settled().await;
    }
}

/// Checks the source coordinates and exact supported catalog named by the peer.
/// This is request validation; only the published pin can prove that lineage.
pub(crate) fn request_lineage(
    request: &ReplicationRequest,
) -> Result<ChangelogLineageV3, ReplicationFailure> {
    let invalid =
        || ReplicationFailure::Source(riffdb_errors::ReplicationStreamErrorV3::InvalidPosition);
    let epoch = LeadershipEpochV1::new(request.leadership_epoch).ok_or_else(invalid)?;
    if request.history_incarnation == 0 {
        return Err(invalid());
    }
    // Only catalog V3 is served (ADR-0399); a reserved catalog V1 or V2
    // identity is the typed unsupported-catalog refusal.
    if request.catalog_digest != riffdb_storage_api::AuthoritativeStateCatalogV3.digest() {
        return Err(ReplicationFailure::Source(
            riffdb_errors::ReplicationStreamErrorV3::UnsupportedCatalog,
        ));
    }
    ChangelogLineageV3::new_with_catalog(
        request.database_id,
        request.history_incarnation,
        epoch,
        request.catalog_digest,
    )
    .map_err(|_| {
        ReplicationFailure::Source(riffdb_errors::ReplicationStreamErrorV3::UnsupportedCatalog)
    })
}

impl ReplicationSourcePort for PublishedReplicationSource {
    fn primary_fence_source_evidence(
        &self,
        request: PrimaryFenceRequestV1,
        applied: ChangelogHistoryPointV3,
    ) -> ReplicationFuture<'_, PrimaryFenceSourceEvidenceV2> {
        Box::pin(async move {
            let permit = Arc::new(
                Arc::clone(&self.capacity)
                    .try_acquire_owned()
                    .map_err(|_| ReplicationFailure::Unavailable)?,
            );
            let mut publications = self.publications.clone();
            let pin = publications
                .latest()
                .map_err(ReplicationFailure::Source)?
                .ok_or(ReplicationFailure::Unavailable)?;
            let latest_held_cutover = self.latest_held_cutover.clone();
            let evidence = riffdb_commit::seam_ports::timeout(
                IDLE_LIMIT,
                bounded_read(permit, move || {
                    let v1 = pin.primary_fence_source_evidence_v1(request, applied)?;
                    let Some(v1) = v1 else {
                        return Ok(None);
                    };
                    let held = latest_held_cutover.as_ref().and_then(|reader| reader());
                    let v2 = PrimaryFenceSourceEvidenceV2::new(v1, held).map_err(|_| {
                        riffdb_storage_api::StorageError::new(
                            riffdb_storage_api::StorageErrorKind::CorruptData,
                            None,
                        )
                    })?;
                    Ok(Some(v2))
                }),
            )
            .await
            .map_err(|_| ReplicationFailure::Unavailable)?
            .map_err(|_| ReplicationFailure::Unavailable)?
            .map_err(bootstrap::storage_failure)?
            .ok_or(ReplicationFailure::Source(
                riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
            ))?;
            // An uncertainty notification while reading must still refuse the
            // release. Later audit-only publications cannot undo this fence.
            publications
                .latest()
                .map_err(ReplicationFailure::Source)?
                .ok_or(ReplicationFailure::Unavailable)?;
            Ok(evidence)
        })
    }

    fn open(
        &self,
        request: ReplicationRequest,
    ) -> ReplicationFuture<'_, Box<dyn ReplicationItemSource>> {
        let database = self.database.clone();
        Box::pin(crate::seam_node_state::scope_optional_database(
            database,
            async move {
                let invalid = || {
                    ReplicationFailure::Source(
                        riffdb_errors::ReplicationStreamErrorV3::InvalidPosition,
                    )
                };
                let lineage = request_lineage(&request)?;
                // ADR-0410 Amendment 5 decision 1: a `Fork` designee answers
                // every member stream `UNAVAILABLE` until it is ready, writing
                // nothing; it never answers a lineage before then.
                let ready_at = crate::control_plane_host::fork_designee_readiness()
                    .map_err(|()| ReplicationFailure::Unavailable)?;
                let permit = Arc::new(
                    Arc::clone(&self.capacity)
                        .try_acquire_owned()
                        .map_err(|_| ReplicationFailure::Unavailable)?,
                );
                // ADR-0410 Amendment 3 decision 6 (CPC-024): a stream naming a
                // hold the applied membership records for another member, with
                // no registration row for it at this source, is no member's
                // yet. Refused before anything is written: a bootstrap hold
                // written first would sit behind the registration point and
                // refuse every later bootstrap of that member.
                if matches!(
                    request.phase,
                    riffdb_service::ReplicationPhase::Bootstrap { .. }
                        | riffdb_service::ReplicationPhase::Follower { .. }
                        | riffdb_service::ReplicationPhase::Attach { .. }
                ) && let Some(hold) = request
                    .named_hold()
                    .filter(|hold| crate::control_plane_host::records_member_hold(*hold))
                {
                    let registered =
                        bounded_read(Arc::clone(&permit), self.bootstrap.registration_check(hold))
                            .await
                            .map_err(|_| ReplicationFailure::Unavailable)?
                            .map_err(|error| {
                                ReplicationFailure::Source(
                                    riffdb_storage_api::ChangelogCursorErrorV3::Storage(error)
                                        .into(),
                                )
                            })?;
                    if !registered {
                        return Err(ReplicationFailure::NotMember);
                    }
                }
                let expires = riffdb_commit::seam_ports::now() + LIFETIME_LIMIT;
                if matches!(
                    request.phase,
                    riffdb_service::ReplicationPhase::Bootstrap { .. }
                ) {
                    return self.open_bootstrap(request, lineage, permit, expires).await;
                }
                let after = ChangelogHistoryPointV3::new(
                    ChangelogTransactionSequence::new(request.after_sequence)
                        .ok_or_else(invalid)?,
                    request.after_hash,
                    request.after_frontier,
                );
                let handshake = bootstrap::handshake(&request, lineage, after)?;
                let mut publications = self.publications.clone();
                let pin = publications
                    .latest()
                    .map_err(ReplicationFailure::Source)?
                    .ok_or(ReplicationFailure::Unavailable)?;
                if let riffdb_service::ReplicationPhase::FenceEvidence { request: selected } =
                    request.phase
                {
                    let latest_held_cutover = self.latest_held_cutover.clone();
                    let evidence = bounded_read(Arc::clone(&permit), move || {
                        ChangelogFrameCursorV3::open(pin.as_ref(), handshake)?;
                        let v1 = pin
                            .primary_fence_source_evidence_v1(selected, after)
                            .map_err(riffdb_errors::ReplicationStreamErrorV3::from)?
                            .ok_or(riffdb_errors::ReplicationStreamErrorV3::InvalidPosition)?;
                        let held = latest_held_cutover.as_ref().and_then(|reader| reader());
                        PrimaryFenceSourceEvidenceV2::new(v1, held)
                            .map_err(|_| riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)
                    })
                    .await
                    .map_err(|_| ReplicationFailure::Unavailable)?
                    .map_err(ReplicationFailure::Source)?;
                    return Ok(Box::new(FenceItems {
                        evidence: Some(evidence),
                        publications,
                        expires,
                        _permit: permit,
                    }) as Box<dyn ReplicationItemSource>);
                }
                // An acknowledging phase's points are counted under the source
                // lineage of the pin it opened on, read once here rather than on
                // every acknowledgement (`ADR-0413` Amendment 1 decision 1). After
                // an epoch step that lineage is no longer the store's, so no
                // point counted under it is released; the stream then ends.
                let acknowledging = matches!(
                    request.phase,
                    riffdb_service::ReplicationPhase::Follower { .. }
                        | riffdb_service::ReplicationPhase::Attach { .. }
                );
                // A tail or follower open of another incarnation is answered
                // from the designee's own retained state (ADR-0410 Amendment 5
                // decision 2). Only a control plane designates a `Fork`
                // designee: a primary promoted without one answers every other
                // incarnation `FOREIGN_LINEAGE` (CPC-029, ADR-0410 decision 13).
                let answerable = crate::control_plane_host::hosted()
                    && matches!(
                        request.phase,
                        riffdb_service::ReplicationPhase::Tail
                            | riffdb_service::ReplicationPhase::Follower { .. }
                    );
                let anchor_pin = answerable.then(|| pin.clone());
                let opened = bounded_read(Arc::clone(&permit), move || {
                    let cursor = ChangelogFrameCursorV3::open(pin.as_ref(), handshake)?;
                    let received_under = if acknowledging {
                        Some(
                            pin.changelog_receipts_v3(lineage, after)
                                .map(|receipts| receipts.history().lineage())
                                .map_err(riffdb_errors::ReplicationStreamErrorV3::from)?,
                        )
                    } else {
                        None
                    };
                    Ok::<_, riffdb_errors::ReplicationStreamErrorV3>((cursor, received_under))
                })
                .await
                .map_err(|_| ReplicationFailure::Unavailable)?;
                let (cursor, received_under) = match (opened, anchor_pin) {
                    (Ok(opened), _) => opened,
                    // ADR-0410 Amendment 5 decision 2: a receiver on the
                    // predecessor lineage this history's minting fact names is
                    // sent the `Fork` anchor alone exactly at that fact's tail,
                    // with no acknowledgement half, and is answered
                    // `BEHIND_FORK_ANCHOR` below it; any other incarnation is
                    // `FOREIGN_LINEAGE`. Nothing is written, and the answer comes
                    // before any hold check. A snapshot that cannot answer yet,
                    // or that a ready designee has not yet published at its
                    // designated epoch, answers `UNAVAILABLE`.
                    //
                    // A history that starts at a lossless switchover anchor
                    // answers an open of its own incarnation below its epoch the
                    // same way (ADR-0387 Amendment 2 item 6, ADR-0410 decision
                    // 2): the anchor alone exactly at the former primary's
                    // `S_handoff`, behind it below that sequence, and diverged
                    // past it, since the former primary admits no frame at its
                    // epoch after the hand-off. Any other stale-epoch open keeps
                    // its refusal.
                    (
                        Err(
                            error @ (riffdb_errors::ReplicationStreamErrorV3::ForeignLineage
                            | riffdb_errors::ReplicationStreamErrorV3::StaleEpoch),
                        ),
                        Some(pin),
                    ) => {
                        use riffdb_storage_api::ForkOpenAnswerV3 as Answer;
                        let (published, answer) = bounded_read(Arc::clone(&permit), move || {
                            pin.fork_answer_v3(lineage, after)
                        })
                        .await
                        .map_err(|_| ReplicationFailure::Unavailable)?
                        .map_err(|_| ReplicationFailure::Unavailable)?;
                        if matches!(answer, Answer::NotAnchored) {
                            return Err(ReplicationFailure::Source(error));
                        }
                        #[cfg(feature = "test-fixtures")]
                        crate::control_plane_host::fixture::observe(&format!(
                            "fork-answer\t{}",
                            match &answer {
                                Answer::Anchor(_) => "anchor",
                                Answer::BehindAnchor => "behind",
                                Answer::PastForkPoint { .. } => "past",
                                Answer::Diverged => "diverged",
                                Answer::Foreign => "foreign",
                                Answer::Unreadable => "unreadable",
                                Answer::NotAnchored => "not-anchored",
                            }
                        ));
                        if ready_at.is_some_and(|epoch| published.leadership_epoch() != epoch) {
                            return Err(ReplicationFailure::Unavailable);
                        }
                        // A test's foreign answer to every such open.
                        #[cfg(feature = "test-fixtures")]
                        let answer = if crate::control_plane_host::fixture::fork_answers_foreign() {
                            Answer::Foreign
                        } else {
                            answer
                        };
                        return match answer {
                            Answer::Anchor(anchor) => fork_anchor_items(
                                (published, anchor),
                                publications,
                                expires,
                                permit,
                            ),
                            Answer::BehindAnchor => Err(ReplicationFailure::BehindForkAnchor),
                            // ADR-0410 Amendment 8 decisions 2 to 4: after the
                            // member binding and the quorum check, the receipt is
                            // committed and only then is the open answered
                            // `TRUNCATE_SUFFIX`; anything else past the fork point
                            // is `HISTORY_DIVERGED`.
                            Answer::PastForkPoint {
                                predecessor,
                                fork_point,
                            } => Err(self
                                .past_fork_point(
                                    &request.phase,
                                    lineage,
                                    after,
                                    predecessor,
                                    fork_point,
                                )
                                .await),
                            Answer::Diverged => Err(ReplicationFailure::HistoryDiverged),
                            Answer::Foreign => Err(ReplicationFailure::Source(
                                riffdb_errors::ReplicationStreamErrorV3::ForeignLineage,
                            )),
                            Answer::Unreadable => Err(ReplicationFailure::Unavailable),
                            Answer::NotAnchored => Err(ReplicationFailure::Source(error)),
                        };
                    }
                    (Err(riffdb_errors::ReplicationStreamErrorV3::InvalidPosition), _)
                        if self.cutover_quorum.as_ref().is_some_and(|quorum| {
                            quorum.is_announced_held_cutover_point(after)
                        }) =>
                    {
                        return Err(ReplicationFailure::Unavailable);
                    }
                    (Err(error), _) => return Err(ReplicationFailure::Source(error)),
                };
                let mut acknowledged_hold = None;
                let mut opening = None;
                if let riffdb_service::ReplicationPhase::Follower { hold_id } = request.phase {
                    let id = riffdb_storage_api::ReplicationSourceHoldIdV1::new(hold_id)
                        .ok_or_else(invalid)?;
                    // ADR-0416 decision 2: only read-only checks precede the
                    // stream. The open's point is the stream's first pending
                    // acknowledgement, applied while frames flow; its cutover
                    // reports are recorded when it is applied.
                    // The check runs under this stream's own permit, never a
                    // job permit that paced acknowledgement turns hold.
                    bounded_read(
                        Arc::clone(&permit),
                        self.bootstrap.follower_open_check(id, lineage, after),
                    )
                    .await
                    .map_err(|_| ReplicationFailure::Unavailable)?
                    .map_err(bootstrap::storage_failure)?;
                    acknowledged_hold = Some(id);
                    opening = Some(OpeningAcknowledgement {
                        point: after,
                        reports: request.cutover_reports,
                        opened: self
                            .cutover_quorum
                            .as_ref()
                            .map(|quorum| quorum.stamp_open()),
                    });
                }
                if let riffdb_service::ReplicationPhase::Attach { manifest } = &request.phase {
                    let manifest =
                        riffdb_storage_api::ReplicationBootstrapManifestV1::decode(manifest)
                            .map_err(|_| invalid())?;
                    // The receiver attaches at its durable tail: the manifest's
                    // fence, or a later point of this history the fence leads
                    // to, reached by tailing across an epoch step while its vote
                    // fenced the fence's epoch (ADR-0403 decision 6). The cursor
                    // above has placed `after` on the published history; the
                    // attachment refuses a point before the fence.
                    let fence = manifest.fence().history();
                    if !fence.lineage().continues_into(lineage)
                        || !(after.sequence() > fence.tail().sequence() || after == fence.tail())
                    {
                        return Err(invalid());
                    }
                    self.bootstrap
                        .attach_at(manifest, lineage, after)
                        .await
                        .map_err(bootstrap::storage_failure)?;
                    acknowledged_hold = Some(manifest.fence().hold_id());
                }
                // ADR-0413 decision 2: an acknowledging phase carries later
                // acknowledgements for the hold and lineage it opened with.
                let acknowledgements = acknowledged_hold.map(|hold| PublishedAcknowledgements {
                    jobs: self.bootstrap.clone(),
                    hold,
                    lineage,
                    request: request.clone(),
                    publications: publications.clone(),
                    cutover_quorum: self.cutover_quorum.clone(),
                    hold_rows: Arc::clone(&self.hold_rows),
                    permit: Arc::clone(&permit),
                    pending: opening.as_ref().map(|opening| opening.point),
                    opening,
                    received_under,
                    #[cfg(test)]
                    gate: None,
                });
                let is_follower_stream = matches!(
                    request.phase,
                    riffdb_service::ReplicationPhase::Follower { .. }
                );
                let initial_prepared = request.cutover_reports.prepared;
                // ADR-0380 decisions 10 & 14: when a silent-at-`C` follower opens
                // at `after == C` naming its prepared attempt on a primary whose
                // authoritative history already holds `C` (and which is not itself
                // under a new-epoch unheld-`C` hold), answer with `CutoverHeld` so
                // the follower deletes its marker, publishes reads, and acknowledges `C`.
                let initial_held = if is_follower_stream
                    && self
                        .cutover_quorum
                        .as_ref()
                        .is_none_or(|quorum| !quorum.is_unheld_cutover_active())
                {
                    initial_prepared.filter(|attempt| {
                        request.after_sequence == attempt.cutover_sequence.get()
                            && request.after_hash == attempt.cutover_history_hash
                    })
                } else {
                    None
                };
                Ok(Box::new(PublishedFrames {
                    publications,
                    cursor: Some(cursor),
                    read: None,
                    pending: FrameBatch::default(),
                    expires,
                    idle_limit: IDLE_LIMIT,
                    acknowledgements,
                    proposed_frame: is_follower_stream
                        .then(|| {
                            self.cutover_quorum
                                .as_ref()
                                .map(|quorum| quorum.subscribe_proposed_frame())
                        })
                        .flatten(),
                    proposed_sent: initial_prepared,
                    initial_held,
                    held: self
                        .cutover_quorum
                        .as_ref()
                        .map(|quorum| quorum.subscribe_held()),
                    held_stream: self
                        .cutover_quorum
                        .as_ref()
                        .map(|quorum| quorum.track_held_stream()),
                    held_sent: false,
                    permit,
                }) as Box<dyn ReplicationItemSource>)
            },
        ))
    }
}

impl PublishedReplicationSource {
    /// A ready `Fork` designee's answer to an open of its predecessor
    /// lineage past the fork point (ADR-0410 Amendment 8 decisions 2 to 4).
    /// Only a follower open naming a member's registration hold, which the
    /// transport bound to that member, whose epochs from T's through its own
    /// were all designated under quorum, is answered `TRUNCATE_SUFFIX`, and
    /// only after the coordinator committed the receipt, or found it already
    /// committed: its range is T + 1 through the open's own point, with T's
    /// hash first and the open's last. Every other is `HISTORY_DIVERGED`. A
    /// receipt whose commit fails or is unknown answers `UNAVAILABLE`, and
    /// the next open finds it.
    async fn past_fork_point(
        &self,
        phase: &riffdb_service::ReplicationPhase,
        lineage: ChangelogLineageV3,
        after: ChangelogHistoryPointV3,
        predecessor: ChangelogLineageV3,
        fork_point: ChangelogHistoryPointV3,
    ) -> ReplicationFailure {
        let diverged = ReplicationFailure::HistoryDiverged;
        let riffdb_service::ReplicationPhase::Follower { hold_id } = phase else {
            return diverged;
        };
        let Some(hold) = riffdb_storage_api::ReplicationSourceHoldIdV1::new(*hold_id) else {
            return diverged;
        };
        // Decision 10.3: an open the quorum check refuses is covered only by
        // an outstanding accepted-loss permission, which the receipt's own
        // transaction checks and consumes; its receipt records the loss.
        let Some((node, quorum)) = crate::control_plane_host::suffix_member(
            hold,
            predecessor.leadership_epoch(),
            lineage.leadership_epoch(),
        ) else {
            return diverged;
        };
        let (Some(node), Some(incarnation)) = (
            std::num::NonZeroU64::new(node.get()),
            std::num::NonZeroU64::new(predecessor.history_incarnation()),
        ) else {
            return diverged;
        };
        let Ok(discard) = riffdb_storage_api::StoredSuffixDiscardV1::new(
            node,
            incarnation,
            lineage.leadership_epoch(),
            fork_point,
            after,
            !quorum,
        ) else {
            return diverged;
        };
        let Some(coordinator) = self.bootstrap.coordinator().cloned() else {
            return ReplicationFailure::Unavailable;
        };
        let committed = async {
            coordinator
                .reserve_capacity()
                .await
                .ok()?
                .submit_suffix_discard(riffdb_commit::ControlSuffixDiscardIntent::new(
                    hold, discard,
                ))
                .ok()?
                .completion()
                .await
                .ok()
        }
        .await;
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::observe(&format!(
            "suffix-receipt\t{}",
            match &committed {
                Some(riffdb_storage_api::SuffixDiscardOutcomeV1::Committed(_)) => "committed",
                Some(riffdb_storage_api::SuffixDiscardOutcomeV1::Found(_)) => "found",
                Some(riffdb_storage_api::SuffixDiscardOutcomeV1::Refused(_)) => "refused",
                None => "unavailable",
            }
        ));
        #[cfg(feature = "test-fixtures")]
        if discard.accepted_loss()
            && matches!(
                committed,
                Some(riffdb_storage_api::SuffixDiscardOutcomeV1::Committed(_))
            )
        {
            crate::control_plane_host::fixture::rebootstrap_edge("receipt");
        }
        match committed {
            Some(
                riffdb_storage_api::SuffixDiscardOutcomeV1::Committed(_)
                | riffdb_storage_api::SuffixDiscardOutcomeV1::Found(_),
            ) => ReplicationFailure::TruncateSuffix,
            // No permission covers it: nothing was written.
            Some(riffdb_storage_api::SuffixDiscardOutcomeV1::Refused(
                riffdb_storage_api::ControlRegistrationRefusalV1::NotPermitted,
            )) => diverged,
            Some(riffdb_storage_api::SuffixDiscardOutcomeV1::Refused(_)) | None => {
                ReplicationFailure::Unavailable
            }
        }
    }
}

/// The one frame of a `Fork` anchor crossing: the anchor receipt alone, under
/// this history's lineage. The stream ends after it; the receiver installs
/// the anchor and reopens in the new incarnation.
fn fork_anchor_items(
    (lineage, receipt): (
        riffdb_storage_api::ChangelogLineageV3,
        riffdb_storage_api::AuthoritativeTransactionV3,
    ),
    publications: ReplicationPublishedSnapshots,
    expires: riffdb_commit::seam_ports::SeamInstant,
    permit: Arc<OwnedSemaphorePermit>,
) -> Result<Box<dyn ReplicationItemSource>, ReplicationFailure> {
    let corrupt =
        || ReplicationFailure::Source(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory);
    let binding = riffdb_storage_api::ChangelogFrameBindingV3::new(
        lineage.database_id(),
        lineage.history_incarnation(),
        lineage.leadership_epoch().get(),
        lineage.catalog_digest(),
        [0; 32],
    )
    .map_err(|_| corrupt())?;
    let frame = riffdb_storage_api::ChangelogFrameV3::new(binding, vec![receipt])
        .and_then(|frame| frame.encode())
        .map_err(|_| corrupt())?;
    Ok(Box::new(ForkAnchorItems {
        frame: Some(frame),
        publications,
        expires,
        _permit: permit,
    }))
}

struct ForkAnchorItems {
    frame: Option<Vec<u8>>,
    publications: ReplicationPublishedSnapshots,
    expires: riffdb_commit::seam_ports::SeamInstant,
    _permit: Arc<OwnedSemaphorePermit>,
}
impl ReplicationItemSource for ForkAnchorItems {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        // An anchor sent alone carries no acknowledgement half (ADR-0410
        // Amendment 5 decision 2).
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<riffdb_service::ReplicationItem>> {
        Box::pin(async move {
            let Some(frame) = self.frame.take() else {
                return Ok(None);
            };
            if riffdb_commit::seam_ports::now() >= self.expires {
                return Err(ReplicationFailure::Unavailable);
            }
            self.publications
                .latest()
                .map_err(ReplicationFailure::Source)?
                .ok_or(ReplicationFailure::Unavailable)?;
            Ok(Some(riffdb_service::ReplicationItem::Frame(frame.into())))
        })
    }
}

struct FenceItems {
    evidence: Option<PrimaryFenceSourceEvidenceV2>,
    publications: ReplicationPublishedSnapshots,
    expires: riffdb_commit::seam_ports::SeamInstant,
    _permit: Arc<OwnedSemaphorePermit>,
}
impl ReplicationItemSource for FenceItems {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        // No acknowledgement half: this stream never carries one.
        None
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<riffdb_service::ReplicationItem>> {
        Box::pin(async move {
            let Some(evidence) = self.evidence.take() else {
                return Ok(None);
            };
            if riffdb_commit::seam_ports::now() >= self.expires {
                return Err(ReplicationFailure::Unavailable);
            }
            self.publications
                .latest()
                .map_err(ReplicationFailure::Source)?
                .ok_or(ReplicationFailure::Unavailable)?;
            Ok(Some(riffdb_service::ReplicationItem::FenceEvidence(
                Box::new(evidence),
            )))
        })
    }
}

struct PublishedFrames {
    publications: ReplicationPublishedSnapshots,
    /// The cursor, absent only while `read` holds it.
    cursor: Option<ChangelogFrameCursorV3>,
    /// A bounded storage read in flight, holding the cursor. It is kept
    /// across a dropped `next_item` poll, so the next poll resumes it and no
    /// frame is lost or reordered (the trait's cancel-safety contract).
    read: Option<riffdb_commit::seam_ports::SeamJoinHandle<(ChangelogFrameCursorV3, CursorRead)>>,
    pending: FrameBatch,
    expires: riffdb_commit::seam_ports::SeamInstant,
    idle_limit: Duration,
    acknowledgements: Option<PublishedAcknowledgements>,
    /// The composed proposed `C` frame while the primary is `Proposed`
    /// (`ADR-0380` decision 8): shipped once after `P` on caught-up follower
    /// streams and cleared on withdrawal or `Activating`.
    proposed_frame:
        Option<tokio::sync::watch::Receiver<Option<crate::cutover_quorum::ProposedCutoverFrame>>>,
    proposed_sent: Option<riffdb_service::CutoverAttemptV1>,
    /// Immediate held notice for a silent-at-`C` follower reconnecting to a
    /// successor primary that already knows `C` is held.
    initial_held: Option<riffdb_service::CutoverAttemptV1>,
    /// The held notice (`ADR-0380` decision 10): once announced the stream
    /// sends it, ships no further frame and ends.
    held: Option<tokio::sync::watch::Receiver<Option<riffdb_service::CutoverAttemptV1>>>,
    /// Counted open until the stream ends, so the swap waits for the notice
    /// to be handed to the transport.
    #[expect(dead_code, reason = "RAII guard: dropping it ends the stream's count")]
    held_stream: Option<crate::cutover_quorum::HeldStreamGuard>,
    held_sent: bool,
    permit: Arc<OwnedSemaphorePermit>,
}

impl PublishedFrames {
    fn held_notice(&mut self) -> Option<riffdb_service::CutoverAttemptV1> {
        if self.held_sent {
            return None;
        }
        if let Some(held) = self.initial_held.take() {
            self.held_sent = true;
            return Some(held);
        }
        let held = (*self.held.as_mut()?.borrow_and_update())?;
        self.held_sent = true;
        Some(held)
    }

    /// Takes the proposed `C` frame once when this caught-up follower stream's
    /// cursor is at `P` and `C` has not been sent for this attempt yet
    /// (`ADR-0380` decision 8).
    fn take_proposed_frame(&mut self) -> Option<riffdb_service::ReplicationFrame> {
        if self.held_sent {
            return None;
        }
        let cursor_pos = self.cursor.as_ref()?.position();
        let receiver = self.proposed_frame.as_mut()?;
        let proposed = receiver.borrow_and_update().clone()?;
        if proposed.binding.predecessor != cursor_pos
            || self.proposed_sent == Some(proposed.binding.attempt)
        {
            return None;
        }
        self.proposed_sent = Some(proposed.binding.attempt);
        // Proposed `C` is not yet committed on the primary store, so
        // `source_head` stays `None` (followers recognize a proposed cutover
        // frame by `source_head.is_none()` and trial-apply + write a marker
        // rather than committing `C`).
        Some(riffdb_service::ReplicationFrame::new(
            proposed.frame_bytes,
            None,
        ))
    }
}

/// The acknowledgement an acknowledging `Follower` open carries: its point and
/// the cutover reports that ride only on an open (`ADR-0380` decision 2).
struct OpeningAcknowledgement {
    point: ChangelogHistoryPointV3,
    reports: riffdb_service::CutoverStreamReportsV1,
    /// When the open arrived, so a slow earlier open never replaces a later
    /// open's reports.
    opened: Option<crate::cutover_quorum::OpenStamp>,
}

/// One acknowledging stream's half (ADR-0413 decision 2). Each acknowledgement
/// takes the path an acknowledging open takes: the open's handshake checks of
/// the point against the current publication (the typed foreign-lineage,
/// stale-epoch, pruned and invalid-position refusals), then
/// `acknowledge_follower` with ADR-0296's proof and pacing, or, while a
/// cutover proposal is frozen, the read-only validation against the stored
/// hold (`ADR-0380` decisions 5 and 8). It shares the stream's capacity permit
/// and can name no other hold or lineage. A `Follower` open's own point is
/// its first pending acknowledgement (`ADR-0416` decision 2): frames flow
/// while it is applied.
struct PublishedAcknowledgements {
    jobs: Arc<BootstrapSourceJobs>,
    hold: riffdb_storage_api::ReplicationSourceHoldIdV1,
    lineage: ChangelogLineageV3,
    request: ReplicationRequest,
    publications: ReplicationPublishedSnapshots,
    cutover_quorum: Option<Arc<crate::cutover_quorum::CutoverQuorum>>,
    hold_rows: Arc<crate::cutover_quorum::HoldRowGate>,
    permit: Arc<OwnedSemaphorePermit>,
    /// The open's point, until the transport takes it as the first pending
    /// acknowledgement.
    pending: Option<ChangelogHistoryPointV3>,
    /// The open's acknowledgement, until the first acknowledgement applied
    /// on the stream records its cutover reports.
    opening: Option<OpeningAcknowledgement>,
    /// The source lineage the stream opened on, which its points are
    /// counted under; read at each acknowledgement when absent.
    received_under: Option<ChangelogLineageV3>,
    /// Parks each acknowledgement after its handshake read, for tests.
    #[cfg(test)]
    gate: Option<Arc<AcknowledgementGate>>,
}

/// A test's hold on an acknowledgement task: it signals `reached` after the
/// handshake read and waits for `release`.
#[cfg(test)]
#[derive(Default)]
struct AcknowledgementGate {
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl riffdb_service::ReplicationAcknowledgementSink for PublishedAcknowledgements {
    fn take_pending(&mut self) -> Option<ChangelogHistoryPointV3> {
        self.pending.take()
    }

    fn acknowledge(&mut self, point: ChangelogHistoryPointV3) -> ReplicationFuture<'_, ()> {
        let request = self.request.clone();
        let lineage = self.lineage;
        let hold = self.hold;
        let mut publications = self.publications.clone();
        let permit = Arc::clone(&self.permit);
        let jobs = Arc::clone(&self.jobs);
        let cutover_quorum = self.cutover_quorum.clone();
        let hold_rows = Arc::clone(&self.hold_rows);
        let opening = self.opening.take();
        let cached = self.received_under;
        #[cfg(test)]
        let gate = self.gate.clone();
        // The acknowledgement runs to its end in its own task, even if the
        // stream ends meanwhile: the open's cutover reports are recorded
        // exactly when its acknowledgement is applied. The task keeps the
        // stream's capacity permit until it ends, so detached tasks stay
        // within the stream limit.
        let applied = riffdb_commit::seam_ports::spawn(async move {
            // Bound in this order, the jobs drop before the permit on every
            // return, so a held permit covers every holder of the jobs.
            let permit = permit;
            let jobs = jobs;
            let handshake = bootstrap::handshake(&request, lineage, point)?;
            let pin = publications
                .latest()
                .map_err(ReplicationFailure::Source)?
                .ok_or(ReplicationFailure::Unavailable)?;
            // The open's handshake and exact cursor open on the current
            // publication prove the point is on the published history; the
            // lineage it is counted under is the source's, at its epoch.
            // `ADR-0413` Amendment 1 decision 1: an attached hold's point is
            // counted after these read-only checks alone. No writer turn,
            // checkpoint or hold write is in this path.
            // Fuse both read-only storage checks into one blocking-pool hop
            // unless a test gate explicitly pauses between them.
            let (received_under, attached) = {
                #[cfg(test)]
                let has_gate = gate.is_some();
                #[cfg(not(test))]
                let has_gate = false;
                if has_gate {
                    let received_under = bounded_read(Arc::clone(&permit), move || {
                        ChangelogFrameCursorV3::open(pin.as_ref(), handshake)?;
                        match cached {
                            Some(lineage) => Ok(lineage),
                            None => pin
                                .changelog_receipts_v3(lineage, point)
                                .map(|cursor| cursor.history().lineage())
                                .map_err(riffdb_errors::ReplicationStreamErrorV3::from),
                        }
                    })
                    .await
                    .map_err(|_| ReplicationFailure::Unavailable)?
                    .map_err(ReplicationFailure::Source)?;
                    #[cfg(test)]
                    if let Some(gate) = gate {
                        gate.reached.notify_one();
                        gate.release.notified().await;
                    }
                    let attached = bounded_read(
                        Arc::clone(&permit),
                        jobs.follower_open_check(hold, lineage, point),
                    )
                    .await
                    .map_err(|_| ReplicationFailure::Unavailable)?;
                    (received_under, attached)
                } else {
                    let check_open = jobs.follower_open_check(hold, lineage, point);
                    let (received_under, attached) = bounded_read(Arc::clone(&permit), move || {
                        ChangelogFrameCursorV3::open(pin.as_ref(), handshake)?;
                        let received_under = match cached {
                            Some(lineage) => lineage,
                            None => pin
                                .changelog_receipts_v3(lineage, point)
                                .map(|cursor| cursor.history().lineage())
                                .map_err(riffdb_errors::ReplicationStreamErrorV3::from)?,
                        };
                        Ok::<_, riffdb_errors::ReplicationStreamErrorV3>((
                            received_under,
                            check_open(),
                        ))
                    })
                    .await
                    .map_err(|_| ReplicationFailure::Unavailable)?
                    .map_err(ReplicationFailure::Source)?;
                    (received_under, attached)
                }
            };
            let frozen = hold_rows.frozen();
            match attached {
                Ok(true) => {
                    if jobs
                        .acknowledged_points()
                        .record(hold, received_under, point)
                    {
                        jobs.notify_counted_acknowledgement();
                    }
                    request_hold_advance(
                        &jobs,
                        hold,
                        lineage,
                        point,
                        &publications,
                        &hold_rows,
                        &permit,
                    )
                    .await;
                }
                // A registration this acknowledgement attaches: attaching is
                // a registration write, applied as before; then it counts.
                Ok(false) => {
                    acknowledge_or_validate(
                        &hold_rows,
                        &jobs,
                        hold,
                        lineage,
                        point,
                        &publications,
                        &permit,
                    )
                    .await?;
                    if jobs
                        .acknowledged_points()
                        .record(hold, received_under, point)
                    {
                        jobs.notify_counted_acknowledgement();
                    }
                }
                // Under the freeze anything but an attached hold stays
                // retryable, as before the stream served the open first.
                Err(
                    riffdb_storage_api::ChangelogCursorErrorV3::InvalidPosition
                    | riffdb_storage_api::ChangelogCursorErrorV3::StaleEpoch
                    | riffdb_storage_api::ChangelogCursorErrorV3::ForeignLineage,
                ) if frozen => return Err(ReplicationFailure::Unavailable),
                Err(error) => return Err(bootstrap::storage_failure(error)),
            }
            if let Some(quorum) = &cutover_quorum {
                match opening {
                    // Only a registered follower's acknowledged open
                    // reports, under the stream's epoch (`ADR-0380`
                    // decisions 1 and 2), once its acknowledgement applied.
                    Some(opening) => quorum.record_opened_now(
                        opening.opened.unwrap_or_else(|| quorum.stamp_open()),
                        *hold.as_bytes(),
                        request.leadership_epoch,
                        point,
                        opening.reports,
                    ),
                    // The acknowledged position and liveness of the hold's
                    // latest open report; its cutover reports are the
                    // open's.
                    None => quorum.renew_now(*hold.as_bytes(), request.leadership_epoch, point),
                }
            }
            #[cfg(feature = "test-fixtures")]
            fixture_acknowledgement_linger().await;
            // The jobs go before the stream's permit does: once the graph's
            // close holds every permit, no acknowledgement holds the jobs.
            drop(jobs);
            drop(permit);
            Ok(())
        });
        Box::pin(async move { applied.await.map_err(|_| ReplicationFailure::Unavailable)? })
    }
}

/// The outcome of one bounded read on a stream's cursor.
enum CursorRead {
    /// The cursor moved to a newer published snapshot.
    Advanced(Result<(), riffdb_errors::ReplicationStreamErrorV3>),
    /// The next prefetched frames after the cursor.
    Frames(Result<FrameBatch, riffdb_errors::ReplicationStreamErrorV3>),
}

impl PublishedFrames {
    /// Starts one bounded read that takes the cursor and returns it with the
    /// outcome. The read is not awaited here.
    fn start_read(
        &mut self,
        read: impl FnOnce(&mut ChangelogFrameCursorV3) -> CursorRead + Send + 'static,
    ) -> Result<(), ReplicationFailure> {
        let mut cursor = self.cursor.take().ok_or(ReplicationFailure::Unavailable)?;
        let permit = Arc::clone(&self.permit);
        self.read = Some(riffdb_commit::seam_ports::spawn_blocking(move || {
            let outcome = read(&mut cursor);
            // Cancellation of the async waiter cannot free capacity while this
            // non-cancellable bounded storage read still runs.
            drop(permit);
            (cursor, outcome)
        }));
        Ok(())
    }

    /// Awaits the read in flight, if any, and puts its cursor back.
    /// Cancel-safe: dropped while waiting, the read stays in place.
    async fn finish_read(&mut self) -> Result<Option<CursorRead>, ReplicationFailure> {
        let Some(read) = self.read.as_mut() else {
            return Ok(None);
        };
        let joined = read.await;
        self.read = None;
        let (cursor, outcome) = joined.map_err(|_| ReplicationFailure::Unavailable)?;
        self.cursor = Some(cursor);
        Ok(Some(outcome))
    }

    fn advance(
        &mut self,
        pin: Arc<dyn riffdb_storage_api::PublishedDurableSnapshot>,
    ) -> Result<(), ReplicationFailure> {
        self.start_read(move |cursor| CursorRead::Advanced(cursor.advance_snapshot(pin.as_ref())))
    }

    /// Advances the cursor to `pin` and reads the next coalesced batch in one
    /// bounded blocking read, avoiding a second blocking-pool round-trip on
    /// every new primary commit.
    fn advance_and_read(
        &mut self,
        pin: Arc<dyn riffdb_storage_api::PublishedDurableSnapshot>,
    ) -> Result<(), ReplicationFailure> {
        self.start_read(move |cursor| {
            CursorRead::Frames((|| {
                cursor.advance_snapshot(pin.as_ref())?;
                let head = cursor.published_head()?;
                let observation = riffdb_service::ReplicationSourceHead::new(
                    head.sequence().get(),
                    head.frontier(),
                )
                .ok_or(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)?;
                Ok(read_frame_batch(|| {
                    cursor.next_coalesced_frame().map(|frame| {
                        frame.map(|frame| {
                            riffdb_service::ReplicationFrame::new(
                                frame.into_bytes(),
                                Some(observation),
                            )
                        })
                    })
                }))
            })())
        })
    }
}

impl ReplicationItemSource for PublishedFrames {
    fn take_acknowledgements(
        &mut self,
    ) -> Option<Box<dyn riffdb_service::ReplicationAcknowledgementSink>> {
        self.acknowledgements
            .take()
            .map(|half| Box::new(half) as Box<dyn riffdb_service::ReplicationAcknowledgementSink>)
    }

    fn next_item(&mut self) -> ReplicationFuture<'_, Option<riffdb_service::ReplicationItem>> {
        // Cancel-safe: every await is either the stored read, which a
        // dropped poll leaves in place for the next, or a publication wait
        // that consumes nothing.
        Box::pin(async move {
            loop {
                if let Some(held) = self.held_notice() {
                    return Ok(Some(riffdb_service::ReplicationItem::CutoverHeld(held)));
                }
                if self.held_sent {
                    return Ok(None);
                }
                match self.finish_read().await? {
                    Some(CursorRead::Advanced(result)) => {
                        result.map_err(ReplicationFailure::Source)?;
                    }
                    Some(CursorRead::Frames(batch)) => {
                        self.pending = batch.map_err(ReplicationFailure::Source)?;
                        if let Some(frame) = self.pending.frames.pop_front() {
                            return Ok(Some(riffdb_service::ReplicationItem::Frame(frame)));
                        }
                        if let Some(error) = self.pending.failure {
                            return Err(ReplicationFailure::Source(error));
                        }
                        if let Some(frame) = self.take_proposed_frame() {
                            return Ok(Some(riffdb_service::ReplicationItem::Frame(frame)));
                        }
                        let deadline = self
                            .expires
                            .min(riffdb_commit::seam_ports::now() + self.idle_limit);
                        let held = self.held.as_mut();
                        let proposed = self.proposed_frame.as_mut();
                        let publications = &mut self.publications;
                        enum WaitWake {
                            Pin(
                                Result<
                                    Arc<dyn riffdb_storage_api::PublishedDurableSnapshot>,
                                    riffdb_errors::ReplicationStreamErrorV3,
                                >,
                            ),
                            HeldChanged(bool),
                            ProposedChanged(bool),
                        }
                        let changed = async move {
                            match (held, proposed) {
                                (Some(held), Some(proposed)) => tokio::select! {
                                    biased;
                                    pin = publications.changed() => WaitWake::Pin(pin),
                                    notice = held.changed() => WaitWake::HeldChanged(notice.is_err()),
                                    prop = proposed.changed() => WaitWake::ProposedChanged(prop.is_err()),
                                },
                                (Some(held), None) => tokio::select! {
                                    biased;
                                    pin = publications.changed() => WaitWake::Pin(pin),
                                    notice = held.changed() => WaitWake::HeldChanged(notice.is_err()),
                                },
                                (None, Some(proposed)) => tokio::select! {
                                    biased;
                                    pin = publications.changed() => WaitWake::Pin(pin),
                                    prop = proposed.changed() => WaitWake::ProposedChanged(prop.is_err()),
                                },
                                (None, None) => WaitWake::Pin(publications.changed().await),
                            }
                        };
                        let pin = match riffdb_commit::seam_ports::timeout_at(deadline, changed)
                            .await
                        {
                            Ok(WaitWake::HeldChanged(false)) => continue,
                            Ok(WaitWake::HeldChanged(true)) => {
                                self.held = None;
                                continue;
                            }
                            Ok(WaitWake::ProposedChanged(false)) => {
                                if let Some(frame) = self.take_proposed_frame() {
                                    return Ok(Some(riffdb_service::ReplicationItem::Frame(frame)));
                                }
                                continue;
                            }
                            Ok(WaitWake::ProposedChanged(true)) => {
                                self.proposed_frame = None;
                                continue;
                            }
                            Ok(WaitWake::Pin(result)) => {
                                result.map_err(ReplicationFailure::Source)?
                            }
                            Err(_) => return Ok(None),
                        };
                        self.advance_and_read(pin)?;
                        continue;
                    }
                    None => {}
                }
                if riffdb_commit::seam_ports::now() >= self.expires {
                    return Ok(None);
                }
                let newer = self
                    .publications
                    .take_newer()
                    .map_err(ReplicationFailure::Source)?;
                if let Some(pin) = newer {
                    // Revalidate changed publication authority before releasing
                    // buffered bytes; an unavailable/changed lineage cannot be
                    // hidden behind the prefetch queue. When no frames are
                    // buffered, advance and read the next batch in one hop.
                    if self.pending.frames.is_empty() && self.pending.failure.is_none() {
                        self.advance_and_read(pin)?;
                    } else {
                        self.advance(pin)?;
                    }
                    continue;
                }
                if let Some(frame) = self.pending.frames.pop_front() {
                    return Ok(Some(riffdb_service::ReplicationItem::Frame(frame)));
                }
                if let Some(error) = self.pending.failure {
                    return Err(ReplicationFailure::Source(error));
                }
                self.start_read(|cursor| {
                    CursorRead::Frames((|| {
                        let head = cursor.published_head()?;
                        let observation = riffdb_service::ReplicationSourceHead::new(
                            head.sequence().get(),
                            head.frontier(),
                        )
                        .ok_or(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)?;
                        Ok(read_frame_batch(|| {
                            cursor.next_coalesced_frame().map(|frame| {
                                frame.map(|frame| {
                                    riffdb_service::ReplicationFrame::new(
                                        frame.into_bytes(),
                                        Some(observation),
                                    )
                                })
                            })
                        }))
                    })())
                })?;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: REP-003, PERF-007
    #[test]
    fn prefetch_bounds_reads_and_preserves_valid_prefix_before_failure() {
        let mut calls = 0;
        let batch = read_frame_batch(|| {
            calls += 1;
            Ok(Some(vec![calls as u8].into()))
        });
        assert_eq!(calls, MAX_PREFETCH_FRAMES);
        assert_eq!(batch.frames.len(), MAX_PREFETCH_FRAMES);
        assert_eq!(
            batch
                .frames
                .iter()
                .map(|frame| frame[0])
                .collect::<Vec<_>>(),
            (1..=64).collect::<Vec<_>>()
        );
        let mut calls = 0;
        let batch = read_frame_batch(|| {
            calls += 1;
            Ok(Some(vec![0; PREFETCH_TARGET_BYTES / 2 + 1].into()))
        });
        assert_eq!(calls, 2);
        assert_eq!(batch.frames.len(), 2);
        let mut calls = 0;
        let batch = read_frame_batch(|| {
            calls += 1;
            if calls == 3 {
                Err(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)
            } else {
                Ok(Some(vec![calls as u8].into()))
            }
        });
        assert_eq!(calls, 3);
        assert_eq!(
            batch
                .frames
                .iter()
                .map(|frame| frame[0])
                .collect::<Vec<_>>(),
            [1, 2]
        );
        assert_eq!(
            batch.failure,
            Some(riffdb_errors::ReplicationStreamErrorV3::CorruptHistory)
        );
    }

    #[tokio::test]
    // req: REP-003, PERF-007
    async fn cancelled_replication_read_keeps_capacity_until_the_storage_read_finishes() {
        let capacity = Arc::new(Semaphore::new(1));
        let permit = Arc::new(Arc::clone(&capacity).try_acquire_owned().unwrap());
        let (started, observing) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::sync_channel(1);
        let waiter = tokio::spawn(bounded_read(permit, move || {
            started.send(()).unwrap();
            blocked.recv().unwrap();
        }));
        observing.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert!(Arc::clone(&capacity).try_acquire_owned().is_err());
        release.send(()).unwrap();
        let _returned_capacity = capacity.acquire_owned().await.unwrap();
    }
}

/// Explored schedules of the counted points (`ADR-0413` Amendment 1
/// decisions 1 and 2): concurrent acknowledgements of one hold, including
/// one received under a later epoch, each applying `merge_point` under the
/// lock. Whatever the order, the counted point is the later epoch's, never
/// moves backwards, and a release reader never sees an earlier epoch's
/// point after the later one.
// req: REP-006, REP-008
#[cfg(all(test, feature = "shuttle"))]
mod point_schedules {
    use super::*;
    use shuttle::sync::{Arc, Mutex};
    use shuttle::thread;

    fn lineage(epoch: u64) -> ChangelogLineageV3 {
        ChangelogLineageV3::new_with_catalog(
            riffdb_types::DatabaseId::from_unix_milliseconds_and_random(10, [7; 10]).unwrap(),
            1,
            LeadershipEpochV1::new(epoch).unwrap(),
            riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap()
    }

    fn point(sequence: u64) -> ChangelogHistoryPointV3 {
        ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(sequence).unwrap(),
            [sequence as u8; 32],
            riffdb_types::DualFrontier::new(None, None),
        )
    }

    #[test]
    fn concurrent_acknowledgements_never_move_a_counted_point_back() {
        shuttle::check_random(
            || {
                let hold = HoldId::new([1; 16]).unwrap();
                let points = Arc::new(Mutex::new(CountedMap::new()));
                let acknowledgements = [(1, 5), (1, 9), (2, 3), (1, 7), (2, 4)];
                let writers = acknowledgements
                    .into_iter()
                    .map(|(epoch, sequence)| {
                        let points = Arc::clone(&points);
                        thread::spawn(move || {
                            let mut points = points.lock().unwrap();
                            merge_point(&mut points, hold, lineage(epoch), point(sequence));
                        })
                    })
                    .collect::<Vec<_>>();
                let reader = {
                    let points = Arc::clone(&points);
                    thread::spawn(move || {
                        let mut seen: Option<(u64, u64)> = None;
                        for _ in 0..4 {
                            let current = points
                                .lock()
                                .unwrap()
                                .get(&hold)
                                .map(|(l, p)| (l.leadership_epoch().get(), p.sequence().get()));
                            if let (Some(before), Some(now)) = (seen, current) {
                                assert!(now >= before, "a counted point moved back");
                            }
                            seen = current.or(seen);
                            thread::yield_now();
                        }
                    })
                };
                for writer in writers {
                    writer.join().unwrap();
                }
                reader.join().unwrap();
                let (lineage, point) = *points.lock().unwrap().get(&hold).unwrap();
                assert_eq!(lineage.leadership_epoch().get(), 2);
                assert_eq!(point.sequence().get(), 4);
            },
            1_000,
        );
    }
}

#[cfg(test)]
#[path = "replication_source_tests.rs"]
mod source_tests;
