//! Archive I/O runs on independent owners of published immutable snapshots.
//! No coordinator, mutation gate, source acknowledgement or application port.
use crate::{config::ConfiguredArchive, replication_publication::ReplicationPublishedSnapshots};
use riffdb_storage_api::{
    ArchiveConsumerErrorV1 as Error, ArchiveConsumerV1, ArchiveFrameSinkV1, ChangelogFrameCursorV3,
    ChangelogFrameV3, ChangelogHistoryPointV3, ChangelogLineageV3, MAX_CHANGELOG_FRAME_BYTES,
    MAX_STAGED_COMMANDS, PublishedDurableSnapshot, ReplicationHandshakeV3,
};
use riffdb_storage_redb::{
    ArchiveFrameSummaryV1, RedbArchiveJobEngineCustodyV1, RedbArchiveOpenError,
    RedbVerifiedArchiveBackup,
};
use riffdb_types::ArchiveNameV1;
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};
use tokio::sync::{Notify, watch};

/// Callback invoked after an archive worker durably confirms a `(frame, manifest)`
/// pair in `RedbArchiveRepository` (ADR-0320).
pub(crate) type ArchiveConfirmedFrameObserver =
    Arc<dyn Fn(&ArchiveNameV1, &ArchiveFrameSummaryV1) + Send + Sync>;

const RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
const COALESCE_IDLE: Duration = Duration::from_millis(10);
const COALESCE_MAX: Duration = Duration::from_millis(80);
const COALESCE_TARGET_COMMANDS: u64 = (MAX_STAGED_COMMANDS - 32) as u64;
const MAINTENANCE_POLL: Duration = Duration::from_millis(10);
const MAINTENANCE_MAX_WAIT: Duration = Duration::from_millis(1500);
const BACKLOG_FRAME_PACE: Duration = Duration::from_millis(6);

fn point_transitions(point: ChangelogHistoryPointV3) -> u64 {
    point.frontier().application().map_or(0, |s| s.get())
        + point.frontier().administration().map_or(0, |s| s.get())
}

fn snapshot_transitions(pin: &dyn PublishedDurableSnapshot) -> Result<u64, Error> {
    let app = pin
        .application_frontier()
        .map_err(|_| Error::ResyncRequired)?
        .map_or(0, |s| s.get());
    let admin = pin
        .administration_frontier()
        .map_err(|_| Error::ResyncRequired)?
        .map_or(0, |s| s.get());
    Ok(app + admin)
}

fn wait_for_extent_maintenance(
    cancellation: &AtomicBool,
    wake: &Notify,
    runtime: &tokio::runtime::Handle,
) -> bool {
    if !riffdb_storage_redb::journal_extent_maintenance_active_v1() {
        return false;
    }
    runtime.block_on(async {
        let deadline = tokio::time::Instant::now() + MAINTENANCE_MAX_WAIT;
        while riffdb_storage_redb::journal_extent_maintenance_active_v1()
            && !cancellation.load(Ordering::Acquire)
        {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let sleep_until = (now + MAINTENANCE_POLL).min(deadline);
            tokio::select! {
                biased;
                _ = wake.notified() => break,
                _ = tokio::time::sleep_until(sleep_until) => {},
            }
        }
    });
    true
}

fn coalesce_publications(
    publications: &mut ReplicationPublishedSnapshots,
    mut latest: Option<Arc<dyn PublishedDurableSnapshot>>,
    archived_transitions: u64,
    cancellation: &AtomicBool,
    wake: &Notify,
    runtime: &tokio::runtime::Handle,
) -> Result<(Option<Arc<dyn PublishedDurableSnapshot>>, bool), Error> {
    runtime.block_on(async {
        let deadline = tokio::time::Instant::now() + COALESCE_MAX;
        loop {
            if cancellation.load(Ordering::Acquire) {
                return Ok((latest, true));
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok((latest, false));
            }
            let sleep_until = (now + COALESCE_IDLE).min(deadline);
            tokio::select! {
                biased;
                _ = wake.notified() => return Ok((latest, true)),
                _ = tokio::time::sleep_until(sleep_until) => {},
            }
            if riffdb_storage_redb::journal_extent_maintenance_active_v1() {
                return Ok((latest, false));
            }
            let Some(newer) = publications
                .take_newer()
                .map_err(|_| Error::ResyncRequired)?
            else {
                return Ok((latest, true));
            };
            let current = snapshot_transitions(newer.as_ref())?;
            latest = Some(newer);
            if current.saturating_sub(archived_transitions) >= COALESCE_TARGET_COMMANDS {
                return Ok((latest, false));
            }
        }
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Status {
    position: Option<ChangelogHistoryPointV3>,
    caught_up: bool,
    failure: Option<Error>,
}

fn open_cursor(
    lineage: ChangelogLineageV3,
    position: ChangelogHistoryPointV3,
    pin: &dyn PublishedDurableSnapshot,
) -> Result<ChangelogFrameCursorV3, Error> {
    let handshake = ReplicationHandshakeV3::new(
        lineage,
        position,
        ChangelogFrameV3::IDENTITY,
        lineage.catalog_digest(),
        MAX_CHANGELOG_FRAME_BYTES as u64,
        MAX_STAGED_COMMANDS as u64,
    )
    .map_err(|_| Error::ResyncRequired)?;
    ChangelogFrameCursorV3::open(pin, handshake).map_err(|_| Error::ResyncRequired)
}

struct Pump<S> {
    consumer: ArchiveConsumerV1<S>,
    cursor: ChangelogFrameCursorV3,
}
impl<S: ArchiveFrameSinkV1> Pump<S> {
    fn open(
        sink: S,
        lineage: ChangelogLineageV3,
        position: ChangelogHistoryPointV3,
        pin: &dyn PublishedDurableSnapshot,
    ) -> Result<Self, Error> {
        let cursor = open_cursor(lineage, position, pin)?;
        // The consumer crosses epoch steps by applying them (ADR-0403
        // decision 6); `lineage` is the archive's applied lineage.
        let mut consumer = ArchiveConsumerV1::new(sink, lineage, position)
            .with_epoch_steps(riffdb_storage_redb::archive_epoch_step_of_receipt_v1);
        consumer.begin_stream()?;
        Ok(Self { consumer, cursor })
    }
    /// Never emits another frame while sink durability remains uncertain.
    fn step(&mut self, pin: Option<&dyn PublishedDurableSnapshot>) -> Result<bool, Error> {
        if self.consumer.has_pending_frame() {
            self.consumer.retry_pending()?;
            return Ok(true);
        }
        if let Some(pin) = pin {
            match self.cursor.advance_snapshot(pin) {
                Ok(()) => {}
                // A stream pinned at one epoch ends at a later epoch step and
                // reopens at the archive's applied lineage, where it receives
                // the step (ADR-0403 decisions 6 and 9). A promotion since
                // re-anchors, so that reopen is refused and stays a resync.
                Err(riffdb_storage_api::ReplicationStreamErrorV3::StaleEpoch) => {
                    self.cursor =
                        open_cursor(self.consumer.lineage(), self.consumer.position(), pin)?;
                    self.consumer.begin_stream()?;
                }
                Err(_) => return Err(Error::ResyncRequired),
            }
        }
        let Some(frame) = self
            .cursor
            .next_coalesced_frame()
            .map_err(|_| Error::ResyncRequired)?
        else {
            return Ok(false);
        };
        self.consumer.append_emitted(frame)?;
        Ok(true)
    }
}

/// Process-local live collector status shared between archive workers and
/// the authenticated health executor (ADR-0406).
#[derive(Clone, Default)]
pub(crate) struct ArchiveWorkersStatus {
    inner: Arc<std::sync::Mutex<RegisteredArchives>>,
}

#[derive(Default)]
struct RegisteredArchives {
    /// At least one archive is configured.
    configured: bool,
    /// A configured collector could not be started.
    unavailable: bool,
    receivers: Vec<watch::Receiver<Status>>,
}

impl ArchiveWorkersStatus {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// The archive health component's status, read live from every
    /// collector on each call: absent with no archive configured, degraded
    /// while any collector records a failure, could not start or has ended
    /// (its thread exited or panicked, closing its status sender), healthy
    /// otherwise. It is never unavailable and carries no detail.
    pub(crate) fn health(&self) -> Option<riffdb_service::HealthComponentStatus> {
        use riffdb_service::HealthComponentStatus;
        // Registration only extends this list, so a poisoned guard still
        // holds a whole value; a panic beside it reports degraded, never a
        // component when nothing is configured.
        let (registered, poisoned) = match self.inner.lock() {
            Ok(registered) => (registered, false),
            Err(poisoned) => (poisoned.into_inner(), true),
        };
        if !registered.configured {
            return None;
        }
        let failed = poisoned
            || registered.unavailable
            || registered.receivers.iter().any(|receiver| {
                receiver.has_changed().is_err() || receiver.borrow().failure.is_some()
            });
        Some(if failed {
            HealthComponentStatus::Degraded
        } else {
            HealthComponentStatus::Healthy
        })
    }
}

struct Worker {
    cancellation: Arc<AtomicBool>,
    wake: Arc<Notify>,
    thread: Option<JoinHandle<()>>,
    status: watch::Receiver<Status>,
}
impl Worker {
    #[cfg(test)]
    fn start(
        archive: ConfiguredArchive,
        backup_root: PathBuf,
        publications: ReplicationPublishedSnapshots,
        engine_custody: RedbArchiveJobEngineCustodyV1,
    ) -> Self {
        Self::start_inner(
            archive,
            backup_root,
            publications,
            engine_custody,
            #[cfg(test)]
            None,
        )
    }
    #[cfg(test)]
    fn start_inner(
        archive: ConfiguredArchive,
        backup_root: PathBuf,
        publications: ReplicationPublishedSnapshots,
        engine_custody: RedbArchiveJobEngineCustodyV1,
        #[cfg(test)] custody_boundary: Option<CustodyTestBoundary>,
    ) -> Self {
        Self::start_with_observer(
            archive,
            backup_root,
            publications,
            engine_custody,
            None,
            #[cfg(test)]
            custody_boundary,
        )
    }

    fn start_with_observer(
        archive: ConfiguredArchive,
        backup_root: PathBuf,
        publications: ReplicationPublishedSnapshots,
        engine_custody: RedbArchiveJobEngineCustodyV1,
        observer: Option<ArchiveConfirmedFrameObserver>,
        #[cfg(test)] custody_boundary: Option<CustodyTestBoundary>,
    ) -> Self {
        let cancellation = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(Notify::new());
        let (status, receiver) = watch::channel(Status {
            position: None,
            caught_up: false,
            failure: None,
        });
        let cancelled = cancellation.clone();
        let notified = wake.clone();
        let runtime = tokio::runtime::Handle::current();
        // Test-only reconstruction of the former thread's missing keepalive.
        #[cfg(test)]
        let engine_custody = if custody_boundary
            .as_ref()
            .is_some_and(|b| b.omit_engine_keepalive)
        {
            drop(engine_custody);
            None
        } else {
            Some(engine_custody)
        };
        let thread = std::thread::Builder::new()
            .name("riffdb-archive".into())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                // Retain the actual Database owner even before the first pin,
                // throughout idle/error handling, until this thread ends.
                #[cfg(test)]
                if let Some(boundary) = &custody_boundary {
                    boundary.before_collect();
                }
                let result = collect(
                    &archive,
                    &backup_root,
                    publications,
                    &cancelled,
                    &notified,
                    &runtime,
                    &status,
                    observer,
                );
                if !cancelled.load(Ordering::Acquire)
                    && let Err(failure) = result
                {
                    // Another release's backup keeps the closed class that
                    // reports the archive degraded (`ADR-0404` Amendment 1
                    // decision 1); the worker stops extending it.
                    let error = match failure {
                        RedbArchiveOpenError::Consumer(error) => error,
                        RedbArchiveOpenError::UnsupportedFormat(_) => Error::UnsupportedFormat,
                    };
                    let mut observed = *status.borrow();
                    observed.failure = Some(error);
                    status.send_replace(observed);
                    #[cfg(feature = "test-fixtures")]
                    probe::observe_failure(archive.name(), error);
                    // Fixed safe class and checked bounded operator name; never a path or payload.
                    crate::operational_logging::emit(match failure {
                        RedbArchiveOpenError::Consumer(error) => {
                            crate::operational_logging::OperationalEvent::ArchiveFailure {
                                name: archive.name(),
                                error,
                            }
                        }
                        RedbArchiveOpenError::UnsupportedFormat(refusal) => {
                            crate::operational_logging::OperationalEvent::ArchiveFormatRefused {
                                name: archive.name(),
                                refusal,
                            }
                        }
                    });
                }
                #[cfg(test)]
                if let Some(boundary) = &custody_boundary {
                    boundary.before_exit();
                }
                // All collect/pump/sink/publication temporaries are already gone.
                drop(engine_custody);
            })
            .ok();
        if thread.is_none() {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::WorkerUnavailable(
                    crate::operational_logging::Component::Replication,
                ),
            );
        }
        Self {
            cancellation,
            wake,
            thread,
            status: receiver,
        }
    }
    fn stop(&self) {
        self.cancellation.store(true, Ordering::Release);
        // One retained permit avoids losing shutdown between a cancellation
        // check and registration of the sole waiting future.
        self.wake.notify_one();
    }
    fn join(mut self) {
        self.stop();
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            // The thread is joined and its pins released even after panic. The
            // uncertain external archive is checked again on the next startup.
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::WorkerUnavailable(
                    crate::operational_logging::Component::Replication,
                ),
            );
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Graph-owned bounded set; every collector is joined before database close.
pub(crate) struct RunningArchiveWorkers {
    workers: Vec<Worker>,
    /// At least one archive is configured.
    configured: bool,
    /// A configured collector could not be started.
    unavailable: bool,
}
impl RunningArchiveWorkers {
    pub(crate) fn start(
        archives: Vec<ConfiguredArchive>,
        backup_root: PathBuf,
        publications: Option<ReplicationPublishedSnapshots>,
        engine_custody: RedbArchiveJobEngineCustodyV1,
    ) -> Self {
        Self::start_with_observer(archives, backup_root, publications, engine_custody, None)
    }

    pub(crate) fn register_status(&self, target: &ArchiveWorkersStatus) {
        let mut registered = target
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        registered.configured |= self.configured;
        registered.unavailable |=
            self.unavailable || self.workers.iter().any(|worker| worker.thread.is_none());
        registered
            .receivers
            .extend(self.workers.iter().map(|worker| worker.status.clone()));
    }

    pub(crate) fn start_with_observer(
        archives: Vec<ConfiguredArchive>,
        backup_root: PathBuf,
        publications: Option<ReplicationPublishedSnapshots>,
        engine_custody: RedbArchiveJobEngineCustodyV1,
        observer: Option<ArchiveConfirmedFrameObserver>,
    ) -> Self {
        let mut workers = Vec::new();
        let configured = !archives.is_empty();
        let mut unavailable = false;
        for archive in archives
            .into_iter()
            .filter(|archive| archive.backup().is_some())
        {
            if let Some(publications) = publications.clone() {
                workers.push(Worker::start_with_observer(
                    archive,
                    backup_root.clone(),
                    publications,
                    engine_custody.clone(),
                    observer.clone(),
                    #[cfg(test)]
                    None,
                ));
            } else {
                unavailable = true;
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::ArchiveUnavailable(
                        archive.name(),
                    ),
                );
            }
        }
        Self {
            workers,
            configured,
            unavailable,
        }
    }
    pub(crate) fn shutdown(&mut self) {
        for worker in &self.workers {
            worker.stop();
        }
        for worker in self.workers.drain(..) {
            worker.join();
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "archive collector loop binds configured archive, backup root, snapshot channel, cancellation, wake, runtime handle, status watch, and optional confirmed-frame observer"
)]
fn collect(
    archive: &ConfiguredArchive,
    backup_root: &Path,
    mut publications: ReplicationPublishedSnapshots,
    cancellation: &AtomicBool,
    wake: &Notify,
    runtime: &tokio::runtime::Handle,
    status: &watch::Sender<Status>,
    observer: Option<ArchiveConfirmedFrameObserver>,
) -> Result<(), RedbArchiveOpenError> {
    if cancellation.load(Ordering::Acquire) {
        return Ok(());
    }
    let (backup, mut sink) = RedbVerifiedArchiveBackup::open_and_open_archive_cancellable(
        &backup_root.join(archive.backup().ok_or(Error::InvalidManifest)?.as_str()),
        archive.path(),
        archive.encryption(),
        cancellation,
    )?;
    // The lineage at the archive's position: the backup's, raised by any
    // epoch step the archive already applied (ADR-0403 decision 9).
    let lineage = sink.applied_lineage();
    if let Some(observer) = observer {
        let archive_name = archive.name().clone();
        sink.set_confirmed_frame_observer(Arc::new(move |summary| {
            observer(&archive_name, summary);
        }));
    }
    let position = sink.position();
    drop(backup);
    let pin = publications
        .latest()
        .map_err(|_| Error::ResyncRequired)?
        .ok_or(Error::ResyncRequired)?;
    let mut pump = Pump::open(sink, lineage, position, pin.as_ref())?;
    drop(pin);
    let mut failures: u32 = 0;
    let mut next_pin = None;
    let mut startup_drained = false;
    let mut coalesced_idle = false;
    loop {
        if cancellation.load(Ordering::Acquire) {
            return Ok(());
        }
        // Keep only the latest notification. All intermediate authority comes
        // from retained durable history; a pruned gap becomes typed resync.
        let pin = if pump.consumer.has_pending_frame() {
            if startup_drained {
                let _ = wait_for_extent_maintenance(cancellation, wake, runtime);
                if cancellation.load(Ordering::Acquire) {
                    return Ok(());
                }
            }
            None
        } else if !startup_drained {
            if let Some(newer) = publications
                .take_newer()
                .map_err(|_| Error::ResyncRequired)?
            {
                next_pin = None;
                Some(newer)
            } else {
                next_pin.take()
            }
        } else {
            let _ = wait_for_extent_maintenance(cancellation, wake, runtime);
            if cancellation.load(Ordering::Acquire) {
                return Ok(());
            }
            let archived_transitions = point_transitions(pump.consumer.position());
            let cursor_transitions = point_transitions(
                pump.cursor
                    .published_head()
                    .map_err(|_| Error::ResyncRequired)?,
            );
            let cursor_pending = cursor_transitions.saturating_sub(archived_transitions);
            if cursor_pending >= COALESCE_TARGET_COMMANDS {
                runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = wake.notified() => {},
                        _ = tokio::time::sleep(BACKLOG_FRAME_PACE) => {},
                    }
                });
                let _ = wait_for_extent_maintenance(cancellation, wake, runtime);
                if cancellation.load(Ordering::Acquire) {
                    return Ok(());
                }
                coalesced_idle = false;
                None
            } else {
                let mut candidate = if let Some(newer) = publications
                    .take_newer()
                    .map_err(|_| Error::ResyncRequired)?
                {
                    next_pin = None;
                    Some(newer)
                } else {
                    next_pin.take()
                };
                let latest_transitions = match &candidate {
                    Some(pin) => snapshot_transitions(pin.as_ref())?,
                    None => cursor_transitions,
                };
                let pending = latest_transitions.saturating_sub(archived_transitions);
                if pending < COALESCE_TARGET_COMMANDS
                    && (pending > 0 || (candidate.is_none() && !coalesced_idle))
                {
                    let (coalesced, idle) = coalesce_publications(
                        &mut publications,
                        candidate,
                        archived_transitions,
                        cancellation,
                        wake,
                        runtime,
                    )?;
                    candidate = coalesced;
                    coalesced_idle = idle;
                    if cancellation.load(Ordering::Acquire) {
                        return Ok(());
                    }
                } else if pending >= COALESCE_TARGET_COMMANDS {
                    coalesced_idle = false;
                }
                if wait_for_extent_maintenance(cancellation, wake, runtime) {
                    if cancellation.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    if let Some(newer) = publications
                        .take_newer()
                        .map_err(|_| Error::ResyncRequired)?
                    {
                        next_pin = None;
                        candidate = Some(newer);
                        coalesced_idle = false;
                    }
                }
                candidate
            }
        };
        let step = pump.step(pin.as_deref());
        drop(pin);
        match step {
            Ok(progressed) => {
                failures = 0;
                status.send_replace(Status {
                    position: Some(pump.consumer.position()),
                    caught_up: !progressed,
                    failure: None,
                });
                #[cfg(feature = "test-fixtures")]
                probe::observe(archive.name(), pump.consumer.position());
                if progressed {
                    continue;
                }
                startup_drained = true;
                coalesced_idle = false;
                next_pin = runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = wake.notified() => Ok(None),
                        changed = publications.changed() => {
                            changed.map(Some).map_err(|_| Error::ResyncRequired)
                        }
                    }
                })?;
            }
            Err(Error::SinkUnavailable) => {
                failures = failures.saturating_add(1);
                status.send_replace(Status {
                    position: Some(pump.consumer.position()),
                    caught_up: false,
                    failure: Some(Error::SinkUnavailable),
                });
                if failures == 1 || failures.is_multiple_of(8) {
                    #[cfg(feature = "test-fixtures")]
                    probe::observe_failure(archive.name(), Error::SinkUnavailable);
                    crate::operational_logging::emit(
                        crate::operational_logging::OperationalEvent::ArchiveFailure {
                            name: archive.name(),
                            error: Error::SinkUnavailable,
                        },
                    );
                }
                let shift = failures.saturating_sub(1).min(6);
                let backoff = RETRY_DELAY
                    .saturating_mul(1_u32 << shift)
                    .min(MAX_RETRY_DELAY);
                runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = wake.notified() => {},
                        _ = tokio::time::sleep(backoff) => {},
                    }
                });
            }
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(test)]
struct CustodyTestBoundary {
    omit_engine_keepalive: bool,
    entered: Option<std::sync::mpsc::SyncSender<()>>,
    release: Option<std::sync::mpsc::Receiver<()>>,
    exiting: Option<std::sync::mpsc::SyncSender<()>>,
    finish: Option<std::sync::mpsc::Receiver<()>>,
}
#[cfg(test)]
impl CustodyTestBoundary {
    fn before_collect(&self) {
        if let Some(entered) = &self.entered {
            entered.send(()).unwrap();
        }
        if let Some(release) = &self.release {
            release.recv_timeout(Duration::from_secs(20)).unwrap();
        }
    }
    fn before_exit(&self) {
        if let Some(exiting) = &self.exiting {
            exiting.send(()).unwrap();
        }
        if let Some(finish) = &self.finish {
            finish.recv_timeout(Duration::from_secs(20)).unwrap();
        }
    }
}
#[cfg(test)]
#[path = "archive_worker_tests.rs"]
mod tests;

#[cfg(feature = "test-fixtures")]
#[path = "archive_worker_probe.rs"]
mod probe;
#[cfg(feature = "test-fixtures")]
pub use probe::install_archive_progress_probe;
