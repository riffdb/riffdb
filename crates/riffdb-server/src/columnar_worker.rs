#![expect(
    clippy::expect_used,
    reason = "a running columnar worker retains exactly one owned task until shutdown"
)]

//! Bounded owner for columnar projection apply catch-up and checkpoints.

use std::fmt;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
#[cfg(test)]
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[cfg(test)]
use riffdb_columnar::ColumnarV2GenerationError;
use riffdb_columnar::{
    ColumnarError, ColumnarSnapshotRebuild, ColumnarV2StreamingError,
    PhysicalGenerationFingerprintV1, PreparedColumnarGenerationRepository,
    PreparedColumnarGenerationV1, ValidatedColumnarV2Generation, WorkerApplyOutcome,
    frontier_lag_sequences,
};
use riffdb_observability::{MetricRegistry, RequiredGauge};
use riffdb_storage_api::{
    ApplicationExportSnapshotPort, ApplicationExportSourceRecordV1, ColumnarProjectionArtifactV1,
    ColumnarProjectionControlRepository, ColumnarProjectionControlWriteResultV1,
    ColumnarProjectionFailureReasonV1, ColumnarProjectionFailureTargetV1,
    ColumnarProjectionGenerationRoleV1, ColumnarProjectionLayoutV1, ColumnarProjectionLifecycleV1,
    OwnedSnapshotReader, StorageError, StorageErrorKind, StorageScanLimit,
    StoredColumnarProjectionControlV1, StoredColumnarProjectionGenerationV1,
};
use riffdb_types::{FrontierPosition, ProjectionGeneration};

use crate::columnar_adapter::{
    ColumnarControlBinding, ColumnarEngineSlot, ColumnarRuntime, ColumnarSlotLifecycle,
    controlled_source_directory,
};

const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Columnar-owned process-local worker state used by aggregate health.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ColumnarWorkerReadiness {
    Starting,
    Ready,
    Degraded,
    Stopped,
}

/// Fixed, redaction-safe result of stopping the columnar worker.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum ColumnarWorkerShutdownObservation {
    BetweenPasses,
    AbandonedUnpublished,
    Failed,
}

impl ColumnarWorkerShutdownObservation {
    const fn code(self) -> u8 {
        match self {
            Self::BetweenPasses => 0,
            Self::AbandonedUnpublished => 1,
            Self::Failed => 2,
        }
    }

    const fn from_code(code: u8) -> Self {
        match code {
            0 => Self::BetweenPasses,
            1 => Self::AbandonedUnpublished,
            _ => Self::Failed,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::BetweenPasses => "between_passes",
            Self::AbandonedUnpublished => "abandoned_unpublished",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Debug for ColumnarWorkerShutdownObservation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone)]
struct ColumnarWorkerShutdownStatus {
    state: Arc<AtomicU8>,
}

impl ColumnarWorkerShutdownStatus {
    fn new() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(
                ColumnarWorkerShutdownObservation::BetweenPasses.code(),
            )),
        }
    }

    fn publish(&self, observation: ColumnarWorkerShutdownObservation) {
        self.state.store(observation.code(), Ordering::Release);
    }

    fn observation(&self) -> ColumnarWorkerShutdownObservation {
        ColumnarWorkerShutdownObservation::from_code(self.state.load(Ordering::Acquire))
    }
}

/// Cloneable observation handle with no worker or storage authority.
#[derive(Clone)]
pub(crate) struct ColumnarWorkerStatus {
    state: Arc<AtomicU8>,
}

impl ColumnarWorkerStatus {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(0)),
        }
    }

    pub(crate) fn publish(&self, readiness: ColumnarWorkerReadiness) {
        self.state.store(
            match readiness {
                ColumnarWorkerReadiness::Starting => 0,
                ColumnarWorkerReadiness::Ready => 1,
                ColumnarWorkerReadiness::Degraded => 2,
                ColumnarWorkerReadiness::Stopped => 3,
            },
            Ordering::Release,
        );
    }

    /// Returns the most recent bounded worker classification.
    pub(crate) fn readiness(&self) -> ColumnarWorkerReadiness {
        match self.state.load(Ordering::Acquire) {
            0 => ColumnarWorkerReadiness::Starting,
            1 => ColumnarWorkerReadiness::Ready,
            2 => ColumnarWorkerReadiness::Degraded,
            _ => ColumnarWorkerReadiness::Stopped,
        }
    }
}

impl fmt::Debug for ColumnarWorkerStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ColumnarWorkerStatus")
            .field("readiness", &self.readiness())
            .finish()
    }
}

struct StopState {
    requested: Mutex<bool>,
    changed: Condvar,
}

enum ColumnarTaskHandle {
    Shared(crate::shared_pools::BackgroundTaskHandle),
    #[cfg(test)]
    Dedicated(JoinHandle<()>),
}

impl ColumnarTaskHandle {
    fn join(self) -> Result<(), ()> {
        match self {
            Self::Shared(handle) => handle.cancel_and_join(),
            #[cfg(test)]
            Self::Dedicated(handle) => handle.join().map_err(|_| ()),
        }
    }
}

/// Owning guard for the one columnar apply/checkpoint task on the shared
/// background pool (`ADR-0446` Decision 2).
#[must_use = "the columnar worker must be explicitly stopped and joined"]
pub(crate) struct RunningColumnarWorker {
    stop: Arc<StopState>,
    task: Option<ColumnarTaskHandle>,
    status: ColumnarWorkerStatus,
    shutdown_status: ColumnarWorkerShutdownStatus,
    runtime: Option<Arc<ColumnarRuntime>>,
    activation_wake: Arc<crate::columnar_adapter::ColumnarActivationWake>,
    hold: Arc<crate::writer_hold::WriterHold>,
}

impl RunningColumnarWorker {
    /// Starts one bounded worker over already registered columnar engines on
    /// the process-wide shared background pool. When no columnar projections
    /// are active (`Cold`), the task idles lazily and activates on demand once
    /// a contract registers columnar projections.
    pub(crate) fn start(
        runtime: Arc<ColumnarRuntime>,
        metrics: Option<MetricRegistry>,
    ) -> Result<Self, ColumnarWorkerStartError> {
        let stop = Arc::new(StopState {
            requested: Mutex::new(false),
            changed: Condvar::new(),
        });
        let status = ColumnarWorkerStatus::new();
        let shutdown_status = ColumnarWorkerShutdownStatus::new();
        let worker_stop = Arc::clone(&stop);
        let worker_status = status.clone();
        let worker_shutdown_status = shutdown_status.clone();
        let activation_wake = runtime.activation_wake();
        let retained_runtime = Arc::clone(&runtime);
        let hold = crate::writer_hold::WriterHold::new();
        let worker_hold = Arc::clone(&hold);
        struct PublishStopped(ColumnarWorkerStatus);
        impl Drop for PublishStopped {
            fn drop(&mut self) {
                self.0.publish(ColumnarWorkerReadiness::Stopped);
            }
        }
        let stopped_guard = PublishStopped(worker_status.clone());
        let mut state = ColumnarWorkerState::new(runtime.as_ref());
        let task = crate::shared_pools::schedule_periodic(Duration::ZERO, move || {
            let _keep_stopped = &stopped_guard;
            if stop_requested(&worker_stop) {
                return crate::shared_pools::BackgroundStep::Done;
            }
            let Some(turn) = worker_hold.begin_turn_blocking() else {
                return crate::shared_pools::BackgroundStep::Done;
            };
            let pass = run_columnar_pass(
                &runtime,
                metrics.as_ref(),
                &mut state,
                || stop_requested(&worker_stop),
                || stop_requested(&worker_stop),
            );
            drop(turn);
            let mut cold_idle = false;
            match pass {
                Ok(ColumnarPassOutcome::Completed) => {
                    let lifecycle = runtime.aggregate_lifecycle();
                    cold_idle = matches!(lifecycle, ColumnarSlotLifecycle::Cold);
                    worker_status.publish(match lifecycle {
                        ColumnarSlotLifecycle::Active | ColumnarSlotLifecycle::Cold => {
                            ColumnarWorkerReadiness::Ready
                        }
                        ColumnarSlotLifecycle::Activating => ColumnarWorkerReadiness::Starting,
                        ColumnarSlotLifecycle::Failed => ColumnarWorkerReadiness::Degraded,
                        ColumnarSlotLifecycle::Stopped => ColumnarWorkerReadiness::Stopped,
                    });
                }
                Ok(ColumnarPassOutcome::StoppedBetweenEngines) => {
                    return crate::shared_pools::BackgroundStep::Done;
                }
                Ok(ColumnarPassOutcome::AbandonedUnpublished) => {
                    worker_shutdown_status
                        .publish(ColumnarWorkerShutdownObservation::AbandonedUnpublished);
                    return crate::shared_pools::BackgroundStep::Done;
                }
                Err(_) => worker_status.publish(ColumnarWorkerReadiness::Degraded),
            }
            if stop_requested(&worker_stop) {
                crate::shared_pools::BackgroundStep::Done
            } else if cold_idle {
                crate::shared_pools::BackgroundStep::Sleep(WORKER_POLL_INTERVAL.saturating_mul(4))
            } else {
                crate::shared_pools::BackgroundStep::Sleep(WORKER_POLL_INTERVAL)
            }
        })
        .map_err(|()| ColumnarWorkerStartError)?;
        Ok(Self {
            stop,
            task: Some(ColumnarTaskHandle::Shared(task)),
            status,
            shutdown_status,
            runtime: Some(retained_runtime),
            activation_wake,
            hold,
        })
    }

    /// The worker's hold point outside the cutover gate (`ADR-0380`
    /// decision 4): a held worker finishes its pass and starts no other
    /// until resumed.
    pub(crate) fn writer_hold(&self) -> Arc<crate::writer_hold::WriterHold> {
        Arc::clone(&self.hold)
    }

    /// Returns a least-authority aggregate-health observation handle.
    pub(crate) fn status(&self) -> ColumnarWorkerStatus {
        self.status.clone()
    }

    #[cfg(test)]
    fn start_boundary_barrier_test_worker(
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    ) -> Self {
        let stop = Arc::new(StopState {
            requested: Mutex::new(false),
            changed: Condvar::new(),
        });
        let status = ColumnarWorkerStatus::new();
        let shutdown_status = ColumnarWorkerShutdownStatus::new();
        let worker_stop = Arc::clone(&stop);
        let worker_status = status.clone();
        let worker_shutdown_status = shutdown_status.clone();
        let task = thread::Builder::new()
            .name("riffdb-columnar-boundary-test".to_owned())
            .spawn(move || {
                let _ = entered.send(());
                let _ = release.recv();
                if stop_requested(&worker_stop) {
                    worker_shutdown_status
                        .publish(ColumnarWorkerShutdownObservation::AbandonedUnpublished);
                }
                worker_status.publish(ColumnarWorkerReadiness::Stopped);
            })
            .expect("start deterministic boundary worker");
        Self {
            stop,
            task: Some(ColumnarTaskHandle::Dedicated(task)),
            status,
            shutdown_status,
            runtime: None,
            activation_wake: Arc::new(crate::columnar_adapter::ColumnarActivationWake::default()),
            hold: crate::writer_hold::WriterHold::new(),
        }
    }

    /// Requests termination and joins the worker before storage can be dropped.
    pub(crate) fn shutdown(
        mut self,
    ) -> Result<ColumnarWorkerShutdownObservation, ColumnarWorkerShutdownError> {
        if request_stop(&self.stop).is_err() {
            self.shutdown_status
                .publish(ColumnarWorkerShutdownObservation::Failed);
            return Err(ColumnarWorkerShutdownError);
        }
        self.activation_wake.signal();
        self.hold.close();
        let task = self
            .task
            .take()
            .expect("a running columnar worker retains one task");
        if task.join().is_err() {
            self.shutdown_status
                .publish(ColumnarWorkerShutdownObservation::Failed);
            return Err(ColumnarWorkerShutdownError);
        }
        if let Some(runtime) = &self.runtime {
            runtime.stop_slots();
        }
        if self.status.readiness() == ColumnarWorkerReadiness::Stopped {
            Ok(self.shutdown_status.observation())
        } else {
            self.shutdown_status
                .publish(ColumnarWorkerShutdownObservation::Failed);
            Err(ColumnarWorkerShutdownError)
        }
    }
}

impl fmt::Debug for RunningColumnarWorker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RunningColumnarWorker([DERIVED_AUTHORITY])")
    }
}

struct ColumnarWorkerState;

impl ColumnarWorkerState {
    fn new(runtime: &ColumnarRuntime) -> Self {
        let _ = runtime;
        Self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ColumnarPublicationAttempt {
    Applied,
    StateChanged,
    StorageFailure,
    UnknownCommit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ColumnarPublicationMode {
    Ordinary,
    #[cfg(test)]
    StateChangedAfterApplied,
    #[cfg(test)]
    StorageFailureBeforeCommit,
    #[cfg(test)]
    UnknownAfterApplied,
    #[cfg(test)]
    UnknownBeforeCommit,
}

#[cfg(test)]
pub(crate) use ColumnarPublicationMode as ColumnarPublicationTestMode;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SelectedFailureRecordMode {
    Ordinary,
    #[cfg(test)]
    ControlReadUnavailableBeforeOpen,
    #[cfg(test)]
    StateChangedBeforeCommit,
    #[cfg(test)]
    StorageFailureBeforeCommit,
    #[cfg(test)]
    CandidateAllocationBeforeCommit,
    #[cfg(test)]
    RepeatedStorageFailureBeforeCommit,
}

#[cfg(test)]
pub(crate) use SelectedFailureRecordMode as SelectedFailureRecordTestMode;

impl SelectedFailureRecordMode {
    const fn repeats_injected_failure(self) -> bool {
        #[cfg(test)]
        if matches!(self, Self::RepeatedStorageFailureBeforeCommit) {
            return true;
        }
        false
    }
}

impl ColumnarPublicationAttempt {
    const fn from_result(
        result: &Result<ColumnarProjectionControlWriteResultV1, StorageError>,
    ) -> Self {
        match result {
            Ok(ColumnarProjectionControlWriteResultV1::Applied) => Self::Applied,
            Ok(ColumnarProjectionControlWriteResultV1::StateChanged) => Self::StateChanged,
            Err(error) if matches!(error.kind(), StorageErrorKind::CommitStatusUnknown) => {
                Self::UnknownCommit
            }
            Err(_) => Self::StorageFailure,
        }
    }

    const fn requires_error(self) -> bool {
        matches!(self, Self::StorageFailure | Self::UnknownCommit)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ColumnarPublicationResolution {
    InstallSelectedAndAcknowledge,
    InstallPredecessorWithoutAcknowledgement,
    RemainClosed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PublishedV1AdvanceResolution {
    InstallSelectedAndAcknowledge,
    InstallSelectedWithoutAcknowledgement,
    RemainClosed,
}

fn publication_resolution(
    _attempt: ColumnarPublicationAttempt,
    durable: &StoredColumnarProjectionControlV1,
    prepared: &PreparedColumnarGenerationV1,
) -> ColumnarPublicationResolution {
    publication_resolution_for(_attempt, durable, prepared.source(), prepared.generation())
}

fn publication_resolution_for(
    _attempt: ColumnarPublicationAttempt,
    durable: &StoredColumnarProjectionControlV1,
    prepared_source: &riffdb_types::ColumnarProjectionSourceV1,
    prepared_generation: &StoredColumnarProjectionGenerationV1,
) -> ColumnarPublicationResolution {
    let Some(selected) = durable.servable_generation() else {
        return ColumnarPublicationResolution::RemainClosed;
    };
    if durable.source() == prepared_source
        && selected_matches_prepared(selected, prepared_generation)
    {
        ColumnarPublicationResolution::InstallSelectedAndAcknowledge
    } else {
        ColumnarPublicationResolution::InstallPredecessorWithoutAcknowledgement
    }
}

fn selected_matches_prepared(
    selected: &StoredColumnarProjectionGenerationV1,
    prepared: &StoredColumnarProjectionGenerationV1,
) -> bool {
    selected.role() == ColumnarProjectionGenerationRoleV1::Published
        && prepared.role() == ColumnarProjectionGenerationRoleV1::Candidate
        && selected.generation() == prepared.generation()
        && selected.layout() == prepared.layout()
        && selected.frontier() == prepared.frontier()
        && selected.history_incarnation() == prepared.history_incarnation()
        && selected.artifact() == prepared.artifact()
        && selected.definition_fingerprint() == prepared.definition_fingerprint()
        && selected.spec_hash() == prepared.spec_hash()
        && selected.physical_generation_fingerprint() == prepared.physical_generation_fingerprint()
}

fn published_v1_advance_resolution(
    durable: &StoredColumnarProjectionControlV1,
    replacement: &StoredColumnarProjectionGenerationV1,
) -> PublishedV1AdvanceResolution {
    if durable.servable_generation() == Some(replacement) {
        PublishedV1AdvanceResolution::InstallSelectedAndAcknowledge
    } else if durable.servable_generation().is_some() {
        PublishedV1AdvanceResolution::InstallSelectedWithoutAcknowledgement
    } else {
        PublishedV1AdvanceResolution::RemainClosed
    }
}

impl ColumnarRuntime {
    pub(crate) fn request_retention_catchup(&self, target_frontier: u64) {
        if target_frontier == 0 {
            return;
        }
        self.activation_wake()
            .retention_target_frontier
            .fetch_max(target_frontier, Ordering::AcqRel);
        self.activation_wake().signal();
    }

    pub(crate) fn request_retention_catchup_for_window(
        &self,
        retain: std::num::NonZeroU64,
    ) -> bool {
        if self.control_bindings().is_empty() {
            return false;
        }
        let Ok(FrontierPosition::AppliedThrough(head)) = self.read_application_head() else {
            return false;
        };
        let target = head.get().saturating_sub(retain.get());
        if target == 0 {
            return false;
        }
        self.request_retention_catchup(target);
        true
    }

    pub(crate) fn retention_catchup_needed(
        &self,
        control: &StoredColumnarProjectionControlV1,
    ) -> bool {
        let target = self
            .activation_wake()
            .retention_target_frontier
            .load(Ordering::Acquire);
        if target == 0 {
            return false;
        }
        match control.retention_frontier() {
            Some(FrontierPosition::BeforeFirst) => true,
            Some(FrontierPosition::AppliedThrough(sequence)) => sequence.get() < target,
            None => false,
        }
    }
}

fn maintain_common_generations(
    runtime: &ColumnarRuntime,
    stop_before_engine: &mut impl FnMut() -> bool,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<ColumnarPassOutcome, ColumnarWorkerError> {
    for binding in runtime.control_bindings() {
        if stop_before_engine() {
            return Ok(ColumnarPassOutcome::StoppedBetweenEngines);
        }
        let slot = runtime
            .engine(binding.name())
            .map_err(map_port_error)?
            .ok_or(ColumnarWorkerError::Integrity)?;
        let control = recover_control(runtime, &binding)?;
        let lifecycle = slot.lifecycle().map_err(map_port_error)?;
        let cold_retention_catchup =
            lifecycle == ColumnarSlotLifecycle::Cold && runtime.retention_catchup_needed(&control);
        if lifecycle != ColumnarSlotLifecycle::Active
            && !cold_retention_catchup
            && !(matches!(
                lifecycle,
                ColumnarSlotLifecycle::Activating | ColumnarSlotLifecycle::Failed
            ) && control.servable_generation().is_none())
        {
            continue;
        }
        if !cold_retention_catchup {
            runtime.record_population_pass();
        }
        if control.target_definition_fingerprint() != binding.spec().definition_fingerprint()
            || control.target_spec_hash() != binding.spec().hash()
            || control.replay_limits() != binding.spec().replay_limits()
        {
            return Err(ColumnarWorkerError::Integrity);
        }
        let completed = if control.lifecycle() == ColumnarProjectionLifecycleV1::Degraded
            && control.candidate().is_none()
            && control.failure().is_some_and(|failure| {
                failure.target() == ColumnarProjectionFailureTargetV1::Published
                    && failure.reason() == ColumnarProjectionFailureReasonV1::ArtifactInvalid
            }) {
            let published = control.published().ok_or(ColumnarWorkerError::Integrity)?;
            let physical = match published.layout() {
                ColumnarProjectionLayoutV1::V1 => None,
                ColumnarProjectionLayoutV1::V2 => Some(
                    *PhysicalGenerationFingerprintV1::compute(binding.definition().fingerprint())
                        .as_bytes(),
                ),
            };
            let _ = runtime
                .storage()
                .allocate_unservable_rebuild_candidate(
                    &control,
                    binding.spec().definition_fingerprint(),
                    binding.spec().hash(),
                    binding.spec().replay_limits(),
                    published.layout(),
                    physical,
                )
                .map_err(map_storage_error)?;
            true
        } else if let Some(candidate) = control.candidate()
            && control.lifecycle() == ColumnarProjectionLifecycleV1::Degraded
            && control.failure().is_some_and(|failure| {
                failure.target() == ColumnarProjectionFailureTargetV1::Candidate
                    && failure.generation() == Some(candidate.generation())
            })
        {
            let physical = match candidate.layout() {
                ColumnarProjectionLayoutV1::V1 => None,
                ColumnarProjectionLayoutV1::V2 => Some(
                    *PhysicalGenerationFingerprintV1::compute(binding.definition().fingerprint())
                        .as_bytes(),
                ),
            };
            let _ = runtime
                .storage()
                .replace_failed_candidate(&control, candidate.layout(), physical)
                .map_err(map_storage_error)?;
            true
        } else if let Some(candidate) = control.candidate()
            && candidate.layout() == ColumnarProjectionLayoutV1::V1
            && matches!(
                control.lifecycle(),
                ColumnarProjectionLifecycleV1::Building | ColumnarProjectionLifecycleV1::Rebuilding
            )
        {
            advance_v1_candidate(runtime, &binding, &slot, &control, stop_before_next_page)?
        } else if let Some(candidate) = control.candidate()
            && candidate.layout() == ColumnarProjectionLayoutV1::V2
            && control.servable_generation().is_none()
            && control.lifecycle() == ColumnarProjectionLifecycleV1::Rebuilding
        {
            advance_v2_candidate(runtime, &binding, &slot, &control, stop_before_next_page)?
        } else if let Some(candidate) = control.candidate()
            && candidate.layout() == ColumnarProjectionLayoutV1::V2
            && control.published().is_some()
            && matches!(
                control.lifecycle(),
                ColumnarProjectionLifecycleV1::CatchingUp
                    | ColumnarProjectionLifecycleV1::Rebuilding
            )
        {
            advance_v2_candidate(runtime, &binding, &slot, &control, stop_before_next_page)?
        } else if let Some(published) = control.servable_generation()
            && published.layout() == ColumnarProjectionLayoutV1::V1
        {
            if !advance_published_v1(
                runtime,
                &binding,
                Some(&slot),
                &control,
                stop_before_next_page,
            )? {
                false
            } else {
                let current = recover_control(runtime, &binding)?;
                match current.candidate() {
                    Some(candidate)
                        if candidate.layout() == ColumnarProjectionLayoutV1::V2
                            && matches!(
                                current.lifecycle(),
                                ColumnarProjectionLifecycleV1::CatchingUp
                                    | ColumnarProjectionLifecycleV1::Rebuilding
                            ) =>
                    {
                        advance_v2_candidate(
                            runtime,
                            &binding,
                            &slot,
                            &current,
                            stop_before_next_page,
                        )?
                    }
                    None if current.lifecycle() == ColumnarProjectionLifecycleV1::Ready
                        && ValidatedColumnarV2Generation::supports_definition(
                            binding.definition(),
                        ) =>
                    {
                        begin_v2_candidate(runtime, &binding, &current)?;
                        true
                    }
                    None | Some(_) => true,
                }
            }
        } else if let Some(published) = control.servable_generation()
            && published.layout() == ColumnarProjectionLayoutV1::V2
        {
            match control.candidate() {
                Some(candidate)
                    if candidate.layout() == ColumnarProjectionLayoutV1::V2
                        && control.lifecycle() == ColumnarProjectionLifecycleV1::Rebuilding =>
                {
                    advance_v2_candidate(runtime, &binding, &slot, &control, stop_before_next_page)?
                }
                None if control.lifecycle() == ColumnarProjectionLifecycleV1::Ready => {
                    let head = runtime.read_application_head().map_err(map_port_error)?;
                    if head < published.frontier() {
                        return Err(ColumnarWorkerError::Integrity);
                    }
                    if head > published.frontier() {
                        let physical = PhysicalGenerationFingerprintV1::compute(
                            binding.definition().fingerprint(),
                        );
                        let _ = runtime
                            .storage()
                            .allocate_same_spec_candidate(&control, *physical.as_bytes())
                            .map_err(map_storage_error)?;
                    }
                    true
                }
                None | Some(_) => true,
            }
        } else {
            true
        };
        if !completed {
            return Ok(ColumnarPassOutcome::AbandonedUnpublished);
        }
        let durable = recover_control(runtime, &binding)?;
        runtime
            .reclaim_unselected_generations(&binding, &durable)
            .map_err(map_port_error)?;
        if cold_retention_catchup && runtime.retention_catchup_needed(&durable) {
            runtime.activation_wake().signal();
        }
    }
    Ok(ColumnarPassOutcome::Completed)
}

fn begin_v2_candidate(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    control: &StoredColumnarProjectionControlV1,
) -> Result<(), ColumnarWorkerError> {
    let physical = PhysicalGenerationFingerprintV1::compute(binding.definition().fingerprint());
    let _ = runtime
        .storage()
        .begin_v2_candidate(control, *physical.as_bytes())
        .map_err(map_storage_error)?;
    Ok(())
}

fn advance_v2_candidate(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    slot: &ColumnarEngineSlot,
    control: &StoredColumnarProjectionControlV1,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<bool, ColumnarWorkerError> {
    let candidate = control.candidate().ok_or(ColumnarWorkerError::Integrity)?;
    if candidate.layout() != ColumnarProjectionLayoutV1::V2 {
        return Err(ColumnarWorkerError::Integrity);
    }
    if candidate.artifact().is_none() {
        return prepare_v2_candidate(
            runtime,
            binding,
            control,
            candidate.generation(),
            stop_before_next_page,
        );
    }

    // ADR-0227: a head advance does not invalidate a completely prepared root.
    // Only a root that cannot advance the selected frontier needs rebuilding.
    let head = runtime.read_application_head().map_err(map_port_error)?;
    if candidate.frontier() > head {
        return Err(ColumnarWorkerError::Integrity);
    }
    if let Some(published) = control.published()
        && candidate.frontier() <= published.frontier()
    {
        if head > published.frontier() {
            let physical =
                PhysicalGenerationFingerprintV1::compute(binding.definition().fingerprint());
            let _ = runtime
                .storage()
                .allocate_same_spec_candidate(control, *physical.as_bytes())
                .map_err(map_storage_error)?;
        }
        return Ok(true);
    }

    let (successor, prepared) = match runtime.open_prepared_generation(binding, candidate) {
        Ok(opened) => opened,
        Err(_) => {
            record_candidate_open_failure(runtime, binding, control, candidate)?;
            return Ok(true);
        }
    };
    let _ =
        publish_prepared_under_capture_gate(runtime, binding, slot, control, &prepared, successor)?;
    Ok(true)
}

fn prepare_v2_candidate(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    control: &StoredColumnarProjectionControlV1,
    generation: ProjectionGeneration,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<bool, ColumnarWorkerError> {
    if stop_before_next_page() {
        return Ok(false);
    }
    let snapshot = runtime
        .storage()
        .capture_application_export_snapshot(binding.spec().source().lineage())
        .map_err(map_storage_error)?;
    let snapshot_frontier = snapshot.binding().application_frontier().map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    );
    let source_directory =
        controlled_source_directory(runtime.projections_root(), binding.spec().hash());
    let generation_view = match ValidatedColumnarV2Generation::prepare_streaming(
        &source_directory,
        binding.definition().clone(),
        runtime.history_incarnation(),
        generation,
        snapshot_frontier,
        snapshot.as_ref(),
        runtime.apply_source(),
        binding.spec().replay_limits(),
        || {
            runtime
                .sample_columnar_replay_utc()
                .map_err(|_| ColumnarV2StreamingError::Clock)
        },
        stop_before_next_page,
    ) {
        Ok(generation) => generation,
        Err(ColumnarV2StreamingError::Cancelled) => return Ok(false),
        Err(ColumnarV2StreamingError::Clock) => return Err(ColumnarWorkerError::Unavailable),
        Err(error) => {
            let reason =
                v2_streaming_failure_reason(error).ok_or(ColumnarWorkerError::Integrity)?;
            let result = runtime
                .storage()
                .record_candidate_failure(control, reason)
                .map_err(map_storage_error)?;
            let durable = recover_control(runtime, binding)?;
            if result == ColumnarProjectionControlWriteResultV1::Applied
                && durable.failure().is_none_or(|failure| {
                    failure.reason() != reason
                        || failure.generation()
                            != control.candidate().map(|value| value.generation())
                })
            {
                return Err(ColumnarWorkerError::Integrity);
            }
            return Ok(true);
        }
    };
    let frontier = generation_view.root().frontier();
    let (length, checksum) = generation_view.artifact_identity();
    let artifact = ColumnarProjectionArtifactV1::new(length, checksum)
        .ok_or(ColumnarWorkerError::Integrity)?;
    let physical = *generation_view
        .root()
        .physical_generation_fingerprint()
        .as_bytes();
    let pointer = StoredColumnarProjectionGenerationV1::prepared_candidate(
        generation,
        ColumnarProjectionLayoutV1::V2,
        snapshot_frontier,
        frontier,
        runtime.history_incarnation(),
        artifact,
        binding.definition().fingerprint(),
        binding.spec().hash(),
        Some(physical),
    )
    .map_err(|_| ColumnarWorkerError::Integrity)?;
    let prepared = generation_view
        .prepared_generation(binding.spec(), pointer, runtime.process_generation())
        .map_err(|_| ColumnarWorkerError::Integrity)?;
    let _ = runtime
        .storage()
        .record_durable_snapshot(control, &prepared, runtime.process_generation())
        .map_err(map_storage_error)?;
    Ok(true)
}

const fn v2_streaming_failure_reason(
    error: ColumnarV2StreamingError,
) -> Option<ColumnarProjectionFailureReasonV1> {
    match error {
        ColumnarV2StreamingError::Cancelled => Some(ColumnarProjectionFailureReasonV1::Cancelled),
        ColumnarV2StreamingError::ReplayAge => Some(ColumnarProjectionFailureReasonV1::ReplayAge),
        ColumnarV2StreamingError::ReplayBytes => {
            Some(ColumnarProjectionFailureReasonV1::ReplayBytes)
        }
        ColumnarV2StreamingError::ReplayBacklog => {
            Some(ColumnarProjectionFailureReasonV1::ReplayBacklog)
        }
        ColumnarV2StreamingError::Clock => None,
        ColumnarV2StreamingError::BoundExceeded => {
            Some(ColumnarProjectionFailureReasonV1::ResourceLimit)
        }
        ColumnarV2StreamingError::Invalid => {
            Some(ColumnarProjectionFailureReasonV1::ArtifactInvalid)
        }
        ColumnarV2StreamingError::Io => Some(ColumnarProjectionFailureReasonV1::Storage),
    }
}

#[cfg(test)]
const fn v2_candidate_failure_reason(
    error: ColumnarV2GenerationError,
) -> ColumnarProjectionFailureReasonV1 {
    match error {
        ColumnarV2GenerationError::Io => ColumnarProjectionFailureReasonV1::Storage,
        ColumnarV2GenerationError::BoundExceeded => {
            ColumnarProjectionFailureReasonV1::ResourceLimit
        }
        ColumnarV2GenerationError::Invalid
        | ColumnarV2GenerationError::LogicalMismatch
        | ColumnarV2GenerationError::UnsupportedDefinition => {
            ColumnarProjectionFailureReasonV1::ArtifactInvalid
        }
    }
}

fn advance_v1_candidate(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    slot: &ColumnarEngineSlot,
    control: &riffdb_storage_api::StoredColumnarProjectionControlV1,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<bool, ColumnarWorkerError> {
    let candidate = control.candidate().ok_or(ColumnarWorkerError::Integrity)?;
    let mut successor = match runtime.open_controlled_generation(binding, candidate) {
        Ok(successor) => successor,
        Err(_error) if candidate.artifact().is_some() => {
            record_candidate_open_failure(runtime, binding, control, candidate)?;
            return Ok(true);
        }
        Err(error) => return Err(ColumnarWorkerError::Apply(error)),
    };
    let mut current = control.clone();
    if candidate.artifact().is_none() {
        let Some(recovered) = build_fresh_v1_snapshot(
            runtime,
            binding,
            current,
            &mut successor,
            stop_before_next_page,
        )?
        else {
            return Ok(false);
        };
        current = recovered;
    } else {
        match apply_v1_worker_pass(runtime, &mut successor, stop_before_next_page)
            .map_err(ColumnarWorkerError::Apply)?
        {
            WorkerApplyOutcome::Completed(_) => {}
            WorkerApplyOutcome::AbandonedUnpublished => return Ok(false),
        }
        let frontier = successor.processed_frontier().position();
        if frontier != candidate.frontier() {
            let manifest = successor.checkpoint().map_err(ColumnarWorkerError::Apply)?;
            let pointer = candidate_pointer_from_manifest(
                current.candidate().ok_or(ColumnarWorkerError::Integrity)?,
                candidate
                    .snapshot_frontier()
                    .ok_or(ColumnarWorkerError::Integrity)?,
                &manifest,
            )?;
            let (reopened, replacement) = reopen_prepared_v1(runtime, binding, &pointer)?;
            successor = reopened;
            if runtime
                .storage()
                .record_candidate_frontier(&current, &replacement, runtime.process_generation())
                .map_err(map_storage_error)?
                == ColumnarProjectionControlWriteResultV1::StateChanged
            {
                return Ok(true);
            }
            current = recover_control(runtime, binding)?;
        }
    }
    let prepared = successor
        .prepared_v1_generation(
            binding.spec(),
            current
                .candidate()
                .ok_or(ColumnarWorkerError::Integrity)?
                .clone(),
            runtime.process_generation(),
        )
        .map_err(|_| ColumnarWorkerError::Integrity)?;
    let _ = publish_prepared_under_capture_gate(
        runtime, binding, slot, &current, &prepared, successor,
    )?;
    Ok(true)
}

fn record_candidate_open_failure(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    expected: &StoredColumnarProjectionControlV1,
    candidate: &StoredColumnarProjectionGenerationV1,
) -> Result<(), ColumnarWorkerError> {
    let result = runtime
        .storage()
        .record_candidate_failure(expected, ColumnarProjectionFailureReasonV1::ArtifactInvalid);
    let durable = recover_control(runtime, binding)?;
    let exact_failure = durable.candidate() == Some(candidate)
        && durable.failure().is_some_and(|failure| {
            failure.target() == ColumnarProjectionFailureTargetV1::Candidate
                && failure.reason() == ColumnarProjectionFailureReasonV1::ArtifactInvalid
                && failure.generation() == Some(candidate.generation())
        });
    if exact_failure {
        abort_candidate_failure_test_process_at("after-record");
        return Ok(());
    }
    if durable != *expected {
        return Ok(());
    }
    match result {
        Err(error) => Err(map_storage_error(error)),
        Ok(ColumnarProjectionControlWriteResultV1::Applied) => Err(ColumnarWorkerError::Integrity),
        Ok(ColumnarProjectionControlWriteResultV1::StateChanged) => {
            Err(ColumnarWorkerError::Unavailable)
        }
    }
}

#[cfg(test)]
fn abort_candidate_failure_test_process_at(boundary: &str) {
    if std::env::var("RIFFDB_COLUMNAR_CANDIDATE_FAILURE_ABORT_AT").as_deref() == Ok(boundary) {
        std::process::abort();
    }
}

#[cfg(not(test))]
const fn abort_candidate_failure_test_process_at(_boundary: &str) {}

fn publish_prepared_under_capture_gate(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    slot: &ColumnarEngineSlot,
    expected: &StoredColumnarProjectionControlV1,
    prepared: &PreparedColumnarGenerationV1,
    successor: riffdb_columnar::ColumnarEngine,
) -> Result<bool, ColumnarWorkerError> {
    publish_prepared_under_capture_gate_controlled(
        runtime,
        binding,
        slot,
        expected,
        prepared,
        successor,
        ColumnarPublicationMode::Ordinary,
        || {},
    )
}

#[cfg(test)]
#[allow(
    clippy::too_many_arguments,
    reason = "the proof injects only result and schedule beside the exact production publication inputs"
)]
pub(crate) fn publish_prepared_under_capture_gate_for_test(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    slot: &ColumnarEngineSlot,
    expected: &StoredColumnarProjectionControlV1,
    prepared: &PreparedColumnarGenerationV1,
    successor: riffdb_columnar::ColumnarEngine,
    mode: ColumnarPublicationTestMode,
    after_gate_closed: impl FnOnce(),
) -> Result<bool, ()> {
    publish_prepared_under_capture_gate_controlled(
        runtime,
        binding,
        slot,
        expected,
        prepared,
        successor,
        mode,
        after_gate_closed,
    )
    .map_err(|_| ())
}

#[allow(clippy::too_many_arguments)]
fn publish_prepared_under_capture_gate_controlled(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    slot: &ColumnarEngineSlot,
    expected: &StoredColumnarProjectionControlV1,
    prepared: &PreparedColumnarGenerationV1,
    successor: riffdb_columnar::ColumnarEngine,
    mode: ColumnarPublicationMode,
    after_gate_closed: impl FnOnce(),
) -> Result<bool, ColumnarWorkerError> {
    let mut gate = slot.close_capture_gate().map_err(map_port_error)?;
    after_gate_closed();
    abort_publication_test_process_at("before-cas");
    let publication = issue_prepared_publication(runtime, expected, prepared, mode);
    abort_publication_test_process_at("after-cas");
    let attempt = ColumnarPublicationAttempt::from_result(&publication);

    // The write result is never publication evidence. This exact durable
    // reread is unconditional and occurs while the query-capture gate remains
    // closed, including for storage failures with uncertain commit outcome.
    let durable = match runtime
        .storage()
        .recover_expected_control(binding.spec().source())
    {
        Ok(Some(control)) => control,
        Ok(None) => {
            gate.remain_closed(None);
            return Err(ColumnarWorkerError::Integrity);
        }
        Err(error) => {
            gate.remain_closed(Some(prepared.generation().generation()));
            return Err(map_storage_error(error));
        }
    };
    abort_publication_test_process_at("after-reread");
    if durable.source() != binding.spec().source()
        || durable.target_definition_fingerprint() != binding.spec().definition_fingerprint()
        || durable.target_spec_hash() != binding.spec().hash()
        || durable.replay_limits() != binding.spec().replay_limits()
    {
        gate.remain_closed(
            durable
                .servable_generation()
                .map(|value| value.generation()),
        );
        return Err(ColumnarWorkerError::Integrity);
    }

    match publication_resolution(attempt, &durable, prepared) {
        ColumnarPublicationResolution::InstallSelectedAndAcknowledge => {
            let selected = durable
                .servable_generation()
                .ok_or(ColumnarWorkerError::Integrity)?;
            if let Some(retired) = gate
                .install_selected(successor, selected.generation())
                .map_err(map_port_error)?
            {
                runtime.defer_retirement(retired).map_err(map_port_error)?;
            }
            abort_publication_test_process_at("after-view-install");
            drop(gate);
            let _ = runtime.notifier().notify(binding.name());
            Ok(true)
        }
        ColumnarPublicationResolution::InstallPredecessorWithoutAcknowledgement => {
            let selected = durable
                .servable_generation()
                .ok_or(ColumnarWorkerError::Integrity)?;
            let predecessor = match runtime.open_controlled_generation(binding, selected) {
                Ok(engine) => engine,
                Err(error) => {
                    gate.remain_closed(Some(selected.generation()));
                    return Err(ColumnarWorkerError::Apply(error));
                }
            };
            if let Some(retired) = gate
                .install_selected(predecessor, selected.generation())
                .map_err(map_port_error)?
            {
                runtime.defer_retirement(retired).map_err(map_port_error)?;
            }
            drop(gate);
            if attempt.requires_error() {
                match publication {
                    Err(error) => Err(map_storage_error(error)),
                    Ok(_) => Err(ColumnarWorkerError::Integrity),
                }
            } else {
                Ok(false)
            }
        }
        ColumnarPublicationResolution::RemainClosed => {
            gate.remain_closed(durable.published().map(|value| value.generation()));
            Err(ColumnarWorkerError::Integrity)
        }
    }
}

fn issue_prepared_publication(
    runtime: &ColumnarRuntime,
    expected: &StoredColumnarProjectionControlV1,
    prepared: &PreparedColumnarGenerationV1,
    mode: ColumnarPublicationMode,
) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
    #[cfg(test)]
    let mode = if mode == ColumnarPublicationMode::Ordinary
        && std::env::var("RIFFDB_COLUMNAR_PUBLICATION_RESULT").as_deref()
            == Ok("unknown-after-applied")
    {
        ColumnarPublicationMode::UnknownAfterApplied
    } else {
        mode
    };
    match mode {
        ColumnarPublicationMode::Ordinary => runtime.storage().publish_prepared_generation(
            expected,
            prepared,
            runtime.process_generation(),
        ),
        #[cfg(test)]
        ColumnarPublicationMode::StateChangedAfterApplied => {
            if runtime.storage().publish_prepared_generation(
                expected,
                prepared,
                runtime.process_generation(),
            )? != ColumnarProjectionControlWriteResultV1::Applied
            {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
            runtime.storage().publish_prepared_generation(
                expected,
                prepared,
                runtime.process_generation(),
            )
        }
        #[cfg(test)]
        ColumnarPublicationMode::StorageFailureBeforeCommit => {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }
        #[cfg(test)]
        ColumnarPublicationMode::UnknownAfterApplied => {
            if runtime.storage().publish_prepared_generation(
                expected,
                prepared,
                runtime.process_generation(),
            )? != ColumnarProjectionControlWriteResultV1::Applied
            {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
            Err(StorageError::new(
                StorageErrorKind::CommitStatusUnknown,
                None,
            ))
        }
        #[cfg(test)]
        ColumnarPublicationMode::UnknownBeforeCommit => Err(StorageError::new(
            StorageErrorKind::CommitStatusUnknown,
            None,
        )),
    }
}

#[cfg(test)]
fn abort_publication_test_process_at(boundary: &str) {
    if std::env::var("RIFFDB_COLUMNAR_PUBLICATION_ABORT_AT").as_deref() == Ok(boundary) {
        std::process::abort();
    }
}

#[cfg(not(test))]
fn abort_publication_test_process_at(_boundary: &str) {}

#[cfg(test)]
fn abort_v1_publication_test_process_at(boundary: &str) {
    if std::env::var("RIFFDB_COLUMNAR_V1_PUBLICATION_ABORT_AT").as_deref() == Ok(boundary) {
        std::process::abort();
    }
}

#[cfg(not(test))]
fn abort_v1_publication_test_process_at(_boundary: &str) {}

fn populate_v1_from_export_snapshot(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    successor: &mut riffdb_columnar::ColumnarEngine,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<Option<FrontierPosition>, ColumnarWorkerError> {
    let snapshot = runtime
        .storage()
        .capture_application_export_snapshot(binding.spec().source().lineage())
        .map_err(map_storage_error)?;
    let snapshot_frontier = snapshot.binding().application_frontier().map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    );
    let mut rebuild = ColumnarSnapshotRebuild::new(binding.definition().clone());
    let limit = StorageScanLimit::new(500).ok_or(ColumnarWorkerError::Integrity)?;
    let mut continuation: Option<Box<[u8]>> = None;
    loop {
        if stop_before_next_page() {
            return Ok(None);
        }
        let page = snapshot
            .read_application_export_entity_page(
                binding.definition().entity_type_id(),
                continuation.as_deref(),
                limit,
            )
            .map_err(map_storage_error)?;
        let records = page
            .records()
            .iter()
            .map(|record| match record {
                ApplicationExportSourceRecordV1::Entity(entity) => Ok((**entity).clone()),
                _ => Err(ColumnarWorkerError::Integrity),
            })
            .collect::<Result<Vec<_>, _>>()?;
        rebuild
            .apply_page(&records)
            .map_err(ColumnarWorkerError::Apply)?;
        if page.exact_end() {
            break;
        }
        continuation = page.continuation().map(Into::into);
    }
    rebuild
        .install(successor, snapshot_frontier)
        .map_err(ColumnarWorkerError::Apply)?;
    match apply_v1_worker_pass(runtime, successor, stop_before_next_page)
        .map_err(ColumnarWorkerError::Apply)?
    {
        WorkerApplyOutcome::Completed(_) => Ok(Some(snapshot_frontier)),
        WorkerApplyOutcome::AbandonedUnpublished => Ok(None),
    }
}

fn build_fresh_v1_snapshot(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    control: riffdb_storage_api::StoredColumnarProjectionControlV1,
    successor: &mut riffdb_columnar::ColumnarEngine,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<Option<riffdb_storage_api::StoredColumnarProjectionControlV1>, ColumnarWorkerError> {
    let Some(snapshot_frontier) =
        populate_v1_from_export_snapshot(runtime, binding, successor, stop_before_next_page)?
    else {
        return Ok(None);
    };
    let manifest = successor.checkpoint().map_err(ColumnarWorkerError::Apply)?;
    let candidate = control.candidate().ok_or(ColumnarWorkerError::Integrity)?;
    let pointer = candidate_pointer_from_manifest(candidate, snapshot_frontier, &manifest)?;
    let (reopened, prepared) = reopen_prepared_v1(runtime, binding, &pointer)?;
    *successor = reopened;
    if runtime
        .storage()
        .record_durable_snapshot(&control, &prepared, runtime.process_generation())
        .map_err(map_storage_error)?
        == ColumnarProjectionControlWriteResultV1::StateChanged
    {
        return Err(ColumnarWorkerError::Unavailable);
    }
    recover_control(runtime, binding).map(Some)
}

fn candidate_pointer_from_manifest(
    candidate: &StoredColumnarProjectionGenerationV1,
    snapshot_frontier: FrontierPosition,
    manifest: &riffdb_columnar::ManifestV1,
) -> Result<StoredColumnarProjectionGenerationV1, ColumnarWorkerError> {
    let (length, checksum) = manifest.artifact_identity();
    let artifact = ColumnarProjectionArtifactV1::new(length, checksum)
        .ok_or(ColumnarWorkerError::Integrity)?;
    StoredColumnarProjectionGenerationV1::prepared_candidate(
        candidate.generation(),
        ColumnarProjectionLayoutV1::V1,
        snapshot_frontier,
        manifest.durable_frontier,
        candidate.history_incarnation(),
        artifact,
        candidate.definition_fingerprint(),
        candidate.spec_hash(),
        None,
    )
    .map_err(|_| ColumnarWorkerError::Integrity)
}

fn reopen_prepared_v1(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    generation: &StoredColumnarProjectionGenerationV1,
) -> Result<
    (
        riffdb_columnar::ColumnarEngine,
        PreparedColumnarGenerationV1,
    ),
    ColumnarWorkerError,
> {
    runtime
        .open_prepared_generation(binding, generation)
        .map_err(ColumnarWorkerError::Apply)
}

fn apply_v1_worker_pass(
    runtime: &ColumnarRuntime,
    engine: &mut riffdb_columnar::ColumnarEngine,
    stop_before_next_page: impl FnMut() -> bool,
) -> Result<WorkerApplyOutcome, ColumnarError> {
    // Scan the commit fence and resolve its entity versions from one view.
    // A later commit can supersede a row in the next pass.
    let ports = runtime.storage().shared_read_ports();
    let snapshot = ports.open_owned_snapshot()?;
    engine.apply_available_for_worker(&snapshot, stop_before_next_page)
}

fn advance_published_v1(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    slot: Option<&ColumnarEngineSlot>,
    control: &riffdb_storage_api::StoredColumnarProjectionControlV1,
    stop_before_next_page: &mut impl FnMut() -> bool,
) -> Result<bool, ColumnarWorkerError> {
    let published = control
        .servable_generation()
        .ok_or(ColumnarWorkerError::Integrity)?;
    let head = runtime.read_application_head().map_err(map_port_error)?;
    if head < published.frontier() {
        return Err(ColumnarWorkerError::Integrity);
    }
    if head == published.frontier() {
        return Ok(true);
    }
    let prior_snapshot = slot.and_then(|s| s.published_v1_snapshot_for(published.generation()));
    let mut successor = runtime
        .open_controlled_generation_reusing(binding, published, prior_snapshot.as_deref())
        .map_err(ColumnarWorkerError::Apply)?;
    match apply_v1_worker_pass(runtime, &mut successor, &mut *stop_before_next_page) {
        Ok(WorkerApplyOutcome::Completed(_)) => {}
        Ok(WorkerApplyOutcome::AbandonedUnpublished) => return Ok(false),
        Err(ColumnarError::Storage(failure))
            if matches!(
                failure.kind(),
                StorageErrorKind::HistoryPruned | StorageErrorKind::CorruptData
            ) =>
        {
            if populate_v1_from_export_snapshot(
                runtime,
                binding,
                &mut successor,
                stop_before_next_page,
            )?
            .is_none()
            {
                return Ok(false);
            }
        }
        Err(error) => return Err(ColumnarWorkerError::Apply(error)),
    }
    if successor.processed_frontier().position() == published.frontier() {
        return Ok(true);
    }
    let manifest = successor.checkpoint().map_err(ColumnarWorkerError::Apply)?;
    let (length, checksum) = manifest.artifact_identity();
    let artifact = ColumnarProjectionArtifactV1::new(length, checksum)
        .ok_or(ColumnarWorkerError::Integrity)?;
    let replacement = StoredColumnarProjectionGenerationV1::selected(
        published.generation(),
        ColumnarProjectionLayoutV1::V1,
        manifest.durable_frontier,
        published.history_incarnation(),
        artifact,
        published.definition_fingerprint(),
        published.spec_hash(),
        None,
        ColumnarProjectionGenerationRoleV1::Published,
    )
    .map_err(|_| ColumnarWorkerError::Integrity)?;
    let (reopened, replacement) = runtime
        .open_prepared_generation_reusing(binding, &replacement, prior_snapshot.as_deref())
        .map_err(ColumnarWorkerError::Apply)?;
    successor = reopened;
    advance_published_v1_under_capture_gate(runtime, binding, control, &replacement, successor)
}

fn advance_published_v1_under_capture_gate(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    expected: &StoredColumnarProjectionControlV1,
    replacement: &PreparedColumnarGenerationV1,
    successor: riffdb_columnar::ColumnarEngine,
) -> Result<bool, ColumnarWorkerError> {
    advance_published_v1_under_capture_gate_controlled(
        runtime,
        binding,
        expected,
        replacement,
        successor,
        ColumnarPublicationMode::Ordinary,
        || {},
    )
}

#[cfg(test)]
#[allow(
    clippy::too_many_arguments,
    reason = "the deterministic proof adds only a closed result class and gate hook to production inputs"
)]
pub(crate) fn advance_published_v1_under_capture_gate_for_test(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    expected: &StoredColumnarProjectionControlV1,
    replacement: &PreparedColumnarGenerationV1,
    successor: riffdb_columnar::ColumnarEngine,
    mode: ColumnarPublicationTestMode,
    after_gate_closed: impl FnOnce(),
) -> Result<bool, ()> {
    advance_published_v1_under_capture_gate_controlled(
        runtime,
        binding,
        expected,
        replacement,
        successor,
        mode,
        after_gate_closed,
    )
    .map_err(|_| ())
}

#[allow(clippy::too_many_arguments)]
fn advance_published_v1_under_capture_gate_controlled(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    expected: &StoredColumnarProjectionControlV1,
    replacement: &PreparedColumnarGenerationV1,
    successor: riffdb_columnar::ColumnarEngine,
    mode: ColumnarPublicationMode,
    after_gate_closed: impl FnOnce(),
) -> Result<bool, ColumnarWorkerError> {
    let slot = runtime
        .engine(binding.name())
        .map_err(map_port_error)?
        .ok_or(ColumnarWorkerError::Integrity)?;
    let mut gate = slot.close_capture_gate().map_err(map_port_error)?;
    after_gate_closed();
    abort_v1_publication_test_process_at("before-cas");
    let result = issue_published_v1_advance(runtime, expected, replacement, mode);
    abort_v1_publication_test_process_at("after-cas");
    let attempt = ColumnarPublicationAttempt::from_result(&result);
    let durable = match runtime
        .storage()
        .recover_expected_control(binding.spec().source())
    {
        Ok(Some(durable)) => durable,
        Ok(None) => {
            gate.remain_closed(expected.published().map(|value| value.generation()));
            return Err(ColumnarWorkerError::Integrity);
        }
        Err(error) => {
            gate.remain_closed(expected.published().map(|value| value.generation()));
            return Err(map_storage_error(error));
        }
    };
    abort_v1_publication_test_process_at("after-reread");
    if durable.source() != binding.spec().source()
        || durable.target_definition_fingerprint() != binding.spec().definition_fingerprint()
        || durable.target_spec_hash() != binding.spec().hash()
        || durable.replay_limits() != binding.spec().replay_limits()
    {
        gate.remain_closed(durable.published().map(|value| value.generation()));
        return Err(ColumnarWorkerError::Integrity);
    }
    match published_v1_advance_resolution(&durable, replacement.generation()) {
        PublishedV1AdvanceResolution::InstallSelectedAndAcknowledge => {
            if let Some(retired) = gate
                .install_selected(successor, replacement.generation().generation())
                .map_err(map_port_error)?
            {
                runtime.defer_retirement(retired).map_err(map_port_error)?;
            }
            abort_v1_publication_test_process_at("after-view-install");
            drop(gate);
            let _ = runtime.notifier().notify(binding.name());
            Ok(true)
        }
        PublishedV1AdvanceResolution::InstallSelectedWithoutAcknowledgement => {
            let selected = durable
                .servable_generation()
                .ok_or(ColumnarWorkerError::Integrity)?;
            let durable_engine = match runtime.open_controlled_generation(binding, selected) {
                Ok(engine) => engine,
                Err(error) => {
                    gate.remain_closed(Some(selected.generation()));
                    return Err(ColumnarWorkerError::Apply(error));
                }
            };
            if let Some(retired) = gate
                .install_selected(durable_engine, selected.generation())
                .map_err(map_port_error)?
            {
                runtime.defer_retirement(retired).map_err(map_port_error)?;
            }
            drop(gate);
            if attempt.requires_error() {
                match result {
                    Err(error) => Err(map_storage_error(error)),
                    Ok(_) => Err(ColumnarWorkerError::Integrity),
                }
            } else {
                Ok(false)
            }
        }
        PublishedV1AdvanceResolution::RemainClosed => {
            gate.remain_closed(durable.published().map(|value| value.generation()));
            Err(ColumnarWorkerError::Integrity)
        }
    }
}

fn issue_published_v1_advance(
    runtime: &ColumnarRuntime,
    expected: &StoredColumnarProjectionControlV1,
    replacement: &PreparedColumnarGenerationV1,
    mode: ColumnarPublicationMode,
) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
    #[cfg(test)]
    let mode = if mode == ColumnarPublicationMode::Ordinary
        && std::env::var("RIFFDB_COLUMNAR_PUBLICATION_RESULT").as_deref()
            == Ok("unknown-after-applied")
    {
        ColumnarPublicationMode::UnknownAfterApplied
    } else {
        mode
    };
    let issue = || {
        runtime
            .storage()
            .advance_published_v1(expected, replacement, runtime.process_generation())
    };
    match mode {
        ColumnarPublicationMode::Ordinary => issue(),
        #[cfg(test)]
        ColumnarPublicationMode::StateChangedAfterApplied => {
            if issue()? != ColumnarProjectionControlWriteResultV1::Applied {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
            issue()
        }
        #[cfg(test)]
        ColumnarPublicationMode::StorageFailureBeforeCommit => {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }
        #[cfg(test)]
        ColumnarPublicationMode::UnknownAfterApplied => {
            if issue()? != ColumnarProjectionControlWriteResultV1::Applied {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
            Err(StorageError::new(
                StorageErrorKind::CommitStatusUnknown,
                None,
            ))
        }
        #[cfg(test)]
        ColumnarPublicationMode::UnknownBeforeCommit => Err(StorageError::new(
            StorageErrorKind::CommitStatusUnknown,
            None,
        )),
    }
}

fn recover_control(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
) -> Result<riffdb_storage_api::StoredColumnarProjectionControlV1, ColumnarWorkerError> {
    runtime
        .storage()
        .recover_expected_control(binding.spec().source())
        .map_err(map_storage_error)?
        .ok_or(ColumnarWorkerError::Integrity)
}
fn map_storage_error(error: StorageError) -> ColumnarWorkerError {
    match error.kind() {
        StorageErrorKind::Unavailable => ColumnarWorkerError::Unavailable,
        _ => ColumnarWorkerError::Integrity,
    }
}

const fn map_port_error(error: riffdb_service::ColumnarPortError) -> ColumnarWorkerError {
    match error {
        riffdb_service::ColumnarPortError::Unavailable => ColumnarWorkerError::Unavailable,
        riffdb_service::ColumnarPortError::Integrity => ColumnarWorkerError::Integrity,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ColumnarPassOutcome {
    Completed,
    StoppedBetweenEngines,
    AbandonedUnpublished,
}

fn activate_requested_slot(
    runtime: &ColumnarRuntime,
    name: &str,
    slot: &ColumnarEngineSlot,
) -> Result<bool, ColumnarWorkerError> {
    activate_requested_slot_controlled(runtime, name, slot, SelectedFailureRecordMode::Ordinary)
}

fn activate_requested_slot_controlled(
    runtime: &ColumnarRuntime,
    name: &str,
    slot: &ColumnarEngineSlot,
    failure_mode: SelectedFailureRecordMode,
) -> Result<bool, ColumnarWorkerError> {
    #[cfg(test)]
    if matches!(
        failure_mode,
        SelectedFailureRecordMode::ControlReadUnavailableBeforeOpen
    ) {
        return Err(ColumnarWorkerError::Unavailable);
    }
    let spec = match runtime.current_activation_spec(name, slot) {
        Ok(spec) => spec,
        Err(riffdb_service::ColumnarPortError::Unavailable) => {
            return Err(ColumnarWorkerError::Unavailable);
        }
        Err(riffdb_service::ColumnarPortError::Integrity) => {
            slot.fail_activation(slot.generation());
            return Err(ColumnarWorkerError::Integrity);
        }
    };
    let Some(spec) = spec else {
        return Ok(false);
    };
    let generation = spec.generation();
    let (engine, generation) = match spec.open(runtime.history_incarnation()) {
        Ok(opened) => opened,
        Err(error) => {
            slot.fail_activation(generation);
            if let Some(generation) = generation {
                match record_selected_open_failure(runtime, name, generation, failure_mode) {
                    Ok(true) => return Ok(true),
                    Ok(false) => {}
                    Err(classification_error) => {
                        slot.retry_failed_activation(generation)
                            .map_err(map_port_error)?;
                        return Err(classification_error);
                    }
                }
            }
            return Err(ColumnarWorkerError::Apply(error));
        }
    };
    slot.complete_activation(engine, generation)
        .map_err(map_port_error)?;
    let _ = runtime.notifier().notify(name);
    Ok(true)
}

fn record_selected_open_failure(
    runtime: &ColumnarRuntime,
    name: &str,
    generation: ProjectionGeneration,
    mode: SelectedFailureRecordMode,
) -> Result<bool, ColumnarWorkerError> {
    let binding = runtime
        .control_bindings()
        .into_iter()
        .find(|binding| binding.name() == name)
        .ok_or(ColumnarWorkerError::Integrity)?;
    let control = recover_control(runtime, &binding)?;
    let Some(published) = control.published() else {
        return Ok(false);
    };
    if published.generation() != generation {
        return install_selected_after_failed_open(runtime, &binding, &control);
    }

    let published = published.clone();
    let mut expected = control;
    let mut next_mode = mode;
    for attempt_index in 0..2 {
        let result = issue_selected_failure_record(runtime, &binding, &expected, next_mode);
        if !next_mode.repeats_injected_failure() {
            next_mode = SelectedFailureRecordMode::Ordinary;
        }
        let durable = recover_control(runtime, &binding)?;
        if durable.published() == Some(&published) && durable.servable_generation().is_none() {
            abort_selected_failure_test_process_at("after-record");
            return Ok(false);
        }
        if durable.servable_generation() != Some(&published) {
            return install_selected_after_failed_open(runtime, &binding, &durable);
        }
        if attempt_index == 0 {
            if durable.source() != binding.spec().source()
                || durable.target_definition_fingerprint()
                    != binding.spec().definition_fingerprint()
                || durable.target_spec_hash() != binding.spec().hash()
                || durable.replay_limits() != binding.spec().replay_limits()
                || published.history_incarnation() != runtime.history_incarnation()
            {
                return Err(ColumnarWorkerError::Integrity);
            }
            expected = durable;
            continue;
        }
        return match result {
            Err(error) => Err(map_storage_error(error)),
            Ok(ColumnarProjectionControlWriteResultV1::Applied) => {
                Err(ColumnarWorkerError::Integrity)
            }
            Ok(ColumnarProjectionControlWriteResultV1::StateChanged) => {
                Err(ColumnarWorkerError::Unavailable)
            }
        };
    }
    Err(ColumnarWorkerError::Integrity)
}

fn install_selected_after_failed_open(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    durable: &StoredColumnarProjectionControlV1,
) -> Result<bool, ColumnarWorkerError> {
    let Some(selected) = durable.servable_generation() else {
        return Ok(false);
    };
    if durable.source() != binding.spec().source()
        || durable.target_definition_fingerprint() != binding.spec().definition_fingerprint()
        || durable.target_spec_hash() != binding.spec().hash()
        || durable.replay_limits() != binding.spec().replay_limits()
        || selected.history_incarnation() != runtime.history_incarnation()
    {
        return Err(ColumnarWorkerError::Integrity);
    }
    let engine = runtime
        .open_controlled_generation(binding, selected)
        .map_err(ColumnarWorkerError::Apply)?;
    let slot = runtime
        .engine(binding.name())
        .map_err(map_port_error)?
        .ok_or(ColumnarWorkerError::Integrity)?;
    let mut gate = slot.close_capture_gate().map_err(map_port_error)?;
    if let Some(retired) = gate
        .install_selected(engine, selected.generation())
        .map_err(map_port_error)?
    {
        runtime.defer_retirement(retired).map_err(map_port_error)?;
    }
    drop(gate);
    let _ = runtime.notifier().notify(binding.name());
    Ok(true)
}

fn issue_selected_failure_record(
    runtime: &ColumnarRuntime,
    _binding: &ColumnarControlBinding,
    expected: &StoredColumnarProjectionControlV1,
    mode: SelectedFailureRecordMode,
) -> Result<ColumnarProjectionControlWriteResultV1, StorageError> {
    match mode {
        SelectedFailureRecordMode::Ordinary => runtime.storage().record_published_failure(expected),
        #[cfg(test)]
        SelectedFailureRecordMode::StateChangedBeforeCommit => {
            Ok(ColumnarProjectionControlWriteResultV1::StateChanged)
        }
        #[cfg(test)]
        SelectedFailureRecordMode::StorageFailureBeforeCommit => {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }
        #[cfg(test)]
        SelectedFailureRecordMode::CandidateAllocationBeforeCommit => {
            let physical =
                PhysicalGenerationFingerprintV1::compute(_binding.definition().fingerprint());
            if runtime
                .storage()
                .begin_v2_candidate(expected, *physical.as_bytes())?
                != ColumnarProjectionControlWriteResultV1::Applied
            {
                return Err(StorageError::new(
                    StorageErrorKind::InvariantViolation,
                    None,
                ));
            }
            runtime.storage().record_published_failure(expected)
        }
        #[cfg(test)]
        SelectedFailureRecordMode::ControlReadUnavailableBeforeOpen
        | SelectedFailureRecordMode::RepeatedStorageFailureBeforeCommit => {
            Err(StorageError::new(StorageErrorKind::Unavailable, None))
        }
    }
}

#[cfg(test)]
fn abort_selected_failure_test_process_at(boundary: &str) {
    if std::env::var("RIFFDB_COLUMNAR_SELECTED_FAILURE_ABORT_AT").as_deref() == Ok(boundary) {
        std::process::abort();
    }
}

#[cfg(not(test))]
const fn abort_selected_failure_test_process_at(_boundary: &str) {}

fn run_columnar_pass(
    runtime: &ColumnarRuntime,
    metrics: Option<&MetricRegistry>,
    state: &mut ColumnarWorkerState,
    mut stop_before_engine: impl FnMut() -> bool,
    mut stop_before_next_page: impl FnMut() -> bool,
) -> Result<ColumnarPassOutcome, ColumnarWorkerError> {
    let _ = state;
    for (name, slot) in runtime
        .engines()
        .map_err(|_| ColumnarWorkerError::Unavailable)?
    {
        if stop_before_engine() {
            return Ok(ColumnarPassOutcome::StoppedBetweenEngines);
        }
        let _ = activate_requested_slot(runtime, &name, &slot)?;
    }
    let outcome =
        maintain_common_generations(runtime, &mut stop_before_engine, &mut stop_before_next_page)?;
    if outcome != ColumnarPassOutcome::Completed {
        return Ok(outcome);
    }

    let head = read_head(runtime)?;
    let mut max_lag = 0u64;
    #[cfg(feature = "test-fixtures")]
    let mut all_settled = true;
    for (_, slot) in runtime
        .engines()
        .map_err(|_| ColumnarWorkerError::Unavailable)?
    {
        if stop_before_engine() {
            return Ok(ColumnarPassOutcome::StoppedBetweenEngines);
        }
        let published = slot
            .with_engine(riffdb_columnar::ColumnarEngine::published_frontier_position)
            .map_err(map_port_error)?;
        if let Some(published) = published {
            if let Some(lag) = frontier_lag_sequences(published, head) {
                max_lag = max_lag.max(lag);
            }
        } else {
            #[cfg(feature = "test-fixtures")]
            if slot.lifecycle().map_err(map_port_error)? != ColumnarSlotLifecycle::Cold {
                all_settled = false;
            }
        }
    }

    if let Some(metrics) = metrics {
        metrics.set_required_gauge(RequiredGauge::ProjectionLagCommits, max_lag);
    }
    #[cfg(feature = "test-fixtures")]
    if all_settled && max_lag == 0 {
        let settled = match head {
            riffdb_types::FrontierPosition::BeforeFirst => 0,
            riffdb_types::FrontierPosition::AppliedThrough(sequence) => sequence.get(),
        };
        crate::quiescence_fixture::note_columnar_settled(settled);
    }
    Ok(ColumnarPassOutcome::Completed)
}
#[cfg(test)]
pub(crate) fn advance_one_published_v1_for_test(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
) {
    assert!(advance_v1_at_page_boundary_for_test(
        runtime,
        binding,
        || false
    ));
}

#[cfg(test)]
pub(crate) fn advance_v1_at_page_boundary_for_test(
    runtime: &ColumnarRuntime,
    binding: &ColumnarControlBinding,
    mut stop_before_next_page: impl FnMut() -> bool,
) -> bool {
    let control = recover_control(runtime, binding).expect("test control");
    matches!(
        advance_published_v1(runtime, binding, None, &control, &mut stop_before_next_page),
        Ok(true)
    )
}

#[cfg(test)]
pub(crate) fn run_one_test_pass(runtime: &ColumnarRuntime) -> bool {
    let mut state = ColumnarWorkerState::new(runtime);
    matches!(
        run_columnar_pass(runtime, None, &mut state, || false, || false),
        Ok(ColumnarPassOutcome::Completed)
    )
}

#[cfg(test)]
pub(crate) fn run_one_test_pass_stopping_before_page(runtime: &ColumnarRuntime) -> bool {
    let mut state = ColumnarWorkerState::new(runtime);
    matches!(
        run_columnar_pass(runtime, None, &mut state, || false, || true),
        Ok(ColumnarPassOutcome::AbandonedUnpublished)
    )
}

#[cfg(test)]
pub(crate) fn activate_one_test_slot(runtime: &ColumnarRuntime, name: &str) -> bool {
    let Ok(Some(slot)) = runtime.engine(name) else {
        return false;
    };
    activate_requested_slot(runtime, name, &slot).unwrap_or(false)
}

#[cfg(test)]
pub(crate) fn activate_one_test_slot_with_selected_failure_mode(
    runtime: &ColumnarRuntime,
    name: &str,
    mode: SelectedFailureRecordTestMode,
) -> bool {
    let Ok(Some(slot)) = runtime.engine(name) else {
        return false;
    };
    activate_requested_slot_controlled(runtime, name, &slot, mode).unwrap_or(false)
}

#[cfg(test)]
pub(crate) fn apply_available_for_worker_for_test(
    runtime: &ColumnarRuntime,
    engine: &mut riffdb_columnar::ColumnarEngine,
) -> Result<WorkerApplyOutcome, ColumnarError> {
    apply_v1_worker_pass(runtime, engine, || false)
}

fn read_head(runtime: &ColumnarRuntime) -> Result<FrontierPosition, ColumnarWorkerError> {
    runtime
        .read_application_head()
        .map_err(|error| match error {
            riffdb_service::ColumnarPortError::Unavailable => ColumnarWorkerError::Unavailable,
            riffdb_service::ColumnarPortError::Integrity => ColumnarWorkerError::Integrity,
        })
}

#[cfg(test)]
const fn sequences_advanced(from: FrontierPosition, to: FrontierPosition) -> u64 {
    match (from, to) {
        (FrontierPosition::BeforeFirst, FrontierPosition::AppliedThrough(to_seq)) => to_seq.get(),
        (FrontierPosition::AppliedThrough(from_seq), FrontierPosition::AppliedThrough(to_seq)) => {
            to_seq.get().saturating_sub(from_seq.get())
        }
        _ => 0,
    }
}

fn stop_requested(stop: &StopState) -> bool {
    stop.requested.lock().map_or(true, |requested| *requested)
}

fn request_stop(stop: &StopState) -> Result<(), ColumnarWorkerShutdownError> {
    let mut requested = stop
        .requested
        .lock()
        .map_err(|_| ColumnarWorkerShutdownError)?;
    *requested = true;
    stop.changed.notify_all();
    Ok(())
}

#[cfg(test)]
mod publication_tests {
    use riffdb_columnar::{ColumnarV2GenerationError, ColumnarV2StreamingError};
    use riffdb_storage_api::{
        ColumnarProjectionArtifactV1, ColumnarProjectionLayoutV1, ColumnarProjectionReplayLimitsV1,
        StorageError, StorageErrorKind, StoredColumnarProjectionControlV1,
        StoredColumnarProjectionGenerationV1,
    };
    use riffdb_types::{
        ColumnarProjectionSourceV1, ColumnarProjectionSpecHashV1, ContractLineage,
        DefinitionFingerprint, FrontierPosition,
    };

    use super::{
        ColumnarPublicationAttempt, ColumnarPublicationResolution, publication_resolution_for,
        v2_candidate_failure_reason, v2_streaming_failure_reason,
    };

    fn prepared_v2() -> (
        StoredColumnarProjectionControlV1,
        ColumnarProjectionSourceV1,
        StoredColumnarProjectionGenerationV1,
        StoredColumnarProjectionControlV1,
    ) {
        let definition = DefinitionFingerprint::from_bytes([0x11; 32]);
        let source = ColumnarProjectionSourceV1::scalar(
            ContractLineage::new("gate-test").expect("lineage"),
            definition,
        );
        let spec = ColumnarProjectionSpecHashV1::from_bytes([0x22; 32]);
        let limits = ColumnarProjectionReplayLimitsV1::new(60, 1_024, 10).expect("limits");
        let initial = StoredColumnarProjectionControlV1::initialize_fresh_v1(
            source.clone(),
            definition,
            spec,
            limits,
            1,
        )
        .expect("initial");
        let initial_candidate = initial.candidate().expect("candidate");
        let matched_frontier = FrontierPosition::AppliedThrough(
            riffdb_types::CommitSequence::new(3).expect("matched frontier"),
        );
        let v1_pointer = StoredColumnarProjectionGenerationV1::prepared_candidate(
            initial_candidate.generation(),
            ColumnarProjectionLayoutV1::V1,
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough(
                riffdb_types::CommitSequence::new(2).expect("V1 frontier"),
            ),
            1,
            ColumnarProjectionArtifactV1::new(64, [0x31; 32]).expect("V1 artifact"),
            definition,
            spec,
            None,
        )
        .expect("V1 pointer");
        let ready_v1 = initial
            .record_durable_snapshot(v1_pointer)
            .expect("prepare V1")
            .publish_prepared_generation(matched_frontier)
            .expect("publish V1");
        let physical = [0x41; 32];
        let catching_up = ready_v1.begin_v2_candidate(physical).expect("begin V2");
        let candidate = catching_up.candidate().expect("V2 candidate");
        let v2_pointer = StoredColumnarProjectionGenerationV1::prepared_candidate(
            candidate.generation(),
            ColumnarProjectionLayoutV1::V2,
            FrontierPosition::AppliedThrough(riffdb_types::CommitSequence::first()),
            matched_frontier,
            1,
            ColumnarProjectionArtifactV1::new(128, [0x51; 32]).expect("root artifact"),
            definition,
            spec,
            Some(physical),
        )
        .expect("V2 pointer");
        let prepared_control = catching_up
            .record_durable_snapshot(v2_pointer.clone())
            .expect("prepare V2");
        let published = prepared_control
            .clone()
            .publish_prepared_generation(matched_frontier)
            .expect("publish V2");
        (prepared_control, source, v2_pointer, published)
    }

    // req: PRJ-006, PRJ-008, PRJ-009, OQ-020, OQ-022, PERF-007
    #[test]
    fn publication_attempt_taxonomy_and_durable_resolution_are_closed() {
        let (prepared_control, source, prepared, published) = prepared_v2();
        assert_eq!(
            ColumnarPublicationAttempt::from_result(&Err(StorageError::new(
                StorageErrorKind::Unavailable,
                None,
            ))),
            ColumnarPublicationAttempt::StorageFailure,
            "a proved non-commit is not an unknown commit"
        );
        assert_eq!(
            ColumnarPublicationAttempt::from_result(&Err(StorageError::new(
                StorageErrorKind::CommitStatusUnknown,
                None,
            ))),
            ColumnarPublicationAttempt::UnknownCommit,
            "only the closed unknown-commit class is uncertain"
        );
        for attempt in [
            ColumnarPublicationAttempt::Applied,
            ColumnarPublicationAttempt::StateChanged,
            ColumnarPublicationAttempt::StorageFailure,
            ColumnarPublicationAttempt::UnknownCommit,
        ] {
            assert_eq!(
                publication_resolution_for(attempt, &published, &source, &prepared),
                ColumnarPublicationResolution::InstallSelectedAndAcknowledge,
                "durable exact selection, not the ambiguous attempt result, owns acknowledgement"
            );
            assert_eq!(
                publication_resolution_for(attempt, &prepared_control, &source, &prepared),
                ColumnarPublicationResolution::InstallPredecessorWithoutAcknowledgement,
                "an unselected prepared root cannot be acknowledged"
            );
        }

        let selected_corrupt = published
            .record_published_failure()
            .expect("selected corruption");
        assert_eq!(
            publication_resolution_for(
                ColumnarPublicationAttempt::StorageFailure,
                &selected_corrupt,
                &source,
                &prepared,
            ),
            ColumnarPublicationResolution::RemainClosed,
            "selected V2 corruption has no V1 fallback"
        );
    }

    // req: PRJ-008, PRJ-009
    #[test]
    fn corrupt_selected_control_has_no_servable_generation() {
        let (_, source, prepared, published) = prepared_v2();
        let selected_corrupt = published
            .record_published_failure()
            .expect("selected corruption");
        assert!(selected_corrupt.servable_generation().is_none());
        assert_eq!(
            publication_resolution_for(
                ColumnarPublicationAttempt::UnknownCommit,
                &selected_corrupt,
                &source,
                &prepared,
            ),
            ColumnarPublicationResolution::RemainClosed
        );
    }

    // req: PRJ-002, PRJ-004, PRJ-006, PRJ-010, OQ-020
    #[test]
    fn retained_tail_head_movement_publishes_actual_candidate_frontier() {
        let (prepared_control, source, prepared, _) = prepared_v2();
        let prior = prepared_control.published().expect("selected V1").clone();
        let moved_head = FrontierPosition::AppliedThrough(
            riffdb_types::CommitSequence::new(4).expect("advanced head"),
        );
        let published = prepared_control
            .publish_prepared_generation(moved_head)
            .expect("head movement does not invalidate the root");
        let selected = published.published().expect("selected V2");
        assert_eq!(selected.frontier(), prepared.frontier());
        assert!(selected.frontier() < moved_head);
        assert!(selected.frontier() > prior.frontier());
        assert_eq!(published.retention_frontier(), Some(prepared.frontier()));
        for attempt in [
            ColumnarPublicationAttempt::Applied,
            ColumnarPublicationAttempt::UnknownCommit,
        ] {
            assert_eq!(
                publication_resolution_for(attempt, &published, &source, &prepared),
                ColumnarPublicationResolution::InstallSelectedAndAcknowledge
            );
        }
    }

    // req: PRJ-002, PRJ-004, PRJ-006, PRJ-009, PRJ-010, OQ-020
    #[test]
    fn columnar_v2_enospc_before_publication_preserves_selected_generation() {
        let (prepared_control, _, _, _) = prepared_v2();
        let selected = prepared_control.published().expect("selected V1").clone();
        assert_eq!(
            v2_candidate_failure_reason(ColumnarV2GenerationError::Io),
            riffdb_storage_api::ColumnarProjectionFailureReasonV1::Storage
        );
        let degraded = prepared_control
            .record_candidate_failure(v2_candidate_failure_reason(ColumnarV2GenerationError::Io))
            .expect("record ENOSPC-class failure");
        assert_eq!(degraded.servable_generation(), Some(&selected));
        assert_eq!(degraded.published(), Some(&selected));
        assert!(degraded.candidate().is_some());
    }

    // req: PRJ-002, PRJ-004, PRJ-006, PRJ-009, PRJ-010, OQ-020
    #[test]
    fn replay_limit_failures_retain_selection_until_exact_replacement() {
        let (prepared_control, _, _, _) = prepared_v2();
        let selected = prepared_control.published().expect("selected V1").clone();
        for (error, reason) in [
            (
                ColumnarV2StreamingError::ReplayAge,
                riffdb_storage_api::ColumnarProjectionFailureReasonV1::ReplayAge,
            ),
            (
                ColumnarV2StreamingError::ReplayBytes,
                riffdb_storage_api::ColumnarProjectionFailureReasonV1::ReplayBytes,
            ),
            (
                ColumnarV2StreamingError::ReplayBacklog,
                riffdb_storage_api::ColumnarProjectionFailureReasonV1::ReplayBacklog,
            ),
        ] {
            assert_eq!(v2_streaming_failure_reason(error), Some(reason));
            let failed = prepared_control
                .clone()
                .record_candidate_failure(reason)
                .expect("accepted RecordCandidateFailure");
            assert_eq!(failed.published(), Some(&selected));
            assert_eq!(failed.servable_generation(), Some(&selected));
            assert_eq!(failed.retention_frontier(), Some(selected.frontier()));
            assert_eq!(failed.failure().expect("failure").reason(), reason);
            let failed_generation = failed.candidate().expect("failed candidate").generation();
            let replacement = failed
                .replace_failed_candidate(
                    ColumnarProjectionLayoutV1::V2,
                    prepared_control
                        .candidate()
                        .and_then(|candidate| candidate.physical_generation_fingerprint()),
                )
                .expect("exact replacement transition");
            assert_eq!(replacement.published(), Some(&selected));
            assert!(replacement.failure().is_none());
            assert!(replacement.candidate().expect("replacement").generation() > failed_generation);
        }

        let source = include_str!("columnar_worker.rs");
        let start = source
            .find("Err(error) => {")
            .expect("streaming failure arm");
        let arm = &source[start
            ..source[start..]
                .find("let frontier = generation_view")
                .map(|offset| start + offset)
                .expect("failure arm end")];
        let record = arm
            .find("record_candidate_failure")
            .expect("durable failure CAS");
        let reread = arm.find("recover_control").expect("durable reread");
        assert!(record < reread);
    }
}

/// Closed worker construction failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ColumnarWorkerStartError;

impl fmt::Display for ColumnarWorkerStartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the columnar worker could not start")
    }
}

impl std::error::Error for ColumnarWorkerStartError {}

/// Closed worker shutdown failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ColumnarWorkerShutdownError;

impl fmt::Display for ColumnarWorkerShutdownError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the columnar worker did not stop cleanly")
    }
}

impl std::error::Error for ColumnarWorkerShutdownError {}

enum ColumnarWorkerError {
    Apply(ColumnarError),
    Unavailable,
    Integrity,
}

impl fmt::Debug for ColumnarWorkerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let class = match self {
            Self::Apply(error) => {
                let _ = error;
                "apply"
            }
            Self::Unavailable => "unavailable",
            Self::Integrity => "integrity",
        };
        formatter
            .debug_struct("ColumnarWorkerError")
            .field("class", &class)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequences_advanced_counts_contiguous_catch_up() {
        assert_eq!(
            sequences_advanced(
                FrontierPosition::BeforeFirst,
                FrontierPosition::AppliedThrough(riffdb_types::CommitSequence::first())
            ),
            1
        );
        assert_eq!(
            sequences_advanced(
                FrontierPosition::AppliedThrough(riffdb_types::CommitSequence::first()),
                FrontierPosition::AppliedThrough(
                    riffdb_types::CommitSequence::new(5).expect("sequence")
                )
            ),
            4
        );
    }

    #[test]
    fn worker_errors_never_render_sources() {
        assert_eq!(
            format!("{:?}", ColumnarWorkerError::Integrity),
            "ColumnarWorkerError { class: \"integrity\" }"
        );
    }

    // req: PRJ-004, PRJ-009, OQ-020
    #[test]
    fn production_v2_worker_uses_streaming_rebuild_without_generation_wide_expected_maps() {
        let source = include_str!("columnar_worker.rs");
        let start = source
            .find("fn prepare_v2_candidate")
            .expect("V2 candidate worker");
        let end = source[start..]
            .find("const fn v2_streaming_failure_reason")
            .map(|offset| start + offset)
            .expect("V2 candidate boundary");
        let candidate = &source[start..end];
        assert!(candidate.contains("prepare_streaming"));
        assert!(!candidate.contains("ColumnarSnapshotRebuild"));
        assert!(!candidate.contains("published_snapshot"));
        assert!(!candidate.contains("let expected"));
    }

    // req: PERF-007, PERF-008, PERF-019
    #[test]
    fn columnar_activation_shutdown_abandons_without_stop_caused_publication() {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker =
            RunningColumnarWorker::start_boundary_barrier_test_worker(entered_tx, release_rx);
        entered_rx.recv().expect("worker reached page boundary");

        let stop = Arc::clone(&worker.stop);
        let releaser = thread::spawn(move || {
            let mut requested = stop.requested.lock().expect("stop lock");
            while !*requested {
                requested = stop.changed.wait(requested).expect("stop wait");
            }
            release_tx.send(()).expect("release page boundary");
        });

        assert_eq!(
            worker.shutdown().expect("bounded worker shutdown"),
            ColumnarWorkerShutdownObservation::AbandonedUnpublished
        );
        releaser.join().expect("join deterministic releaser");
    }

    // req: PERF-007, PERF-008, PERF-019
    #[test]
    fn shutdown_observation_is_fixed_and_redaction_safe() {
        let observations = [
            ColumnarWorkerShutdownObservation::BetweenPasses,
            ColumnarWorkerShutdownObservation::AbandonedUnpublished,
            ColumnarWorkerShutdownObservation::Failed,
        ];
        assert_eq!(
            observations.map(ColumnarWorkerShutdownObservation::as_str),
            ["between_passes", "abandoned_unpublished", "failed"]
        );
        assert_eq!(format!("{:?}", observations[0]), "between_passes");
        assert_eq!(format!("{:?}", observations[1]), "abandoned_unpublished");
        assert_eq!(format!("{:?}", observations[2]), "failed");
    }

    // req: STO-030, STO-031, PRJ-002, PRJ-004, DRV-002, PERF-019
    #[test]
    fn cold_columnar_projection_advances_durable_retention_frontier_without_activating_slot() {
        let (runtime, _scope) =
            crate::columnar_adapter::tests::board_runtime("cold-retention-advance");
        for seq in 1..=5_u64 {
            crate::columnar_adapter::tests::append_board_ticket_for_worker_at(
                &runtime,
                riffdb_types::CommitSequence::new(seq).expect("commit sequence"),
                u8::try_from(0x40 + seq).expect("ticket seed"),
            );
        }
        let binding = runtime
            .control_bindings()
            .into_iter()
            .find(|b| b.name() == "ticket_board")
            .expect("ticket_board binding");
        let slot = runtime
            .engine("ticket_board")
            .expect("engine lookup")
            .expect("ticket_board slot");

        // Without retention catch-up demand, a cold slot remains untouched at BeforeFirst.
        assert!(run_one_test_pass(&runtime));
        let initial_control = recover_control(&runtime, &binding).expect("recover initial control");
        assert_eq!(
            initial_control.retention_frontier(),
            Some(FrontierPosition::BeforeFirst)
        );
        assert_eq!(slot.lifecycle(), Ok(ColumnarSlotLifecycle::Cold));
        assert_eq!(runtime.lifecycle_observation().activations(), 0);
        assert_eq!(runtime.lifecycle_observation().population_passes(), 0);

        // Request retention catch-up for retained_sequences = 2 (head = 5 -> target = 3).
        assert!(runtime.request_retention_catchup_for_window(
            std::num::NonZeroU64::new(2).expect("nonzero retain")
        ));
        assert!(run_one_test_pass(&runtime));

        let v1_control = recover_control(&runtime, &binding).expect("recover V1 control");
        assert_eq!(
            v1_control.retention_frontier(),
            Some(FrontierPosition::AppliedThrough(
                riffdb_types::CommitSequence::new(5).expect("sequence 5")
            ))
        );
        assert_eq!(slot.lifecycle(), Ok(ColumnarSlotLifecycle::Cold));
        assert_eq!(slot.with_engine(|_| ()), Ok(None));
        assert_eq!(runtime.lifecycle_observation().activations(), 0);
        assert_eq!(runtime.lifecycle_observation().population_passes(), 0);

        // Append commits 6..=8 and request catch-up again (head = 8 -> target = 6).
        for seq in 6..=8_u64 {
            crate::columnar_adapter::tests::append_board_ticket_for_worker_at(
                &runtime,
                riffdb_types::CommitSequence::new(seq).expect("commit sequence"),
                u8::try_from(0x40 + seq).expect("ticket seed"),
            );
        }
        assert!(runtime.request_retention_catchup_for_window(
            std::num::NonZeroU64::new(2).expect("nonzero retain")
        ));
        for _ in 0..4 {
            let current = recover_control(&runtime, &binding).expect("recover control");
            if !runtime.retention_catchup_needed(&current) {
                break;
            }
            assert!(run_one_test_pass(&runtime));
        }

        let advanced_control =
            recover_control(&runtime, &binding).expect("recover advanced control");
        assert_eq!(
            advanced_control.retention_frontier(),
            Some(FrontierPosition::AppliedThrough(
                riffdb_types::CommitSequence::new(8).expect("sequence 8")
            ))
        );
        assert!(advanced_control.servable_generation().is_some());
        assert_eq!(slot.lifecycle(), Ok(ColumnarSlotLifecycle::Cold));
        assert_eq!(slot.with_engine(|_| ()), Ok(None));
        assert_eq!(runtime.lifecycle_observation().activations(), 0);
        assert_eq!(runtime.lifecycle_observation().population_passes(), 0);

        // Subsequent semantic demand activates the slot directly from the published artifact.
        assert_eq!(runtime.request_activation(&slot), Ok(true));
        assert!(activate_one_test_slot(&runtime, "ticket_board"));
        assert_eq!(slot.lifecycle(), Ok(ColumnarSlotLifecycle::Active));
        assert_eq!(
            slot.with_engine(riffdb_columnar::ColumnarEngine::published_frontier_position),
            Ok(Some(FrontierPosition::AppliedThrough(
                riffdb_types::CommitSequence::new(8).expect("sequence 8")
            )))
        );
    }

    // req: STO-030, STO-031, PRJ-002, PRJ-004, DRV-001, DRV-002, DRV-004, PERF-019
    #[test]
    fn online_retention_with_unconfigured_outbox_and_cold_columnar_projection_prunes_history() {
        let config_dir = tempfile::tempdir().expect("config tempdir");
        let hold_config = crate::config::ServerConfig::parse(Vec::<std::ffi::OsString>::new())
            .expect("default hold config");
        assert!(hold_config.databases()[0].outbox().is_none());
        assert!(hold_config.databases()[0].effective_outbox().is_none());

        let toml_path = config_dir.path().join("retention.toml");
        std::fs::write(
            &toml_path,
            "[maintenance.retention]\nretained_sequences = 2\nsequences_per_epoch = 64\n",
        )
        .expect("write retention config");
        let parsed = crate::config::ServerConfig::parse_config_file(&toml_path, config_dir.path())
            .expect("parse retention config without [maintenance.outbox]");
        let db_cfg = &parsed.databases()[0];
        assert!(db_cfg.outbox().is_none());
        assert_eq!(
            db_cfg.effective_outbox(),
            Some(crate::config::ConfiguredOutbox::DurableLocal {
                directory: db_cfg.default_outbox_root(),
                quota: std::num::NonZeroU64::new(
                    crate::config::DEFAULT_AUTO_OUTBOX_ARCHIVE_QUOTA_BYTES
                )
                .expect("nonzero quota"),
            })
        );
        assert!(
            db_cfg
                .default_outbox_root()
                .as_os_str()
                .as_encoded_bytes()
                .ends_with(b".riffoutbox")
        );

        let (runtime, scope) =
            crate::columnar_adapter::tests::board_runtime("auto-outbox-cold-columnar-retention");
        for seq in 1..=5_u64 {
            crate::columnar_adapter::tests::append_board_ticket_for_worker_at(
                &runtime,
                riffdb_types::CommitSequence::new(seq).expect("commit sequence"),
                u8::try_from(0x50 + seq).expect("ticket seed"),
            );
        }
        let binding = runtime
            .control_bindings()
            .into_iter()
            .find(|b| b.name() == "ticket_board")
            .expect("ticket_board binding");
        let slot = runtime
            .engine("ticket_board")
            .expect("engine lookup")
            .expect("ticket_board slot");
        assert_eq!(slot.lifecycle(), Ok(ColumnarSlotLifecycle::Cold));

        // Before cold columnar catch-up runs, online retention is fenced by ProjectionDurableFrontier.
        let probe_lane = runtime
            .storage()
            .online_retention_lane()
            .expect("probe retention lane");
        assert_eq!(
            probe_lane
                .step(
                    std::num::NonZeroU64::new(2).expect("retain 2"),
                    std::num::NonZeroU64::new(256).expect("budget 256"),
                )
                .expect("probe step"),
            riffdb_storage_redb::OnlineRetentionStep::Held(
                riffdb_storage_redb::OnlineRetentionHold::Fenced(
                    riffdb_storage_api::RetentionFenceBinding::ProjectionDurableFrontier,
                ),
            )
        );
        assert_eq!(
            riffdb_storage_api::ColumnarProjectionRetentionRepository::retention_watermark_sequence(
                runtime.storage()
            )
            .expect("initial watermark"),
            0
        );

        // Start the auto-provisioned local outbox worker (<database_path>.riffoutbox),
        // the columnar worker, and the online retention lane with columnar catch-up.
        let auto_outbox_dir = scope.path().join("db.redb.riffoutbox");
        assert!(!auto_outbox_dir.exists());
        let clocks = crate::clocks::ProductionWallClocks::new();
        let outbox_health = crate::outbox_adapter::NoDestinationOutboxHealth::new(
            crate::operational_status::OutboxRecoveryReadiness::Degraded,
        );
        outbox_health.mark_destination_configured();
        let mut outbox_worker = crate::outbox_worker::RunningLocalOutbox::start(
            crate::config::ConfiguredOutbox::DurableLocal {
                directory: auto_outbox_dir.clone(),
                quota: std::num::NonZeroU64::new(
                    crate::config::DEFAULT_AUTO_OUTBOX_ARCHIVE_QUOTA_BYTES,
                )
                .expect("nonzero quota"),
            },
            runtime.storage().clone(),
            clocks.outbox(),
            riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1, [0x11; 10])
                .expect("db id"),
            std::num::NonZeroU64::MIN,
            outbox_health,
            None,
        );

        let columnar_worker =
            RunningColumnarWorker::start(Arc::clone(&runtime), None).expect("start columnar");

        struct NoopIncidents;
        impl riffdb_errors::IncidentIdSource for NoopIncidents {
            fn next_incident_id(
                &self,
            ) -> Result<riffdb_types::IncidentId, riffdb_errors::IncidentIdSourceError>
            {
                riffdb_types::IncidentId::from_bytes([
                    0x01, 0x9b, 0xf6, 0xaa, 0xa6, 0x40, 0x7d, 0xe6, 0x89, 0xc9, 0x8a, 0x7f, 0x70,
                    0xbb, 0xbd, 0x61,
                ])
                .map_err(|_| riffdb_errors::IncidentIdSourceError)
            }
        }
        struct NoopDiagnostics;
        impl riffdb_service::ServiceDiagnostics for NoopDiagnostics {
            fn record_internal(&self, _error: riffdb_errors::InternalError) {}
        }
        let key = riffdb_storage_api::ReadableDigestKey::v1(
            riffdb_types::DigestKeyId::new(1).expect("key 1"),
        );
        let validation_inputs = riffdb_storage_api::StartupValidationInputs::new(
            riffdb_types::Timestamp::new(1_700_000_000, 0).expect("ts"),
            riffdb_storage_api::ReadableCapabilityDigestInventory::new(vec![key]).expect("cap"),
            riffdb_storage_api::ReadableIdempotencyDigestInventory::new(vec![key]).expect("idem"),
        );
        let mut retention_lane =
            crate::retention_worker::RunningRetentionLane::start_with_columnar(
                crate::config::RetentionConfig::for_test(
                    crate::config::RetentionTarget::RetainSequences(
                        std::num::NonZeroU64::new(2).expect("retain 2"),
                    ),
                    std::num::NonZeroU64::new(64).expect("budget 64"),
                ),
                runtime
                    .storage()
                    .online_retention_lane()
                    .expect("retention lane"),
                crate::retention_worker::RetentionLaneFailureSinks {
                    incident_ids: Arc::new(NoopIncidents),
                    diagnostics: Arc::new(NoopDiagnostics),
                    observability: None,
                },
                validation_inputs,
                Some(Arc::clone(&runtime)),
            )
            .expect("start retention lane");

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while
            riffdb_storage_api::ColumnarProjectionRetentionRepository::retention_watermark_sequence(
                runtime.storage(),
            )
            .expect("watermark")
                < 3
        {
            assert!(
                std::time::Instant::now() < deadline,
                "online retention lane did not advance watermark to 3 within deadline; observation={:?}",
                retention_lane.observation()
            );
            thread::yield_now();
        }

        assert_eq!(
            riffdb_storage_api::ColumnarProjectionRetentionRepository::retention_watermark_sequence(
                runtime.storage()
            )
            .expect("pruned watermark"),
            3
        );
        assert!(auto_outbox_dir.join("archive.redb").is_file());
        let advanced_control =
            recover_control(&runtime, &binding).expect("recover advanced control");
        assert_eq!(
            advanced_control.retention_frontier(),
            Some(FrontierPosition::AppliedThrough(
                riffdb_types::CommitSequence::new(5).expect("sequence 5")
            ))
        );
        assert_eq!(slot.lifecycle(), Ok(ColumnarSlotLifecycle::Cold));
        assert_eq!(
            columnar_worker.status().readiness(),
            ColumnarWorkerReadiness::Ready
        );
        assert_eq!(slot.with_engine(|_| ()), Ok(None));
        assert_eq!(runtime.lifecycle_observation().activations(), 0);
        assert_eq!(runtime.lifecycle_observation().population_passes(), 0);

        retention_lane.shutdown();
        columnar_worker.shutdown().expect("shutdown columnar");
        outbox_worker.shutdown();
    }
}
