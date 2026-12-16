#![expect(
    clippy::expect_used,
    reason = "a running projection worker retains one task and its fixed recovery page is nonzero"
)]

//! Bounded owner for projection recovery and contiguous live catch-up.

use std::collections::BTreeSet;
use std::fmt;
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use riffdb_catalog::{
    ActiveCatalogSnapshot, CatalogError, ResolvedProjectionPlan, ValidatedMigrationPlan,
};
use riffdb_commit::{
    MigrationProjectionBuildObservation, MigrationProjectionBuildPort, MigrationProjectionError,
};
use riffdb_projection::{
    ProjectionBatchBuilder, ProjectionController, ProjectionCoreError, ProjectionCoreErrorKind,
    ProjectionEvaluationError, ProjectionInitializationResult, ProjectionNotifier,
    ProjectionRecoveryError, ProjectionRecoveryOutcome, ProjectionSchemaRegistry,
    evaluate_projection_commit, validate_and_recover_projection_generation,
};
use riffdb_storage_api::{
    AuthoritativeScanReader, CatalogRepository, CheckedProjectionSchema, CommitScanPageV1,
    CommitScanRequest, ProjectionApplyBatchResult, ProjectionApplySnapshotReader,
    ProjectionControlResult, ProjectionFailureCodeV1, ProjectionGenerationPosition,
    ProjectionLifecycleV1, ProjectionMutationRepository, ProjectionQueryReader,
    ProjectionRecoveryPageLimit, StorageError, StorageScanLimit, StoredProjectionControlV1,
};
use riffdb_storage_redb::RedbMigrationProjectionPorts;
use riffdb_types::{CommitSequence, FrontierPosition, ProjectionGeneration, ProjectionIdentity};

use crate::storage::SharedRedbOperationalPorts;

#[path = "projection_worker_repository.rs"]
mod repository;
use repository::ProjectionWorkerRepository;

const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(25);
// Seven complete 64-member batches fit beneath the storage scan's 500-row cap.
// Avoid a partial batch at every source-page boundary during fitting catch-up.
const COMMIT_SCAN_ROWS: u16 = 448;
const RECOVERY_PAGE_ROWS: u16 = 500;
const MAX_CONTROL_TRANSITIONS_PER_PASS: usize = 32;

/// Projection-owned fresh-generation builder for one private migration stage.
pub(crate) struct MigrationProjectionBuilder<'plan> {
    plan: &'plan ValidatedMigrationPlan,
    ports: Option<RedbMigrationProjectionPorts>,
}

impl<'plan> MigrationProjectionBuilder<'plan> {
    pub(crate) fn new(
        plan: &'plan ValidatedMigrationPlan,
        ports: RedbMigrationProjectionPorts,
    ) -> Self {
        Self {
            plan,
            ports: Some(ports),
        }
    }
}

impl MigrationProjectionBuildPort for MigrationProjectionBuilder<'_> {
    fn rebuild_projection(
        &mut self,
        projection: riffdb_types::ProjectionId,
        frontier: Option<CommitSequence>,
    ) -> Result<MigrationProjectionBuildObservation, MigrationProjectionError> {
        let resolved = self
            .plan
            .resolve_candidate_projection(projection)
            .map_err(|_| MigrationProjectionError::BuildFailed)?;
        let schema = self
            .plan
            .candidate()
            .bundle()
            .bound_projection_group_schema(projection)
            .map(CheckedProjectionSchema::new)
            .ok_or(MigrationProjectionError::BuildFailed)?;
        let ports = self
            .ports
            .take()
            .ok_or(MigrationProjectionError::BuildFailed)?;
        let registry = ProjectionSchemaRegistry::new(vec![schema.clone()])
            .map_err(|_| MigrationProjectionError::BuildFailed)?;
        let notifier = ProjectionNotifier::from_registry(&registry);
        let mut controller = ProjectionController::new(ports, notifier);
        let result = rebuild_migration_projection(&mut controller, &resolved, &schema, frontier);
        self.ports = Some(controller.into_parts().0);
        result
    }
}

/// Closed process-local worker state used by aggregate health.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProjectionWorkerReadiness {
    Starting,
    Ready,
    Degraded,
    Stopped,
}

/// Cloneable observation handle with no worker or storage authority.
#[derive(Clone)]
pub(crate) struct ProjectionWorkerStatus {
    state: Arc<AtomicU8>,
}

impl ProjectionWorkerStatus {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(0)),
        }
    }

    pub(crate) fn publish(&self, readiness: ProjectionWorkerReadiness) {
        self.state.store(
            match readiness {
                ProjectionWorkerReadiness::Starting => 0,
                ProjectionWorkerReadiness::Ready => 1,
                ProjectionWorkerReadiness::Degraded => 2,
                ProjectionWorkerReadiness::Stopped => 3,
            },
            Ordering::Release,
        );
    }

    /// Returns the most recent bounded worker classification.
    pub(crate) fn readiness(&self) -> ProjectionWorkerReadiness {
        match self.state.load(Ordering::Acquire) {
            0 => ProjectionWorkerReadiness::Starting,
            1 => ProjectionWorkerReadiness::Ready,
            2 => ProjectionWorkerReadiness::Degraded,
            _ => ProjectionWorkerReadiness::Stopped,
        }
    }
}

impl fmt::Debug for ProjectionWorkerStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProjectionWorkerStatus")
            .field("readiness", &self.readiness())
            .finish()
    }
}

struct StopState {
    requested: Mutex<bool>,
    changed: Condvar,
    interrupted: AtomicBool,
}

/// Owning guard for the one projection recovery/catch-up thread.
#[must_use = "the projection worker must be explicitly stopped and joined"]
pub(crate) struct RunningProjectionWorker {
    stop: Arc<StopState>,
    task: Option<JoinHandle<()>>,
    status: ProjectionWorkerStatus,
}

impl RunningProjectionWorker {
    /// Starts one bounded worker over the already validated storage authority.
    pub(crate) fn start(
        storage: SharedRedbOperationalPorts,
        notifier: ProjectionNotifier,
    ) -> Result<Self, ProjectionWorkerStartError> {
        let stop = Arc::new(StopState {
            requested: Mutex::new(false),
            changed: Condvar::new(),
            interrupted: AtomicBool::new(false),
        });
        let storage = ProjectionWorkerRepository::new(storage, Arc::clone(&stop));
        let status = ProjectionWorkerStatus::new();
        let worker_stop = Arc::clone(&stop);
        let worker_status = status.clone();
        let task = thread::Builder::new()
            .name("riffdb-projection".to_owned())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                struct PublishStoppedGuard(ProjectionWorkerStatus);
                impl Drop for PublishStoppedGuard {
                    fn drop(&mut self) {
                        self.0.publish(ProjectionWorkerReadiness::Stopped);
                    }
                }
                let _stopped_guard = PublishStoppedGuard(worker_status.clone());
                let mut state = ProjectionWorkerState::default();
                loop {
                    if stop_requested(&worker_stop) {
                        break;
                    }
                    let result = run_projection_pass(&storage, &notifier, &mut state);
                    if !finish_projection_pass(
                        result.as_ref().map(|_| ()),
                        &worker_stop,
                        &worker_status,
                    ) {
                        break;
                    }
                    if wait_for_stop(&worker_stop, WORKER_POLL_INTERVAL) {
                        break;
                    }
                }
            })
            .map_err(|_| ProjectionWorkerStartError)?;
        Ok(Self {
            stop,
            task: Some(task),
            status,
        })
    }

    /// Returns a least-authority aggregate-health observation handle.
    pub(crate) fn status(&self) -> ProjectionWorkerStatus {
        self.status.clone()
    }

    /// Requests termination and joins the worker before storage can be dropped.
    pub(crate) fn shutdown(mut self) -> Result<(), ProjectionWorkerShutdownError> {
        request_stop(&self.stop)?;
        let task = self
            .task
            .take()
            .expect("a running projection worker retains one task");
        task.join().map_err(|_| ProjectionWorkerShutdownError)?;
        if self.status.readiness() == ProjectionWorkerReadiness::Stopped {
            Ok(())
        } else {
            Err(ProjectionWorkerShutdownError)
        }
    }
}

impl fmt::Debug for RunningProjectionWorker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RunningProjectionWorker([DERIVED_AUTHORITY])")
    }
}

// Returns false only when this worker deliberately refused its next operation
// after Stop. Partial validation publishes neither Ready nor Degraded.
fn finish_projection_pass(
    result: Result<(), &ProjectionWorkerError>,
    stop: &StopState,
    status: &ProjectionWorkerStatus,
) -> bool {
    match result {
        Ok(()) => status.publish(ProjectionWorkerReadiness::Ready),
        Err(error) if error.is_own_stop(stop) => return false,
        Err(error) if error.is_transient_writer_backpressure() => {
            // A durable journal frame can be awaiting bounded publication.
            // Derived work retries on its next pass; authoritative readiness
            // and the existing storage-error classification stay unchanged.
        }
        Err(error) => {
            tracing::warn!(error = ?error, "projection worker pass degraded");
            status.publish(ProjectionWorkerReadiness::Degraded);
        }
    }
    true
}

#[derive(Default)]
struct ProjectionWorkerState {
    validated: BTreeSet<ProjectionIdentity>,
    active: Option<ActiveCatalogSnapshot>,
}

fn run_projection_pass(
    storage: &ProjectionWorkerRepository<SharedRedbOperationalPorts>,
    notifier: &ProjectionNotifier,
    state: &mut ProjectionWorkerState,
) -> Result<(), ProjectionWorkerError> {
    let pointer = storage
        .read_active_catalog()
        .map_err(ProjectionWorkerError::Storage)?;
    let active = match (pointer.as_ref(), state.active.as_ref()) {
        (Some(pointer), Some(active)) if active.pointer() == pointer => Some(active.clone()),
        (None, None) => None,
        _ => {
            let active =
                ActiveCatalogSnapshot::read(storage).map_err(ProjectionWorkerError::Catalog)?;
            state.active = active.clone();
            active
        }
    };
    let Some(active) = active else {
        let registry =
            ProjectionSchemaRegistry::new(Vec::new()).map_err(ProjectionWorkerError::Projection)?;
        notifier
            .synchronize_registry(&registry)
            .map_err(ProjectionWorkerError::Projection)?;
        state.validated.clear();
        return Ok(());
    };
    let registry = registry_for(&active)?;
    notifier
        .synchronize_registry(&registry)
        .map_err(ProjectionWorkerError::Projection)?;
    state
        .validated
        .retain(|identity| registry.get(identity).is_some());

    let mut first_error = None;
    for schema in registry.iter().cloned() {
        let result = active
            .resolve_projection(schema.identity())
            .map_err(ProjectionWorkerError::Catalog)
            .and_then(|resolved| {
                drive_projection(storage.clone(), notifier.clone(), &resolved, schema, state)
            });
        if let Err(err) = result
            && first_error.is_none()
        {
            first_error = Some(err);
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    #[cfg(feature = "test-fixtures")]
    {
        let mut all_caught_up = true;
        let mut settled_head: Option<u64> = None;
        for schema in registry.iter() {
            match storage.read_projection_status(schema.identity()) {
                Ok(status) => {
                    let auth = match status.authoritative_head() {
                        FrontierPosition::BeforeFirst => 0,
                        FrontierPosition::AppliedThrough(sequence) => sequence.get(),
                    };
                    let applied =
                        status
                            .published()
                            .map_or(0, |published| match published.frontier() {
                                FrontierPosition::BeforeFirst => 0,
                                FrontierPosition::AppliedThrough(sequence) => sequence.get(),
                            });
                    if applied < auth {
                        all_caught_up = false;
                    } else {
                        settled_head = Some(settled_head.map_or(applied, |cur| cur.min(applied)));
                    }
                }
                Err(_) => {
                    all_caught_up = false;
                }
            }
        }
        if all_caught_up && let Some(head) = settled_head {
            crate::quiescence_fixture::note_projection_settled(head);
        }
    }
    Ok(())
}

fn registry_for(
    active: &ActiveCatalogSnapshot,
) -> Result<ProjectionSchemaRegistry, ProjectionWorkerError> {
    let bundle = active.bundle().bundle();
    let schemas = bundle
        .projections()
        .iter()
        .map(|projection| {
            bundle
                .bound_projection_group_schema(projection.projection_id())
                .map(CheckedProjectionSchema::new)
                .ok_or(ProjectionWorkerError::Integrity)
        })
        .collect::<Result<Vec<_>, _>>()?;
    ProjectionSchemaRegistry::new(schemas).map_err(ProjectionWorkerError::Projection)
}

fn drive_projection<R>(
    storage: R,
    notifier: ProjectionNotifier,
    resolved: &ResolvedProjectionPlan,
    schema: CheckedProjectionSchema,
    state: &mut ProjectionWorkerState,
) -> Result<(), ProjectionWorkerError>
where
    R: AuthoritativeScanReader
        + ProjectionQueryReader
        + ProjectionMutationRepository
        + riffdb_storage_api::ProjectionApplySnapshotReader
        + riffdb_storage_api::ProjectionRecoveryRepository
        + CatalogRepository,
{
    let identity = schema.identity().clone();
    let mut controller = ProjectionController::new(storage, notifier);
    for _ in 0..MAX_CONTROL_TRANSITIONS_PER_PASS {
        let status = controller
            .repository()
            .read_projection_status(&identity)
            .map_err(ProjectionWorkerError::Storage)?;
        if status.published().is_none() && status.candidate().is_none() {
            match controller
                .initialize(schema.clone())
                .map_err(ProjectionWorkerError::Projection)?
            {
                ProjectionInitializationResult::Initialized(_)
                | ProjectionInitializationResult::Existing(_)
                | ProjectionInitializationResult::StateChanged => continue,
            }
        }

        if !state.validated.contains(&identity) {
            match validate_retained_generations(&mut controller, resolved, &schema, &status)? {
                ValidationProgress::Clean => {
                    state.validated.insert(identity.clone());
                }
                ValidationProgress::StateChanged => continue,
            }
        }

        let status = controller
            .repository()
            .read_projection_status(&identity)
            .map_err(ProjectionWorkerError::Storage)?;
        match status.lifecycle() {
            ProjectionLifecycleV1::Building => {
                let _ = controller
                    .start_initial_catch_up(&identity)
                    .map_err(ProjectionWorkerError::Projection)?;
            }
            ProjectionLifecycleV1::CatchingUp => {
                let candidate = status.candidate().ok_or(ProjectionWorkerError::Integrity)?;
                if candidate.frontier() == FrontierPosition::BeforeFirst {
                    let control = control_from_status(&status)?;
                    match controller
                        .repository_mut()
                        .seed_candidate_from_authoritative_source(&schema, &control)
                        .map_err(ProjectionWorkerError::Storage)?
                    {
                        riffdb_storage_api::ProjectionSeedResult::Seeded { .. }
                        | riffdb_storage_api::ProjectionSeedResult::StateChanged => continue,
                        riffdb_storage_api::ProjectionSeedResult::NoSource => {}
                    }
                }
                let generation = candidate.generation();
                match apply_generation(&mut controller, resolved, &schema, generation)? {
                    ApplyProgress::StateChanged => continue,
                    ApplyProgress::WaitingForSource => return Ok(()),
                    ApplyProgress::CaughtUp => {}
                }
                publish_candidate_allowing_head_advance(&mut controller, &identity)?;
            }
            ProjectionLifecycleV1::Ready => {
                let _ = controller
                    .repository_mut()
                    .collect_retired_projection_generations(&identity)
                    .map_err(ProjectionWorkerError::Storage)?;
                let published = status.published().ok_or(ProjectionWorkerError::Integrity)?;
                let generation = published.generation();
                // D17 / D18 rollover: allocate a fresh candidate seeded from a newer
                // authoritative source when the live generation tail reaches the
                // rollover trigger (32,768 commits) or online retention needs to
                // prune past this generation's base.
                let current_base = controller
                    .repository()
                    .read_generation_source_base_frontier(&schema, generation)
                    .map_err(ProjectionWorkerError::Storage)?
                    .map_or(0, riffdb_types::CommitSequence::get);
                if let Some(selected_seq) = controller
                    .repository()
                    .read_selected_source_applied_through(&identity)
                    .map_err(ProjectionWorkerError::Storage)?
                    && selected_seq.get() > current_base
                {
                    let published_seq = match published.frontier() {
                        FrontierPosition::BeforeFirst => 0,
                        FrontierPosition::AppliedThrough(seq) => seq.get(),
                    };
                    let tail = published_seq.saturating_sub(current_base);
                    let demand = controller.repository().retention_rollover_demand();
                    if tail >= riffdb_storage_api::PROJECTION_SOURCE_ROLLOVER_TAIL
                        || demand > current_base
                    {
                        let _ = controller
                            .allocate_rebuild(&identity)
                            .map_err(ProjectionWorkerError::Projection)?;
                        continue;
                    }
                }
                match apply_generation(&mut controller, resolved, &schema, generation) {
                    Ok(ApplyProgress::CaughtUp | ApplyProgress::WaitingForSource) => return Ok(()),
                    Ok(ApplyProgress::StateChanged) => continue,
                    Err(ProjectionWorkerError::Storage(error))
                        if error.kind() == riffdb_storage_api::StorageErrorKind::LimitExceeded =>
                    {
                        // D17 apply refusal at MAX_PROJECTION_GENERATION_TAIL: roll over
                        // immediately if a strictly newer covering source is available.
                        if controller
                            .repository()
                            .read_selected_source_applied_through(&identity)
                            .map_err(ProjectionWorkerError::Storage)?
                            .is_some_and(|selected_seq| selected_seq.get() > current_base)
                        {
                            let _ = controller
                                .allocate_rebuild(&identity)
                                .map_err(ProjectionWorkerError::Projection)?;
                            continue;
                        }
                        return Err(ProjectionWorkerError::Storage(error));
                    }
                    Err(error) => return Err(error),
                }
            }
            ProjectionLifecycleV1::Rebuilding => {
                let published = status
                    .published()
                    .map(ProjectionGenerationPosition::generation)
                    .ok_or(ProjectionWorkerError::Integrity)?;
                let candidate_pos = status.candidate().ok_or(ProjectionWorkerError::Integrity)?;
                if candidate_pos.frontier() == FrontierPosition::BeforeFirst {
                    let control = control_from_status(&status)?;
                    match controller
                        .repository_mut()
                        .seed_candidate_from_authoritative_source(&schema, &control)
                        .map_err(ProjectionWorkerError::Storage)?
                    {
                        riffdb_storage_api::ProjectionSeedResult::Seeded { .. }
                        | riffdb_storage_api::ProjectionSeedResult::StateChanged => continue,
                        riffdb_storage_api::ProjectionSeedResult::NoSource => {}
                    }
                }
                let candidate = candidate_pos.generation();
                let published_suspended = status.published_apply_mode()
                    == Some(riffdb_storage_api::PublishedApplyModeV1::Suspended);
                let published_progressed = if published_suspended {
                    false
                } else {
                    match apply_generation(&mut controller, resolved, &schema, published) {
                        Ok(ApplyProgress::StateChanged) => true,
                        Ok(ApplyProgress::CaughtUp | ApplyProgress::WaitingForSource) => false,
                        Err(ProjectionWorkerError::Storage(error))
                            if error.kind()
                                == riffdb_storage_api::StorageErrorKind::LimitExceeded =>
                        {
                            // D17: published generation hit its tail cap while rollover is
                            // already underway; keep advancing the replacement candidate.
                            false
                        }
                        Err(error) => return Err(error),
                    }
                };
                if published_progressed {
                    continue;
                }
                match apply_generation(&mut controller, resolved, &schema, candidate)? {
                    ApplyProgress::StateChanged => continue,
                    ApplyProgress::WaitingForSource => return Ok(()),
                    ApplyProgress::CaughtUp => {}
                }
                publish_candidate_allowing_head_advance(&mut controller, &identity)?;
            }
            ProjectionLifecycleV1::Degraded => {
                state.validated.remove(&identity);
                if status.failure().is_some_and(|failure| {
                    matches!(
                        failure.code(),
                        ProjectionFailureCodeV1::MissingCommit
                            | ProjectionFailureCodeV1::SourceUnavailable
                    )
                }) && rebuild_blocked_by_pruned_history(controller.repository(), &status)?
                {
                    tracing::warn!(
                        projection_id = %identity.projection_id(),
                        "marking degraded projection invalid because pruned commit history blocks fresh rebuild"
                    );
                    let _ = controller
                        .mark_invalid(&identity)
                        .map_err(ProjectionWorkerError::Projection)?;
                    continue;
                }
                let _ = controller
                    .recover_degraded(&identity)
                    .map_err(ProjectionWorkerError::Projection)?;
            }
            ProjectionLifecycleV1::Invalid => return Ok(()),
        }
    }
    Err(ProjectionWorkerError::TransitionLimit)
}

/// Reusable state for driving follower, bootstrap, or archive-restore projections
/// on `<db>.derived` through the same source-aware state machine as the primary
/// projection worker (`ADR-0392` decisions 10–13, 15).
#[derive(Default)]
pub(crate) struct SidecarProjectionDriverState {
    inner: ProjectionWorkerState,
}

/// Drives one projection identity on `<db>.derived` (seeding from replicated
/// authoritative sources, replaying retained tail, validating under D14, and
/// recovering under D20), preserving typed storage error kinds without
/// collapsing them into corruption.
pub(crate) fn drive_sidecar_projection<R>(
    storage: R,
    resolved: &ResolvedProjectionPlan,
    schema: CheckedProjectionSchema,
    state: &mut SidecarProjectionDriverState,
) -> Result<(), StorageError>
where
    R: AuthoritativeScanReader
        + ProjectionQueryReader
        + ProjectionMutationRepository
        + riffdb_storage_api::ProjectionApplySnapshotReader
        + riffdb_storage_api::ProjectionRecoveryRepository
        + CatalogRepository,
{
    let registry = ProjectionSchemaRegistry::new(vec![schema.clone()])
        .map_err(|error| map_projection_worker_error(ProjectionWorkerError::Projection(error)))?;
    let notifier = ProjectionNotifier::from_registry(&registry);
    drive_projection(storage, notifier, resolved, schema, &mut state.inner)
        .map_err(map_projection_worker_error)
}

pub(crate) fn sidecar_control_from_status(
    status: &riffdb_storage_api::ProjectionStatus,
) -> Result<StoredProjectionControlV1, StorageError> {
    control_from_status(status).map_err(map_projection_worker_error)
}

fn map_projection_worker_error(error: ProjectionWorkerError) -> StorageError {
    use riffdb_projection::ProjectionRecoveryErrorKind;
    use riffdb_storage_api::StorageErrorKind;

    match error {
        ProjectionWorkerError::Storage(error) => error,
        ProjectionWorkerError::Catalog(error) => StorageError::new(
            error
                .storage_kind()
                .unwrap_or(StorageErrorKind::CorruptData),
            None,
        ),
        ProjectionWorkerError::Projection(error) => map_projection_core_error_kind(error.kind()),
        ProjectionWorkerError::Evaluation(error) => {
            map_projection_evaluation_error_kind(error.kind())
        }
        ProjectionWorkerError::Recovery(error) => match error.kind() {
            ProjectionRecoveryErrorKind::HistoryPruned => {
                StorageError::new(StorageErrorKind::HistoryPruned, None)
            }
            ProjectionRecoveryErrorKind::Evaluation(kind) => {
                map_projection_evaluation_error_kind(kind)
            }
            ProjectionRecoveryErrorKind::Control(kind) => map_projection_core_error_kind(kind),
            ProjectionRecoveryErrorKind::Integrity => {
                StorageError::new(StorageErrorKind::CorruptData, None)
            }
        },
        ProjectionWorkerError::TransitionLimit => {
            StorageError::new(StorageErrorKind::Unavailable, None)
        }
        ProjectionWorkerError::Integrity => StorageError::new(StorageErrorKind::CorruptData, None),
    }
}

fn map_projection_core_error_kind(kind: ProjectionCoreErrorKind) -> StorageError {
    use riffdb_storage_api::StorageErrorKind;
    StorageError::new(
        match kind {
            ProjectionCoreErrorKind::StorageUnavailable => StorageErrorKind::Unavailable,
            ProjectionCoreErrorKind::CommitStatusUnknown => StorageErrorKind::CommitStatusUnknown,
            ProjectionCoreErrorKind::LimitExceeded
            | ProjectionCoreErrorKind::WaiterCapacityExceeded => StorageErrorKind::LimitExceeded,
            ProjectionCoreErrorKind::GenerationExhausted => StorageErrorKind::SequenceExhausted,
            ProjectionCoreErrorKind::Integrity => StorageErrorKind::CorruptData,
        },
        None,
    )
}

fn map_projection_evaluation_error_kind(
    kind: riffdb_projection::ProjectionEvaluationErrorKind,
) -> StorageError {
    use riffdb_projection::ProjectionEvaluationErrorKind;
    use riffdb_storage_api::StorageErrorKind;
    StorageError::new(
        match kind {
            ProjectionEvaluationErrorKind::StorageUnavailable => StorageErrorKind::Unavailable,
            ProjectionEvaluationErrorKind::CommitStatusUnknown => {
                StorageErrorKind::CommitStatusUnknown
            }
            ProjectionEvaluationErrorKind::HardLimitExceeded => StorageErrorKind::LimitExceeded,
            ProjectionEvaluationErrorKind::MissingCommit => StorageErrorKind::HistoryPruned,
            ProjectionEvaluationErrorKind::ArithmeticOverflow
            | ProjectionEvaluationErrorKind::MalformedDurableEvent
            | ProjectionEvaluationErrorKind::PlanOrSchemaUnavailable
            | ProjectionEvaluationErrorKind::ProjectionStateIntegrity => {
                StorageErrorKind::CorruptData
            }
        },
        None,
    )
}

enum ValidationProgress {
    Clean,
    StateChanged,
}

fn publish_candidate_allowing_head_advance<R>(
    controller: &mut ProjectionController<R>,
    identity: &ProjectionIdentity,
) -> Result<(), ProjectionWorkerError>
where
    R: ProjectionQueryReader + ProjectionMutationRepository,
{
    match controller.publish_candidate(identity) {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ProjectionCoreErrorKind::Integrity => {
            // A concurrent authoritative commit between `apply_generation` and
            // `publish_candidate` leaves `candidate.frontier() < authoritative_head`,
            // which storage rejects with `InvariantViolation`. Treat that race
            // as normal catch-up progress instead of integrity failure so the
            // next iteration applies the new commit without forcing a full
            // D14 re-validation of the entire generation.
            let latest = controller
                .repository()
                .read_projection_status(identity)
                .map_err(ProjectionWorkerError::Storage)?;
            if latest
                .candidate()
                .is_some_and(|candidate| candidate.frontier() < latest.authoritative_head())
            {
                Ok(())
            } else {
                Err(ProjectionWorkerError::Projection(error))
            }
        }
        Err(error) => Err(ProjectionWorkerError::Projection(error)),
    }
}

fn validate_retained_generations<R>(
    controller: &mut ProjectionController<R>,
    resolved: &ResolvedProjectionPlan,
    schema: &CheckedProjectionSchema,
    status: &riffdb_storage_api::ProjectionStatus,
) -> Result<ValidationProgress, ProjectionWorkerError>
where
    R: AuthoritativeScanReader
        + ProjectionQueryReader
        + ProjectionMutationRepository
        + riffdb_storage_api::ProjectionRecoveryRepository,
{
    if status.lifecycle() == ProjectionLifecycleV1::Degraded {
        if status.failure().is_some_and(|failure| {
            matches!(
                failure.code(),
                ProjectionFailureCodeV1::MissingCommit | ProjectionFailureCodeV1::SourceUnavailable
            )
        }) && rebuild_blocked_by_pruned_history(controller.repository(), status)?
        {
            tracing::warn!(
                projection_id = %status.identity().projection_id(),
                "marking degraded projection invalid during validation because pruned commit history blocks fresh rebuild"
            );
            let _ = controller
                .mark_invalid(status.identity())
                .map_err(ProjectionWorkerError::Projection)?;
            return Ok(ValidationProgress::StateChanged);
        }
        let _ = controller
            .recover_degraded(status.identity())
            .map_err(ProjectionWorkerError::Projection)?;
        return Ok(ValidationProgress::StateChanged);
    }
    if status.lifecycle() == ProjectionLifecycleV1::Invalid {
        return Ok(ValidationProgress::Clean);
    }
    let control = control_from_status(status)?;
    let limit = ProjectionRecoveryPageLimit::new(
        NonZeroU16::new(RECOVERY_PAGE_ROWS).expect("the fixed recovery page is nonzero"),
    )
    .map_err(|_| ProjectionWorkerError::Integrity)?;
    let published_suspended = control.published_apply_mode()
        == Some(riffdb_storage_api::PublishedApplyModeV1::Suspended)
        && control.candidate().is_some();
    for position in [
        (!published_suspended)
            .then_some(control.published())
            .flatten(),
        control.candidate(),
    ]
    .into_iter()
    .flatten()
    {
        let generation = position.generation();
        match validate_and_recover_projection_generation(
            controller,
            resolved,
            schema.clone(),
            &control,
            status.authoritative_head(),
            generation,
            limit,
        ) {
            Ok(ProjectionRecoveryOutcome::Clean(_)) => {}
            Ok(
                ProjectionRecoveryOutcome::FenceChanged
                | ProjectionRecoveryOutcome::RebuildAllocated { .. },
            ) => {
                return Ok(ValidationProgress::StateChanged);
            }
            // D20 / D7: any generation whose base+tail closure was broken by pruning
            // records SourceUnavailable (with the retained point) when no covering
            // source exists and pruned tombstones are non-empty, or MissingCommit so
            // recover_degraded rebuilds it from the authoritative source.
            Err(error)
                if matches!(
                    error.kind(),
                    riffdb_projection::ProjectionRecoveryErrorKind::HistoryPruned
                        | riffdb_projection::ProjectionRecoveryErrorKind::Evaluation(
                            riffdb_projection::ProjectionEvaluationErrorKind::MissingCommit,
                        )
                ) =>
            {
                let selected = controller
                    .repository()
                    .read_selected_source_applied_through(schema.identity())
                    .map_err(ProjectionWorkerError::Storage)?;
                let after_exclusive = selected.map_or(0, CommitSequence::get);
                let (watermark, event_free_gap) = controller
                    .repository()
                    .read_retention_watermark_and_event_free_prefix(after_exclusive)
                    .map_err(ProjectionWorkerError::Storage)?;
                let covered_by_source = selected.is_some_and(|seq| seq.get() >= watermark);
                let (code, at_sequence) = if watermark > 0
                    && !event_free_gap
                    && !covered_by_source
                    && position.frontier()
                        < FrontierPosition::AppliedThrough(
                            CommitSequence::new(watermark.saturating_add(1))
                                .unwrap_or(CommitSequence::first()),
                        ) {
                    (
                        ProjectionFailureCodeV1::SourceUnavailable,
                        CommitSequence::new(watermark.saturating_add(1)),
                    )
                } else {
                    (ProjectionFailureCodeV1::MissingCommit, None)
                };
                let _ = controller
                    .record_failure(schema.identity(), generation, code, at_sequence)
                    .map_err(ProjectionWorkerError::Projection)?;
                return Ok(ValidationProgress::StateChanged);
            }
            Err(error) => return Err(ProjectionWorkerError::Recovery(error)),
        }
    }
    Ok(ValidationProgress::Clean)
}

fn control_from_status(
    status: &riffdb_storage_api::ProjectionStatus,
) -> Result<StoredProjectionControlV1, ProjectionWorkerError> {
    let highest = [status.published(), status.candidate()]
        .into_iter()
        .flatten()
        .map(ProjectionGenerationPosition::generation)
        .max()
        .ok_or(ProjectionWorkerError::Integrity)?;
    StoredProjectionControlV1::new(
        status.identity().clone(),
        highest,
        status.published(),
        status.candidate(),
        status.published_apply_mode(),
        status.lifecycle(),
        status.failure().cloned(),
    )
    .map_err(|_| ProjectionWorkerError::Integrity)
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ApplyProgress {
    CaughtUp,
    StateChanged,
    WaitingForSource,
}

fn rebuild_migration_projection(
    controller: &mut ProjectionController<RedbMigrationProjectionPorts>,
    resolved: &ResolvedProjectionPlan,
    schema: &CheckedProjectionSchema,
    frontier: Option<CommitSequence>,
) -> Result<MigrationProjectionBuildObservation, MigrationProjectionError> {
    let expected = frontier.map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    );
    let identity = schema.identity();
    let mut target_generation = None;
    for _ in 0..MAX_CONTROL_TRANSITIONS_PER_PASS {
        let status = controller
            .repository()
            .read_projection_status(identity)
            .map_err(|_| MigrationProjectionError::BuildFailed)?;
        if status.authoritative_head() != expected {
            return Err(MigrationProjectionError::EvidenceMismatch);
        }
        if status.published().is_none() && status.candidate().is_none() {
            match controller
                .initialize(schema.clone())
                .map_err(|_| MigrationProjectionError::BuildFailed)?
            {
                ProjectionInitializationResult::Initialized(control)
                | ProjectionInitializationResult::Existing(control) => {
                    target_generation = control
                        .candidate()
                        .map(ProjectionGenerationPosition::generation);
                }
                ProjectionInitializationResult::StateChanged => {}
            }
            continue;
        }
        match status.lifecycle() {
            ProjectionLifecycleV1::Ready => {
                // A successor-only projection has no predecessor state on the
                // private stage: its one published generation is the fresh one
                // this builder built from history. An online stage replays
                // catch-up deltas after that build, so the generation is
                // carried forward through them, exactly as live application
                // would, instead of being reported at a stale frontier.
                let published = status
                    .published()
                    .ok_or(MigrationProjectionError::EvidenceMismatch)?;
                if target_generation.is_some_and(|target| target != published.generation())
                    || published.frontier() > expected
                {
                    return Err(MigrationProjectionError::EvidenceMismatch);
                }
                target_generation = Some(published.generation());
                if published.frontier() == expected {
                    return Ok(MigrationProjectionBuildObservation::ready(
                        projection_id(identity),
                        published.generation(),
                        frontier,
                    ));
                }
                let _ = apply_migration_generation(
                    controller,
                    resolved,
                    schema,
                    published.generation(),
                    expected,
                )?;
            }
            ProjectionLifecycleV1::Building => {
                target_generation = status
                    .candidate()
                    .map(ProjectionGenerationPosition::generation);
                let _ = controller
                    .start_initial_catch_up(identity)
                    .map_err(|_| MigrationProjectionError::BuildFailed)?;
            }
            ProjectionLifecycleV1::CatchingUp | ProjectionLifecycleV1::Rebuilding => {
                let generation = status
                    .candidate()
                    .map(ProjectionGenerationPosition::generation)
                    .ok_or(MigrationProjectionError::EvidenceMismatch)?;
                target_generation = Some(generation);
                if apply_migration_generation(controller, resolved, schema, generation, expected)?
                    == ApplyProgress::CaughtUp
                {
                    let _ = controller
                        .publish_candidate(identity)
                        .map_err(|_| MigrationProjectionError::BuildFailed)?;
                }
            }
            ProjectionLifecycleV1::Degraded | ProjectionLifecycleV1::Invalid => {
                return Err(MigrationProjectionError::BuildFailed);
            }
        }
    }
    Err(MigrationProjectionError::BuildFailed)
}

fn projection_id(identity: &ProjectionIdentity) -> riffdb_types::ProjectionId {
    identity.projection_id()
}

fn apply_migration_generation(
    controller: &mut ProjectionController<RedbMigrationProjectionPorts>,
    resolved: &ResolvedProjectionPlan,
    schema: &CheckedProjectionSchema,
    generation: ProjectionGeneration,
    expected_head: FrontierPosition,
) -> Result<ApplyProgress, MigrationProjectionError> {
    let status = controller
        .repository()
        .read_projection_status(schema.identity())
        .map_err(|_| MigrationProjectionError::BuildFailed)?;
    if status.authoritative_head() != expected_head {
        return Err(MigrationProjectionError::EvidenceMismatch);
    }
    let mut frontier = status
        .candidate()
        .filter(|position| position.generation() == generation)
        .or_else(|| {
            status
                .published()
                .filter(|position| position.generation() == generation)
        })
        .map(ProjectionGenerationPosition::frontier)
        .ok_or(MigrationProjectionError::EvidenceMismatch)?;
    let limit =
        StorageScanLimit::new(COMMIT_SCAN_ROWS).ok_or(MigrationProjectionError::BuildFailed)?;
    let mut scan = match frontier {
        FrontierPosition::BeforeFirst => CommitScanRequest::initial(limit),
        FrontierPosition::AppliedThrough(sequence) => {
            CommitScanRequest::initial_after(sequence, limit)
        }
    };
    loop {
        let page = controller
            .repository()
            .scan_commits(scan)
            .map_err(|_| MigrationProjectionError::BuildFailed)?;
        if page.inclusive_upper() != expected_head || page.inclusive_upper() < frontier {
            return Err(MigrationProjectionError::EvidenceMismatch);
        }
        let mut position = 0usize;
        while position < page.records().len() {
            let base = controller
                .repository()
                .capture_apply_batch_snapshot(schema.identity())
                .map_err(|_| MigrationProjectionError::BuildFailed)?;
            if base.control().frontier_for(generation) != Some(frontier)
                || !base.control().permits_application(generation)
            {
                return Ok(ApplyProgress::StateChanged);
            }
            let mut batch = ProjectionBatchBuilder::new(base, schema.clone(), generation)
                .map_err(|_| MigrationProjectionError::BuildFailed)?;
            while position < page.records().len() && !batch.is_full() {
                let commit = page.records()[position].value();
                if FrontierPosition::AppliedThrough(commit.commit_sequence()) <= frontier {
                    position += 1;
                    continue;
                }
                let pushed = if is_exact_successor(batch.frontier(), commit.commit_sequence()) {
                    evaluate_projection_commit(resolved, schema.clone(), generation, commit)
                        .and_then(|evaluated| batch.try_push(&evaluated))
                        .map_err(|_| MigrationProjectionError::BuildFailed)
                } else {
                    Err(MigrationProjectionError::EvidenceMismatch)
                };
                match pushed {
                    Ok(true) => position += 1,
                    Ok(false) => break,
                    Err(error) => {
                        // Retain the previously valid prefix just as the single-
                        // member path did, without changing migration failure policy.
                        if !batch.is_empty()
                            && !flush_projection_batch(controller, batch, &mut frontier)
                                .map_err(|_| MigrationProjectionError::BuildFailed)?
                        {
                            return Ok(ApplyProgress::StateChanged);
                        }
                        return Err(error);
                    }
                }
            }
            if !batch.is_empty()
                && !flush_projection_batch(controller, batch, &mut frontier)
                    .map_err(|_| MigrationProjectionError::BuildFailed)?
            {
                return Ok(ApplyProgress::StateChanged);
            }
        }
        match page {
            CommitScanPageV1::Page {
                next_after,
                inclusive_upper,
                ..
            } => {
                let FrontierPosition::AppliedThrough(upper) = inclusive_upper else {
                    return Err(MigrationProjectionError::EvidenceMismatch);
                };
                scan = CommitScanRequest::continuing(next_after, upper, limit)
                    .map_err(|_| MigrationProjectionError::BuildFailed)?;
            }
            CommitScanPageV1::ExactEnd { .. } => {
                return if frontier == expected_head {
                    Ok(ApplyProgress::CaughtUp)
                } else {
                    Err(MigrationProjectionError::EvidenceMismatch)
                };
            }
        }
    }
}

fn apply_generation<R>(
    controller: &mut ProjectionController<R>,
    resolved: &ResolvedProjectionPlan,
    schema: &CheckedProjectionSchema,
    generation: ProjectionGeneration,
) -> Result<ApplyProgress, ProjectionWorkerError>
where
    R: AuthoritativeScanReader
        + ProjectionQueryReader
        + ProjectionMutationRepository
        + riffdb_storage_api::ProjectionApplySnapshotReader
        + riffdb_storage_api::ProjectionRecoveryRepository,
{
    let status = controller
        .repository()
        .read_projection_status(schema.identity())
        .map_err(ProjectionWorkerError::Storage)?;
    let mut frontier = status
        .published()
        .filter(|position| position.generation() == generation)
        .or_else(|| {
            status
                .candidate()
                .filter(|position| position.generation() == generation)
        })
        .map(ProjectionGenerationPosition::frontier)
        .ok_or(ProjectionWorkerError::Integrity)?;
    let limit = StorageScanLimit::new(COMMIT_SCAN_ROWS).ok_or(ProjectionWorkerError::Integrity)?;
    let mut scan = match frontier {
        FrontierPosition::BeforeFirst => CommitScanRequest::initial(limit),
        FrontierPosition::AppliedThrough(sequence) => {
            CommitScanRequest::initial_after(sequence, limit)
        }
    };
    loop {
        let page = match controller.repository().scan_commits(scan) {
            Ok(page) => page,
            Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::HistoryPruned => {
                let selected = controller
                    .repository()
                    .read_selected_source_applied_through(schema.identity())
                    .map_err(ProjectionWorkerError::Storage)?;
                let after_exclusive = selected.map_or(0, CommitSequence::get);
                let (watermark, event_free_gap) = controller
                    .repository()
                    .read_retention_watermark_and_event_free_prefix(after_exclusive)
                    .map_err(ProjectionWorkerError::Storage)?;
                let covered_by_source = selected.is_some_and(|seq| seq.get() >= watermark);
                if frontier == FrontierPosition::BeforeFirst && watermark > 0 && covered_by_source {
                    // A covering authoritative source is already durable; loop
                    // immediately so the catch-up pass seeds from it without
                    // going idle.
                    return Ok(ApplyProgress::StateChanged);
                }
                if frontier == FrontierPosition::BeforeFirst && watermark > 0 && event_free_gap {
                    // ADR-0392 D7: zero-event pruned range (source_worker will
                    // publish an exact source); yield until the source arrives.
                    return Ok(ApplyProgress::WaitingForSource);
                }
                if watermark > 0 && !event_free_gap && !covered_by_source {
                    let retained_point = CommitSequence::new(watermark.saturating_add(1))
                        .unwrap_or(CommitSequence::first());
                    return record_generation_failure(
                        controller,
                        schema.identity(),
                        generation,
                        ProjectionFailureCodeV1::SourceUnavailable,
                        retained_point,
                    );
                }
                let missing_seq = match frontier {
                    FrontierPosition::BeforeFirst => CommitSequence::first(),
                    FrontierPosition::AppliedThrough(seq) => seq.checked_next().unwrap_or(seq),
                };
                return record_generation_failure(
                    controller,
                    schema.identity(),
                    generation,
                    ProjectionFailureCodeV1::MissingCommit,
                    missing_seq,
                );
            }
            Err(error) => return Err(ProjectionWorkerError::Storage(error)),
        };
        let inclusive_upper = page.inclusive_upper();
        if inclusive_upper < frontier {
            return Err(ProjectionWorkerError::Integrity);
        }
        let mut position = 0usize;
        while position < page.records().len() {
            let base = controller
                .repository()
                .capture_apply_batch_snapshot(schema.identity())
                .map_err(ProjectionWorkerError::Storage)?;
            if base.control().frontier_for(generation) != Some(frontier)
                || !base.control().permits_application(generation)
            {
                return Ok(ApplyProgress::StateChanged);
            }
            let mut batch = ProjectionBatchBuilder::new(base, schema.clone(), generation)
                .map_err(|_| ProjectionWorkerError::Integrity)?;
            while position < page.records().len() && !batch.is_full() {
                let commit = page.records()[position].value();
                if FrontierPosition::AppliedThrough(commit.commit_sequence()) <= frontier {
                    position += 1;
                    continue;
                }
                if !is_exact_successor(batch.frontier(), commit.commit_sequence()) {
                    if !batch.is_empty()
                        && !flush_projection_batch(controller, batch, &mut frontier)?
                    {
                        return Ok(ApplyProgress::StateChanged);
                    }
                    return record_generation_failure(
                        controller,
                        schema.identity(),
                        generation,
                        ProjectionFailureCodeV1::MissingCommit,
                        commit.commit_sequence(),
                    );
                }
                let evaluated =
                    evaluate_projection_commit(resolved, schema.clone(), generation, commit);
                let pushed = evaluated.and_then(|evaluated| batch.try_push(&evaluated));
                match pushed {
                    Ok(true) => position += 1,
                    Ok(false) => break,
                    Err(error) => {
                        if !batch.is_empty()
                            && !flush_projection_batch(controller, batch, &mut frontier)?
                        {
                            return Ok(ApplyProgress::StateChanged);
                        }
                        return handle_evaluation_failure(
                            controller,
                            schema.identity(),
                            generation,
                            commit.commit_sequence(),
                            error,
                        );
                    }
                }
            }
            if !batch.is_empty() && !flush_projection_batch(controller, batch, &mut frontier)? {
                return Ok(ApplyProgress::StateChanged);
            }
        }
        match page {
            CommitScanPageV1::Page {
                next_after,
                inclusive_upper,
                ..
            } => {
                let FrontierPosition::AppliedThrough(upper) = inclusive_upper else {
                    return Err(ProjectionWorkerError::Integrity);
                };
                scan = CommitScanRequest::continuing(next_after, upper, limit)
                    .map_err(|_| ProjectionWorkerError::Integrity)?;
            }
            CommitScanPageV1::ExactEnd {
                inclusive_upper, ..
            } => {
                return if frontier == inclusive_upper {
                    Ok(ApplyProgress::CaughtUp)
                } else {
                    let missing_sequence = match frontier {
                        FrontierPosition::BeforeFirst => CommitSequence::first(),
                        FrontierPosition::AppliedThrough(previous) => {
                            previous.checked_next().unwrap_or(previous)
                        }
                    };
                    record_generation_failure(
                        controller,
                        schema.identity(),
                        generation,
                        ProjectionFailureCodeV1::MissingCommit,
                        missing_sequence,
                    )
                };
            }
        }
    }
}

fn rebuild_blocked_by_pruned_history<R>(
    repository: &R,
    status: &riffdb_storage_api::ProjectionStatus,
) -> Result<bool, ProjectionWorkerError>
where
    R: AuthoritativeScanReader + riffdb_storage_api::ProjectionRecoveryRepository,
{
    let selected = repository
        .read_selected_source_applied_through(status.identity())
        .map_err(ProjectionWorkerError::Storage)?;
    let after_exclusive = selected.map_or(0, CommitSequence::get);
    let (watermark, event_free_gap) = repository
        .read_retention_watermark_and_event_free_prefix(after_exclusive)
        .map_err(ProjectionWorkerError::Storage)?;
    if watermark > 0 && event_free_gap {
        // ADR-0392 D7: every pruned tombstone after the selected source
        // recorded zero events, so the source worker will publish an exact
        // source covering the watermark.
        return Ok(false);
    }
    if selected.is_some_and(|seq| seq.get() >= watermark) {
        return Ok(false);
    }
    let one = StorageScanLimit::new(1).ok_or(ProjectionWorkerError::Integrity)?;
    match repository.scan_commits(CommitScanRequest::initial(one)) {
        Ok(page) => {
            if page.inclusive_upper() == FrontierPosition::BeforeFirst {
                return Ok(false);
            }
            let earliest_retained = page
                .records()
                .first()
                .map(|record| record.value().commit_sequence());
            Ok(rebuild_blocked_for_earliest_retained(
                status,
                earliest_retained,
            ))
        }
        Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::HistoryPruned => {
            // Commit 1 has been pruned. A fresh rebuild from commit 1 is impossible;
            // recovery can succeed ONLY if the failure is on `published` and an
            // existing `candidate` generation already starts at or past the prune floor.
            let failure_is_published = status
                .failure()
                .zip(status.published())
                .is_some_and(|(failure, published)| failure.generation() == published.generation());
            if failure_is_published
                && let Some(candidate) = status.candidate()
                && let FrontierPosition::AppliedThrough(applied) = candidate.frontier()
            {
                match repository.scan_commits(CommitScanRequest::initial_after(applied, one)) {
                    Ok(_) => return Ok(false),
                    Err(probe_err)
                        if probe_err.kind()
                            == riffdb_storage_api::StorageErrorKind::HistoryPruned =>
                    {
                        return Ok(true);
                    }
                    Err(probe_err) => return Err(ProjectionWorkerError::Storage(probe_err)),
                }
            }
            Ok(true)
        }
        Err(error) => Err(ProjectionWorkerError::Storage(error)),
    }
}

/// Returns `true` only when `recover_degraded` cannot advance from retained
/// commits: commit 1 has been pruned AND there is no existing candidate
/// generation already at or past `earliest_retained - 1` that
/// `recover_degraded` would reuse when the failure is on `published`.
fn rebuild_blocked_for_earliest_retained(
    status: &riffdb_storage_api::ProjectionStatus,
    earliest_retained: Option<CommitSequence>,
) -> bool {
    let Some(earliest) = earliest_retained else {
        // Authoritative head is non-empty yet zero commit records remain.
        return true;
    };
    if earliest == CommitSequence::first() {
        return false;
    }
    let failure_is_published = status
        .failure()
        .zip(status.published())
        .is_some_and(|(failure, published)| failure.generation() == published.generation());
    if failure_is_published
        && let Some(candidate) = status.candidate()
        && let FrontierPosition::AppliedThrough(applied) = candidate.frontier()
        && applied
            .checked_next()
            .is_some_and(|next_needed| next_needed >= earliest)
    {
        return false;
    }
    true
}

fn flush_projection_batch<R: ProjectionMutationRepository + ProjectionQueryReader>(
    controller: &mut ProjectionController<R>,
    batch: ProjectionBatchBuilder,
    frontier: &mut FrontierPosition,
) -> Result<bool, ProjectionWorkerError> {
    let next = batch.frontier();
    let request = batch
        .finish()
        .map_err(|_| ProjectionWorkerError::Integrity)?;
    match controller
        .apply_batch(&request)
        .map_err(ProjectionWorkerError::Projection)?
    {
        ProjectionApplyBatchResult::Applied(_) | ProjectionApplyBatchResult::AlreadyApplied => {
            *frontier = next;
            Ok(true)
        }
        ProjectionApplyBatchResult::StateChanged
        | ProjectionApplyBatchResult::NotAppliedInGeneration { .. } => Ok(false),
    }
}

fn handle_evaluation_failure<R: ProjectionMutationRepository + ProjectionQueryReader>(
    controller: &mut ProjectionController<R>,
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
    sequence: CommitSequence,
    error: ProjectionEvaluationError,
) -> Result<ApplyProgress, ProjectionWorkerError> {
    match error.kind().failure_code() {
        Some(code) => record_generation_failure(controller, identity, generation, code, sequence),
        None => Err(ProjectionWorkerError::Evaluation(error)),
    }
}

fn record_generation_failure<R: ProjectionMutationRepository + ProjectionQueryReader>(
    controller: &mut ProjectionController<R>,
    identity: &ProjectionIdentity,
    generation: ProjectionGeneration,
    code: ProjectionFailureCodeV1,
    sequence: CommitSequence,
) -> Result<ApplyProgress, ProjectionWorkerError> {
    match controller
        .record_failure(identity, generation, code, Some(sequence))
        .map_err(ProjectionWorkerError::Projection)?
    {
        ProjectionControlResult::Updated(_) | ProjectionControlResult::StateChanged => {
            Ok(ApplyProgress::StateChanged)
        }
        ProjectionControlResult::AlreadyInitialized(_)
        | ProjectionControlResult::GenerationExhausted => Err(ProjectionWorkerError::Integrity),
    }
}

const fn is_exact_successor(frontier: FrontierPosition, sequence: CommitSequence) -> bool {
    match frontier {
        FrontierPosition::BeforeFirst => sequence.get() == 1,
        FrontierPosition::AppliedThrough(previous) => match previous.checked_next() {
            Some(expected) => expected.get() == sequence.get(),
            None => false,
        },
    }
}

fn stop_requested(stop: &StopState) -> bool {
    stop.requested.lock().map_or(true, |requested| *requested)
}

fn wait_for_stop(stop: &StopState, duration: Duration) -> bool {
    let Ok(requested) = stop.requested.lock() else {
        return true;
    };
    if *requested {
        return true;
    }
    match stop.changed.wait_timeout(requested, duration) {
        Ok((requested, _)) => *requested,
        Err(_) => true,
    }
}

fn request_stop(stop: &StopState) -> Result<(), ProjectionWorkerShutdownError> {
    let mut requested = stop
        .requested
        .lock()
        .map_err(|_| ProjectionWorkerShutdownError)?;
    *requested = true;
    stop.changed.notify_all();
    Ok(())
}

/// Closed worker construction failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProjectionWorkerStartError;

impl fmt::Display for ProjectionWorkerStartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the projection worker could not start")
    }
}

impl std::error::Error for ProjectionWorkerStartError {}

/// Closed worker shutdown failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProjectionWorkerShutdownError;

impl fmt::Display for ProjectionWorkerShutdownError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the projection worker did not stop cleanly")
    }
}

impl std::error::Error for ProjectionWorkerShutdownError {}

enum ProjectionWorkerError {
    Catalog(CatalogError),
    Evaluation(ProjectionEvaluationError),
    Projection(ProjectionCoreError),
    Recovery(ProjectionRecoveryError),
    Storage(StorageError),
    Integrity,
    TransitionLimit,
}

impl ProjectionWorkerError {
    // The witness is set only before a repository call is skipped. A stop
    // racing an in-flight corruption does not replace that operation's error.
    fn is_own_stop(&self, stop: &StopState) -> bool {
        stop.interrupted.load(Ordering::Acquire) && self.is_storage_unavailable()
    }

    fn is_storage_unavailable(&self) -> bool {
        use riffdb_storage_api::StorageErrorKind;
        matches!(self, Self::Storage(error) if error.kind() == StorageErrorKind::Unavailable)
            || matches!(self, Self::Catalog(error) if error.storage_kind() == Some(StorageErrorKind::Unavailable))
            || matches!(self, Self::Projection(error) if error.kind() == ProjectionCoreErrorKind::StorageUnavailable)
            || matches!(self, Self::Evaluation(error) if error.kind() == riffdb_projection::ProjectionEvaluationErrorKind::StorageUnavailable)
            || matches!(self, Self::Recovery(error) if matches!(error.kind(),
                riffdb_projection::ProjectionRecoveryErrorKind::Control(ProjectionCoreErrorKind::StorageUnavailable)
                    | riffdb_projection::ProjectionRecoveryErrorKind::Evaluation(riffdb_projection::ProjectionEvaluationErrorKind::StorageUnavailable)))
    }

    fn is_transient_writer_backpressure(&self) -> bool {
        matches!(
            self,
            Self::Projection(error)
                if error.kind() == ProjectionCoreErrorKind::StorageUnavailable
        ) || matches!(
            self,
            Self::Storage(error) if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable
        )
    }
}

impl fmt::Debug for ProjectionWorkerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let class = match self {
            Self::Catalog(error) => {
                let _ = error.kind();
                "catalog"
            }
            Self::Evaluation(error) => {
                let _ = error.kind();
                "evaluation"
            }
            Self::Projection(error) => {
                let _ = error.kind();
                "projection"
            }
            Self::Recovery(error) => {
                let _ = error.kind();
                "recovery"
            }
            Self::Storage(error) => {
                let _ = error.kind();
                "storage"
            }
            Self::Integrity => "integrity",
            Self::TransitionLimit => "transition_limit",
        };
        formatter
            .debug_struct("ProjectionWorkerError")
            .field("class", &class)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    include!("projection_worker_shutdown_tests.rs");

    #[test]
    fn successor_check_has_no_zero_sequence_case() {
        assert!(is_exact_successor(
            FrontierPosition::BeforeFirst,
            CommitSequence::first()
        ));
        assert!(!is_exact_successor(
            FrontierPosition::AppliedThrough(CommitSequence::first()),
            CommitSequence::first()
        ));
    }

    #[test]
    fn worker_errors_never_render_sources() {
        assert_eq!(
            format!("{:?}", ProjectionWorkerError::TransitionLimit),
            "ProjectionWorkerError { class: \"transition_limit\" }"
        );
    }

    #[test]
    fn transient_writer_backpressure_does_not_degrade_projection_readiness() {
        assert!(
            ProjectionWorkerError::Projection(ProjectionCoreError::new(
                ProjectionCoreErrorKind::StorageUnavailable,
            ))
            .is_transient_writer_backpressure()
        );
        assert!(
            ProjectionWorkerError::Storage(StorageError::new(
                riffdb_storage_api::StorageErrorKind::Unavailable,
                None,
            ))
            .is_transient_writer_backpressure()
        );
        assert!(
            !ProjectionWorkerError::Projection(ProjectionCoreError::new(
                ProjectionCoreErrorKind::CommitStatusUnknown,
            ))
            .is_transient_writer_backpressure()
        );
    }

    #[test]
    fn pruned_history_blocks_fresh_rebuild_unless_recoverable_candidate_exists() {
        use riffdb_storage_api::{ProjectionFailureV1, ProjectionStatus, PublishedApplyModeV1};
        let identity = ProjectionIdentity::new(
            riffdb_types::ContractLineage::new("p-worker-test").expect("lineage"),
            riffdb_types::ProjectionId::new(1).expect("nonzero projection id"),
            riffdb_types::ProjectionPlanHash::from_bytes([2u8; 32]),
        );
        let gen1 = ProjectionGeneration::first();
        let gen2 = gen1.checked_next().expect("gen2");
        let seq1 = CommitSequence::first();
        let seq5 = CommitSequence::new(5).expect("seq5");
        let seq6 = CommitSequence::new(6).expect("seq6");
        let seq10 = CommitSequence::new(10).expect("seq10");

        // Degraded published with no candidate: blocked when commit 1 is pruned, not blocked when commit 1 remains.
        let degraded_no_candidate = StoredProjectionControlV1::new(
            identity.clone(),
            gen1,
            Some(ProjectionGenerationPosition::new(
                gen1,
                FrontierPosition::AppliedThrough(seq5),
            )),
            None,
            Some(PublishedApplyModeV1::Suspended),
            ProjectionLifecycleV1::Degraded,
            Some(ProjectionFailureV1::new(
                gen1,
                ProjectionFailureCodeV1::MissingCommit,
                Some(seq6),
            )),
        )
        .expect("valid degraded control");
        let status_no_candidate = ProjectionStatus::from_control(
            &degraded_no_candidate,
            FrontierPosition::AppliedThrough(seq10),
        );
        assert!(!rebuild_blocked_for_earliest_retained(
            &status_no_candidate,
            Some(seq1),
        ));
        assert!(rebuild_blocked_for_earliest_retained(
            &status_no_candidate,
            Some(seq6),
        ));

        // Degraded published with a candidate already at seq5 when earliest retained is seq6:
        // recover_degraded reuses the candidate without needing commit 1, so NOT blocked!
        let degraded_with_candidate = StoredProjectionControlV1::new(
            identity,
            gen2,
            Some(ProjectionGenerationPosition::new(
                gen1,
                FrontierPosition::AppliedThrough(seq1),
            )),
            Some(ProjectionGenerationPosition::new(
                gen2,
                FrontierPosition::AppliedThrough(seq5),
            )),
            Some(PublishedApplyModeV1::Suspended),
            ProjectionLifecycleV1::Degraded,
            Some(ProjectionFailureV1::new(
                gen1,
                ProjectionFailureCodeV1::MissingCommit,
                Some(CommitSequence::new(2).expect("seq2")),
            )),
        )
        .expect("valid degraded control with candidate");
        let status_with_candidate = ProjectionStatus::from_control(
            &degraded_with_candidate,
            FrontierPosition::AppliedThrough(seq10),
        );
        assert!(!rebuild_blocked_for_earliest_retained(
            &status_with_candidate,
            Some(seq6),
        ));
        // If earliest retained advanced past seq6 (e.g., seq10), candidate at seq5 IS blocked.
        assert!(rebuild_blocked_for_earliest_retained(
            &status_with_candidate,
            Some(seq10),
        ));
    }

    #[test]
    fn f12_worker_recovers_degraded_published_with_candidate_past_prune_floor_without_livelock() {
        use riffdb_storage_api::{
            ActiveCatalogPointerV1, AuthoritativeIndexScanPage, AuthoritativeIndexScanRequest,
            CommitScanPageV1, ProjectionApplyResult, ProjectionControlOperation,
            ProjectionControlScanV1, ProjectionFailureV1, ProjectionQueryRequest,
            ProjectionQueryResult, ProjectionRecoveryContinuationV1, ProjectionRecoveryRepository,
            ProjectionRecoveryValidationRequestV1, ProjectionRecoveryValidationResultV1,
            ProjectionStatus, PublishedApplyModeV1, StoredContractBundleV1,
            evaluate_projection_control_operation,
        };

        let bundle = ValidatedContractBundle::from_compiler_bundle(
            compile_contract_source(SHUTDOWN_CONTRACT).expect("projection contract"),
        )
        .expect("validated bundle");
        let stored_bundle = bundle.to_stored().expect("stored bundle");
        let catalog = ShutdownCatalog {
            bundle: stored_bundle.clone(),
        };
        let active = ActiveCatalogSnapshot::read(&catalog)
            .expect("catalog read")
            .expect("active catalog");
        let plan = bundle.bundle().projections().first().expect("projection");
        let schema = CheckedProjectionSchema::new(
            bundle
                .bundle()
                .bound_projection_group_schema(plan.projection_id())
                .expect("bound group schema"),
        );
        let resolved = active
            .resolve_projection(schema.identity())
            .expect("resolved projection");
        let identity = schema.identity().clone();
        let registry =
            ProjectionSchemaRegistry::new(vec![schema.clone()]).expect("schema registry");

        #[derive(Clone)]
        struct PrunedWorkerRepo {
            bundle: ValidatedContractBundle,
            stored_bundle: StoredContractBundleV1,
            control: Arc<Mutex<StoredProjectionControlV1>>,
            head: CommitSequence,
            earliest_retained: CommitSequence,
            /// Persisted `GenerationSourceBaseV1` applied-through sequence per generation.
            generation_bases:
                Arc<Mutex<std::collections::BTreeMap<ProjectionGeneration, CommitSequence>>>,
            /// Selected authoritative source applied-through sequence, if published.
            selected_source: Option<CommitSequence>,
        }

        impl CatalogRepository for PrunedWorkerRepo {
            fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
                Ok(Some(ActiveCatalogPointerV1::from_bundle(
                    &self.stored_bundle,
                )))
            }
            fn read_contract_bundle(
                &self,
                lineage: &riffdb_types::ContractLineage,
                version: riffdb_types::ContractVersion,
            ) -> Result<Option<StoredContractBundleV1>, StorageError> {
                Ok((self.stored_bundle.lineage() == lineage
                    && self.stored_bundle.contract_version() == version)
                    .then(|| self.stored_bundle.clone()))
            }
        }

        impl AuthoritativeScanReader for PrunedWorkerRepo {
            fn scan_index(
                &self,
                _: AuthoritativeIndexScanRequest,
            ) -> Result<AuthoritativeIndexScanPage, StorageError> {
                unreachable!()
            }
            fn scan_commits(
                &self,
                request: CommitScanRequest,
            ) -> Result<CommitScanPageV1, StorageError> {
                let first_expected = match request.after() {
                    None => CommitSequence::first(),
                    Some(seq) => seq.checked_next().unwrap_or(seq),
                };
                if first_expected < self.earliest_retained {
                    return Err(StorageError::new(
                        riffdb_storage_api::StorageErrorKind::HistoryPruned,
                        None,
                    ));
                }
                let mut records = Vec::new();
                for raw in first_expected.get()..=self.head.get() {
                    let seq = CommitSequence::new(raw).expect("nonzero seq");
                    let (commit, _) = shutdown_replay_commit(&self.bundle, seq);
                    let encoded = riffdb_storage_api::encode_commit_record_v1(&commit)
                        .expect("encode commit");
                    let charge =
                        riffdb_storage_api::EncodedContentCharge::new(encoded.as_bytes().len())
                            .expect("charge");
                    records.push(riffdb_storage_api::EncodedPageItem::new(commit, charge));
                    if records.len() >= usize::from(request.limit().get()) {
                        break;
                    }
                }
                if let Some(last) = records.last().map(|r| r.value().commit_sequence())
                    && last < self.head
                {
                    CommitScanPageV1::page(
                        request,
                        FrontierPosition::AppliedThrough(self.head),
                        records,
                        last,
                    )
                } else {
                    CommitScanPageV1::exact_end(
                        request,
                        FrontierPosition::AppliedThrough(self.head),
                        records,
                    )
                }
                .map_err(|_| {
                    StorageError::new(
                        riffdb_storage_api::StorageErrorKind::InvariantViolation,
                        None,
                    )
                })
            }
        }

        impl ProjectionQueryReader for PrunedWorkerRepo {
            fn query_projection(
                &self,
                _: &ProjectionQueryRequest,
            ) -> Result<ProjectionQueryResult, StorageError> {
                unreachable!()
            }
            fn read_projection_status(
                &self,
                _: &ProjectionIdentity,
            ) -> Result<ProjectionStatus, StorageError> {
                let control = self.control.lock().unwrap();
                Ok(ProjectionStatus::from_control(
                    &control,
                    FrontierPosition::AppliedThrough(self.head),
                ))
            }
        }

        impl ProjectionRecoveryRepository for PrunedWorkerRepo {
            fn scan_projection_controls(
                &self,
                _: Option<&ProjectionIdentity>,
                _: ProjectionRecoveryPageLimit,
            ) -> Result<ProjectionControlScanV1, StorageError> {
                unreachable!()
            }
            fn read_generation_source_base(
                &self,
                schema: &CheckedProjectionSchema,
                generation: ProjectionGeneration,
            ) -> Result<Option<riffdb_storage_api::GenerationSourceBaseV1>, StorageError>
            {
                let Some(applied_through) = self
                    .generation_bases
                    .lock()
                    .unwrap()
                    .get(&generation)
                    .copied()
                else {
                    return Ok(None);
                };
                let db_id = riffdb_types::DatabaseId::from_unix_milliseconds_and_random(
                    1_700_000_000_000,
                    [0x11; 10],
                )
                .expect("db id");
                let locator = riffdb_types::ProjectionSourceLocatorV1::new(
                    db_id,
                    1,
                    riffdb_types::ProjectionCheckpointOrdinal::first(),
                )
                .expect("locator");
                let reference = riffdb_storage_api::ProjectionSourceReferenceV1::new(
                    schema.identity().clone(),
                    locator,
                    riffdb_types::hash(
                        riffdb_types::HashDomain::ProjectionSourceDescriptor,
                        b"unit-test-descriptor",
                    ),
                    riffdb_types::hash(
                        riffdb_types::HashDomain::ProjectionSourceOrigin,
                        b"unit-test-origin",
                    ),
                )
                .expect("reference");
                Ok(Some(riffdb_storage_api::GenerationSourceBaseV1::new(
                    generation,
                    reference,
                    applied_through,
                )))
            }
            fn read_selected_source_applied_through(
                &self,
                _: &ProjectionIdentity,
            ) -> Result<Option<CommitSequence>, StorageError> {
                Ok(self.selected_source)
            }
            fn validate_projection_recovery_page(
                &self,
                request: &ProjectionRecoveryValidationRequestV1,
            ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
                let control = self.control.lock().unwrap().clone();
                if request.expected_control() != &control {
                    return Ok(ProjectionRecoveryValidationResultV1::FenceChanged);
                }
                let position = ProjectionGenerationPosition::new(
                    request.generation(),
                    control
                        .frontier_for(request.generation())
                        .expect("frontier"),
                );
                if position.frontier() == FrontierPosition::BeforeFirst {
                    let clean = riffdb_storage_api::CleanProjectionGenerationV1::new(
                        control.identity().clone(),
                        position,
                        0,
                    );
                    return Ok(ProjectionRecoveryValidationResultV1::ExactEnd(clean));
                }
                match request.continuation() {
                    None | Some(ProjectionRecoveryContinuationV1::Markers { .. }) => {
                        Ok(ProjectionRecoveryValidationResultV1::Page {
                            continuation: ProjectionRecoveryContinuationV1::Rows {
                                after: None,
                                validated_rows: 0,
                            },
                        })
                    }
                    Some(ProjectionRecoveryContinuationV1::Rows { .. }) => {
                        let clean = riffdb_storage_api::CleanProjectionGenerationV1::new(
                            control.identity().clone(),
                            position,
                            0,
                        );
                        Ok(ProjectionRecoveryValidationResultV1::ExactEnd(clean))
                    }
                }
            }
        }

        struct PrunedBatchSnapshot(StoredProjectionControlV1);
        impl riffdb_storage_api::ProjectionApplySnapshotReader for PrunedBatchSnapshot {
            fn read_apply_snapshot(
                &self,
                request: &riffdb_storage_api::ProjectionApplySnapshotRequest,
            ) -> Result<riffdb_storage_api::ProjectionApplySnapshot, StorageError> {
                let rows = request
                    .group_keys()
                    .iter()
                    .map(|k| riffdb_storage_api::ProjectionApplyRowObservation::Absent(k.clone()))
                    .collect();
                Ok(riffdb_storage_api::ProjectionApplySnapshot::new(
                    request,
                    self.0.frontier_for(request.generation()).expect("frontier"),
                    rows,
                )
                .expect("snapshot"))
            }
        }
        impl riffdb_storage_api::ProjectionBatchSnapshot for PrunedBatchSnapshot {
            fn control(&self) -> &StoredProjectionControlV1 {
                &self.0
            }
        }
        impl riffdb_storage_api::ProjectionApplySnapshotReader for PrunedWorkerRepo {
            fn capture_apply_batch_snapshot(
                &self,
                _identity: &ProjectionIdentity,
            ) -> Result<Box<dyn riffdb_storage_api::ProjectionBatchSnapshot>, StorageError>
            {
                let control = self.control.lock().unwrap().clone();
                Ok(Box::new(PrunedBatchSnapshot(control)))
            }
            fn read_apply_snapshot(
                &self,
                request: &riffdb_storage_api::ProjectionApplySnapshotRequest,
            ) -> Result<riffdb_storage_api::ProjectionApplySnapshot, StorageError> {
                let control = self.control.lock().unwrap().clone();
                let rows = request
                    .group_keys()
                    .iter()
                    .map(|k| riffdb_storage_api::ProjectionApplyRowObservation::Absent(k.clone()))
                    .collect();
                Ok(riffdb_storage_api::ProjectionApplySnapshot::new(
                    request,
                    control
                        .frontier_for(request.generation())
                        .expect("frontier"),
                    rows,
                )
                .expect("snapshot"))
            }
        }

        impl ProjectionMutationRepository for PrunedWorkerRepo {
            fn apply_projection_batch(
                &mut self,
                request: &riffdb_storage_api::ProjectionApplyBatchV1,
            ) -> Result<ProjectionApplyBatchResult, StorageError> {
                let mut current = self.control.lock().unwrap();
                if request.expected() != &*current {
                    return Ok(ProjectionApplyBatchResult::StateChanged);
                }
                let Some(last) = request.members().last() else {
                    return Ok(ProjectionApplyBatchResult::AlreadyApplied);
                };
                let next_frontier = FrontierPosition::AppliedThrough(last.sequence());
                let updated = StoredProjectionControlV1::new(
                    current.identity().clone(),
                    current.highest_allocated_generation(),
                    current.published().map(|p| {
                        if p.generation() == last.generation() {
                            ProjectionGenerationPosition::new(p.generation(), next_frontier)
                        } else {
                            p
                        }
                    }),
                    current.candidate().map(|c| {
                        if c.generation() == last.generation() {
                            ProjectionGenerationPosition::new(c.generation(), next_frontier)
                        } else {
                            c
                        }
                    }),
                    current.published_apply_mode(),
                    current.lifecycle(),
                    current.failure().cloned(),
                )
                .expect("updated control");
                *current = updated.clone();
                Ok(ProjectionApplyBatchResult::Applied(updated))
            }
            fn apply_projection(
                &mut self,
                _request: &riffdb_storage_api::ProjectionApplyRequestV1,
            ) -> Result<ProjectionApplyResult, StorageError> {
                unreachable!("worker uses apply_projection_batch")
            }
            fn transition_projection_control(
                &mut self,
                operation: ProjectionControlOperation,
            ) -> Result<ProjectionControlResult, StorageError> {
                let mut current = self.control.lock().unwrap();
                let result = evaluate_projection_control_operation(
                    Some(&*current),
                    &operation,
                    FrontierPosition::AppliedThrough(self.head),
                )
                .expect("valid transition");
                if let ProjectionControlResult::Updated(ref updated) = result {
                    *current = updated.clone();
                }
                Ok(result)
            }
            fn seed_candidate_from_authoritative_source(
                &mut self,
                _: &CheckedProjectionSchema,
                expected: &StoredProjectionControlV1,
            ) -> Result<riffdb_storage_api::ProjectionSeedResult, StorageError> {
                let Some(source_seq) = self.selected_source else {
                    return Ok(riffdb_storage_api::ProjectionSeedResult::NoSource);
                };
                let mut current = self.control.lock().unwrap();
                if &*current != expected {
                    return Ok(riffdb_storage_api::ProjectionSeedResult::StateChanged);
                }
                let Some(candidate) = current.candidate() else {
                    return Ok(riffdb_storage_api::ProjectionSeedResult::StateChanged);
                };
                let updated = StoredProjectionControlV1::new(
                    current.identity().clone(),
                    current.highest_allocated_generation(),
                    current.published(),
                    Some(ProjectionGenerationPosition::new(
                        candidate.generation(),
                        FrontierPosition::AppliedThrough(source_seq),
                    )),
                    current.published_apply_mode(),
                    current.lifecycle(),
                    current.failure().cloned(),
                )
                .expect("seeded control");
                self.generation_bases
                    .lock()
                    .unwrap()
                    .insert(candidate.generation(), source_seq);
                *current = updated.clone();
                Ok(riffdb_storage_api::ProjectionSeedResult::Seeded {
                    control: updated,
                    applied_through: source_seq,
                })
            }
        }

        let gen1 = ProjectionGeneration::first();
        let gen2 = gen1.checked_next().expect("gen2");
        let seq1 = CommitSequence::first();
        let seq2 = CommitSequence::new(2).expect("seq2");
        let seq3 = CommitSequence::new(3).expect("seq3");
        let seq4 = CommitSequence::new(4).expect("seq4");

        // Initial state: published gen1 failed at seq1 (MissingCommit, Suspended),
        // candidate gen2 already at seq2 (>= earliest_retained - 1 = 2), commits 1..=2 pruned!
        let degraded_control = StoredProjectionControlV1::new(
            identity.clone(),
            gen2,
            Some(ProjectionGenerationPosition::new(
                gen1,
                FrontierPosition::AppliedThrough(seq1),
            )),
            Some(ProjectionGenerationPosition::new(
                gen2,
                FrontierPosition::AppliedThrough(seq2),
            )),
            Some(PublishedApplyModeV1::Suspended),
            ProjectionLifecycleV1::Degraded,
            Some(ProjectionFailureV1::new(
                gen1,
                ProjectionFailureCodeV1::MissingCommit,
                Some(seq2),
            )),
        )
        .expect("degraded control");

        // Case A: candidate gen2 has a persisted GenerationSourceBaseV1 at seq2 -> worker MUST
        // converge cleanly to Ready at seq4 without hitting TransitionLimit livelock!
        let repo_a_state = Arc::new(Mutex::new(degraded_control.clone()));
        let bases_a = Arc::new(Mutex::new(std::collections::BTreeMap::from([(gen2, seq2)])));
        let repo_seeded = PrunedWorkerRepo {
            bundle: bundle.clone(),
            stored_bundle: stored_bundle.clone(),
            control: Arc::clone(&repo_a_state),
            head: seq4,
            earliest_retained: seq3,
            generation_bases: bases_a,
            selected_source: Some(seq2),
        };
        let mut state_a = ProjectionWorkerState::default();
        drive_projection(
            repo_seeded,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_a,
        )
        .expect(
            "worker must converge source-seeded candidate to Ready without TransitionLimit livelock",
        );
        let final_a = repo_a_state.lock().unwrap().clone();
        assert_eq!(final_a.lifecycle(), ProjectionLifecycleV1::Ready);
        assert_eq!(
            final_a.published().map(|p| (p.generation(), p.frontier())),
            Some((gen2, FrontierPosition::AppliedThrough(seq4)))
        );

        // Case B: candidate gen2 has NO source base and NO selected source -> worker MUST
        // transition cleanly to Invalid instead of cycling Degraded <-> Rebuilding!
        let repo_b_state = Arc::new(Mutex::new(degraded_control));
        let repo_unseeded = PrunedWorkerRepo {
            bundle: bundle.clone(),
            stored_bundle: stored_bundle.clone(),
            control: Arc::clone(&repo_b_state),
            head: seq4,
            earliest_retained: seq3,
            generation_bases: Arc::default(),
            selected_source: None,
        };
        let mut state_b = ProjectionWorkerState::default();
        drive_projection(
            repo_unseeded,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_b,
        )
        .expect(
            "worker must converge unsourced candidate to Invalid without TransitionLimit livelock",
        );
        let final_b = repo_b_state.lock().unwrap().clone();
        assert_eq!(final_b.lifecycle(), ProjectionLifecycleV1::Invalid);

        let ready_through = |frontier: CommitSequence| {
            StoredProjectionControlV1::new(
                identity.clone(),
                gen1,
                Some(ProjectionGenerationPosition::new(
                    gen1,
                    FrontierPosition::AppliedThrough(frontier),
                )),
                None,
                Some(PublishedApplyModeV1::Enabled),
                ProjectionLifecycleV1::Ready,
                None,
            )
            .expect("ready control")
        };

        // Case C (D20): Unseeded Ready gen1 at seq3 while commits 1..=2 are pruned,
        // with an authoritative source published at seq2. D14 validation sees pruned
        // history, takes D20 (Degraded -> recover_degraded -> seed gen2 from source ->
        // replay 3..=4 -> publish gen2 Ready at seq4).
        let control_c = Arc::new(Mutex::new(ready_through(seq3)));
        let repo_c = PrunedWorkerRepo {
            bundle: bundle.clone(),
            stored_bundle: stored_bundle.clone(),
            control: Arc::clone(&control_c),
            head: seq4,
            earliest_retained: seq3,
            generation_bases: Arc::default(),
            selected_source: Some(seq2),
        };
        let mut state_c = ProjectionWorkerState::default();
        drive_projection(
            repo_c,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_c,
        )
        .expect("D20 must rebuild unseeded generation from authoritative source");
        let final_c = control_c.lock().unwrap().clone();
        assert_eq!(final_c.lifecycle(), ProjectionLifecycleV1::Ready);
        assert_eq!(
            final_c.published().map(|p| (p.generation(), p.frontier())),
            Some((gen2, FrontierPosition::AppliedThrough(seq4)))
        );

        // Case D: Ready at seq1 while commits 1..=2 are pruned and no authoritative
        // source exists -> converges cleanly to Invalid through Degraded.
        let control_d = Arc::new(Mutex::new(ready_through(seq1)));
        let repo_d = PrunedWorkerRepo {
            bundle,
            stored_bundle,
            control: Arc::clone(&control_d),
            head: seq4,
            earliest_retained: seq3,
            generation_bases: Arc::default(),
            selected_source: None,
        };
        drive_projection(
            repo_d,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema,
            &mut ProjectionWorkerState::default(),
        )
        .expect("an unrecoverable Ready projection must converge to Invalid");
        let final_d = control_d.lock().unwrap().clone();
        assert_eq!(final_d.lifecycle(), ProjectionLifecycleV1::Invalid);
        assert_eq!(
            final_d.failure().map(ProjectionFailureV1::code),
            Some(ProjectionFailureCodeV1::MissingCommit)
        );
    }
}
