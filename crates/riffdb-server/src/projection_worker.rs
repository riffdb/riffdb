#![expect(
    clippy::expect_used,
    reason = "a running projection worker retains one task and its fixed recovery page is nonzero"
)]

//! Bounded owner for projection recovery and contiguous live catch-up.

use std::collections::{BTreeMap, BTreeSet};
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
        #[cfg(feature = "test-fixtures")]
        let checkpoint_read_observer =
            crate::projection_checkpoint_probe::observer_for(storage.clone());
        let storage = ProjectionWorkerRepository::new(storage, Arc::clone(&stop));
        #[cfg(feature = "test-fixtures")]
        let storage = storage.with_checkpoint_read_observer(checkpoint_read_observer);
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
    /// Identities whose validation is currently deferred; membership changes
    /// are the only moments the deferral is logged.
    deferred: BTreeSet<ProjectionIdentity>,
    /// Generations that validated clean while another generation of the same
    /// identity was deferred, so they are not replayed again every pass.
    clean_generations: BTreeMap<ProjectionIdentity, BTreeSet<ProjectionGeneration>>,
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
    let mut deferred_this_pass = false;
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

        if !state.validated.contains(&identity) && !deferred_this_pass {
            let clean = state.clean_generations.entry(identity.clone()).or_default();
            match validate_retained_generations(&mut controller, resolved, &schema, &status, clean)?
            {
                ValidationProgress::Clean => {
                    state.clean_generations.remove(&identity);
                    state.validated.insert(identity.clone());
                    #[cfg(feature = "test-fixtures")]
                    crate::projection_checkpoint_probe::observe_validation(
                        crate::projection_checkpoint_probe::ProjectionValidationEvent::Validated,
                    );
                    if state.deferred.remove(&identity) {
                        tracing::info!(
                            projection_id = %identity.projection_id(),
                            "projection validation completed after being deferred"
                        );
                    }
                }
                // Not remembered as validated: one attempt is made per pass,
                // and the deferral is logged only when it begins.
                ValidationProgress::Deferred => {
                    deferred_this_pass = true;
                    #[cfg(feature = "test-fixtures")]
                    crate::projection_checkpoint_probe::observe_validation(
                        crate::projection_checkpoint_probe::ProjectionValidationEvent::Deferred,
                    );
                    if state.deferred.insert(identity.clone()) {
                        tracing::warn!(
                            projection_id = %identity.projection_id(),
                            "projection validation deferred: replay history is pruned and no recovery checkpoint covers it; the projection keeps applying forward unvalidated"
                        );
                    }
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
                let generation = status
                    .candidate()
                    .map(ProjectionGenerationPosition::generation)
                    .ok_or(ProjectionWorkerError::Integrity)?;
                if apply_generation(&mut controller, resolved, &schema, generation)?
                    == ApplyProgress::StateChanged
                {
                    continue;
                }
                let _ = controller
                    .publish_candidate(&identity)
                    .map_err(ProjectionWorkerError::Projection)?;
            }
            ProjectionLifecycleV1::Ready => {
                let generation = status
                    .published()
                    .map(ProjectionGenerationPosition::generation)
                    .ok_or(ProjectionWorkerError::Integrity)?;
                if apply_generation(&mut controller, resolved, &schema, generation)?
                    == ApplyProgress::CaughtUp
                {
                    return Ok(());
                }
            }
            ProjectionLifecycleV1::Rebuilding => {
                let published = status
                    .published()
                    .map(ProjectionGenerationPosition::generation)
                    .ok_or(ProjectionWorkerError::Integrity)?;
                let candidate = status
                    .candidate()
                    .map(ProjectionGenerationPosition::generation)
                    .ok_or(ProjectionWorkerError::Integrity)?;
                let published_suspended = status.published_apply_mode()
                    == Some(riffdb_storage_api::PublishedApplyModeV1::Suspended);
                if (!published_suspended
                    && apply_generation(&mut controller, resolved, &schema, published)?
                        == ApplyProgress::StateChanged)
                    || apply_generation(&mut controller, resolved, &schema, candidate)?
                        == ApplyProgress::StateChanged
                {
                    continue;
                }
                let _ = controller
                    .publish_candidate(&identity)
                    .map_err(ProjectionWorkerError::Projection)?;
            }
            ProjectionLifecycleV1::Degraded => {
                state.validated.remove(&identity);
                if status
                    .failure()
                    .is_some_and(|failure| failure.code() == ProjectionFailureCodeV1::MissingCommit)
                    && rebuild_blocked_by_pruned_history(controller.repository(), &status)?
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

enum ValidationProgress {
    Clean,
    /// A healthy published generation could not be validated because the
    /// replay it needs is pruned and no checkpoint covers it yet. Nothing was
    /// found wrong with it and it can still apply forward.
    Deferred,
    StateChanged,
}

fn validate_retained_generations<R>(
    controller: &mut ProjectionController<R>,
    resolved: &ResolvedProjectionPlan,
    schema: &CheckedProjectionSchema,
    status: &riffdb_storage_api::ProjectionStatus,
    clean_generations: &mut BTreeSet<ProjectionGeneration>,
) -> Result<ValidationProgress, ProjectionWorkerError>
where
    R: AuthoritativeScanReader
        + ProjectionQueryReader
        + ProjectionMutationRepository
        + riffdb_storage_api::ProjectionRecoveryRepository,
{
    if status.lifecycle() == ProjectionLifecycleV1::Degraded {
        if status
            .failure()
            .is_some_and(|failure| failure.code() == ProjectionFailureCodeV1::MissingCommit)
            && rebuild_blocked_by_pruned_history(controller.repository(), status)?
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
    let mut deferred = false;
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
        if clean_generations.contains(&generation) {
            continue;
        }
        // The published generation of a Ready or Rebuilding projection that
        // is still applying. A candidate is never served and is not fenced by
        // retention, so it keeps the strict rule.
        let healthy_published = matches!(
            status.lifecycle(),
            ProjectionLifecycleV1::Ready | ProjectionLifecycleV1::Rebuilding
        ) && control.published() == Some(position)
            && control.published_apply_mode()
                == Some(riffdb_storage_api::PublishedApplyModeV1::Enabled);
        let mut reread_checkpoint = true;
        loop {
            match validate_and_recover_projection_generation(
                controller,
                resolved,
                schema.clone(),
                &control,
                status.authoritative_head(),
                generation,
                limit,
            ) {
                Ok(ProjectionRecoveryOutcome::Clean(_)) => {
                    clean_generations.insert(generation);
                    break;
                }
                Ok(
                    ProjectionRecoveryOutcome::FenceChanged
                    | ProjectionRecoveryOutcome::RebuildAllocated { .. },
                ) => {
                    return Ok(ValidationProgress::StateChanged);
                }
                // The replay ran into pruned history: the checkpoint this
                // attempt read no longer covers the retention watermark. For a
                // healthy published generation whose next commit is still
                // retained that is no evidence against it, so nothing durable
                // is recorded. A retention step writes a covering checkpoint
                // with the watermark it advances, so one fresh read normally
                // succeeds. If it does not, validation is impossible rather
                // than failed: the generation is already being served as it
                // stands, so holding it back would only add staleness. It
                // goes on applying forward and validation is retried on each
                // later pass until a covering checkpoint exists.
                Err(error)
                    if error.kind()
                        == riffdb_projection::ProjectionRecoveryErrorKind::HistoryPruned
                        && healthy_published
                        && forward_application_possible(
                            controller.repository(),
                            position.frontier(),
                        )? =>
                {
                    if !reread_checkpoint {
                        deferred = true;
                        break;
                    }
                    reread_checkpoint = false;
                }
                // Otherwise the generation needs history that is gone for good.
                Err(error)
                    if matches!(
                        error.kind(),
                        riffdb_projection::ProjectionRecoveryErrorKind::HistoryPruned
                            | riffdb_projection::ProjectionRecoveryErrorKind::Evaluation(
                                riffdb_projection::ProjectionEvaluationErrorKind::MissingCommit,
                            )
                    ) =>
                {
                    let _ = controller
                        .record_failure(
                            schema.identity(),
                            generation,
                            ProjectionFailureCodeV1::MissingCommit,
                            None,
                        )
                        .map_err(ProjectionWorkerError::Projection)?;
                    return Ok(ValidationProgress::StateChanged);
                }
                Err(error) => return Err(ProjectionWorkerError::Recovery(error)),
            }
        }
    }
    Ok(if deferred {
        ValidationProgress::Deferred
    } else {
        ValidationProgress::Clean
    })
}

/// Whether the commit a generation at `frontier` applies next is still
/// retained (or the generation is already at the retained end of history).
fn forward_application_possible<R: AuthoritativeScanReader>(
    repository: &R,
    frontier: FrontierPosition,
) -> Result<bool, ProjectionWorkerError> {
    let one = StorageScanLimit::new(1).ok_or(ProjectionWorkerError::Integrity)?;
    let request = match frontier {
        FrontierPosition::BeforeFirst => CommitScanRequest::initial(one),
        FrontierPosition::AppliedThrough(sequence) => {
            CommitScanRequest::initial_after(sequence, one)
        }
    };
    match repository.scan_commits(request) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == riffdb_storage_api::StorageErrorKind::HistoryPruned => {
            Ok(false)
        }
        Err(error) => Err(ProjectionWorkerError::Storage(error)),
    }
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
        + riffdb_storage_api::ProjectionApplySnapshotReader,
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

fn rebuild_blocked_by_pruned_history<R: AuthoritativeScanReader>(
    repository: &R,
    status: &riffdb_storage_api::ProjectionStatus,
) -> Result<bool, ProjectionWorkerError> {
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
            StoredProjectionStateV1, evaluate_projection_control_operation,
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
            candidate_has_checkpoint: bool,
            /// The published generation has a checkpoint at its frontier from
            /// this many recovery-checkpoint reads onward (`None`: never).
            published_checkpoint_from_read: Option<usize>,
            published_checkpoint_reads: Arc<std::sync::atomic::AtomicUsize>,
            /// Every recovery-checkpoint read, for any generation.
            checkpoint_reads_total: Arc<std::sync::atomic::AtomicUsize>,
            /// Control transitions that left a failure recorded.
            recorded_failures: Arc<std::sync::atomic::AtomicUsize>,
            /// Apply batches still to be answered `StateChanged` without
            /// applying, as a concurrent control transition would.
            contended_applies: Arc<std::sync::atomic::AtomicUsize>,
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
            fn read_projection_recovery_checkpoint(
                &self,
                _: &CheckedProjectionSchema,
                generation: ProjectionGeneration,
            ) -> Result<Option<(CommitSequence, Vec<StoredProjectionStateV1>)>, StorageError>
            {
                self.checkpoint_reads_total
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let control = self.control.lock().unwrap();
                if self.candidate_has_checkpoint
                    && control
                        .candidate()
                        .is_some_and(|c| c.generation() == generation)
                {
                    Ok(Some((CommitSequence::new(2).expect("seq2"), vec![])))
                } else if let Some(from_read) = self.published_checkpoint_from_read
                    && let Some(FrontierPosition::AppliedThrough(frontier)) = control
                        .published()
                        .filter(|published| published.generation() == generation)
                        .map(ProjectionGenerationPosition::frontier)
                {
                    let read = self
                        .published_checkpoint_reads
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok((read >= from_read).then(|| (frontier, vec![])))
                } else {
                    Ok(None)
                }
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
                if request.expected() != &*current
                    || self
                        .contended_applies
                        .try_update(
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                            |left| left.checked_sub(1),
                        )
                        .is_ok()
                {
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
                    if updated.failure().is_some() && current.failure().is_none() {
                        self.recorded_failures
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    *current = updated.clone();
                }
                Ok(result)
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

        // Case A: candidate gen2 has a checkpoint at seq2 -> worker MUST converge cleanly to Ready
        // at seq4 without hitting TransitionLimit livelock!
        let repo_a_state = Arc::new(Mutex::new(degraded_control.clone()));
        let repo_checkpointed = PrunedWorkerRepo {
            bundle: bundle.clone(),
            stored_bundle: stored_bundle.clone(),
            control: Arc::clone(&repo_a_state),
            head: seq4,
            earliest_retained: seq3,
            candidate_has_checkpoint: true,
            published_checkpoint_from_read: None,
            published_checkpoint_reads: Arc::default(),
            recorded_failures: Arc::default(),
            checkpoint_reads_total: Arc::default(),
            contended_applies: Arc::default(),
        };
        let mut state_a = ProjectionWorkerState::default();
        drive_projection(
            repo_checkpointed,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_a,
        )
        .expect(
            "worker must converge checkpointed candidate to Ready without TransitionLimit livelock",
        );
        let final_a = repo_a_state.lock().unwrap().clone();
        assert_eq!(final_a.lifecycle(), ProjectionLifecycleV1::Ready);
        assert_eq!(
            final_a.published().map(|p| (p.generation(), p.frontier())),
            Some((gen2, FrontierPosition::AppliedThrough(seq4)))
        );

        // Case B: candidate gen2 has NO checkpoint -> worker MUST transition cleanly to Invalid
        // instead of cycling Degraded <-> Rebuilding until TransitionLimit!
        let repo_b_state = Arc::new(Mutex::new(degraded_control));
        let repo_uncheckpointed = PrunedWorkerRepo {
            bundle: bundle.clone(),
            stored_bundle: stored_bundle.clone(),
            control: Arc::clone(&repo_b_state),
            head: seq4,
            earliest_retained: seq3,
            candidate_has_checkpoint: false,
            published_checkpoint_from_read: None,
            published_checkpoint_reads: Arc::default(),
            recorded_failures: Arc::default(),
            checkpoint_reads_total: Arc::default(),
            contended_applies: Arc::default(),
        };
        let mut state_b = ProjectionWorkerState::default();
        drive_projection(
            repo_uncheckpointed,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_b,
        )
        .expect("worker must converge uncheckpointed candidate to Invalid without TransitionLimit livelock");
        let final_b = repo_b_state.lock().unwrap().clone();
        assert_eq!(final_b.lifecycle(), ProjectionLifecycleV1::Invalid);

        // The remaining cases start from a healthy Ready projection and reach
        // every other state through the worker itself.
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
        let ready_repo = |control: &Arc<Mutex<StoredProjectionControlV1>>,
                          published_checkpoint_from_read: Option<usize>,
                          reads: &Arc<std::sync::atomic::AtomicUsize>| {
            PrunedWorkerRepo {
                bundle: bundle.clone(),
                stored_bundle: stored_bundle.clone(),
                control: Arc::clone(control),
                head: seq4,
                earliest_retained: seq3,
                candidate_has_checkpoint: false,
                published_checkpoint_from_read,
                published_checkpoint_reads: Arc::clone(reads),
                recorded_failures: Arc::default(),
                checkpoint_reads_total: Arc::default(),
                contended_applies: Arc::default(),
            }
        };

        // Case C: Ready at the head with commits 1..=2 pruned. The first
        // checkpoint read is the one a concurrent retention step has just
        // outdated (no usable checkpoint, so the replay starts in the pruned
        // prefix); the step's own checkpoint is there on the next read. The
        // projection MUST stay Ready with no failure recorded.
        let control_c = Arc::new(Mutex::new(ready_through(seq4)));
        let reads_c = Arc::default();
        drive_projection(
            ready_repo(&control_c, Some(1), &reads_c),
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut ProjectionWorkerState::default(),
        )
        .expect("a stale recovery checkpoint must not fail a Ready projection");
        assert_eq!(*control_c.lock().unwrap(), ready_through(seq4));
        assert_eq!(reads_c.load(std::sync::atomic::Ordering::SeqCst), 2);

        // Case D: Ready at seq3 with no covering checkpoint on either read.
        // Full-replay validation is impossible, not failed: the worker applies
        // forward to the head, records nothing, and leaves the projection
        // unvalidated so a later pass validates once a checkpoint exists.
        let control_d = Arc::new(Mutex::new(ready_through(seq3)));
        let reads_d = Arc::default();
        let mut state_d = ProjectionWorkerState::default();
        drive_projection(
            ready_repo(&control_d, None, &reads_d),
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_d,
        )
        .expect("an unvalidatable Ready projection must keep applying forward");
        assert_eq!(*control_d.lock().unwrap(), ready_through(seq4));
        assert!(!state_d.validated.contains(&identity));
        assert!(
            state_d.deferred.contains(&identity),
            "the deferral is tracked so it is reported once, not every pass"
        );
        // A later pass, once a retention step has written a covering
        // checkpoint, validates and remembers it.
        drive_projection(
            ready_repo(&control_d, Some(0), &Arc::default()),
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_d,
        )
        .expect("validation completes once a covering checkpoint exists");
        assert!(state_d.validated.contains(&identity));
        assert_eq!(*control_d.lock().unwrap(), ready_through(seq4));
        assert!(!state_d.deferred.contains(&identity));

        // Case F: Rebuilding with a healthy published generation at seq3 that
        // has no covering checkpoint, and a checkpointed candidate at seq2.
        // The published generation MUST NOT be failed; both apply forward and
        // the candidate is published.
        let rebuilding = StoredProjectionControlV1::new(
            identity.clone(),
            gen2,
            Some(ProjectionGenerationPosition::new(
                gen1,
                FrontierPosition::AppliedThrough(seq3),
            )),
            Some(ProjectionGenerationPosition::new(
                gen2,
                FrontierPosition::AppliedThrough(seq2),
            )),
            Some(PublishedApplyModeV1::Enabled),
            ProjectionLifecycleV1::Rebuilding,
            None,
        )
        .expect("rebuilding control");
        let control_f = Arc::new(Mutex::new(rebuilding));
        let mut repo_f = ready_repo(&control_f, None, &Arc::default());
        repo_f.candidate_has_checkpoint = true;
        let failures_f = Arc::clone(&repo_f.recorded_failures);
        let reads_f = Arc::clone(&repo_f.checkpoint_reads_total);
        let repo_f_again = repo_f.clone();
        let mut state_f = ProjectionWorkerState::default();
        drive_projection(
            repo_f,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_f,
        )
        .expect("rebuild completes beside an unvalidatable healthy published generation");
        assert_eq!(failures_f.load(std::sync::atomic::Ordering::SeqCst), 0);
        // One deferred attempt for the published generation (two checkpoint
        // reads) and one validation of the candidate, however many control
        // transitions the pass makes.
        assert_eq!(reads_f.load(std::sync::atomic::Ordering::SeqCst), 3);
        // The candidate validated on its own and is now the published
        // generation: the next pass does not replay it again.
        drive_projection(
            repo_f_again,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_f,
        )
        .expect("second pass");
        assert_eq!(reads_f.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert!(state_f.validated.contains(&identity));
        assert!(!state_f.deferred.contains(&identity));
        let final_f = control_f.lock().unwrap().clone();
        assert_eq!(final_f.lifecycle(), ProjectionLifecycleV1::Ready);
        assert_eq!(
            final_f.published().map(|p| (p.generation(), p.frontier())),
            Some((gen2, FrontierPosition::AppliedThrough(seq4)))
        );

        // Case G: as case D, but the first two apply batches lose a race and
        // send the pass around its control loop again. The deferred validation
        // MUST be attempted once for the whole pass (its two checkpoint
        // reads), not once per control transition.
        let control_g = Arc::new(Mutex::new(ready_through(seq3)));
        let repo_g = ready_repo(&control_g, None, &Arc::default());
        repo_g
            .contended_applies
            .store(2, std::sync::atomic::Ordering::SeqCst);
        let reads_g = Arc::clone(&repo_g.checkpoint_reads_total);
        let contended_g = Arc::clone(&repo_g.contended_applies);
        let repo_g_again = repo_g.clone();
        let mut state_g = ProjectionWorkerState::default();
        drive_projection(
            repo_g,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_g,
        )
        .expect("a contended deferred pass still applies forward");
        assert_eq!(contended_g.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(*control_g.lock().unwrap(), ready_through(seq4));
        assert_eq!(
            reads_g.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "a deferred validation is attempted at most once per pass"
        );
        // The next pass makes its own single attempt.
        drive_projection(
            repo_g_again,
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema.clone(),
            &mut state_g,
        )
        .expect("the next pass retries the deferred validation");
        assert_eq!(reads_g.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert!(state_g.deferred.contains(&identity));

        // Case E: Ready at seq1 while commit 2 is pruned. Neither validation
        // nor forward application is possible, so the worker MUST reach
        // Invalid through Degraded in bounded steps.
        let control_e = Arc::new(Mutex::new(ready_through(seq1)));
        drive_projection(
            ready_repo(&control_e, None, &Arc::default()),
            ProjectionNotifier::from_registry(&registry),
            &resolved,
            schema,
            &mut ProjectionWorkerState::default(),
        )
        .expect("an unrecoverable Ready projection must converge to Invalid");
        let final_e = control_e.lock().unwrap().clone();
        assert_eq!(final_e.lifecycle(), ProjectionLifecycleV1::Invalid);
        assert_eq!(
            final_e.failure().map(ProjectionFailureV1::code),
            Some(ProjectionFailureCodeV1::MissingCommit)
        );
    }
}
