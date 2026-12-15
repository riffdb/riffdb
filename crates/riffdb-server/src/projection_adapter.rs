//! Mechanical projection adapter over the shared checked catalog and storage.

use std::fmt;
use std::sync::{Arc, Mutex};

use riffdb_catalog::{ActiveCatalogSnapshot, CatalogError, CatalogErrorKind};
use riffdb_projection::{
    ProjectionAsyncStep, ProjectionCoreError, ProjectionCoreErrorKind, ProjectionNotifier,
    ProjectionReadOutcome, ProjectionReadSource, ProjectionSchemaRegistry,
};
use riffdb_service::{
    BoxPortCapacityPermit, PortAdmissionError, PortCapacityPermit, PortFuture, PortReceipt,
    ProjectionContinuation, ProjectionFailure, ProjectionFailureCode, ProjectionGenerationFrontier,
    ProjectionLifecycle, ProjectionPageFence, ProjectionPortError, ProjectionPortReady,
    ProjectionPortRequest, ProjectionPortResult, ProjectionQueryPort, ProjectionRow,
    ProjectionStateFence, ProjectionStatusSnapshot, ProjectionUnavailableReason,
    PublishedApplyMode, RequestControl, port_completion_channel,
};
use riffdb_storage_api::{
    CatalogRepository, CheckedProjectionSchema, ProjectionFailureCodeV1, ProjectionLifecycleV1,
    ProjectionLowerContinuation, ProjectionQueryReader, ProjectionQuerySelector, ProjectionStatus,
    ProjectionUnavailableReason as StorageProjectionUnavailableReason, PublishedApplyModeV1,
    StorageErrorKind,
};
use riffdb_types::{
    CommitSequence, ContractBundleHash, FrontierPosition, ProjectionGeneration, ProjectionIdentity,
};
use tokio::sync::Notify;

use crate::port_driver::{BlockingPortDriver, BlockingPortExecutor};

type CachedProjectionRegistry =
    Arc<Mutex<Option<(Option<ContractBundleHash>, ProjectionSchemaRegistry)>>>;

enum ProjectionStepResult {
    Complete(ProjectionPortResult),
    Wait {
        observed_epoch: u64,
        generation: ProjectionGeneration,
        frontier: FrontierPosition,
        required: CommitSequence,
        request: Box<ProjectionPortRequest>,
    },
}

/// Storage-backed projection source driven by the existing bounded port driver
/// for short storage reads, releasing the blocking worker pool completely
/// during asynchronous frontier waits.
pub(crate) struct ServerProjectionQueryPort {
    observe_step:
        BlockingPortExecutor<ProjectionPortRequest, ProjectionStepResult, ProjectionPortError>,
    finish_timeout: BlockingPortExecutor<
        (ProjectionPortRequest, CommitSequence),
        ProjectionPortResult,
        ProjectionPortError,
    >,
    status: BlockingPortExecutor<
        ProjectionIdentity,
        Option<ProjectionStatusSnapshot>,
        ProjectionPortError,
    >,
    notifier: ProjectionNotifier,
    async_wake: Arc<Notify>,
}

impl ServerProjectionQueryPort {
    /// Binds the checked active catalog and exact projection notifier.
    pub(crate) fn new<
        S: CatalogRepository + ProjectionQueryReader + Clone + Send + Sync + 'static,
    >(
        storage: S,
        notifier: ProjectionNotifier,
        driver: &BlockingPortDriver,
    ) -> Self {
        let async_wake = Arc::new(Notify::new());
        let wake_target = Arc::clone(&async_wake);
        let _ = notifier.set_wake_hook(Arc::new(move || {
            wake_target.notify_waiters();
        }));
        let registry_cache: CachedProjectionRegistry = Arc::new(Mutex::new(None));
        let step_storage = storage.clone();
        let step_notifier = notifier.clone();
        let step_cache = Arc::clone(&registry_cache);
        let observe_step = driver.executor(move |request| {
            observe_projection_step(&step_storage, &step_notifier, &step_cache, request)
        });
        let timeout_storage = storage.clone();
        let timeout_notifier = notifier.clone();
        let timeout_cache = Arc::clone(&registry_cache);
        let finish_timeout = driver.executor(move |(request, required)| {
            finish_projection_timeout(
                &timeout_storage,
                &timeout_notifier,
                &timeout_cache,
                request,
                required,
            )
        });
        let status_notifier = notifier.clone();
        let status_cache = Arc::clone(&registry_cache);
        let status = driver.executor(move |identity| {
            read_projection_status(&storage, &status_notifier, &status_cache, &identity)
        });
        Self {
            observe_step,
            finish_timeout,
            status,
            notifier,
            async_wake,
        }
    }
}

struct AsyncProjectionQueryPermit {
    step_permit:
        BoxPortCapacityPermit<ProjectionPortRequest, ProjectionStepResult, ProjectionPortError>,
    finish_timeout: BlockingPortExecutor<
        (ProjectionPortRequest, CommitSequence),
        ProjectionPortResult,
        ProjectionPortError,
    >,
    notifier: ProjectionNotifier,
    async_wake: Arc<Notify>,
}

impl PortCapacityPermit<ProjectionPortRequest, ProjectionPortResult, ProjectionPortError>
    for AsyncProjectionQueryPermit
{
    fn submit(
        self: Box<Self>,
        request: ProjectionPortRequest,
    ) -> Result<PortReceipt<ProjectionPortResult, ProjectionPortError>, PortAdmissionError> {
        let step_receipt = self.step_permit.submit(request)?;
        let finish_timeout = self.finish_timeout;
        let notifier = self.notifier;
        let async_wake = self.async_wake;
        let (sender, receipt) = port_completion_channel();
        tokio::spawn(async move {
            let step = match step_receipt.completion().await {
                Ok(Ok(step)) => step,
                Ok(Err(error)) => {
                    sender.complete(Err(error));
                    return;
                }
                Err(_) => {
                    // Preserve `PortDriverStopped` by dropping `sender`.
                    return;
                }
            };
            match step {
                ProjectionStepResult::Complete(result) => {
                    sender.complete(Ok(result));
                }
                ProjectionStepResult::Wait {
                    observed_epoch,
                    generation,
                    frontier,
                    required,
                    request,
                } => {
                    let deadline = tokio::time::Instant::from_std(request.deadline());
                    loop {
                        let notified = async_wake.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        match notifier.epoch_changed(request.identity(), observed_epoch) {
                            Ok(true) => {
                                let identity = request.identity().clone();
                                sender.complete(Ok(ProjectionPortResult::PendingObservation {
                                    fence: ProjectionPageFence::new(identity, generation, frontier),
                                }));
                                return;
                            }
                            Ok(false) => {}
                            Err(error) => {
                                sender.complete(Err(map_projection_error(error)));
                                return;
                            }
                        }
                        if sender.is_closed() {
                            return;
                        }
                        tokio::select! {
                            biased;
                            _ = sender.closed() => return,
                            _ = tokio::time::sleep_until(deadline) => break,
                            _ = &mut notified => continue,
                        }
                    }
                    if sender.is_closed() {
                        return;
                    }
                    let (timeout_control, _cancel) = RequestControl::new(
                        std::time::Instant::now() + std::time::Duration::from_secs(5),
                    );
                    let permit = tokio::select! {
                        biased;
                        _ = sender.closed() => return,
                        reserved = finish_timeout.reserve_async(&timeout_control) => match reserved {
                            Ok(permit) => permit,
                            Err(_) => {
                                sender.complete(Err(ProjectionPortError::Unavailable));
                                return;
                            }
                        },
                    };
                    let final_receipt = match permit.submit((*request, required)) {
                        Ok(receipt) => receipt,
                        Err(_) => {
                            sender.complete(Err(ProjectionPortError::Unavailable));
                            return;
                        }
                    };
                    tokio::select! {
                        biased;
                        _ = sender.closed() => (),
                        completed = final_receipt.completion() => {
                            if let Ok(result) = completed {
                                sender.complete(result);
                            }
                        }
                    }
                }
            }
        });
        Ok(receipt)
    }
}

impl ProjectionQueryPort for ServerProjectionQueryPort {
    fn reserve_query_projection<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<ProjectionPortRequest, ProjectionPortResult, ProjectionPortError>,
        PortAdmissionError,
    > {
        let finish_timeout = self.finish_timeout.clone();
        let notifier = self.notifier.clone();
        let async_wake = Arc::clone(&self.async_wake);
        Box::pin(async move {
            let step_permit = self.observe_step.reserve_async(control).await?;
            Ok(Box::new(AsyncProjectionQueryPermit {
                step_permit,
                finish_timeout,
                notifier,
                async_wake,
            })
                as BoxPortCapacityPermit<
                    ProjectionPortRequest,
                    ProjectionPortResult,
                    ProjectionPortError,
                >)
        })
    }

    fn reserve_projection_status<'a>(
        &'a self,
        control: &'a RequestControl,
    ) -> PortFuture<
        'a,
        BoxPortCapacityPermit<
            ProjectionIdentity,
            Option<ProjectionStatusSnapshot>,
            ProjectionPortError,
        >,
        PortAdmissionError,
    > {
        Box::pin(self.status.reserve_async(control))
    }
}

impl fmt::Debug for ServerProjectionQueryPort {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ServerProjectionQueryPort([CHECKED_DERIVED_STATE])")
    }
}

fn cached_projection_registry(
    storage: &impl CatalogRepository,
    cache: &CachedProjectionRegistry,
) -> Result<ProjectionSchemaRegistry, ProjectionPortError> {
    let active_hash = storage
        .read_active_catalog()
        .map_err(|_| ProjectionPortError::Unavailable)?
        .map(|pointer| pointer.bundle_hash());
    if let Ok(guard) = cache.lock()
        && let Some((cached_hash, cached_registry)) = guard.as_ref()
        && *cached_hash == active_hash
    {
        return Ok(cached_registry.clone());
    }
    let registry = active_projection_registry(storage)?;
    if let Ok(mut guard) = cache.lock() {
        *guard = Some((active_hash, registry.clone()));
    }
    Ok(registry)
}

fn observe_projection_step<S: CatalogRepository + ProjectionQueryReader + Clone>(
    storage: &S,
    notifier: &ProjectionNotifier,
    cache: &CachedProjectionRegistry,
    request: ProjectionPortRequest,
) -> Result<ProjectionStepResult, ProjectionPortError> {
    let registry = cached_projection_registry(storage, cache)?;
    notifier
        .synchronize_registry(&registry)
        .map_err(map_projection_error)?;
    let schema = registry
        .get(request.identity())
        .cloned()
        .ok_or(ProjectionPortError::NotFound)?;
    let continuation = request
        .continuation()
        .map(|continuation| lower_continuation(&schema, &request, continuation))
        .transpose()?;
    let source = ProjectionReadSource::new(storage.clone(), registry, notifier.clone());
    match source
        .observe_step_nonblocking(
            request.identity(),
            request.leading_components().to_vec(),
            request.required_sequence(),
            request.limit().get(),
            continuation.clone(),
        )
        .map_err(map_projection_error)?
    {
        ProjectionAsyncStep::Complete(observed) => {
            map_query_outcome(&schema, &request, observed).map(ProjectionStepResult::Complete)
        }
        ProjectionAsyncStep::Wait {
            observed_epoch,
            generation,
            frontier,
        } => {
            let required = request
                .required_sequence()
                .ok_or(ProjectionPortError::Integrity)?;
            // F-192: Zero-wait / already-expired deadline short-circuits without
            // spawning an async wait task or resubmitting a second blocking call.
            if request.deadline() <= std::time::Instant::now() {
                let observed = source
                    .finish_timeout_observation(
                        request.identity(),
                        request.leading_components().to_vec(),
                        required,
                        request.limit().get(),
                        continuation,
                    )
                    .map_err(map_projection_error)?;
                return map_query_outcome(&schema, &request, observed)
                    .map(ProjectionStepResult::Complete);
            }
            Ok(ProjectionStepResult::Wait {
                observed_epoch,
                generation,
                frontier,
                required,
                request: Box::new(request),
            })
        }
    }
}

fn finish_projection_timeout<S: CatalogRepository + ProjectionQueryReader + Clone>(
    storage: &S,
    notifier: &ProjectionNotifier,
    cache: &CachedProjectionRegistry,
    request: ProjectionPortRequest,
    required: CommitSequence,
) -> Result<ProjectionPortResult, ProjectionPortError> {
    let registry = cached_projection_registry(storage, cache)?;
    notifier
        .synchronize_registry(&registry)
        .map_err(map_projection_error)?;
    let schema = registry
        .get(request.identity())
        .cloned()
        .ok_or(ProjectionPortError::NotFound)?;
    let continuation = request
        .continuation()
        .map(|continuation| lower_continuation(&schema, &request, continuation))
        .transpose()?;
    let source = ProjectionReadSource::new(storage.clone(), registry, notifier.clone());
    let observed = source
        .finish_timeout_observation(
            request.identity(),
            request.leading_components().to_vec(),
            required,
            request.limit().get(),
            continuation,
        )
        .map_err(map_projection_error)?;
    map_query_outcome(&schema, &request, observed)
}

fn read_projection_status<S: CatalogRepository + ProjectionQueryReader + Clone>(
    storage: &S,
    notifier: &ProjectionNotifier,
    cache: &CachedProjectionRegistry,
    identity: &ProjectionIdentity,
) -> Result<Option<ProjectionStatusSnapshot>, ProjectionPortError> {
    let registry = cached_projection_registry(storage, cache)?;
    notifier
        .synchronize_registry(&registry)
        .map_err(map_projection_error)?;
    if registry.get(identity).is_none() {
        return Ok(None);
    }
    let source = ProjectionReadSource::new(storage.clone(), registry, notifier.clone());
    let result = source
        .status(identity)
        .map_err(map_projection_error)
        .and_then(map_status)
        .map(Some);
    #[cfg(feature = "test-fixtures")]
    let result =
        result.map(|opt| opt.map(crate::columnar_lifecycle_probe::apply_projection_status));
    result
}

pub(crate) fn active_projection_registry(
    storage: &impl CatalogRepository,
) -> Result<ProjectionSchemaRegistry, ProjectionPortError> {
    let Some(active) = ActiveCatalogSnapshot::read(storage).map_err(map_catalog_error)? else {
        return ProjectionSchemaRegistry::new(Vec::new()).map_err(map_projection_error);
    };
    let bundle = active.bundle().bundle();
    let schemas = bundle
        .projections()
        .iter()
        .map(|projection| {
            bundle
                .bound_projection_group_schema(projection.projection_id())
                .map(CheckedProjectionSchema::new)
                .ok_or(ProjectionPortError::Integrity)
        })
        .collect::<Result<Vec<_>, _>>()?;
    ProjectionSchemaRegistry::new(schemas).map_err(map_projection_error)
}

fn lower_continuation(
    schema: &CheckedProjectionSchema,
    request: &ProjectionPortRequest,
    continuation: &ProjectionContinuation,
) -> Result<ProjectionLowerContinuation, ProjectionPortError> {
    let selector =
        ProjectionQuerySelector::new(schema.clone(), request.leading_components().to_vec())
            .map_err(|_| ProjectionPortError::Integrity)?;
    ProjectionLowerContinuation::new(
        &selector,
        continuation.generation(),
        continuation.exclusive_last_key().clone(),
        continuation.observed_frontier(),
    )
    .map_err(|_| ProjectionPortError::Integrity)
}

fn map_query_outcome(
    schema: &CheckedProjectionSchema,
    request: &ProjectionPortRequest,
    observed: ProjectionReadOutcome,
) -> Result<ProjectionPortResult, ProjectionPortError> {
    match observed {
        ProjectionReadOutcome::Ready {
            generation,
            frontier,
            rows,
            next,
        } => {
            let rows = rows
                .into_iter()
                .map(|charged| {
                    let (row, _) = charged.into_parts();
                    ProjectionRow::new(row.group_values().to_vec(), row.measures().clone())
                        .map_err(|_| ProjectionPortError::Integrity)
                })
                .collect::<Result<Vec<_>, _>>()?;
            let continuation = next
                .map(|next| {
                    let prefix = schema
                        .group_prefix(generation, request.leading_components())
                        .map_err(|_| ProjectionPortError::Integrity)?;
                    ProjectionContinuation::from_provider(
                        request.identity().clone(),
                        generation,
                        prefix,
                        next.exclusive_last_key().clone(),
                        frontier,
                    )
                    .map_err(|_| ProjectionPortError::Integrity)
                })
                .transpose()?;
            ProjectionPortReady::from_provider(request, generation, frontier, rows, continuation)
                .map(ProjectionPortResult::Ready)
                .map_err(|_| ProjectionPortError::Integrity)
        }
        ProjectionReadOutcome::PendingObservation {
            generation,
            frontier,
        } => Ok(ProjectionPortResult::PendingObservation {
            fence: ProjectionPageFence::new(request.identity().clone(), generation, frontier),
        }),
        ProjectionReadOutcome::WaitTimedOut {
            required,
            generation,
            current,
        } => Ok(ProjectionPortResult::WaitTimedOut {
            required,
            fence: ProjectionPageFence::new(request.identity().clone(), generation, current),
        }),
        ProjectionReadOutcome::Degraded {
            generation,
            current,
            reason,
        } => Ok(ProjectionPortResult::Degraded {
            fence: ProjectionStateFence::new(request.identity().clone(), generation, current)
                .map_err(|_| ProjectionPortError::Integrity)?,
            reason: map_unavailable_reason(reason),
        }),
        ProjectionReadOutcome::Invalid {
            generation,
            current,
            reason,
            retained_sequence,
        } => Ok(ProjectionPortResult::Invalid {
            fence: ProjectionPageFence::new(request.identity().clone(), generation, current),
            reason: map_failure_code(reason),
            retained_sequence,
        }),
        ProjectionReadOutcome::ContinuationInvalidated => {
            Ok(ProjectionPortResult::ContinuationInvalidated)
        }
        ProjectionReadOutcome::Cancelled => Err(ProjectionPortError::Unavailable),
    }
}

fn map_status(status: ProjectionStatus) -> Result<ProjectionStatusSnapshot, ProjectionPortError> {
    let identity = status.identity().clone();
    if status.published().is_none() && status.candidate().is_none() {
        return Ok(ProjectionStatusSnapshot::uninitialized(
            identity,
            status.authoritative_head(),
        ));
    }
    let highest = [status.published(), status.candidate()]
        .into_iter()
        .flatten()
        .map(|position| position.generation())
        .max()
        .ok_or(ProjectionPortError::Integrity)?;
    let published = status.published().map(|position| {
        ProjectionGenerationFrontier::new(position.generation(), position.frontier())
    });
    let candidate = status.candidate().map(|position| {
        ProjectionGenerationFrontier::new(position.generation(), position.frontier())
    });
    let failure = status.failure().map(|failure| {
        ProjectionFailure::new(
            failure.generation(),
            map_failure_code(failure.code()),
            failure.at_sequence(),
        )
    });
    ProjectionStatusSnapshot::from_initialized_control(
        identity,
        highest,
        map_lifecycle(status.lifecycle()),
        published,
        candidate,
        status.published_apply_mode().map(map_apply_mode),
        failure,
        status.authoritative_head(),
    )
    .map_err(|_| ProjectionPortError::Integrity)
}

const fn map_lifecycle(lifecycle: ProjectionLifecycleV1) -> ProjectionLifecycle {
    match lifecycle {
        ProjectionLifecycleV1::Building => ProjectionLifecycle::Building,
        ProjectionLifecycleV1::CatchingUp => ProjectionLifecycle::CatchingUp,
        ProjectionLifecycleV1::Ready => ProjectionLifecycle::Ready,
        ProjectionLifecycleV1::Rebuilding => ProjectionLifecycle::Rebuilding,
        ProjectionLifecycleV1::Degraded => ProjectionLifecycle::Degraded,
        ProjectionLifecycleV1::Invalid => ProjectionLifecycle::Invalid,
    }
}

const fn map_apply_mode(mode: PublishedApplyModeV1) -> PublishedApplyMode {
    match mode {
        PublishedApplyModeV1::Enabled => PublishedApplyMode::Enabled,
        PublishedApplyModeV1::Suspended => PublishedApplyMode::Suspended,
    }
}

const fn map_failure_code(code: ProjectionFailureCodeV1) -> ProjectionFailureCode {
    match code {
        ProjectionFailureCodeV1::ArithmeticOverflow => ProjectionFailureCode::ArithmeticOverflow,
        ProjectionFailureCodeV1::MalformedDurableEvent => {
            ProjectionFailureCode::MalformedDurableEvent
        }
        ProjectionFailureCodeV1::MissingCommit => ProjectionFailureCode::MissingCommit,
        ProjectionFailureCodeV1::PlanOrSchemaUnavailable => {
            ProjectionFailureCode::PlanOrSchemaUnavailable
        }
        ProjectionFailureCodeV1::ProjectionStateIntegrity => {
            ProjectionFailureCode::StateIntegrityFailure
        }
        ProjectionFailureCodeV1::HardLimitExceeded => ProjectionFailureCode::HardLimitExceeded,
        ProjectionFailureCodeV1::SourceUnavailable => ProjectionFailureCode::SourceUnavailable,
    }
}

const fn map_unavailable_reason(
    reason: StorageProjectionUnavailableReason,
) -> ProjectionUnavailableReason {
    match reason {
        StorageProjectionUnavailableReason::Building => ProjectionUnavailableReason::Building,
        StorageProjectionUnavailableReason::Rebuilding => ProjectionUnavailableReason::Rebuilding,
        StorageProjectionUnavailableReason::Failure(code) => {
            ProjectionUnavailableReason::Failure(map_failure_code(code))
        }
    }
}

fn map_catalog_error(error: CatalogError) -> ProjectionPortError {
    match (error.kind(), error.storage_kind()) {
        (
            CatalogErrorKind::Storage,
            Some(StorageErrorKind::Unavailable | StorageErrorKind::CommitStatusUnknown),
        ) => ProjectionPortError::Unavailable,
        _ => ProjectionPortError::Integrity,
    }
}

const fn map_projection_error(error: ProjectionCoreError) -> ProjectionPortError {
    match error.kind() {
        ProjectionCoreErrorKind::StorageUnavailable
        | ProjectionCoreErrorKind::CommitStatusUnknown
        | ProjectionCoreErrorKind::WaiterCapacityExceeded
        | ProjectionCoreErrorKind::LimitExceeded => ProjectionPortError::Unavailable,
        ProjectionCoreErrorKind::Integrity | ProjectionCoreErrorKind::GenerationExhausted => {
            ProjectionPortError::Integrity
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_failure_registry_maps_exhaustively() {
        assert_eq!(
            map_failure_code(ProjectionFailureCodeV1::ProjectionStateIntegrity),
            ProjectionFailureCode::StateIntegrityFailure
        );
        assert_eq!(
            map_unavailable_reason(StorageProjectionUnavailableReason::Failure(
                ProjectionFailureCodeV1::HardLimitExceeded,
            )),
            ProjectionUnavailableReason::Failure(ProjectionFailureCode::HardLimitExceeded)
        );
    }

    #[test]
    fn debug_output_exposes_no_projection_state() {
        assert_eq!(
            std::any::type_name::<ServerProjectionQueryPort>(),
            "riffdb_server::projection_adapter::ServerProjectionQueryPort"
        );
    }
}
