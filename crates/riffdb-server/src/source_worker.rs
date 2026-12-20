//! Production per-database authoritative projection source worker (`ADR-0392` Decisions 1-4).
//!
//! Runs exclusively on the designated primary (inside `RunningProductionGraph`),
//! publishing and incrementally updating authoritative projection sources in
//! catalog V3 under the shared maintenance pacing owner (`RedbJoinedMaintenanceWorkerControl`)
//! and reclaiming aborted/superseded source objects under D10.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use riffdb_catalog::ActiveCatalogSnapshot;
use riffdb_commit::source_checkpoint::SourceCheckpointCoordinator;
use riffdb_projection::source_driver::drive_source_checkpoint;
use riffdb_storage_api::{
    CatalogRepository, PROJECTION_SOURCE_ROLLOVER_TAIL, ProjectionSourceBudgetKind,
};
use riffdb_storage_redb::{
    RedbJoinedMaintenanceWorkerControl, RedbSharedPorts, SourceD10StepOutcome,
    SourcePublicationOutcome,
};
use riffdb_types::{CommitSequence, ProjectionIdentity};

use crate::writer_hold::WriterHold;

const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(25);
const BUDGET_RETRY_BACKOFF: Duration = Duration::from_secs(5);
const PRUNED_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const STAGING_CHILD_DIR: &str = "source-staging-v1";

/// Closed error returned when starting the source worker thread or staging parent fails.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SourceWorkerStartError;

/// Closed budget finding recorded when an authoritative source exceeds a fixed charge budget.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SourceBudgetFinding {
    pub(crate) kind: ProjectionSourceBudgetKind,
    pub(crate) at_sequence: CommitSequence,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct IdentityKey(String, u32, [u8; 32]);

fn identity_key(identity: &ProjectionIdentity) -> IdentityKey {
    IdentityKey(
        identity.contract_lineage().as_str().to_owned(),
        identity.projection_id().get(),
        *identity.plan_hash().as_bytes(),
    )
}

/// Cloneable observation handle for diagnostics and health reporting.
#[derive(Clone, Default)]
pub(crate) struct SourceWorkerStatus {
    budget_findings: Arc<Mutex<BTreeMap<IdentityKey, (ProjectionIdentity, SourceBudgetFinding)>>>,
    source_unavailable: Arc<Mutex<BTreeMap<IdentityKey, ProjectionIdentity>>>,
}

impl SourceWorkerStatus {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn record_budget_finding(&self, identity: ProjectionIdentity, finding: SourceBudgetFinding) {
        let key = identity_key(&identity);
        let mut guard = self
            .budget_findings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let changed = guard.get(&key).map(|(_, prior)| prior.kind) != Some(finding.kind);
        guard.insert(key, (identity.clone(), finding));
        if changed {
            tracing::warn!(
                projection_id = %identity.projection_id(),
                budget_kind = finding.kind.as_str(),
                "projection source publication exceeded fixed database charge budget"
            );
        }
    }

    fn clear_budget_finding(&self, key: &IdentityKey) {
        let mut guard = self
            .budget_findings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = guard.remove(key);
    }

    fn record_source_unavailable(&self, identity: ProjectionIdentity) {
        let key = identity_key(&identity);
        let mut guard = self
            .source_unavailable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(key, identity);
    }

    fn clear_source_unavailable(&self, key: &IdentityKey) {
        let mut guard = self
            .source_unavailable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = guard.remove(key);
    }

    fn retain_active(&self, active: &std::collections::BTreeSet<IdentityKey>) {
        {
            let mut guard = self
                .budget_findings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|key, _| active.contains(key));
        }
        {
            let mut guard = self
                .source_unavailable
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|key, _| active.contains(key));
        }
    }

    pub(crate) fn budget_findings(&self) -> Vec<(ProjectionIdentity, SourceBudgetFinding)> {
        self.budget_findings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    pub(crate) fn source_unavailable_identities(&self) -> Vec<ProjectionIdentity> {
        self.source_unavailable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

struct SourceWorkerControl {
    worker: Arc<RedbJoinedMaintenanceWorkerControl>,
    hold: Arc<WriterHold>,
    joined: AtomicBool,
}

impl SourceWorkerControl {
    fn new() -> Self {
        let worker = Arc::new(RedbJoinedMaintenanceWorkerControl::default());
        let hold = WriterHold::new();
        {
            let wake_worker = Arc::clone(&worker);
            hold.set_wake(move || wake_worker.wake());
        }
        Self {
            worker,
            hold,
            joined: AtomicBool::new(false),
        }
    }

    fn stop(&self) {
        self.worker.stop();
        self.hold.close();
    }

    fn stop_requested(&self) -> bool {
        self.worker.stop_requested()
    }
}

/// Running designated-primary authoritative source publication worker.
pub(crate) struct RunningSourceWorker {
    control: Arc<SourceWorkerControl>,
    staging_parent: PathBuf,
    task: Option<JoinHandle<()>>,
}

impl RunningSourceWorker {
    /// Starts one bounded source worker for a designated primary database,
    /// publishing budget findings into the shared `status` handle.
    pub(crate) fn start_with_status(
        storage: RedbSharedPorts,
        database_path: &Path,
        status: SourceWorkerStatus,
    ) -> Result<Self, SourceWorkerStartError> {
        let staging_parent = prepare_private_staging_parent(database_path)?;
        let control = Arc::new(SourceWorkerControl::new());
        let worker_control = Arc::clone(&control);
        let worker_status = status;
        let worker_staging = staging_parent.clone();
        let task = thread::Builder::new()
            .name("riffdb-source".to_owned())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || {
                run_source_worker_loop(storage, worker_staging, worker_control, worker_status);
            })
            .map_err(|_| SourceWorkerStartError)?;
        Ok(Self {
            control,
            staging_parent,
            task: Some(task),
        })
    }

    pub(crate) fn writer_hold(&self) -> Arc<WriterHold> {
        Arc::clone(&self.control.hold)
    }

    #[cfg(feature = "test-fixtures")]
    pub(crate) fn is_joined(&self) -> bool {
        self.control.joined.load(Ordering::Acquire)
    }

    pub(crate) fn shutdown(&mut self) {
        self.control.stop();
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
        self.control.joined.store(true, Ordering::Release);
        cleanup_staging_dir(&self.staging_parent);
    }

    pub(crate) fn shutdown_for_maintenance(&mut self) {
        self.shutdown();
    }
}

/// Test-only helper: executes one synchronous source-worker publication pass
/// over `ports` without spawning a background thread or sleeping.
#[cfg(test)]
pub(crate) fn run_one_source_pass_for_test(
    ports: riffdb_storage_redb::RedbOperationalPorts,
    database_path: &Path,
) {
    let storage = ports.shared_ports();
    let staging_parent =
        prepare_private_staging_parent(database_path).expect("prepare source staging parent");
    let control = Arc::new(SourceWorkerControl::new());
    let status = SourceWorkerStatus::new();
    let mut state = SourceWorkerLoopState::default();
    let _ = run_source_worker_pass(&storage, &staging_parent, &control, &status, &mut state);
    drop(storage);
    drop(ports);
    cleanup_staging_dir(&staging_parent);
}

impl Drop for RunningSourceWorker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl fmt::Debug for RunningSourceWorker {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RunningSourceWorker([PRIMARY_SOURCE_AUTHORITY])")
    }
}

fn prepare_private_staging_parent(database_path: &Path) -> Result<PathBuf, SourceWorkerStartError> {
    let parent = database_path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = database_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("db");
    let staging_parent = parent.join(format!(".riffdb-source-staging-{file_name}"));
    if !staging_parent.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = std::fs::DirBuilder::new();
            builder.mode(0o700);
            builder
                .create(&staging_parent)
                .map_err(|_| SourceWorkerStartError)?;
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir(&staging_parent).map_err(|_| SourceWorkerStartError)?;
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&staging_parent, std::fs::Permissions::from_mode(0o700))
            .map_err(|_| SourceWorkerStartError)?;
    }
    // Remove any interrupted staging child directory left by a prior hard crash.
    let stale_child = staging_parent.join(STAGING_CHILD_DIR);
    if stale_child.exists() {
        let _ = std::fs::remove_dir_all(&stale_child);
    }
    Ok(staging_parent)
}

fn cleanup_staging_dir(staging_parent: &Path) {
    let child = staging_parent.join(STAGING_CHILD_DIR);
    if child.exists() {
        let _ = std::fs::remove_dir_all(&child);
    }
    let _ = std::fs::remove_dir(staging_parent);
}

#[derive(Default)]
struct SourceWorkerLoopState {
    active: Option<ActiveCatalogSnapshot>,
    budget_backoff: BTreeMap<IdentityKey, (CommitSequence, Instant)>,
    pruned_backoff: BTreeMap<IdentityKey, (CommitSequence, Instant)>,
    pruned_logged: std::collections::BTreeSet<IdentityKey>,
}

struct SourcePassOutcome {
    did_work: bool,
    rest: Duration,
}

fn run_source_worker_loop(
    storage: RedbSharedPorts,
    staging_parent: PathBuf,
    control: Arc<SourceWorkerControl>,
    status: SourceWorkerStatus,
) {
    let mut state = SourceWorkerLoopState::default();
    while !control.stop_requested() {
        let Some(_turn) = control.hold.begin_turn_blocking() else {
            break;
        };
        if control.stop_requested() {
            break;
        }
        let outcome =
            run_source_worker_pass(&storage, &staging_parent, &control, &status, &mut state);
        drop(_turn);
        if control.stop_requested() {
            break;
        }
        if !outcome.rest.is_zero() {
            pause_source_worker(&control, outcome.rest);
        } else if !outcome.did_work {
            let (stopped, _) = control.worker.pause_observation_slice(IDLE_POLL_INTERVAL);
            if stopped {
                break;
            }
        }
    }
    control.joined.store(true, Ordering::Release);
}

fn pause_source_worker(control: &SourceWorkerControl, duration: Duration) {
    let mut remaining = duration;
    while !remaining.is_zero() && !control.stop_requested() {
        let slice = remaining.min(Duration::from_millis(100));
        let (stopped, _) = control.worker.pause_observation_slice(slice);
        if stopped {
            break;
        }
        remaining = remaining.saturating_sub(slice);
    }
}

fn run_source_worker_pass(
    storage: &RedbSharedPorts,
    staging_parent: &Path,
    control: &SourceWorkerControl,
    status: &SourceWorkerStatus,
    state: &mut SourceWorkerLoopState,
) -> SourcePassOutcome {
    let mut did_work = false;
    match storage.step_source_d10_maintenance_v1() {
        Ok(SourceD10StepOutcome::Applied { rest }) => {
            // Reclaiming aborted/superseded rows may free source-table budget.
            state.budget_backoff.clear();
            did_work = true;
            if !rest.is_zero() {
                return SourcePassOutcome { did_work, rest };
            }
        }
        Ok(SourceD10StepOutcome::PacedWait(rest)) => {
            return SourcePassOutcome {
                did_work: true,
                rest,
            };
        }
        Ok(SourceD10StepOutcome::Idle) => {}
        Err(error) => {
            tracing::debug!(error = ?error, "source D10 maintenance step deferred");
        }
    }
    if control.stop_requested() {
        return SourcePassOutcome {
            did_work,
            rest: Duration::ZERO,
        };
    }

    let pointer = match storage.read_active_catalog() {
        Ok(pointer) => pointer,
        Err(error) => {
            tracing::debug!(error = ?error, "source worker deferred catalog read");
            return SourcePassOutcome {
                did_work,
                rest: Duration::ZERO,
            };
        }
    };
    let active = match (pointer.as_ref(), state.active.as_ref()) {
        (Some(pointer), Some(active)) if active.pointer() == pointer => Some(active.clone()),
        (None, None) => None,
        _ => match ActiveCatalogSnapshot::read(storage) {
            Ok(active) => {
                state.active = active.clone();
                state.budget_backoff.clear();
                state.pruned_backoff.clear();
                state.pruned_logged.clear();
                active
            }
            Err(error) => {
                tracing::debug!(error = ?error, "source worker deferred active catalog snapshot");
                return SourcePassOutcome {
                    did_work,
                    rest: Duration::ZERO,
                };
            }
        },
    };
    let Some(active) = active else {
        status.retain_active(&std::collections::BTreeSet::new());
        return SourcePassOutcome {
            did_work,
            rest: Duration::ZERO,
        };
    };

    let bundle = active.bundle().bundle();
    let mut active_identities = std::collections::BTreeSet::new();
    for projection in bundle.projections() {
        if control.stop_requested() {
            break;
        }
        let Some(schema) = bundle.bound_projection_group_schema(projection.projection_id()) else {
            continue;
        };
        let identity = schema.identity().clone();
        let key = identity_key(&identity);
        active_identities.insert(key.clone());

        let snapshot = match storage.projection_source_schedule_snapshot_v1(&identity) {
            Ok(snapshot) => snapshot,
            Err(_) => continue,
        };
        let Some(head) = snapshot.application_head else {
            continue;
        };
        let needs_publish = match snapshot.selected_source_applied_through {
            None => true,
            Some(selected) if selected < head => {
                snapshot.retention_rollover_demand > selected.get()
                    || snapshot.retention_watermark > selected.get()
                    || snapshot.live_generation_tail >= PROJECTION_SOURCE_ROLLOVER_TAIL
            }
            Some(_) => false,
        };
        if !needs_publish {
            continue;
        }
        if let Some((failed_head, failed_at)) = state.budget_backoff.get(&key)
            && *failed_head == head
            && failed_at.elapsed() < BUDGET_RETRY_BACKOFF
        {
            continue;
        }
        if let Some((failed_head, failed_at)) = state.pruned_backoff.get(&key)
            && *failed_head == head
            && failed_at.elapsed() < PRUNED_RETRY_BACKOFF
        {
            continue;
        }

        // Remove any leftover staging child before starting a new publication job.
        let stale_child = staging_parent.join(STAGING_CHILD_DIR);
        if stale_child.exists() {
            let _ = std::fs::remove_dir_all(&stale_child);
        }

        match storage.run_projection_source_publication_v1(
            &identity,
            staging_parent,
            Arc::clone(&control.worker),
            |budget, run| match active.capture_projection_source_admitted_v1(&identity, budget) {
                Ok(captured) => {
                    let plan = riffdb_projection::source_driver::SourceDriverPlan::new(&captured);
                    run(&plan)
                }
                Err(riffdb_catalog::ProjectionSourcePlanCaptureErrorV1::Unavailable) => Ok(
                    SourcePublicationOutcome::BusyOrDeferred("capture_plan_unavailable"),
                ),
                Err(riffdb_catalog::ProjectionSourcePlanCaptureErrorV1::Integrity) => {
                    Err(riffdb_storage_api::StorageError::new(
                        riffdb_storage_api::StorageErrorKind::InvariantViolation,
                        None,
                    ))
                }
            },
            |backend| {
                let mut coordinator = SourceCheckpointCoordinator::new();
                drive_source_checkpoint(backend, &mut coordinator)
            },
        ) {
            Ok(SourcePublicationOutcome::Published { applied_through }) => {
                status.clear_budget_finding(&key);
                status.clear_source_unavailable(&key);
                state.budget_backoff.remove(&key);
                state.pruned_backoff.remove(&key);
                state.pruned_logged.remove(&key);
                tracing::debug!(
                    projection_id = %identity.projection_id(),
                    applied_through = applied_through.get(),
                    "published authoritative projection source"
                );
                did_work = true;
            }
            Ok(SourcePublicationOutcome::BudgetExceeded(kind)) => {
                status.clear_source_unavailable(&key);
                status.record_budget_finding(
                    identity,
                    SourceBudgetFinding {
                        kind,
                        at_sequence: head,
                    },
                );
                state.budget_backoff.insert(key, (head, Instant::now()));
            }
            Ok(SourcePublicationOutcome::HistoryPruned) => {
                status.record_source_unavailable(identity.clone());
                state
                    .pruned_backoff
                    .insert(key.clone(), (head, Instant::now()));
                if state.pruned_logged.insert(key) {
                    tracing::warn!(
                        projection_id = %identity.projection_id(),
                        "projection source publication blocked by pruned history without covering source"
                    );
                }
            }
            Ok(SourcePublicationOutcome::BusyOrDeferred(reason)) => {
                tracing::debug!(
                    projection_id = %identity.projection_id(),
                    reason,
                    "projection source publication deferred"
                );
            }
            Ok(SourcePublicationOutcome::AlreadyCurrent) => {
                status.clear_source_unavailable(&key);
                state.pruned_backoff.remove(&key);
            }
            Ok(SourcePublicationOutcome::NoCommits) => {}
            Err(error) => {
                tracing::warn!(
                    projection_id = %identity.projection_id(),
                    error = ?error,
                    "projection source publication pass failed"
                );
            }
        }
    }
    status.retain_active(&active_identities);
    SourcePassOutcome {
        did_work,
        rest: Duration::ZERO,
    }
}
