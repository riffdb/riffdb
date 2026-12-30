//! Closed production entrypoints for the per-database server source worker
//! (`ADR-0392` Decisions 1-4). Inaccessible to application or public API surfaces.

use std::ops::Deref as _;
use std::path::Path;
use std::sync::Arc;

use riffdb_projection::source_driver::{SourceDriverError, SourceDriverPlan};
use riffdb_storage_api::{ProjectionSourceBudgetKind, StorageError, StorageErrorKind};
use riffdb_types::{
    CommitSequence, FrontierPosition, ProjectionIdentity, ProjectionSourceWorkingBudgetV1,
};

use crate::error::storage_error;
use crate::source_checkpoint_adapter::NativeSourceCheckpointBackend;
use crate::source_evaluation_work::SourceEvaluationWorkOwner;
use crate::source_usage_domain::SourceUsageCensus;
use crate::{RedbJoinedMaintenanceWorkerControl, RedbOperationalPorts};

/// Closed outcome of one bounded D10 abort/collection maintenance step.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceD10StepOutcome {
    /// No aborted or unpinned superseded source object needed maintenance.
    Idle,
    /// D25 source pacing requires waiting before the next maintenance turn.
    PacedWait(std::time::Duration),
    /// One bounded D10 step committed; rest for `rest` before the next step.
    Applied { rest: std::time::Duration },
}

/// Closed outcome of one production source publication attempt for a projection identity.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourcePublicationOutcome {
    /// A new authoritative source was published through `applied_through`.
    Published { applied_through: CommitSequence },
    /// The selected published source already covers the captured application frontier.
    AlreadyCurrent,
    /// No application commits exist yet.
    NoCommits,
    /// Transient contention, cancellation, or pacing deferral; retry next turn.
    BusyOrDeferred(&'static str),
    /// Source exceeds a fixed database source charge budget (`ADR-0392` D3).
    BudgetExceeded(ProjectionSourceBudgetKind),
    /// Pruned history has no covering prior source (`ADR-0392` D2/D7).
    HistoryPruned,
}

/// Snapshot of a projection identity's source-worker scheduling inputs.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProjectionSourceScheduleSnapshot {
    pub application_head: Option<CommitSequence>,
    pub selected_source_applied_through: Option<CommitSequence>,
    pub live_generation_tail: u64,
    pub retention_rollover_demand: u64,
    pub retention_watermark: u64,
}

impl RedbOperationalPorts {
    /// Executes one bounded D10 abort/collection step if an interrupted candidate
    /// or unpinned superseded source object exists.
    #[doc(hidden)]
    pub fn step_source_d10_maintenance_v1(&self) -> Result<SourceD10StepOutcome, StorageError> {
        let control = self.shared_source_control()?;
        let mut guard = control
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::Unavailable))?;
        guard.bind_source_scheduler();
        guard.step_d10_source_maintenance(self)
    }

    /// Reads the bounded scheduling state for one active history projection.
    #[doc(hidden)]
    pub fn projection_source_schedule_snapshot_v1(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionSourceScheduleSnapshot, StorageError> {
        let primary = self.begin_composite_read()?;
        let application_head = primary.application_frontier()?;
        let budget = self.shared.database.source_working_budget();
        let selected_source_applied_through =
            crate::source_reader::read_selected_source(primary.deref(), identity, budget)?
                .map(|(_, object)| object.descriptor().applied_through());
        let live_generation_tail = match self.begin_derived_read() {
            Ok(derived) => {
                let controls = derived
                    .transaction
                    .open_table(crate::layout::PROJECTION_FRONTIER)
                    .map_err(crate::error::table_error)?;
                match crate::derived::read_projection_control_for_schedule(&controls, identity)? {
                    Some(control) => {
                        let published = control.published();
                        match published {
                            Some(pos) => {
                                let frontier_seq = match pos.frontier() {
                                    FrontierPosition::BeforeFirst => 0,
                                    FrontierPosition::AppliedThrough(seq) => seq.get(),
                                };
                                let base_seq = crate::derived::source_base::read_read(
                                    &derived.transaction,
                                    identity,
                                    pos.generation(),
                                    pos.frontier(),
                                    budget,
                                )?
                                .map_or(0, |base| base.applied_through().get());
                                frontier_seq.saturating_sub(base_seq)
                            }
                            None => 0,
                        }
                    }
                    None => 0,
                }
            }
            Err(_) => 0,
        };
        let retention_watermark = match primary.read_value(
            crate::journal::JournalTable::Meta,
            crate::layout::META_RETENTION_WATERMARK.as_bytes(),
        )? {
            None => 0_u64,
            Some(encoded) => {
                riffdb_storage_api::proto_codec::decode_retention_watermark_v1(&encoded)
                    .map_err(crate::error::codec_error)?
                    .into_parts()
                    .0
                    .watermark_sequence()
            }
        };
        let retention_rollover_demand = self
            .shared
            .retention_rollover_demand
            .load(std::sync::atomic::Ordering::Acquire);
        Ok(ProjectionSourceScheduleSnapshot {
            application_head,
            selected_source_applied_through,
            live_generation_tail,
            retention_rollover_demand,
            retention_watermark,
        })
    }

    /// On Standard profile, pre-drains any large journal suffix via ADR-0417's
    /// off-lease in-place checkpoint before taking the Source lane for any tiny
    /// residual barrier drain, so census and native source publication see an
    /// up-to-date redb checkpoint root without stalling writers behind an
    /// unbounded synchronous barrier checkpoint.
    fn ensure_journal_drained_for_source_work(
        &self,
        worker_control: &RedbJoinedMaintenanceWorkerControl,
    ) -> Result<bool, StorageError> {
        if crate::store::changelog_source_control::drained_for_validation(&self.shared)? {
            return Ok(true);
        }
        self.shared
            .pre_drain_journal_off_lease_for_source(|| worker_control.stop_requested())?;
        if worker_control.stop_requested() {
            return Ok(false);
        }
        if crate::store::changelog_source_control::drained_for_validation(&self.shared)? {
            return Ok(true);
        }
        let Some(_lease) = self.shared.mutation_gate.acquire_source()? else {
            return Ok(false);
        };
        // ADR-0420 decision 8: never block on `mutation_gate` waiting for an
        // in-flight asynchronous checkpoint; yield cleanly if one is pending
        // so foreground admission deadlines and capacity refusals never stall.
        if self.shared.async_checkpoint_in_flight()? {
            self.shared.poll_async_checkpoint_locked(false)?;
        }
        if self.shared.source_checkpoint_publication_pending()? {
            return Ok(false);
        }
        match self.shared.publish_pending_journal_prefix().and_then(|()| {
            self.shared
                .checkpoint_published_journal_suffix_for_barrier()
        }) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == StorageErrorKind::Unavailable => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Ensures the engine's `SourceUsageDomain` census is installed so source
    /// allocation quota checks can run, stepping boundedly.
    fn ensure_source_usage_census_ready(
        &self,
        worker_control: &RedbJoinedMaintenanceWorkerControl,
    ) -> Result<bool, StorageError> {
        if self
            .shared
            .database
            .source_usage_domain()
            .complete_observation()
            .is_ok()
        {
            return Ok(true);
        }
        // On Standard profile, ensure pending journal suffix is drained so
        // census sees a consistent checkpoint root.
        if !self.ensure_journal_drained_for_source_work(worker_control)? {
            return Ok(false);
        }
        let mut census = match SourceUsageCensus::start(self) {
            Ok(census) => census,
            Err(error) if error.kind() == StorageErrorKind::Unavailable => return Ok(false),
            Err(error) => return Err(error),
        };
        for _ in 0..16_384 {
            if worker_control.stop_requested() {
                return Ok(false);
            }
            let step = match census.step() {
                Ok(step) => step,
                Err(error) if error.kind() == StorageErrorKind::Unavailable => return Ok(false),
                Err(error) => return Err(error),
            };
            if step.done {
                match census.finish() {
                    Ok(reconstruction) => {
                        drop(reconstruction);
                        return Ok(true);
                    }
                    Err(error) if error.kind() == StorageErrorKind::Unavailable => {
                        return Ok(false);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(false)
    }

    /// Publishes an authoritative source for `identity` on the designated primary
    /// under the shared pacing owner (`ADR-0392` Decisions 1-4).
    #[doc(hidden)]
    pub fn run_projection_source_publication_v1(
        &self,
        identity: &ProjectionIdentity,
        private_staging_parent: &Path,
        worker_control: Arc<RedbJoinedMaintenanceWorkerControl>,
        with_plan: impl FnOnce(
            &ProjectionSourceWorkingBudgetV1,
            &mut dyn FnMut(&SourceDriverPlan<'_>) -> Result<SourcePublicationOutcome, StorageError>,
        ) -> Result<SourcePublicationOutcome, StorageError>,
        drive: impl FnOnce(&mut NativeSourceCheckpointBackend<'_>) -> Result<(), SourceDriverError>,
    ) -> Result<SourcePublicationOutcome, StorageError> {
        if !self.shared.is_source_mode()
            || self
                .shared
                .write_fenced
                .load(std::sync::atomic::Ordering::Acquire)
            || worker_control.stop_requested()
        {
            return Ok(SourcePublicationOutcome::BusyOrDeferred(
                "fenced_or_stopped",
            ));
        }
        // Check if any application commits exist before claiming a worker slot.
        let head = self.begin_composite_read()?.application_frontier()?;
        if head.is_none() {
            return Ok(SourcePublicationOutcome::NoCommits);
        }
        if !self.ensure_source_usage_census_ready(&worker_control)? {
            return Ok(SourcePublicationOutcome::BusyOrDeferred("census_not_ready"));
        }
        if !self.ensure_journal_drained_for_source_work(&worker_control)? {
            return Ok(SourcePublicationOutcome::BusyOrDeferred(
                "pending_journal_drain_busy",
            ));
        }
        // If a crashed candidate still occupies the candidate slot, abort it first.
        if let Ok(usage) = self
            .shared
            .database
            .source_usage_domain()
            .complete_observation()
            && usage.candidate_reserved_bytes().is_some()
        {
            match self.step_source_d10_maintenance_v1() {
                Ok(_) => {
                    return Ok(SourcePublicationOutcome::BusyOrDeferred(
                        "candidate_aborting",
                    ));
                }
                Err(error) if error.kind() == StorageErrorKind::Unavailable => {
                    return Ok(SourcePublicationOutcome::BusyOrDeferred(
                        "candidate_abort_unavailable",
                    ));
                }
                Err(error) => return Err(error),
            }
        }

        let prefix = match self.capture_source_prefix_retention_for_identity(identity) {
            Ok(prefix) => prefix,
            Err(error) if error.kind() == StorageErrorKind::HistoryPruned => {
                return Ok(SourcePublicationOutcome::HistoryPruned);
            }
            Err(error) if error.kind() == StorageErrorKind::Unavailable => {
                return Ok(SourcePublicationOutcome::BusyOrDeferred(
                    "capture_prefix_unavailable",
                ));
            }
            Err(error) => return Err(error),
        };
        let captured_through = prefix.captured_through();
        if prefix
            .prior_source()
            .is_some_and(|prior| prior.descriptor().applied_through() >= captured_through)
        {
            return Ok(SourcePublicationOutcome::AlreadyCurrent);
        }
        let budget = prefix.originating_budget().clone();
        let mut prefix_slot = Some(prefix);
        let mut drive_slot = Some(drive);
        let mut worker_slot = Some(worker_control);
        with_plan(&budget, &mut |plan| {
            let prefix = prefix_slot
                .take()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let drive = drive_slot
                .take()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            let worker_control = worker_slot
                .take()
                .ok_or_else(|| storage_error(StorageErrorKind::InvariantViolation))?;
            self.run_projection_source_publication_with_plan(
                prefix,
                captured_through,
                plan,
                private_staging_parent,
                worker_control,
                drive,
            )
        })
    }

    fn run_projection_source_publication_with_plan(
        &self,
        prefix: crate::store::OriginalPrefixRetentionLease,
        captured_through: CommitSequence,
        plan: &SourceDriverPlan<'_>,
        private_staging_parent: &Path,
        worker_control: Arc<RedbJoinedMaintenanceWorkerControl>,
        drive: impl FnOnce(&mut NativeSourceCheckpointBackend<'_>) -> Result<(), SourceDriverError>,
    ) -> Result<SourcePublicationOutcome, StorageError> {
        let cancellation = Arc::clone(worker_control.cancellation());
        let mut work = SourceEvaluationWorkOwner::new(prefix, cancellation);
        let mut backend = match NativeSourceCheckpointBackend::capture_production(
            self,
            &mut work,
            plan,
            private_staging_parent,
            worker_control,
        ) {
            Ok(backend) => backend,
            Err(SourceDriverError::SourceUnavailable) => {
                return Ok(SourcePublicationOutcome::BusyOrDeferred(
                    "capture_backend_unavailable",
                ));
            }
            Err(SourceDriverError::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable =>
            {
                return Ok(SourcePublicationOutcome::BusyOrDeferred(
                    "capture_backend_storage_unavailable",
                ));
            }
            Err(SourceDriverError::Storage(error)) => return Err(error),
            Err(_) => {
                return Err(storage_error(StorageErrorKind::InvariantViolation));
            }
        };
        match drive(&mut backend) {
            Ok(()) => Ok(SourcePublicationOutcome::Published {
                applied_through: captured_through,
            }),
            Err(SourceDriverError::BudgetExceeded(kind)) => {
                Ok(SourcePublicationOutcome::BudgetExceeded(kind))
            }
            Err(SourceDriverError::Storage(error))
                if error.kind() == StorageErrorKind::LimitExceeded =>
            {
                // Classify whether selected-source or total-source-table budget was exceeded.
                let selected_limit =
                    riffdb_storage_api::effective_projection_selected_source_bytes();
                let budget_kind = match self
                    .shared
                    .database
                    .source_usage_domain()
                    .complete_observation()
                {
                    Ok(usage)
                        if usage
                            .selected_bytes()
                            .saturating_add(usage.candidate_reserved_bytes().unwrap_or(0))
                            >= selected_limit =>
                    {
                        ProjectionSourceBudgetKind::SelectedSourceBytes
                    }
                    _ => ProjectionSourceBudgetKind::TotalSourceTableBytes,
                };
                Ok(SourcePublicationOutcome::BudgetExceeded(budget_kind))
            }
            Err(SourceDriverError::Storage(error))
                if error.kind() == StorageErrorKind::HistoryPruned =>
            {
                Ok(SourcePublicationOutcome::HistoryPruned)
            }
            Err(SourceDriverError::SourceUnavailable) => Ok(
                SourcePublicationOutcome::BusyOrDeferred("drive_source_unavailable"),
            ),
            Err(SourceDriverError::InputChanged) => Ok(SourcePublicationOutcome::BusyOrDeferred(
                "drive_input_changed",
            )),
            Err(SourceDriverError::IncompleteInput) => Ok(
                SourcePublicationOutcome::BusyOrDeferred("drive_incomplete_input"),
            ),
            Err(SourceDriverError::ForeignCustody) => Ok(SourcePublicationOutcome::BusyOrDeferred(
                "drive_foreign_custody",
            )),
            Err(SourceDriverError::Storage(error))
                if error.kind() == StorageErrorKind::Unavailable =>
            {
                Ok(SourcePublicationOutcome::BusyOrDeferred(
                    "drive_storage_unavailable",
                ))
            }
            Err(SourceDriverError::Storage(error)) => Err(error),
            Err(SourceDriverError::Evaluation(_)) => {
                Err(storage_error(StorageErrorKind::InvariantViolation))
            }
        }
    }
}

impl crate::RedbSharedPorts {
    /// Executes one bounded D10 abort/collection step if an interrupted candidate
    /// or unpinned superseded source object exists.
    #[doc(hidden)]
    pub fn step_source_d10_maintenance_v1(&self) -> Result<SourceD10StepOutcome, StorageError> {
        self.operational().step_source_d10_maintenance_v1()
    }

    /// Reads the bounded scheduling state for one active history projection.
    #[doc(hidden)]
    pub fn projection_source_schedule_snapshot_v1(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionSourceScheduleSnapshot, StorageError> {
        self.operational()
            .projection_source_schedule_snapshot_v1(identity)
    }

    /// Publishes an authoritative source for `identity` on the designated primary
    /// under the shared pacing owner (`ADR-0392` Decisions 1-4).
    #[doc(hidden)]
    pub fn run_projection_source_publication_v1(
        &self,
        identity: &ProjectionIdentity,
        private_staging_parent: &Path,
        worker_control: Arc<RedbJoinedMaintenanceWorkerControl>,
        with_plan: impl FnOnce(
            &ProjectionSourceWorkingBudgetV1,
            &mut dyn FnMut(&SourceDriverPlan<'_>) -> Result<SourcePublicationOutcome, StorageError>,
        ) -> Result<SourcePublicationOutcome, StorageError>,
        drive: impl FnOnce(&mut NativeSourceCheckpointBackend<'_>) -> Result<(), SourceDriverError>,
    ) -> Result<SourcePublicationOutcome, StorageError> {
        self.operational().run_projection_source_publication_v1(
            identity,
            private_staging_parent,
            worker_control,
            with_plan,
            drive,
        )
    }
}
