//! Bootstrap, recovery and continuous projection replay under follower custody.
//! These owners never grant source writers or publish partially rebuilt state.
#[path = "replication_acknowledgement_turns.rs"]
mod acknowledgement_turns;
#[path = "replication_projection_tail.rs"]
mod projection_tail;
#[path = "replication_bootstrap_receiver.rs"]
mod receiver;
#[path = "replication_bootstrap_source.rs"]
mod source;
pub use receiver::{
    BootstrapReceiverBuildJob, BootstrapReceiverConnection, BootstrapReceiverJobs,
    BootstrapReceiverTransferJob, FollowerReadSnapshots, FollowerReadView, FollowerReceiver,
    RunningFollowerReceiver,
};
pub use source::{BootstrapSourceJob, BootstrapSourceJobs, HeldBootstrapSourceJob};

use riffdb_catalog::{
    CatalogError, ResolvedProjectionPlan, ValidatedCatalogHistory, validate_catalog_history,
};
#[cfg(test)]
use riffdb_projection::evaluate_and_prepare_projection_commit;
use riffdb_projection::{
    ProjectionGenerationValidationOutcome, ProjectionRecoveryError, ProjectionRecoveryErrorKind,
    validate_projection_generation,
};
use riffdb_storage_api::{
    AuthoritativeScanReader, CatalogRepository, CheckedProjectionSchema, CommitScanRequest,
    ProjectionApplySnapshotReader, ProjectionControlScanV1, ProjectionFailureCodeV1,
    ProjectionLifecycleV1, ProjectionMutationRepository, ProjectionQueryReader,
    ProjectionRecoveryPageLimit, ProjectionRecoveryRepository, StartupValidationInputs,
    StorageError, StorageErrorKind, StructuralEvidenceSession,
};
use riffdb_storage_redb::{
    RedbBootstrapCandidate, RedbPublishedBootstrapCandidate, RedbValidatedBootstrapCandidate,
};
use riffdb_types::{FrontierPosition, ProjectionIdentity};
use std::num::NonZeroU16;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use crate::projection_worker::{
    SidecarProjectionDriverState, drive_sidecar_projection, sidecar_control_from_status,
};

/// Move-only bootstrap rebuild owner. All retained published/candidate positions
/// are enumerated, including historical plans, before final complete scrub.
pub struct BootstrapProjectionRebuild {
    cancellation: Arc<AtomicBool>,
    candidate: RedbBootstrapCandidate,
    history: ValidatedCatalogHistory,
    inputs: StartupValidationInputs,
    progress: ProjectionReplayProgress,
    failed: bool,
}
/// Fully rebuilt and scrubbed private candidate. Only the rebuild worker can
/// construct this result; a storage-only scrub cannot substitute for replay.
pub struct BootstrapRebuiltCandidate {
    candidate: RedbValidatedBootstrapCandidate,
}
impl BootstrapRebuiltCandidate {
    /// Exact source manifest retained through reconstruction and validation.
    pub fn manifest(&self) -> riffdb_storage_api::ReplicationBootstrapManifestV1 {
        self.candidate.manifest()
    }

    /// The predecessor lineage the validated store's own minting fact names
    /// (ADR-0410 Amendment 4 decision 2).
    pub fn minting_predecessor(
        &self,
    ) -> Result<Option<riffdb_storage_api::ChangelogLineageV3>, StorageError> {
        self.candidate.minting_predecessor()
    }

    /// The exact predecessor history, lineage and tail, the validated store's
    /// own minting fact names (ADR-0410 decisions 1 and 3).
    pub fn minting_predecessor_history(
        &self,
    ) -> Result<Option<riffdb_storage_api::ChangelogHistoryStateV3>, StorageError> {
        self.candidate.minting_predecessor_history()
    }

    /// Publishes only after complete semantic replay and scrub. The returned
    /// owner keeps engine exclusion through the durable replacement boundary.
    pub fn publish(
        self,
        path: &std::path::Path,
    ) -> Result<BootstrapPublishedCandidate, StorageError> {
        Ok(BootstrapPublishedCandidate {
            candidate: self.candidate.publish(path)?,
            path: path.to_path_buf(),
        })
    }

    /// As [`Self::publish`], replacing a deposed primary's closed store whose
    /// history roots are `primary` (ADR-0410 Amendment 9 decision 4).
    pub fn publish_over_deposed_primary(
        self,
        path: &std::path::Path,
        primary: riffdb_storage_api::ChangelogHistoryStateV3,
    ) -> Result<BootstrapPublishedCandidate, StorageError> {
        Ok(BootstrapPublishedCandidate {
            candidate: self.candidate.publish_over_deposed_primary(path, primary)?,
            path: path.to_path_buf(),
        })
    }
}

/// Published, fully rebuilt bootstrap with the actual engine lock retained.
/// Only this module's sealed replay result can construct it in server code.
pub struct BootstrapPublishedCandidate {
    candidate: RedbPublishedBootstrapCandidate,
    path: std::path::PathBuf,
}
impl BootstrapPublishedCandidate {
    /// Releases publication exclusion, runs the same production evidence driver
    /// and proof join, and binds the sole applier to this exact source manifest.
    /// A caller must persist its local acknowledgement before reporting attachment.
    pub fn activate(
        self,
        inputs: StartupValidationInputs,
    ) -> Result<riffdb_storage_redb::RedbFollowerApplier, StorageError> {
        self.activate_cancellable(inputs, Arc::new(AtomicBool::new(false)))
            .map(|checked| checked.applier)
    }

    fn activate_cancellable(
        self,
        inputs: StartupValidationInputs,
        cancellation: Arc<AtomicBool>,
    ) -> Result<crate::startup::CheckedRedbFollowerStartup, StorageError> {
        self.activate_with_profiles_cancellable(
            inputs,
            riffdb_storage_redb::RedbCommitProfile::Standard,
            riffdb_storage_redb::JournalExtentProfile::Standard,
            cancellation,
        )
    }

    fn activate_with_all_profiles_cancellable(
        self,
        inputs: StartupValidationInputs,
        commit_profile: riffdb_storage_redb::RedbCommitProfile,
        extent_profile: riffdb_storage_redb::JournalExtentProfile,
        cache_profile: riffdb_storage_redb::RedbCacheProfile,
        cancellation: Arc<AtomicBool>,
    ) -> Result<crate::startup::CheckedRedbFollowerStartup, StorageError> {
        check_cancel(&cancellation)?;
        let manifest = self.candidate.release_for_startup()?;
        let checked = crate::startup::open_redb_follower_startup_with_all_profiles_cancellable(
            &self.path,
            inputs,
            commit_profile,
            extent_profile,
            cache_profile,
            Arc::clone(&cancellation),
        )
        .map_err(|error| match error {
            crate::startup::RedbStartupError::Storage(error) => error,
            _ => corrupt(),
        })?;
        check_cancel(&cancellation)?;
        if checked.database_id != manifest.fence().history().lineage().database_id()
            || checked.applier.journal_tail_history()? != manifest.fence().history()
        {
            return Err(corrupt());
        }
        Ok(checked)
    }

    fn activate_with_profiles_cancellable(
        self,
        inputs: StartupValidationInputs,
        commit_profile: riffdb_storage_redb::RedbCommitProfile,
        extent_profile: riffdb_storage_redb::JournalExtentProfile,
        cancellation: Arc<AtomicBool>,
    ) -> Result<crate::startup::CheckedRedbFollowerStartup, StorageError> {
        self.activate_with_all_profiles_cancellable(
            inputs,
            commit_profile,
            extent_profile,
            riffdb_storage_redb::RedbCacheProfile::Standard,
            cancellation,
        )
    }

    /// Releases physical publication exclusion for unchanged follower startup.
    /// No source acknowledgement or serving readiness is inferred here.
    pub fn release_for_startup(
        self,
    ) -> Result<riffdb_storage_api::ReplicationBootstrapManifestV1, StorageError> {
        self.candidate.release_for_startup()
    }
}

struct CurrentProjection {
    identity: ProjectionIdentity,
    resolved: ResolvedProjectionPlan,
    schema: CheckedProjectionSchema,
    driven: bool,
    validated_by_driver: bool,
    retries: u8,
}

impl BootstrapProjectionRebuild {
    /// Validates the candidate's real historical evidence before evaluating rows.
    /// This proof is joined only to the exact session that produced the candidate.
    pub fn new(
        candidate: RedbBootstrapCandidate,
        inputs: StartupValidationInputs,
        cancellation: Arc<AtomicBool>,
    ) -> Result<Self, StorageError> {
        check_cancel(&cancellation)?;
        let mut session = candidate
            .begin_catalog_preflight(inputs.clone())?
            .with_cancellation(Arc::clone(&cancellation));
        let database = session.database_id();
        let session_id = session.open_session_id();
        let result = validate_catalog_history(&mut session);
        check_cancel(&cancellation)?;
        let (history, end) = result.map_err(catalog_error_to_storage)?.into_parts();
        if !history.matches(database, session_id) {
            return Err(corrupt());
        }
        let candidate = session.finish_preflight(end)?;
        if candidate.catalog_validation_session() != Some(session_id)
            || candidate
                .manifest()
                .fence()
                .history()
                .lineage()
                .database_id()
                != database
        {
            return Err(corrupt());
        }
        Ok(Self {
            cancellation,
            candidate,
            history,
            inputs,
            progress: ProjectionReplayProgress::default(),
            failed: false,
        })
    }

    /// Drives one active catalog projection on `<candidate>.derived` (seeding
    /// from replicated authoritative sources, replaying retained tail, and
    /// validating under D14 to `Clean`). Returns true only after the exact end
    /// of all active projections. Failure prevents further use of this owner.
    pub fn advance(&mut self) -> Result<bool, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        self.failed = true;
        check_cancel(&self.cancellation)?;
        let result = self.advance_inner()?;
        check_cancel(&self.cancellation)?;
        self.failed = false;
        Ok(result)
    }

    fn advance_inner(&mut self) -> Result<bool, StorageError> {
        let head = self
            .candidate
            .manifest()
            .fence()
            .history()
            .tail()
            .frontier()
            .application()
            .map_or(
                FrontierPosition::BeforeFirst,
                FrontierPosition::AppliedThrough,
            );
        self.progress.advance(
            &mut self.candidate,
            &self.history,
            head,
            &self.cancellation,
            None,
        )
    }

    /// Runs the unchanged complete structural/catalog scrub only after every
    /// generation matched independent replay. Publication remains a separate owner.
    pub fn finish(self) -> Result<BootstrapRebuiltCandidate, StorageError> {
        if self.failed || !self.progress.complete {
            return Err(corrupt());
        }
        check_cancel(&self.cancellation)?;
        let candidate = self
            .candidate
            .validate_cancellable(self.inputs, self.cancellation)?;
        Ok(BootstrapRebuiltCandidate { candidate })
    }
}

pub(crate) trait SidecarProjectionStorage:
    CatalogRepository
    + AuthoritativeScanReader
    + ProjectionQueryReader
    + ProjectionApplySnapshotReader
    + ProjectionMutationRepository
    + ProjectionRecoveryRepository
{
}

impl<T> SidecarProjectionStorage for T where
    T: CatalogRepository
        + AuthoritativeScanReader
        + ProjectionQueryReader
        + ProjectionApplySnapshotReader
        + ProjectionMutationRepository
        + ProjectionRecoveryRepository
{
}

pub(crate) struct CancellableSidecarStorage<'a, R> {
    inner: &'a mut R,
    cancellation: &'a AtomicBool,
    on_commit_edge: Option<fn()>,
}

impl<'a, R> CancellableSidecarStorage<'a, R> {
    pub(crate) fn new(
        inner: &'a mut R,
        cancellation: &'a AtomicBool,
        on_commit_edge: Option<fn()>,
    ) -> Self {
        Self {
            inner,
            cancellation,
            on_commit_edge,
        }
    }
}

impl<R: CatalogRepository> CatalogRepository for CancellableSidecarStorage<'_, R> {
    fn read_active_catalog(
        &self,
    ) -> Result<Option<riffdb_storage_api::ActiveCatalogPointerV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_active_catalog()
    }
    fn read_contract_bundle(
        &self,
        lineage: &riffdb_types::ContractLineage,
        version: riffdb_types::ContractVersion,
    ) -> Result<Option<riffdb_storage_api::StoredContractBundleV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_contract_bundle(lineage, version)
    }
    fn read_contract_migration_edge(
        &self,
        predecessor: riffdb_types::ContractBundleHash,
    ) -> Result<Option<riffdb_storage_api::StoredContractMigrationEdgeV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_contract_migration_edge(predecessor)
    }
    fn read_contract_migration_bundle(
        &self,
        migration: riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_contract_migration_bundle(migration)
    }
    fn read_serving_floor_version(
        &self,
        lineage: &riffdb_types::ContractLineage,
    ) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_serving_floor_version(lineage)
    }
}

impl<R: AuthoritativeScanReader> AuthoritativeScanReader for CancellableSidecarStorage<'_, R> {
    fn scan_commits(
        &self,
        request: CommitScanRequest,
    ) -> Result<riffdb_storage_api::CommitScanPageV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.scan_commits(request)
    }
    fn scan_entity_partition(
        &self,
        request: riffdb_storage_api::AuthoritativeEntityPartitionScanRequest,
    ) -> Result<riffdb_storage_api::AuthoritativeEntityPartitionScanPage, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.scan_entity_partition(request)
    }
    fn scan_index(
        &self,
        request: riffdb_storage_api::AuthoritativeIndexScanRequest,
    ) -> Result<riffdb_storage_api::AuthoritativeIndexScanPage, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.scan_index(request)
    }
}

impl<R: ProjectionQueryReader> ProjectionQueryReader for CancellableSidecarStorage<'_, R> {
    fn query_projection(
        &self,
        request: &riffdb_storage_api::ProjectionQueryRequest,
    ) -> Result<riffdb_storage_api::ProjectionQueryResult, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.query_projection(request)
    }
    fn read_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<riffdb_storage_api::ProjectionStatus, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_projection_status(identity)
    }
}

impl<R: ProjectionApplySnapshotReader> ProjectionApplySnapshotReader
    for CancellableSidecarStorage<'_, R>
{
    fn capture_apply_batch_snapshot(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Box<dyn riffdb_storage_api::ProjectionBatchSnapshot>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.capture_apply_batch_snapshot(identity)
    }
    fn read_apply_snapshot(
        &self,
        request: &riffdb_storage_api::ProjectionApplySnapshotRequest,
    ) -> Result<riffdb_storage_api::ProjectionApplySnapshot, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_apply_snapshot(request)
    }
}

impl<R: ProjectionMutationRepository> ProjectionMutationRepository
    for CancellableSidecarStorage<'_, R>
{
    fn resolve_projection_batch(
        &self,
        request: &riffdb_storage_api::ProjectionApplyBatchV1,
    ) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.resolve_projection_batch(request)
    }
    fn apply_projection_batch(
        &mut self,
        request: &riffdb_storage_api::ProjectionApplyBatchV1,
    ) -> Result<riffdb_storage_api::ProjectionApplyBatchResult, StorageError> {
        check_cancel(self.cancellation)?;
        let result = self.inner.apply_projection_batch(request)?;
        if let Some(edge) = self.on_commit_edge {
            edge();
        }
        Ok(result)
    }
    fn apply_projection(
        &mut self,
        request: &riffdb_storage_api::ProjectionApplyRequestV1,
    ) -> Result<riffdb_storage_api::ProjectionApplyResult, StorageError> {
        check_cancel(self.cancellation)?;
        let result = self.inner.apply_projection(request)?;
        if let Some(edge) = self.on_commit_edge {
            edge();
        }
        Ok(result)
    }
    fn transition_projection_control(
        &mut self,
        operation: riffdb_storage_api::ProjectionControlOperation,
    ) -> Result<riffdb_storage_api::ProjectionControlResult, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.transition_projection_control(operation)
    }
    fn seed_candidate_from_authoritative_source(
        &mut self,
        schema: &CheckedProjectionSchema,
        expected: &riffdb_storage_api::StoredProjectionControlV1,
    ) -> Result<riffdb_storage_api::ProjectionSeedResult, StorageError> {
        check_cancel(self.cancellation)?;
        let result = self
            .inner
            .seed_candidate_from_authoritative_source(schema, expected)?;
        if let Some(edge) = self.on_commit_edge {
            edge();
        }
        Ok(result)
    }
    fn collect_retired_projection_generations(
        &mut self,
        identity: &ProjectionIdentity,
    ) -> Result<bool, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.collect_retired_projection_generations(identity)
    }
}

impl<R: ProjectionRecoveryRepository> ProjectionRecoveryRepository
    for CancellableSidecarStorage<'_, R>
{
    fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.scan_projection_controls(after, limit)
    }
    fn validate_projection_recovery_page(
        &self,
        request: &riffdb_storage_api::ProjectionRecoveryValidationRequestV1,
    ) -> Result<riffdb_storage_api::ProjectionRecoveryValidationResultV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.validate_projection_recovery_page(request)
    }
    fn read_generation_source_base(
        &self,
        schema: &CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
    ) -> Result<Option<riffdb_storage_api::GenerationSourceBaseV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_generation_source_base(schema, generation)
    }
    fn read_generation_source_base_frontier(
        &self,
        schema: &CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
    ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner
            .read_generation_source_base_frontier(schema, generation)
    }
    fn read_generation_source_row(
        &self,
        schema: &CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
        group_key: &riffdb_types::ProjectionGroupKey,
    ) -> Result<Option<riffdb_storage_api::StoredProjectionStateV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner
            .read_generation_source_row(schema, generation, group_key)
    }
    fn scan_generation_source_rows_page(
        &self,
        schema: &CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
        after: Option<&[u8]>,
    ) -> Result<riffdb_storage_api::ProjectionSourceSeedRowPageV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner
            .scan_generation_source_rows_page(schema, generation, after)
    }
    fn read_selected_source_applied_through(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
        check_cancel(self.cancellation)?;
        self.inner.read_selected_source_applied_through(identity)
    }
    fn retention_rollover_demand(&self) -> u64 {
        self.inner.retention_rollover_demand()
    }
    fn read_retention_watermark_and_event_free_prefix(
        &self,
        after_exclusive: u64,
    ) -> Result<(u64, bool), StorageError> {
        check_cancel(self.cancellation)?;
        self.inner
            .read_retention_watermark_and_event_free_prefix(after_exclusive)
    }
}

#[derive(Default)]
struct ProjectionReplayProgress {
    after: Option<ProjectionIdentity>,
    current: Option<CurrentProjection>,
    driver_state: SidecarProjectionDriverState,
    complete: bool,
}

impl ProjectionReplayProgress {
    fn advance<R: SidecarProjectionStorage>(
        &mut self,
        owner: &mut R,
        history: &ValidatedCatalogHistory,
        head: FrontierPosition,
        cancellation: &AtomicBool,
        on_commit_edge: Option<fn()>,
    ) -> Result<bool, StorageError> {
        if self.complete {
            return Ok(true);
        }
        if self.current.is_none() {
            let Some(identity) = active_projection_identity_after(history, self.after.as_ref())
            else {
                self.complete = true;
                return Ok(true);
            };
            let resolved = history
                .resolve_projection(&identity)
                .map_err(catalog_error_to_storage)?;
            let schema = resolved.checked_group_schema().map_err(|_| corrupt())?;
            self.current = Some(CurrentProjection {
                identity,
                resolved,
                schema,
                driven: false,
                validated_by_driver: false,
                retries: 0,
            });
            return Ok(false);
        }

        let current = self.current.as_mut().ok_or_else(corrupt)?;
        if !current.driven {
            let before = owner.read_projection_status(&current.identity)?;
            let already_ready_at_head = before.lifecycle() == ProjectionLifecycleV1::Ready
                && before
                    .published()
                    .is_some_and(|position| position.frontier() == head);
            drive_sidecar_projection(
                CancellableSidecarStorage::new(owner, cancellation, on_commit_edge),
                &current.resolved,
                current.schema.clone(),
                &mut self.driver_state,
            )?;
            check_cancel(cancellation)?;
            let status = owner.read_projection_status(&current.identity)?;
            match status.lifecycle() {
                ProjectionLifecycleV1::Ready => {
                    current.driven = true;
                    current.validated_by_driver =
                        already_ready_at_head && status.published() == before.published();
                    return Ok(false);
                }
                ProjectionLifecycleV1::Invalid => {
                    if status.failure().is_some_and(|failure| {
                        matches!(
                            failure.code(),
                            ProjectionFailureCodeV1::SourceUnavailable
                                | ProjectionFailureCodeV1::MissingCommit
                        )
                    }) {
                        return Err(StorageError::new(StorageErrorKind::SourceUnavailable, None));
                    }
                    return Err(corrupt());
                }
                _ => {
                    current.retries = current.retries.saturating_add(1);
                    if current.retries > 4 {
                        return Err(StorageError::new(StorageErrorKind::SourceUnavailable, None));
                    }
                    return Ok(false);
                }
            }
        }

        if current.validated_by_driver {
            // `drive_sidecar_projection` already ran D14
            // `validate_and_recover_projection_generation` on this exact
            // published generation at `head` and proved `Clean`.
            self.after = Some(current.identity.clone());
            self.current = None;
            return Ok(false);
        }
        // Independently validate the newly built/rebuilt Ready published
        // generation under D14 and inspect the exact outcome (never discarding
        // the validation result).
        let status = owner.read_projection_status(&current.identity)?;
        let published = status.published().ok_or_else(corrupt)?;
        if published.frontier() != head {
            current.driven = false;
            current.retries = current.retries.saturating_add(1);
            if current.retries > 4 {
                return Err(corrupt());
            }
            return Ok(false);
        }
        let control = sidecar_control_from_status(&status)?;
        let reader = CancellableRecovery {
            candidate: &*owner,
            cancellation,
        };
        let outcome = validate_projection_generation(
            &reader,
            &current.resolved,
            current.schema.clone(),
            &control,
            head,
            published.generation(),
            recovery_page_limit()?,
        )
        .map_err(recovery_error_to_storage)?;
        check_cancel(cancellation)?;
        match outcome {
            ProjectionGenerationValidationOutcome::Clean(_) => {
                self.after = Some(current.identity.clone());
                self.current = None;
                Ok(false)
            }
            ProjectionGenerationValidationOutcome::Finding(_)
            | ProjectionGenerationValidationOutcome::FenceChanged => Err(corrupt()),
        }
    }
}

fn active_projection_identity_after(
    history: &ValidatedCatalogHistory,
    after: Option<&ProjectionIdentity>,
) -> Option<ProjectionIdentity> {
    let bundle = history.active()?;
    let mut identities: Vec<ProjectionIdentity> = bundle
        .bundle()
        .projections()
        .iter()
        .map(|plan| {
            ProjectionIdentity::new(
                bundle.lineage().clone(),
                plan.projection_id(),
                plan.plan_hash(),
            )
        })
        .collect();
    identities.sort();
    identities.into_iter().find(|identity| match after {
        None => true,
        Some(after) => identity > after,
    })
}

fn catalog_error_to_storage(error: CatalogError) -> StorageError {
    StorageError::new(
        error
            .storage_kind()
            .unwrap_or(StorageErrorKind::CorruptData),
        None,
    )
}

fn recovery_error_to_storage(error: ProjectionRecoveryError) -> StorageError {
    use riffdb_projection::{ProjectionCoreErrorKind, ProjectionEvaluationErrorKind};
    match error.kind() {
        ProjectionRecoveryErrorKind::HistoryPruned => {
            StorageError::new(StorageErrorKind::HistoryPruned, None)
        }
        ProjectionRecoveryErrorKind::Evaluation(kind) => StorageError::new(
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
        ),
        ProjectionRecoveryErrorKind::Control(kind) => StorageError::new(
            match kind {
                ProjectionCoreErrorKind::StorageUnavailable => StorageErrorKind::Unavailable,
                ProjectionCoreErrorKind::CommitStatusUnknown => {
                    StorageErrorKind::CommitStatusUnknown
                }
                ProjectionCoreErrorKind::LimitExceeded
                | ProjectionCoreErrorKind::WaiterCapacityExceeded => {
                    StorageErrorKind::LimitExceeded
                }
                ProjectionCoreErrorKind::GenerationExhausted => StorageErrorKind::SequenceExhausted,
                ProjectionCoreErrorKind::Integrity => StorageErrorKind::CorruptData,
            },
            None,
        ),
        ProjectionRecoveryErrorKind::Integrity => corrupt(),
    }
}

/// Replays required local generations while retaining the original locked engine.
/// The returned store grants no readiness; ordinary full startup must follow.
pub(crate) fn recover_follower_projections(
    store: riffdb_storage_redb::RedbFollowerStore,
    inputs: StartupValidationInputs,
    cancellation: Arc<AtomicBool>,
) -> Result<riffdb_storage_redb::RedbFollowerStore, StorageError> {
    check_cancel(&cancellation)?;
    let session = store.begin_projection_recovery(inputs, Arc::clone(&cancellation))?;
    let owner = rebuild_follower_projection_session(session, cancellation)?;
    let store = owner.finish_rebuild()?;
    follower_recovery_edge("rebuilt");
    Ok(store)
}

/// Shared private replay under catalog proof; callers retain the final scrub gate.
pub(crate) fn rebuild_follower_projection_session(
    mut session: riffdb_storage_redb::RedbFollowerRecoveryCatalogSession,
    cancellation: Arc<AtomicBool>,
) -> Result<riffdb_storage_redb::RedbFollowerProjectionRecovery, StorageError> {
    check_cancel(&cancellation)?;
    let database = session.database_id();
    let session_id = session.open_session_id();
    let (outcome, end) = validate_catalog_history(&mut session)
        .map_err(catalog_error_to_storage)?
        .into_parts();
    let history = outcome;
    if !history.matches(database, session_id) {
        return Err(corrupt());
    }
    let mut owner = session.finish_preflight(end)?;
    if owner.catalog_validation_session() != session_id
        || owner.materialized_history()?.lineage().database_id() != database
    {
        return Err(corrupt());
    }
    let head = owner
        .materialized_history()?
        .tail()
        .frontier()
        .application()
        .map_or(
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough,
        );
    let on_commit_edge: fn() = || follower_recovery_edge("replay-committed");
    let mut progress = ProjectionReplayProgress::default();
    loop {
        check_cancel(&cancellation)?;
        if progress.advance(
            &mut owner,
            &history,
            head,
            &cancellation,
            Some(on_commit_edge),
        )? {
            break;
        }
    }
    check_cancel(&cancellation)?;
    Ok(owner)
}

fn follower_recovery_edge(_edge: &str) {
    #[cfg(test)]
    if std::env::var("RIFFDB_FOLLOWER_PROJECTION_RECOVERY_EDGE").as_deref() == Ok(_edge) {
        std::process::exit(93);
    }
}
fn recovery_page_limit() -> Result<ProjectionRecoveryPageLimit, StorageError> {
    ProjectionRecoveryPageLimit::new(NonZeroU16::new(500).ok_or_else(corrupt)?)
        .map_err(|_| corrupt())
}
fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData, None)
}

pub(crate) fn check_cancel(flag: &AtomicBool) -> Result<(), StorageError> {
    if flag.load(Ordering::Acquire) {
        return Err(StorageError::new(StorageErrorKind::Unavailable, None));
    }
    Ok(())
}
struct CancellableRecovery<'a, R> {
    candidate: &'a R,
    cancellation: &'a AtomicBool,
}
impl<R: AuthoritativeScanReader> AuthoritativeScanReader for CancellableRecovery<'_, R> {
    fn scan_commits(
        &self,
        request: CommitScanRequest,
    ) -> Result<riffdb_storage_api::CommitScanPageV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate.scan_commits(request)
    }
    fn scan_entity_partition(
        &self,
        request: riffdb_storage_api::AuthoritativeEntityPartitionScanRequest,
    ) -> Result<riffdb_storage_api::AuthoritativeEntityPartitionScanPage, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate.scan_entity_partition(request)
    }
    fn scan_index(
        &self,
        request: riffdb_storage_api::AuthoritativeIndexScanRequest,
    ) -> Result<riffdb_storage_api::AuthoritativeIndexScanPage, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate.scan_index(request)
    }
}
impl<R: ProjectionRecoveryRepository> ProjectionRecoveryRepository for CancellableRecovery<'_, R> {
    fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate.scan_projection_controls(after, limit)
    }
    fn validate_projection_recovery_page(
        &self,
        request: &riffdb_storage_api::ProjectionRecoveryValidationRequestV1,
    ) -> Result<riffdb_storage_api::ProjectionRecoveryValidationResultV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate.validate_projection_recovery_page(request)
    }
    fn read_generation_source_base(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
    ) -> Result<Option<riffdb_storage_api::GenerationSourceBaseV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate
            .read_generation_source_base(schema, generation)
    }
    fn read_generation_source_base_frontier(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
    ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate
            .read_generation_source_base_frontier(schema, generation)
    }
    fn read_generation_source_row(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
        group_key: &riffdb_types::ProjectionGroupKey,
    ) -> Result<Option<riffdb_storage_api::StoredProjectionStateV1>, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate
            .read_generation_source_row(schema, generation, group_key)
    }
    fn scan_generation_source_rows_page(
        &self,
        schema: &riffdb_storage_api::CheckedProjectionSchema,
        generation: riffdb_types::ProjectionGeneration,
        after: Option<&[u8]>,
    ) -> Result<riffdb_storage_api::ProjectionSourceSeedRowPageV1, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate
            .scan_generation_source_rows_page(schema, generation, after)
    }
    fn read_selected_source_applied_through(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Option<riffdb_types::CommitSequence>, StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate
            .read_selected_source_applied_through(identity)
    }
    fn retention_rollover_demand(&self) -> u64 {
        self.candidate.retention_rollover_demand()
    }
    fn read_retention_watermark_and_event_free_prefix(
        &self,
        after_exclusive: u64,
    ) -> Result<(u64, bool), StorageError> {
        check_cancel(self.cancellation)?;
        self.candidate
            .read_retention_watermark_and_event_free_prefix(after_exclusive)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use riffdb_catalog::ValidatedContractBundle;
    use riffdb_storage_api::*;
    use riffdb_storage_redb::{RedbBootstrapMaterializer, RedbBootstrapStage};
    use riffdb_types::*;
    use std::num::NonZeroU64;

    pub(super) fn inputs() -> StartupValidationInputs {
        let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
        StartupValidationInputs::new(
            Timestamp::new(1_000, 0).unwrap(),
            ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        )
    }

    pub(crate) fn bootstrap(
        ports: &mut riffdb_storage_redb::RedbOperationalPorts,
        database: DatabaseId,
    ) {
        let capability = CapabilityId::from_unix_milliseconds_and_random(1, [0x31; 10]).unwrap();
        let digest =
            CapabilityTokenDigest::from_hmac_bytes(DigestKeyId::new(1).unwrap(), [0x11; 32]);
        let time = Timestamp::new(100, 0).unwrap();
        let requested = CapabilityRequestedRecordV1::new(
            database,
            Environment::new("test").unwrap(),
            ActorId::new("bootstrap-test").unwrap(),
            ActorKind::Human,
            std::num::NonZeroU32::new(60).unwrap(),
            vec![Audience::new("riffdb-test").unwrap()],
            CapabilityGrantV1::new(
                TenantScope::Global,
                PartitionScopeV1::All,
                CapabilityPermissionsV1::new(vec![
                    CapabilityPermissionV1::unparameterized(
                        CapabilityPermissionKindV1::AdministerCapabilities,
                    )
                    .unwrap(),
                ])
                .unwrap(),
                vec![],
                NonZeroU16::MIN,
                vec![],
            )
            .unwrap(),
        )
        .unwrap();
        let start = BootstrapServiceAuditStartV1::new(
            RequestId::from_unix_milliseconds_and_random(1, [0x20; 10]).unwrap(),
            time,
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::new([ServiceAuditTargetV1::Capability(capability)]).unwrap(),
            None,
        )
        .unwrap();
        let result = ports
            .bootstrap_capability(
                &CapabilityBootstrapIntentV1::new(
                    capability,
                    requested,
                    BootstrapDigestCandidatesV1::new(vec![digest], digest).unwrap(),
                    time,
                    Timestamp::new(160, 0).unwrap(),
                    start,
                )
                .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            result,
            CapabilityBootstrapResult::BootstrapCreated { .. }
        ));
    }

    // req: REP-002, REP-003, REC-001
    #[test]
    fn bootstrap_worker_uses_real_catalog_evidence_and_scrubs_all_retained_projections() {
        let (_scope, path) =
            crate::real_storage_support::temporary_database_scope("bootstrap-projection-worker");
        let startup = crate::startup::open_redb_startup(
            &path,
            inputs(),
            &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
        )
        .unwrap();
        let (database, _, _, _, _, mut ports) = startup.into_parts();
        bootstrap(&mut ports, database);
        let bundle = ValidatedContractBundle::from_compiler_bundle(riffdb_contract_compiler::compile_contract_source(
            "contract BootstrapProjection version 1 { event Added { group: i64 } projection Totals { source event Added key (group) measure n = count() frontier transactionally_ordered } projection Others { source event Added where group == 2 key (group) measure n = count() frontier transactionally_ordered } }").unwrap()).unwrap();
        assert!(matches!(
            ports
                .activate_catalog(&CatalogActivationIntentV1::new(
                    None,
                    bundle.to_stored().unwrap(),
                    RequestId::from_unix_milliseconds_and_random(1, [0x21; 10]).unwrap(),
                    AuditPrincipalV1::new(
                        ActorId::new("bootstrap-test").unwrap(),
                        ActorKind::Human,
                        CapabilityId::from_unix_milliseconds_and_random(1, [0x31; 10]).unwrap(),
                        NonZeroU64::MIN
                    ),
                    Timestamp::new(100, 0).unwrap(),
                    None
                ))
                .unwrap(),
            CatalogActivationResult::Activated { .. }
        ));
        for plan in bundle.bundle().projections() {
            let schema = CheckedProjectionSchema::new(
                bundle
                    .bundle()
                    .bound_projection_group_schema(plan.projection_id())
                    .unwrap(),
            );
            let ProjectionControlResult::Updated(expected) = ports
                .transition_projection_control(ProjectionControlOperation::CreateInitial { schema })
                .unwrap()
            else {
                panic!("create control");
            };
            let ProjectionControlResult::Updated(expected) = ports
                .transition_projection_control(ProjectionControlOperation::StartInitialScan {
                    expected,
                })
                .unwrap()
            else {
                panic!("start control");
            };
            let ProjectionControlResult::Updated(expected) = ports
                .transition_projection_control(ProjectionControlOperation::PublishCandidate {
                    expected,
                })
                .unwrap()
            else {
                panic!("publish");
            };
            assert!(matches!(
                ports
                    .transition_projection_control(ProjectionControlOperation::AllocateRebuild {
                        expected
                    })
                    .unwrap(),
                ProjectionControlResult::Updated(_)
            ));
        }
        let directory = path.parent().unwrap();
        let held = ports
            .prepare_replication_bootstrap_v3(
                &directory.join("source-transfer"),
                ReplicationSourceHoldIdV1::new([0x63; 16]).unwrap(),
            )
            .unwrap();
        let manifest = held.manifest();
        let source_controls = ports
            .scan_projection_controls(
                None,
                ProjectionRecoveryPageLimit::new(NonZeroU16::new(10).unwrap()).unwrap(),
            )
            .unwrap();
        let mut stage =
            RedbBootstrapStage::create(&directory.join("receiver-transfer"), manifest).unwrap();
        for ordinal in 1..=manifest.page_count() {
            stage
                .append(&held.read_page(ordinal).unwrap().encode().unwrap())
                .unwrap();
        }
        let mut materializer = RedbBootstrapMaterializer::create(
            &directory.join("candidate"),
            stage.into_materialization_input().unwrap(),
        )
        .unwrap();
        while materializer.copy_next_page().unwrap().is_some() {}
        let cancellation = Arc::new(AtomicBool::new(false));
        let mut worker = BootstrapProjectionRebuild::new(
            materializer
                .finish(
                    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                        .unwrap(),
                )
                .unwrap(),
            inputs(),
            Arc::clone(&cancellation),
        )
        .unwrap();
        assert!(!worker.advance().unwrap());
        cancellation.store(true, Ordering::Release);
        assert_eq!(
            worker.advance().unwrap_err().kind(),
            StorageErrorKind::Unavailable
        );
        assert!(worker.finish().is_err());
        let input = RedbBootstrapStage::open(&directory.join("receiver-transfer"), manifest)
            .unwrap()
            .into_materialization_input()
            .unwrap();
        let candidate = RedbBootstrapMaterializer::open(&directory.join("candidate"), input)
            .unwrap()
            .finish(
                riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                    .unwrap(),
            )
            .unwrap();
        let mut worker =
            BootstrapProjectionRebuild::new(candidate, inputs(), Arc::new(AtomicBool::new(false)))
                .unwrap();
        assert!(worker.history.active().is_some());
        let mut steps = 0;
        while !worker.advance().unwrap() {
            steps += 1;
            assert!(steps < 30);
        }
        assert!(steps >= 4, "both retained projections driven and validated");
        let _ = source_controls;
        // ADR-0248: do not pin source control bytes on the candidate. The
        // worker must still have walked every catalog projection.
        let rebuilt = worker.finish().unwrap();
        assert_eq!(rebuilt.manifest(), manifest);
        let target = directory.join("follower.redb");
        rebuilt
            .publish(&target)
            .unwrap()
            .release_for_startup()
            .unwrap();
        let recovered = recover_follower_projections(
            riffdb_storage_redb::RedbFollowerStore::open(&target).unwrap(),
            inputs(),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap();
        assert!(
            riffdb_storage_redb::RedbFollowerStore::open(&target).is_err(),
            "recovery keeps engine custody through dormant handoff"
        );
        drop(recovered);
        let checked = crate::startup::open_redb_follower_startup(&target, inputs()).unwrap();
        assert_eq!(
            checked.applier.journal_tail_history().unwrap(),
            manifest.fence().history()
        );
        assert_eq!(
            bundle.bundle().projections().len(),
            2,
            "both catalog projections must remain declared"
        );
        let _ = source_controls;
    }
}

#[cfg(test)]
#[path = "replication_projection_recovery_tests.rs"]
pub(crate) mod projection_recovery_tests;

/// A bootstrap manifest item stating, as a sender's lineage, the lineage the
/// manifest records when its bytes decode, and a fixed lineage otherwise
/// (ADR-0410 Amendment 6 decision 1).
#[cfg(test)]
pub(crate) fn manifest_item(manifest: Vec<u8>) -> riffdb_service::ReplicationItem {
    let sender = match riffdb_storage_api::ReplicationBootstrapManifestV1::decode(&manifest) {
        Ok(decoded) => {
            let lineage = decoded.fence().history().lineage();
            riffdb_service::ReplicationSenderLineage {
                database_id: lineage.database_id(),
                history_incarnation: lineage.history_incarnation(),
                leadership_epoch: lineage.leadership_epoch().get(),
                catalog_digest: lineage.catalog_digest(),
            }
        }
        Err(_) => riffdb_service::ReplicationSenderLineage {
            database_id: riffdb_types::DatabaseId::from_bytes([
                0x01, 0x8f, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x01,
            ])
            .expect("a UUIDv7 database id"),
            history_incarnation: 1,
            leadership_epoch: 1,
            catalog_digest: riffdb_storage_api::AuthoritativeStateCatalogV3.digest(),
        },
    };
    riffdb_service::ReplicationItem::BootstrapManifest { manifest, sender }
}
