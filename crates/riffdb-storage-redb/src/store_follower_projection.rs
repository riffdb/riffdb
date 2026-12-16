//! Derived projection persistence in the follower's `<db>.derived` sidecar
//! (`ADR-0392` decisions 10 and 12). No authoritative row, source control,
//! receipt, allocator, or primary mutation gate is touched here.
use super::*;
use crate::derived::DerivedSidecarHost;
use crate::projection_replay::{ProjectionReplayStage, stage_projection_replay};
use riffdb_storage_api::{
    AuthoritativeEntityPartitionScanPage, AuthoritativeEntityPartitionScanRequest,
    AuthoritativeIndexScanPage, AuthoritativeIndexScanRequest, AuthoritativeScanReader,
    CheckedProjectionSchema, CommitScanPageV1, CommitScanRequest, GenerationSourceBaseV1,
    ProjectionApplyBatchResult, ProjectionApplyBatchV1, ProjectionApplyRequestV1,
    ProjectionApplyResult, ProjectionApplySnapshot, ProjectionApplySnapshotReader,
    ProjectionApplySnapshotRequest, ProjectionBatchSnapshot, ProjectionControlOperation,
    ProjectionControlResult, ProjectionControlScanV1, ProjectionMutationRepository,
    ProjectionQueryReader, ProjectionQueryRequest, ProjectionQueryResult,
    ProjectionRecoveryPageLimit, ProjectionRecoveryRepository,
    ProjectionRecoveryValidationRequestV1, ProjectionRecoveryValidationResultV1,
    ProjectionSeedResult, ProjectionSourceSeedRowPageV1, ProjectionStatus, StoredProjectionApplyV1,
    StoredProjectionControlV1, StoredProjectionStateV1,
};
use riffdb_types::{
    CommitSequence, ProjectionGeneration, ProjectionGroupKey, ProjectionIdentity,
    ProjectionSourceWorkingBudgetV1,
};

/// Cloneable derived-sidecar projection handle for a follower store (`ADR-0392`
/// decisions 10 and 12). Reads authoritative history/sources read-only and
/// writes ONLY `<db>.derived`, never acquiring the primary mutation gate.
#[derive(Clone)]
pub struct RedbFollowerProjectionPorts {
    shared: Arc<SharedRedb>,
}

impl RedbFollowerProjectionPorts {
    pub(crate) fn from_shared(shared: Arc<SharedRedb>) -> Self {
        Self { shared }
    }
    /// Captures applied history, the separately retained local acknowledgement,
    /// and a fresh semantic read snapshot (including the latest `<db>.derived`
    /// view) for publishing updated follower projection state.
    pub fn capture_read_progress_snapshot(
        &self,
    ) -> Result<
        (
            ChangelogHistoryStateV3,
            ReplicationFollowerStateV3,
            crate::RedbOwnedSnapshot,
        ),
        StorageError,
    > {
        capture_follower_read_progress_snapshot(&self.shared)
    }

    /// Exact materialized history currently committed in the follower's redb.
    pub fn materialized_history(&self) -> Result<ChangelogHistoryStateV3, StorageError> {
        let access = RedbReadAccess::Durable(self.shared.capture_checkpoint_root()?);
        crate::changelog_v3_roots::read_checkpoint_roots(&access)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))
    }
}

fn capture_follower_read_progress_snapshot(
    shared: &Arc<SharedRedb>,
) -> Result<
    (
        ChangelogHistoryStateV3,
        ReplicationFollowerStateV3,
        crate::RedbOwnedSnapshot,
    ),
    StorageError,
> {
    let access = RedbReadAccess::Durable(shared.capture_checkpoint_root()?);
    let history = crate::changelog_v3_roots::read_checkpoint_roots(&access)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    crate::follower_lifecycle::preserve_attached_lifecycle(
        &access,
        history.lineage().database_id(),
        history.lineage().history_incarnation(),
    )?;
    let meta = access.open_table(META).map_err(table_error)?;
    let row = meta
        .get(key(N::ReplicationFollowerState)?)
        .map_err(precommit_storage_error)?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    let state = *decode_replication_follower_state_v3(row.value())
        .map_err(crate::error::codec_error)?
        .value();
    let (lineage, applied, _) = state
        .attached_state()
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
    if lineage != history.lineage() || applied != history.tail() {
        return Err(storage_error(StorageErrorKind::CorruptData));
    }
    drop(row);
    drop(meta);
    let (derived, engine) = shared.captured_derived_read()?;
    Ok((
        history,
        state,
        crate::owned_snapshot::RedbOwnedSnapshot::from_read_access(access)
            .with_derived(derived, engine)
            .with_source_pins(Arc::clone(&shared.derived_source_pins)),
    ))
}

impl DerivedSidecarHost for RedbFollowerProjectionPorts {
    fn begin_composite_read(&self) -> Result<RedbReadAccess, StorageError> {
        Ok(RedbReadAccess::Durable(
            self.shared.capture_checkpoint_root()?,
        ))
    }
    fn begin_derived_read(&self) -> Result<crate::derived::DerivedReadAccess, StorageError> {
        self.shared.begin_derived_read()
    }
    fn begin_derived_write(&self) -> Result<crate::store::DerivedWriteAccess, StorageError> {
        self.shared.begin_derived_write()
    }
    fn source_working_budget(&self) -> &ProjectionSourceWorkingBudgetV1 {
        self.shared.database.source_working_budget()
    }
    fn source_pins(&self) -> Option<&crate::source_pins::SourcePins> {
        Some(&self.shared.source_pins)
    }
}

impl DerivedSidecarHost for RedbFollowerApplier {
    fn begin_composite_read(&self) -> Result<RedbReadAccess, StorageError> {
        self.replay_read_access()
    }
    fn begin_derived_read(&self) -> Result<crate::derived::DerivedReadAccess, StorageError> {
        self.ensure_live()?;
        self.shared.begin_derived_read()
    }
    fn begin_derived_write(&self) -> Result<crate::store::DerivedWriteAccess, StorageError> {
        self.ensure_live()?;
        self.shared.begin_derived_write()
    }
    fn source_working_budget(&self) -> &ProjectionSourceWorkingBudgetV1 {
        self.shared.database.source_working_budget()
    }
    fn source_pins(&self) -> Option<&crate::source_pins::SourcePins> {
        Some(&self.shared.source_pins)
    }
}

impl RedbFollowerApplier {
    /// Returns a cloneable handle for asynchronous follower projection catch-up
    /// on `<db>.derived` (`ADR-0392` decision 12).
    pub fn projection_ports(&self) -> Result<RedbFollowerProjectionPorts, StorageError> {
        self.ensure_live()?;
        Ok(RedbFollowerProjectionPorts {
            shared: Arc::clone(&self.shared),
        })
    }
    /// Opens the complete canonical authoritative inventory at one immutable
    /// follower pin. This is read evidence only; it grants no source publication,
    /// downstream replication, or serving-readiness authority.
    pub fn authoritative_state_v3(
        &self,
    ) -> Result<
        Box<dyn riffdb_storage_api::AuthoritativeStateCursorV3>,
        riffdb_storage_api::ChangelogCursorErrorV3,
    > {
        self.ensure_live()?;
        let root = self.shared.capture_checkpoint_root()?;
        let history = crate::changelog_v3_roots::read_checkpoint_roots(&root)?
            .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        crate::follower_lifecycle::preserve_attached_lifecycle(
            &root,
            history.lineage().database_id(),
            history.lineage().history_incarnation(),
        )?;
        crate::changelog_v3_cursor::state::open_attached(root, history)
    }

    /// Pins one immutable durable follower root and its exact history binding.
    /// This grants read capabilities only, not publication or serving readiness.
    pub fn capture_read_snapshot(
        &self,
    ) -> Result<(ChangelogHistoryStateV3, crate::RedbOwnedSnapshot), StorageError> {
        let (history, _, snapshot) = self.capture_read_progress_snapshot()?;
        Ok((history, snapshot))
    }

    /// Captures applied history, the separately retained local acknowledgement,
    /// and semantic reads in one immutable pin. Restart may expose an applied
    /// prefix whose acknowledgement is absent or older; observation never fills it.
    pub fn capture_read_progress_snapshot(
        &self,
    ) -> Result<
        (
            ChangelogHistoryStateV3,
            ReplicationFollowerStateV3,
            crate::RedbOwnedSnapshot,
        ),
        StorageError,
    > {
        self.ensure_live()?;
        capture_follower_read_progress_snapshot(&self.shared)
    }

    fn replay_read_access(&self) -> Result<RedbReadAccess, StorageError> {
        self.ensure_live()?;
        Ok(RedbReadAccess::Durable(
            self.shared.capture_checkpoint_root()?,
        ))
    }

    fn replay_snapshot(&self) -> Result<crate::owned_snapshot::RedbOwnedSnapshot, StorageError> {
        let access = self.replay_read_access()?;
        let (derived, engine) = self.shared.captured_derived_read()?;
        Ok(
            crate::owned_snapshot::RedbOwnedSnapshot::from_read_access(access)
                .with_derived(derived, engine),
        )
    }

    /// Persists one bounded pure-engine replay result into `<db>.derived`.
    /// Never acquires the primary mutation gate or writes the authoritative file.
    pub fn rebuild_projection_commit(
        &mut self,
        expected: &StoredProjectionControlV1,
        request: &ProjectionApplyRequestV1,
    ) -> Result<StoredProjectionApplyV1, StorageError> {
        self.ensure_live()?;
        if !self.shared.cannot_serve_command_commit() {
            return Err(storage_error(StorageErrorKind::InvariantViolation));
        }
        self.failed = true;
        let primary = RedbReadAccess::Durable(self.shared.capture_checkpoint_root()?);
        let access = self.shared.begin_derived_write()?;
        let marker =
            match stage_projection_replay(&primary, access.transaction()?, expected, request)? {
                ProjectionReplayStage::Existing(marker) => {
                    access.abort()?;
                    marker
                }
                ProjectionReplayStage::Staged(marker) => {
                    crash_edge("projection-staged");
                    access.commit_for(RedbTestOperation::ProjectionMutation)?;
                    crash_edge("projection-committed");
                    marker
                }
            };
        self.failed = false;
        Ok(marker)
    }
}

impl ProjectionQueryReader for RedbFollowerApplier {
    fn query_projection(
        &self,
        request: &ProjectionQueryRequest,
    ) -> Result<ProjectionQueryResult, StorageError> {
        let primary = self.begin_composite_read()?;
        let head = primary.application_frontier()?.map_or(
            riffdb_types::FrontierPosition::BeforeFirst,
            riffdb_types::FrontierPosition::AppliedThrough,
        );
        self.begin_derived_read()?
            .query_projection(request, Some(head))
    }
    fn read_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        let primary = self.begin_composite_read()?;
        self.begin_derived_read()?
            .read_projection_status(&primary, identity)
    }
}

impl ProjectionApplySnapshotReader for RedbFollowerApplier {
    fn capture_apply_batch_snapshot(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Box<dyn ProjectionBatchSnapshot>, StorageError> {
        crate::derived::capture_apply_batch_snapshot_on(self, identity)
    }
    fn read_apply_snapshot(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        self.begin_derived_read()?
            .read_apply_snapshot_with_replay_fallback(request)
    }
}

impl ProjectionMutationRepository for RedbFollowerApplier {
    fn resolve_projection_batch(
        &self,
        request: &ProjectionApplyBatchV1,
    ) -> Result<ProjectionApplyBatchResult, StorageError> {
        crate::derived::resolve_projection_batch_on(self, request)
    }
    fn apply_projection_batch(
        &mut self,
        request: &ProjectionApplyBatchV1,
    ) -> Result<ProjectionApplyBatchResult, StorageError> {
        crate::derived::apply_projection_batch_on(self, request)
    }
    fn apply_projection(
        &mut self,
        request: &ProjectionApplyRequestV1,
    ) -> Result<ProjectionApplyResult, StorageError> {
        crate::derived::apply_projection_on(self, request)
    }
    fn transition_projection_control(
        &mut self,
        operation: ProjectionControlOperation,
    ) -> Result<ProjectionControlResult, StorageError> {
        crate::derived::transition_projection_control_on(self, operation)
    }
    fn seed_candidate_from_authoritative_source(
        &mut self,
        schema: &CheckedProjectionSchema,
        expected: &StoredProjectionControlV1,
    ) -> Result<ProjectionSeedResult, StorageError> {
        crate::derived::seed_candidate_from_authoritative_source_on(self, schema, expected)
    }
    fn collect_retired_projection_generations(
        &mut self,
        identity: &ProjectionIdentity,
    ) -> Result<bool, StorageError> {
        crate::derived::collect_retired_projection_generations_on(self, identity)
    }
}

impl AuthoritativeScanReader for RedbFollowerApplier {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        self.replay_snapshot()?.scan_entity_partition(request)
    }
    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        self.replay_snapshot()?.scan_index(request)
    }
    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        self.replay_snapshot()?.scan_commits(request)
    }
}
impl ProjectionRecoveryRepository for RedbFollowerApplier {
    fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        self.begin_derived_read()?
            .scan_projection_controls(after, limit)
    }
    fn validate_projection_recovery_page(
        &self,
        request: &ProjectionRecoveryValidationRequestV1,
    ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
        let primary = self.begin_composite_read()?;
        self.begin_derived_read()?
            .validate_projection_recovery_page(&primary, request)
    }
    fn read_generation_source_base(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
    ) -> Result<Option<GenerationSourceBaseV1>, StorageError> {
        crate::derived::read_generation_source_base_on(self, schema, generation)
    }
    fn read_generation_source_base_frontier(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
    ) -> Result<Option<CommitSequence>, StorageError> {
        crate::derived::read_generation_source_base_frontier_on(self, schema, generation)
    }
    fn read_generation_source_row(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
        key: &ProjectionGroupKey,
    ) -> Result<Option<StoredProjectionStateV1>, StorageError> {
        crate::derived::read_generation_source_row_on(self, schema, generation, key)
    }
    fn scan_generation_source_rows_page(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
        after_raw_key: Option<&[u8]>,
    ) -> Result<ProjectionSourceSeedRowPageV1, StorageError> {
        crate::derived::scan_generation_source_rows_page_on(self, schema, generation, after_raw_key)
    }
    fn read_selected_source_applied_through(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Option<CommitSequence>, StorageError> {
        crate::derived::read_selected_source_applied_through_on(self, identity)
    }
    fn read_retention_watermark_and_event_free_prefix(
        &self,
        after_exclusive: u64,
    ) -> Result<(u64, bool), StorageError> {
        crate::derived::read_retention_watermark_and_event_free_prefix_on(self, after_exclusive)
    }
}

impl RedbFollowerProjectionPorts {
    fn replay_snapshot(&self) -> Result<crate::owned_snapshot::RedbOwnedSnapshot, StorageError> {
        let access = self.begin_composite_read()?;
        let (derived, engine) = self.shared.captured_derived_read()?;
        Ok(
            crate::owned_snapshot::RedbOwnedSnapshot::from_read_access(access)
                .with_derived(derived, engine),
        )
    }
}

impl ProjectionQueryReader for RedbFollowerProjectionPorts {
    fn query_projection(
        &self,
        request: &ProjectionQueryRequest,
    ) -> Result<ProjectionQueryResult, StorageError> {
        let primary = self.begin_composite_read()?;
        let head = primary.application_frontier()?.map_or(
            riffdb_types::FrontierPosition::BeforeFirst,
            riffdb_types::FrontierPosition::AppliedThrough,
        );
        self.begin_derived_read()?
            .query_projection(request, Some(head))
    }
    fn read_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        let primary = self.begin_composite_read()?;
        self.begin_derived_read()?
            .read_projection_status(&primary, identity)
    }
}

impl ProjectionApplySnapshotReader for RedbFollowerProjectionPorts {
    fn capture_apply_batch_snapshot(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Box<dyn ProjectionBatchSnapshot>, StorageError> {
        crate::derived::capture_apply_batch_snapshot_on(self, identity)
    }
    fn read_apply_snapshot(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        self.begin_derived_read()?
            .read_apply_snapshot_with_replay_fallback(request)
    }
}

impl ProjectionMutationRepository for RedbFollowerProjectionPorts {
    fn resolve_projection_batch(
        &self,
        request: &ProjectionApplyBatchV1,
    ) -> Result<ProjectionApplyBatchResult, StorageError> {
        crate::derived::resolve_projection_batch_on(self, request)
    }
    fn apply_projection_batch(
        &mut self,
        request: &ProjectionApplyBatchV1,
    ) -> Result<ProjectionApplyBatchResult, StorageError> {
        crate::derived::apply_projection_batch_on(self, request)
    }
    fn apply_projection(
        &mut self,
        request: &ProjectionApplyRequestV1,
    ) -> Result<ProjectionApplyResult, StorageError> {
        crate::derived::apply_projection_on(self, request)
    }
    fn transition_projection_control(
        &mut self,
        operation: ProjectionControlOperation,
    ) -> Result<ProjectionControlResult, StorageError> {
        crate::derived::transition_projection_control_on(self, operation)
    }
    fn seed_candidate_from_authoritative_source(
        &mut self,
        schema: &CheckedProjectionSchema,
        expected: &StoredProjectionControlV1,
    ) -> Result<ProjectionSeedResult, StorageError> {
        crate::derived::seed_candidate_from_authoritative_source_on(self, schema, expected)
    }
    fn collect_retired_projection_generations(
        &mut self,
        identity: &ProjectionIdentity,
    ) -> Result<bool, StorageError> {
        crate::derived::collect_retired_projection_generations_on(self, identity)
    }
}

impl AuthoritativeScanReader for RedbFollowerProjectionPorts {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        self.replay_snapshot()?.scan_entity_partition(request)
    }
    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        self.replay_snapshot()?.scan_index(request)
    }
    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        self.replay_snapshot()?.scan_commits(request)
    }
}

impl ProjectionRecoveryRepository for RedbFollowerProjectionPorts {
    fn scan_projection_controls(
        &self,
        after: Option<&ProjectionIdentity>,
        limit: ProjectionRecoveryPageLimit,
    ) -> Result<ProjectionControlScanV1, StorageError> {
        self.begin_derived_read()?
            .scan_projection_controls(after, limit)
    }
    fn validate_projection_recovery_page(
        &self,
        request: &ProjectionRecoveryValidationRequestV1,
    ) -> Result<ProjectionRecoveryValidationResultV1, StorageError> {
        let primary = self.begin_composite_read()?;
        self.begin_derived_read()?
            .validate_projection_recovery_page(&primary, request)
    }
    fn read_generation_source_base(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
    ) -> Result<Option<GenerationSourceBaseV1>, StorageError> {
        crate::derived::read_generation_source_base_on(self, schema, generation)
    }
    fn read_generation_source_base_frontier(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
    ) -> Result<Option<CommitSequence>, StorageError> {
        crate::derived::read_generation_source_base_frontier_on(self, schema, generation)
    }
    fn read_generation_source_row(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
        key: &ProjectionGroupKey,
    ) -> Result<Option<StoredProjectionStateV1>, StorageError> {
        crate::derived::read_generation_source_row_on(self, schema, generation, key)
    }
    fn scan_generation_source_rows_page(
        &self,
        schema: &CheckedProjectionSchema,
        generation: ProjectionGeneration,
        after_raw_key: Option<&[u8]>,
    ) -> Result<ProjectionSourceSeedRowPageV1, StorageError> {
        crate::derived::scan_generation_source_rows_page_on(self, schema, generation, after_raw_key)
    }
    fn read_selected_source_applied_through(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<Option<CommitSequence>, StorageError> {
        crate::derived::read_selected_source_applied_through_on(self, identity)
    }
    fn read_retention_watermark_and_event_free_prefix(
        &self,
        after_exclusive: u64,
    ) -> Result<(u64, bool), StorageError> {
        crate::derived::read_retention_watermark_and_event_free_prefix_on(self, after_exclusive)
    }
}

impl riffdb_storage_api::CatalogRepository for RedbFollowerProjectionPorts {
    fn read_active_catalog(
        &self,
    ) -> Result<Option<riffdb_storage_api::ActiveCatalogPointerV1>, StorageError> {
        self.replay_snapshot()?.read_active_catalog()
    }
    fn read_contract_bundle(
        &self,
        lineage: &riffdb_types::ContractLineage,
        version: riffdb_types::ContractVersion,
    ) -> Result<Option<riffdb_storage_api::StoredContractBundleV1>, StorageError> {
        self.replay_snapshot()?
            .read_contract_bundle(lineage, version)
    }
    fn read_contract_migration_edge(
        &self,
        predecessor: riffdb_types::ContractBundleHash,
    ) -> Result<Option<riffdb_storage_api::StoredContractMigrationEdgeV1>, StorageError> {
        self.replay_snapshot()?
            .read_contract_migration_edge(predecessor)
    }
    fn read_contract_migration_bundle(
        &self,
        migration: riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.replay_snapshot()?
            .read_contract_migration_bundle(migration)
    }
    fn read_serving_floor_version(
        &self,
        lineage: &riffdb_types::ContractLineage,
    ) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
        self.replay_snapshot()?.read_serving_floor_version(lineage)
    }
}

// Same bounded catalog owner and codecs, at a fresh immutable follower pin.
impl riffdb_storage_api::CatalogRepository for RedbFollowerApplier {
    fn read_active_catalog(
        &self,
    ) -> Result<Option<riffdb_storage_api::ActiveCatalogPointerV1>, StorageError> {
        self.replay_snapshot()?.read_active_catalog()
    }
    fn read_contract_bundle(
        &self,
        lineage: &riffdb_types::ContractLineage,
        version: riffdb_types::ContractVersion,
    ) -> Result<Option<riffdb_storage_api::StoredContractBundleV1>, StorageError> {
        self.replay_snapshot()?
            .read_contract_bundle(lineage, version)
    }
    fn read_contract_migration_edge(
        &self,
        predecessor: riffdb_types::ContractBundleHash,
    ) -> Result<Option<riffdb_storage_api::StoredContractMigrationEdgeV1>, StorageError> {
        self.replay_snapshot()?
            .read_contract_migration_edge(predecessor)
    }
    fn read_contract_migration_bundle(
        &self,
        migration: riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.replay_snapshot()?
            .read_contract_migration_bundle(migration)
    }
    fn read_serving_floor_version(
        &self,
        lineage: &riffdb_types::ContractLineage,
    ) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
        self.replay_snapshot()?.read_serving_floor_version(lineage)
    }
}
