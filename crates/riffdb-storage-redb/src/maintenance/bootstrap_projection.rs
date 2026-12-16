//! Derived-only replay into an excluded private candidate's `<candidate>.derived`
//! sidecar (`ADR-0392` decision 10). Pure projection evaluation stays in its
//! existing engine; authoritative candidate rows are read-only here.
use super::*;
use crate::{
    derived::DerivedSidecarHost,
    projection_replay::{ProjectionReplayStage, stage_projection_replay},
    store::RedbReadAccess,
};
use riffdb_storage_api::{
    ActiveCatalogPointerV1, AuthoritativeEntityPartitionScanPage,
    AuthoritativeEntityPartitionScanRequest, AuthoritativeIndexScanPage,
    AuthoritativeIndexScanRequest, AuthoritativeScanReader, CatalogRepository,
    CheckedProjectionSchema, CommitScanPageV1, CommitScanRequest, GenerationSourceBaseV1,
    ProjectionApplyBatchResult, ProjectionApplyBatchV1, ProjectionApplyRequestV1,
    ProjectionApplyResult, ProjectionApplySnapshot, ProjectionApplySnapshotReader,
    ProjectionApplySnapshotRequest, ProjectionBatchSnapshot, ProjectionControlOperation,
    ProjectionControlResult, ProjectionControlScanV1, ProjectionMutationRepository,
    ProjectionQueryReader, ProjectionQueryRequest, ProjectionQueryResult,
    ProjectionRecoveryPageLimit, ProjectionRecoveryRepository,
    ProjectionRecoveryValidationRequestV1, ProjectionRecoveryValidationResultV1,
    ProjectionSeedResult, ProjectionSourceSeedRowPageV1, ProjectionStatus, StoredContractBundleV1,
    StoredContractMigrationEdgeV1, StoredProjectionApplyV1, StoredProjectionControlV1,
    StoredProjectionStateV1,
};
use riffdb_types::{
    CommitSequence, ContractBundleHash, ContractLineage, ContractVersion, MigrationBundleHash,
    ProjectionGeneration, ProjectionGroupKey, ProjectionIdentity, ProjectionSourceWorkingBudgetV1,
};

impl DerivedSidecarHost for RedbBootstrapCandidate {
    fn begin_composite_read(&self) -> Result<RedbReadAccess, StorageError> {
        self.rebuild_read_access()
    }
    fn begin_derived_read(&self) -> Result<crate::derived::DerivedReadAccess, StorageError> {
        crate::derived::DerivedReadAccess::standalone(self.ensure_derived()?)
    }
    fn begin_derived_write(&self) -> Result<crate::store::DerivedWriteAccess, StorageError> {
        crate::store::DerivedWriteAccess::standalone(self.ensure_derived()?)
    }
    fn source_working_budget(&self) -> &ProjectionSourceWorkingBudgetV1 {
        &self.budget
    }
    fn source_pins(&self) -> Option<&crate::source_pins::SourcePins> {
        None
    }
}

impl RedbBootstrapCandidate {
    fn rebuild_read_access(&self) -> Result<RedbReadAccess, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        self.rebuild_read_access_live()
    }
    fn rebuild_read_access_live(&self) -> Result<RedbReadAccess, StorageError> {
        self.owner.verify()?;
        Ok(RedbReadAccess::Durable(
            crate::checkpoint_root::CheckpointRootOwner::new(
                crate::checkpoint_root::CheckpointRoot::new(
                    self.database.begin_read().map_err(unavailable)?,
                    0,
                )?,
            ),
        ))
    }
    fn rebuild_snapshot(&self) -> Result<crate::owned_snapshot::RedbOwnedSnapshot, StorageError> {
        Ok(crate::owned_snapshot::RedbOwnedSnapshot::from_read_access(
            self.rebuild_read_access()?,
        ))
    }

    /// Persists one bounded pure-engine replay result into `<candidate>.derived`.
    /// Authoritative candidate tables are read-only; failure fuses this private
    /// candidate until reopen.
    pub fn rebuild_projection_commit(
        &mut self,
        expected: &StoredProjectionControlV1,
        request: &ProjectionApplyRequestV1,
    ) -> Result<StoredProjectionApplyV1, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        self.failed = true;
        self.owner.verify()?;
        let primary = self.rebuild_read_access_live()?;
        let mut write = self
            .ensure_derived_live()?
            .begin_write()
            .map_err(unavailable)?;
        immediate(&mut write)?;
        let marker = match stage_projection_replay(&primary, &write, expected, request)? {
            ProjectionReplayStage::Existing(marker) => {
                write.abort().map_err(unavailable)?;
                marker
            }
            ProjectionReplayStage::Staged(marker) => {
                rebuild_edge("derived-staged");
                self.owner.verify()?;
                write.commit().map_err(unavailable)?;
                rebuild_edge("derived-committed");
                marker
            }
        };
        self.owner.verify()?;
        self.failed = false;
        Ok(marker)
    }
}

impl CatalogRepository for RedbBootstrapCandidate {
    fn read_active_catalog(&self) -> Result<Option<ActiveCatalogPointerV1>, StorageError> {
        self.rebuild_snapshot()?.read_active_catalog()
    }
    fn read_contract_bundle(
        &self,
        lineage: &ContractLineage,
        version: ContractVersion,
    ) -> Result<Option<StoredContractBundleV1>, StorageError> {
        self.rebuild_snapshot()?
            .read_contract_bundle(lineage, version)
    }
    fn read_contract_migration_edge(
        &self,
        predecessor: ContractBundleHash,
    ) -> Result<Option<StoredContractMigrationEdgeV1>, StorageError> {
        self.rebuild_snapshot()?
            .read_contract_migration_edge(predecessor)
    }
    fn read_contract_migration_bundle(
        &self,
        migration: MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.rebuild_snapshot()?
            .read_contract_migration_bundle(migration)
    }
    fn read_serving_floor_version(
        &self,
        lineage: &ContractLineage,
    ) -> Result<Option<ContractVersion>, StorageError> {
        self.rebuild_snapshot()?.read_serving_floor_version(lineage)
    }
}

impl ProjectionQueryReader for RedbBootstrapCandidate {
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

impl ProjectionApplySnapshotReader for RedbBootstrapCandidate {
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
        let result = self
            .begin_derived_read()?
            .read_apply_snapshot_with_replay_fallback(request)?;
        self.owner.verify()?;
        Ok(result)
    }
}

impl ProjectionMutationRepository for RedbBootstrapCandidate {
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

impl AuthoritativeScanReader for RedbBootstrapCandidate {
    fn scan_entity_partition(
        &self,
        request: AuthoritativeEntityPartitionScanRequest,
    ) -> Result<AuthoritativeEntityPartitionScanPage, StorageError> {
        self.rebuild_snapshot()?.scan_entity_partition(request)
    }
    fn scan_index(
        &self,
        request: AuthoritativeIndexScanRequest,
    ) -> Result<AuthoritativeIndexScanPage, StorageError> {
        self.rebuild_snapshot()?.scan_index(request)
    }
    fn scan_commits(&self, request: CommitScanRequest) -> Result<CommitScanPageV1, StorageError> {
        self.rebuild_snapshot()?.scan_commits(request)
    }
}

impl ProjectionRecoveryRepository for RedbBootstrapCandidate {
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

fn rebuild_edge(_edge: &str) {
    #[cfg(test)]
    if std::env::var("RIFFDB_BOOTSTRAP_PROJECTION_EDGE")
        .ok()
        .as_deref()
        == Some(_edge)
    {
        std::process::exit(93);
    }
}
