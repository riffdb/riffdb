//! Bounded semantic metadata reads from one immutable snapshot; no writer ports.
use super::*;
use crate::error::{precommit_storage_error, table_error};
use redb::ReadableTable as _;
use riffdb_storage_api::{
    CapabilityLookupResult, CapabilityReader, ProjectionApplySnapshot,
    ProjectionApplySnapshotReader, ProjectionApplySnapshotRequest, ProjectionQueryReader,
    ProjectionQueryRequest, ProjectionQueryResult, ProjectionStatus, StoredCapabilityRecordV1,
};
use riffdb_types::{CapabilityId, CapabilityTokenDigest, ProjectionIdentity};
impl riffdb_storage_api::CatalogRepository for RedbOwnedSnapshot {
    fn read_active_catalog(
        &self,
    ) -> Result<Option<riffdb_storage_api::ActiveCatalogPointerV1>, StorageError> {
        self.verify_snapshot_custody()?;
        let access = &self.access;
        let table = access
            .open_table(crate::layout::CATALOG_ACTIVE)
            .map_err(table_error)?;
        let Some(value) = table
            .get(crate::layout::CATALOG_ACTIVE_KEY.as_slice())
            .map_err(precommit_storage_error)?
        else {
            return Ok(None);
        };
        let pointer = crate::codec::decode_active_catalog_pointer_v1(value.value())?
            .into_parts()
            .0;
        let bundle = crate::administration::read_contract_bundle_from_table(
            &access
                .open_table(crate::layout::CONTRACT_BUNDLES)
                .map_err(table_error)?,
            pointer.lineage(),
            pointer.contract_version(),
        )?
        .ok_or_else(|| storage_error(StorageErrorKind::CorruptData))?;
        if !pointer.matches_bundle(&bundle) {
            return Err(storage_error(StorageErrorKind::CorruptData));
        }
        Ok(Some(pointer))
    }
    fn read_contract_bundle(
        &self,
        lineage: &riffdb_types::ContractLineage,
        version: riffdb_types::ContractVersion,
    ) -> Result<Option<riffdb_storage_api::StoredContractBundleV1>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::administration::read_contract_bundle_from_table(
            &self
                .access
                .open_table(crate::layout::CONTRACT_BUNDLES)
                .map_err(table_error)?,
            lineage,
            version,
        )
    }
    fn read_contract_migration_edge(
        &self,
        predecessor: riffdb_types::ContractBundleHash,
    ) -> Result<Option<riffdb_storage_api::StoredContractMigrationEdgeV1>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::administration::read_contract_migration_edge_at(&self.access, predecessor)
    }
    fn read_contract_migration_bundle(
        &self,
        migration: riffdb_types::MigrationBundleHash,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::administration::read_contract_migration_bundle_at(&self.access, migration)
    }
    fn read_serving_floor_version(
        &self,
        lineage: &riffdb_types::ContractLineage,
    ) -> Result<Option<riffdb_types::ContractVersion>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::administration::read_serving_floor_version_at(&self.access, lineage)
    }
}

impl CapabilityReader for RedbOwnedSnapshot {
    fn read_capability(
        &self,
        capability_id: CapabilityId,
    ) -> Result<Option<StoredCapabilityRecordV1>, StorageError> {
        self.verify_snapshot_custody()?;
        let database = crate::administration::read_database_id_readonly(&self.access)?;
        crate::administration::capability_from_tables(
            &self
                .access
                .open_table(crate::layout::CAPABILITIES)
                .map_err(table_error)?,
            &self
                .access
                .open_table(crate::layout::CAPABILITY_TOKENS)
                .map_err(table_error)?,
            database,
            capability_id,
        )
    }
    fn resolve_capability_digests(
        &self,
        candidates: &[CapabilityTokenDigest],
    ) -> Result<CapabilityLookupResult, StorageError> {
        self.verify_snapshot_custody()?;
        let database = crate::administration::read_database_id_readonly(&self.access)?;
        crate::administration::resolve_capability_digests_from_tables(
            &self
                .access
                .open_table(crate::layout::CAPABILITIES)
                .map_err(table_error)?,
            &self
                .access
                .open_table(crate::layout::CAPABILITY_TOKENS)
                .map_err(table_error)?,
            database,
            candidates,
        )
    }
    // No process-global generation is published by an immutable historical pin.
    // The trait's None default forces full current-view reauthorization.
}
impl ProjectionApplySnapshotReader for RedbOwnedSnapshot {
    fn read_apply_snapshot(
        &self,
        request: &ProjectionApplySnapshotRequest,
    ) -> Result<ProjectionApplySnapshot, StorageError> {
        self.verify_snapshot_custody()?;
        if let Some(derived) = self.derived_transaction() {
            crate::projection_replay::read_projection_replay_snapshot_from(derived, request)
        } else {
            crate::projection_replay::read_projection_replay_snapshot(&self.access, request)
        }
    }
}
impl ProjectionQueryReader for RedbOwnedSnapshot {
    fn query_projection(
        &self,
        request: &ProjectionQueryRequest,
    ) -> Result<ProjectionQueryResult, StorageError> {
        self.verify_snapshot_custody()?;
        self.require_replayed_projection(request.selector().identity())?;
        let head = self.access.application_frontier()?.map_or(
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough,
        );
        if let Some(derived) = self.derived_transaction() {
            crate::derived::query_projection_from(derived, request, Some(head))
        } else {
            crate::derived::query_projection_at(&self.access, request)
        }
    }
    fn read_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        self.verify_snapshot_custody()?;
        self.require_replayed_projection(identity)?;
        if let Some(derived) = self.derived_transaction() {
            crate::derived::read_projection_status_from(&self.access, derived, identity)
        } else {
            crate::derived::read_projection_status_at(&self.access, identity)
        }
    }
}
impl RedbOwnedSnapshot {
    /// Serves one projection page from a follower pin (REP-004). A follower
    /// persists no projection control (ADR-0248): its control is derived from
    /// its own replay markers at this pin's applied frontier, the
    /// local-frontier role. Callers resolve the identity against the active
    /// catalog first.
    pub fn query_follower_projection(
        &self,
        request: &ProjectionQueryRequest,
    ) -> Result<ProjectionQueryResult, StorageError> {
        self.verify_snapshot_custody()?;
        crate::derived::query_follower_projection_from(
            self.projection_tables(),
            request,
            self.application_head()?,
        )
    }

    /// Reports follower projection status from the same derived control as
    /// [`Self::query_follower_projection`].
    pub fn read_follower_projection_status(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<ProjectionStatus, StorageError> {
        self.verify_snapshot_custody()?;
        crate::derived::read_follower_projection_status_from(
            self.projection_tables(),
            identity,
            self.application_head()?,
        )
    }

    fn application_head(&self) -> Result<FrontierPosition, StorageError> {
        Ok(self.access.application_frontier()?.map_or(
            FrontierPosition::BeforeFirst,
            FrontierPosition::AppliedThrough,
        ))
    }

    fn projection_tables(&self) -> &redb::ReadTransaction {
        self.derived_transaction()
            .unwrap_or_else(|| std::ops::Deref::deref(&self.access))
    }

    fn require_replayed_projection(
        &self,
        identity: &ProjectionIdentity,
    ) -> Result<(), StorageError> {
        self.verify_snapshot_custody()?;
        let tables = self.projection_tables();
        let control = crate::derived::read_projection_control(
            &tables
                .open_table(crate::layout::PROJECTION_FRONTIER)
                .map_err(table_error)?,
            identity,
        )?;
        if let Some(control) = control {
            let markers = tables
                .open_table(crate::layout::PROJECTION_APPLIED)
                .map_err(table_error)?;
            let budget = riffdb_types::ProjectionSourceWorkingBudgetV1::new();
            for position in [control.published(), control.candidate()]
                .into_iter()
                .flatten()
            {
                let seeded_at_frontier = crate::derived::source_base::read_read(
                    tables,
                    identity,
                    position.generation(),
                    position.frontier(),
                    &budget,
                )?
                .is_some_and(|base| {
                    FrontierPosition::AppliedThrough(base.applied_through()) == position.frontier()
                });
                if !seeded_at_frontier
                    && crate::projection_replay::local_frontier(
                        &markers,
                        identity,
                        position.generation(),
                        position.frontier(),
                    )? != position.frontier()
                {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
            }
        }
        Ok(())
    }
}

impl riffdb_storage_api::QueryModuleRepository for RedbOwnedSnapshot {
    fn read_query_module(
        &self,
        module_hash: riffdb_types::QueryModuleHash,
    ) -> Result<Option<riffdb_storage_api::StoredQueryModuleV1>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::administration::read_database_id_readonly(&self.access)?;
        crate::administration::query_module_from_table(
            &self
                .access
                .open_table(crate::layout::QUERY_MODULES)
                .map_err(table_error)?,
            module_hash,
        )
    }
    fn read_active_query_module(
        &self,
        lineage: &riffdb_types::ContractLineage,
        version: riffdb_types::ContractVersion,
        bundle_hash: riffdb_types::ContractBundleHash,
    ) -> Result<Option<riffdb_storage_api::ActiveQueryModulePointerV1>, StorageError> {
        self.verify_snapshot_custody()?;
        // ADR-0073 keeps full history validation off the request path. Under
        // ADR-0182's bounded startup, this immutable read validates every touched
        // pointer/audit/module envelope and required exact cross-link on access.
        crate::administration::read_active_query_module_at(
            &self.access,
            lineage,
            version,
            bundle_hash,
        )
    }
}
impl riffdb_storage_api::ReactiveModuleRepository for RedbOwnedSnapshot {
    fn read_reactive_module(
        &self,
        module_hash: riffdb_types::ReactiveModuleHash,
    ) -> Result<Option<riffdb_storage_api::StoredReactiveModuleV1>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::administration::reactive_module_from_table(
            &self
                .access
                .open_table(crate::layout::REACTIVE_MODULES)
                .map_err(table_error)?,
            module_hash,
        )
    }
}

impl riffdb_storage_api::AuthoritativeEntitySnapshotReader for RedbOwnedSnapshot {
    fn read_entity_type_page(
        &self,
        entity: riffdb_types::EntityTypeId,
        after: Option<&[u8]>,
        limit: riffdb_storage_api::StorageScanLimit,
    ) -> Result<riffdb_storage_api::ApplicationExportSourcePageV1, StorageError> {
        self.verify_snapshot_custody()?;
        let catalog = riffdb_storage_api::CatalogRepository::read_active_catalog(self)?
            .ok_or_else(|| storage_error(StorageErrorKind::Unavailable))?;
        crate::application_export::read_entity_type_page_at(
            &self.access,
            catalog.lineage(),
            entity,
            after,
            limit,
        )
    }
}
impl RedbOwnedSnapshot {
    /// Reads the complete at-most-256 columnar control set from this exact pin.
    /// Structural validity grants no permission to mutate or select an artifact.
    pub fn read_columnar_projection_controls(
        &self,
    ) -> Result<Vec<riffdb_storage_api::StoredColumnarProjectionControlV1>, StorageError> {
        self.verify_snapshot_custody()?;
        crate::columnar_projection_control::read_controls_at(&self.access)
    }
}
