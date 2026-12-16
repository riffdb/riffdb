//! Source-aware projection catch-up on the follower's `<db>.derived` sidecar
//! (`ADR-0392` decisions 10–12).
use super::*;
use riffdb_catalog::ActiveCatalogSnapshot;
use riffdb_storage_api::{AuthoritativeNamespaceV1 as N, ChangelogFrameV3};
use riffdb_storage_redb::{RedbFollowerApplier, RedbFollowerProjectionPorts};
use riffdb_types::ProjectionIdentity;

/// Frame-bounded catalog change. Projection list and catch-up target come from
/// the active catalog and the follower's own durable frontier (`ADR-0392` D10).
#[derive(Clone, Copy)]
pub(super) struct ProjectionTailChanges {
    catalog_changed: bool,
}

impl ProjectionTailChanges {
    pub(super) const fn unchanged() -> Self {
        Self {
            catalog_changed: false,
        }
    }

    pub(super) const fn catalog_changed() -> Self {
        Self {
            catalog_changed: true,
        }
    }

    pub(super) const fn is_catalog_changed(self) -> bool {
        self.catalog_changed
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.catalog_changed |= other.catalog_changed;
    }
}

#[derive(Default)]
pub(super) struct FollowerProjectionTail {
    catalog: Option<ActiveCatalogSnapshot>,
    driver_state: SidecarProjectionDriverState,
    loaded: bool,
    failed: bool,
    #[cfg(test)]
    pub(super) catalog_loads: usize,
    #[cfg(test)]
    pub(super) replay_steps: usize,
}

impl FollowerProjectionTail {
    pub(super) fn capture_read_view(
        &mut self,
        owner: &RedbFollowerApplier,
    ) -> Result<super::FollowerReadView, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        let (history, state, snapshot) = owner.capture_read_progress_snapshot()?;
        if !self.loaded {
            self.catalog =
                ActiveCatalogSnapshot::read(&snapshot).map_err(catalog_error_to_storage)?;
            self.loaded = true;
            #[cfg(test)]
            {
                self.catalog_loads += 1;
            }
        }
        Ok(super::FollowerReadView {
            history,
            snapshot,
            catalog: self.catalog.clone(),
            source_head: None,
            acknowledged: state.attached_state().ok_or_else(corrupt)?.2,
        })
    }

    pub(super) fn capture_read_view_from_ports(
        &mut self,
        ports: &RedbFollowerProjectionPorts,
    ) -> Result<super::FollowerReadView, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        let (history, state, snapshot) = ports.capture_read_progress_snapshot()?;
        if !self.loaded {
            self.catalog =
                ActiveCatalogSnapshot::read(&snapshot).map_err(catalog_error_to_storage)?;
            self.loaded = true;
            #[cfg(test)]
            {
                self.catalog_loads += 1;
            }
        }
        Ok(super::FollowerReadView {
            history,
            snapshot,
            catalog: self.catalog.clone(),
            source_head: None,
            acknowledged: state.attached_state().ok_or_else(corrupt)?.2,
        })
    }

    pub(super) fn invalidate_catalog(&mut self) {
        self.catalog = None;
        self.loaded = false;
    }

    pub(super) fn recover_transient_failure(&mut self) {
        self.failed = false;
    }

    pub(super) fn plan(
        &self,
        frame: &ChangelogFrameV3,
    ) -> Result<ProjectionTailChanges, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        let mut catalog_changed = false;
        for receipt in frame.receipts() {
            for mutation in receipt.mutations() {
                catalog_changed |= matches!(
                    mutation.namespace().as_v1(),
                    Some(
                        N::ContractBundles
                            | N::CatalogActive
                            | N::ContractMigrations
                            | N::ContractWriteRetirements
                    )
                );
            }
        }
        Ok(ProjectionTailChanges { catalog_changed })
    }

    /// The changes of a batch of frames made durable together.
    pub(super) fn plan_batch(
        &self,
        frames: &[ChangelogFrameV3],
    ) -> Result<ProjectionTailChanges, StorageError> {
        let mut catalog_changed = false;
        for frame in frames {
            catalog_changed |= self.plan(frame)?.catalog_changed;
        }
        Ok(ProjectionTailChanges { catalog_changed })
    }

    /// Synchronous projection catch-up over `RedbFollowerApplier` (used on the
    /// `ADR-0380` decision 10 generation-swap paths before acknowledging `C`,
    /// and in unit tests).
    pub(super) fn replay(
        &mut self,
        owner: &mut RedbFollowerApplier,
        changes: ProjectionTailChanges,
        cancellation: &AtomicBool,
    ) -> Result<Vec<ProjectionIdentity>, StorageError> {
        self.replay_on(owner, changes, cancellation)
    }

    /// Asynchronous projection catch-up over `RedbFollowerProjectionPorts`
    /// (`ADR-0392` decision 12), writing only `<db>.derived`.
    pub(super) fn replay_ports(
        &mut self,
        ports: &mut RedbFollowerProjectionPorts,
        changes: ProjectionTailChanges,
        cancellation: &AtomicBool,
    ) -> Result<Vec<ProjectionIdentity>, StorageError> {
        self.replay_on(ports, changes, cancellation)
    }

    fn replay_on<R: SidecarProjectionStorage>(
        &mut self,
        owner: &mut R,
        changes: ProjectionTailChanges,
        cancellation: &AtomicBool,
    ) -> Result<Vec<ProjectionIdentity>, StorageError> {
        if self.failed {
            return Err(corrupt());
        }
        self.failed = true;
        check_cancel(cancellation)?;
        if changes.catalog_changed {
            self.catalog = None;
            self.loaded = false;
        }
        if !self.loaded {
            self.catalog = ActiveCatalogSnapshot::read(owner).map_err(catalog_error_to_storage)?;
            self.loaded = true;
            #[cfg(test)]
            {
                self.catalog_loads += 1;
            }
        }
        let mut advanced = Vec::new();
        let identities = active_catalog_identities(self.catalog.as_ref());
        for identity in identities {
            check_cancel(cancellation)?;
            let resolved = self
                .catalog
                .as_ref()
                .ok_or_else(corrupt)?
                .resolve_projection(&identity)
                .map_err(catalog_error_to_storage)?;
            let schema = resolved.checked_group_schema().map_err(|_| corrupt())?;
            let before = owner.read_projection_status(&identity)?;
            let before_state = (before.lifecycle(), before.published(), before.candidate());
            drive_sidecar_projection(
                CancellableSidecarStorage::new(owner, cancellation, None),
                &resolved,
                schema,
                &mut self.driver_state,
            )?;
            let after = owner.read_projection_status(&identity)?;
            let after_state = (after.lifecycle(), after.published(), after.candidate());
            if after_state != before_state {
                advanced.push(identity);
                #[cfg(test)]
                {
                    self.replay_steps += 1;
                }
            }
        }
        check_cancel(cancellation)?;
        self.failed = false;
        Ok(advanced)
    }
}

fn active_catalog_identities(catalog: Option<&ActiveCatalogSnapshot>) -> Vec<ProjectionIdentity> {
    let Some(catalog) = catalog else {
        return Vec::new();
    };
    let mut identities: Vec<ProjectionIdentity> = catalog
        .bundle()
        .bundle()
        .projections()
        .iter()
        .map(|plan| {
            ProjectionIdentity::new(
                catalog.bundle().lineage().clone(),
                plan.projection_id(),
                plan.plan_hash(),
            )
        })
        .collect();
    identities.sort();
    identities
}
