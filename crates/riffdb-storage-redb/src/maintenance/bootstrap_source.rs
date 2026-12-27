//! Complete source artifacts are held durably before any bytes are released.
use super::bootstrap_repository::RepositoryInner;
use super::{RedbVerifiedBootstrapTransfer, bootstrap_stage::SourceBuild};
use crate::RedbOperationalPorts;
use riffdb_storage_api::{
    ChangelogCursorErrorV3 as Refusal, ChangelogHistoryPointV3,
    ReplicationBootstrapFenceV3 as Fence, ReplicationBootstrapManifestV1 as Manifest,
    ReplicationBootstrapPageV3 as Page, ReplicationSourceHoldIdV1 as HoldId,
    ReplicationSourceHoldKindV1 as Kind, ReplicationSourceHoldV1 as Hold, StorageError,
    StorageErrorKind,
};
use std::{
    path::Path,
    sync::{Arc, Weak},
};

/// Bounded private source build or resume. Drop releases local handles and any
/// source pin. Scratch files remain private; no retention hold is released.
/// The caller schedules one advance at a time and owns cancellation/deadlines.
pub struct RedbBootstrapSourceBuild {
    build: SourceBuild,
    ports: RedbOperationalPorts,
    repository: Option<Arc<RepositoryInner>>,
}

impl RedbBootstrapSourceBuild {
    pub(super) fn with_repository(mut self, repository: Arc<RepositoryInner>) -> Self {
        self.repository = Some(repository);
        self
    }
    fn verify_repository(&self) -> Result<(), StorageError> {
        self.repository
            .as_ref()
            .map_or(Ok(()), |repository| repository.verify())
    }
    /// Copies or verifies at most one bounded page; true means ready to finish.
    pub fn advance(&mut self) -> Result<bool, StorageError> {
        self.verify_repository()?;
        self.build.advance()
    }

    /// Copies or verifies up to `max_pages` consecutive pages inside one
    /// bounded transaction; true means ready to finish.
    pub fn advance_batch(&mut self, max_pages: usize) -> Result<bool, StorageError> {
        self.verify_repository()?;
        self.build.advance_batch(max_pages)
    }

    /// Durable transactions committed while building the transfer artifact.
    #[must_use]
    pub const fn build_commits(&self) -> u64 {
        self.build.build_commits()
    }

    /// Fixed manifest recovered when resuming an already-sealed artifact;
    /// `None` while copying a fresh snapshot.
    #[must_use]
    pub fn resumed_manifest(&self) -> Option<Manifest> {
        self.build.resumed_manifest()
    }

    /// Registers the exact durable hold before exposing any manifest or page.
    /// An uncertain registration retains the private artifact for safe resume.
    pub fn finish(self) -> Result<RedbHeldBootstrapSource, Refusal> {
        self.verify_repository()?;
        let mut held = self.ports.hold_bootstrap_transfer(self.build.finish()?)?;
        held.repository = self.repository;
        held.verify_private_identity()?;
        Ok(held)
    }
}

/// Exact source artifact whose bootstrap retention hold is already durable.
/// Drop closes local handles but never releases the hold. The authorized RPC
/// must still recheck current policy before each outbound manifest/page.
pub struct RedbHeldBootstrapSource {
    transfer: RedbVerifiedBootstrapTransfer,
    source: Weak<crate::store::SharedRedb>,
    repository: Option<Arc<RepositoryInner>>,
}

/// Native custody of one acknowledgement preparation. There is one active
/// request per shared source owner; dropping before submission revokes only
/// non-durable preparation. A submitted custodian survives through completion.
#[doc(hidden)]
pub struct RedbFollowerAcknowledgementPreparation {
    control: Arc<std::sync::Mutex<crate::store::ReplicationSourceControl>>,
    request: riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
    pub(super) repository: Option<Arc<RepositoryInner>>,
    suspending: bool,
}

impl RedbFollowerAcknowledgementPreparation {
    pub fn advance(&mut self) -> Result<bool, Refusal> {
        if let Some(repository) = &self.repository {
            repository.verify()?;
        }
        let mut control = self.control.lock().map_err(|_| unavailable())?;
        control.verify_follower_acknowledgement_admission()?;
        if control.acknowledgement_active != Some(self.request.hold()) {
            return Err(unavailable().into());
        }
        // A caught-up follower's acknowledgement continues a complete proof
        // and is not paced; initial validation is (ADR-0296 Amendment 1).
        let foreground = control.acknowledgement_is_foreground();
        if control.bootstrap_read_active() || (!foreground && !control.source_work_wait().is_zero())
        {
            return Ok(false);
        }
        let started = std::time::Instant::now();
        let result = control.prepare_follower_acknowledgement(self.request.hold());
        if !foreground {
            control.charge_source_work(started);
        }
        if result.is_err() {
            control.retire_online_validation();
        }
        result
    }

    pub fn wait_duration(&self) -> Result<std::time::Duration, Refusal> {
        match self.control.try_lock() {
            Ok(control) => {
                control.verify_follower_acknowledgement_admission()?;
                Ok(if control.bootstrap_read_active() {
                    std::time::Duration::from_millis(1)
                } else if control.acknowledgement_is_foreground() {
                    std::time::Duration::ZERO
                } else {
                    control.source_work_wait()
                })
            }
            Err(std::sync::TryLockError::WouldBlock) => Ok(std::time::Duration::from_millis(1)),
            Err(std::sync::TryLockError::Poisoned(_)) => Err(unavailable().into()),
        }
    }

    /// After a submitted acknowledgement's source turn yielded, waits with no
    /// lease or lock held until the checkpoint it yielded for finishes or
    /// `deadline` passes (ADR-0417 decision 9). Returns at once when the turn
    /// did not yield for a checkpoint, so other yields retry as before.
    pub fn wait_for_source_checkpoint(&self, deadline: std::time::Instant) -> Result<(), Refusal> {
        let shared = self
            .control
            .lock()
            .map_err(|_| unavailable())?
            .shared_store();
        shared.wait_for_source_checkpoint(deadline)?;
        Ok(())
    }

    #[must_use]
    pub const fn request(&self) -> riffdb_storage_api::ReplicationFollowerAcknowledgementV3 {
        self.request
    }

    /// Direct native fixture composition uses the same sealed bounded owner.
    /// Production composition submits request() to the sole coordinator.
    pub fn try_finish(&mut self) -> Result<bool, Refusal> {
        if let Some(repository) = &self.repository {
            repository.verify()?;
        }
        let mut control = self.control.lock().map_err(|_| unavailable())?;
        if control.acknowledgement_active != Some(self.request.hold()) {
            return Err(unavailable().into());
        }
        control.advance_prepared_follower_acknowledgement(self.request.hold())
    }
}

impl RedbFollowerAcknowledgementPreparation {
    /// Frees the source's one acknowledgement slot for a pacing rest
    /// (ADR-0296 Amendment 1 decision 1) while keeping the source's
    /// validation progress, which is the source's own and which background
    /// work continues as well. A prepared candidate is revoked. Resuming
    /// begins custody again; dropping the suspension instead cancels as
    /// dropping this preparation would, unless another request owns the slot.
    #[must_use]
    pub fn suspend(mut self) -> RedbSuspendedFollowerAcknowledgement {
        self.suspending = true;
        RedbSuspendedFollowerAcknowledgement {
            control: Arc::clone(&self.control),
            request: self.request,
            repository: self.repository.clone(),
            resumed: false,
        }
        // Dropping `self` frees the slot and keeps the validation progress.
    }
}

/// A follower acknowledgement resting between bounded steps without the
/// source's acknowledgement slot.
#[doc(hidden)]
pub struct RedbSuspendedFollowerAcknowledgement {
    control: Arc<std::sync::Mutex<crate::store::ReplicationSourceControl>>,
    request: riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
    repository: Option<Arc<RepositoryInner>>,
    resumed: bool,
}

impl RedbSuspendedFollowerAcknowledgement {
    /// Takes the slot back for the next bounded step; refused while another
    /// request holds it.
    pub fn resume(mut self) -> Result<RedbFollowerAcknowledgementPreparation, Refusal> {
        if let Some(repository) = &self.repository {
            repository.verify()?;
        }
        {
            let mut owner = self.control.lock().map_err(|_| unavailable())?;
            owner.verify_follower_acknowledgement_admission()?;
            if owner.acknowledgement_active.is_some() {
                return Err(unavailable().into());
            }
            owner.acknowledgement_active = Some(self.request.hold());
        }
        self.resumed = true;
        Ok(RedbFollowerAcknowledgementPreparation {
            control: Arc::clone(&self.control),
            request: self.request,
            repository: self.repository.clone(),
            suspending: false,
        })
    }
}

impl Drop for RedbSuspendedFollowerAcknowledgement {
    fn drop(&mut self) {
        if self.resumed {
            return;
        }
        let mut control = match self.control.lock() {
            Ok(control) => control,
            Err(poisoned) => poisoned.into_inner(),
        };
        // Abandoned during its rest: cancel as a dropped preparation would,
        // never under another request that owns the slot meanwhile.
        if control.acknowledgement_active.is_none() {
            control.cancel_follower_acknowledgement_preparation();
        }
    }
}

impl Drop for RedbFollowerAcknowledgementPreparation {
    fn drop(&mut self) {
        let mut control = match self.control.lock() {
            Ok(control) => control,
            // Preserve poisoning for every later caller; recover ownership
            // solely to release this request's non-durable pins and capacity.
            Err(poisoned) => poisoned.into_inner(),
        };
        control.acknowledgement_active = None;
        if self.suspending {
            // Resting: only the candidate is revoked; validation progress
            // stays with the source for the resumed request.
            control.suspend_follower_acknowledgement_preparation();
        } else {
            control.cancel_follower_acknowledgement_preparation();
        }
    }
}

impl RedbOperationalPorts {
    #[doc(hidden)]
    pub fn begin_replication_follower_acknowledgement_v3(
        &self,
        request: riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
    ) -> Result<RedbFollowerAcknowledgementPreparation, Refusal> {
        let control = self.shared_source_control()?;
        {
            let mut owner = control.lock().map_err(|_| unavailable())?;
            owner.verify_follower_acknowledgement_admission()?;
            if owner.acknowledgement_active.is_some() {
                return Err(unavailable().into());
            }
            owner.bind_source_scheduler();
            owner.acknowledgement_active = Some(request.hold());
        }
        Ok(RedbFollowerAcknowledgementPreparation {
            control,
            request,
            repository: None,
            suspending: false,
        })
    }

    /// Advances only an existing follower acknowledgement under the exact
    /// current source lineage. Caller owns current administrative authorization
    /// and the receiver's already-durable local acknowledgement.
    pub fn acknowledge_replication_follower_v3(
        &self,
        id: HoldId,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: ChangelogHistoryPointV3,
    ) -> Result<(), Refusal> {
        self.replication_source_control()
            .advance_acknowledgement(Hold::new(
                id,
                Kind::FollowerAcknowledgement,
                lineage,
                acknowledged,
            ))?;
        Ok(())
    }

    /// Records the authenticated receiver's exact bootstrap acknowledgement.
    /// Replication composition must establish current authorization and durable
    /// receiver publication before calling. The source replaces its bootstrap
    /// hold with an identical follower fence atomically; it never removes the
    /// retention fence. Exact retries need no artifact reopen or new hold.
    pub fn attach_replication_bootstrap_v3(
        &self,
        manifest: Manifest,
        acknowledged: ChangelogHistoryPointV3,
    ) -> Result<(), Refusal> {
        let fence = manifest.fence();
        if acknowledged != fence.history().tail() {
            return Err(Refusal::InvalidPosition);
        }
        self.attach_replication_bootstrap_at_v3(manifest, fence.history().lineage(), acknowledged)
    }

    /// Records the authenticated receiver's attachment at `acknowledged`
    /// under `lineage`: the bootstrap fence, or a later point of this
    /// published history the fence leads to, which a receiver fenced by its
    /// vote reached by tailing across an epoch step before it could
    /// acknowledge (`ADR-0403` decision 6). The source replaces the bootstrap
    /// hold with a follower hold at that point; nothing below it is
    /// acknowledged. A point off the history or before the fence is refused.
    pub fn attach_replication_bootstrap_at_v3(
        &self,
        manifest: Manifest,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: ChangelogHistoryPointV3,
    ) -> Result<(), Refusal> {
        let fence = manifest.fence();
        self.replication_source_control().attach_bootstrap_at(
            Hold::new(
                fence.hold_id(),
                Kind::Bootstrap,
                fence.history().lineage(),
                fence.history().tail(),
            ),
            Hold::new(
                fence.hold_id(),
                Kind::FollowerAcknowledgement,
                lineage,
                acknowledged,
            ),
        )?;
        Ok(())
    }

    /// Pins one published source snapshot and creates a private build owner.
    /// This does not scan the source or acquire its exclusive writer gate.
    pub fn begin_replication_bootstrap_v3(
        &self,
        path: &Path,
        id: HoldId,
    ) -> Result<RedbBootstrapSourceBuild, Refusal> {
        if self.shared.mutation_gate.source_admission_retired()? {
            return Err(unavailable().into());
        }
        let snapshot = self.published_changelog_snapshot_v3()?;
        let input = snapshot.authoritative_state_v3()?;
        let fence = Fence::new(id, input.history());
        Ok(RedbBootstrapSourceBuild {
            build: SourceBuild::begin(path, fence, input)?,
            ports: RedbOperationalPorts {
                shared: std::sync::Arc::clone(&self.shared),
            },
            repository: None,
        })
    }

    /// Opens only bounded durable progress. Every page must subsequently be
    /// verified by advance before exact hold registration can release bytes.
    pub fn begin_replication_bootstrap_resume_v3(
        &self,
        path: &Path,
        id: HoldId,
    ) -> Result<RedbBootstrapSourceBuild, Refusal> {
        if self.shared.mutation_gate.source_admission_retired()? {
            return Err(unavailable().into());
        }
        Ok(RedbBootstrapSourceBuild {
            build: SourceBuild::resume(path, id)?,
            ports: RedbOperationalPorts {
                shared: std::sync::Arc::clone(&self.shared),
            },
            repository: None,
        })
    }

    /// Materializes one immutable published cursor without holding the writer
    /// gate, then registers its fence at the existing drained control barrier.
    /// If history was pruned during materialization, registration refuses before
    /// any manifest or page can leave this method.
    pub fn prepare_replication_bootstrap_v3(
        &self,
        path: &Path,
        id: HoldId,
    ) -> Result<RedbHeldBootstrapSource, Refusal> {
        let mut build = self.begin_replication_bootstrap_v3(path, id)?;
        while !build.advance()? {}
        build.finish()
    }

    /// Revalidates a complete durable artifact and idempotently registers its
    /// exact fence before releasing it. Incomplete source artifacts fail closed.
    pub fn resume_replication_bootstrap_v3(
        &self,
        path: &Path,
        id: HoldId,
    ) -> Result<RedbHeldBootstrapSource, Refusal> {
        let mut build = self.begin_replication_bootstrap_resume_v3(path, id)?;
        while !build.advance()? {}
        build.finish()
    }

    fn hold_bootstrap_transfer(
        &self,
        transfer: RedbVerifiedBootstrapTransfer,
    ) -> Result<RedbHeldBootstrapSource, Refusal> {
        let fence = transfer.manifest().fence();
        self.replication_source_control().register(Hold::new(
            fence.hold_id(),
            Kind::Bootstrap,
            fence.history().lineage(),
            fence.history().tail(),
        ))?;
        Ok(RedbHeldBootstrapSource {
            transfer,
            source: Arc::downgrade(&self.shared),
            repository: None,
        })
    }
}

impl RedbHeldBootstrapSource {
    /// Closed native read preparation; incomplete validation releases no bytes.
    #[doc(hidden)]
    pub fn into_custody_read(self) -> Result<super::RedbBootstrapCustodyRead, StorageError> {
        super::bootstrap_custody::RedbBootstrapCustodyRead::new(self)
    }
    pub(super) fn custody_hold(&self) -> Hold {
        let fence = self.transfer.manifest().fence();
        Hold::new(
            fence.hold_id(),
            Kind::Bootstrap,
            fence.history().lineage(),
            fence.history().tail(),
        )
    }
    pub(super) fn custody_control(
        &self,
    ) -> Result<Arc<std::sync::Mutex<crate::store::ReplicationSourceControl>>, StorageError> {
        let shared = self.source.upgrade().ok_or_else(unavailable)?;
        RedbOperationalPorts { shared }.shared_source_control()
    }
    pub(super) fn read_artifact_page(&self, ordinal: u32) -> Result<Page, StorageError> {
        self.transfer.read_page(ordinal)
    }

    pub(super) fn verify_paths(&self) -> Result<(), StorageError> {
        self.repository
            .as_ref()
            .map_or(Ok(()), |repository| repository.verify())?;
        self.transfer.verify_private_identity()
    }
    fn verify_current_custody(&self) -> Result<(), StorageError> {
        let fence = self.transfer.manifest().fence();
        // An artifact must not extend the source engine's lifetime. Closure
        // invalidates old handles; reopening requires a fresh custody check.
        let shared = self
            .source
            .upgrade()
            .ok_or_else(|| crate::error::storage_error(StorageErrorKind::Unavailable))?;
        RedbOperationalPorts { shared }.validate_bootstrap_custody(Hold::new(
            fence.hold_id(),
            Kind::Bootstrap,
            fence.history().lineage(),
            fence.history().tail(),
        ))
    }
    /// Checks retained paths and current source custody before releasing a manifest.
    pub fn verify_private_identity(&self) -> Result<(), StorageError> {
        self.verify_paths()?;
        self.verify_current_custody()
    }
    /// Exact fixed manifest whose source hold is durable.
    #[must_use]
    pub const fn manifest(&self) -> Manifest {
        self.transfer.manifest()
    }
    /// One bounded immutable page. Current caller authorization remains required.
    pub fn read_page(&self, ordinal: u32) -> Result<Page, StorageError> {
        self.verify_paths()?;
        let page = self.transfer.read_page(ordinal)?;
        // Validate after bounded page I/O, so an old handle cannot release bytes
        // after observing retirement or loss of its exact source job.
        self.verify_current_custody()?;
        Ok(page)
    }
}

fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}
