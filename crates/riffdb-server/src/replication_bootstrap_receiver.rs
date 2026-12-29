//! Async custody for one receiver construction. Capacity follows real storage
//! work through cancellation, including publication and final startup.
#[path = "replication_receiver_connection.rs"]
mod connection;
#[path = "replication_follower_receiver.rs"]
mod follower;
use super::{BootstrapProjectionRebuild, BootstrapRebuiltCandidate, check_cancel};
pub use connection::BootstrapReceiverConnection;
pub use follower::{
    FollowerReadSnapshots, FollowerReadView, FollowerReceiver, RunningFollowerReceiver,
};
use riffdb_commit::seam_ports::{self, SeamInstant};
use riffdb_storage_api::{
    MAX_REPLICATION_BOOTSTRAP_PAGE_BYTES, ReplicationBootstrapManifestV1 as Manifest,
    ReplicationBootstrapProgressV1 as Progress, StartupValidationInputs, StorageError,
    StorageErrorKind,
};
use riffdb_storage_redb::{
    RedbBootstrapMaterializer, RedbBootstrapReceiverRepository, RedbBootstrapStage,
    RedbFollowerApplier,
};
use riffdb_types::StoreInstanceId;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const LIFETIME: Duration = Duration::from_secs(15 * 60);

/// One shared receiver's construction capacity. Persistent scratch inventory is
/// separate: dropping a job releases locks but retains resumable private files.
pub struct BootstrapReceiverJobs {
    capacity: Arc<Semaphore>,
    repository: Option<RedbBootstrapReceiverRepository>,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
}
impl Default for BootstrapReceiverJobs {
    fn default() -> Self {
        Self::new()
    }
}
impl BootstrapReceiverJobs {
    /// Waits until all cancelled construction/storage work has released custody.
    /// Call only after dropping the active job; this does not cancel its owner.
    pub async fn drain(&self) -> Result<(), StorageError> {
        let permit = self.capacity.acquire().await.map_err(|_| unavailable())?;
        drop(permit);
        Ok(())
    }

    /// Share this factory across all connections for one configured receiver.
    #[must_use]
    pub fn new() -> Self {
        Self {
            capacity: Arc::new(Semaphore::new(1)),
            repository: None,
            commit_profile: riffdb_storage_redb::RedbCommitProfile::Standard,
            extent_profile: riffdb_storage_redb::JournalExtentProfile::Standard,
            cache_profile: riffdb_storage_redb::RedbCacheProfile::Standard,
        }
    }

    /// Binds one receiver to a fixed persistent inventory. Jobs retain the root
    /// lock through actual blocking work, publication, startup and tail custody.
    #[must_use]
    pub fn from_repository(repository: RedbBootstrapReceiverRepository) -> Self {
        Self {
            capacity: Arc::new(Semaphore::new(1)),
            repository: Some(repository),
            commit_profile: riffdb_storage_redb::RedbCommitProfile::Standard,
            extent_profile: riffdb_storage_redb::JournalExtentProfile::Standard,
            cache_profile: riffdb_storage_redb::RedbCacheProfile::Standard,
        }
    }

    /// Configures the follower's commit and journal extent profiles (`ADR-0422`
    /// decisions 1 and 2).
    #[must_use]
    pub const fn with_storage_profiles(
        mut self,
        commit_profile: riffdb_storage_redb::RedbCommitProfile,
        extent_profile: riffdb_storage_redb::JournalExtentProfile,
    ) -> Self {
        self.commit_profile = commit_profile;
        self.extent_profile = extent_profile;
        self
    }

    /// Configures the follower's `redb` and locator cache sizing profile (`ADR-0446` Decision 1).
    #[must_use]
    pub const fn with_cache_profile(
        mut self,
        cache_profile: riffdb_storage_redb::RedbCacheProfile,
    ) -> Self {
        self.cache_profile = cache_profile;
        self
    }

    /// Creates a new private transfer after admission; existing paths refuse.
    pub async fn begin(
        &self,
        path: PathBuf,
        manifest: Manifest,
    ) -> Result<BootstrapReceiverTransferJob, StorageError> {
        self.open(path, manifest, false).await
    }
    /// Reopens only the exact manifest's durable page boundary.
    pub async fn resume(
        &self,
        path: PathBuf,
        manifest: Manifest,
    ) -> Result<BootstrapReceiverTransferJob, StorageError> {
        self.open(path, manifest, true).await
    }
    async fn open(
        &self,
        path: PathBuf,
        manifest: Manifest,
        resume: bool,
    ) -> Result<BootstrapReceiverTransferJob, StorageError> {
        if self.repository.is_some() {
            return Err(unavailable());
        }
        let permit = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| unavailable())?;
        let owner = Custody {
            value: (),
            repository: self.repository.clone(),
            permit,
            cancellation: Arc::new(AtomicBool::new(false)),
            deadline: seam_ports::now() + LIFETIME,
        };
        let owner = run_step(owner, move |(), _| {
            if resume {
                RedbBootstrapStage::open(&path, manifest)
            } else {
                RedbBootstrapStage::create(&path, manifest)
            }
        })
        .await?;
        Ok(BootstrapReceiverTransferJob {
            owner: Some(owner),
            requested: None,
            stated: None,
            commit_profile: self.commit_profile,
            extent_profile: self.extent_profile,
            cache_profile: self.cache_profile,
        })
    }
}

// Storage resources drop BEFORE the admission permit. A detached blocking task
// owns this whole value; losing its waiter cannot release construction capacity.
struct Custody<T> {
    value: T,
    repository: Option<RedbBootstrapReceiverRepository>,
    permit: OwnedSemaphorePermit,
    cancellation: Arc<AtomicBool>,
    deadline: SeamInstant,
}
impl<T> Custody<T> {
    fn check(&self) -> Result<(), StorageError> {
        check_cancel(&self.cancellation)?;
        if seam_ports::now() >= self.deadline {
            return Err(unavailable());
        }
        Ok(())
    }
    fn map<U>(
        self,
        step: impl FnOnce(T, &Arc<AtomicBool>) -> Result<U, StorageError>,
    ) -> Result<Custody<U>, StorageError> {
        self.check()?;
        let value = step(self.value, &self.cancellation)?;
        let next = Custody {
            value,
            repository: self.repository,
            permit: self.permit,
            cancellation: self.cancellation,
            deadline: self.deadline,
        };
        next.check()?;
        Ok(next)
    }
}
impl<T, U> Custody<(T, U)> {
    fn separate(self) -> (Custody<T>, U) {
        let (value, output) = self.value;
        (
            Custody {
                value,
                repository: self.repository,
                permit: self.permit,
                cancellation: self.cancellation,
                deadline: self.deadline,
            },
            output,
        )
    }
}

/// Move-only transfer owner. Every append commits one bounded page plus progress;
/// a cancelled or failed operation fuses the handle and requires durable resume.
pub struct BootstrapReceiverTransferJob {
    owner: Option<Custody<RedbBootstrapStage>>,
    /// The lineage the connection's request named, when it came from one:
    /// publication checks it against the validated store (ADR-0410
    /// Amendment 4 decision 2).
    requested: Option<riffdb_storage_api::ChangelogLineageV3>,
    /// The lineage the latest stream's sender stated, when it came from
    /// one: a rebuild swaps in only while the vote maps to its epoch
    /// (ADR-0410 Amendment 6 decision 5). Never persisted.
    stated: Option<riffdb_storage_api::ChangelogLineageV3>,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
}
impl BootstrapReceiverTransferJob {
    /// Last durable page boundary, never a source acknowledgement.
    pub fn progress(&self) -> Result<Progress, StorageError> {
        let owner = self.owner.as_ref().ok_or_else(unavailable)?;
        owner.check()?;
        Ok(owner.value.progress().clone())
    }
    /// Persists an exact next page or read-only retry of the last durable page.
    pub async fn append(&mut self, bytes: Vec<u8>) -> Result<Progress, StorageError> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        if bytes.is_empty() || bytes.len() > MAX_REPLICATION_BOOTSTRAP_PAGE_BYTES {
            return Err(StorageError::new(StorageErrorKind::CorruptData, None));
        }
        let returned = run_step(owner, move |mut stage, _| {
            let progress = stage.append(&bytes)?;
            Ok((stage, progress))
        })
        .await?;
        let (owner, progress) = returned.separate();
        self.owner = Some(owner);
        // A test's kill point once a page is durable, mid-transfer.
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::hold_bootstrap_step("transfer").await;
        Ok(progress)
    }
    /// Atomically persists a bounded batch of consecutive next pages plus final
    /// progress in one `Durability::Immediate` two-phase commit.
    pub async fn append_batch(&mut self, pages: Vec<Vec<u8>>) -> Result<Progress, StorageError> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        if pages.is_empty()
            || pages.len() > 256
            || pages
                .iter()
                .any(|bytes| bytes.is_empty() || bytes.len() > MAX_REPLICATION_BOOTSTRAP_PAGE_BYTES)
        {
            return Err(StorageError::new(StorageErrorKind::CorruptData, None));
        }
        let returned = run_step(owner, move |mut stage, _| {
            let progress = stage.append_batch(&pages)?;
            Ok((stage, progress))
        })
        .await?;
        let (owner, progress) = returned.separate();
        self.owner = Some(owner);
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::hold_bootstrap_step("transfer").await;
        Ok(progress)
    }
    /// Creates or resumes the fixed managed candidate after complete source EOF.
    /// Initial creation recovery never discards a published progress boundary.
    /// `store_instance` is the instance identity the bootstrapped store takes
    /// (`ADR-0398` decision 3).
    pub async fn materialize_managed(
        mut self,
        inputs: StartupValidationInputs,
        store_instance: StoreInstanceId,
    ) -> Result<BootstrapReceiverBuildJob, StorageError> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let repository = owner.repository.clone().ok_or_else(unavailable)?;
        let owner = run_step(owner, move |stage, cancellation| {
            repository
                .materialize_transfer(stage, cancellation)
                .map(|materializer| Build::Copy(Box::new(materializer)))
        })
        .await?;
        Ok(BootstrapReceiverBuildJob {
            owner: Some(owner),
            inputs,
            store_instance,
            requested: self.requested,
            stated: self.stated,
            rebuilding: None,
            suffix_receipt: None,
            rebuilding_primary: false,
            commit_profile: self.commit_profile,
            extent_profile: self.extent_profile,
            cache_profile: self.cache_profile,
        })
    }
    /// Transfers complete durable pages into a private physical candidate. Resume
    /// is explicit; an absent or conflicting construction is never overwritten.
    /// `store_instance` is the instance identity the bootstrapped store takes
    /// (`ADR-0398` decision 3).
    pub async fn materialize(
        mut self,
        path: PathBuf,
        resume: bool,
        inputs: StartupValidationInputs,
        store_instance: StoreInstanceId,
    ) -> Result<BootstrapReceiverBuildJob, StorageError> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        if owner.repository.is_some() {
            return Err(unavailable());
        }
        let owner = run_step(owner, move |stage, cancellation| {
            let input = stage.into_materialization_input()?;
            let materializer = if resume {
                RedbBootstrapMaterializer::open_cancellable(&path, input, cancellation)?
            } else {
                RedbBootstrapMaterializer::create(&path, input)?
            };
            Ok(Build::Copy(Box::new(materializer)))
        })
        .await?;
        Ok(BootstrapReceiverBuildJob {
            owner: Some(owner),
            inputs,
            store_instance,
            requested: self.requested,
            stated: self.stated,
            rebuilding: None,
            suffix_receipt: None,
            rebuilding_primary: false,
            commit_profile: self.commit_profile,
            extent_profile: self.extent_profile,
            cache_profile: self.cache_profile,
        })
    }
}

enum Build {
    Copy(Box<RedbBootstrapMaterializer>),
    Rebuild(Box<BootstrapProjectionRebuild>),
    Ready(Box<BootstrapRebuiltCandidate>),
}

/// Offline construction through complete semantic replay and full scrub. Neither
/// intermediate progress nor a completed scrub grants serving or acknowledgement.
pub struct BootstrapReceiverBuildJob {
    owner: Option<Custody<Build>>,
    inputs: StartupValidationInputs,
    store_instance: StoreInstanceId,
    requested: Option<riffdb_storage_api::ChangelogLineageV3>,
    stated: Option<riffdb_storage_api::ChangelogLineageV3>,
    /// The history of the store this candidate rebuilds, when it replaces
    /// one (ADR-0410 decision 3): publication requires that store to be a
    /// prefix of the candidate's history and the vote to map to its epoch.
    rebuilding: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
    /// Whether the store it rebuilds is a deposed primary's (ADR-0410
    /// Amendment 9 decision 4), which publication replaces with its
    /// sidecars.
    rebuilding_primary: bool,
    /// The fork point `(sequence, history_hash)` and range end of the
    /// designee's suffix receipt the rebuild runs under (ADR-0410 Amendment 8
    /// decision 5), if any.
    suffix_receipt: Option<(
        riffdb_storage_api::ChangelogTransactionSequence,
        [u8; 32],
        riffdb_storage_api::ChangelogHistoryPointV3,
    )>,
    commit_profile: riffdb_storage_redb::RedbCommitProfile,
    extent_profile: riffdb_storage_redb::JournalExtentProfile,
    cache_profile: riffdb_storage_redb::RedbCacheProfile,
}

/// Whether a store whose history is `old`, past the fork point of `new`'s
/// minting fact `predecessor`, ends exactly at the range end of a suffix
/// receipt for that fork point (ADR-0410 Amendment 8 decision 5): the range
/// the receipt names is the only history the swap discards.
fn within_suffix_receipt(
    old: riffdb_storage_api::ChangelogHistoryStateV3,
    new: riffdb_storage_api::ChangelogHistoryStateV3,
    predecessor: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
    (fork_sequence, fork_hash, range_end): (
        riffdb_storage_api::ChangelogTransactionSequence,
        [u8; 32],
        riffdb_storage_api::ChangelogHistoryPointV3,
    ),
) -> bool {
    let Some(predecessor) = predecessor else {
        return false;
    };
    let (before, named) = (old.lineage(), predecessor.lineage());
    before.database_id() == new.lineage().database_id()
        && before.catalog_digest() == new.lineage().catalog_digest()
        && named.database_id() == before.database_id()
        && named.history_incarnation() == before.history_incarnation()
        && predecessor.tail().sequence() == fork_sequence
        && predecessor.tail().history_hash() == fork_hash
        && old.tail() == range_end
        && range_end.sequence() >= fork_sequence
}

/// Whether a store whose history is `old` is a prefix of `new`, a candidate
/// history whose minting fact names `predecessor` (ADR-0410 decision 1): on
/// `new`'s own incarnation, at or before its tail; or on the predecessor's
/// incarnation, at no later epoch, and below its exact tail or at it.
pub(crate) fn rebuilds_a_prefix(
    old: riffdb_storage_api::ChangelogHistoryStateV3,
    new: riffdb_storage_api::ChangelogHistoryStateV3,
    predecessor: Option<riffdb_storage_api::ChangelogHistoryStateV3>,
) -> bool {
    let (before, after) = (old.lineage(), new.lineage());
    if before.database_id() != after.database_id()
        || before.catalog_digest() != after.catalog_digest()
    {
        return false;
    }
    if before.history_incarnation() == after.history_incarnation() {
        return before.leadership_epoch() <= after.leadership_epoch()
            && old.tail().precedes_or_equals(new.tail());
    }
    let Some(predecessor) = predecessor else {
        return false;
    };
    let named = predecessor.lineage();
    named.database_id() == before.database_id()
        && named.history_incarnation() == before.history_incarnation()
        && before.leadership_epoch() <= named.leadership_epoch()
        && (old.tail().sequence().get() < predecessor.tail().sequence().get()
            || old.tail() == predecessor.tail())
}

impl BootstrapReceiverBuildJob {
    /// Marks this candidate as the rebuild of the store whose history is
    /// `old` (ADR-0410 decision 3, CPC-029).
    #[must_use]
    pub fn rebuilding_over(mut self, old: riffdb_storage_api::ChangelogHistoryStateV3) -> Self {
        self.rebuilding = Some(old);
        self
    }

    /// Marks this candidate as the rebuild of a deposed primary's closed
    /// store whose history roots are `old` (ADR-0410 Amendment 9 decision
    /// 4): the primary store is kept, serving no read, until this candidate
    /// validates, and is then replaced as a follower's would be.
    #[must_use]
    pub fn rebuilding_over_primary(
        mut self,
        old: riffdb_storage_api::ChangelogHistoryStateV3,
    ) -> Self {
        self.rebuilding = Some(old);
        self.rebuilding_primary = true;
        self
    }

    /// Runs this rebuild under the designee's suffix receipt for the range
    /// past `(fork_sequence, fork_hash)` through `range_end` (ADR-0410
    /// Amendment 8 decision 5): publication then also admits a store that ends
    /// exactly at the range end of that fork point, and no other.
    #[must_use]
    pub fn under_suffix_receipt(
        mut self,
        fork_sequence: riffdb_storage_api::ChangelogTransactionSequence,
        fork_hash: [u8; 32],
        range_end: riffdb_storage_api::ChangelogHistoryPointV3,
    ) -> Self {
        self.suffix_receipt = Some((fork_sequence, fork_hash, range_end));
        self
    }

    /// Whether the fully rebuilt candidate may replace the store it
    /// rebuilds: true when it rebuilds none, or that store is a prefix of the
    /// candidate's history. A store holding a frame past its fork point is
    /// never rebuilt (CPC-029); only suffix truncation may remove it.
    pub async fn rebuilds_a_prefix(&mut self) -> Result<bool, StorageError> {
        let Some(old) = self.rebuilding else {
            return Ok(true);
        };
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let receipt = self.suffix_receipt;
        let returned = run_step(owner, move |state, _| {
            let Build::Ready(candidate) = &state else {
                return Err(StorageError::new(StorageErrorKind::CorruptData, None));
            };
            let new = candidate.manifest().fence().history();
            let predecessor = candidate.minting_predecessor_history()?;
            let prefix = rebuilds_a_prefix(old, new, predecessor)
                || receipt
                    .is_some_and(|receipt| within_suffix_receipt(old, new, predecessor, receipt));
            Ok((state, prefix))
        })
        .await?;
        let (owner, prefix) = returned.separate();
        self.owner = Some(owner);
        Ok(prefix)
    }
    /// Copies one page, advances one replay step, or performs a complete seal or
    /// validation pass. All filesystem/engine work runs outside the async runtime.
    /// Catalog/replay checks observe cancellation between bounded evidence reads.
    pub async fn advance(&mut self) -> Result<bool, StorageError> {
        self.advance_inner(None).await
    }

    /// Copies up to `max_pages` consecutive pages inside one durable
    /// transaction during `Copy`, or advances one replay/validation step.
    pub async fn advance_batch(&mut self, max_pages: usize) -> Result<bool, StorageError> {
        self.advance_inner(Some(max_pages)).await
    }

    /// Whether the build job is still in the page-materialization phase.
    #[must_use]
    pub fn is_copying(&self) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| matches!(owner.value, Build::Copy(_)))
    }

    async fn advance_inner(&mut self, batch_pages: Option<usize>) -> Result<bool, StorageError> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let inputs = self.inputs.clone();
        let store_instance = self.store_instance;
        let returned = run_step(owner, move |state, cancellation| {
            let state = match state {
                Build::Copy(mut materializer) => {
                    let copied = match batch_pages {
                        Some(max_pages) => {
                            materializer.copy_next_batch(max_pages, Some(cancellation))?
                        }
                        None => materializer.copy_next_page()?,
                    };
                    if copied.is_some() {
                        Build::Copy(materializer)
                    } else {
                        let candidate =
                            materializer.finish_cancellable(cancellation, store_instance)?;
                        Build::Rebuild(Box::new(BootstrapProjectionRebuild::new(
                            candidate,
                            inputs,
                            Arc::clone(cancellation),
                        )?))
                    }
                }
                Build::Rebuild(mut worker) => {
                    if worker.advance()? {
                        Build::Ready(Box::new(worker.finish()?))
                    } else {
                        Build::Rebuild(worker)
                    }
                }
                Build::Ready(candidate) => Build::Ready(candidate),
            };
            let complete = matches!(state, Build::Ready(_));
            Ok((state, complete))
        })
        .await?;
        let (owner, complete) = returned.separate();
        self.owner = Some(owner);
        Ok(complete)
    }
    /// Publishes only a fully rebuilt candidate, then runs production follower
    /// startup against that exact manifest. Cancellation may leave a durable
    /// replacement, but never returns an applier or sends an acknowledgement.
    /// The caller must persist its local acknowledgement before source attachment.
    pub async fn publish_and_activate(
        self,
        path: PathBuf,
    ) -> Result<RedbFollowerApplier, StorageError> {
        Ok(self.publish_owner(path).await?.value.0.applier)
    }

    async fn publish_owner(
        mut self,
        path: PathBuf,
    ) -> Result<Custody<(crate::startup::CheckedRedbFollowerStartup, Manifest)>, StorageError> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let inputs = self.inputs;
        let requested = self.requested;
        let rebuilding = self.rebuilding;
        let rebuilding_primary = self.rebuilding_primary;
        let receipt = self.suffix_receipt;
        let stated = self.stated;
        let commit_profile = self.commit_profile;
        let extent_profile = self.extent_profile;
        let cache_profile = self.cache_profile;
        let returned = run_step(owner, move |state, cancellation| {
            let Build::Ready(candidate) = state else {
                return Err(StorageError::new(StorageErrorKind::CorruptData, None));
            };
            check_cancel(cancellation)?;
            let manifest = candidate.manifest();
            // The request named this lineage or the one predecessor the
            // validated store's own minting fact names (ADR-0410 Amendment 4
            // decision 2); anything else fails closed before publication.
            if let Some(requested) = requested
                && !requested.continues_into(manifest.fence().history().lineage())
                && !candidate
                    .minting_predecessor()?
                    .is_some_and(|predecessor| requested.continues_into(predecessor))
            {
                return Err(StorageError::new(StorageErrorKind::CorruptData, None));
            }
            let published = match rebuilding {
                None => candidate.publish(&path)?,
                Some(old) => {
                    // A rebuild replaces only a prefix of the candidate's
                    // history: a store holding a frame past its fork point is
                    // never rebuilt (ADR-0410 decision 3, CPC-029), except
                    // the range a suffix receipt names, which the rebuild
                    // under it truncates (Amendment 8 decision 5), as
                    // `rebuilds_a_prefix` admitted before publication.
                    let history = manifest.fence().history();
                    let predecessor = candidate.minting_predecessor_history()?;
                    if !rebuilds_a_prefix(old, history, predecessor)
                        && !receipt.is_some_and(|receipt| {
                            within_suffix_receipt(old, history, predecessor, receipt)
                        })
                    {
                        return Err(StorageError::new(StorageErrorKind::CorruptData, None));
                    }
                    // Swapped in under the report lock only while the vote
                    // maps to the source's epoch: the epoch the latest
                    // stream stated (ADR-0410 Amendment 6 decision 5). A
                    // rebuild with no statement, or one the vote moved
                    // above, is not swapped; the next attempt resumes at its
                    // final page for a fresh statement, and only a serving
                    // member that disowns the sibling discards it (decision
                    // 6).
                    let epoch = stated.ok_or_else(unavailable)?.leadership_epoch();
                    let publish = |candidate: Box<BootstrapRebuiltCandidate>| {
                        if rebuilding_primary {
                            // ADR-0380 decision 14: `publish_over_deposed_primary`
                            // discards the deposed primary's online-migration
                            // stage files beside `path` before re-attaching.
                            candidate.publish_over_deposed_primary(&path, old)
                        } else {
                            candidate.publish(&path)
                        }
                    };
                    match crate::control_plane_host::vote_cell() {
                        Some(vote) => vote
                            .under_report_lock(|voted| {
                                voted
                                    .is_none_or(|voted| voted <= epoch)
                                    .then(|| publish(candidate))
                            })
                            .ok_or_else(unavailable)??,
                        None => publish(candidate)?,
                    }
                }
            };
            check_cancel(cancellation)?;
            let applier = published.activate_with_all_profiles_cancellable(
                inputs,
                commit_profile,
                extent_profile,
                cache_profile,
                Arc::clone(cancellation),
            )?;
            Ok((applier, manifest))
        })
        .await?;
        Ok(returned)
    }
}

struct CancelWaiter(Option<Arc<AtomicBool>>);
impl Drop for CancelWaiter {
    fn drop(&mut self) {
        if let Some(flag) = self.0.take() {
            flag.store(true, Ordering::Release);
        }
    }
}
async fn run_step<T: Send + 'static, U: Send + 'static>(
    owner: Custody<T>,
    step: impl FnOnce(T, &Arc<AtomicBool>) -> Result<U, StorageError> + Send + 'static,
) -> Result<Custody<U>, StorageError> {
    owner.check()?;
    let deadline = owner.deadline;
    let mut cancellation = CancelWaiter(Some(Arc::clone(&owner.cancellation)));
    let alias = crate::seam_node_state::active_database_alias();
    let task = seam_ports::spawn_blocking(move || {
        let _scope = crate::seam_node_state::enter_optional_database(alias);
        owner.map(step)
    });
    let returned = seam_ports::timeout_at(deadline, task)
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())??;
    returned.check()?;
    cancellation.0 = None;
    Ok(returned)
}
fn unavailable() -> StorageError {
    StorageError::new(StorageErrorKind::Unavailable, None)
}

#[cfg(test)]
#[path = "replication_bootstrap_receiver_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "replication_receiver_connection_tests.rs"]
mod connection_tests;

#[cfg(test)]
#[path = "replication_receiver_repository_tests.rs"]
mod repository_tests;
