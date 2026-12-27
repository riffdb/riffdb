//! Bounded async custody for source artifacts. No authorization or wire release
//! is implied here; authenticated composition must check each outbound item.
use riffdb_commit::seam_ports::{self, SeamInstant};
use riffdb_storage_api::{
    ChangelogCursorErrorV3 as Refusal, ChangelogHistoryPointV3,
    ReplicationBootstrapManifestV1 as Manifest, ReplicationBootstrapPageV3 as Page,
    ReplicationSourceHoldIdV1 as HoldId, StorageError, StorageErrorKind,
};
use riffdb_storage_redb::{
    RedbBootstrapRepository, RedbBootstrapSourceBuild, RedbHeldBootstrapSource,
    RedbOperationalPorts,
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

const MAX_JOBS: usize = 4;
const LIFETIME: Duration = Duration::from_secs(15 * 60);

/// One source's fixed capacity for live source pins and open transfer files.
/// Private scratch-directory inventory and durable hold budgets are separate
/// requirements: dropping a job retains artifacts and never removes a hold.
/// A clone shares the same capacity, acknowledgement turns and notifier.
#[derive(Clone)]
pub struct BootstrapSourceJobs {
    backend: SourceBackend,
    capacity: Arc<Semaphore>,
    coordinator: Option<riffdb_commit::ControlPlaneExecutor>,
    ack_notifier: watch::Sender<u64>,
    /// Coalesced acknowledgement turns (ADR-0296 Amendment 1 decision 1).
    turns: Arc<AcknowledgementTurns>,
    /// The points release counts (`ADR-0413` Amendment 1 decision 1).
    points: Arc<crate::replication_source::AcknowledgedPoints>,
    /// The lazy persisted advance of each hold (Amendment 1 decision 3)
    /// under Hardened.
    persistence: Arc<crate::replication_source::HoldPersistence>,
    /// Under Standard, the offers a transaction that already materializes
    /// the journal or closes the store carries (`ADR-0413` Amendment 2).
    offers: Option<riffdb_storage_redb::RedbHoldAdvanceOffers>,
}

type AcknowledgementTurns = super::acknowledgement_turns::AcknowledgementTurns<
    HoldId,
    riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
>;

fn acknowledgement_turns() -> Arc<AcknowledgementTurns> {
    Arc::new(AcknowledgementTurns::new(
        usize::try_from(riffdb_storage_api::MAX_REPLICATION_SOURCE_HOLDS_V1).unwrap_or(usize::MAX),
    ))
}

#[derive(Clone)]
enum SourceBackend {
    Direct(Arc<RedbOperationalPorts>),
    Repository(RedbBootstrapRepository),
}

impl BootstrapSourceJobs {
    /// One instance must be shared by the source's replication composition.
    #[must_use]
    pub fn new(ports: Arc<RedbOperationalPorts>) -> Self {
        let (ack_notifier, _) = watch::channel(0);
        let offers = ports.replication_hold_advance_offers_v3();
        Self {
            offers,
            backend: SourceBackend::Direct(ports),
            capacity: Arc::new(Semaphore::new(MAX_JOBS)),
            coordinator: None,
            ack_notifier,
            turns: acknowledgement_turns(),
            points: Arc::default(),
            persistence: Arc::default(),
        }
    }

    /// Shares a fixed persistent artifact inventory owned by server composition.
    #[must_use]
    pub fn from_repository(repository: RedbBootstrapRepository) -> Self {
        let (ack_notifier, _) = watch::channel(0);
        let offers = repository.hold_advance_offers();
        Self {
            offers,
            backend: SourceBackend::Repository(repository),
            capacity: Arc::new(Semaphore::new(MAX_JOBS)),
            coordinator: None,
            ack_notifier,
            turns: acknowledgement_turns(),
            points: Arc::default(),
            persistence: Arc::default(),
        }
    }

    /// The points this primary process counts toward release and health
    /// (`ADR-0413` Amendment 1 decisions 1 and 5), shared by every clone.
    pub(crate) fn acknowledged_points(
        &self,
    ) -> &Arc<crate::replication_source::AcknowledgedPoints> {
        &self.points
    }

    /// The lazy persisted advance of each hold (Amendment 1 decision 3).
    pub(crate) fn hold_persistence(&self) -> &Arc<crate::replication_source::HoldPersistence> {
        &self.persistence
    }

    /// The Standard profile's hold advance offers (`ADR-0413` Amendment 2);
    /// `None` under Hardened, where [`Self::hold_persistence`] persists.
    pub(crate) fn hold_advance_offers(
        &self,
    ) -> Option<&riffdb_storage_redb::RedbHoldAdvanceOffers> {
        self.offers.as_ref()
    }

    /// Wakes release waiters after a counted point advanced.
    pub(crate) fn notify_counted_acknowledgement(&self) {
        self.notify_acknowledgement();
    }

    /// Returns a watch receiver notified whenever a follower acknowledgement or
    /// bootstrap attachment is durably persisted on this source.
    #[must_use]
    pub fn subscribe_acknowledgements(&self) -> watch::Receiver<u64> {
        self.ack_notifier.subscribe()
    }

    fn notify_acknowledgement(&self) {
        self.ack_notifier
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    /// Waits until no job runs and closes the job capacity, so no job starts
    /// after it. Every job holds one permit inside its blocking step: a
    /// bootstrap step whose stream the transport dropped, and the custodian
    /// of a submitted acknowledgement whose waiter was cancelled, still hold
    /// the artifact inventory and store until the step returns, without any
    /// stream permit (`ADR-0380` decision 5).
    pub(crate) async fn settled(&self) {
        if let Ok(every) = Arc::clone(&self.capacity)
            .acquire_many_owned(MAX_JOBS as u32)
            .await
        {
            self.capacity.close();
            drop(every);
        }
    }

    /// Takes every job permit, as paced acknowledgement turns and bootstraps
    /// can between them.
    #[cfg(test)]
    pub(crate) fn hold_every_job_permit_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&self.capacity)
            .try_acquire_many_owned(MAX_JOBS as u32)
            .unwrap()
    }

    /// The read-only hold check of a `Follower` open and of an
    /// acknowledgement during the cutover freeze, as a bounded blocking read
    /// for the caller to run under its stream's own capacity permit: it takes
    /// no job permit, so paced acknowledgement turns and bootstraps holding
    /// every job permit never refuse an open (`ADR-0416` decision 2). `true`
    /// for an attached hold; `false` for a registration its acknowledgement
    /// would attach (a delta switchover attach); a typed refusal otherwise.
    pub(crate) fn follower_open_check(
        &self,
        id: HoldId,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: ChangelogHistoryPointV3,
    ) -> impl FnOnce() -> Result<bool, Refusal> + Send + 'static {
        let backend = self.backend.clone();
        move || match &backend {
            SourceBackend::Direct(ports) => {
                Ok(ports.validate_replication_follower_open_v3(id, lineage, acknowledged)?)
            }
            SourceBackend::Repository(repository) => {
                repository.validate_follower_open(id, lineage, acknowledged)
            }
        }
    }

    /// The read-only registration check of a member's stream, as a bounded
    /// blocking read for the caller to run under its stream's own capacity
    /// permit: whether the source holds a follower registration row for
    /// `id` (`ADR-0410` Amendment 3 decision 6).
    pub(crate) fn registration_check(
        &self,
        id: HoldId,
    ) -> impl FnOnce() -> Result<bool, riffdb_storage_api::StorageError> + Send + 'static {
        let backend = self.backend.clone();
        move || match &backend {
            SourceBackend::Direct(ports) => ports.replication_follower_registered_v3(id),
            SourceBackend::Repository(repository) => repository.follower_registered(id),
        }
    }

    pub(crate) fn is_follower_already_acknowledged(
        &self,
        id: HoldId,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: ChangelogHistoryPointV3,
    ) -> Result<bool, Refusal> {
        match &self.backend {
            SourceBackend::Direct(ports) => Ok(
                ports.is_replication_follower_already_acknowledged_v3(id, lineage, acknowledged)?
            ),
            SourceBackend::Repository(repository) => {
                repository.is_follower_already_acknowledged(id, lineage, acknowledged)
            }
        }
    }

    pub(crate) fn with_coordinator(
        mut self,
        coordinator: riffdb_commit::ControlPlaneExecutor,
    ) -> Self {
        self.coordinator = Some(coordinator);
        self
    }

    /// The coordinator's control-plane executor, when the source has one.
    pub(crate) fn coordinator(&self) -> Option<&riffdb_commit::ControlPlaneExecutor> {
        self.coordinator.as_ref()
    }

    /// Opens an ID in the configured private area; no peer path is accepted.
    pub async fn begin_managed(&self, id: HoldId) -> Result<BootstrapSourceJob, Refusal> {
        self.open(None, id, false).await
    }

    /// Revalidates an existing ID in the configured private area.
    pub async fn resume_managed(&self, id: HoldId) -> Result<BootstrapSourceJob, Refusal> {
        self.open(None, id, true).await
    }

    /// Creates one private artifact. Existing paths are refused, never replaced.
    pub async fn begin(&self, path: PathBuf, id: HoldId) -> Result<BootstrapSourceJob, Refusal> {
        self.open(Some(path), id, false).await
    }

    /// Reopens a completed artifact with bounded initial progress validation.
    pub async fn resume(&self, path: PathBuf, id: HoldId) -> Result<BootstrapSourceJob, Refusal> {
        self.open(Some(path), id, true).await
    }

    /// Records a currently authorized receiver's durable publication/attachment
    /// acknowledgement. Caller owns that evidence and policy checks. This
    /// bounded operation also handles retries after the prior reply was lost;
    /// it does not reopen or recreate the completed bootstrap artifact.
    pub async fn attach(
        &self,
        manifest: Manifest,
        acknowledged: ChangelogHistoryPointV3,
    ) -> Result<(), Refusal> {
        if acknowledged != manifest.fence().history().tail() {
            return Err(Refusal::InvalidPosition);
        }
        self.attach_at(manifest, manifest.fence().history().lineage(), acknowledged)
            .await
    }

    /// `attach` at `acknowledged` under `lineage`: the manifest's fence, or a
    /// later point of the published history that the fence leads to, which a
    /// receiver fenced by its vote reached by tailing across an epoch step
    /// before it could acknowledge (`ADR-0403` decision 6).
    pub async fn attach_at(
        &self,
        manifest: Manifest,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: ChangelogHistoryPointV3,
    ) -> Result<(), Refusal> {
        // A test's kill points on either side of the attachment's commit.
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::hold_bootstrap_step("attach-before").await;
        let permit = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| unavailable())?;
        let owner = OwnedJob {
            value: self.backend.clone(),
            permit,
        };
        run_step(
            owner,
            seam_ports::now() + LIFETIME,
            move |backend| match backend {
                SourceBackend::Direct(ports) => {
                    ports.attach_replication_bootstrap_at_v3(manifest, lineage, acknowledged)
                }
                SourceBackend::Repository(repository) => {
                    repository.attach_at(manifest, lineage, acknowledged)
                }
            },
        )
        .await?;
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::hold_bootstrap_step("attach-after").await;
        self.notify_acknowledgement();
        Ok(())
    }

    /// Advances only a registered follower hold after the receiver persisted its
    /// acknowledgement. A cancelled waiter retains capacity through real work.
    /// `source` is the stream's publication reader: once the source is declared
    /// unavailable (cutover quiesce, demotion, shutdown) a pacing rest before
    /// submission ends with a refusal instead of outliving the source.
    pub async fn acknowledge_follower(
        &self,
        id: HoldId,
        lineage: riffdb_storage_api::ChangelogLineageV3,
        acknowledged: ChangelogHistoryPointV3,
        source: crate::replication_publication::ReplicationPublishedSnapshots,
    ) -> Result<(), Refusal> {
        if self
            .is_follower_already_acknowledged(id, lineage, acknowledged)
            .unwrap_or(false)
        {
            self.notify_acknowledgement();
            return Ok(());
        }
        if let Some(coordinator) = &self.coordinator {
            // An acknowledgement arriving while this follower's turn is in
            // flight coalesces into the next turn instead of being refused.
            let result = self
                .turns
                .acknowledge(
                    id,
                    riffdb_storage_api::ReplicationFollowerAcknowledgementV3::new(
                        id,
                        lineage,
                        acknowledged,
                    ),
                    seam_ports::now() + LIFETIME,
                    |request, serial| {
                        self.acknowledge_follower_ordered(
                            request,
                            serial,
                            coordinator.clone(),
                            source.clone(),
                        )
                    },
                )
                .await;
            if result.is_ok() {
                self.notify_acknowledgement();
            }
            return result;
        }
        let owner = OwnedJob {
            value: self.backend.clone(),
            permit: Arc::clone(&self.capacity)
                .try_acquire_owned()
                .map_err(|_| unavailable())?,
        };
        run_step(
            owner,
            seam_ports::now() + LIFETIME,
            move |backend| match backend {
                SourceBackend::Direct(ports) => {
                    ports.acknowledge_replication_follower_v3(id, lineage, acknowledged)
                }
                SourceBackend::Repository(repository) => {
                    repository.acknowledge_follower(id, lineage, acknowledged)
                }
            },
        )
        .await?;
        self.notify_acknowledgement();
        Ok(())
    }

    async fn acknowledge_follower_ordered(
        &self,
        request: riffdb_storage_api::ReplicationFollowerAcknowledgementV3,
        mut serial: super::acknowledgement_turns::SerialTurn,
        coordinator: riffdb_commit::ControlPlaneExecutor,
        mut source: crate::replication_publication::ReplicationPublishedSnapshots,
    ) -> Result<(), Refusal> {
        let deadline = seam_ports::now() + LIFETIME;
        let owner = OwnedJob {
            value: self.backend.clone(),
            permit: Arc::clone(&self.capacity)
                .try_acquire_owned()
                .map_err(|_| unavailable())?,
        };
        let mut owner = run_step(owner, deadline, move |backend| match backend {
            SourceBackend::Direct(ports) => {
                ports.begin_replication_follower_acknowledgement_v3(request)
            }
            SourceBackend::Repository(repository) => {
                repository.begin_follower_acknowledgement(request)
            }
        })
        .await?;
        loop {
            let wait = owner.value.wait_duration()?;
            if !wait.is_zero() {
                // A paced rest frees the source's acknowledgement slot, so
                // another follower's turn waits at most this request's next
                // bounded step, never its rest (ADR-0296 Amendment 1).
                let suspended =
                    run_step(owner, deadline, |preparation| Ok(preparation.suspend())).await?;
                serial
                    .rest(rest_before_submission(deadline, wait, &mut source))
                    .await??;
                owner = run_step(suspended, deadline, |suspended| suspended.resume()).await?;
            }

            let returned = run_step(owner, deadline, |mut preparation| {
                let complete = preparation.advance()?;
                Ok((preparation, complete))
            })
            .await?;
            let (preparation, complete) = returned.value;
            owner = OwnedJob {
                value: preparation,
                permit: returned.permit,
            };
            if !complete {
                tokio::task::yield_now().await;
                continue;
            }
            let wait = owner.value.wait_duration()?;
            rest_before_submission(deadline, wait, &mut source).await?;
            let executor = coordinator.clone();
            // The blocking custodian owns the proof request and job capacity
            // until the actual actor reply. Cancelling or timing out the async
            // waiter cannot retract an accepted write or admit its replacement.
            let returned = run_step(owner, deadline, move |preparation| {
                let complete = tokio::runtime::Handle::current().block_on(async {
                    let capacity = seam_ports::timeout_at(deadline, executor.reserve_capacity())
                        .await
                        .map_err(|_| unavailable())?
                        .map_err(|_| unavailable())?;
                    // A deadline before submission remains a certain refusal.
                    if seam_ports::now() >= deadline {
                        return Err(unavailable());
                    }
                    match capacity.submit_follower_acknowledgement(preparation.request()) {
                        Ok(receipt) => receipt.completion().await,
                        Err(riffdb_commit::ControlPlaneExecutionAdmissionError::PrimaryFenced) => {
                            // A fenced primary's history and retention floor are permanently
                            // frozen; `preparation.advance()` already verified the registered
                            // follower hold and position so the follower may drain final frames.
                            Ok(true)
                        }
                        Err(_) => Err(unavailable()),
                    }
                })?;
                Ok((preparation, complete))
            })
            .await?;
            let (preparation, complete) = returned.value;
            owner = OwnedJob {
                value: preparation,
                permit: returned.permit,
            };
            if complete {
                return Ok(());
            }
            // A source turn that yielded for a checkpoint started it, or
            // installed a finished one; wait for it off the lease, bounded by
            // this request's deadline, before retrying (ADR-0417 decision 9).
            // Any other yield retries at once, as before.
            let std_deadline = deadline.to_std_deadline();
            owner = run_step(owner, deadline, move |preparation| {
                preparation.wait_for_source_checkpoint(std_deadline)?;
                Ok(preparation)
            })
            .await?;
            tokio::task::yield_now().await;
        }
    }

    async fn open(
        &self,
        path: Option<PathBuf>,
        id: HoldId,
        resume: bool,
    ) -> Result<BootstrapSourceJob, Refusal> {
        let permit = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| unavailable())?;
        let deadline = seam_ports::now() + LIFETIME;
        let owner = OwnedJob {
            value: self.backend.clone(),
            permit,
        };
        let owner = run_step(owner, deadline, move |backend| match (backend, path) {
            (SourceBackend::Direct(ports), Some(path)) => {
                if resume {
                    ports.begin_replication_bootstrap_resume_v3(&path, id)
                } else {
                    ports.begin_replication_bootstrap_v3(&path, id)
                }
            }
            (SourceBackend::Repository(repository), None) => {
                if resume {
                    repository.resume(id)
                } else {
                    repository.begin(id)
                }
            }
            _ => Err(unavailable()),
        })
        .await?;
        Ok(BootstrapSourceJob {
            owner: Some(owner),
            deadline,
            complete: false,
        })
    }
}

// Resource precedes permit so cancellation releases file locks and snapshot
// pins before making capacity available to another job.
struct OwnedJob<T> {
    value: T,
    permit: OwnedSemaphorePermit,
}

impl<T> OwnedJob<T> {
    fn map<U>(self, step: impl FnOnce(T) -> Result<U, Refusal>) -> Result<OwnedJob<U>, Refusal> {
        let value = step(self.value)?;
        Ok(OwnedJob {
            value,
            permit: self.permit,
        })
    }
}

/// Move-only, deadline-bound construction. Cancellation of an advance fuses the
/// handle while its bounded storage step retains ownership through completion.
pub struct BootstrapSourceJob {
    owner: Option<OwnedJob<RedbBootstrapSourceBuild>>,
    deadline: SeamInstant,
    complete: bool,
}

impl BootstrapSourceJob {
    /// Performs at most one page copy or verification outside the async runtime.
    pub async fn advance(&mut self) -> Result<bool, Refusal> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let returned = run_step(owner, self.deadline, |mut build| {
            let complete = build.advance()?;
            Ok((build, complete))
        })
        .await?;
        let (build, complete) = returned.value;
        self.owner = Some(OwnedJob {
            value: build,
            permit: returned.permit,
        });
        self.complete = complete;
        Ok(complete)
    }

    /// Performs up to `max_pages` consecutive page copies or verifications
    /// inside one bounded storage transaction outside the async runtime.
    pub async fn advance_batch(&mut self, max_pages: usize) -> Result<bool, Refusal> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let returned = run_step(owner, self.deadline, move |mut build| {
            let complete = build.advance_batch(max_pages)?;
            Ok((build, complete))
        })
        .await?;
        let (build, complete) = returned.value;
        self.owner = Some(OwnedJob {
            value: build,
            permit: returned.permit,
        });
        self.complete = complete;
        Ok(complete)
    }

    /// Durable transactions committed while building the source artifact.
    #[must_use]
    pub fn build_commits(&self) -> u64 {
        self.owner
            .as_ref()
            .map_or(0, |owner| owner.value.build_commits())
    }

    /// Fixed manifest recovered when resuming an already-sealed artifact;
    /// `None` while copying a fresh snapshot.
    #[must_use]
    pub fn resumed_manifest(&self) -> Option<Manifest> {
        self.owner
            .as_ref()
            .and_then(|owner| owner.value.resumed_manifest())
    }

    /// Registers the hold in one source-control operation. A cancellation or
    /// deadline during registration never removes a possibly durable hold.
    pub async fn finish(mut self) -> Result<HeldBootstrapSourceJob, Refusal> {
        if !self.complete {
            return Err(unavailable());
        }
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let owner = run_step(owner, self.deadline, RedbBootstrapSourceBuild::finish).await?;
        // A test's kill point once the hold's commit, which returns an
        // anchor registration to awaiting bootstrap, is durable.
        #[cfg(feature = "test-fixtures")]
        crate::control_plane_host::fixture::hold_bootstrap_step("begun").await;
        Ok(HeldBootstrapSourceJob {
            owner: Some(owner),
            deadline: self.deadline,
        })
    }
}

/// Exact held artifact retaining the same job capacity and original deadline.
/// Drop releases local resources; durable attachment or audited abort is still
/// required to remove the source hold. Current authorization is caller-owned.
pub struct HeldBootstrapSourceJob {
    owner: Option<OwnedJob<RedbHeldBootstrapSource>>,
    deadline: SeamInstant,
}

enum BootstrapRead {
    Manifest(Box<Manifest>),
    Page(Page),
}

impl HeldBootstrapSourceJob {
    /// Reads the fixed manifest under fresh native custody and the original deadline.
    pub async fn manifest(&mut self) -> Result<Manifest, Refusal> {
        match self.read(None).await? {
            BootstrapRead::Manifest(manifest) => Ok(*manifest),
            BootstrapRead::Page(_) => Err(unavailable()),
        }
    }

    /// Reads one bounded page; a failed or cancelled read fuses this handle.
    pub async fn read_page(&mut self, ordinal: u32) -> Result<Page, Refusal> {
        match self.read(Some(ordinal)).await? {
            BootstrapRead::Page(page) => Ok(page),
            BootstrapRead::Manifest(_) => Err(unavailable()),
        }
    }

    async fn read(&mut self, ordinal: Option<u32>) -> Result<BootstrapRead, Refusal> {
        let owner = self.owner.take().ok_or_else(unavailable)?;
        let mut owner = run_step(owner, self.deadline, |source| {
            Ok(source.into_custody_read()?)
        })
        .await?;
        loop {
            let returned = run_step(owner, self.deadline, |mut custody| {
                let ready = custody.advance()?;
                Ok((custody, ready))
            })
            .await?;
            let (custody, ready) = returned.value;
            owner = OwnedJob {
                value: custody,
                permit: returned.permit,
            };
            if !ready {
                seam_ports::timeout_at(self.deadline, seam_ports::sleep(Duration::from_millis(1)))
                    .await
                    .map_err(|_| unavailable())?;
                continue;
            }
            let returned = run_step(owner, self.deadline, move |mut custody| {
                #[cfg(feature = "test-fixtures")]
                if ordinal.is_some() {
                    fixture_bootstrap_step_across_close();
                }
                let result = match ordinal {
                    None => custody
                        .manifest()?
                        .map(|manifest| BootstrapRead::Manifest(Box::new(manifest))),
                    Some(ordinal) => custody.read_page(ordinal)?.map(BootstrapRead::Page),
                };
                Ok((custody, result))
            })
            .await?;
            let (custody, result) = returned.value;
            owner = OwnedJob {
                value: custody,
                permit: returned.permit,
            };
            if let Some(result) = result {
                self.owner = Some(
                    run_step(owner, self.deadline, |custody| Ok(custody.into_source()?)).await?,
                );
                return Ok(result);
            }
            tokio::task::yield_now().await;
        }
    }
}

async fn run_step<T: Send + 'static, U: Send + 'static>(
    owner: OwnedJob<T>,
    deadline: SeamInstant,
    step: impl FnOnce(T) -> Result<U, Refusal> + Send + 'static,
) -> Result<OwnedJob<U>, Refusal> {
    if seam_ports::now() >= deadline {
        return Err(unavailable());
    }
    let task = seam_ports::spawn_blocking(move || {
        // Ownership, including capacity, follows the actual storage operation.
        // Dropping its async waiter cannot admit overlapping replacement work.
        if seam_ports::now() >= deadline {
            return Err(unavailable());
        }
        owner.map(step)
    });
    let result = seam_ports::timeout_at(deadline, task)
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())??;
    if seam_ports::now() >= deadline {
        return Err(unavailable());
    }
    Ok(result)
}

/// One pacing rest before an acknowledgement is submitted. Nothing durable is
/// outstanding, so ending the rest early only revokes non-durable preparation;
/// it ends with a refusal as soon as the source is declared unavailable, so a
/// paced follower reconnect never holds a quiescing source's service drain.
async fn rest_before_submission(
    deadline: SeamInstant,
    wait: Duration,
    source: &mut crate::replication_publication::ReplicationPublishedSnapshots,
) -> Result<(), Refusal> {
    #[cfg(feature = "test-fixtures")]
    count_paced_rest(!wait.is_zero());
    // No wait means the acknowledgement is on the release path, which pacing
    // never delays (ADR-0296 Amendment 1); the fixture holds only paced rests.
    if wait.is_zero() {
        return Ok(());
    }
    #[cfg(feature = "test-fixtures")]
    let wait = fixture_rest(wait);
    tokio::select! {
        biased;
        () = source.unavailable() => Err(unavailable()),
        rested = seam_ports::timeout_at(deadline, seam_ports::sleep(wait)) => {
            rested.map_err(|_| unavailable())
        }
    }
}

/// Fixture-only hook for the process-level regression: with
/// `RIFFDB_TEST_ACK_PACING_REST=hold`, every paced acknowledgement rests for its
/// whole lifetime, and the first rest announces itself once on the daemon's
/// readiness pipe, so a test can quiesce the source while an ack is resting
/// without timing assumptions. Absent from default builds.
#[cfg(feature = "test-fixtures")]
fn fixture_rest(wait: Duration) -> Duration {
    use std::io::Write as _;
    static ANNOUNCED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if std::env::var_os("RIFFDB_TEST_ACK_PACING_REST").is_none_or(|value| value != "hold") {
        return wait;
    }
    if !ANNOUNCED.swap(true, std::sync::atomic::Ordering::SeqCst) {
        let mut stdout = std::io::stdout().lock();
        let _ = writeln!(stdout, "riffdbd-test-ack-resting-v1");
        let _ = stdout.flush();
    }
    LIFETIME
}

/// Test-only evidence for `ADR-0416` Amendment 1: with
/// `RIFFDB_TEST_ACK_PACED_RESTS=<file>`, every paced acknowledgement rest
/// rewrites that file with the process's total, so a real-daemon test can
/// tell a foreground acknowledgement from a repeated paced validation. The
/// first acknowledgement writes the file even when it does not rest, with
/// 0, so a test reads an existing file and cannot pass on a daemon built
/// without the counter. Absent from default builds.
#[cfg(feature = "test-fixtures")]
fn count_paced_rest(rested: bool) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    static RESTS: AtomicU64 = AtomicU64::new(0);
    static PUBLISHED: AtomicBool = AtomicBool::new(false);
    let total = if rested {
        RESTS.fetch_add(1, Ordering::Relaxed) + 1
    } else if PUBLISHED.load(Ordering::Acquire) {
        return;
    } else {
        RESTS.load(Ordering::Relaxed)
    };
    if let Some(path) = std::env::var_os("RIFFDB_TEST_ACK_PACED_RESTS")
        && std::fs::write(path, format!("{total}\n")).is_ok()
    {
        PUBLISHED.store(true, Ordering::Release);
    }
}

/// Test-only fault for `ADR-0380` decision 5: with
/// `RIFFDB_TEST_BOOTSTRAP_STEP_ACROSS_CLOSE=<path>`, the first bootstrap page
/// read to start once `<path>` exists renames it to `<path>.held` and then,
/// still inside its blocking step and so holding the source's artifact
/// inventory, waits until a graph's close begins settling the source and
/// lingers 400 ms more, as a step starved on a loaded host does. A test drops
/// the step's stream once `<path>.held` exists, so the step holds no stream
/// permit. Absent from default builds.
#[cfg(feature = "test-fixtures")]
fn fixture_bootstrap_step_across_close() {
    let Some(path) = std::env::var_os("RIFFDB_TEST_BOOTSTRAP_STEP_ACROSS_CLOSE") else {
        return;
    };
    let path = PathBuf::from(path);
    let mut held = path.clone().into_os_string();
    held.push(".held");
    let (count, changed) = &crate::replication_source::FIXTURE_SETTLES;
    // Counted before the rename, so no close is missed between the two.
    let Ok(count) = count.lock() else {
        return;
    };
    let before = *count;
    if std::fs::rename(&path, &held).is_err() {
        return;
    }
    let _ = changed.wait_timeout_while(count, Duration::from_secs(120), |count| *count == before);
    // The injected delay itself; it synchronizes nothing.
    std::thread::sleep(Duration::from_millis(400));
}

fn unavailable() -> Refusal {
    StorageError::new(StorageErrorKind::Unavailable, None).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct ObservedResource(Arc<AtomicBool>);
    impl Drop for ObservedResource {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn poll_once<F: std::future::Future + Unpin>(future: &mut F) -> std::task::Poll<F::Output> {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        std::pin::Pin::new(future).poll(&mut context)
    }

    /// A paced follower acknowledgement rest ends with a refusal the moment
    /// the source is declared unavailable, and otherwise rests exactly its
    /// pacing wait. Paused time: no wall-clock sleep synchronizes the test.
    #[tokio::test(start_paused = true)]
    // req: REP-003, PERF-007
    async fn ack_pacing_rest_refuses_once_the_source_is_declared_unavailable() {
        use riffdb_storage_api::ChangelogPublicationPort;
        let deadline = seam_ports::now() + LIFETIME;
        let rest = Duration::from_secs(19);

        let (publisher, mut source) =
            crate::replication_publication::ReplicationPublication::channel();
        let mut resting = Box::pin(rest_before_submission(deadline, rest, &mut source));
        assert!(poll_once(&mut resting).is_pending(), "a paced rest waits");
        publisher.observe_source_unavailable_v3();
        let std::task::Poll::Ready(result) = poll_once(&mut resting) else {
            panic!("source unavailability must end the rest without advancing time");
        };
        assert!(result.is_err(), "an interrupted rest refuses submission");
        drop(resting);

        let (_publisher, mut source) =
            crate::replication_publication::ReplicationPublication::channel();
        let started = seam_ports::now();
        rest_before_submission(deadline, rest, &mut source)
            .await
            .expect("an available source rests its full pacing wait");
        assert_eq!(started.elapsed(), rest);
        rest_before_submission(deadline, Duration::ZERO, &mut source)
            .await
            .expect("no pacing wait, no rest");
    }

    #[tokio::test]
    // req: REP-003, PERF-007
    async fn cancelled_bootstrap_step_retains_capacity_until_its_resource_is_dropped() {
        let capacity = Arc::new(Semaphore::new(1));
        let dropped = Arc::new(AtomicBool::new(false));
        let owner = OwnedJob {
            value: ObservedResource(Arc::clone(&dropped)),
            permit: Arc::clone(&capacity).try_acquire_owned().unwrap(),
        };
        let (started, observing) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::sync_channel(1);
        let waiter = tokio::spawn(run_step(
            owner,
            seam_ports::now() + LIFETIME,
            move |value| {
                started.send(()).unwrap();
                blocked.recv().unwrap();
                Ok(value)
            },
        ));
        observing.await.unwrap();
        waiter.abort();
        assert!(matches!(waiter.await, Err(error) if error.is_cancelled()));
        assert!(!dropped.load(Ordering::SeqCst));
        assert!(Arc::clone(&capacity).try_acquire_owned().is_err());
        release.send(()).unwrap();
        let _permit = capacity.acquire_owned().await.unwrap();
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    // req: REP-003
    async fn expired_bootstrap_step_releases_resources_without_starting_storage_work() {
        let capacity = Arc::new(Semaphore::new(1));
        let dropped = Arc::new(AtomicBool::new(false));
        let owner = OwnedJob {
            value: ObservedResource(Arc::clone(&dropped)),
            permit: Arc::clone(&capacity).try_acquire_owned().unwrap(),
        };
        assert!(
            run_step(owner, seam_ports::now(), |_| -> Result<(), Refusal> {
                panic!("expired work must never start")
            })
            .await
            .is_err()
        );
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(capacity.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    // req: REP-003, PERF-007
    async fn bootstrap_deadline_retains_capacity_through_the_inflight_storage_step() {
        let capacity = Arc::new(Semaphore::new(1));
        let dropped = Arc::new(AtomicBool::new(false));
        let owner = OwnedJob {
            value: ObservedResource(Arc::clone(&dropped)),
            permit: Arc::clone(&capacity).try_acquire_owned().unwrap(),
        };
        let (started, observing) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::sync_channel(1);
        let waiter = tokio::spawn(run_step(
            owner,
            seam_ports::now() + LIFETIME,
            move |value| {
                started.send(()).unwrap();
                blocked.recv().unwrap();
                Ok(value)
            },
        ));
        observing.await.unwrap();
        tokio::time::advance(LIFETIME).await;
        assert!(waiter.await.unwrap().is_err());
        assert!(!dropped.load(Ordering::SeqCst));
        assert!(Arc::clone(&capacity).try_acquire_owned().is_err());
        release.send(()).unwrap();
        let _permit = capacity.acquire_owned().await.unwrap();
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    // req: REP-003, REC-001, PERF-007
    async fn managed_bootstrap_jobs_reuse_held_ids_and_cleanup_only_after_attachment() {
        use riffdb_storage_api::{
            ReadableCapabilityDigestInventory, ReadableDigestKey,
            ReadableIdempotencyDigestInventory, StartupValidationInputs,
        };
        use riffdb_types::{DigestKeyId, Timestamp};
        let (_scope, path) =
            crate::real_storage_support::temporary_database_scope("managed-bootstrap-jobs");
        let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
        let startup = crate::startup::open_redb_startup(
            &path,
            StartupValidationInputs::new(
                Timestamp::new(1000, 0).unwrap(),
                ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
                ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
            ),
            &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
        )
        .unwrap();
        let (_, _, _, _, _, ports) = startup.into_parts();
        let root = path.parent().unwrap().join("artifacts");
        let jobs = BootstrapSourceJobs::from_repository(ports.bootstrap_repository(&root).unwrap());
        let id = HoldId::new([0x59; 16]).unwrap();
        let mut build = jobs.begin_managed(id).await.unwrap();
        while !build.advance().await.unwrap() {}
        let mut held = build.finish().await.unwrap();
        let manifest = held.manifest().await.unwrap();
        assert!(
            jobs.attach(manifest, manifest.fence().history().tail())
                .await
                .is_err()
        );
        drop(held);
        // A lost initial response cannot move this ID to a later source fence.
        for resume in [false, true] {
            let mut build = if resume {
                jobs.resume_managed(id).await
            } else {
                jobs.begin_managed(id).await
            }
            .unwrap();
            while !build.advance().await.unwrap() {}
            let mut held = build.finish().await.unwrap();
            assert_eq!(held.manifest().await.unwrap(), manifest);
            assert!(held.read_page(1).await.is_ok());
        }
        let peer_path = path.parent().unwrap().join("peer-chosen");
        assert!(jobs.begin(peer_path.clone(), id).await.is_err());
        assert!(!peer_path.exists());
        for _ in 0..2 {
            jobs.attach(manifest, manifest.fence().history().tail())
                .await
                .unwrap();
            assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        }
        assert!(jobs.begin_managed(id).await.is_err());
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS);
    }

    #[tokio::test]
    // req: REP-003, REC-001
    async fn bootstrap_jobs_bound_real_source_files_and_reopen_the_exact_held_artifact() {
        use riffdb_storage_api::{
            ReadableCapabilityDigestInventory, ReadableDigestKey,
            ReadableIdempotencyDigestInventory, ReplicationBootstrapTranscriptV3,
            StartupValidationInputs,
        };
        use riffdb_types::{DigestKeyId, Timestamp};
        let (_scope, path) =
            crate::real_storage_support::temporary_database_scope("bootstrap-source-jobs");
        let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
        let inputs = StartupValidationInputs::new(
            Timestamp::new(1000, 0).unwrap(),
            ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
            ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
        );
        let startup = crate::startup::open_redb_startup(
            &path,
            inputs,
            &crate::identifiers::ProductionIdentifierSources::new().database_ids(),
        )
        .unwrap();
        let (_, _, _, _, _, ports) = startup.into_parts();
        let jobs = BootstrapSourceJobs::new(Arc::new(ports));
        let directory = path.parent().unwrap();
        let id = HoldId::new([0x58; 16]).unwrap();
        let artifact = directory.join("source");
        let mut build = jobs.begin(artifact.clone(), id).await.unwrap();
        let mut others = Vec::new();
        for index in 1..MAX_JOBS {
            others.push(
                jobs.begin(directory.join(format!("other-{index}")), id)
                    .await
                    .unwrap(),
            );
        }
        let refused = directory.join("over-capacity");
        assert!(jobs.begin(refused.clone(), id).await.is_err());
        assert!(!refused.exists(), "admission refuses before creating files");
        drop(others);
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS - 1);
        let mut steps = 0;
        while !build.advance().await.unwrap() {
            steps += 1;
            assert!(steps < 200);
        }
        let mut held = build.finish().await.unwrap();
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS - 1);
        let manifest = held.manifest().await.unwrap();
        let mut transcript = ReplicationBootstrapTranscriptV3::new(manifest.fence());
        for ordinal in 1..=manifest.page_count() {
            transcript
                .observe(&held.read_page(ordinal).await.unwrap())
                .unwrap();
        }
        transcript.verify_manifest(manifest).unwrap();
        drop(held);
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS);
        let mut resumed = jobs.resume(artifact.clone(), id).await.unwrap();
        for ordinal in 1..=manifest.page_count() {
            assert_eq!(
                resumed.advance().await.unwrap(),
                ordinal == manifest.page_count()
            );
        }
        assert_eq!(
            resumed.finish().await.unwrap().manifest().await.unwrap(),
            manifest
        );
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS);
        // Source-side protocol custody only: actual receiver publication and
        // current authorization remain requirements of full RPC integration.
        let acknowledged = manifest.fence().history().tail();
        jobs.attach(manifest, acknowledged).await.unwrap();
        jobs.attach(manifest, acknowledged).await.unwrap();
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS);
        let mut obsolete = jobs.resume(artifact, id).await.unwrap();
        while !obsolete.advance().await.unwrap() {}
        assert!(obsolete.finish().await.is_err());
        assert_eq!(jobs.capacity.available_permits(), MAX_JOBS);
    }
}
