// req: CPC-001, CPC-002
//! ADR-0387 decisions 2, 3, 4 and 11 through the facade: RiffDB types only,
//! over the redb control store held by the exclusive maintenance owner.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use riffdb_commit::{
    AdmissionAuthorityCell, AdmissionRefusal, AuthorityInstant, ControlVoteCell,
    MonotonicLeaseClock,
};
use riffdb_replication::{
    ControlDesignationRequest, ControlPlane, ControlPlaneCells, ControlPlaneConfig,
    ControlPlaneError,
};
use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlDesignationAnchorV1, ControlDesignationKindV1, ControlInitialMembershipV1,
    ControlLogEntryV1, ControlLogIdV1, ControlLogStateV1, ControlMemberV1, ControlRefusalV1,
    ControlReplicationPolicyV1, ControlSnapshotV1, ControlStateMachineV1, ControlStoreIdentityV1,
    ControlStorePort, ControlVoteV1,
};
use riffdb_storage_redb::{RedbControlStore, RedbMaintenanceStorage};
use riffdb_types::{DatabaseId, LeadershipEpochV1};

const BASE: u64 = 41;

struct Node {
    _dir: tempfile::TempDir,
    owner: RedbMaintenanceStorage,
    store: Arc<RedbControlStore>,
}

fn cluster() -> ControlClusterIdV1 {
    ControlClusterIdV1::new([0x5a; 16]).unwrap()
}

fn node() -> Node {
    let dir = tempfile::tempdir().unwrap();
    let root = PathBuf::from(dir.path()).canonicalize().unwrap();
    let (owner, _) =
        RedbMaintenanceStorage::open(root.join("database.redb"), root.join("backups")).unwrap();
    let store = Arc::new(
        owner
            .create_control_store(node_entropy(), cluster())
            .unwrap(),
    );
    Node {
        _dir: dir,
        owner,
        store,
    }
}

fn init() -> ControlClusterInitV1 {
    ControlClusterInitV1 {
        database_id: DatabaseId::from_bytes([
            0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
        ])
        .unwrap(),
        cluster_id: cluster(),
        epoch_base: BASE,
        policy: ControlReplicationPolicyV1 {
            mode: ControlAcknowledgementModeV1::Local,
            acknowledgement_count: 0,
            auto_failover: false,
        },
    }
}

fn member() -> ControlMemberV1 {
    ControlMemberV1 {
        endpoint: "https://node.example.com:7443".to_owned(),
        tls_identity: "spiffe://example.com/riffdb/node".to_owned(),
        registration_hold: None,
    }
}

fn request() -> ControlDesignationRequest {
    ControlDesignationRequest {
        kind: ControlDesignationKindV1::Continue,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: BASE,
            transaction_sequence: 10,
            history_incarnation: 1,
            history_hash: [3; 32],
        },
        reports_digest: [4; 32],
        accepted_loss: false,
    }
}

fn config() -> ControlPlaneConfig {
    ControlPlaneConfig {
        lease_duration: Duration::from_millis(800),
        election_timeout_min: Duration::from_millis(400),
        heartbeat_interval: Duration::from_millis(100),
        max_clock_rate_error_ppm: 50_000,
        snapshot_after_entries: 512,
        entries_kept_after_snapshot: 64,
    }
}

struct Cells {
    authority: Arc<AdmissionAuthorityCell>,
    vote: Arc<ControlVoteCell>,
    clock: Arc<MonotonicLeaseClock>,
}

impl Cells {
    fn new() -> Self {
        Self {
            authority: Arc::new(AdmissionAuthorityCell::closed()),
            vote: Arc::new(ControlVoteCell::new()),
            clock: Arc::new(MonotonicLeaseClock::new()),
        }
    }

    fn facade(&self) -> ControlPlaneCells {
        ControlPlaneCells {
            authority: self.authority.clone(),
            vote: self.vote.clone(),
            clock: self.clock.clone(),
        }
    }

    fn check(&self) -> Result<LeadershipEpochV1, AdmissionRefusal> {
        use riffdb_commit::ControlLeaseClock as _;
        self.authority.check(&self.vote, self.clock.now())
    }
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..600 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting until {what}");
}

fn epoch(value: u64) -> LeadershipEpochV1 {
    LeadershipEpochV1::new(value).unwrap()
}

/// A seeded one-voter cluster leads at term 1, designates itself at the epoch
/// base plus that term, refuses a second designation in the same term, and
/// opens admission only for its own applied designation of the current term.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_designation_takes_base_plus_its_term_and_one_term_holds_one() {
    let node = node();
    ControlPlane::seed_cluster(node.store.as_ref(), init(), member()).unwrap();
    let cells = Cells::new();
    let plane = ControlPlane::start(node.store.clone(), config(), cells.facade())
        .await
        .unwrap();
    plane.set_generation_serving(true);
    assert_eq!(plane.node_id(), node.store.identity().node_id);
    eventually("the seeded node leads", || plane.is_leader()).await;
    eventually("cluster init is applied", || {
        plane.applied().cluster_init.is_some()
    })
    .await;

    assert_eq!(cells.vote.epoch(), Some(epoch(BASE + 1)), "vote of term 1");
    assert_eq!(
        cells.check(),
        Err(AdmissionRefusal::Closed),
        "no designation yet"
    );
    let view = plane.membership().unwrap();
    assert_eq!(
        view.voters().into_iter().collect::<Vec<_>>(),
        vec![plane.node_id()]
    );
    assert!(view.learners().is_empty());
    assert!(!view.is_joint());
    assert_eq!(view.leader(), Some(plane.node_id()));
    assert_eq!(view.members()[&plane.node_id()], member());

    assert_eq!(plane.designate(request()).await, Ok(epoch(BASE + 1)));
    eventually("admission opens", || cells.check() == Ok(epoch(BASE + 1))).await;
    let applied = plane.applied();
    assert_eq!(applied.designation.unwrap().epoch, epoch(BASE + 1));
    assert_eq!(applied.designation_log_id.unwrap().term, 1);

    assert_eq!(
        plane.designate(request()).await,
        Err(ControlPlaneError::Refused(
            ControlRefusalV1::SecondDesignationInTerm
        ))
    );
    let after = plane.applied();
    assert_eq!(after.designation, applied.designation);
    assert_eq!(after.designation_log_id, applied.designation_log_id);
    assert_eq!(after.refused_entries, applied.refused_entries + 1);
    assert_eq!(cells.check(), Ok(epoch(BASE + 1)));

    plane.shutdown().await;
    assert_eq!(
        cells.check(),
        Err(AdmissionRefusal::Closed),
        "a stopped plane admits nothing"
    );

    // Restart on the same store: term 2, the term-1 designation no longer
    // admits, and the next designation takes base + 2.
    let cells = Cells::new();
    let plane = ControlPlane::start(node.store.clone(), config(), cells.facade())
        .await
        .unwrap();
    plane.set_generation_serving(true);
    eventually("the node leads again", || plane.is_leader()).await;
    eventually("the vote of term 2 is published", || {
        cells.vote.epoch() == Some(epoch(BASE + 2))
    })
    .await;
    assert_eq!(plane.applied().designation.unwrap().epoch, epoch(BASE + 1));
    assert_eq!(cells.check(), Err(AdmissionRefusal::Closed));
    assert_eq!(plane.designate(request()).await, Ok(epoch(BASE + 2)));
    eventually("admission opens at the new epoch", || {
        cells.check() == Ok(epoch(BASE + 2))
    })
    .await;
    plane.shutdown().await;
    drop(node.owner);
}

/// Dropping a plane without `shutdown` (an error path, an unwind, a cancelled
/// owner) closes admission at once, and the cells never take a second writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_a_plane_closes_admission_and_its_cells_take_one_writer() {
    let node = node();
    ControlPlane::seed_cluster(node.store.as_ref(), init(), member()).unwrap();
    let cells = Cells::new();
    let plane = ControlPlane::start(node.store.clone(), config(), cells.facade())
        .await
        .unwrap();
    plane.set_generation_serving(true);
    eventually("the node leads", || plane.is_leader()).await;
    eventually("cluster init is applied", || {
        plane.applied().cluster_init.is_some()
    })
    .await;
    assert_eq!(plane.designate(request()).await, Ok(epoch(BASE + 1)));
    eventually("admission opens", || cells.check().is_ok()).await;

    drop(plane);
    assert_eq!(
        cells.check(),
        Err(AdmissionRefusal::Closed),
        "a dropped plane admits nothing"
    );
    assert_eq!(
        cells
            .authority
            .check(&cells.vote, AuthorityInstant::from_nanos(0)),
        Err(AdmissionRefusal::Closed)
    );

    // The same cells never take a second writer.
    assert_eq!(
        ControlPlane::start(node.store.clone(), config(), cells.facade())
            .await
            .unwrap_err(),
        ControlPlaneError::AuthorityClaimed,
        "a second writer of one authority cell must be refused"
    );
    assert_eq!(cells.check(), Err(AdmissionRefusal::Closed));
}

#[test]
fn seeding_refuses_a_foreign_cluster_and_an_initialised_store() {
    let node = node();
    let mut foreign = init();
    foreign.cluster_id = ControlClusterIdV1::new([0x6b; 16]).unwrap();
    assert_eq!(
        ControlPlane::seed_cluster(node.store.as_ref(), foreign, member()),
        Err(ControlPlaneError::ForeignCluster)
    );
    ControlPlane::seed_cluster(node.store.as_ref(), init(), member()).unwrap();
    assert_eq!(
        ControlPlane::seed_cluster(node.store.as_ref(), init(), member()),
        Err(ControlPlaneError::AlreadyInitialised)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timings_outside_decision_seven_are_refused() {
    let node = node();
    let cells = Cells::new();
    for invalid in [
        ControlPlaneConfig {
            heartbeat_interval: Duration::from_millis(300),
            ..config()
        },
        ControlPlaneConfig {
            max_clock_rate_error_ppm: 999,
            ..config()
        },
        ControlPlaneConfig {
            max_clock_rate_error_ppm: 100_001,
            ..config()
        },
    ] {
        assert_eq!(
            ControlPlane::start(node.store.clone(), invalid, cells.facade())
                .await
                .unwrap_err(),
            ControlPlaneError::InvalidConfig
        );
    }
}

/// A control store that starts failing every write on demand.
struct Failing {
    inner: Arc<RedbControlStore>,
    fail: AtomicBool,
    /// Panics inside `append` instead of returning an error.
    panic_on_append: AtomicBool,
}

impl Failing {
    fn check(&self) -> Result<(), StorageError> {
        if self.fail.load(Ordering::SeqCst) {
            Err(StorageError::new(
                riffdb_storage_api::StorageErrorKind::Unavailable,
                None,
            ))
        } else {
            Ok(())
        }
    }
}

impl ControlStorePort for Failing {
    fn identity(&self) -> ControlStoreIdentityV1 {
        self.inner.identity()
    }
    fn read_vote(&self) -> Result<Option<ControlVoteV1>, StorageError> {
        self.inner.read_vote()
    }
    fn save_vote(&self, vote: &ControlVoteV1) -> Result<(), StorageError> {
        self.check()?;
        self.inner.save_vote(vote)
    }
    fn log_state(&self) -> Result<ControlLogStateV1, StorageError> {
        self.inner.log_state()
    }
    fn read_entries(&self, start: u64, end: u64) -> Result<Vec<ControlLogEntryV1>, StorageError> {
        self.inner.read_entries(start, end)
    }
    fn append(&self, entries: &[ControlLogEntryV1]) -> Result<(), StorageError> {
        assert!(
            !self.panic_on_append.load(Ordering::SeqCst),
            "injected control store panic"
        );
        self.check()?;
        self.inner.append(entries)
    }
    fn truncate_after(&self, last_kept: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        self.check()?;
        self.inner.truncate_after(last_kept)
    }
    fn purge_through(&self, through: ControlLogIdV1) -> Result<(), StorageError> {
        self.check()?;
        self.inner.purge_through(through)
    }
    fn save_committed(&self, committed: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        self.check()?;
        self.inner.save_committed(committed)
    }
    fn read_committed(&self) -> Result<Option<ControlLogIdV1>, StorageError> {
        self.inner.read_committed()
    }
    fn read_state_machine(&self) -> Result<ControlStateMachineV1, StorageError> {
        self.inner.read_state_machine()
    }
    fn save_state_machine(&self, state: &ControlStateMachineV1) -> Result<(), StorageError> {
        self.check()?;
        self.inner.save_state_machine(state)
    }
    fn read_snapshot(&self) -> Result<Option<ControlSnapshotV1>, StorageError> {
        self.inner.read_snapshot()
    }
    fn save_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        self.check()?;
        self.inner.save_snapshot(snapshot)
    }
    fn install_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        self.check()?;
        self.inner.install_snapshot(snapshot)
    }

    fn read_initial_membership(&self) -> Result<Option<ControlInitialMembershipV1>, StorageError> {
        self.check()?;
        self.inner.read_initial_membership()
    }

    fn save_initial_membership(
        &self,
        initial: &ControlInitialMembershipV1,
    ) -> Result<bool, StorageError> {
        self.check()?;
        self.inner.save_initial_membership(initial)
    }

    fn read_rollback_counter(&self) -> Result<u64, StorageError> {
        self.inner.read_rollback_counter()
    }

    fn read_peer_high_water(
        &self,
    ) -> Result<
        std::collections::BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlPeerHighWaterV1,
        >,
        StorageError,
    > {
        self.inner.read_peer_high_water()
    }

    fn merge_peer_high_water(
        &self,
        updates: &std::collections::BTreeMap<
            riffdb_storage_api::control_store::ControlNodeIdV1,
            riffdb_storage_api::control_store::ControlPeerHighWaterV1,
        >,
    ) -> Result<bool, StorageError> {
        self.check()?;
        self.inner.merge_peer_high_water(updates)
    }

    fn prune_peer_high_water(
        &self,
        keep: &std::collections::BTreeSet<riffdb_storage_api::control_store::ControlNodeIdV1>,
    ) -> Result<(), StorageError> {
        self.check()?;
        self.inner.prune_peer_high_water(keep)
    }
}

/// Decision 2: a fatal library error closes admission and never aborts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_store_failure_closes_admission_without_aborting() {
    let node = node();
    ControlPlane::seed_cluster(node.store.as_ref(), init(), member()).unwrap();
    let failing = Arc::new(Failing {
        inner: node.store.clone(),
        fail: AtomicBool::new(false),
        panic_on_append: AtomicBool::new(false),
    });
    let cells = Cells::new();
    let plane = ControlPlane::start(failing.clone(), config(), cells.facade())
        .await
        .unwrap();
    plane.set_generation_serving(true);
    eventually("the node leads", || plane.is_leader()).await;
    eventually("cluster init is applied", || {
        plane.applied().cluster_init.is_some()
    })
    .await;
    assert_eq!(plane.designate(request()).await, Ok(epoch(BASE + 1)));
    eventually("admission opens", || cells.check().is_ok()).await;

    failing.fail.store(true, Ordering::SeqCst);
    assert!(plane.designate(request()).await.is_err());
    eventually("admission closes", || {
        cells.check() == Err(AdmissionRefusal::Closed)
    })
    .await;
    assert!(!plane.is_leader());
    // The authority cell stays closed whatever the clock says.
    assert_eq!(
        cells
            .authority
            .check(&cells.vote, AuthorityInstant::from_nanos(0)),
        Err(AdmissionRefusal::Closed)
    );
    plane.shutdown().await;
}

/// A control store that panics mid-append (review N1) fails closed: the
/// write errors instead of hanging, and admission closes. A lost flush
/// report would leave the core waiting on that append forever with the cell
/// open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_panic_in_append_fails_the_write_and_closes_admission() {
    let node = node();
    ControlPlane::seed_cluster(node.store.as_ref(), init(), member()).unwrap();
    let failing = Arc::new(Failing {
        inner: node.store.clone(),
        fail: AtomicBool::new(false),
        panic_on_append: AtomicBool::new(false),
    });
    let cells = Cells::new();
    let plane = ControlPlane::start(failing.clone(), config(), cells.facade())
        .await
        .unwrap();
    plane.set_generation_serving(true);
    eventually("the node leads", || plane.is_leader()).await;
    eventually("cluster init is applied", || {
        plane.applied().cluster_init.is_some()
    })
    .await;
    assert_eq!(plane.designate(request()).await, Ok(epoch(BASE + 1)));
    eventually("admission opens", || cells.check().is_ok()).await;

    failing.panic_on_append.store(true, Ordering::SeqCst);
    let write = tokio::time::timeout(Duration::from_secs(3), plane.designate(request())).await;
    assert!(
        matches!(write, Ok(Err(_))),
        "the write must fail, not hang: {write:?}"
    );
    eventually("admission closes", || {
        cells.check() == Err(AdmissionRefusal::Closed)
    })
    .await;
    plane.shutdown().await;
}

/// Test-supplied node entropy; the production caller samples the OS source.
fn node_entropy() -> riffdb_storage_api::control_store::ControlNodeEntropyV1 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    riffdb_storage_api::control_store::ControlNodeEntropyV1::from_bytes(
        NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes(),
    )
}

/// Decision 6a, CPC-006: a member's received frames are fenced by its
/// persisted vote from the moment its store reopens, before its plane starts
/// (or if it never starts). A fresh cell over the reopened store maps the
/// durable vote through the applied epoch base, so a frame of an epoch below
/// it is refused; a store with no applied `ClusterInit` publishes nothing.
// req: CPC-006
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopened_store_fences_frames_below_its_persisted_vote_before_the_plane_starts() {
    let Node { _dir, owner, store } = node();
    let unseeded = ControlVoteCell::new();
    ControlPlane::publish_persisted_vote(store.as_ref(), &unseeded).unwrap();
    assert_eq!(
        unseeded.epoch(),
        None,
        "no vote and no base publish nothing"
    );

    ControlPlane::seed_cluster(store.as_ref(), init(), member()).unwrap();
    let cells = Cells::new();
    let plane = ControlPlane::start(store.clone(), config(), cells.facade())
        .await
        .unwrap();
    plane.set_generation_serving(true);
    eventually("the node leads", || plane.is_leader()).await;
    eventually("cluster init is applied", || {
        plane.applied().cluster_init.is_some()
    })
    .await;
    let voted = cells
        .vote
        .epoch()
        .expect("the running plane published its vote");
    plane.shutdown().await;

    // The restart: a new process's cell starts empty, and only the vote
    // the store persisted is published into it, before any plane runs.
    let cell = ControlVoteCell::new();
    assert!(
        cell.admits_frame_epoch(epoch(BASE)),
        "an empty cell fences nothing"
    );
    ControlPlane::publish_persisted_vote(store.as_ref(), &cell).unwrap();
    assert_eq!(cell.epoch(), Some(voted));
    assert!(voted > epoch(BASE));
    assert!(
        !cell.admits_frame_epoch(epoch(BASE)),
        "a frame below the persisted vote is refused before the plane starts"
    );
    assert!(cell.admits_frame_epoch(voted));
    drop(owner);
}
