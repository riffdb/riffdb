//! Slow-store probe: a stalled log append does not stall the consensus core.
//!
//! A store whose appends are held must leave the core free to serve other
//! messages meanwhile, or a stalled fsync on the shared disk would cost lease
//! rounds (review D3). That holds while one append is stalled, and while a
//! second append is stalled after the first commits, when the core records the
//! commit index (review N2). The full lease probe, a follower whose appends
//! lag while the leader's cell stays open, needs WP-982's transport.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use riffdb_commit::{AdmissionAuthorityCell, ControlVoteCell, MonotonicLeaseClock};
use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlInitialMembershipV1, ControlLogEntryV1, ControlLogIdV1, ControlLogStateV1,
    ControlMemberV1, ControlReplicationPolicyV1, ControlSnapshotV1, ControlStateMachineV1,
    ControlStoreIdentityV1, ControlStorePort, ControlVoteV1,
};
use riffdb_storage_redb::{RedbControlStore, RedbMaintenanceStorage};
use riffdb_types::DatabaseId;

use super::Binding;
use super::types::ControlCommand;
use crate::control_plane::ControlPlaneConfig;

/// While `slow` is set, holds every append until the test releases it.
struct SlowAppends {
    inner: RedbControlStore,
    slow: AtomicBool,
    entered: tokio::sync::mpsc::UnboundedSender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    finished: AtomicUsize,
}

/// A held append gives up after this long, so a broken test cannot hang.
const HOLD_LIMIT: Duration = Duration::from_secs(10);

impl ControlStorePort for SlowAppends {
    fn identity(&self) -> ControlStoreIdentityV1 {
        self.inner.identity()
    }
    fn read_vote(&self) -> Result<Option<ControlVoteV1>, StorageError> {
        self.inner.read_vote()
    }
    fn save_vote(&self, vote: &ControlVoteV1) -> Result<(), StorageError> {
        self.inner.save_vote(vote)
    }
    fn log_state(&self) -> Result<ControlLogStateV1, StorageError> {
        self.inner.log_state()
    }
    fn read_entries(&self, start: u64, end: u64) -> Result<Vec<ControlLogEntryV1>, StorageError> {
        self.inner.read_entries(start, end)
    }
    fn append(&self, entries: &[ControlLogEntryV1]) -> Result<(), StorageError> {
        if self.slow.load(Ordering::SeqCst) {
            let _ = self.entered.send(());
            // Fault injection: a commit stalled on a busy shared disk.
            let _ = self
                .release
                .lock()
                .expect("release lock")
                .recv_timeout(HOLD_LIMIT);
            let result = self.inner.append(entries);
            self.finished.fetch_add(1, Ordering::SeqCst);
            return result;
        }
        self.inner.append(entries)
    }
    fn truncate_after(&self, last_kept: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        self.inner.truncate_after(last_kept)
    }
    fn purge_through(&self, through: ControlLogIdV1) -> Result<(), StorageError> {
        self.inner.purge_through(through)
    }
    fn save_committed(&self, committed: Option<ControlLogIdV1>) -> Result<(), StorageError> {
        self.inner.save_committed(committed)
    }
    fn read_committed(&self) -> Result<Option<ControlLogIdV1>, StorageError> {
        self.inner.read_committed()
    }
    fn read_state_machine(&self) -> Result<ControlStateMachineV1, StorageError> {
        self.inner.read_state_machine()
    }
    fn save_state_machine(&self, state: &ControlStateMachineV1) -> Result<(), StorageError> {
        self.inner.save_state_machine(state)
    }
    fn read_snapshot(&self) -> Result<Option<ControlSnapshotV1>, StorageError> {
        self.inner.read_snapshot()
    }
    fn save_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        self.inner.save_snapshot(snapshot)
    }
    fn install_snapshot(&self, snapshot: &ControlSnapshotV1) -> Result<(), StorageError> {
        self.inner.install_snapshot(snapshot)
    }

    fn read_initial_membership(&self) -> Result<Option<ControlInitialMembershipV1>, StorageError> {
        self.inner.read_initial_membership()
    }

    fn save_initial_membership(
        &self,
        initial: &ControlInitialMembershipV1,
    ) -> Result<bool, StorageError> {
        self.inner.save_initial_membership(initial)
    }
}

fn policy() -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Local,
        acknowledgement_count: 0,
        auto_failover: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_appends_leave_the_core_serving_other_messages() {
    let config = ControlPlaneConfig {
        lease_duration: Duration::from_millis(800),
        election_timeout_min: Duration::from_millis(400),
        heartbeat_interval: Duration::from_millis(100),
        ..ControlPlaneConfig::default()
    };
    let dir = tempfile::tempdir().unwrap();
    let root = PathBuf::from(dir.path()).canonicalize().unwrap();
    let (owner, _) =
        RedbMaintenanceStorage::open(root.join("database.redb"), root.join("backups")).unwrap();
    let cluster = ControlClusterIdV1::new([0x71; 16]).unwrap();
    let (entered, mut entries_entered) = tokio::sync::mpsc::unbounded_channel();
    let (release, held) = std::sync::mpsc::channel();
    let store = Arc::new(SlowAppends {
        inner: owner
            .create_control_store(
                riffdb_storage_api::control_store::ControlNodeEntropyV1::from_bytes([7; 8]),
                cluster,
            )
            .unwrap(),
        slow: AtomicBool::new(false),
        entered,
        release: Mutex::new(held),
        finished: AtomicUsize::new(0),
    });
    let init = ControlClusterInitV1 {
        database_id: DatabaseId::from_bytes([
            0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
        ])
        .unwrap(),
        cluster_id: cluster,
        epoch_base: 3,
        policy: policy(),
    };
    let member = ControlMemberV1 {
        endpoint: "https://node.example.com:7443".to_owned(),
        ..ControlMemberV1::default()
    };
    Binding::seed(store.as_ref(), init, member).unwrap();
    let binding = Binding::start(
        store.clone(),
        &config,
        Arc::new(AdmissionAuthorityCell::closed()),
        Arc::new(ControlVoteCell::new()),
        Arc::new(MonotonicLeaseClock::new()),
        Arc::new(crate::rpc::NoControlPeers),
    )
    .await
    .unwrap();
    for _ in 0..600 {
        if binding.is_leader() && binding.applied().cluster_init.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(binding.is_leader());
    let probe = || async {
        tokio::time::timeout(
            config.heartbeat_interval,
            binding.raft.with_raft_state(|state| *state.vote_ref()),
        )
        .await
    };
    let write = |raft: super::ControlRaft| {
        tokio::spawn(async move {
            raft.client_write(ControlCommand::ReplicationPolicy(policy()))
                .await
        })
    };

    // One append held: the core still answers within one heartbeat.
    store.slow.store(true, Ordering::SeqCst);
    let first_index = store.log_state().unwrap().last.unwrap().index + 1;
    let first = write(binding.raft.clone());
    entries_entered.recv().await.unwrap();
    assert!(
        matches!(probe().await, Ok(Ok(_))),
        "the core stalled behind one held append"
    );

    // A second append is queued behind the first.
    let second = write(binding.raft.clone());
    binding
        .raft
        .wait(Some(Duration::from_secs(2)))
        .log_index_at_least(Some(first_index + 1), "the second write is appended")
        .await
        .unwrap();

    // The first append finishes and commits while the second is held. The
    // core records the commit index and keeps answering, rather than waiting
    // for the commit index to be saved behind the held append.
    release.send(()).unwrap();
    entries_entered.recv().await.unwrap();
    let committed = binding
        .raft
        .wait(Some(Duration::from_secs(2)))
        .committed_index_at_least(Some(first_index), "the first write commits")
        .await;
    assert!(
        committed.is_ok(),
        "the core stalled saving the commit index behind a held append"
    );
    assert!(
        matches!(probe().await, Ok(Ok(_))),
        "the core stalled behind the second held append"
    );
    assert_eq!(
        store.finished.load(Ordering::SeqCst),
        1,
        "the probes overlapped the second held append"
    );

    store.slow.store(false, Ordering::SeqCst);
    release.send(()).unwrap();
    assert!(first.await.unwrap().is_ok(), "the first write completes");
    assert!(second.await.unwrap().is_ok(), "the second write completes");
    binding.shutdown().await;
    drop(owner);
}

/// A job nobody awaits, such as `save_committed`, that fails still fails
/// every later store call closed (review N2).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_unawaited_store_job_fails_every_later_call() {
    let dir = tempfile::tempdir().unwrap();
    let root = PathBuf::from(dir.path()).canonicalize().unwrap();
    let (owner, _) =
        RedbMaintenanceStorage::open(root.join("database.redb"), root.join("backups")).unwrap();
    let store = owner
        .create_control_store(
            riffdb_storage_api::control_store::ControlNodeEntropyV1::from_bytes([9; 8]),
            ControlClusterIdV1::new([0x72; 16]).unwrap(),
        )
        .unwrap();
    let worker = super::worker::StoreWorker::spawn(Arc::new(store)).unwrap();
    assert!(worker.call(|store| store.log_state()).await.is_ok());
    worker
        .submit(Box::new(|_| Err(super::worker::JobFailed)))
        .await
        .unwrap();
    assert!(
        worker.call(|store| store.log_state()).await.is_err(),
        "a call after a failed job must fail"
    );
    assert!(
        worker.submit(Box::new(|_| Ok(()))).await.is_err(),
        "a submit after a failed job must fail"
    );
    drop(worker);
    drop(owner);
}
