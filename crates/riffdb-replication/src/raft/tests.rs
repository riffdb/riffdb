//! Slow-store probe: a control-store commit never stalls the consensus core.
//!
//! A store whose appends take three heartbeat intervals must leave the core
//! free to serve other messages meanwhile, or a stalled fsync on the shared
//! disk would cost lease rounds (review D3). The full lease probe, a follower
//! whose appends lag while the leader's cell stays open, needs WP-982's
//! transport.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use riffdb_commit::{AdmissionAuthorityCell, ControlVoteCell, MonotonicLeaseClock};
use riffdb_storage_api::StorageError;
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlClusterIdV1, ControlClusterInitV1, ControlLogEntryV1,
    ControlLogIdV1, ControlLogStateV1, ControlMemberV1, ControlReplicationPolicyV1,
    ControlSnapshotV1, ControlStateMachineV1, ControlStoreIdentityV1, ControlStorePort,
    ControlVoteV1,
};
use riffdb_storage_redb::{RedbControlStore, RedbMaintenanceStorage};
use riffdb_types::DatabaseId;

use super::Binding;
use super::types::ControlCommand;
use crate::control_plane::ControlPlaneConfig;

/// Delays every append by `delay` while `slow` is set.
struct SlowAppends {
    inner: RedbControlStore,
    slow: AtomicBool,
    delay: Duration,
    entered: tokio::sync::Notify,
    finished: AtomicBool,
}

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
            self.entered.notify_one();
            // Fault injection: a commit stalled on a busy shared disk.
            std::thread::sleep(self.delay);
            let result = self.inner.append(entries);
            self.finished.store(true, Ordering::SeqCst);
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
}

fn policy() -> ControlReplicationPolicyV1 {
    ControlReplicationPolicyV1 {
        mode: ControlAcknowledgementModeV1::Local,
        acknowledgement_count: 0,
        auto_failover: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_append_leaves_the_core_serving_other_messages() {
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
    let store = Arc::new(SlowAppends {
        inner: owner
            .create_control_store(
                riffdb_storage_api::control_store::ControlNodeEntropyV1::from_bytes([7; 8]),
                cluster,
            )
            .unwrap(),
        slow: AtomicBool::new(false),
        delay: config.heartbeat_interval * 3,
        entered: tokio::sync::Notify::new(),
        finished: AtomicBool::new(false),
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
    Binding::seed(store.as_ref(), init, ControlMemberV1::default()).unwrap();
    let binding = Binding::start(
        store.clone(),
        &config,
        Arc::new(AdmissionAuthorityCell::closed()),
        Arc::new(ControlVoteCell::new()),
        Arc::new(MonotonicLeaseClock::new()),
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

    store.slow.store(true, Ordering::SeqCst);
    let raft = binding.raft.clone();
    let write = tokio::spawn(async move {
        raft.client_write(ControlCommand::ReplicationPolicy(policy()))
            .await
    });
    store.entered.notified().await;
    // While the append is stalled, the core still answers within one
    // heartbeat interval.
    let probe = tokio::time::timeout(
        config.heartbeat_interval,
        binding.raft.with_raft_state(|state| *state.vote_ref()),
    )
    .await;
    assert!(
        !store.finished.load(Ordering::SeqCst),
        "the probe overlapped the stalled append"
    );
    assert!(
        matches!(probe, Ok(Ok(_))),
        "the core stalled behind a store commit"
    );
    store.slow.store(false, Ordering::SeqCst);
    assert!(write.await.unwrap().is_ok(), "the stalled write completes");
    binding.shutdown().await;
    drop(owner);
}
