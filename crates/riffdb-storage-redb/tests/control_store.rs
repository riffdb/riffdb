// req: CPC-003
//! ADR-0387 decision 11 and premise U7: the control store is its own redb
//! file, held under the exclusive maintenance owner, durable on every write.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlEntryPayloadV1, ControlLogEntryV1, ControlLogIdV1,
    ControlLogStateV1, ControlNodeEntropyV1, ControlPeerHighWaterV1, ControlRollbackQuarantineV1,
    ControlSnapshotV1, ControlStateMachineV1, ControlStorePort, ControlVoteV1,
    MAX_CONTROL_BATCH_ENTRIES_V1,
};
use riffdb_storage_redb::{RedbMaintenanceStorage, control_store_path};

static NEXT: AtomicU64 = AtomicU64::new(0);

struct TestRoot(PathBuf);

impl TestRoot {
    fn new(label: &str) -> Self {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "riffdb-control-store-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("test root");
        Self(path)
    }

    fn database(&self) -> PathBuf {
        self.0.join("database.redb")
    }

    fn backups(&self) -> PathBuf {
        self.0.join("backups")
    }

    fn owner(&self) -> RedbMaintenanceStorage {
        RedbMaintenanceStorage::open(self.database(), self.backups())
            .expect("maintenance owner")
            .0
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cluster() -> ControlClusterIdV1 {
    ControlClusterIdV1::new([7; 16]).unwrap()
}

fn blank(term: u64, index: u64) -> ControlLogEntryV1 {
    ControlLogEntryV1 {
        log_id: ControlLogIdV1 { term, index },
        payload: ControlEntryPayloadV1::Blank,
    }
}

/// The node id is exactly the entropy the caller supplies: the storage crate
/// samples none (ADR-0018). Distinct supplied ids record distinct ids, and
/// both survive a reopen.
#[test]
fn the_control_store_is_a_separate_file_recording_the_supplied_node_id() {
    let first = TestRoot::new("identity-a");
    let second = TestRoot::new("identity-b");
    let entropy_a =
        ControlNodeEntropyV1::from_bytes([0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88]);
    let entropy_b =
        ControlNodeEntropyV1::from_bytes([0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11]);
    let owner_a = first.owner();
    let a = owner_a
        .create_control_store(entropy_a, cluster())
        .expect("create");
    let b = second
        .owner()
        .create_control_store(entropy_b, cluster())
        .expect("create");
    assert_eq!(Some(a.identity().node_id), entropy_a.node_id());
    assert_eq!(Some(b.identity().node_id), entropy_b.node_id());
    assert_ne!(a.identity().node_id, b.identity().node_id);
    assert_eq!(a.identity().cluster_id, cluster());
    drop(a);
    assert_eq!(
        Some(
            owner_a
                .open_control_store()
                .expect("reopen")
                .identity()
                .node_id
        ),
        entropy_a.node_id(),
        "the supplied id is the durable identity"
    );
    drop(owner_a);
    let path = control_store_path(&first.database());
    assert!(path.is_file(), "the control store is its own file");
    assert!(
        path.file_name()
            .unwrap()
            .to_string_lossy()
            .ends_with(".control.redb")
    );
    // The control store neither creates nor writes the database or journal.
    assert!(!first.database().exists());
}

#[test]
fn the_exclusive_maintenance_owner_covers_the_control_store() {
    let root = TestRoot::new("owner");
    let owner = root.owner();
    let store = owner
        .create_control_store(node_entropy(), cluster())
        .expect("create");
    let identity = store.identity();
    // A second store is never created over the first.
    assert_eq!(
        owner
            .create_control_store(node_entropy(), cluster())
            .unwrap_err()
            .kind(),
        StorageErrorKind::RequestConflict
    );
    // While the owner is held, restore, bootstrap and every other
    // owner-taking operation are excluded.
    assert!(RedbMaintenanceStorage::open(root.database(), root.backups()).is_err());
    // And the store file cannot be opened twice.
    assert_eq!(
        owner.open_control_store().unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
    let vote = ControlVoteV1 {
        term: 3,
        node_id: identity.node_id,
        committed: false,
    };
    store.save_vote(&vote).expect("vote");

    // Releasing the owner refuses every later control-store operation.
    drop(owner);
    assert_eq!(
        store.read_vote().unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
    assert_eq!(
        store.save_vote(&vote).unwrap_err().kind(),
        StorageErrorKind::Unavailable
    );
    drop(store);

    let owner = root.owner();
    let store = owner.open_control_store().expect("reopen");
    assert_eq!(store.identity(), identity, "the identity never changes");
    assert_eq!(store.read_vote().unwrap(), Some(vote));
}

/// All-zero entropy denotes no node id: creation is refused with a typed
/// error before any file, final or staging, is written.
#[test]
fn all_zero_node_entropy_is_refused_before_any_file_is_written() {
    let root = TestRoot::new("zero-entropy");
    let owner = root.owner();
    let error = owner
        .create_control_store(ControlNodeEntropyV1::from_bytes([0; 8]), cluster())
        .unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::InvariantViolation);
    let path = control_store_path(&root.database());
    assert!(!path.exists(), "no store is published");
    let mut staging = path.into_os_string();
    staging.push(".creating");
    assert!(!PathBuf::from(staging).exists(), "no staging file is left");
    // A valid id then creates normally.
    let entropy = ControlNodeEntropyV1::from_bytes([1, 0, 0, 0, 0, 0, 0, 0]);
    let store = owner
        .create_control_store(entropy, cluster())
        .expect("create");
    assert_eq!(Some(store.identity().node_id), entropy.node_id());
}

#[test]
fn a_missing_control_store_is_refused_not_created() {
    let root = TestRoot::new("missing");
    let owner = root.owner();
    assert_eq!(
        owner.open_control_store().unwrap_err().kind(),
        StorageErrorKind::InvariantViolation
    );
    assert!(!control_store_path(&root.database()).exists());
}

#[test]
fn log_snapshot_and_state_survive_reopen_and_stay_bounded() {
    let root = TestRoot::new("log");
    let owner = root.owner();
    let store = owner
        .create_control_store(node_entropy(), cluster())
        .expect("create");
    assert_eq!(
        store.append(&[blank(1, 3)]).unwrap_err().kind(),
        StorageErrorKind::InvariantViolation,
        "an empty, never purged log starts at index 0"
    );
    store
        .append(&(0..6).map(|index| blank(1, index)).collect::<Vec<_>>())
        .expect("append");
    assert_eq!(
        store.append(&[blank(1, 7)]).unwrap_err().kind(),
        StorageErrorKind::InvariantViolation,
        "an append after a gap would leave a hole"
    );
    assert!(
        store.append(&[blank(1, 3)]).is_err(),
        "an append over existing entries would leave a stale tail"
    );
    store
        .truncate_after(Some(ControlLogIdV1 { term: 1, index: 4 }))
        .expect("truncate");
    store
        .purge_through(ControlLogIdV1 { term: 1, index: 1 })
        .expect("purge");
    store
        .save_committed(Some(ControlLogIdV1 { term: 1, index: 3 }))
        .expect("committed");
    let mut state = ControlStateMachineV1::default();
    for index in 0..=3 {
        state.apply(&blank(1, index)).unwrap();
    }
    store.save_state_machine(&state).expect("state");
    let snapshot = ControlSnapshotV1 {
        last_log_id: state.last_applied,
        snapshot_id: "control-1-3".to_owned(),
        state: state.clone(),
    };
    store.save_snapshot(&snapshot).expect("snapshot");
    assert!(
        store
            .append(&vec![blank(1, 9); MAX_CONTROL_BATCH_ENTRIES_V1 + 1])
            .is_err(),
        "one append is bounded"
    );
    assert!(
        store.append(&[blank(1, 9), blank(1, 11)]).is_err(),
        "an append leaves no hole"
    );
    drop(store);
    drop(owner);

    let owner = root.owner();
    let store = owner.open_control_store().expect("reopen");
    assert_eq!(
        store.log_state().unwrap(),
        ControlLogStateV1 {
            last_purged: Some(ControlLogIdV1 { term: 1, index: 1 }),
            last: Some(ControlLogIdV1 { term: 1, index: 4 }),
        }
    );
    let entries = store.read_entries(0, u64::MAX).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry.log_id.index)
            .collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    assert_eq!(
        store.read_committed().unwrap(),
        Some(ControlLogIdV1 { term: 1, index: 3 })
    );
    assert_eq!(store.read_state_machine().unwrap(), state);
    assert_eq!(store.read_snapshot().unwrap(), Some(snapshot.clone()));

    // Installing a snapshot replaces the applied state in one transaction.
    let mut later = state.clone();
    later.apply(&blank(2, 4)).unwrap();
    let installed = ControlSnapshotV1 {
        last_log_id: later.last_applied,
        snapshot_id: "control-2-4".to_owned(),
        state: later.clone(),
    };
    store.install_snapshot(&installed).expect("install");
    assert_eq!(store.read_state_machine().unwrap(), later);
    assert_eq!(store.read_snapshot().unwrap(), Some(installed));
}

/// Test-supplied node entropy; the production caller samples the OS source.
fn node_entropy() -> riffdb_storage_api::control_store::ControlNodeEntropyV1 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    riffdb_storage_api::control_store::ControlNodeEntropyV1::from_bytes(
        NEXT.fetch_add(1, Ordering::Relaxed).to_le_bytes(),
    )
}

/// ADR-0393 decision 5: the initial membership names this store's cluster
/// and records this store's node; a later one replaces it; applying a
/// membership that records the node deletes it, and it never returns.
// req: CPC-023
#[test]
fn the_initial_membership_lives_until_a_membership_recording_the_node_applies() {
    use std::collections::{BTreeMap, BTreeSet};

    use riffdb_storage_api::control_store::{
        ControlInitialMembershipV1, ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    };

    let record = |port: u16| ControlMemberV1 {
        endpoint: format!("https://node.example.com:{port}"),
        tls_identity: "node.example.com".to_owned(),
        registration_hold: None,
    };
    let voter = ControlNodeIdV1::new(u64::MAX).unwrap();
    let membership = |members: &[ControlNodeIdV1], port: u16| {
        ControlMembershipV1::new(
            vec![BTreeSet::from([voter])],
            members
                .iter()
                .map(|id| (*id, record(port)))
                .collect::<BTreeMap<_, _>>(),
        )
        .unwrap()
    };
    let initial = |membership: ControlMembershipV1| ControlInitialMembershipV1 {
        cluster_id: cluster(),
        membership,
    };

    let root = TestRoot::new("initial-membership");
    let owner = root.owner();
    let store = owner
        .create_control_store(node_entropy(), cluster())
        .unwrap();
    let me = store.identity().node_id;
    assert_eq!(store.read_initial_membership().unwrap(), None);
    let mut foreign = initial(membership(&[voter, me], 7001));
    foreign.cluster_id = ControlClusterIdV1::new([8; 16]).unwrap();
    for refused in [foreign, initial(membership(&[voter], 7001))] {
        assert_eq!(
            store.save_initial_membership(&refused).unwrap_err().kind(),
            StorageErrorKind::RequestConflict
        );
    }
    assert!(
        store
            .save_initial_membership(&initial(membership(&[voter, me], 7001)))
            .unwrap()
    );
    let replaced = initial(membership(&[voter, me], 7002));
    assert!(store.save_initial_membership(&replaced).unwrap());
    drop(store);
    let store = owner.open_control_store().unwrap();
    assert_eq!(
        store.read_initial_membership().unwrap(),
        Some(replaced.clone())
    );

    // A membership that does not record the node leaves the record.
    let mut state = ControlStateMachineV1::default();
    state
        .apply(&ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 1, index: 0 },
            payload: ControlEntryPayloadV1::Membership(membership(&[voter], 7002)),
        })
        .unwrap();
    store.save_state_machine(&state).unwrap();
    assert_eq!(
        store.read_initial_membership().unwrap(),
        Some(replaced.clone())
    );
    // The first one that records it deletes it.
    state
        .apply(&ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 1, index: 1 },
            payload: ControlEntryPayloadV1::Membership(membership(&[voter, me], 7002)),
        })
        .unwrap();
    store.save_state_machine(&state).unwrap();
    assert_eq!(store.read_initial_membership().unwrap(), None);
    assert!(!store.save_initial_membership(&replaced).unwrap());
    assert_eq!(store.read_initial_membership().unwrap(), None);
    drop(store);
    drop(owner);

    // A snapshot install that records the node deletes it too.
    let root = TestRoot::new("initial-membership-snapshot");
    let owner = root.owner();
    let store = owner
        .create_control_store(node_entropy(), cluster())
        .unwrap();
    let me = store.identity().node_id;
    let joined = initial(membership(&[voter, me], 7001));
    assert!(store.save_initial_membership(&joined).unwrap());
    let mut state = ControlStateMachineV1::default();
    state
        .apply(&ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 2, index: 0 },
            payload: ControlEntryPayloadV1::Membership(joined.membership.clone()),
        })
        .unwrap();
    store
        .install_snapshot(&ControlSnapshotV1 {
            last_log_id: state.last_applied,
            snapshot_id: "control-2-0".to_owned(),
            state,
        })
        .unwrap();
    assert_eq!(store.read_initial_membership().unwrap(), None);
}

// req: REP-005
/// ADR-0387 Amendment 10: every control store mutation increments the durable
/// rollback counter and mirrors it into `<backup_root>/.maintenance/control-rollback.v1`;
/// peer high-water marks merge monotonically, persist across reopen, and prune
/// removed members on membership apply; quarantine markers persist durably.
#[test]
fn rollback_counter_marker_peer_high_water_and_quarantine_persist() {
    use riffdb_storage_api::control_store::{
        ControlMemberV1, ControlMembershipV1, ControlNodeIdV1,
    };
    use std::collections::{BTreeMap, BTreeSet};

    let root = TestRoot::new("rollback-counter");
    let owner = root.owner();
    let store = owner
        .create_control_store(node_entropy(), cluster())
        .expect("create");
    let identity = store.identity();
    assert_eq!(store.read_rollback_counter().unwrap(), 1);
    let marker = owner
        .read_control_rollback_marker()
        .unwrap()
        .expect("marker");
    assert_eq!(marker.identity, identity);
    assert_eq!(marker.counter, 1);

    // Vote, append, and snapshot install each bump the counter and external marker.
    store
        .save_vote(&ControlVoteV1 {
            term: 2,
            node_id: identity.node_id,
            committed: false,
        })
        .unwrap();
    assert_eq!(store.read_rollback_counter().unwrap(), 2);
    assert_eq!(
        owner
            .read_control_rollback_marker()
            .unwrap()
            .unwrap()
            .counter,
        2
    );

    store.append(&[blank(2, 0)]).unwrap();
    assert_eq!(store.read_rollback_counter().unwrap(), 3);
    assert_eq!(
        owner
            .read_control_rollback_marker()
            .unwrap()
            .unwrap()
            .counter,
        3
    );

    // Peer high-water marks merge monotonically and survive reopen.
    let peer_a = ControlNodeIdV1::new(91).unwrap();
    let peer_b = ControlNodeIdV1::new(92).unwrap();
    store
        .merge_peer_high_water(&BTreeMap::from([
            (
                peer_a,
                ControlPeerHighWaterV1 {
                    rollback_counter: 10,
                    voted_term: 3,
                    acked_epoch: 2,
                    acked_sequence: 50,
                },
            ),
            (
                peer_b,
                ControlPeerHighWaterV1 {
                    rollback_counter: 5,
                    voted_term: 2,
                    acked_epoch: 1,
                    acked_sequence: 12,
                },
            ),
        ]))
        .unwrap();
    // Lower values never regress recorded marks.
    store
        .merge_peer_high_water(&BTreeMap::from([(
            peer_a,
            ControlPeerHighWaterV1 {
                rollback_counter: 4,
                voted_term: 5,
                acked_epoch: 1,
                acked_sequence: 99,
            },
        )]))
        .unwrap();
    let marks = store.read_peer_high_water().unwrap();
    assert_eq!(
        marks.get(&peer_a).copied(),
        Some(ControlPeerHighWaterV1 {
            rollback_counter: 10,
            voted_term: 5,
            acked_epoch: 2,
            acked_sequence: 50,
        })
    );

    // Membership apply prunes peer_b once it leaves membership.
    let member = |port: u16| ControlMemberV1 {
        endpoint: format!("https://node.example.com:{port}"),
        tls_identity: format!("spiffe://example.com/riffdb/{port}"),
        registration_hold: None,
    };
    let membership = ControlMembershipV1::new(
        vec![BTreeSet::from([identity.node_id, peer_a])],
        BTreeMap::from([(identity.node_id, member(7001)), (peer_a, member(7002))]),
    )
    .unwrap();
    let mut state = ControlStateMachineV1::default();
    state
        .apply(&ControlLogEntryV1 {
            log_id: ControlLogIdV1 { term: 2, index: 1 },
            payload: ControlEntryPayloadV1::Membership(membership),
        })
        .unwrap();
    store.save_state_machine(&state).unwrap();
    let after_prune = store.read_peer_high_water().unwrap();
    assert!(after_prune.contains_key(&peer_a));
    assert!(!after_prune.contains_key(&peer_b));

    // ControlRollbackWriter advances acked tail monotonically and persists quarantine.
    let writer = owner.control_rollback_writer();
    writer.advance_acked_tail(identity, 2, 77).unwrap();
    writer.advance_acked_tail(identity, 1, 999).unwrap();
    let marker = owner.read_control_rollback_marker().unwrap().unwrap();
    assert_eq!((marker.max_acked_epoch, marker.max_acked_sequence), (2, 77));

    let quarantine = ControlRollbackQuarantineV1 {
        identity,
        observed_counter: 11,
        observed_voted_term: 5,
        observed_acked_epoch: 2,
        observed_acked_sequence: 80,
    };
    writer.write_quarantine(quarantine).unwrap();
    assert_eq!(
        owner.read_control_rollback_quarantine().unwrap(),
        Some(quarantine)
    );
}

// req: REP-005
/// Regression: concurrent `RedbControlStore::append` (mirroring the rollback
/// counter) and `ControlRollbackWriter::advance_acked_tail` (updating the
/// external acknowledged tail on `FrontierReport` / shutdown) target the same
/// `control-rollback.v1` file. They must serialize on a shared custody lock
/// rather than colliding on `control-rollback.v1.tmp` and returning
/// `Unavailable` (which fatally stops the control-plane store worker).
#[test]
fn concurrent_control_store_append_and_rollback_writer_do_not_collide() {
    use std::sync::{Arc, Barrier};

    let root = TestRoot::new("rollback-concurrent");
    let owner = root.owner();
    let store = Arc::new(
        owner
            .create_control_store(node_entropy(), cluster())
            .expect("create"),
    );
    let identity = store.identity();
    let writer = owner.control_rollback_writer();

    let iterations = 64u64;
    let barrier = Arc::new(Barrier::new(2));

    let store_thread = {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            barrier.wait();
            for index in 0..iterations {
                store
                    .append(&[blank(2, index)])
                    .expect("append must not fail when racing rollback writer");
            }
        })
    };

    let writer_thread = {
        let barrier = Arc::clone(&barrier);
        std::thread::spawn(move || {
            barrier.wait();
            for seq in 1..=iterations {
                writer
                    .advance_acked_tail(identity, 2, seq)
                    .expect("advance_acked_tail must not fail when racing control store");
            }
        })
    };

    store_thread.join().expect("store thread");
    writer_thread.join().expect("writer thread");

    let marker = owner
        .read_control_rollback_marker()
        .expect("read marker")
        .expect("marker present");
    assert_eq!(marker.identity, identity);
    assert_eq!(marker.counter, 1 + iterations);
    assert_eq!(
        (marker.max_acked_epoch, marker.max_acked_sequence),
        (2, iterations)
    );
}
