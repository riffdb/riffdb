// req: CPC-003
//! Review N3: creating a control store never replaces a live one.
//!
//! Its own test binary, because the race hook is process-global: it arms the
//! next creation in the process.

use std::fs;
use std::path::PathBuf;

use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlNodeEntropyV1, ControlNodeIdV1, ControlStorePort, ControlVoteV1,
};
use riffdb_storage_redb::{
    RedbMaintenanceStorage, arm_control_store_create_race, control_store_path,
};

/// A rival creation publishes its store between this creation finding no
/// store and publishing its own. This creation must be refused, the rival's
/// store, vote included, must survive, and no staging file may remain.
#[test]
fn a_creation_racing_a_published_store_is_refused_and_leaves_it_intact() {
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("riffdb-control-store-race-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let database = root.join("database.redb");
    let (owner, _) = RedbMaintenanceStorage::open(&database, root.join("backups")).unwrap();
    let cluster = ControlClusterIdV1::new([5; 16]).unwrap();
    let rival = ControlNodeEntropyV1::from_bytes([0xa1; 8]);
    let ours = ControlNodeEntropyV1::from_bytes([0xb2; 8]);

    arm_control_store_create_race(rival);
    let refused = owner.create_control_store(ours, cluster);
    assert_eq!(
        refused.map(|store| store.identity()).unwrap_err().kind(),
        StorageErrorKind::RequestConflict,
        "a creation must not publish over a store that appeared meanwhile"
    );

    let store = owner.open_control_store().unwrap();
    assert_eq!(
        Some(store.identity().node_id),
        rival.node_id(),
        "the rival's published store survives"
    );
    let vote = ControlVoteV1 {
        term: 1,
        node_id: ControlNodeIdV1::new(0xa).unwrap(),
        committed: false,
    };
    store.save_vote(&vote).unwrap();
    drop(store);
    assert_eq!(
        owner.open_control_store().unwrap().read_vote().unwrap(),
        Some(vote)
    );
    let mut staging = control_store_path(&database).into_os_string();
    staging.push(".creating");
    assert!(
        !PathBuf::from(staging).exists(),
        "the refused creation removes its staging file"
    );
    drop(owner);
    let _ = fs::remove_dir_all(&root);
}
