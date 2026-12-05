//! A generation's published follower quorum holds its store's ports only
//! while the generation runs: the maintenance controller outlives every
//! generation, so a stopped graph's store must be openable by the next owner
//! (ADR-0410 Amendment 9 decision 6). WP-984 found a deposed primary's
//! runtime follower start answered `Unavailable` on every read of its closed
//! store because the controller still held the ports.
// req: CPC-011

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use riffdb_storage_api::StorageErrorKind;
use riffdb_storage_redb::RedbStore;
use riffdb_types::DatabaseId;

use super::*;
use crate::cutover_quorum::{CutoverQuorum, CutoverQuorumPolicy, RegisteredFollowerCountingSets};

fn quorum(ports: &riffdb_storage_redb::RedbSharedPorts) -> Arc<CutoverQuorum> {
    CutoverQuorum::new(
        CutoverQuorumPolicy {
            k: NonZeroU32::MIN,
            quorum_ack_timeout: Duration::from_secs(5),
            voters: None,
        },
        Duration::from_secs(60),
        Box::new(RegisteredFollowerCountingSets::new(ports.clone(), None)),
    )
}

/// Whether the store at `path` is held open in this process.
fn held(path: &std::path::Path) -> bool {
    match RedbStore::open(path) {
        Ok(store) => {
            drop(store);
            false
        }
        Err(error) => {
            assert_eq!(error.kind(), StorageErrorKind::Unavailable, "{error:?}");
            true
        }
    }
}

fn controller(directory: &std::path::Path) -> MaintenanceController {
    let (sender, _receiver) = maintenance_trigger_channel();
    let (maintenance, _) = riffdb_storage_redb::RedbMaintenanceStorage::open(
        directory.join("other.redb"),
        directory.join("backups"),
    )
    .unwrap();
    MaintenanceController::new(
        shared_maintenance_storage(maintenance),
        Arc::new(MaintenanceLifecycle::ready()),
        sender,
        Vec::new(),
    )
}

// req: CPC-011
#[test]
fn a_dropped_generation_publication_releases_its_store_and_spares_a_later_one() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("db.redb");
    let mut store = RedbStore::open(&path).unwrap();
    let mut id = [0x11; 16];
    id[6] = 0x71;
    id[8] = 0x91;
    store
        .initialize_database(DatabaseId::from_bytes(id).unwrap())
        .unwrap();
    let ports = crate::columnar_adapter::tests::open_operational(store).shared_ports();
    let controller = controller(directory.path());

    // A running generation's publication holds the store open.
    let first = controller.publish_cutover_quorum(Some(quorum(&ports)), ports.clone());
    drop(ports);
    assert!(held(&path), "the running generation holds its store");
    // The generation stops: its publication is withdrawn and the store is
    // closed, though the controller lives on.
    drop(first);
    assert!(
        controller.cutover_quorum.lock().unwrap().is_none(),
        "the stopped generation's quorum is withdrawn"
    );
    assert!(
        !held(&path),
        "no handle on the stopped generation's store remains"
    );

    // A later generation's publication survives an earlier one's release.
    let store = RedbStore::open(&path).unwrap();
    let ports = crate::columnar_adapter::tests::open_operational(store).shared_ports();
    let earlier = controller.publish_cutover_quorum(Some(quorum(&ports)), ports.clone());
    let later = controller.publish_cutover_quorum(Some(quorum(&ports)), ports.clone());
    drop(earlier);
    assert!(
        controller.cutover_quorum.lock().unwrap().is_some(),
        "an earlier generation's release keeps the later publication"
    );
    drop(later);
    drop(ports);
    assert!(!held(&path));
}
