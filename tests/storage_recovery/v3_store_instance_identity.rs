//! The store instance identity (ADR-0398): every path that makes a store
//! records the identity it is given, no transfer carries one store's identity
//! into another, and every follower-state rewrite and online migration stage
//! keeps the identity of the store it changes.
// req: REP-011
use super::*;
use riffdb_storage_api::DatabaseInitializationPort;
use riffdb_storage_redb::{
    probe_store_identity, publish_follower_online_migration_stage,
    snapshot_follower_for_online_migration, stamp_history_incarnation,
};
use riffdb_types::{ContractMigrationOperationId, StoreInstanceId};

/// The identity the `bootstrap` helper gives the follower store it publishes.
fn bootstrapped() -> StoreInstanceId {
    StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap()
}

fn minted(seed: u8) -> StoreInstanceId {
    StoreInstanceId::from_unix_milliseconds_and_random(1_700_000_000_000, [seed; 10]).unwrap()
}

/// The database and instance identities the store at `path` records.
fn identity(path: &Path) -> (DatabaseId, StoreInstanceId) {
    let store = probe_store_identity(path).unwrap().unwrap();
    (store.database_id, store.store_instance.unwrap())
}

#[test]
fn create_bootstrap_and_restore_each_record_a_new_store_instance_identity() {
    // Create: two stores of one database, each with the identity it was
    // created with.
    let source = TestDatabasePath::new("store-instance-source");
    let history = install_fixture(&source.0);
    let database_id = history.lineage().database_id();
    let (_, source_identity) = identity(&source.0);
    let created = TestDatabasePath::new("store-instance-created");
    let mut store = RedbStore::open(&created.0).unwrap();
    DatabaseInitializationPort::initialize_database(&mut store, database_id, minted(1)).unwrap();
    drop(store);
    assert_eq!(identity(&created.0), (database_id, minted(1)));
    assert_ne!(source_identity, minted(1));

    // Bootstrap: the follower records the identity it was published with, not
    // the identity of the store it was transferred from.
    let (ports, receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
    commit_command_fixture(&ports, &command_fixture_at(1));
    let follower = source.0.with_extension("follower.redb");
    let _ = bootstrap(&ports, &follower);
    drop(receiver);
    drop(ports);
    assert_eq!(identity(&follower), (database_id, bootstrapped()));
    assert_ne!(bootstrapped(), source_identity);

    // Restore: a restored copy is a new store, and a second restore of the
    // same copy is another one.
    for (seed, restored) in [(2, "store-instance-restored"), (3, "store-instance-again")] {
        let restored = TestDatabasePath::new(restored);
        copy_database_with_sidecars(&source.0, &restored.0);
        assert_eq!(identity(&restored.0), (database_id, source_identity));
        stamp_history_incarnation(
            &restored.0,
            history.lineage().history_incarnation() + 1,
            minted(seed),
        )
        .unwrap();
        assert_eq!(identity(&restored.0), (database_id, minted(seed)));
    }
    assert_eq!(identity(&source.0), (database_id, source_identity));
}

#[test]
fn follower_state_rewrites_and_the_online_migration_stage_keep_the_store_instance_identity() {
    let source = TestDatabasePath::new("store-instance-rewrites");
    install_fixture(&source.0);
    let (ports, receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
    let first = command_fixture_at(1);
    commit_command_fixture(&ports, &first);
    let follower = source.0.with_extension("follower.redb");
    let baseline = bootstrap(&ports, &follower);
    let (database_id, _) = identity(&follower);
    commit_command_fixture(&ports, &command_fixture_at(2));
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = pin
        .changelog_receipts_v3(baseline.lineage(), baseline.tail())
        .unwrap();
    let mut receipts = Vec::new();
    while let Some(receipt) = cursor.next_receipt().unwrap() {
        assert!(receipts.len() < 16);
        receipts.push(receipt);
    }
    drop(cursor);
    drop(pin);
    drop(receiver);
    drop(ports);

    // Apply and acknowledge rewrite the follower state.
    let frame = ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            baseline.lineage().database_id(),
            baseline.lineage().history_incarnation(),
            baseline.lineage().leadership_epoch().get(),
            baseline.lineage().catalog_digest(),
            baseline.tail().history_hash(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap();
    let mut applier = open_follower(&follower);
    let applied = applier.apply_frame(&frame).unwrap();
    assert_eq!(applier.acknowledge_durable_position().unwrap(), applied);
    drop(applier);
    assert_eq!(identity(&follower), (database_id, bootstrapped()));

    // The online migration stage is the same store in a new physical file.
    let operation = ContractMigrationOperationId::from_unix_milliseconds_and_random(
        1_700_000_000_000,
        [0x44; 10],
    )
    .unwrap();
    let stage = snapshot_follower_for_online_migration(&follower, operation).unwrap();
    assert_eq!(identity(&stage), (database_id, bootstrapped()));
    publish_follower_online_migration_stage(&follower, operation).unwrap();
    assert_eq!(identity(&follower), (database_id, bootstrapped()));
    assert_eq!(
        open_follower(&follower)
            .journal_tail_history()
            .unwrap()
            .tail(),
        applied
    );
}
