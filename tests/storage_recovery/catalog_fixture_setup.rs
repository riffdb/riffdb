//! Genuine initialized and activated catalog fixtures for recovery tests.
//!
//! Every fixture starts from the production Fresh V3 recipe
//! (`initialize_database`), the only store this release opens (ADR-0399).

use super::*;

pub(super) fn prepare_command_database(path: &Path) {
    let mut store = RedbStore::open(path).expect("open command recovery database");
    store
        .initialize_database(database_id())
        .expect("initialize command recovery database");
    activate_command_catalog(store);
}

pub(super) fn activate_command_catalog(store: RedbStore) {
    let mut ports = open_operational_completed_fixture(store);
    let bundle = contract_bundle();
    let result = ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            bundle.clone(),
            RequestId::from_bytes(uuid_bytes(0x62)).expect("catalog request"),
            catalog_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog timestamp"),
            None,
        ))
        .expect("activate command recovery catalog");
    assert!(
        matches!(
            &result,
            CatalogActivationResult::Activated { active, .. }
                if *active == riffdb_storage_api::ActiveCatalogPointerV1::from_bundle(&bundle)
        ),
        "unexpected catalog activation result: {result:?}"
    );
}
