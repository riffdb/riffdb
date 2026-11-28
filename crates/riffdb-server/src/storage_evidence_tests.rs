//! The process registry of storage evidence outlets and its drain tick.
// req: END-007, END-008, END-010
use super::*;

fn collect(registry: &mut Registry, forget_released: bool) -> Vec<String> {
    let mut lines = Vec::new();
    registry.drain(forget_released, &mut |diagnostic| {
        lines.push(diagnostic.render());
    });
    lines
}

/// `ADR-0407` decision 2: a store released before its last samples were
/// drained is drained once more, then forgotten.
#[test]
fn a_released_store_is_drained_once_more_and_then_forgotten() {
    let mut registry = Registry::new(4);
    let (store, drain) = StorageEvidenceDrain::detached_pair_for_test();
    registry.register(drain, &mut |_| panic!("an empty registry emits nothing"));
    store.record_for_test(StorageEvidence::BackendReadProbe([3, 4096]));
    assert_eq!(
        collect(&mut registry, true),
        ["riffdb-backend-read-probe-v1\t3\t4096"]
    );
    assert_eq!(registry.registered(), 1, "a live store stays registered");

    store.record_for_test(StorageEvidence::BackendReadProbe([5, 8192]));
    drop(store);
    assert_eq!(
        collect(&mut registry, true),
        ["riffdb-backend-read-probe-v1\t5\t8192"],
        "the released store's last sample is emitted"
    );
    assert_eq!(registry.registered(), 0, "then the store is forgotten");
    assert!(collect(&mut registry, true).is_empty());
}

/// `ADR-0407` decision 2: samples a full outlet dropped are reported once,
/// with their count, by the next drain.
#[test]
fn dropped_samples_are_reported_once_on_the_drop_line() {
    let mut registry = Registry::new(4);
    let (store, drain) = StorageEvidenceDrain::detached_pair_for_test();
    registry.register(drain, &mut |_| {});
    for index in 0..riffdb_storage_redb::STORAGE_EVIDENCE_OUTLET_CAPACITY as u64 + 3 {
        store.record_for_test(StorageEvidence::BackendReadProbe([index, 0]));
    }
    let lines = collect(&mut registry, true);
    assert_eq!(
        lines.len(),
        riffdb_storage_redb::STORAGE_EVIDENCE_OUTLET_CAPACITY + 1
    );
    assert_eq!(
        lines.last().map(String::as_str),
        Some("riffdb-storage-evidence-dropped-v1\tdropped=3\tunregistered_stores=0")
    );
    assert!(collect(&mut registry, true).is_empty(), "reported once");
}

/// `ADR-0407` decision 2 (review D4): the registry is bounded; a store that
/// finds no room is reported as lost, and registering prunes released
/// stores first so they never hold a slot.
#[test]
fn a_full_registry_reports_a_lost_store_and_prunes_released_ones() {
    let mut registry = Registry::new(2);
    let (first, first_drain) = StorageEvidenceDrain::detached_pair_for_test();
    let (_second, second_drain) = StorageEvidenceDrain::detached_pair_for_test();
    registry.register(first_drain, &mut |_| {});
    registry.register(second_drain, &mut |_| {});

    let (_third, third_drain) = StorageEvidenceDrain::detached_pair_for_test();
    let mut lines = Vec::new();
    registry.register(third_drain, &mut |diagnostic| {
        lines.push(diagnostic.render());
    });
    assert_eq!(
        lines,
        ["riffdb-storage-evidence-dropped-v1\tdropped=0\tunregistered_stores=1"]
    );
    assert_eq!(registry.registered(), 2);

    // A released store's slot is reclaimed at the next registration, after
    // its last sample was emitted.
    first.record_for_test(StorageEvidence::ExtentRetired([2, 7, 1, 0]));
    drop(first);
    let (_fourth, fourth_drain) = StorageEvidenceDrain::detached_pair_for_test();
    let mut lines = Vec::new();
    registry.register(fourth_drain, &mut |diagnostic| {
        lines.push(diagnostic.render());
    });
    assert_eq!(
        lines,
        ["riffdb-retention-extent-retired-v1\troot=2\tgeneration=7\tdeleted=1\trecycled=0"]
    );
    assert_eq!(
        registry.registered(),
        2,
        "the fourth store took the freed slot"
    );
}

/// `ADR-0407` decision 2 (review D3): the drain tick runs on its own thread,
/// whatever else the process runs, until it is stopped. Ticks are observed
/// through a channel; the deadline only bounds a failure.
#[test]
fn the_drain_tick_runs_by_itself_until_stopped() {
    let (ticked, ticks) = sync_channel(1);
    let ticker = Ticker::start(Duration::from_millis(1), move || {
        let _ = ticked.try_send(());
    })
    .unwrap();
    for _ in 0..3 {
        ticks
            .recv_timeout(Duration::from_secs(60))
            .expect("the tick runs without any worker");
    }
    ticker.stop();
    while ticks.try_recv().is_ok() {}
    assert!(
        matches!(
            ticks.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Disconnected)
        ),
        "a stopped tick has ended and released its sender"
    );
}
