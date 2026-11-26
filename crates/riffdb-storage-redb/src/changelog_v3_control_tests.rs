//! Retention mechanics over isolated physical receipt fixtures. Application and
//! journal authority are additionally covered by the real-command recovery gate.
// req: REP-003, REC-001, PERF-007, STO-012

use redb::{ReadableDatabase, ReadableTable};
use riffdb_storage_api::{
    ChangelogAttributionV3, ChangelogHistoryStateV3, ChangelogLineageV3, LeadershipEpochV1,
    ReplicationSourceHoldIdV1, ReplicationSourceHoldKindV1 as Kind,
    ReplicationSourceHoldV1 as Hold,
};
use riffdb_types::{DatabaseId, DualFrontier};

use crate::{RedbOperationalPorts, RedbStore};

#[path = "changelog_bootstrap_attachment_tests.rs"]
mod bootstrap_attachment_tests;
#[path = "changelog_source_journal_crash_tests.rs"]
mod journal_crashes;
#[path = "changelog_source_control_refusal_tests.rs"]
mod refusal_tests;

fn history(ports: &RedbOperationalPorts) -> ChangelogHistoryStateV3 {
    crate::changelog_v3_roots::validate_retained_history(
        &ports.shared.database.begin_read().unwrap(),
    )
    .unwrap()
    .unwrap()
}

fn published_history(ports: &RedbOperationalPorts) -> ChangelogHistoryStateV3 {
    crate::changelog_v3_cursor::history(&ports.begin_composite_read().unwrap()).unwrap()
}

fn append(ports: &RedbOperationalPorts, value: &[u8]) -> ChangelogHistoryStateV3 {
    let write = crate::changelog_v3_write::CapturedImmediateWrite::begin(
        &ports.shared.database,
        crate::RedbCommitProfile::Hardened,
        ChangelogAttributionV3::OutboxTransition,
    )
    .unwrap();
    write
        .open_table(crate::layout::OUTBOX_STATUS)
        .unwrap()
        .insert(b"opaque-retention-key".as_slice(), value)
        .unwrap();
    write.finish().unwrap().commit(&ports.shared).unwrap();
    history(ports)
}

pub(crate) fn fixture() -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    Vec<ChangelogHistoryStateV3>,
) {
    let scope = crate::test_path::ScopedDirectory::new("v3-source-control");
    let (ports, states) = initialize(&scope.join("db.redb"));
    (scope, ports, states)
}

pub(crate) fn fixture_with_commit_profile(
    profile: crate::RedbCommitProfile,
) -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    Vec<ChangelogHistoryStateV3>,
) {
    let scope = crate::test_path::ScopedDirectory::new("v3-source-control-profile");
    let (ports, states) = initialize_store(
        RedbStore::open_with_commit_profile(scope.join("db.redb"), profile).unwrap(),
    );
    (scope, ports, states)
}

fn initialize(path: &std::path::Path) -> (RedbOperationalPorts, Vec<ChangelogHistoryStateV3>) {
    initialize_store(RedbStore::open(path).unwrap())
}

#[cfg(feature = "test-fixtures")]
pub(crate) fn fixture_with_controller(
    controller: crate::RedbTestController,
) -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    Vec<ChangelogHistoryStateV3>,
) {
    let scope = crate::test_path::ScopedDirectory::new("v3-source-control-scheduled");
    let (ports, states) = initialize_store(
        RedbStore::open_with_test_controller(scope.join("db.redb"), controller).unwrap(),
    );
    (scope, ports, states)
}

fn initialize_store(mut store: RedbStore) -> (RedbOperationalPorts, Vec<ChangelogHistoryStateV3>) {
    let database =
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x73; 10]).unwrap();
    store.initialize_legacy_fixture(database).unwrap();
    let mut transaction = store.shared.database.begin_write().unwrap();
    let anchor = crate::changelog_v3_activation::stage_validated(
        &mut transaction,
        ChangelogLineageV3::new(database, 1, LeadershipEpochV1::initial()).unwrap(),
        DualFrontier::INITIAL,
    )
    .unwrap();
    store.shared.commit_durable(transaction).unwrap();
    populate(store, anchor)
}

/// The same six-receipt source population over a Fresh V3 store, for tests
/// whose subject reopens the store and so needs this release's format.
pub(crate) fn fresh_fixture() -> (
    crate::test_path::ScopedDirectory,
    RedbOperationalPorts,
    Vec<ChangelogHistoryStateV3>,
) {
    let scope = crate::test_path::ScopedDirectory::new("v3-source-control-fresh");
    let (ports, states) = initialize_fresh(&scope.join("db.redb"));
    (scope, ports, states)
}

pub(crate) fn initialize_fresh(
    path: &std::path::Path,
) -> (RedbOperationalPorts, Vec<ChangelogHistoryStateV3>) {
    initialize_fresh_store(RedbStore::open(path).unwrap())
}

pub(crate) fn initialize_fresh_store(
    mut store: RedbStore,
) -> (RedbOperationalPorts, Vec<ChangelogHistoryStateV3>) {
    let database =
        DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x73; 10]).unwrap();
    let anchor = store.initialize_fresh_v3_fixture(database).unwrap();
    populate(store, anchor)
}

fn populate(
    store: RedbStore,
    anchor: ChangelogHistoryStateV3,
) -> (RedbOperationalPorts, Vec<ChangelogHistoryStateV3>) {
    let ports = RedbOperationalPorts {
        shared: store.shared,
    };
    let mut states = vec![anchor];
    for byte in 1..=6 {
        states.push(append(&ports, &[byte]));
    }
    ports.shared.rebuild_test_source_indexes().unwrap();
    (ports, states)
}

fn hold(kind: Kind, state: ChangelogHistoryStateV3) -> Hold {
    Hold::new(
        ReplicationSourceHoldIdV1::new([kind as u8; 16]).unwrap(),
        kind,
        state.lineage(),
        state.tail(),
    )
}

// Finish bounded off-gate pages and observe the actual first checkpoint before
// publishing the later independent transition. Capture alone proves no cut.
fn observe_first_online_checkpoint(control: &mut crate::store::ReplicationSourceControl) {
    for _ in 0..16 {
        assert_eq!(control.reclaim_history_online().unwrap().0, 0);
        if control.reclamation_yields()[0] == 1 {
            return;
        }
    }
    panic!("bounded fixture must establish its first actual checkpoint observation");
}

// req: STO-030, STO-031, STO-032, REC-001
#[test]
fn online_receipt_reclamation_yields_to_writers_preserves_holds_and_cannot_stimulate_itself() {
    let (_scope, ports, states) = fixture();
    let mut control = ports.replication_source_control();
    observe_first_online_checkpoint(&mut control);
    let bootstrap = hold(Kind::Bootstrap, states[3]);
    control.register(bootstrap).unwrap();
    let lease = ports.acquire_indexed_read_lease().unwrap();
    for _ in 0..3 {
        assert_eq!(control.reclaim_history_online().unwrap().0, 0);
    }
    assert_eq!(published_history(&ports).minimum_resume(), states[0].tail());
    drop(lease);
    let mut removed = 0;
    for _ in 0..3 {
        removed += control.reclaim_history_online().unwrap().0;
    }
    assert_eq!(
        removed,
        bootstrap.fence().sequence().get() - states[0].tail().sequence().get()
    );
    assert_eq!(
        published_history(&ports).minimum_resume(),
        bootstrap.fence()
    );
    let exact = published_history(&ports);
    for _ in 0..6 {
        assert_eq!(control.reclaim_history_online().unwrap().0, 0);
    }
    assert_eq!(published_history(&ports), exact);
}

#[test]
fn v3_materialized_reclamation_waits_for_later_checkpoint_and_every_kind_of_hold() {
    let (_scope, ports, states) = fixture();
    let mut control = ports.replication_source_control();
    let follower = hold(Kind::FollowerAcknowledgement, states[1]);
    let archive = hold(Kind::ArchiveAcknowledgement, states[2]);
    let bootstrap = hold(Kind::Bootstrap, states[3]);
    for fence in [follower, archive, bootstrap] {
        assert!(control.register(fence).unwrap());
        let exact = history(&ports);
        assert!(!control.register(fence).unwrap());
        assert_eq!(history(&ports), exact);
    }
    assert!(
        !control.reclaim_history().unwrap(),
        "first observation proves no later checkpoint"
    );
    assert!(
        !control.reclaim_history().unwrap(),
        "re-observing the same root is not a checkpoint"
    );
    assert_eq!(history(&ports).minimum_resume(), states[0].tail());
    append(&ports, b"later checkpoint");
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), follower.fence());
    assert!(
        !control.reclaim_history().unwrap(),
        "reclamation cannot stimulate itself"
    );

    let advanced = hold(Kind::FollowerAcknowledgement, states[4]);
    assert!(control.advance_acknowledgement(advanced).unwrap());
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), archive.fence());
    assert!(
        control
            .advance_acknowledgement(hold(Kind::ArchiveAcknowledgement, states[5]))
            .unwrap()
    );
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), bootstrap.fence());
    let exact = history(&ports);
    assert!(
        control
            .advance_acknowledgement(hold(Kind::Bootstrap, states[6]))
            .is_err()
    );
    assert!(control.register(hold(Kind::Bootstrap, states[6])).is_err());
    assert_eq!(
        history(&ports),
        exact,
        "a bootstrap fence never moves implicitly"
    );
}

#[test]
fn v3_reclamation_never_uses_newer_materialization_as_its_prior_checkpoint() {
    let (_scope, ports, states) = fixture();
    let mut control = ports.replication_source_control();
    assert!(!control.reclaim_history().unwrap());
    let later = append(&ports, b"newer materialized receipt");
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), states[6].tail());
    assert!(history(&ports).minimum_resume().sequence() < later.tail().sequence());
    assert!(!control.reclaim_history().unwrap());
    let mut fresh_handle = ports.replication_source_control();
    assert!(
        !fresh_handle.reclaim_history().unwrap(),
        "lost observation delays pruning safely"
    );
}

// req: PRJ-001, PRJ-002, PRJ-004, REP-003
#[test]
fn derived_source_pin_retains_exact_tail_until_successor_selection() {
    use riffdb_storage_api::OwnedSnapshotReader;
    let (_scope, ports, states) = fixture();
    let captured = ports
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .unwrap();
    let selected = captured.at(states[2].tail()).unwrap();
    let mut control = ports.replication_source_control();
    assert!(!control.reclaim_history().unwrap());
    append(&ports, b"writes after selected provider");
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), states[2].tail());
    let successor = ports
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .unwrap();
    let mut cursor = successor.receipts_after(&selected).unwrap();
    let mut observed = selected.position();
    while let Some(receipt) = cursor.next_receipt().unwrap() {
        assert_eq!(receipt.binding().predecessor, Some(observed.sequence()));
        observed = riffdb_storage_api::ChangelogHistoryPointV3::from_receipt(&receipt).unwrap();
    }
    assert_eq!(observed, successor.position());
    // A cloned query/candidate custody keeps the old fence until its last owner.
    let retained = selected.clone();
    drop(selected);
    append(&ports, b"successor checkpoint durable");
    assert!(!control.reclaim_history().unwrap());
    drop(retained);
    append(&ports, b"later checkpoint after custody release");
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), captured.position());
    drop(captured);
    append(&ports, b"successor selected");
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), successor.position());
}

// req: STO-030, STO-031, END-008, REP-003
#[test]
fn source_ceiling_observation_uses_actual_pins_holds_and_prior_checkpoint() {
    use riffdb_storage_api::OwnedSnapshotReader;
    for kind in [
        None,
        Some(Kind::Bootstrap),
        Some(Kind::FollowerAcknowledgement),
        Some(Kind::ArchiveAcknowledgement),
    ] {
        for derived in [false, true] {
            let (_scope, ports, states) = fixture();
            let pin = derived.then(|| {
                ports
                    .open_owned_snapshot()
                    .unwrap()
                    .pin_derived_source_v3()
                    .unwrap()
                    .at(states[2].tail())
                    .unwrap()
            });
            let mut control = ports.replication_source_control();
            if let Some(kind) = kind {
                assert!(control.register(hold(kind, states[3])).unwrap());
            }
            let prior = history(&ports);
            assert!(!control.reclaim_history().unwrap());
            assert!(control.reclamation_observation().is_none());
            assert_eq!(control.reclamation_yields(), [1, 0, 0]);
            let current = append(&ports, b"independent publication for observed ceiling");
            assert!(control.reclaim_history().unwrap());
            let maximum = if derived {
                states[2].tail().sequence().get()
            } else if kind.is_some() {
                states[3].tail().sequence().get()
            } else {
                prior.tail().sequence().get()
            };
            assert_eq!(
                control.reclamation_observation(),
                Some([
                    prior.minimum_resume().sequence().get(),
                    current.tail().sequence().get(),
                    prior.tail().sequence().get(),
                    pin.as_ref()
                        .map_or(0, |pin| pin.position().sequence().get()),
                    kind.map_or(0, |_| states[3].tail().sequence().get()),
                    maximum,
                    u64::from(kind.is_some()),
                    u64::from(derived) | (u64::from(kind.is_some()) << 1),
                ])
            );
            assert_eq!(history(&ports).minimum_resume().sequence().get(), maximum);
            let retained = history(&ports);
            assert!(!control.reclaim_history().unwrap());
            assert!(
                control.reclamation_observation().is_none(),
                "a prior observation is never reported as a new measurement"
            );
            assert_eq!(history(&ports), retained);
            assert_eq!(control.reclamation_yields(), [0, 1, 0]);
            if derived || kind.is_some() {
                append(
                    &ports,
                    b"independent publication with actual custody retained",
                );
                assert!(!control.reclaim_history().unwrap());
                let sample = control.reclamation_observation().unwrap();
                assert_eq!((sample[0], sample[5]), (maximum, maximum));
                assert_eq!(control.reclamation_yields(), [0, 0, 1]);
                assert_eq!(history(&ports).minimum_resume(), retained.minimum_resume());
            }
            drop(pin);
        }
    }
}

// req: PRJ-001, PRJ-002, PRJ-004, REP-003
#[test]
fn derived_source_pin_cannot_resurrect_pruned_history_or_substitute_a_source() {
    use riffdb_storage_api::{
        ChangelogCursorErrorV3, ChangelogHistoryPointV3, OwnedSnapshotReader, StorageErrorKind,
    };
    let (_scope, ports, states) = fixture();
    let old = ports
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .unwrap();
    let mut control = ports.replication_source_control();
    assert!(!control.reclaim_history().unwrap());
    append(&ports, b"later durable root");
    assert!(control.reclaim_history().unwrap());
    assert_eq!(history(&ports).minimum_resume(), old.position());
    assert!(
        matches!(old.at(states[2].tail()), Err(ChangelogCursorErrorV3::Storage(error)) if error.kind() == StorageErrorKind::HistoryPruned)
    );
    let bad = ChangelogHistoryPointV3::new(
        old.position().sequence(),
        [0; 32],
        old.position().frontier(),
    );
    assert!(matches!(
        old.at(bad),
        Err(ChangelogCursorErrorV3::InvalidPosition)
    ));
    let (_other_scope, other, _) = fixture();
    let foreign = other
        .open_owned_snapshot()
        .unwrap()
        .pin_derived_source_v3()
        .unwrap();
    assert!(matches!(
        foreign.receipts_after(&old),
        Err(ChangelogCursorErrorV3::ForeignLineage)
    ));
}

#[test]
fn v3_reclamation_is_bounded_and_pinned_readers_keep_original_receipts() {
    use crate::{
        changelog_v3_activation::HISTORY, checkpoint_root::CheckpointRoot, store::RedbReadAccess,
    };
    let (_scope, ports, states) = fixture();
    for sequence in 7_u64..=270 {
        append(&ports, &sequence.to_be_bytes());
    }
    let root = crate::checkpoint_root::CheckpointRootOwner::new(
        CheckpointRoot::new(ports.shared.database.begin_read().unwrap(), 1).unwrap(),
    );
    let before = history(&ports);
    let mut cursor = crate::changelog_v3_cursor::open(
        &RedbReadAccess::Durable((root).clone()),
        before.lineage(),
        states[0].tail(),
    )
    .unwrap();
    let exact: Vec<_> = root
        .open_table(HISTORY)
        .unwrap()
        .iter()
        .unwrap()
        .map(|row| {
            let (key, value) = row.unwrap();
            (key.value().to_vec(), value.value().to_vec())
        })
        .collect();
    let mut control = ports.replication_source_control();
    assert!(!control.reclaim_history().unwrap());
    append(&ports, b"later bounded checkpoint");
    assert!(control.reclaim_history().unwrap());
    let after = history(&ports);
    let observed = control.reclamation_observation().unwrap();
    assert_eq!(observed[5], before.tail().sequence().get());
    assert!(observed[5] > after.minimum_resume().sequence().get());
    assert_eq!(
        after.minimum_resume().sequence().get(),
        before.minimum_resume().sequence().get() + 256
    );
    assert_eq!(
        after.tail().sequence().get(),
        before.tail().sequence().get() + 2
    );
    let pin = ports.shared.database.begin_read().unwrap();
    let table = pin.open_table(HISTORY).unwrap();
    for (index, (key, bytes)) in exact.iter().enumerate() {
        if index < 256 {
            assert!(table.get(key.as_slice()).unwrap().is_none());
        } else {
            assert_eq!(table.get(key.as_slice()).unwrap().unwrap().value(), bytes);
        }
        assert_eq!(
            root.open_table(HISTORY)
                .unwrap()
                .get(key.as_slice())
                .unwrap()
                .unwrap()
                .value(),
            bytes
        );
    }
    for (_, bytes) in exact.iter().skip(1) {
        assert_eq!(
            cursor.next_receipt().unwrap().unwrap().encode().unwrap(),
            *bytes
        );
    }
    assert!(cursor.next_receipt().unwrap().is_none());
    let latest = RedbReadAccess::Durable(crate::checkpoint_root::CheckpointRootOwner::new(
        CheckpointRoot::new(pin, 2).unwrap(),
    ));
    assert!(
        matches!(crate::changelog_v3_cursor::open(&latest, before.lineage(), before.minimum_resume()),
        Err(riffdb_storage_api::ChangelogCursorErrorV3::Storage(error)) if error.kind() == riffdb_storage_api::StorageErrorKind::HistoryPruned)
    );
}

#[test]
fn v3_source_control_crash_child() {
    let Some(path) = std::env::var_os("RIFFDB_V3_SOURCE_CONTROL_PATH") else {
        return;
    };
    let store = if std::env::var("RIFFDB_SOURCE_NATIVE_CRASH").as_deref() == Ok("true") {
        RedbStore::open_with_commit_profile(path, crate::RedbCommitProfile::Hardened).unwrap()
    } else {
        RedbStore::open(path).unwrap()
    };
    store.shared.rebuild_test_source_indexes().unwrap();
    let ports = RedbOperationalPorts {
        shared: store.shared,
    };
    let initial = history(&ports);
    let mut control = ports.replication_source_control();
    let edge = std::env::var("RIFFDB_V3_SOURCE_CONTROL_EDGE").unwrap();
    if edge.starts_with("hold-") {
        control.register(hold(Kind::Bootstrap, initial)).unwrap();
    } else if std::env::var("RIFFDB_V3_SOURCE_CONTROL_ONLINE").as_deref() == Ok("true") {
        observe_first_online_checkpoint(&mut control);
        append(&ports, b"known-later-checkpoint");
        for _ in 0..16 {
            control.reclaim_history_online().unwrap();
        }
    } else {
        assert!(!control.reclaim_history().unwrap());
        append(&ports, b"known-later-checkpoint");
        control.reclaim_history().unwrap();
    }
    panic!("selected crash edge was not reached");
}

#[test]
pub(crate) fn v3_source_control_crashes_leave_whole_holds_or_whole_reclamation() {
    source_control_crash_cases(false);
}

// req: STO-030, STO-031, STO-032, REC-001, REC-002
#[test]
fn online_receipt_reclamation_crashes_preserve_whole_history_and_resume_anchor() {
    source_control_crash_cases(true);
}

fn source_control_crash_cases(online: bool) {
    use crate::changelog_v3_activation::{HISTORY, SOURCE_HOLDS};
    use riffdb_storage_api::{
        AuthoritativeTransactionV3, proto_codec::decode_replication_source_hold_v1,
    };
    use std::process::{Command, Stdio};
    for edge in [
        "hold-staged",
        "hold-receipted",
        "hold-committed",
        "reclamation-planned",
        "reclamation-deleted",
        "reclamation-staged",
        "reclamation-committed",
    ] {
        if online && !edge.starts_with("reclamation-") {
            continue;
        }
        let scope = crate::test_path::ScopedDirectory::new("v3-control-crash");
        let path = scope.join("db.redb");
        let (ports, states) = initialize_fresh(&path);
        let initial = history(&ports);
        let original: Vec<_> = ports
            .shared
            .database
            .begin_read()
            .unwrap()
            .open_table(HISTORY)
            .unwrap()
            .iter()
            .unwrap()
            .map(|row| {
                let (key, value) = row.unwrap();
                (key.value().to_vec(), value.value().to_vec())
            })
            .collect();
        drop(ports);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "changelog_v3_control_tests::v3_source_control_crash_child",
            ])
            .env("RIFFDB_V3_SOURCE_CONTROL_PATH", &path)
            .env("RIFFDB_V3_SOURCE_CONTROL_EDGE", edge)
            .env("RIFFDB_V3_SOURCE_CONTROL_ONLINE", online.to_string())
            .env("RIFFDB_SOURCE_NATIVE_CRASH", "true")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "{edge}");
        let committed = edge.ends_with("-committed");
        let holding = edge.starts_with("hold-");
        let mut observed = None;
        for _ in 0..2 {
            let store = RedbStore::open(&path).unwrap();
            let ports = RedbOperationalPorts {
                shared: store.shared,
            };
            let recovered = history(&ports);
            if let Some(previous) = observed {
                assert_eq!(recovered, previous);
            }
            observed = Some(recovered);
            assert_eq!(
                recovered.tail().sequence().get(),
                initial.tail().sequence().get() + u64::from(!holding) + u64::from(committed)
            );
            assert_eq!(
                recovered.minimum_resume(),
                if !holding && committed {
                    initial.tail()
                } else {
                    states[0].tail()
                }
            );
            let pin = ports.shared.database.begin_read().unwrap();
            let table = pin.open_table(HISTORY).unwrap();
            for (key, bytes) in &original {
                let value = table.get(key.as_slice()).unwrap();
                if !holding && committed && *key != initial.tail().sequence().get().to_be_bytes() {
                    assert!(value.is_none());
                } else {
                    assert_eq!(value.unwrap().value(), bytes);
                }
            }
            let source = pin.open_table(SOURCE_HOLDS).unwrap();
            let fence = hold(Kind::Bootstrap, initial);
            let retained = source.get(fence.storage_key().as_slice()).unwrap();
            if holding && committed {
                assert_eq!(
                    *decode_replication_source_hold_v1(retained.unwrap().value())
                        .unwrap()
                        .value(),
                    fence
                );
            } else {
                assert!(retained.is_none());
            }
            if committed {
                let receipt = AuthoritativeTransactionV3::decode(
                    table
                        .get(recovered.tail().sequence().get().to_be_bytes().as_slice())
                        .unwrap()
                        .unwrap()
                        .value(),
                )
                .unwrap();
                assert!(receipt.mutations().is_empty());
                assert_eq!(
                    receipt.attribution(),
                    if holding {
                        ChangelogAttributionV3::ReplicationSourceHold
                    } else {
                        ChangelogAttributionV3::HistoryReclamation
                    }
                );
                assert_eq!(
                    receipt.binding().predecessor_frontier,
                    receipt.binding().covered_frontier
                );
            }
        }
    }
}

// req: STO-030, STO-031, STO-032, REC-001, REC-002
#[test]
fn continuation_process_exit_never_reuses_a_certificate_at_recovery() {
    use std::process::{Command, Stdio};
    for edge in ["continuation-qualified", "continuation-certificate"] {
        let scope = crate::test_path::ScopedDirectory::new("source-continuation-crash");
        let path = scope.join("db.redb");
        let (ports, _) = initialize_fresh(&path);
        let original = history(&ports);
        drop(ports);
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "changelog_v3_control_tests::v3_source_control_crash_child",
            ])
            .env("RIFFDB_V3_SOURCE_CONTROL_PATH", &path)
            .env("RIFFDB_V3_SOURCE_CONTROL_EDGE", edge)
            .env("RIFFDB_V3_SOURCE_CONTROL_ONLINE", "true")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(93), "{edge}");
        let committed = edge == "continuation-certificate";
        let mut expected = None;
        for _ in 0..2 {
            let store = RedbStore::open(&path).unwrap();
            let ports = RedbOperationalPorts {
                shared: store.shared,
            };
            let recovered = history(&ports);
            assert_eq!(
                recovered.tail().sequence().get(),
                original.tail().sequence().get() + if committed { 2 } else { 0 }
            );
            assert_eq!(
                recovered.minimum_resume(),
                if committed {
                    original.tail()
                } else {
                    original.minimum_resume()
                }
            );
            if let Some(expected) = expected {
                assert_eq!(recovered, expected);
            }
            expected = Some(recovered);
            let mut control = ports.replication_source_control();
            // A recovered owner has no authority from the exited process. It
            // starts the complete native pass and needs a later independent
            // checkpoint before any further deletion can be admitted.
            assert_eq!(control.reclaim_history_online().unwrap().0, 0);
            assert!(control.receipt_validation_pending());
            assert_eq!(control.reclaim_history_online().unwrap().0, 0);
            assert_eq!(history(&ports), recovered);
        }
    }
}
