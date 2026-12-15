//! Storage-boundary rules for a follower's prepared marker (`ADR-0380`
//! decisions 8, 12 and 16): a marker that no longer describes the store is
//! removed by the start-up sweep and after a frame, a marker of an operation
//! that is no longer active is removed, a current one is kept, and a stage
//! is never renamed over a store that has moved past the marker's `P`.
// req: MIG-022, MIG-023
use super::online_cutover_compose_commit::{
    Layout, build_harness, harness_operation, marker, migration_cutover, open_follower_applier,
    ship_all_after,
};
use super::*;

use riffdb_storage_api::CutoverHeldNoticeV1;
use riffdb_storage_redb::{
    discard_stale_follower_prepared_marker, follower_online_migration_stage_path,
    publish_follower_online_migration_stage, read_follower_prepared_marker,
    sweep_stale_follower_prepared_markers,
};

// req: MIG-023
#[test]
fn a_marker_behind_the_store_is_swept_and_its_stage_is_not_renamed_over_the_store() {
    let root = TestRoot::new("cutover-marker-past-p");
    let layout = Layout::under(&root.0);
    let (built, ports) = build_harness(&layout, true);
    let ports = ports.expect("ports kept");
    let maintenance = layout.maintenance();
    let composed = layout
        .source_stage(&maintenance)
        .compose_cutover(&migration_cutover(built.digest))
        .expect("compose");
    let operation = harness_operation();

    // Prepare at P and commit C on the stage from the marker.
    let store = open_follower_applier(&layout.follower);
    let follower = layout.follower_stage(built.predecessor, &store);
    let prepared = marker(&composed, 1, &follower);
    follower
        .prepare_follower_cutover(&store, &[], &prepared)
        .expect("prepare at P");
    let at_p = store.journal_tail_history().unwrap();
    // A store at P keeps a current marker, whether or not it is active.
    assert!(!discard_stale_follower_prepared_marker(&layout.follower, operation, &at_p).unwrap());
    assert_eq!(
        sweep_stale_follower_prepared_markers(&layout.follower, &at_p, &[operation]).unwrap(),
        0
    );
    let reached = follower
        .commit_prepared_follower_cutover(
            &store,
            &[],
            &CutoverHeldNoticeV1::new(operation, NonZeroU64::MIN, composed.position()),
        )
        .expect("commit C on the stage");
    assert_eq!(reached, composed.position());
    follower.checkpoint_for_cutover().expect("checkpoint");
    drop(follower.into_ports());
    store.close().expect("close the follower store");

    // The follower store then applies another primary transaction after P:
    // the attempt has ended, and the stage at C no longer extends it.
    commit_v1_rows(&ports, 6..=6);
    let past = ship_all_after(&ports, &layout.follower, built.predecessor);
    assert!(past.sequence() > built.predecessor.sequence());

    // The rename rechecks the store and refuses, leaving both files whole.
    let refused = publish_follower_online_migration_stage(&layout.follower, operation)
        .expect_err("a stage renamed over a store past P");
    assert_eq!(refused.kind(), StorageErrorKind::InvariantViolation);
    assert!(follower_online_migration_stage_path(&layout.follower, operation).exists());
    let store = open_follower_applier(&layout.follower);
    let history = store.journal_tail_history().unwrap();
    assert_eq!(
        history.tail(),
        past,
        "the store lost its transaction after P"
    );
    drop(store);
    let follower_store = riffdb_storage_redb::RedbFollowerStore::open(
        follower_online_migration_stage_path(&layout.follower, operation),
    )
    .expect("the stage is still whole");
    drop(follower_store);

    // The marker describes neither the store's tail nor C: the frame rule
    // and the start-up sweep remove it.
    assert_eq!(
        read_follower_prepared_marker(&layout.follower, operation).unwrap(),
        Some(prepared)
    );
    assert_eq!(
        sweep_stale_follower_prepared_markers(&layout.follower, &history, &[operation]).unwrap(),
        1
    );
    assert!(
        read_follower_prepared_marker(&layout.follower, operation)
            .unwrap()
            .is_none()
    );
    let _ = ports.complete_graceful_close();
}

// req: MIG-023
#[test]
fn a_marker_of_an_operation_no_longer_active_is_swept_and_a_current_one_is_kept() {
    let root = TestRoot::new("cutover-marker-orphan");
    let layout = Layout::under(&root.0);
    let (built, _) = build_harness(&layout, false);
    let maintenance = layout.maintenance();
    let composed = layout
        .source_stage(&maintenance)
        .compose_cutover(&migration_cutover(built.digest))
        .expect("compose");
    let operation = harness_operation();
    let store = open_follower_applier(&layout.follower);
    let follower = layout.follower_stage(built.predecessor, &store);
    follower
        .prepare_follower_cutover(&store, &[], &marker(&composed, 1, &follower))
        .expect("prepare at P");
    let history = store.journal_tail_history().unwrap();
    drop(follower.into_ports());
    drop(store);

    // Another file with the marker's prefix but not its name is untouched.
    let decoy = layout.follower.with_file_name(format!(
        ".{}.online-prepared-notes",
        layout.follower.file_name().unwrap().to_string_lossy()
    ));
    std::fs::write(&decoy, b"x").unwrap();

    assert_eq!(
        sweep_stale_follower_prepared_markers(&layout.follower, &history, &[operation]).unwrap(),
        0,
        "a current marker of an active operation was removed"
    );
    assert!(
        read_follower_prepared_marker(&layout.follower, operation)
            .unwrap()
            .is_some()
    );
    // With no active Prepare (aborted, or replaced by a re-bootstrap), the
    // marker is removed even though the store is still at its P.
    assert_eq!(
        sweep_stale_follower_prepared_markers(&layout.follower, &history, &[]).unwrap(),
        1
    );
    assert!(
        read_follower_prepared_marker(&layout.follower, operation)
            .unwrap()
            .is_none()
    );
    assert!(
        decoy.exists(),
        "the sweep removed a file that is not a marker"
    );
}
