//! ADR-0403 decision 6 at the follower applier: a frame header carries the
//! sender's lineage epoch, the follower's lineage moves only by applying the
//! step receipt, and frames below its lineage or steps above the frame are
//! refused with nothing written.
// req: CPC-027, REP-003

use super::*;
use crate::store::changelog_source_control::epoch_step::canonical_receipt;
use riffdb_storage_api::StoredEpochStepAdministrationV1 as Step;

fn epoch(n: u64) -> LeadershipEpochV1 {
    LeadershipEpochV1::new(n).unwrap()
}

/// One empty ordinary receipt after `history`'s tail, and the history after it.
fn ordinary(
    history: ChangelogHistoryStateV3,
) -> (AuthoritativeTransactionV3, ChangelogHistoryStateV3) {
    let tail = history.tail();
    let receipt = AuthoritativeTransactionV3::new(
        AuthoritativeTransactionBindingV3 {
            database_id: history.lineage().database_id(),
            history_incarnation: history.lineage().history_incarnation(),
            predecessor: Some(tail.sequence()),
            sequence: tail.sequence().checked_next().unwrap(),
            predecessor_frontier: tail.frontier(),
            covered_frontier: tail.frontier(),
            prior_history_hash: tail.history_hash(),
        },
        ChangelogAttributionV3::OutboxTransition,
        vec![],
    )
    .unwrap();
    let next = history.advance(&receipt).unwrap();
    (receipt, next)
}

/// The canonical step from `history`'s lineage to `to`, and the history after it.
fn step(
    history: ChangelogHistoryStateV3,
    to: u64,
) -> (AuthoritativeTransactionV3, ChangelogHistoryStateV3) {
    let step = Step::at_anchor(history.lineage(), history.tail(), epoch(to), [0x5a; 32]).unwrap();
    let receipt = canonical_receipt(&step).unwrap();
    let next = history.advance_epoch_step(&receipt, &step).unwrap();
    (receipt, next)
}

fn frame_at(
    before: ChangelogHistoryStateV3,
    header_epoch: u64,
    receipts: Vec<AuthoritativeTransactionV3>,
) -> Vec<u8> {
    ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            before.lineage().database_id(),
            before.lineage().history_incarnation(),
            header_epoch,
            before.lineage().catalog_digest(),
            before.tail().history_hash(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap()
}

fn applied_epoch(applier: &RedbFollowerApplier) -> u64 {
    applier
        .journal_tail_history()
        .unwrap()
        .lineage()
        .leadership_epoch()
        .get()
}

#[test]
fn a_lagging_follower_reports_the_old_epoch_until_it_applies_the_step() {
    let scope = crate::test_path::ScopedDirectory::new("follower-epoch-step");
    let path = scope.join("db.redb");
    let history = fixture(&path);
    let base = history.lineage().leadership_epoch().get();
    let designated = base + 3;
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());

    // The primary has stepped to the designated epoch, so its frame header
    // carries it, but this frame holds only receipts from before the step:
    // the follower applies them and still reports its old epoch.
    let (before_step, lagging) = ordinary(history);
    applier
        .apply_frame(&frame_at(history, designated, vec![before_step]))
        .unwrap();
    assert_eq!(applied_epoch(&applier), base);
    assert_eq!(applier.journal_tail_position().unwrap(), lagging.tail());

    // The step and a later write arrive: applying the step moves the
    // follower's lineage, meta and follower state to the designated epoch in
    // the frame's one transaction.
    applier.resume_stream().unwrap();
    let (stepped_receipt, stepped) = step(lagging, designated);
    let (after_step, current) = ordinary(stepped);
    applier
        .apply_frame(&frame_at(
            lagging,
            designated,
            vec![stepped_receipt, after_step],
        ))
        .unwrap();
    assert_eq!(applied_epoch(&applier), designated);
    assert!(applier.journal_tail_history().unwrap() == current);
    drop(applier);

    // Reopen: startup validation accepts the stepped follower.
    let applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(applied_epoch(&applier), designated);
}

#[test]
fn a_follower_refuses_frames_below_its_lineage_and_steps_above_the_frame() {
    for arm in 0..3 {
        let scope = crate::test_path::ScopedDirectory::new("follower-epoch-step-refusal");
        let path = scope.join("db.redb");
        let history = fixture(&path);
        let base = history.lineage().leadership_epoch().get();
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        let (stepped_receipt, stepped) = step(history, base + 2);
        let at = match arm {
            // The step reaches an epoch above the frame's header.
            0 => {
                let bytes = frame_at(history, base + 1, vec![stepped_receipt]);
                assert!(applier.apply_frame(&bytes).is_err(), "arm {arm}");
                history
            }
            // A step that does not leave the follower's lineage epoch: built
            // over a lineage the follower never reached.
            1 => {
                let foreign = ChangelogHistoryStateV3::new_unstepped_for_test(
                    ChangelogLineageV3::new_with_catalog(
                        history.lineage().database_id(),
                        history.lineage().history_incarnation(),
                        epoch(base + 1),
                        history.lineage().catalog_digest(),
                    )
                    .unwrap(),
                    history.anchor(),
                    history.tail(),
                    history.minimum_resume(),
                )
                .unwrap();
                let (receipt, _) = step(foreign, base + 2);
                let bytes = frame_at(history, base + 2, vec![receipt]);
                assert!(applier.apply_frame(&bytes).is_err(), "arm {arm}");
                history
            }
            // After the step, a frame below the follower's new lineage epoch.
            _ => {
                applier
                    .apply_frame(&frame_at(history, base + 2, vec![stepped_receipt]))
                    .unwrap();
                applier.resume_stream().unwrap();
                let (next, _) = ordinary(stepped);
                let bytes = frame_at(stepped, base + 1, vec![next]);
                assert!(applier.apply_frame(&bytes).is_err(), "arm {arm}");
                stepped
            }
        };
        drop(applier);
        // Nothing was written by the refused frame.
        let applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert!(applier.journal_tail_history().unwrap() == at, "arm {arm}");
    }
}

/// One empty receipt of `attribution` after `history`'s tail.
fn attributed(
    history: ChangelogHistoryStateV3,
    attribution: ChangelogAttributionV3,
) -> AuthoritativeTransactionV3 {
    let tail = history.tail();
    AuthoritativeTransactionV3::new(
        AuthoritativeTransactionBindingV3 {
            database_id: history.lineage().database_id(),
            history_incarnation: history.lineage().history_incarnation(),
            predecessor: Some(tail.sequence()),
            sequence: tail.sequence().checked_next().unwrap(),
            predecessor_frontier: tail.frontier(),
            covered_frontier: tail.frontier(),
            prior_history_hash: tail.history_hash(),
        },
        attribution,
        vec![],
    )
    .unwrap()
}

/// ADR-0403 decision 6: a promotion or restore anchor is crossed only by the
/// anchor advance or a bootstrap, never inside a frame; one in a frame at the
/// follower's own epoch is refused and writes nothing.
#[test]
fn a_follower_refuses_a_promotion_or_restore_anchor_inside_a_frame() {
    for attribution in [
        ChangelogAttributionV3::Promotion,
        ChangelogAttributionV3::RestoreAnchor,
    ] {
        let scope = crate::test_path::ScopedDirectory::new("follower-anchor-in-frame");
        let path = scope.join("db.redb");
        let history = fixture(&path);
        let base = history.lineage().leadership_epoch().get();
        let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        let bytes = frame_at(history, base, vec![attributed(history, attribution)]);
        assert!(
            applier.apply_frame(&bytes).is_err(),
            "{attribution:?} inside a frame is refused"
        );
        drop(applier);
        let applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
        assert!(
            applier.journal_tail_history().unwrap() == history,
            "{attribution:?}: nothing was written"
        );
    }
}

/// A frame chained after `prior` frame bytes.
fn chained_after(
    prior: &[u8],
    before: ChangelogHistoryStateV3,
    header_epoch: u64,
    receipts: Vec<AuthoritativeTransactionV3>,
) -> Vec<u8> {
    ChangelogFrameV3::new(
        ChangelogFrameBindingV3::new(
            before.lineage().database_id(),
            before.lineage().history_incarnation(),
            header_epoch,
            before.lineage().catalog_digest(),
            *prior.last_chunk::<32>().unwrap(),
        )
        .unwrap(),
        receipts,
    )
    .unwrap()
    .encode()
    .unwrap()
}

/// ADR-0415 decision 2: a frame with an epoch step is applied only as a
/// batch of one. Inside a batch the applier refuses it with nothing
/// written; alone it moves the lineage, and later frames batch again.
// req: REP-002, CPC-027
#[test]
fn an_epoch_step_is_applied_only_as_a_batch_of_one() {
    let scope = crate::test_path::ScopedDirectory::new("follower-epoch-step-batch");
    let path = scope.join("db.redb");
    let history = fixture(&path);
    let base = history.lineage().leadership_epoch().get();
    let (before_step, lagging) = ordinary(history);
    let first = frame_at(history, base + 1, vec![before_step]);
    let (stepped_receipt, stepped) = step(lagging, base + 1);
    let stepping = chained_after(&first, lagging, base + 1, vec![stepped_receipt]);

    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(
        applier
            .apply_batch(&[&first, &stepping])
            .unwrap_err()
            .kind(),
        StorageErrorKind::InvariantViolation
    );
    drop(applier);
    let mut applier = isolated_applier(RedbFollowerStore::open(&path).unwrap());
    assert_eq!(applier.journal_tail_position().unwrap(), history.tail());
    assert_eq!(applied_epoch(&applier), base);

    applier.apply_batch(&[&first]).unwrap();
    applier.apply_batch(&[&stepping]).unwrap();
    assert_eq!(applied_epoch(&applier), base + 1);
    let (one, after_one) = ordinary(stepped);
    let (two, after_two) = ordinary(after_one);
    let third = chained_after(&stepping, stepped, base + 1, vec![one]);
    let fourth = chained_after(&third, after_one, base + 1, vec![two]);
    assert_eq!(
        applier.apply_batch(&[&third, &fourth]).unwrap(),
        after_two.tail()
    );
    assert!(applier.journal_tail_history().unwrap() == after_two);
}
