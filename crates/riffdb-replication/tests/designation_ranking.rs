//! ADR-0387 decision 6(b, c) and annex 4.2: the one comparison designation,
//! the transfer choice and the designee check use.
// req: CPC-004, CPC-006

use std::collections::{BTreeMap, BTreeSet};

use riffdb_replication::rpc::{
    ControlFrontierPosition, ControlFrontierReport, ControlPreparedCutoverRank,
};
use riffdb_replication::{
    ControlLatestDesignation, ControlRankingRefusal, ControlReportLineage, rank_reports,
    report_lineage,
};
use riffdb_storage_api::control_store::{ControlDesignationAnchorV1, ControlNodeIdV1};
use riffdb_types::LeadershipEpochV1;

const TERM: u64 = 7;

fn id(value: u64) -> ControlNodeIdV1 {
    ControlNodeIdV1::new(value).unwrap()
}

fn hash(seed: u8) -> [u8; 32] {
    [seed; 32]
}

fn at(epoch: u64, sequence: u64, seed: u8) -> ControlFrontierPosition {
    ControlFrontierPosition {
        leadership_epoch: epoch,
        transaction_sequence: sequence,
        history_incarnation: 1,
        history_hash: hash(seed),
        prepared_cutover: None,
    }
}

fn report(position: ControlFrontierPosition) -> ControlFrontierReport {
    ControlFrontierReport {
        vote_term: TERM,
        position,
    }
}

fn voters(ids: &[u64]) -> Vec<BTreeSet<ControlNodeIdV1>> {
    vec![ids.iter().copied().map(id).collect()]
}

fn reports(
    entries: &[(u64, ControlFrontierPosition)],
) -> BTreeMap<ControlNodeIdV1, ControlFrontierReport> {
    entries
        .iter()
        .map(|(node, position)| (id(*node), report(*position)))
        .collect()
}

/// The latest designation at epoch 10, anchored at (8, 100).
fn latest() -> ControlLatestDesignation {
    ControlLatestDesignation {
        epoch: LeadershipEpochV1::new(10).unwrap(),
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: 8,
            transaction_sequence: 100,
            history_incarnation: 1,
            history_hash: hash(0xa0),
        },
    }
}

fn top(entries: &[(u64, ControlFrontierPosition)]) -> Vec<u64> {
    rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(entries),
        Some(&latest()),
    )
    .unwrap()
    .top
    .into_iter()
    .map(ControlNodeIdV1::get)
    .collect()
}

#[test]
fn reports_rank_by_epoch_then_sequence() {
    assert_eq!(
        top(&[(1, at(10, 5, 1)), (2, at(10, 9, 2)), (3, at(8, 90, 3))]),
        [2]
    );
    // A longer suffix of an older epoch never outranks a newer epoch.
    assert_eq!(
        top(&[(1, at(10, 1, 1)), (2, at(8, 99, 2)), (3, at(8, 50, 3))]),
        [1]
    );
}

#[test]
fn a_report_off_the_latest_lineage_is_never_ahead() {
    // Epoch 9 lies between the anchor's epoch and the designation's: the
    // latest designation did not build on it.
    assert_eq!(
        report_lineage(&at(9, 500, 1), Some(&latest())),
        ControlReportLineage::Off
    );
    assert_eq!(
        top(&[(1, at(9, 500, 1)), (2, at(8, 40, 2)), (3, at(8, 30, 3))]),
        [2]
    );
    // A suffix of the anchor's own epoch beyond the anchor is off too.
    assert_eq!(
        report_lineage(&at(8, 101, 1), Some(&latest())),
        ControlReportLineage::Off
    );
    assert_eq!(
        report_lineage(&at(8, 100, 0xbb), Some(&latest())),
        ControlReportLineage::Off
    );
    assert_eq!(
        top(&[(1, at(8, 120, 1)), (2, at(8, 100, 0xa0)), (3, at(8, 30, 3))]),
        [2]
    );
}

#[test]
fn a_report_below_the_anchor_epoch_is_never_chosen() {
    assert_eq!(
        report_lineage(&at(7, 900, 1), Some(&latest())),
        ControlReportLineage::Unproven
    );
    let refused = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(7, 900, 1)), (2, at(9, 1, 2)), (3, at(6, 5, 3))]),
        Some(&latest()),
    );
    assert_eq!(refused, Err(ControlRankingRefusal::NoLineage));
    // An on-lineage report still wins over it.
    assert_eq!(
        top(&[(1, at(7, 900, 1)), (2, at(8, 1, 2)), (3, at(6, 5, 3))]),
        [2]
    );
}

#[test]
fn equal_pairs_with_different_hashes_fail_closed() {
    let refused = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(10, 5, 1)), (2, at(10, 5, 2)), (3, at(8, 9, 3))]),
        Some(&latest()),
    );
    assert_eq!(refused, Err(ControlRankingRefusal::Corrupt));
}

fn prepared(position: ControlFrontierPosition, attempt: u64, seed: u8) -> ControlFrontierPosition {
    ControlFrontierPosition {
        prepared_cutover: Some(ControlPreparedCutoverRank {
            attempt,
            cutover_hash: hash(seed),
        }),
        ..position
    }
}

#[test]
fn the_prepared_rank_orders_only_equal_reports() {
    let base = at(10, 5, 1);
    // Prepared ranks above unprepared, and a higher attempt above a lower.
    assert_eq!(
        top(&[(1, base), (2, prepared(base, 1, 9)), (3, at(8, 9, 3))]),
        [2]
    );
    assert_eq!(
        top(&[
            (1, prepared(base, 2, 8)),
            (2, prepared(base, 1, 9)),
            (3, base)
        ]),
        [1]
    );
    // No rank lifts a report to or above one at a higher sequence.
    assert_eq!(
        top(&[(1, prepared(base, 5, 9)), (2, at(10, 6, 2)), (3, base)]),
        [2]
    );
    // Equal attempts with different cutover hashes fail closed.
    let refused = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[
            (1, prepared(base, 1, 8)),
            (2, prepared(base, 1, 9)),
            (3, base),
        ]),
        Some(&latest()),
    );
    assert_eq!(refused, Err(ControlRankingRefusal::Corrupt));
}

#[test]
fn a_designation_needs_sealed_reports_from_a_majority_of_every_configuration() {
    let entries = reports(&[(1, at(10, 5, 1)), (2, at(10, 4, 2))]);
    assert!(rank_reports(TERM, &voters(&[1, 2, 3]), &entries, Some(&latest())).is_ok());
    // A report read under an older vote is not sealed for this term.
    let mut stale = entries.clone();
    stale.get_mut(&id(2)).unwrap().vote_term = TERM - 1;
    assert_eq!(
        rank_reports(TERM, &voters(&[1, 2, 3]), &stale, Some(&latest())),
        Err(ControlRankingRefusal::NoQuorum)
    );
    // A joint membership needs a majority of each configuration.
    let joint = vec![
        [1, 2, 3].into_iter().map(id).collect::<BTreeSet<_>>(),
        [3, 4, 5].into_iter().map(id).collect::<BTreeSet<_>>(),
    ];
    assert_eq!(
        rank_reports(TERM, &joint, &entries, Some(&latest())),
        Err(ControlRankingRefusal::NoQuorum)
    );
}

#[test]
fn a_leader_tied_for_the_top_designates_itself() {
    let ranking = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(10, 5, 1)), (2, at(10, 5, 1)), (3, at(8, 9, 3))]),
        Some(&latest()),
    )
    .unwrap();
    assert_eq!(ranking.designee(id(2)), Some(id(2)));
    assert_eq!(ranking.designee(id(3)), Some(id(1)));
}
