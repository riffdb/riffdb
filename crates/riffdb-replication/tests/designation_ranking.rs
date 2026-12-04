//! ADR-0387 decision 6(b, c) and annex 4.2: the one comparison designation,
//! the transfer choice and the designee check use.
// req: CPC-004, CPC-006

use std::collections::{BTreeMap, BTreeSet};

use riffdb_replication::rpc::{
    ControlFrontierPosition, ControlFrontierReport, ControlPreparedCutoverRank,
};
use riffdb_replication::{
    ControlRankingRefusal, ControlReportLineage, automatic_fork_permitted,
    fork_discards_only_quorum_epochs, rank_reports, report_lineage,
};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlDesignationAnchorV1, ControlDesignationKindV1,
    ControlDesignationLinkV1, ControlNodeIdV1, ControlReplicationPolicyV1,
    MAX_DESIGNATION_CHAIN_V1,
};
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
        handed_off: false,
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

const QUORUM: ControlReplicationPolicyV1 = ControlReplicationPolicyV1 {
    mode: ControlAcknowledgementModeV1::Quorum,
    acknowledgement_count: 1,
    auto_failover: true,
};

const LOCAL: ControlReplicationPolicyV1 = ControlReplicationPolicyV1 {
    mode: ControlAcknowledgementModeV1::Local,
    acknowledgement_count: 0,
    auto_failover: false,
};

/// A designation of node 1 at `epoch` anchored at `anchor`, under `policy`.
fn link(
    epoch: u64,
    anchor: (u64, u64, u8),
    policy: ControlReplicationPolicyV1,
) -> ControlDesignationLinkV1 {
    ControlDesignationLinkV1 {
        node_id: id(1),
        epoch: LeadershipEpochV1::new(epoch).unwrap(),
        kind: ControlDesignationKindV1::Continue,
        anchor: ControlDesignationAnchorV1 {
            leadership_epoch: anchor.0,
            transaction_sequence: anchor.1,
            history_incarnation: 1,
            history_hash: hash(anchor.2),
        },
        policy,
    }
}

/// Only the latest designation retained: epoch 10, anchored at (8, 100).
fn latest() -> Vec<ControlDesignationLinkV1> {
    vec![link(10, (8, 100, 0xa0), QUORUM)]
}

fn top(entries: &[(u64, ControlFrontierPosition)]) -> Vec<u64> {
    rank_reports(TERM, &voters(&[1, 2, 3]), &reports(entries))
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

/// ADR-0408 decision 1: no lineage test reorders reports. A report of an
/// epoch the latest designation did not build on, or of an epoch whose
/// designation is not retained, ranks by its (epoch, sequence).
#[test]
fn no_lineage_test_reorders_reports() {
    assert_eq!(
        report_lineage(&at(9, 500, 1), &latest()),
        ControlReportLineage::Off
    );
    assert_eq!(
        top(&[(1, at(9, 500, 1)), (2, at(8, 40, 2)), (3, at(8, 30, 3))]),
        [1]
    );
    assert_eq!(
        report_lineage(&at(7, 900, 1), &latest()),
        ControlReportLineage::Unproven
    );
    assert_eq!(
        top(&[(1, at(7, 900, 1)), (2, at(6, 1, 2)), (3, at(6, 5, 3))]),
        [1]
    );
    // Equal pairs with different hashes still fail closed.
    let refused = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[
            (1, at(8, 100, 0xbb)),
            (2, at(8, 100, 0xa0)),
            (3, at(8, 30, 3)),
        ]),
    );
    assert_eq!(refused, Err(ControlRankingRefusal::Corrupt));
}

/// ADR-0408 Checks: a report beyond the latest anchor at the anchor's epoch
/// ranks above a lagging prefix of it, and above the anchor itself.
#[test]
fn a_report_beyond_the_anchor_at_its_epoch_outranks_a_lagging_prefix() {
    assert_eq!(
        report_lineage(&at(8, 120, 1), &latest()),
        ControlReportLineage::Off
    );
    assert_eq!(
        top(&[(1, at(8, 120, 1)), (2, at(8, 100, 0xa0)), (3, at(8, 30, 3))]),
        [1]
    );
}

/// A designation of `node` at `epoch` of `kind`, anchored at `anchor`.
fn link_by(
    node: u64,
    epoch: u64,
    kind: ControlDesignationKindV1,
    anchor: (u64, u64, u8),
) -> ControlDesignationLinkV1 {
    ControlDesignationLinkV1 {
        node_id: id(node),
        kind,
        ..link(epoch, anchor, QUORUM)
    }
}

/// ADR-0408's lineage-precedence schedule. Node 1, the epoch 5 primary,
/// writes to 56 and releases 34, held by node 3 to 36; node 2 is at 33.
/// Node 3 is designated `Fork` at 7 on (5, 36), writes (7, 37) and continues
/// at 9 anchored there; then it is cut off. Majority {1, 2} designates node
/// 1, the holder of 34, by `Fork`, which discards only epochs 7 and 9, both
/// designated under quorum (annex 4.8).
#[test]
fn the_lineage_precedence_schedule_designates_the_holder_of_the_released_commit() {
    use ControlDesignationKindV1::{Continue, Fork};
    let chain = vec![
        link_by(1, 5, Continue, (4, 10, 0x41)),
        link_by(3, 7, Fork, (5, 36, 0x36)),
        link_by(3, 9, Continue, (7, 37, 0x37)),
    ];
    let ranking = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(5, 56, 0x56)), (2, at(5, 33, 0x33))]),
    )
    .unwrap();
    for me in [1, 2] {
        assert_eq!(ranking.designee(id(me), Some(id(3))), Some(id(1)));
    }
    assert!(automatic_fork_permitted(&chain, &at(5, 56, 0x56)));
    // The same Fork is left to an operator when a discarded epoch was not
    // designated under quorum.
    let mut local = chain.clone();
    local[1].policy = LOCAL;
    assert!(!automatic_fork_permitted(&local, &at(5, 56, 0x56)));
}

#[test]
fn equal_pairs_with_different_hashes_fail_closed() {
    let refused = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(10, 5, 1)), (2, at(10, 5, 2)), (3, at(8, 9, 3))]),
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
    );
    assert_eq!(refused, Err(ControlRankingRefusal::Corrupt));
}

#[test]
fn a_designation_needs_sealed_reports_from_a_majority_of_every_configuration() {
    let entries = reports(&[(1, at(10, 5, 1)), (2, at(10, 4, 2))]);
    assert!(rank_reports(TERM, &voters(&[1, 2, 3]), &entries).is_ok());
    // A report read under an older vote is not sealed for this term.
    let mut stale = entries.clone();
    stale.get_mut(&id(2)).unwrap().vote_term = TERM - 1;
    assert_eq!(
        rank_reports(TERM, &voters(&[1, 2, 3]), &stale),
        Err(ControlRankingRefusal::NoQuorum)
    );
    // A joint membership needs a majority of each configuration.
    let joint = vec![
        [1, 2, 3].into_iter().map(id).collect::<BTreeSet<_>>(),
        [3, 4, 5].into_iter().map(id).collect::<BTreeSet<_>>(),
    ];
    assert_eq!(
        rank_reports(TERM, &joint, &entries),
        Err(ControlRankingRefusal::NoQuorum)
    );
}

#[test]
fn a_leader_tied_for_the_top_designates_itself() {
    let ranking = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(10, 5, 1)), (2, at(10, 5, 1)), (3, at(8, 9, 3))]),
    )
    .unwrap();
    assert_eq!(ranking.designee(id(2), None), Some(id(2)));
    assert_eq!(ranking.designee(id(3), None), Some(id(1)));
    // A latest designee outside the top is not preferred.
    assert_eq!(ranking.designee(id(2), Some(id(3))), Some(id(2)));
}

/// ADR-0402 decision 1: a latest designee tied at the top is chosen by
/// every leader, itself included.
// req: CPC-006
#[test]
fn a_tied_latest_designee_is_chosen_over_the_leader() {
    let ranking = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(1, at(10, 5, 1)), (2, at(10, 5, 1)), (3, at(10, 5, 1))]),
    )
    .unwrap();
    for me in [1, 2, 3] {
        assert_eq!(ranking.designee(id(me), Some(id(3))), Some(id(3)));
    }
}

/// Review D3: a primary designated at epoch 8 on (6, 50) writes (8, 1) alone
/// and continues at epoch 10 anchored there, then dies. The survivors hold
/// (6, 50), the epoch-8 designation's own anchor: a prefix of the lineage,
/// judged through the chain, which places it but ranks nothing.
#[test]
fn survivors_at_an_older_designation_anchor_are_on_the_lineage() {
    let chain = vec![
        link(8, (6, 50, 0x65), QUORUM),
        link(10, (8, 1, 0x81), QUORUM),
    ];
    assert_eq!(
        report_lineage(&at(6, 50, 0x65), &chain),
        ControlReportLineage::On
    );
    assert_eq!(
        report_lineage(&at(6, 49, 0x64), &chain),
        ControlReportLineage::On
    );
    // Past epoch 8's anchor, or of an epoch between 6 and 8: off.
    assert_eq!(
        report_lineage(&at(6, 51, 0x66), &chain),
        ControlReportLineage::Off
    );
    assert_eq!(
        report_lineage(&at(7, 1, 0x71), &chain),
        ControlReportLineage::Off
    );
    // Below epoch 6, whose designation is not retained: unproven.
    assert_eq!(
        report_lineage(&at(5, 1, 0x51), &chain),
        ControlReportLineage::Unproven
    );
    let ranked = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(2, at(6, 50, 0x65)), (3, at(7, 9, 0x79))]),
    )
    .unwrap();
    // Lineage reorders nothing: the higher (7, 9) ranks first (ADR-0408).
    assert_eq!(
        ranked
            .top
            .into_iter()
            .map(ControlNodeIdV1::get)
            .collect::<Vec<_>>(),
        [3]
    );
    // Without the epoch-8 link the survivors still rank by their pairs.
    let unplaced = rank_reports(
        TERM,
        &voters(&[1, 2, 3]),
        &reports(&[(2, at(6, 50, 0x65)), (3, at(6, 50, 0x65))]),
    )
    .unwrap();
    assert_eq!(unplaced.top.len(), 2);
}

/// Review D1 (annex 4.8): an automatic Fork never discards an epoch that
/// was not designated under quorum with automatic failover.
#[test]
fn an_automatic_fork_discards_only_epochs_designated_under_quorum() {
    // e_a = 8 designated under local acknowledgement on (6, 50); the primary
    // released to (8, 100) and continued at 10 under quorum, anchored there.
    let chain = vec![
        link(8, (6, 50, 0x65), LOCAL),
        link(10, (8, 100, 0xa0), QUORUM),
    ];
    assert!(!automatic_fork_permitted(&chain, &at(8, 80, 0x80)));
    // Holding the whole anchor discards only epoch 10's frames, but the
    // anchor epoch's own designation is in range: left to an operator.
    assert!(!automatic_fork_permitted(&chain, &at(8, 100, 0xa0)));
    // A holder of epoch 10's frames discards only epoch 10.
    assert!(automatic_fork_permitted(&chain, &at(10, 3, 0x13)));
    // All under quorum: permitted, down the chain too.
    let chain = vec![
        link(8, (6, 50, 0x65), QUORUM),
        link(10, (8, 100, 0xa0), QUORUM),
    ];
    assert!(automatic_fork_permitted(&chain, &at(8, 80, 0x80)));
    assert!(automatic_fork_permitted(&chain, &at(6, 50, 0x65)));
    // Discarding epoch 6's frames past (6, 40) needs epoch 6's designation,
    // which is not retained: fail closed.
    assert!(!automatic_fork_permitted(&chain, &at(6, 40, 0x64)));
    // The latest designation itself under local acknowledgement: never.
    let chain = vec![
        link(8, (6, 50, 0x65), QUORUM),
        link(10, (8, 100, 0xa0), LOCAL),
    ];
    assert!(!automatic_fork_permitted(&chain, &at(10, 3, 0x13)));
    // A full chain cannot vouch for a head older than its oldest link.
    let full = (0..u64::try_from(MAX_DESIGNATION_CHAIN_V1).unwrap())
        .map(|step| link(100 + 2 * step, (99 + 2 * step, 1, 0x11), QUORUM))
        .collect::<Vec<_>>();
    assert!(!automatic_fork_permitted(&full, &at(98, 1, 0x11)));
    assert_eq!(
        report_lineage(&at(98, 1, 0x11), &full),
        ControlReportLineage::Unproven
    );
}

/// Review D5: the ranking names exactly the reports it read, those sealed
/// for the collecting term, so a designation's digest covers them alone.
#[test]
fn a_ranking_names_exactly_the_sealed_reports_it_used() {
    let mut entries = reports(&[(1, at(10, 5, 1)), (2, at(10, 4, 2)), (3, at(10, 9, 3))]);
    entries.get_mut(&id(3)).unwrap().vote_term = TERM - 1;
    let ranking = rank_reports(TERM, &voters(&[1, 2, 3]), &entries).unwrap();
    assert_eq!(
        ranking.used.keys().map(|id| id.get()).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(ranking.used[&id(1)], entries[&id(1)]);
    assert_eq!(
        ranking
            .top
            .into_iter()
            .map(ControlNodeIdV1::get)
            .collect::<Vec<_>>(),
        [1]
    );
}

/// ADR-0387 Amendment 3 item 3: an operator promotion can lose an
/// acknowledged write only when its `Fork` can discard an epoch designated
/// under local acknowledgement. The walk is annex 4.8's, by the mode alone:
/// quorum epochs without automatic failover discard nothing acknowledged.
// req: CPC-013, REP-005
#[test]
fn an_operator_fork_loses_acknowledged_writes_only_across_a_local_epoch() {
    use ControlDesignationKindV1::{Continue, Fork};
    let chain = vec![
        link_by(1, 5, Continue, (4, 10, 0x41)),
        link_by(3, 7, Fork, (5, 36, 0x36)),
        link_by(3, 9, Continue, (7, 37, 0x37)),
    ];
    let head = at(5, 56, 0x56);
    let mut manual = chain.clone();
    for link in &mut manual {
        link.policy.auto_failover = false;
    }
    assert!(fork_discards_only_quorum_epochs(&manual, &head));
    assert!(!automatic_fork_permitted(&manual, &head), "never automatic");
    let mut local = manual.clone();
    local[1].policy = LOCAL;
    assert!(!fork_discards_only_quorum_epochs(&local, &head));
    // A head at the latest epoch discards nothing.
    assert!(fork_discards_only_quorum_epochs(&local, &at(9, 40, 0x40)));
}

/// ADR-0387 Amendment 2 item 3 (the riffdb-replication ranking test of item
/// 10): a leader tying the latest designee, whose report states its durable
/// hand-off, chooses itself; a tie without the hand-off chooses the latest
/// designee; a report ahead is chosen as before, hand-off or not; and the
/// latest designee leading itself is chosen as before.
// req: CPC-013, REP-011
#[test]
fn a_tie_with_a_handed_off_latest_designee_chooses_the_leader() {
    let handed = ControlFrontierPosition {
        handed_off: true,
        ..at(5, 40, 0x40)
    };
    let tied = reports(&[(1, handed), (2, at(5, 40, 0x40)), (3, at(5, 39, 0x39))]);
    let ranking = rank_reports(TERM, &voters(&[1, 2, 3]), &tied).unwrap();
    assert!(ranking.takes_hand_off(id(2), Some(id(1))));
    assert_eq!(ranking.designee(id(2), Some(id(1))), Some(id(2)));
    // A leader behind the tie does not take it: the designee is chosen.
    assert!(!ranking.takes_hand_off(id(3), Some(id(1))));
    assert_eq!(ranking.designee(id(3), Some(id(1))), Some(id(1)));
    // The handed-off designee leading itself is chosen as before.
    assert!(!ranking.takes_hand_off(id(1), Some(id(1))));
    assert_eq!(ranking.designee(id(1), Some(id(1))), Some(id(1)));

    let bare = reports(&[
        (1, at(5, 40, 0x40)),
        (2, at(5, 40, 0x40)),
        (3, at(5, 39, 0x39)),
    ]);
    let ranking = rank_reports(TERM, &voters(&[1, 2, 3]), &bare).unwrap();
    assert!(!ranking.takes_hand_off(id(2), Some(id(1))));
    assert_eq!(
        ranking.designee(id(2), Some(id(1))),
        Some(id(1)),
        "a bare tie continues the latest designee"
    );

    let ahead = reports(&[(1, handed), (2, at(5, 39, 0x39)), (3, at(5, 39, 0x39))]);
    let ranking = rank_reports(TERM, &voters(&[1, 2, 3]), &ahead).unwrap();
    assert!(!ranking.takes_hand_off(id(2), Some(id(1))));
    assert_eq!(ranking.designee(id(2), Some(id(1))), Some(id(1)));
    let leader_ahead = reports(&[
        (
            1,
            ControlFrontierPosition {
                handed_off: true,
                ..at(5, 39, 0x39)
            },
        ),
        (2, at(5, 40, 0x40)),
        (3, at(5, 39, 0x39)),
    ]);
    let ranking = rank_reports(TERM, &voters(&[1, 2, 3]), &leader_ahead).unwrap();
    assert_eq!(ranking.designee(id(2), Some(id(1))), Some(id(2)));
}
