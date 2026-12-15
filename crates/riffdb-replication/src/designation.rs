//! Frontier ranking for designation (ADR-0387 decision 6, annex 4.2, as
//! amended by ADR-0408).
//!
//! Designation, the transfer choice and `cluster promote --target`'s designee
//! check use this one comparison (CPC-004). Reports rank by the (epoch,
//! sequence) of their last durable received frame, then by the
//! prepared-cutover rank only among reports whose epoch, sequence and history
//! hash are all equal. No lineage test reorders reports: one writer per epoch
//! and hash-chained frames make (epoch, sequence) name one history, as Raft's
//! election restriction does (ADR-0408 decision 1). Equal (epoch, sequence)
//! pairs with different hashes, or equal attempts with different cutover
//! hashes, fail closed.
//!
//! Lineage, judged against the applied designation chain, keeps its other
//! uses (ADR-0408 decision 3): the fork point and suffix truncation (annex
//! 4.6), re-attachment, and whether an automatic `Fork` discards only epochs
//! designated under quorum (annex 4.8). Frames of epoch E come only from E's
//! designee and extend its anchor A. A report of epoch E or later is on the
//! latest lineage; one of A's epoch is a prefix of A's history at or below A's
//! sequence and a suffix the designee never held above it; one of an epoch
//! strictly between A's and E was written under a designation the latest one
//! did not build on. A report of an epoch below A's is judged the same way
//! against the designation of A's epoch, and so on down the chain.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlDesignationLinkV1, ControlNodeIdV1,
    ControlReplicationPolicyV1, MAX_DESIGNATION_CHAIN_V1,
};

use crate::rpc::{ControlFrontierPosition, ControlFrontierReport};

/// Where a report stands against the latest designated lineage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlReportLineage {
    /// It extends, or is a prefix of, the latest designation's anchor history.
    On,
    /// It holds frames the latest designation did not build on.
    Off,
    /// Placing it needs a designation the retained chain does not hold.
    Unproven,
}

/// Why no designee could be chosen; every case fails closed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRankingRefusal {
    /// Some voter configuration lacks a majority of reports read with a vote
    /// of the collecting term or later.
    NoQuorum,
    /// Two reports at one (epoch, sequence) carry different history hashes,
    /// or two prepared ranks of one attempt carry different cutover hashes.
    Corrupt,
}

/// The outcome of ranking a sealed set of reports.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlRanking {
    /// Every node whose report ranks highest; they hold the same history.
    pub top: BTreeSet<ControlNodeIdV1>,
    /// Every report the ranking read, those sealed for the collecting term,
    /// in node-id order. A designation's reports digest covers exactly these.
    pub used: BTreeMap<ControlNodeIdV1, ControlFrontierReport>,
}

impl ControlRanking {
    /// The node to designate: `me` when [`Self::takes_hand_off`]; else the
    /// `latest` designee when it is among the top, so a tie continues its
    /// incarnation (ADR-0402 decision 1); else `me` when it is among the top;
    /// else the lowest top node id, so every leader of one report set
    /// chooses alike.
    #[must_use]
    pub fn designee(
        &self,
        me: ControlNodeIdV1,
        latest: Option<ControlNodeIdV1>,
    ) -> Option<ControlNodeIdV1> {
        if self.takes_hand_off(me, latest) {
            Some(me)
        } else if let Some(latest) = latest.filter(|latest| self.top.contains(latest)) {
            Some(latest)
        } else if self.top.contains(&me) {
            Some(me)
        } else {
            self.top.first().copied()
        }
    }
}

impl ControlRanking {
    /// ADR-0387 Amendment 2 item 3: whether `me`, the leader, ties the
    /// `latest` designee, another node, whose report in this term states its
    /// durable hand-off at that head. The leader then designates itself
    /// `Continue` there, whichever voter it is. Every other tie, and every
    /// case where one report is ahead, is unchanged.
    #[must_use]
    pub fn takes_hand_off(&self, me: ControlNodeIdV1, latest: Option<ControlNodeIdV1>) -> bool {
        latest.is_some_and(|latest| {
            latest != me
                && self.top.contains(&latest)
                && self.top.contains(&me)
                && self
                    .used
                    .get(&latest)
                    .is_some_and(|report| report.position.handed_off)
        })
    }
}

/// The retained designation of `epoch`, if any.
fn link_of(chain: &[ControlDesignationLinkV1], epoch: u64) -> Option<&ControlDesignationLinkV1> {
    chain.iter().rev().find(|link| link.epoch.get() == epoch)
}

/// Where `position` stands against the epoch-ordered designation `chain`,
/// the latest last (annex 4.6). With no designation yet, every report is on
/// the lineage. It never affects ranking (ADR-0408 decision 3).
#[must_use]
pub fn report_lineage(
    position: &ControlFrontierPosition,
    chain: &[ControlDesignationLinkV1],
) -> ControlReportLineage {
    let Some(latest) = chain.last() else {
        return ControlReportLineage::On;
    };
    let epoch = position.leadership_epoch;
    if epoch >= latest.epoch.get() {
        return ControlReportLineage::On;
    }
    let mut current = latest;
    // Each step moves to a strictly older designation, so the walk is
    // bounded by the chain.
    for _ in 0..chain.len() {
        let anchor = &current.anchor;
        if anchor.leadership_epoch >= current.epoch.get() {
            return ControlReportLineage::Unproven;
        }
        match epoch.cmp(&anchor.leadership_epoch) {
            Ordering::Greater => return ControlReportLineage::Off,
            Ordering::Equal => {
                return match position
                    .transaction_sequence
                    .cmp(&anchor.transaction_sequence)
                {
                    Ordering::Less => ControlReportLineage::On,
                    Ordering::Equal if position.history_hash == anchor.history_hash => {
                        ControlReportLineage::On
                    }
                    _ => ControlReportLineage::Off,
                };
            }
            Ordering::Less => match link_of(chain, anchor.leadership_epoch) {
                Some(previous) => current = previous,
                None => return ControlReportLineage::Unproven,
            },
        }
    }
    ControlReportLineage::Unproven
}

/// Whether `policy` permits an automatic `Fork` (decision 9): quorum mode
/// with automatic failover.
#[must_use]
pub fn automatic_failover(policy: &ControlReplicationPolicyV1) -> bool {
    policy.auto_failover && policy.mode == ControlAcknowledgementModeV1::Quorum
}

/// Whether an automatic `Fork` to a designee at `head` discards only epochs
/// designated under quorum with automatic failover (decision 9, annex 4.8).
///
/// The latest designation, and every retained designation whose epoch lies
/// between the head's and the latest anchor's, the anchor epoch's own
/// included, must carry such a policy. Every epoch with frames past the head
/// on the latest lineage must have its designation retained, and a head older
/// than the oldest link of a full chain fails closed: an epoch whose
/// designation cannot be read is never discarded automatically. A head beyond
/// a designation's anchor at the anchor's epoch, a deposed primary's, forks
/// at that anchor (ADR-0408). A head of an epoch the lineage did not build on
/// would need its own fork point found, so it is left to an operator.
#[must_use]
pub fn automatic_fork_permitted(
    chain: &[ControlDesignationLinkV1],
    head: &ControlFrontierPosition,
) -> bool {
    fork_discards_only(chain, head, automatic_failover)
}

/// Whether a `Fork` to a designee at `head` discards only epochs designated
/// under quorum acknowledgement, by annex 4.8's walk with the mode alone
/// (ADR-0387 Amendment 3 item 3): when it does not, an operator promotion
/// can lose a write acknowledged under local acknowledgement.
#[must_use]
pub fn fork_discards_only_quorum_epochs(
    chain: &[ControlDesignationLinkV1],
    head: &ControlFrontierPosition,
) -> bool {
    fork_discards_only(chain, head, |policy| {
        policy.mode == ControlAcknowledgementModeV1::Quorum
    })
}

/// Annex 4.8's walk: whether every epoch a `Fork` at `head` can discard was
/// designated under a policy `admits`.
fn fork_discards_only(
    chain: &[ControlDesignationLinkV1],
    head: &ControlFrontierPosition,
    admits: impl Fn(&ControlReplicationPolicyV1) -> bool,
) -> bool {
    let Some(latest) = chain.last() else {
        return true;
    };
    if !admits(&latest.policy) {
        return false;
    }
    let epoch = head.leadership_epoch;
    if epoch >= latest.epoch.get() {
        return true;
    }
    if chain.len() >= MAX_DESIGNATION_CHAIN_V1
        && chain
            .first()
            .is_none_or(|oldest| epoch < oldest.epoch.get())
    {
        return false;
    }
    let anchor_epoch = latest.anchor.leadership_epoch;
    if !chain
        .iter()
        .filter(|link| (epoch..=anchor_epoch).contains(&link.epoch.get()))
        .all(|link| admits(&link.policy))
    {
        return false;
    }
    // Walk the lineage down to the head: every epoch with frames past it
    // needs its designation retained and automatic.
    let mut current = latest;
    for _ in 0..chain.len() {
        let anchor = &current.anchor;
        if anchor.leadership_epoch >= current.epoch.get() {
            return false;
        }
        match epoch.cmp(&anchor.leadership_epoch) {
            Ordering::Greater => return false,
            Ordering::Equal => {
                // At or beyond the anchor, the head holds every frame of the
                // anchor's epoch the lineage holds, one writer per epoch: it
                // discards only `current`'s epoch and those above it, each
                // already checked. Below it, the anchor epoch's frames past
                // the head are discarded too.
                return match head.transaction_sequence.cmp(&anchor.transaction_sequence) {
                    Ordering::Less => link_of(chain, anchor.leadership_epoch)
                        .is_some_and(|link| admits(&link.policy)),
                    Ordering::Equal => head.history_hash == anchor.history_hash,
                    Ordering::Greater => true,
                };
            }
            Ordering::Less => match link_of(chain, anchor.leadership_epoch) {
                Some(previous) if admits(&previous.policy) => current = previous,
                _ => return false,
            },
        }
    }
    false
}

/// Whether `voters` holds a strict majority of `reporters`.
fn majority(voters: &BTreeSet<ControlNodeIdV1>, reporters: &BTreeSet<ControlNodeIdV1>) -> bool {
    voters.intersection(reporters).count() * 2 > voters.len()
}

/// Ranks the frontier reports a leader at `term` collected (decision 6b,
/// 6c, ADR-0408 decision 1). Only reports read with a vote of `term` or
/// later count, and every configuration in `configurations` needs a
/// majority of them. It takes no designation chain, so no lineage test
/// can reorder them.
pub fn rank_reports(
    term: u64,
    configurations: &[BTreeSet<ControlNodeIdV1>],
    reports: &BTreeMap<ControlNodeIdV1, ControlFrontierReport>,
) -> Result<ControlRanking, ControlRankingRefusal> {
    let sealed = reports
        .iter()
        .filter(|(_, report)| report.vote_term >= term)
        .collect::<BTreeMap<_, _>>();
    let reporters = sealed.keys().map(|id| **id).collect::<BTreeSet<_>>();
    if configurations.is_empty()
        || !configurations
            .iter()
            .all(|voters| majority(voters, &reporters))
    {
        return Err(ControlRankingRefusal::NoQuorum);
    }
    // Equal pairs with different hashes are corruption wherever they occur.
    let mut hashes = BTreeMap::new();
    for report in sealed.values() {
        let position = &report.position;
        let key = (position.leadership_epoch, position.transaction_sequence);
        if *hashes.entry(key).or_insert(position.history_hash) != position.history_hash {
            return Err(ControlRankingRefusal::Corrupt);
        }
    }
    let best_iter = sealed.values().map(|report| {
        (
            report.position.leadership_epoch,
            report.position.transaction_sequence,
        )
    });
    #[cfg(feature = "test-fixtures")]
    let best = if seam_neg_controls::inverted_ranking() {
        best_iter.min()
    } else {
        best_iter.max()
    };
    #[cfg(not(feature = "test-fixtures"))]
    let best = best_iter.max();
    let best = best.ok_or(ControlRankingRefusal::NoQuorum)?;
    let tied = sealed
        .iter()
        .map(|(id, report)| (**id, report.position))
        .filter(|(_, position)| (position.leadership_epoch, position.transaction_sequence) == best)
        .collect::<Vec<_>>();
    // The prepared-cutover rank orders only these equal reports.
    let mut attempts = BTreeMap::new();
    for (_, position) in &tied {
        if let Some(rank) = position.prepared_cutover
            && *attempts.entry(rank.attempt).or_insert(rank.cutover_hash) != rank.cutover_hash
        {
            return Err(ControlRankingRefusal::Corrupt);
        }
    }
    let rank = |position: &ControlFrontierPosition| position.prepared_cutover.map(|r| r.attempt);
    let highest = tied
        .iter()
        .map(|(_, position)| rank(position))
        .max()
        .flatten();
    let top = tied
        .iter()
        .filter(|(_, position)| rank(position) == highest)
        .map(|(id, _)| *id)
        .collect();
    let used = sealed
        .into_iter()
        .map(|(id, report)| (*id, *report))
        .collect();
    Ok(ControlRanking { top, used })
}

/// ADR-0423 decision 5 negative-control hook (`Ranking`). Absent from release builds.
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod seam_neg_controls {
    use std::sync::atomic::{AtomicBool, Ordering};

    static INVERTED_RANKING: AtomicBool = AtomicBool::new(false);

    /// Arms or disarms the `Ranking` negative control.
    pub fn set_inverted_ranking(armed: bool) {
        INVERTED_RANKING.store(armed, Ordering::SeqCst);
    }

    pub(super) fn inverted_ranking() -> bool {
        INVERTED_RANKING.load(Ordering::SeqCst)
    }
}
