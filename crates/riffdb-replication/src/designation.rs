//! Frontier ranking for designation (ADR-0387 decision 6, annex 4.2).
//!
//! Designation, the transfer choice and `cluster promote --target`'s designee
//! check use this one comparison (CPC-004). Reports rank by the (epoch,
//! sequence) of their last durable received frame; the prepared-cutover rank
//! orders only reports whose epoch, sequence and history hash are all equal;
//! a report off the latest designated lineage is never ahead of one on it;
//! and equal (epoch, sequence) pairs with different hashes, or equal attempts
//! with different cutover hashes, fail closed.
//!
//! Lineage is judged against the applied designation chain (annex 4.2), from
//! the single writer of each epoch: frames of epoch E come only from E's
//! designee and extend its anchor A. A report of epoch E or later is on the
//! latest lineage; one of A's epoch is a prefix of A's history at or below A's
//! sequence and a suffix the designee never held above it; one of an epoch
//! strictly between A's and E was written under a designation the latest one
//! did not build on. A report of an epoch below A's is judged the same way
//! against the designation of A's epoch, which wrote A's frames on its own
//! anchor, and so on down the chain. A report that needs a designation older
//! than the oldest retained one cannot be placed, so it is never chosen: when
//! no report is on the lineage the choice fails closed and the leader collects
//! again in a new term.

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
    /// No report is on the latest designated lineage.
    NoLineage,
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
    /// The node to designate: the `latest` designee when it is among the
    /// top, so a tie continues its incarnation (ADR-0402 decision 1); else
    /// `me` when it is among the top; else the lowest top node id, so every
    /// leader of one report set chooses alike.
    #[must_use]
    pub fn designee(
        &self,
        me: ControlNodeIdV1,
        latest: Option<ControlNodeIdV1>,
    ) -> Option<ControlNodeIdV1> {
        if let Some(latest) = latest.filter(|latest| self.top.contains(latest)) {
            Some(latest)
        } else if self.top.contains(&me) {
            Some(me)
        } else {
            self.top.first().copied()
        }
    }
}

/// The retained designation of `epoch`, if any.
fn link_of(chain: &[ControlDesignationLinkV1], epoch: u64) -> Option<&ControlDesignationLinkV1> {
    chain.iter().rev().find(|link| link.epoch.get() == epoch)
}

/// Where `position` stands against the epoch-ordered designation `chain`,
/// the latest last (annex 4.2). With no designation yet, every report is on
/// the lineage.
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
/// designation cannot be read is never discarded automatically.
#[must_use]
pub fn automatic_fork_permitted(
    chain: &[ControlDesignationLinkV1],
    head: &ControlFrontierPosition,
) -> bool {
    let Some(latest) = chain.last() else {
        return true;
    };
    if !automatic_failover(&latest.policy) {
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
        .all(|link| automatic_failover(&link.policy))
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
                return match head.transaction_sequence.cmp(&anchor.transaction_sequence) {
                    Ordering::Less => link_of(chain, anchor.leadership_epoch)
                        .is_some_and(|link| automatic_failover(&link.policy)),
                    Ordering::Equal => head.history_hash == anchor.history_hash,
                    Ordering::Greater => false,
                };
            }
            Ordering::Less => match link_of(chain, anchor.leadership_epoch) {
                Some(previous) if automatic_failover(&previous.policy) => current = previous,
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
/// 6c). Only reports read with a vote of `term` or later count, and every
/// configuration in `configurations` needs a majority of them.
pub fn rank_reports(
    term: u64,
    configurations: &[BTreeSet<ControlNodeIdV1>],
    reports: &BTreeMap<ControlNodeIdV1, ControlFrontierReport>,
    chain: &[ControlDesignationLinkV1],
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
    let on = sealed
        .iter()
        .filter(|(_, report)| report_lineage(&report.position, chain) == ControlReportLineage::On)
        .map(|(id, report)| (**id, report.position))
        .collect::<Vec<_>>();
    let best = on
        .iter()
        .map(|(_, position)| (position.leadership_epoch, position.transaction_sequence))
        .max()
        .ok_or(ControlRankingRefusal::NoLineage)?;
    let tied = on
        .into_iter()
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
