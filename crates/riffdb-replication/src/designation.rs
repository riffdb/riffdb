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
//! Lineage is judged against the latest applied designation, at epoch E with
//! anchor A, from the single writer of each epoch: frames of epoch E come only
//! from its designee and extend A; frames of A's epoch at or below A's
//! sequence are a prefix of A's history, and above it are a suffix the
//! designee never held; frames of an epoch strictly between A's and E were
//! written under a designation the latest one did not build on. A frame of an
//! epoch below A's cannot be placed on or off the lineage from the report
//! alone, so it is never chosen: when no report is on the lineage the choice
//! fails closed and the leader collects again in a new term.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use riffdb_storage_api::control_store::{ControlDesignationAnchorV1, ControlNodeIdV1};
use riffdb_types::LeadershipEpochV1;

use crate::rpc::{ControlFrontierPosition, ControlFrontierReport};

/// The latest applied designation a ranking judges lineage against.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlLatestDesignation {
    /// Its epoch, E.
    pub epoch: LeadershipEpochV1,
    /// Its designee's head when it was appended, A.
    pub anchor: ControlDesignationAnchorV1,
}

/// Where a report stands against the latest designated lineage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlReportLineage {
    /// It extends, or is a prefix of, the latest designation's anchor history.
    On,
    /// It holds frames the latest designation did not build on.
    Off,
    /// Its last frame is of an epoch below the anchor's; the report alone
    /// cannot place it.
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
}

impl ControlRanking {
    /// The node to designate: `me` when it is among the top, else the
    /// lowest top node id, so every leader of one report set chooses alike.
    #[must_use]
    pub fn designee(&self, me: ControlNodeIdV1) -> Option<ControlNodeIdV1> {
        if self.top.contains(&me) {
            Some(me)
        } else {
            self.top.first().copied()
        }
    }
}

/// Places `position` against `latest` (annex 4.2). With no designation yet,
/// every report is on the lineage.
#[must_use]
pub fn report_lineage(
    position: &ControlFrontierPosition,
    latest: Option<&ControlLatestDesignation>,
) -> ControlReportLineage {
    let Some(latest) = latest else {
        return ControlReportLineage::On;
    };
    let epoch = position.leadership_epoch;
    let anchor = &latest.anchor;
    if epoch >= latest.epoch.get() {
        return ControlReportLineage::On;
    }
    match epoch.cmp(&anchor.leadership_epoch) {
        Ordering::Greater => ControlReportLineage::Off,
        Ordering::Less => ControlReportLineage::Unproven,
        Ordering::Equal => match position
            .transaction_sequence
            .cmp(&anchor.transaction_sequence)
        {
            Ordering::Less => ControlReportLineage::On,
            Ordering::Equal if position.history_hash == anchor.history_hash => {
                ControlReportLineage::On
            }
            _ => ControlReportLineage::Off,
        },
    }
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
    latest: Option<&ControlLatestDesignation>,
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
        .filter(|(_, report)| report_lineage(&report.position, latest) == ControlReportLineage::On)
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
    Ok(ControlRanking { top })
}
