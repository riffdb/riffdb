//! The designation driver (ADR-0387 decisions 6 and 9, annex 4.2 and 4.8).
//!
//! Once per term it leads, a leader first applies its own log through the
//! term's first entry, then, without a designation of that term, collects
//! frontier reports, ranks them against the applied designation chain, and
//! either transfers leadership to a strictly better reporter and stops, or
//! drains its durably received frames and designates itself at its head. A
//! ranking that fails, or a drained head that is not the head this node
//! reported, hands leadership on so reports are collected again in a new
//! term. The latest designee may always be designated again (`Continue`, by
//! itself or through a transfer to it); designating any other node (`Fork`)
//! is automatic only when the replicated policy carries quorum mode with
//! automatic failover and every epoch the Fork can discard was designated so
//! (annex 4.8); otherwise the designation is left to an operator.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use openraft::ServerState;
use openraft::type_config::async_runtime::WatchReceiver as _;
use riffdb_storage_api::control_store::{
    ControlDesignationAnchorV1, ControlDesignationKindV1, ControlNodeIdV1, ControlRefusalV1,
    ControlReportDigestInputV1, control_reports_digest_v1,
};

use super::Binding;
use crate::control_plane::ControlDesignationAttempt as Attempt;
use crate::control_plane::{ControlDesignationRequest, ControlDesignee, ControlPlaneError};
use crate::designation::{
    ControlRankingRefusal, automatic_failover, automatic_fork_permitted,
    fork_discards_only_quorum_epochs, rank_reports,
};
use crate::membership::ControlPromotionRefusal;
use crate::rpc::{ControlFrontierPosition, ControlFrontierReport};

/// Designation attempts within one term while the new leader's lease is
/// being credited; together they wait at most L.
const DESIGNATE_TRIES: u32 = 16;

/// The digest input of one report, in the order
/// `control_reports_digest_v1` documents.
fn digest_input(report: &ControlFrontierReport) -> ControlReportDigestInputV1 {
    let position = &report.position;
    ControlReportDigestInputV1 {
        vote_term: report.vote_term,
        leadership_epoch: position.leadership_epoch,
        transaction_sequence: position.transaction_sequence,
        history_incarnation: position.history_incarnation,
        history_hash: position.history_hash,
        prepared_cutover: position
            .prepared_cutover
            .map(|rank| (rank.attempt, rank.cutover_hash)),
        handed_off: position.handed_off,
    }
}

fn anchor(position: &ControlFrontierPosition) -> ControlDesignationAnchorV1 {
    ControlDesignationAnchorV1 {
        leadership_epoch: position.leadership_epoch,
        transaction_sequence: position.transaction_sequence,
        history_incarnation: position.history_incarnation,
        history_hash: position.history_hash,
    }
}

impl Binding {
    /// Waits, at most L, until this leader has applied an entry of `term`:
    /// its blank first entry of the term, and so every entry before it
    /// (review D2). Applied control state read earlier can miss a designation
    /// or policy that an earlier leader committed.
    async fn applied_through_own_term(&self, term: u64) -> Result<(), ControlPlaneError> {
        let applied = || {
            self.shared
                .state()
                .last_applied
                .is_some_and(|id| id.term >= term)
        };
        let mut metrics = self.raft.metrics();
        let waited = riffdb_commit::seam_ports::timeout(self.lease_duration, async {
            while !applied() {
                if metrics.changed().await.is_err() {
                    return Err(ControlPlaneError::Stopped);
                }
                if metrics.borrow_watched().current_term != term {
                    return Err(ControlPlaneError::NotLeader);
                }
            }
            Ok(())
        })
        .await;
        waited.unwrap_or(Err(ControlPlaneError::ApplyBehind))
    }

    /// One designation attempt at the current term.
    pub(crate) async fn designate_once(&self, designee: &dyn ControlDesignee) -> Attempt {
        let Ok(metrics) = self.leader_metrics() else {
            return Attempt::Idle;
        };
        let term = metrics.current_term;
        match self.applied_through_own_term(term).await {
            Ok(()) => {}
            Err(ControlPlaneError::ApplyBehind) => return Attempt::Failed,
            Err(_) => return Attempt::Idle,
        }
        let state = self.shared.state();
        if state.designation_log_id.is_some_and(|id| id.term == term) {
            // This term's designation is applied. Its own `Continue` steps
            // the store, once; a restart or retry finds the step it already
            // wrote (ADR-0403 decisions 3 and 5).
            // Its own `Fork` promotes only with the reports this term ranked,
            // held in memory by the attempt that appended it; a node that no
            // longer holds them gives the term up (ADR-0405 decision 5).
            // A follower's `Continue`, a switchover target's (ADR-0387
            // Amendment 2 item 3), promotes with this term's reports, as a
            // `Fork` does.
            return match state.designation {
                Some(designation)
                    if designation.node_id == self.me
                        && designation.kind == ControlDesignationKindV1::Continue
                        && !designee.hosts_follower() =>
                {
                    self.step_continued(designee, term, designation).await
                }
                Some(designation) if designation.node_id == self.me => Attempt::Failed,
                _ => Attempt::Idle,
            };
        }
        let Some(policy) = state.policy else {
            return Attempt::Idle;
        };
        let chain = state.designation_chain;
        let latest = chain.last().map(|link| link.node_id);
        let Ok(ranking) = self.ranked(term, &metrics).await else {
            return Attempt::Failed;
        };
        // A tied latest designee is chosen and, when it is not this node,
        // reached by the one transfer ADR-0402 permits; it then chooses
        // itself, so the transfer chain still ends.
        let Some(chosen) = ranking.designee(self.me, latest) else {
            return Attempt::Failed;
        };
        let Some(head) = ranking.used.get(&chosen).map(|report| report.position) else {
            return Attempt::Failed;
        };
        // Designating the latest designee again continues its lineage under
        // any policy, unless it is a `Fork` designee that never reached its
        // epoch; a leader tying a latest designee that handed off continues
        // it (ADR-0387 Amendment 2 item 3); designating any other node forks
        // it (ADR-0387 decision 9, ADR-0405 decision 7).
        let continuing = ranking.takes_hand_off(self.me, latest)
            || continues(chain.last(), chosen, head.leadership_epoch);
        let automatic =
            continuing || (automatic_failover(&policy) && automatic_fork_permitted(&chain, &head));
        // A strictly better reporter is reached by decision 6(c)'s transfer
        // whatever the policy, so a designation left to an operator is left
        // on the node whose frontier ranks highest (ADR-0387 Amendment 3
        // item 4).
        if chosen != self.me {
            return match self.transfer_leadership(chosen).await {
                Ok(()) => Attempt::Transferred,
                Err(_) => Attempt::Failed,
            };
        }
        if !automatic {
            return Attempt::Operator;
        }
        let kind = if continuing {
            ControlDesignationKindV1::Continue
        } else {
            ControlDesignationKindV1::Fork
        };
        self.designate_ranked(
            designee,
            term,
            &ranking,
            head,
            kind,
            false,
            crate::ControlPromotionInitiator::ControlPlane,
        )
        .await
    }

    /// Collects frontier reports in `term` and ranks them over every voter
    /// configuration of `metrics` (decision 6b and 6c).
    async fn ranked(
        &self,
        term: u64,
        metrics: &openraft::RaftMetrics<super::types::ControlConfig>,
    ) -> Result<crate::designation::ControlRanking, Option<ControlRankingRefusal>> {
        let collected = self
            .collect_frontier_reports(self.lease_duration)
            .await
            .map_err(|_| None)?;
        let reports = collected
            .into_iter()
            .filter_map(|(id, report)| report.ok().map(|report| (id, report)))
            .collect();
        let configurations = metrics
            .membership_config
            .membership()
            .get_joint_config()
            .iter()
            .map(|config| config.iter().copied().collect::<BTreeSet<_>>())
            .collect::<Vec<_>>();
        rank_reports(term, &configurations, &reports).map_err(Some)
    }

    /// Drains this node and appends its designation of `kind` at its head in
    /// `term`, which must equal `head`, the head its ranked report stated,
    /// then promotes on a `Fork`, for `initiator`, or steps on a `Continue`.
    #[allow(clippy::too_many_arguments)]
    async fn designate_ranked(
        &self,
        designee: &dyn ControlDesignee,
        term: u64,
        ranking: &crate::designation::ControlRanking,
        head: ControlFrontierPosition,
        kind: ControlDesignationKindV1,
        accepted_loss: bool,
        initiator: crate::ControlPromotionInitiator,
    ) -> Attempt {
        let _promoting = self.begin_promotion();
        // The drain applies only frames this node already reported durable:
        // a head other than the reported one fails closed (decision 6a). The
        // designation is appended only after the drain returns (U11).
        let Some(drained) = designee.drain().await else {
            return Attempt::Failed;
        };
        let direct_match = drained.leadership_epoch == head.leadership_epoch
            && drained.transaction_sequence == head.transaction_sequence
            && drained.history_hash == head.history_hash;
        // ADR-0380 decision 14 (ADR-0387 annex 4.2): a designee whose ranked
        // report carried `prepared_cutover` at `P` commits `C` during `drain`,
        // advancing from `P` to `(P + 1, rank.cutover_hash)` before the
        // designation entry is appended (U11).
        let prepared_drain_match = head.prepared_cutover.is_some_and(|rank| {
            drained.leadership_epoch == head.leadership_epoch
                && drained.history_incarnation == head.history_incarnation
                && drained.transaction_sequence == head.transaction_sequence.saturating_add(1)
                && head.transaction_sequence.checked_add(1) == Some(drained.transaction_sequence)
                && drained.history_hash == rank.cutover_hash
                && drained.prepared_cutover.is_none()
        });
        if !direct_match && !prepared_drain_match {
            return Attempt::Failed;
        }
        // The digest covers exactly the reports the ranking read, in node-id
        // order (review D5); a `Fork` designee keeps them for its promotion.
        let used = ranking
            .used
            .iter()
            .map(|(id, report)| (*id, digest_input(report)))
            .collect::<BTreeMap<_, _>>();
        let digest = control_reports_digest_v1(&used);
        let request = ControlDesignationRequest {
            kind,
            anchor: anchor(&drained),
            reports_digest: digest,
            accepted_loss,
        };
        // A new leader's writes are refused until a heartbeat round has
        // credited its lease; retry within the term, bounded by L. The
        // designation is appended only in the term its reports were sealed
        // for: a moved term collects again (review D4).
        let step = self.lease_duration / DESIGNATE_TRIES;
        for _ in 0..DESIGNATE_TRIES {
            if self
                .leader_metrics()
                .map_or(true, |metrics| metrics.current_term != term)
            {
                return Attempt::Idle;
            }
            match self.designate_at(term, request).await {
                Ok(_) if kind == ControlDesignationKindV1::Fork || designee.hosts_follower() => {
                    return self
                        .promote_designated(designee, term, used, initiator)
                        .await;
                }
                Ok(_) => {
                    let Some(designation) = self.shared.state().designation else {
                        return Attempt::Failed;
                    };
                    return self.step_continued(designee, term, designation).await;
                }
                Err(ControlPlaneError::Refused(ControlRefusalV1::EpochMismatch)) => {
                    return Attempt::Idle;
                }
                Err(ControlPlaneError::NotLeader) => riffdb_commit::seam_ports::sleep(step).await,
                Err(_) => return Attempt::Failed,
            }
        }
        Attempt::Failed
    }

    /// `cluster promote --target` on this leader (ADR-0387 decision 12 and
    /// Amendment 3 items 2 to 4): the checks, each refusing with nothing
    /// written, then this node's designation of the target, or a transfer to
    /// a target that ranks highest and does not lead.
    pub(crate) async fn promote_operator(
        &self,
        designee: &dyn ControlDesignee,
        target: ControlNodeIdV1,
        accept_loss: bool,
        operator: crate::ControlPromotionInitiator,
    ) -> Result<(), ControlPromotionRefusal> {
        let metrics = self
            .leader_metrics()
            .map_err(|_| ControlPromotionRefusal::NotLeader)?;
        let term = metrics.current_term;
        match self.applied_through_own_term(term).await {
            Ok(()) => {}
            Err(ControlPlaneError::ApplyBehind) => {
                return Err(ControlPromotionRefusal::Unavailable);
            }
            Err(_) => return Err(ControlPromotionRefusal::NotLeader),
        }
        let designated_in_term =
            |state: &riffdb_storage_api::control_store::ControlStateMachineV1| {
                state.designation_log_id.is_some_and(|id| id.term == term)
            };
        let state = self.shared.state();
        if designated_in_term(&state) {
            return match state.designation {
                Some(designation) if designation.node_id == target => Ok(()),
                _ => Err(ControlPromotionRefusal::Designated),
            };
        }
        let chain = state.designation_chain;
        let latest = chain.last().map(|link| link.node_id);
        let ranking = self
            .ranked(term, &metrics)
            .await
            .map_err(|refusal| match refusal {
                Some(ControlRankingRefusal::NoQuorum) | None => ControlPromotionRefusal::NoMajority,
                Some(ControlRankingRefusal::Corrupt) => ControlPromotionRefusal::Unavailable,
            })?;
        if !ranking.top.contains(&target) {
            return Err(ControlPromotionRefusal::TargetNotFrontier);
        }
        let head = ranking
            .used
            .get(&target)
            .map(|report| report.position)
            .ok_or(ControlPromotionRefusal::TargetNotFrontier)?;
        // Item 3: loss is possible only when the Fork can discard an epoch
        // designated under local acknowledgement and the previous primary
        // did not report the target's frontier.
        let lossless = fork_discards_only_quorum_epochs(&chain, &head)
            || latest.is_some_and(|latest| ranking.top.contains(&latest));
        if !lossless && !accept_loss {
            return Err(ControlPromotionRefusal::LossNotAccepted);
        }
        if target != self.me {
            return match self.transfer_leadership(target).await {
                Ok(()) => Err(ControlPromotionRefusal::NotLeader),
                Err(_) => Err(ControlPromotionRefusal::Unavailable),
            };
        }
        let kind = if ranking.takes_hand_off(self.me, latest)
            || continues(chain.last(), target, head.leadership_epoch)
        {
            ControlDesignationKindV1::Continue
        } else {
            ControlDesignationKindV1::Fork
        };
        let attempt = self
            .designate_ranked(designee, term, &ranking, head, kind, !lossless, operator)
            .await;
        self.attempts.send_replace(Some((term, attempt)));
        match attempt {
            Attempt::Designated => Ok(()),
            // The driver may have designated this term first.
            Attempt::Idle => {
                let state = self.shared.state();
                match state.designation {
                    Some(designation)
                        if designated_in_term(&state) && designation.node_id == target =>
                    {
                        Ok(())
                    }
                    _ if designated_in_term(&state) => Err(ControlPromotionRefusal::Designated),
                    _ => Err(ControlPromotionRefusal::NotLeader),
                }
            }
            Attempt::Operator | Attempt::Transferred | Attempt::Failed => {
                Err(ControlPromotionRefusal::Unavailable)
            }
        }
    }

    /// Steps the store to this node's applied `Continue` designation of
    /// `term` (ADR-0403 decision 3). The coordinator refuses the step until
    /// a heartbeat round has credited the new leader's lease, so it is
    /// retried within the term, bounded by L; a step still refused then
    /// fails the term, which is handed on.
    async fn step_continued(
        &self,
        designee: &dyn ControlDesignee,
        term: u64,
        designation: riffdb_storage_api::control_store::ControlDesignatePrimaryV1,
    ) -> Attempt {
        let _promoting = self.begin_promotion();
        if designation.node_id != self.me {
            return Attempt::Failed;
        }
        let step = self.lease_duration / DESIGNATE_TRIES;
        for _ in 0..DESIGNATE_TRIES {
            if self
                .leader_metrics()
                .map_or(true, |metrics| metrics.current_term != term)
            {
                return Attempt::Idle;
            }
            if designee.step(self.cluster_id, designation).await {
                return Attempt::Designated;
            }
            riffdb_commit::seam_ports::sleep(step).await;
        }
        Attempt::Failed
    }

    /// Promotes this node on its own applied `Fork` of `term`, or the
    /// `Continue` a switchover hands a follower (ADR-0387 Amendment 2 item
    /// 3), with the reports that term's ranking used (ADR-0405 decision 5),
    /// for `initiator`, whom its attempt receipt names. A promotion that
    /// fails before its cutover gives the term up, and a later term
    /// designates this node again (decision 7).
    async fn promote_designated(
        &self,
        designee: &dyn ControlDesignee,
        term: u64,
        reports: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
        initiator: crate::ControlPromotionInitiator,
    ) -> Attempt {
        let _promoting = self.begin_promotion();
        let state = self.shared.state();
        let Some(designation) = state.designation.filter(|designation| {
            designation.node_id == self.me
                && (designation.kind == ControlDesignationKindV1::Fork || designee.hosts_follower())
                && state.designation_log_id.is_some_and(|id| id.term == term)
        }) else {
            return Attempt::Failed;
        };
        if designee
            .promote(self.cluster_id, designation, reports, initiator)
            .await
        {
            Attempt::Designated
        } else {
            Attempt::Failed
        }
    }

    /// Hands leadership on after a failed attempt, so reports are collected
    /// again under fresh votes in a new term (annex 4.2). A leader cannot
    /// start a term of its own; it transfers, with admission closed first
    /// (annex 4.7), to the next voter after it in id order, wrapping, among
    /// those that hold its whole log, so a dead or lagging voter is never
    /// the target. Returns false when there is none, and the leader retries
    /// in its own term.
    pub(crate) async fn hand_over(&self) -> bool {
        let Ok(metrics) = self.leader_metrics() else {
            return true;
        };
        let replicated = metrics.replication.clone().unwrap_or_default();
        // Only a voter that answered a frontier report in this term has a
        // serving generation (ADR-0393 Amendment 1 decision 6(b)).
        let reporters = self.reporters_in(metrics.current_term);
        let voters = metrics
            .membership_config
            .membership()
            .voter_ids()
            .filter(|voter| reporters.contains(voter))
            .filter(|voter| {
                replicated
                    .get(voter)
                    .and_then(|matched| matched.as_ref())
                    .map(|matched| matched.index)
                    == metrics.last_log_index
            })
            .collect::<BTreeSet<ControlNodeIdV1>>();
        let next = voters
            .iter()
            .find(|voter| **voter > self.me)
            .or_else(|| voters.iter().find(|voter| **voter != self.me))
            .copied();
        match next {
            Some(next) => {
                let _ = self.transfer_leadership(next).await;
                true
            }
            None => false,
        }
    }

    /// ADR-0393 Amendment 1 decision 6(d): a leader whose generation has not
    /// served for L transfers to the best-ranked voter that reports in its
    /// term, by (epoch, sequence); with none it keeps its term, and the
    /// driver asks again. It never starts a term itself. False when it is
    /// not due or found no reporter.
    pub(crate) async fn hand_over_unserved(&self) -> bool {
        let due = || {
            !self.is_promoting()
                && !self.is_offline_maintenance()
                && self
                    .unserved_for()
                    .is_some_and(|unserved| unserved >= self.lease_duration)
        };
        if !due() || self.leader_metrics().is_err() {
            return false;
        }
        let Ok(reports) = self.collect_frontier_reports(self.lease_duration).await else {
            return false;
        };
        if !due() {
            return false;
        }
        let best = reports
            .iter()
            .filter(|(voter, _)| **voter != self.me)
            .filter_map(|(voter, report)| report.as_ref().ok().map(|report| (*voter, report)))
            .max_by_key(|(voter, report)| {
                (
                    report.position.leadership_epoch,
                    report.position.transaction_sequence,
                    std::cmp::Reverse(*voter),
                )
            })
            .map(|(voter, _)| voter);
        match best {
            Some(voter) => self.transfer_leadership(voter).await.is_ok(),
            None => false,
        }
    }
}

/// Whether designating `chosen`, whose ranked report is at `head_epoch`,
/// continues the latest designation (ADR-0405 decision 7). The first
/// designation continues the store's lineage. A latest designee continues
/// only when its report is at its designation's epoch or that designation was
/// a `Continue`: a `Fork` designee still below its epoch never promoted, so it
/// is designated again by `Fork` at its drained head and promotes under it.
fn continues(
    latest: Option<&riffdb_storage_api::control_store::ControlDesignationLinkV1>,
    chosen: ControlNodeIdV1,
    head_epoch: u64,
) -> bool {
    latest.is_none_or(|link| {
        link.node_id == chosen
            && (link.kind == ControlDesignationKindV1::Continue || head_epoch >= link.epoch.get())
    })
}

/// Drives designation for as long as the binding runs. It holds the binding
/// only while it acts, so dropping the control plane still stops it.
pub(crate) async fn run(
    binding: Weak<Binding>,
    designee: Arc<dyn ControlDesignee>,
    me: ControlNodeIdV1,
    retry: Duration,
) {
    let Some(mut metrics) = binding.upgrade().map(|binding| binding.raft.metrics()) else {
        return;
    };
    let mut attempted = None;
    loop {
        let (leading, term) = {
            let current = metrics.borrow_watched();
            (
                current.state == ServerState::Leader && current.current_leader == Some(me),
                current.current_term,
            )
        };
        if leading
            && attempted == Some(term)
            && let Some(binding) = binding.upgrade()
        {
            binding.hand_over_unserved().await;
        }
        if leading && attempted != Some(term) {
            attempted = Some(term);
            let Some(binding) = binding.upgrade() else {
                return;
            };
            let attempt = binding.designate_once(designee.as_ref()).await;
            binding.attempts.send_replace(Some((term, attempt)));
            if attempt == Attempt::Failed {
                riffdb_commit::seam_ports::sleep(retry).await;
                if !binding.hand_over().await {
                    attempted = None;
                }
            }
        }
        // A timeout re-reads the metrics: an applied designation does not
        // always change them.
        if let Ok(Err(_)) = riffdb_commit::seam_ports::timeout(retry, metrics.changed()).await {
            return;
        }
    }
}

#[cfg(test)]
mod continuation_tests {
    // req: CPC-028
    use super::*;
    use riffdb_storage_api::control_store::{
        ControlAcknowledgementModeV1, ControlDesignationLinkV1, ControlReplicationPolicyV1,
    };
    use riffdb_types::LeadershipEpochV1;

    fn link(node: u64, epoch: u64, kind: ControlDesignationKindV1) -> ControlDesignationLinkV1 {
        ControlDesignationLinkV1 {
            node_id: ControlNodeIdV1::new(node).unwrap(),
            epoch: LeadershipEpochV1::new(epoch).unwrap(),
            kind,
            anchor: ControlDesignationAnchorV1 {
                leadership_epoch: epoch - 1,
                transaction_sequence: 9,
                history_incarnation: 2,
                history_hash: [9; 32],
            },
            policy: ControlReplicationPolicyV1 {
                mode: ControlAcknowledgementModeV1::Quorum,
                acknowledgement_count: 1,
                auto_failover: true,
            },
        }
    }

    /// ADR-0405 decision 7: a latest `Fork` designee whose report is still
    /// below its designation's epoch is designated again by `Fork`, so it
    /// promotes under the new designation; one that reached its epoch, or a
    /// latest `Continue` designee, continues; any other node forks.
    #[test]
    fn a_fork_designee_below_its_epoch_is_designated_again_by_fork() {
        use ControlDesignationKindV1::{Continue, Fork};
        let one = ControlNodeIdV1::new(1).unwrap();
        let two = ControlNodeIdV1::new(2).unwrap();
        assert!(continues(None, one, 3));
        assert!(
            !continues(Some(&link(1, 7, Fork)), one, 6),
            "never promoted"
        );
        assert!(continues(Some(&link(1, 7, Fork)), one, 7), "promoted at E");
        assert!(continues(Some(&link(1, 7, Continue)), one, 6));
        assert!(!continues(Some(&link(1, 7, Continue)), two, 7));
        assert!(!continues(Some(&link(1, 7, Fork)), two, 7));
    }
}
