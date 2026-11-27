//! The designation driver (ADR-0387 decisions 6 and 9, annex 4.2).
//!
//! Once per term it leads, a leader without a designation of that term
//! collects frontier reports, ranks them, and either transfers leadership to
//! a strictly better reporter and stops, or drains its durably received
//! frames and designates itself at its head. A ranking that fails, or a
//! drained head that is not the head this node reported, re-collects in a
//! new term. It designates a node other than the latest designee (`Fork`)
//! only when the replicated policy and the latest designation both carry
//! quorum mode with automatic failover; the latest designee re-designates
//! itself (`Continue`) under any policy.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use openraft::ServerState;
use openraft::type_config::async_runtime::WatchReceiver as _;
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlDesignationAnchorV1, ControlDesignationKindV1,
    ControlNodeIdV1, ControlReplicationPolicyV1, ControlReportDigestInputV1,
    control_reports_digest_v1,
};

use super::Binding;
use crate::control_plane::{ControlDesignationRequest, ControlDesignee, ControlPlaneError};
use crate::designation::{ControlLatestDesignation, rank_reports};
use crate::rpc::{ControlFrontierPosition, ControlFrontierReport};

/// Designation attempts within one term while the new leader's lease is
/// being credited; together they wait at most L.
const DESIGNATE_TRIES: u32 = 16;

/// Whether `policy` permits an automatic `Fork` (decision 9).
fn automatic(policy: &ControlReplicationPolicyV1) -> bool {
    policy.auto_failover && policy.mode == ControlAcknowledgementModeV1::Quorum
}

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

/// What one attempt at a term ended in.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Attempt {
    /// This node is not the leader of the term, or the term already holds a
    /// designation.
    Idle,
    /// The policy leaves this designation to an operator.
    Operator,
    /// Designated this node.
    Designated,
    /// Transferred leadership to a strictly better reporter.
    Transferred,
    /// Nothing could be designated in this term.
    Failed,
}

impl Binding {
    /// One designation attempt at the current term.
    pub(crate) async fn designate_once(&self, designee: &dyn ControlDesignee) -> Attempt {
        let Ok(metrics) = self.leader_metrics() else {
            return Attempt::Idle;
        };
        let term = metrics.current_term;
        let state = self.shared.state();
        if state.designation_log_id.is_some_and(|id| id.term == term) {
            return Attempt::Idle;
        }
        let Some(policy) = state.policy else {
            return Attempt::Idle;
        };
        let latest = state.designation;
        let continuing = latest.is_none_or(|latest| latest.node_id == self.me);
        let may_fork = automatic(&policy) && latest.is_none_or(|latest| automatic(&latest.policy));
        if !continuing && !may_fork {
            return Attempt::Operator;
        }
        let Ok(collected) = self.collect_frontier_reports(self.lease_duration).await else {
            return Attempt::Failed;
        };
        let reports = collected
            .into_iter()
            .filter_map(|(id, report)| report.ok().map(|report| (id, report)))
            .collect::<BTreeMap<_, _>>();
        let configurations = metrics
            .membership_config
            .membership()
            .get_joint_config()
            .iter()
            .map(|config| config.iter().copied().collect::<BTreeSet<_>>())
            .collect::<Vec<_>>();
        let lineage = latest.map(|latest| ControlLatestDesignation {
            epoch: latest.epoch,
            anchor: latest.anchor,
        });
        let Ok(ranking) = rank_reports(term, &configurations, &reports, lineage.as_ref()) else {
            return Attempt::Failed;
        };
        let Some(chosen) = ranking.designee(self.me) else {
            return Attempt::Failed;
        };
        if chosen != self.me {
            if !may_fork {
                return Attempt::Operator;
            }
            return match self.transfer_leadership(chosen).await {
                Ok(()) => Attempt::Transferred,
                Err(_) => Attempt::Failed,
            };
        }
        let kind = if continuing {
            ControlDesignationKindV1::Continue
        } else {
            ControlDesignationKindV1::Fork
        };
        // The drain applies only frames this node already reported durable:
        // a head other than the reported one fails closed (decision 6a).
        let Some(reported) = reports.get(&self.me).map(|report| report.position) else {
            return Attempt::Failed;
        };
        let Some(head) = designee.drain().await else {
            return Attempt::Failed;
        };
        if head.leadership_epoch != reported.leadership_epoch
            || head.transaction_sequence != reported.transaction_sequence
            || head.history_hash != reported.history_hash
        {
            return Attempt::Failed;
        }
        let digest = control_reports_digest_v1(
            &reports
                .iter()
                .map(|(id, report)| (*id, digest_input(report)))
                .collect(),
        );
        let request = ControlDesignationRequest {
            kind,
            anchor: anchor(&head),
            reports_digest: digest,
            accepted_loss: false,
        };
        // A new leader's writes are refused until a heartbeat round has
        // credited its lease; retry within the term, bounded by L.
        let step = self.lease_duration / DESIGNATE_TRIES;
        for _ in 0..DESIGNATE_TRIES {
            match self.designate(request).await {
                Ok(_) => return Attempt::Designated,
                Err(ControlPlaneError::NotLeader)
                    if self
                        .leader_metrics()
                        .is_ok_and(|metrics| metrics.current_term == term) =>
                {
                    tokio::time::sleep(step).await;
                }
                Err(_) => return Attempt::Failed,
            }
        }
        Attempt::Failed
    }

    /// Starts a new term after a failed attempt, so reports are collected
    /// again under fresh votes (annex 4.2). Admission closes before the vote
    /// request is sent.
    pub(crate) async fn campaign(&self) {
        let _ = self.raft.trigger().elect(false).await;
    }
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
        if leading && attempted != Some(term) {
            attempted = Some(term);
            let Some(binding) = binding.upgrade() else {
                return;
            };
            if binding.designate_once(designee.as_ref()).await == Attempt::Failed {
                tokio::time::sleep(retry).await;
                binding.campaign().await;
            }
        }
        // A timeout re-reads the metrics: an applied designation does not
        // always change them.
        if let Ok(Err(_)) = tokio::time::timeout(retry, metrics.changed()).await {
            return;
        }
    }
}
