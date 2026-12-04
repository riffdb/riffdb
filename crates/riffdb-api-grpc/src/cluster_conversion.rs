//! Wire conversion for the cluster operator surface (`ADR-0387` decision 12).
//!
//! `GetClusterStatus` and `ChangeCluster` are administration RPCs only: no
//! MCP tool and no application SDK call reaches them. No message names an
//! epoch, term, vote or designation.

use std::num::NonZeroU64;

use riffdb_proto::v1;
use riffdb_service::{
    ChangeClusterRequest, ClusterAcknowledgementMode, ClusterChange, ClusterPolicy, ClusterRefusal,
    ClusterResult, ClusterStatus, GetClusterStatusRequest,
};
use riffdb_types::RequestId;
use tonic::Status;

use crate::conversion::{invalid_request, request_id_from_bytes};

/// Parses one status request; it carries only its request identity.
pub fn get_cluster_status_request_from_proto(
    request: v1::GetClusterStatusRequest,
) -> Result<(RequestId, GetClusterStatusRequest), Status> {
    riffdb_proto::validate_public_message(&request).map_err(|_| invalid_request())?;
    let request_id = request_id_from_bytes(&request.request_id)?;
    Ok((request_id, GetClusterStatusRequest))
}

fn node(node_id: u64) -> Result<NonZeroU64, Status> {
    NonZeroU64::new(node_id).ok_or_else(invalid_request)
}

fn policy_from_proto(policy: &v1::ClusterPolicy) -> Result<ClusterPolicy, Status> {
    let mode = match v1::ClusterAcknowledgementMode::try_from(policy.mode) {
        Ok(v1::ClusterAcknowledgementMode::Local) => ClusterAcknowledgementMode::Local,
        Ok(v1::ClusterAcknowledgementMode::Quorum) => ClusterAcknowledgementMode::Quorum,
        Ok(v1::ClusterAcknowledgementMode::Unspecified) | Err(_) => {
            return Err(invalid_request());
        }
    };
    Ok(ClusterPolicy {
        mode,
        acknowledgement_count: policy.acknowledgement_count,
        auto_failover: policy.auto_failover,
    })
}

/// Parses one membership or policy change.
pub fn change_cluster_request_from_proto(
    request: v1::ChangeClusterRequest,
) -> Result<(RequestId, ChangeClusterRequest), Status> {
    use v1::change_cluster_request::Change;
    riffdb_proto::validate_public_message(&request).map_err(|_| invalid_request())?;
    let request_id = request_id_from_bytes(&request.request_id)?;
    let change = match request.change.ok_or_else(invalid_request)? {
        Change::AddLearner(learner) => ClusterChange::AddLearner {
            endpoint: learner.endpoint,
            tls_identity: learner.tls_identity,
        },
        Change::PromoteLearner(node_id) => ClusterChange::PromoteLearner(node(node_id)?),
        Change::RemoveMember(node_id) => ClusterChange::RemoveMember(node(node_id)?),
        Change::ReplaceVoter(replacement) => ClusterChange::ReplaceVoter {
            voter: node(replacement.voter_node_id)?,
            learner: node(replacement.learner_node_id)?,
        },
        Change::SetPolicy(policy) => ClusterChange::SetPolicy(policy_from_proto(&policy)?),
        Change::Initialize(initialization) => ClusterChange::Initialize(policy_from_proto(
            initialization.policy.as_ref().ok_or_else(invalid_request)?,
        )?),
        Change::Promote(promotion) => ClusterChange::Promote {
            target: node(promotion.target)?,
            accept_loss: promotion.accept_loss,
        },
        Change::RebootstrapMember(node_id) => ClusterChange::RebootstrapMember(node(node_id)?),
        // ADR-0387 Amendment 2: refused until the service carries the arm.
        Change::SwitchoverTo(_) => {
            return Err(invalid_request());
        }
    };
    let request = ChangeClusterRequest::new(change).map_err(|_| invalid_request())?;
    Ok((request_id, request))
}

fn policy_to_proto(policy: Option<ClusterPolicy>) -> v1::ClusterPolicy {
    let Some(policy) = policy else {
        // Before the first applied policy a cluster releases locally.
        return v1::ClusterPolicy {
            mode: v1::ClusterAcknowledgementMode::Local as i32,
            acknowledgement_count: 0,
            auto_failover: false,
        };
    };
    v1::ClusterPolicy {
        mode: match policy.mode {
            ClusterAcknowledgementMode::Local => v1::ClusterAcknowledgementMode::Local,
            ClusterAcknowledgementMode::Quorum => v1::ClusterAcknowledgementMode::Quorum,
        } as i32,
        acknowledgement_count: policy.acknowledgement_count,
        auto_failover: policy.auto_failover,
    }
}

fn status_to_proto(status: ClusterStatus) -> v1::ClusterStatus {
    v1::ClusterStatus {
        cluster_id: status.cluster_id.to_vec(),
        node_id: status.node_id.get(),
        members: status
            .members
            .into_iter()
            .map(|member| v1::ClusterMember {
                node_id: member.node_id.get(),
                endpoint: member.endpoint,
                tls_identity: member.tls_identity,
                registration_hold: member
                    .registration_hold
                    .map(|hold| hold.to_vec())
                    .unwrap_or_default(),
                voter: member.voter,
            })
            .collect(),
        membership_changing: status.membership_changing,
        designated_node_id: status.designated_node_id.map_or(0, NonZeroU64::get),
        policy: Some(policy_to_proto(status.policy)),
        database_id: status
            .lineage
            .map(|(database_id, _)| database_id.to_vec())
            .unwrap_or_default(),
        history_incarnation: status
            .lineage
            .map_or(0, |(_, incarnation)| incarnation.get()),
    }
}

fn refusal_to_proto(refusal: ClusterRefusal) -> i32 {
    use v1::ClusterRefusal as Wire;
    (match refusal {
        ClusterRefusal::NotConfigured => Wire::NotConfigured,
        ClusterRefusal::NotLeader => Wire::NotLeader,
        ClusterRefusal::InProgress => Wire::InProgress,
        ClusterRefusal::AlreadyMember => Wire::AlreadyMember,
        ClusterRefusal::InvalidRecord => Wire::InvalidRecord,
        ClusterRefusal::UnknownMember => Wire::UnknownMember,
        ClusterRefusal::NotLearner => Wire::NotLearner,
        ClusterRefusal::NotVoter => Wire::NotVoter,
        ClusterRefusal::LearnerBehind => Wire::LearnerBehind,
        ClusterRefusal::RemovesDesignatedPrimary => Wire::RemovesDesignatedPrimary,
        ClusterRefusal::AcknowledgementOutOfRange => Wire::AcknowledgementOutOfRange,
        ClusterRefusal::LimitExceeded => Wire::LimitExceeded,
        ClusterRefusal::CutoverUnsettled => Wire::CutoverUnsettled,
        ClusterRefusal::BarrierNotCovered => Wire::BarrierNotCovered,
        ClusterRefusal::InvalidPolicy => Wire::InvalidPolicy,
        ClusterRefusal::AlreadyInitialised => Wire::AlreadyInitialised,
        ClusterRefusal::Designated => Wire::Designated,
        ClusterRefusal::NoMajority => Wire::NoMajority,
        ClusterRefusal::TargetNotFrontier => Wire::TargetNotFrontier,
        ClusterRefusal::LossNotAccepted => Wire::LossNotAccepted,
    }) as i32
}

/// Converts a status answer into the wire response.
#[must_use]
pub fn get_cluster_status_result_to_proto(result: ClusterResult) -> v1::GetClusterStatusResponse {
    use v1::get_cluster_status_response::Result as Wire;
    v1::GetClusterStatusResponse {
        result: Some(match result {
            ClusterResult::Status(status) => Wire::Status(status_to_proto(status)),
            ClusterResult::Refused(refusal) => Wire::Refused(refusal_to_proto(refusal)),
        }),
    }
}

/// Converts a change's answer into the wire response.
#[must_use]
pub fn change_cluster_result_to_proto(result: ClusterResult) -> v1::ChangeClusterResponse {
    use v1::change_cluster_response::Result as Wire;
    v1::ChangeClusterResponse {
        result: Some(match result {
            ClusterResult::Status(status) => Wire::Changed(status_to_proto(status)),
            ClusterResult::Refused(refusal) => Wire::Refused(refusal_to_proto(refusal)),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_service::ClusterMember;

    // req: CPC-010
    #[test]
    fn every_answer_converts_to_a_valid_wire_response_and_no_epoch_is_accepted() {
        let status = ClusterStatus {
            cluster_id: [7; 16],
            node_id: NonZeroU64::new(1).unwrap(),
            members: vec![ClusterMember {
                node_id: NonZeroU64::new(1).unwrap(),
                endpoint: "https://node-1.example.com:7443".to_owned(),
                tls_identity: "node-1.example.com".to_owned(),
                registration_hold: Some([3; 16]),
                voter: true,
            }],
            membership_changing: false,
            designated_node_id: NonZeroU64::new(1),
            lineage: Some(([5; 16], NonZeroU64::new(2).unwrap())),
            policy: Some(ClusterPolicy {
                mode: ClusterAcknowledgementMode::Quorum,
                acknowledgement_count: 1,
                auto_failover: true,
            }),
        };
        riffdb_proto::validate_public_message(&get_cluster_status_result_to_proto(
            ClusterResult::Status(status.clone()),
        ))
        .expect("valid status");
        riffdb_proto::validate_public_message(&change_cluster_result_to_proto(
            ClusterResult::Refused(ClusterRefusal::BarrierNotCovered),
        ))
        .expect("valid refusal");
        // A member list out of node id order is malformed.
        let mut unordered = status_to_proto(status);
        unordered.members.push(unordered.members[0].clone());
        assert!(
            riffdb_proto::validate_public_message(&v1::GetClusterStatusResponse {
                result: Some(v1::get_cluster_status_response::Result::Status(unordered)),
            })
            .is_err()
        );
        // Node id 0 names no node.
        assert!(
            change_cluster_request_from_proto(v1::ChangeClusterRequest {
                request_id: vec![0; 16],
                change: Some(v1::change_cluster_request::Change::RemoveMember(0)),
            })
            .is_err()
        );
    }
}
