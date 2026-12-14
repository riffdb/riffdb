//! Inbound control RPCs: identity binding, then the library's own handlers.
//!
//! Before anything reaches the consensus core a request must name this node's
//! cluster and this node, its sender must be a member the node's membership
//! records, the caller's verified certificate must name exactly that member's
//! recorded TLS identity, and the vote it carries must name that sender
//! (ADR-0393 decisions 3 to 5). A joining node binds against the initial
//! membership it was started with, and serves only appends and snapshot
//! installs from that membership's voters, until it first applies a
//! membership that records it; from then on it binds only against the applied
//! membership. A node with neither refuses every request as NOT_MEMBER; one
//! whose store records control state hears nobody, retryably, until the core
//! has published it. Inbound work is bounded by a fixed number of concurrent
//! requests; one over the bound is refused at once, never queued.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use openraft::ServerState;
use openraft::raft::{AppendEntriesRequest, AppendError, TransferLeaderError, VoteRequest};
use openraft::type_config::async_runtime::WatchReceiver as _;
use riffdb_storage_api::control_store::{
    ControlNodeIdV1, ControlPeerHighWaterV1, ControlVoteV1, MAX_CONTROL_MEMBERS_V1,
    encode_control_snapshot,
};
use tokio::sync::Semaphore;

use super::Binding;
use super::shared::BindingMembership;
use super::state_machine::snapshot_meta;
use super::types::{
    entry_from_record, log_id_from_record, log_id_to_record, vote_from_record, vote_to_record,
};
use crate::rpc::{
    ControlAppendResponse, ControlFrontierReport, ControlPeerIdentity, ControlRollbackCheckReply,
    ControlRpc, ControlRpcRefusal, ControlRpcReply, ControlRpcRequest, ControlTransferResponse,
    ControlVoteRequest, ControlVoteResponse, MAX_CONTROL_APPEND_ENTRIES,
};

/// Inbound control RPCs one node serves at once: every member may have a
/// replication stream, a heartbeat and one other request in flight.
pub(crate) const MAX_INBOUND_CONTROL_RPCS: usize = 4 * MAX_CONTROL_MEMBERS_V1;

pub(crate) fn inbound_capacity() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(MAX_INBOUND_CONTROL_RPCS))
}

/// What the receiver's membership says about the sender.
enum Sender {
    Voter,
    Learner,
}

/// Whether the node binds against its initial membership: only its voters'
/// appends and snapshot installs are served.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    Joining,
    Member,
}

/// A vote, pre-vote or transfer comes only from a recorded voter, and the vote
/// it carries names that voter.
fn voter_named(sender: &Sender, names_sender: bool) -> Result<(), ControlRpcRefusal> {
    match sender {
        Sender::Voter if names_sender => Ok(()),
        Sender::Voter => Err(ControlRpcRefusal::InvalidRequest),
        Sender::Learner => Err(ControlRpcRefusal::NotMember),
    }
}

impl Binding {
    fn classify(
        &self,
        sender: ControlNodeIdV1,
        peer: &dyn ControlPeerIdentity,
    ) -> Result<(Phase, Sender), ControlRpcRefusal> {
        let Some(binding) = self.shared.binding_membership() else {
            // A store that records control state hears nobody, retryably,
            // until its membership is loaded; a node with neither an applied
            // nor an initial membership hears nobody.
            return Err(if self.recorded {
                ControlRpcRefusal::Unavailable
            } else {
                ControlRpcRefusal::NotMember
            });
        };
        let (phase, membership) = match &binding {
            BindingMembership::Joining(membership) => (Phase::Joining, membership),
            BindingMembership::Applied(membership) => (Phase::Member, membership),
        };
        // The caller's certificate must name exactly the identity recorded
        // for the member it claims to be, and the library's subject-name
        // check must accept it for no other member's, a wildcard included; a
        // credential alone names no member.
        let Some(member) = membership.members().get(&sender) else {
            return Err(ControlRpcRefusal::NotMember);
        };
        let speaks_for_another = membership
            .members()
            .iter()
            .any(|(id, other)| *id != sender && peer.subject_name_accepts(&other.tls_identity));
        if !peer.is_valid_for(&member.tls_identity) || speaks_for_another {
            return Err(ControlRpcRefusal::NotMember);
        }
        let sender = if membership
            .configurations()
            .iter()
            .any(|voters| voters.contains(&sender))
        {
            Sender::Voter
        } else {
            Sender::Learner
        };
        // A joining node hears only its initial membership's voters.
        if phase == Phase::Joining && matches!(sender, Sender::Learner) {
            return Err(ControlRpcRefusal::NotMember);
        }
        Ok((phase, sender))
    }

    /// Serves one inbound control RPC after binding it to the recorded
    /// membership.
    pub(crate) async fn handle(
        &self,
        request: ControlRpcRequest,
        peer: &dyn ControlPeerIdentity,
    ) -> Result<ControlRpcReply, ControlRpcRefusal> {
        let _permit = Arc::clone(&self.inbound)
            .try_acquire_owned()
            .map_err(|_| ControlRpcRefusal::Overloaded)?;
        let header = request.header;
        if header.cluster_id != self.cluster_id {
            return Err(ControlRpcRefusal::ForeignCluster);
        }
        if header.target != self.me {
            return Err(ControlRpcRefusal::WrongTarget);
        }
        if header.sender == self.me {
            return Err(ControlRpcRefusal::InvalidRequest);
        }
        let (phase, sender) = self.classify(header.sender, peer)?;
        // ADR-0387 Amendment 10 item 2: a pre-participation RollbackCheck reads
        // this peer's highest observed high-water mark for `header.sender`
        // (flushing any dirty in-memory acks first) without altering Raft state.
        if let ControlRpc::RollbackCheck(_) = request.body {
            if phase == Phase::Joining {
                return Err(ControlRpcRefusal::NotMember);
            }
            self.shared.flush_dirty_peer_high_water().await;
            let observed = self.shared.peer_high_water_for(header.sender);
            return Ok(ControlRpcReply::RollbackCheck(ControlRollbackCheckReply {
                observed,
                member_removed: false,
            }));
        }
        // Until it applies a membership that records it, a joining node
        // serves only appends and snapshot installs.
        if phase == Phase::Joining
            && !matches!(
                request.body,
                ControlRpc::Append(_) | ControlRpc::InstallSnapshot(_)
            )
        {
            return Err(ControlRpcRefusal::NotMember);
        }
        // The vote a request carries names its sender: a leader's for
        // replication and transfer, a candidate's for a vote. Validate before
        // checking or recording high-water marks so a malformed/impostor
        // request can never poison peer_high_water.
        let names_sender = |vote: &ControlVoteV1| vote.node_id == header.sender;
        match &request.body {
            ControlRpc::Append(append) => {
                if matches!(sender, Sender::Learner)
                    || !names_sender(&append.vote)
                    || append.entries.len() > MAX_CONTROL_APPEND_ENTRIES
                {
                    return Err(ControlRpcRefusal::InvalidRequest);
                }
            }
            ControlRpc::Vote(vote) | ControlRpc::PreVote(vote) => {
                voter_named(&sender, names_sender(&vote.vote))?;
            }
            ControlRpc::InstallSnapshot(install) => {
                if matches!(sender, Sender::Learner) || !names_sender(&install.vote) {
                    return Err(ControlRpcRefusal::InvalidRequest);
                }
            }
            ControlRpc::TransferLeader(transfer) => {
                voter_named(&sender, names_sender(&transfer.from_leader))?;
            }
            ControlRpc::FrontierReport { .. } => {
                if !matches!(sender, Sender::Voter) {
                    return Err(ControlRpcRefusal::NotMember);
                }
            }
            ControlRpc::RollbackCheck(_) => unreachable!("handled above"),
        }
        // ADR-0387 Amendment 10 item 2: refuse any peer whose rollback counter
        // or persisted vote term regressed strictly below what this voter has
        // already observed for it.
        if phase == Phase::Member
            && let Some(observed) = self.shared.peer_high_water_for(header.sender)
        {
            let counter_regressed = observed.rollback_counter > 0
                && header.sender_rollback_counter > 0
                && header.sender_rollback_counter < observed.rollback_counter;
            let vote_term_regressed = match &request.body {
                ControlRpc::Vote(vote) => vote.vote.term < observed.voted_term,
                ControlRpc::Append(append) => append.vote.term < observed.voted_term,
                ControlRpc::InstallSnapshot(install) => install.vote.term < observed.voted_term,
                ControlRpc::TransferLeader(transfer) => {
                    transfer.from_leader.term < observed.voted_term
                }
                ControlRpc::PreVote(_)
                | ControlRpc::FrontierReport { .. }
                | ControlRpc::RollbackCheck(_) => false,
            };
            if counter_regressed || vote_term_regressed {
                return Err(ControlRpcRefusal::MemberRolledBack);
            }
        }
        // Record the sender's persisted vote term and rollback counter (and
        // piggybacked peer high-water marks on Append / InstallSnapshot).
        if phase == Phase::Member {
            let sender_term = match &request.body {
                ControlRpc::Vote(vote) => vote.vote.term,
                ControlRpc::Append(append) => append.vote.term,
                ControlRpc::InstallSnapshot(install) => install.vote.term,
                ControlRpc::TransferLeader(transfer) => transfer.from_leader.term,
                ControlRpc::PreVote(_)
                | ControlRpc::FrontierReport { .. }
                | ControlRpc::RollbackCheck(_) => 0,
            };
            let mut updates = BTreeMap::new();
            if header.sender_rollback_counter > 0 || sender_term > 0 {
                updates.insert(
                    header.sender,
                    ControlPeerHighWaterV1 {
                        rollback_counter: header.sender_rollback_counter,
                        voted_term: sender_term,
                        acked_epoch: 0,
                        acked_sequence: 0,
                    },
                );
            }
            let piggybacked = match &request.body {
                ControlRpc::Append(append) => Some(&append.peer_high_water),
                ControlRpc::InstallSnapshot(install) => Some(&install.peer_high_water),
                _ => None,
            };
            if let Some(piggybacked) = piggybacked {
                if let Some(&own_observed) = piggybacked.get(&self.me)
                    && (own_observed.rollback_counter > self.shared.rollback_counter()
                        || own_observed.voted_term > self.shared.durable_vote_term())
                {
                    self.shared.signal_member_rolled_back(own_observed);
                    return Err(ControlRpcRefusal::Unavailable);
                }
                for (&node_id, &mark) in piggybacked {
                    if node_id != self.me {
                        updates.entry(node_id).or_default().merge_from(mark);
                    }
                }
            }
            let advanced = self.shared.observe_peer_high_water(&updates);
            if !advanced.is_empty() {
                self.shared.schedule_peer_high_water_flush();
            }
        }
        match request.body {
            ControlRpc::RollbackCheck(_) => unreachable!("handled above"),
            ControlRpc::Append(append) => {
                if matches!(sender, Sender::Learner)
                    || !names_sender(&append.vote)
                    || append.entries.len() > MAX_CONTROL_APPEND_ENTRIES
                {
                    return Err(ControlRpcRefusal::InvalidRequest);
                }
                let entries = append
                    .entries
                    .iter()
                    .map(entry_from_record)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| ControlRpcRefusal::InvalidRequest)?;
                let result = self
                    .raft
                    .append_entries(AppendEntriesRequest {
                        vote: vote_from_record(append.vote),
                        prev_log_id: append.prev_log_id.map(log_id_from_record),
                        entries,
                        leader_commit: append.leader_commit.map(log_id_from_record),
                    })
                    .await
                    .map_err(|_| ControlRpcRefusal::Unavailable)?;
                Ok(ControlRpcReply::Append(match result {
                    Ok(last) => {
                        ControlAppendResponse::Accepted(last.as_ref().map(log_id_to_record))
                    }
                    Err(AppendError::Conflict { log_id, .. }) => {
                        ControlAppendResponse::Conflict(log_id_to_record(&log_id))
                    }
                    Err(AppendError::HigherVote(vote)) => {
                        ControlAppendResponse::HigherVote(vote_to_record(&vote))
                    }
                }))
            }
            ControlRpc::Vote(vote) => {
                voter_named(&sender, names_sender(&vote.vote))?;
                Ok(ControlRpcReply::Vote(self.vote(false, vote).await?))
            }
            ControlRpc::PreVote(vote) => {
                voter_named(&sender, names_sender(&vote.vote))?;
                Ok(ControlRpcReply::PreVote(self.vote(true, vote).await?))
            }
            ControlRpc::InstallSnapshot(install) => {
                if matches!(sender, Sender::Learner) || !names_sender(&install.vote) {
                    return Err(ControlRpcRefusal::InvalidRequest);
                }
                let bytes = encode_control_snapshot(&install.snapshot)
                    .map_err(|_| ControlRpcRefusal::InvalidRequest)?;
                let meta = snapshot_meta(&install.snapshot)
                    .map_err(|_| ControlRpcRefusal::InvalidRequest)?;
                let response = self
                    .raft
                    .install_full_snapshot(
                        vote_from_record(install.vote),
                        openraft::Snapshot {
                            meta,
                            snapshot: Cursor::new(bytes),
                        },
                    )
                    .await
                    .map_err(|_| ControlRpcRefusal::Unavailable)?;
                Ok(ControlRpcReply::InstallSnapshot(vote_to_record(
                    &response.vote,
                )))
            }
            ControlRpc::TransferLeader(transfer) => {
                voter_named(&sender, names_sender(&transfer.from_leader))?;
                // A node without a serving generation never takes leadership
                // (ADR-0393 Amendment 1 decisions 4 and 6(b)): the transfer is
                // the only path past its election switch.
                if !self.serving() {
                    return Err(ControlRpcRefusal::Unavailable);
                }
                let response = self
                    .raft
                    .handle_transfer_leader(openraft::raft::TransferLeaderRequest::new(
                        vote_from_record(transfer.from_leader),
                        transfer.to,
                        transfer.last_log_id.map(log_id_from_record),
                    ))
                    .await
                    .map_err(|_| ControlRpcRefusal::Unavailable)?;
                Ok(ControlRpcReply::TransferLeader(match response {
                    Ok(()) => ControlTransferResponse::Accepted,
                    Err(TransferLeaderError::VoteChanged { expected, actual }) => {
                        ControlTransferResponse::VoteChanged {
                            expected: vote_to_record(&expected),
                            actual: vote_to_record(&actual),
                        }
                    }
                    Err(TransferLeaderError::LogNotFlushed { expected, actual }) => {
                        ControlTransferResponse::LogNotFlushed {
                            expected: expected.as_ref().map(log_id_to_record),
                            actual: actual.as_ref().map(log_id_to_record),
                        }
                    }
                }))
            }
            ControlRpc::FrontierReport { .. } => {
                if !matches!(sender, Sender::Voter) {
                    return Err(ControlRpcRefusal::NotMember);
                }
                self.local_frontier_report()
                    .map(ControlRpcReply::FrontierReport)
                    .ok_or(ControlRpcRefusal::Unavailable)
            }
        }
    }

    async fn vote(
        &self,
        pre_vote: bool,
        request: ControlVoteRequest,
    ) -> Result<ControlVoteResponse, ControlRpcRefusal> {
        let mut vote = VoteRequest::new(
            vote_from_record(request.vote),
            request.last_log_id.map(log_id_from_record),
        );
        vote.leadership_transfer_from = request.leadership_transfer_from.map(vote_from_record);
        let response = if pre_vote {
            self.raft.pre_vote(vote).await
        } else {
            self.raft.vote(vote).await
        }
        .map_err(|_| ControlRpcRefusal::Unavailable)?;
        Ok(ControlVoteResponse {
            vote: vote_to_record(&response.vote),
            granted: response.vote_granted,
            last_log_id: response.last_log_id.as_ref().map(log_id_to_record),
        })
    }

    /// This node's own report: the term of its durable vote, read first, then
    /// its durable received frontier.
    pub(crate) fn local_frontier_report(&self) -> Option<ControlFrontierReport> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.running_state.is_err() || metrics.state == ServerState::Shutdown {
            return None;
        }
        // Only a serving generation has a frontier to report (ADR-0393
        // Amendment 1 decision 4).
        if !self.serving() {
            return None;
        }
        let vote_term = self.shared.durable_vote_term();
        let source = self.frontier_source()?;
        let position = source.frontier()?;
        Some(ControlFrontierReport {
            vote_term,
            position,
        })
    }
}
