//! The control-plane network: every Raft RPC as a RiffDB control RPC.
//!
//! The library's outbound RPCs are converted to [`ControlRpc`] values and sent
//! through the server's [`ControlPeerTransport`], which carries them as the
//! `riffdb.control.v1` messages over verified TLS. Pre-vote and leadership
//! transfer are carried like the rest: the library's defaults would grant
//! every pre-vote and report every transfer unreachable (WP-980 finding (d)).
//!
//! Every call runs inside the replication or election task that awaits it,
//! never inside the consensus core, and is bounded by the library's own RPC
//! deadline; dropping it abandons the request, and every failure is an error
//! the library retries or backs off from, so no outcome is left pending.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use openraft::RaftNetworkV2;
use openraft::error::{NetworkError, RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, TransferLeaderError,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::SnapshotOf;
use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlMemberV1, ControlNodeIdV1, ControlPeerHighWaterV1,
    decode_control_snapshot,
};

use super::shared::Shared;
use super::types::{
    ControlConfig, Vote, entry_to_record, log_id_from_record, log_id_to_record, vote_from_record,
    vote_to_record,
};
use crate::rpc::{
    ControlAppendRequest, ControlAppendResponse, ControlPeerTransport, ControlRollbackCheckRequest,
    ControlRpc, ControlRpcHeader, ControlRpcRefusal, ControlRpcReply, ControlRpcRequest,
    ControlSnapshotRequest, ControlTransferRequest, ControlTransferResponse, ControlTransportError,
    ControlVoteRequest, MAX_CONTROL_APPEND_ENTRIES,
};

/// Builds one [`PeerClient`] per target member.
pub(crate) struct PeerNetwork {
    pub(crate) me: ControlNodeIdV1,
    pub(crate) cluster_id: ControlClusterIdV1,
    pub(crate) transport: Arc<dyn ControlPeerTransport>,
    pub(crate) shared: Arc<Shared>,
}

/// Sends control RPCs to one member.
pub(crate) struct PeerClient {
    header: ControlRpcHeader,
    member: ControlMemberV1,
    transport: Arc<dyn ControlPeerTransport>,
    shared: Arc<Shared>,
}

impl RaftNetworkFactory<ControlConfig> for PeerNetwork {
    type Network = PeerClient;

    async fn new_client(&mut self, target: ControlNodeIdV1, node: &ControlMemberV1) -> PeerClient {
        PeerClient {
            header: ControlRpcHeader {
                cluster_id: self.cluster_id,
                sender: self.me,
                target,
                sender_rollback_counter: 0,
            },
            member: node.clone(),
            transport: Arc::clone(&self.transport),
            shared: Arc::clone(&self.shared),
        }
    }
}

fn unreachable_because(error: ControlTransportError) -> Unreachable<ControlConfig> {
    Unreachable::from_string(error.to_string())
}

fn rpc_error<E: std::error::Error>(error: ControlTransportError) -> RPCError<ControlConfig, E> {
    match error {
        // A slow peer is retried at once; the library's deadline bounds it.
        ControlTransportError::Timeout => {
            RPCError::Network(NetworkError::from_string(error.to_string()))
        }
        _ => RPCError::Unreachable(unreachable_because(error)),
    }
}

fn corrupt<E: std::error::Error>() -> RPCError<ControlConfig, E> {
    rpc_error(ControlTransportError::Corrupt)
}

impl PeerClient {
    async fn send(
        &self,
        body: ControlRpc,
        timeout: Duration,
    ) -> Result<ControlRpcReply, ControlTransportError> {
        // The target's leaf must name no other member this node records.
        let others = self.shared.other_identities(self.header.target);
        let mut header = self.header;
        let sent_counter = self.shared.rollback_counter();
        header.sender_rollback_counter = sent_counter;
        let call = self.transport.call(
            &self.member,
            &others,
            ControlRpcRequest { header, body },
            timeout,
        );
        // The transport bounds the call by `timeout` too; this bound holds
        // even if it does not.
        let outcome = match riffdb_commit::seam_ports::timeout(timeout, call).await {
            Ok(result) => result,
            Err(_) => Err(ControlTransportError::Timeout),
        };
        if matches!(
            outcome,
            Err(ControlTransportError::Refused(
                ControlRpcRefusal::MemberRolledBack
            ))
        ) {
            // Confirm via RollbackCheck against our CURRENT live counter and
            // vote term so a benign in-flight packet reorder during an
            // election never false-positives.
            let current_counter = self.shared.rollback_counter();
            let current_term = self.shared.durable_vote_term();
            let mut verify_header = self.header;
            verify_header.sender_rollback_counter = current_counter;
            let verify_call = self.transport.call(
                &self.member,
                &others,
                ControlRpcRequest {
                    header: verify_header,
                    body: ControlRpc::RollbackCheck(ControlRollbackCheckRequest {
                        local_counter: current_counter,
                        local_vote_term: current_term,
                        local_durable_epoch: 0,
                        local_durable_sequence: 0,
                    }),
                },
                timeout,
            );
            if let Ok(Ok(ControlRpcReply::RollbackCheck(reply))) =
                riffdb_commit::seam_ports::timeout(timeout, verify_call).await
                && (reply.member_removed
                    || reply.observed.is_some_and(|observed| {
                        observed.rollback_counter > self.shared.rollback_counter()
                            || observed.voted_term > self.shared.durable_vote_term()
                    }))
            {
                self.shared
                    .signal_member_rolled_back(reply.observed.unwrap_or_default());
            }
        }
        outcome
    }

    async fn vote_like(
        &self,
        pre_vote: bool,
        rpc: VoteRequest<ControlConfig>,
        option: &RPCOption,
    ) -> Result<VoteResponse<ControlConfig>, RPCError<ControlConfig>> {
        let request = ControlVoteRequest {
            vote: vote_to_record(&rpc.vote),
            last_log_id: rpc.last_log_id.as_ref().map(log_id_to_record),
            leadership_transfer_from: rpc.leadership_transfer_from.as_ref().map(vote_to_record),
        };
        let body = if pre_vote {
            ControlRpc::PreVote(request)
        } else {
            // A vote request may win a term above every term this node led:
            // admission closes for all of them before it is sent (decision
            // 5, annex 4.7). A pre-vote changes no term and needs no close.
            self.shared
                .close_admission_through(vote_to_record(&rpc.vote).term.saturating_sub(1));
            ControlRpc::Vote(request)
        };
        let reply = match self
            .send(body, option.hard_ttl())
            .await
            .map_err(rpc_error)?
        {
            ControlRpcReply::PreVote(reply) if pre_vote => reply,
            ControlRpcReply::Vote(reply) if !pre_vote => reply,
            _ => return Err(corrupt()),
        };
        // ADR-0387 Amendment 10 item 2: persist the peer's voted term from a
        // VoteReply BEFORE returning the vote to the consensus core so the
        // candidate records the peer's participation before winning the term.
        if !pre_vote && reply.vote.term > 0 {
            let updates = BTreeMap::from([(
                self.header.target,
                ControlPeerHighWaterV1 {
                    rollback_counter: 0,
                    voted_term: reply.vote.term,
                    acked_epoch: 0,
                    acked_sequence: 0,
                },
            )]);
            let advanced = self.shared.observe_peer_high_water(&updates);
            if !advanced.is_empty() {
                self.shared.persist_peer_high_water(advanced).await;
            }
        }
        Ok(VoteResponse::new(
            vote_from_record(reply.vote),
            reply.last_log_id.map(log_id_from_record),
            reply.granted,
        ))
    }
}

impl RaftNetworkV2<ControlConfig> for PeerClient {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<ControlConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<ControlConfig>, RPCError<ControlConfig>> {
        // `max_payload_entries` keeps every batch within the wire bound.
        if rpc.entries.len() > MAX_CONTROL_APPEND_ENTRIES {
            return Err(corrupt());
        }
        let entries = rpc
            .entries
            .iter()
            .map(entry_to_record)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| corrupt())?;
        // ADR-0387 Amendment 10 item 2: flush dirty in-memory ack high-water
        // marks at heartbeat/append cadence (zero data-hot-path fsyncs) and
        // piggyback the bounded table on Append.
        self.shared.flush_dirty_peer_high_water().await;
        let request = ControlAppendRequest {
            vote: vote_to_record(&rpc.vote),
            prev_log_id: rpc.prev_log_id.as_ref().map(log_id_to_record),
            entries,
            leader_commit: rpc.leader_commit.as_ref().map(log_id_to_record),
            peer_high_water: self.shared.all_peer_high_water(),
        };
        let reply = self
            .send(ControlRpc::Append(request), option.hard_ttl())
            .await
            .map_err(rpc_error)?;
        let ControlRpcReply::Append(reply) = reply else {
            return Err(corrupt());
        };
        Ok(match reply {
            ControlAppendResponse::Accepted(last) => Ok(last.map(log_id_from_record)),
            ControlAppendResponse::Conflict(log_id) => Err(AppendError::Conflict {
                log_id: log_id_from_record(log_id),
                hint: None,
            }),
            ControlAppendResponse::HigherVote(vote) => {
                Err(AppendError::HigherVote(vote_from_record(vote)))
            }
        })
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<ControlConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<ControlConfig>, RPCError<ControlConfig>> {
        self.vote_like(false, rpc, &option).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<ControlConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<ControlConfig>, RPCError<ControlConfig>> {
        self.vote_like(true, rpc, &option).await
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: SnapshotOf<ControlConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<ControlConfig>, StreamingError<ControlConfig>> {
        let unreachable = |error| StreamingError::Unreachable(unreachable_because(error));
        let decoded = decode_control_snapshot(snapshot.snapshot.get_ref())
            .map_err(|_| unreachable(ControlTransportError::Corrupt))?;
        self.shared.flush_dirty_peer_high_water().await;
        let request = ControlSnapshotRequest {
            vote: vote_to_record(&vote),
            snapshot: decoded,
            peer_high_water: self.shared.all_peer_high_water(),
        };
        let send = self.send(
            ControlRpc::InstallSnapshot(Box::new(request)),
            option.hard_ttl(),
        );
        let reply = match futures_util::future::select(Box::pin(cancel), Box::pin(send)).await {
            futures_util::future::Either::Left((closed, _)) => {
                return Err(StreamingError::Closed(closed));
            }
            futures_util::future::Either::Right((reply, _)) => reply.map_err(unreachable)?,
        };
        let ControlRpcReply::InstallSnapshot(vote) = reply else {
            return Err(unreachable(ControlTransportError::Corrupt));
        };
        Ok(SnapshotResponse::new(vote_from_record(vote)))
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<ControlConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<ControlConfig>, RPCError<ControlConfig>> {
        // The leader closes write and read admission at its term before it
        // sends a transfer (decision 5, annex 4.7).
        self.shared
            .close_admission_through(vote_to_record(req.from_leader()).term);
        let request = ControlTransferRequest {
            from_leader: vote_to_record(req.from_leader()),
            to: *req.to_node_id(),
            last_log_id: req.last_log_id().map(log_id_to_record),
        };
        let reply = self
            .send(ControlRpc::TransferLeader(request), option.hard_ttl())
            .await
            .map_err(rpc_error)?;
        let ControlRpcReply::TransferLeader(reply) = reply else {
            return Err(corrupt());
        };
        Ok(match reply {
            ControlTransferResponse::Accepted => Ok(()),
            ControlTransferResponse::VoteChanged { expected, actual } => {
                Err(TransferLeaderError::VoteChanged {
                    expected: vote_from_record(expected),
                    actual: vote_from_record(actual),
                })
            }
            ControlTransferResponse::LogNotFlushed { expected, actual } => {
                Err(TransferLeaderError::LogNotFlushed {
                    expected: expected.map(log_id_from_record),
                    actual: actual.map(log_id_from_record),
                })
            }
        })
    }
}
