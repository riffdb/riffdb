//! The control RPCs on the wire: the `riffdb.control.v1` messages of
//! `control_rpc_v1.proto`, one unary method each.
//!
//! Decoding is strict. A message over its method's bound, with a field or
//! oneof member outside the schema, with a value outside its closed set, or
//! whose bytes are not exactly the canonical encoding of the value it decodes
//! to, is refused. Log entries and snapshots are the closed control records;
//! they are checked by the control store codec, so no entry kind the store
//! would refuse crosses the wire.

mod bounds;

use std::collections::BTreeMap;

use prost::Message;
use riffdb_proto::control::v1 as wire;
use riffdb_storage_api::control_store::{
    CONTROL_RECORD_VERSION_V1, ControlClusterIdV1, ControlLogEntryV1, ControlLogIdV1,
    ControlNodeIdV1, ControlPeerHighWaterV1, ControlSnapshotV1, ControlVoteV1,
    MAX_CONTROL_MEMBERS_V1, decode_control_log_entry, decode_control_snapshot,
    encode_control_log_entry, encode_control_snapshot,
};

use crate::rpc::{
    ControlAppendRequest, ControlAppendResponse, ControlFrontierPosition, ControlFrontierReport,
    ControlPreparedCutoverRank, ControlRollbackCheckReply, ControlRollbackCheckRequest, ControlRpc,
    ControlRpcHeader, ControlRpcMethod, ControlRpcRefusal, ControlRpcReply, ControlRpcRequest,
    ControlSnapshotRequest, ControlTransferRequest, ControlTransferResponse, ControlTransportError,
    ControlVoteRequest, ControlVoteResponse, MAX_CONTROL_APPEND_ENTRIES,
};

/// The method that carries `body`.
#[must_use]
pub const fn method_of(body: &ControlRpc) -> ControlRpcMethod {
    match body {
        ControlRpc::Append(_) => ControlRpcMethod::Append,
        ControlRpc::Vote(_) => ControlRpcMethod::Vote,
        ControlRpc::PreVote(_) => ControlRpcMethod::PreVote,
        ControlRpc::InstallSnapshot(_) => ControlRpcMethod::InstallSnapshot,
        ControlRpc::TransferLeader(_) => ControlRpcMethod::TransferLeader,
        ControlRpc::FrontierReport { .. } => ControlRpcMethod::FrontierReport,
        ControlRpc::RollbackCheck(_) => ControlRpcMethod::RollbackCheck,
    }
}

/// A value that does not decode, or decodes to something outside its set.
struct Malformed;

type Decoded<T> = Result<T, Malformed>;

fn node(value: u64) -> Decoded<ControlNodeIdV1> {
    ControlNodeIdV1::new(value).ok_or(Malformed)
}

fn hash32(bytes: &[u8]) -> Decoded<[u8; 32]> {
    bytes.try_into().map_err(|_| Malformed)
}

fn required<T>(value: Option<T>) -> Decoded<T> {
    value.ok_or(Malformed)
}

fn log_id_to_wire(id: ControlLogIdV1) -> wire::ControlLogIdV1 {
    wire::ControlLogIdV1 {
        term: id.term,
        index: id.index,
    }
}

fn log_id_from_wire(id: wire::ControlLogIdV1) -> ControlLogIdV1 {
    ControlLogIdV1 {
        term: id.term,
        index: id.index,
    }
}

fn vote_to_wire(vote: ControlVoteV1) -> wire::ControlVoteV1 {
    wire::ControlVoteV1 {
        term: vote.term,
        node_id: vote.node_id.get(),
        committed: vote.committed,
    }
}

fn vote_from_wire(vote: wire::ControlVoteV1) -> Decoded<ControlVoteV1> {
    Ok(ControlVoteV1 {
        term: vote.term,
        node_id: node(vote.node_id)?,
        committed: vote.committed,
    })
}

/// A closed control record as its message: the store codec's encoding
/// without the version byte.
fn record_to_wire<M: Message + Default>(encoded: Option<Vec<u8>>) -> Decoded<M> {
    let encoded = encoded.ok_or(Malformed)?;
    match encoded.split_first() {
        Some((&CONTROL_RECORD_VERSION_V1, body)) => M::decode(body).map_err(|_| Malformed),
        _ => Err(Malformed),
    }
}

/// A record message checked by the store codec.
fn record_bytes<M: Message>(message: &M) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(message.encoded_len() + 1);
    bytes.push(CONTROL_RECORD_VERSION_V1);
    message.encode_raw(&mut bytes);
    bytes
}

fn entry_to_wire(entry: &ControlLogEntryV1) -> Decoded<wire::ControlLogEntryV1> {
    record_to_wire(encode_control_log_entry(entry).ok())
}

fn entry_from_wire(entry: &wire::ControlLogEntryV1) -> Decoded<ControlLogEntryV1> {
    decode_control_log_entry(&record_bytes(entry)).map_err(|_| Malformed)
}

fn snapshot_to_wire(snapshot: &ControlSnapshotV1) -> Decoded<wire::ControlSnapshotV1> {
    record_to_wire(encode_control_snapshot(snapshot).ok())
}

fn snapshot_from_wire(snapshot: &wire::ControlSnapshotV1) -> Decoded<ControlSnapshotV1> {
    decode_control_snapshot(&record_bytes(snapshot)).map_err(|_| Malformed)
}

fn peer_to_wire(header: ControlRpcHeader) -> wire::ControlPeerV1 {
    wire::ControlPeerV1 {
        cluster_id: header.cluster_id.as_bytes().to_vec(),
        sender_node_id: header.sender.get(),
        target_node_id: header.target.get(),
        sender_rollback_counter: header.sender_rollback_counter,
    }
}

fn peer_from_wire(peer: Option<wire::ControlPeerV1>) -> Decoded<ControlRpcHeader> {
    let peer = required(peer)?;
    let cluster: [u8; 16] = peer
        .cluster_id
        .as_slice()
        .try_into()
        .map_err(|_| Malformed)?;
    Ok(ControlRpcHeader {
        cluster_id: ControlClusterIdV1::new(cluster).ok_or(Malformed)?,
        sender: node(peer.sender_node_id)?,
        target: node(peer.target_node_id)?,
        sender_rollback_counter: peer.sender_rollback_counter,
    })
}

fn high_water_entry_to_wire(
    node_id: ControlNodeIdV1,
    mark: ControlPeerHighWaterV1,
) -> wire::ControlPeerHighWaterV1 {
    wire::ControlPeerHighWaterV1 {
        node_id: node_id.get(),
        rollback_counter: mark.rollback_counter,
        voted_term: mark.voted_term,
        acked_epoch: mark.acked_epoch,
        acked_sequence: mark.acked_sequence,
    }
}

fn high_water_map_to_wire(
    map: &BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
) -> Decoded<Vec<wire::ControlPeerHighWaterV1>> {
    if map.len() > MAX_CONTROL_MEMBERS_V1 {
        return Err(Malformed);
    }
    Ok(map
        .iter()
        .map(|(&node_id, &mark)| high_water_entry_to_wire(node_id, mark))
        .collect())
}

fn high_water_map_from_wire(
    entries: Vec<wire::ControlPeerHighWaterV1>,
) -> Decoded<BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>> {
    if entries.len() > MAX_CONTROL_MEMBERS_V1 {
        return Err(Malformed);
    }
    let mut map = BTreeMap::new();
    let mut prev: Option<ControlNodeIdV1> = None;
    for entry in entries {
        let node_id = node(entry.node_id)?;
        if prev.is_some_and(|previous| node_id <= previous) {
            return Err(Malformed);
        }
        prev = Some(node_id);
        map.insert(
            node_id,
            ControlPeerHighWaterV1 {
                rollback_counter: entry.rollback_counter,
                voted_term: entry.voted_term,
                acked_epoch: entry.acked_epoch,
                acked_sequence: entry.acked_sequence,
            },
        );
    }
    Ok(map)
}

const fn refusal_to_wire(refusal: ControlRpcRefusal) -> i32 {
    (match refusal {
        ControlRpcRefusal::AuthorizationDenied => wire::ControlRpcRefusalV1::AuthorizationDenied,
        ControlRpcRefusal::ForeignCluster => wire::ControlRpcRefusalV1::ForeignCluster,
        ControlRpcRefusal::NotMember => wire::ControlRpcRefusalV1::NotMember,
        ControlRpcRefusal::WrongTarget => wire::ControlRpcRefusalV1::WrongTarget,
        ControlRpcRefusal::Unavailable => wire::ControlRpcRefusalV1::Unavailable,
        ControlRpcRefusal::InvalidRequest => wire::ControlRpcRefusalV1::InvalidRequest,
        ControlRpcRefusal::Overloaded => wire::ControlRpcRefusalV1::Overloaded,
        ControlRpcRefusal::MemberRolledBack => wire::ControlRpcRefusalV1::MemberRolledBack,
    }) as i32
}

fn refusal_from_wire(value: i32) -> Decoded<ControlRpcRefusal> {
    Ok(
        match wire::ControlRpcRefusalV1::try_from(value).map_err(|_| Malformed)? {
            wire::ControlRpcRefusalV1::Unspecified => return Err(Malformed),
            wire::ControlRpcRefusalV1::AuthorizationDenied => {
                ControlRpcRefusal::AuthorizationDenied
            }
            wire::ControlRpcRefusalV1::ForeignCluster => ControlRpcRefusal::ForeignCluster,
            wire::ControlRpcRefusalV1::NotMember => ControlRpcRefusal::NotMember,
            wire::ControlRpcRefusalV1::WrongTarget => ControlRpcRefusal::WrongTarget,
            wire::ControlRpcRefusalV1::Unavailable => ControlRpcRefusal::Unavailable,
            wire::ControlRpcRefusalV1::InvalidRequest => ControlRpcRefusal::InvalidRequest,
            wire::ControlRpcRefusalV1::Overloaded => ControlRpcRefusal::Overloaded,
            wire::ControlRpcRefusalV1::MemberRolledBack => ControlRpcRefusal::MemberRolledBack,
        },
    )
}

fn vote_request_to_wire(
    header: ControlRpcHeader,
    request: &ControlVoteRequest,
) -> wire::ControlVoteRequestV1 {
    wire::ControlVoteRequestV1 {
        peer: Some(peer_to_wire(header)),
        vote: Some(vote_to_wire(request.vote)),
        last_log_id: request.last_log_id.map(log_id_to_wire),
        leadership_transfer_from: request.leadership_transfer_from.map(vote_to_wire),
    }
}

fn vote_request_from_wire(
    request: wire::ControlVoteRequestV1,
) -> Decoded<(ControlRpcHeader, ControlVoteRequest)> {
    Ok((
        peer_from_wire(request.peer)?,
        ControlVoteRequest {
            vote: vote_from_wire(required(request.vote)?)?,
            last_log_id: request.last_log_id.map(log_id_from_wire),
            leadership_transfer_from: request
                .leadership_transfer_from
                .map(vote_from_wire)
                .transpose()?,
        },
    ))
}

fn frontier_to_wire(report: &ControlFrontierReport) -> wire::ControlFrontierReportV1 {
    let position = &report.position;
    wire::ControlFrontierReportV1 {
        vote_term: report.vote_term,
        leadership_epoch: position.leadership_epoch,
        transaction_sequence: position.transaction_sequence,
        history_incarnation: position.history_incarnation,
        history_hash: position.history_hash.to_vec(),
        prepared_cutover: position.prepared_cutover.map(|rank| {
            wire::ControlPreparedCutoverRankV1 {
                attempt: rank.attempt,
                cutover_hash: rank.cutover_hash.to_vec(),
            }
        }),
        handed_off: position.handed_off,
    }
}

fn frontier_from_wire(report: wire::ControlFrontierReportV1) -> Decoded<ControlFrontierReport> {
    Ok(ControlFrontierReport {
        vote_term: report.vote_term,
        position: ControlFrontierPosition {
            leadership_epoch: report.leadership_epoch,
            transaction_sequence: report.transaction_sequence,
            history_incarnation: report.history_incarnation,
            history_hash: hash32(&report.history_hash)?,
            prepared_cutover: report
                .prepared_cutover
                .map(|rank| {
                    Ok(ControlPreparedCutoverRank {
                        attempt: rank.attempt,
                        cutover_hash: hash32(&rank.cutover_hash)?,
                    })
                })
                .transpose()?,
            handed_off: report.handed_off,
        },
    })
}

fn encode_request_body(request: &ControlRpcRequest) -> Decoded<Vec<u8>> {
    let header = request.header;
    let peer = Some(peer_to_wire(header));
    Ok(match &request.body {
        ControlRpc::Append(append) => {
            if append.entries.len() > MAX_CONTROL_APPEND_ENTRIES {
                return Err(Malformed);
            }
            wire::ControlAppendRequestV1 {
                peer,
                vote: Some(vote_to_wire(append.vote)),
                prev_log_id: append.prev_log_id.map(log_id_to_wire),
                entries: append
                    .entries
                    .iter()
                    .map(entry_to_wire)
                    .collect::<Decoded<Vec<_>>>()?,
                leader_commit: append.leader_commit.map(log_id_to_wire),
                peer_high_water: high_water_map_to_wire(&append.peer_high_water)?,
            }
            .encode_to_vec()
        }
        ControlRpc::Vote(vote) | ControlRpc::PreVote(vote) => {
            vote_request_to_wire(header, vote).encode_to_vec()
        }
        ControlRpc::InstallSnapshot(install) => wire::ControlInstallSnapshotRequestV1 {
            peer,
            vote: Some(vote_to_wire(install.vote)),
            snapshot: Some(snapshot_to_wire(&install.snapshot)?),
            peer_high_water: high_water_map_to_wire(&install.peer_high_water)?,
        }
        .encode_to_vec(),
        ControlRpc::TransferLeader(transfer) => wire::ControlTransferLeaderRequestV1 {
            peer,
            from_leader: Some(vote_to_wire(transfer.from_leader)),
            to_node_id: transfer.to.get(),
            last_log_id: transfer.last_log_id.map(log_id_to_wire),
        }
        .encode_to_vec(),
        ControlRpc::FrontierReport { term } => {
            wire::ControlFrontierReportRequestV1 { peer, term: *term }.encode_to_vec()
        }
        ControlRpc::RollbackCheck(check) => wire::ControlRollbackCheckRequestV1 {
            peer,
            local_counter: check.local_counter,
            local_vote_term: check.local_vote_term,
            local_durable_epoch: check.local_durable_epoch,
            local_durable_sequence: check.local_durable_sequence,
        }
        .encode_to_vec(),
    })
}

fn decode_request_body(method: ControlRpcMethod, bytes: &[u8]) -> Decoded<ControlRpcRequest> {
    let (header, body) = match method {
        ControlRpcMethod::Append => {
            let request = wire::ControlAppendRequestV1::decode(bytes).map_err(|_| Malformed)?;
            if request.entries.len() > MAX_CONTROL_APPEND_ENTRIES {
                return Err(Malformed);
            }
            (
                peer_from_wire(request.peer)?,
                ControlRpc::Append(ControlAppendRequest {
                    vote: vote_from_wire(required(request.vote)?)?,
                    prev_log_id: request.prev_log_id.map(log_id_from_wire),
                    entries: request
                        .entries
                        .iter()
                        .map(entry_from_wire)
                        .collect::<Decoded<Vec<_>>>()?,
                    leader_commit: request.leader_commit.map(log_id_from_wire),
                    peer_high_water: high_water_map_from_wire(request.peer_high_water)?,
                }),
            )
        }
        ControlRpcMethod::Vote | ControlRpcMethod::PreVote => {
            let request = wire::ControlVoteRequestV1::decode(bytes).map_err(|_| Malformed)?;
            let (header, vote) = vote_request_from_wire(request)?;
            let body = if method == ControlRpcMethod::Vote {
                ControlRpc::Vote(vote)
            } else {
                ControlRpc::PreVote(vote)
            };
            (header, body)
        }
        ControlRpcMethod::InstallSnapshot => {
            let request =
                wire::ControlInstallSnapshotRequestV1::decode(bytes).map_err(|_| Malformed)?;
            (
                peer_from_wire(request.peer)?,
                ControlRpc::InstallSnapshot(Box::new(ControlSnapshotRequest {
                    vote: vote_from_wire(required(request.vote)?)?,
                    snapshot: snapshot_from_wire(&required(request.snapshot)?)?,
                    peer_high_water: high_water_map_from_wire(request.peer_high_water)?,
                })),
            )
        }
        ControlRpcMethod::TransferLeader => {
            let request =
                wire::ControlTransferLeaderRequestV1::decode(bytes).map_err(|_| Malformed)?;
            (
                peer_from_wire(request.peer)?,
                ControlRpc::TransferLeader(ControlTransferRequest {
                    from_leader: vote_from_wire(required(request.from_leader)?)?,
                    to: node(request.to_node_id)?,
                    last_log_id: request.last_log_id.map(log_id_from_wire),
                }),
            )
        }
        ControlRpcMethod::FrontierReport => {
            let request =
                wire::ControlFrontierReportRequestV1::decode(bytes).map_err(|_| Malformed)?;
            (
                peer_from_wire(request.peer)?,
                ControlRpc::FrontierReport { term: request.term },
            )
        }
        ControlRpcMethod::RollbackCheck => {
            let request =
                wire::ControlRollbackCheckRequestV1::decode(bytes).map_err(|_| Malformed)?;
            (
                peer_from_wire(request.peer)?,
                ControlRpc::RollbackCheck(ControlRollbackCheckRequest {
                    local_counter: request.local_counter,
                    local_vote_term: request.local_vote_term,
                    local_durable_epoch: request.local_durable_epoch,
                    local_durable_sequence: request.local_durable_sequence,
                }),
            )
        }
    };
    Ok(ControlRpcRequest { header, body })
}

/// Encodes `request` for its method, refusing one over the method's bound.
pub fn encode_request(
    request: &ControlRpcRequest,
) -> Result<(ControlRpcMethod, Vec<u8>), ControlTransportError> {
    let method = method_of(&request.body);
    let bytes = encode_request_body(request).map_err(|_| ControlTransportError::Corrupt)?;
    if bytes.len() > method.max_request_bytes() {
        return Err(ControlTransportError::Corrupt);
    }
    Ok((method, bytes))
}

/// Decodes a request of `method`, refusing one over its byte or element
/// bounds or not in its canonical encoding.
pub fn decode_request(
    method: ControlRpcMethod,
    bytes: &[u8],
) -> Result<ControlRpcRequest, ControlRpcRefusal> {
    if bytes.len() > method.max_request_bytes() {
        return Err(ControlRpcRefusal::InvalidRequest);
    }
    // Element counts are bounded on the wire bytes, before any decoding.
    let counted = match method {
        ControlRpcMethod::Append => bounds::check_append(bytes),
        ControlRpcMethod::InstallSnapshot => bounds::check_snapshot(bytes),
        ControlRpcMethod::Vote
        | ControlRpcMethod::PreVote
        | ControlRpcMethod::TransferLeader
        | ControlRpcMethod::FrontierReport
        | ControlRpcMethod::RollbackCheck => Ok(()),
    };
    counted.map_err(|_| ControlRpcRefusal::InvalidRequest)?;
    let request =
        decode_request_body(method, bytes).map_err(|_| ControlRpcRefusal::InvalidRequest)?;
    match encode_request_body(&request) {
        Ok(canonical) if canonical == bytes => Ok(request),
        _ => Err(ControlRpcRefusal::InvalidRequest),
    }
}

fn vote_reply_to_wire(reply: &ControlVoteResponse) -> wire::ControlVoteReplyV1 {
    wire::ControlVoteReplyV1 {
        vote: Some(vote_to_wire(reply.vote)),
        vote_granted: reply.granted,
        last_log_id: reply.last_log_id.map(log_id_to_wire),
    }
}

fn vote_reply_from_wire(reply: wire::ControlVoteReplyV1) -> Decoded<ControlVoteResponse> {
    Ok(ControlVoteResponse {
        vote: vote_from_wire(required(reply.vote)?)?,
        granted: reply.vote_granted,
        last_log_id: reply.last_log_id.map(log_id_from_wire),
    })
}

/// Encodes the answer to a request of `method`. A reply of another method's
/// kind is encoded as an invalid-request refusal.
#[must_use]
pub fn encode_reply(
    method: ControlRpcMethod,
    reply: &Result<ControlRpcReply, ControlRpcRefusal>,
) -> Vec<u8> {
    use wire::control_append_response_v1::Result as Append;
    use wire::control_frontier_report_response_v1::Result as Frontier;
    use wire::control_install_snapshot_response_v1::Result as Snapshot;
    use wire::control_rollback_check_response_v1::Result as RollbackCheck;
    use wire::control_transfer_leader_response_v1::Result as Transfer;
    use wire::control_vote_response_v1::Result as Vote;

    // Used only when `reply` is a refusal or of another method's kind.
    let refused = refusal_to_wire(match reply {
        Err(refusal) => *refusal,
        Ok(_) => ControlRpcRefusal::InvalidRequest,
    });
    match method {
        ControlRpcMethod::Append => wire::ControlAppendResponseV1 {
            result: Some(match reply {
                Ok(ControlRpcReply::Append(ControlAppendResponse::Accepted(last))) => {
                    Append::Accepted(wire::ControlAppendAcceptedV1 {
                        last_log_id: last.map(log_id_to_wire),
                    })
                }
                Ok(ControlRpcReply::Append(ControlAppendResponse::Conflict(id))) => {
                    Append::Conflict(log_id_to_wire(*id))
                }
                Ok(ControlRpcReply::Append(ControlAppendResponse::HigherVote(vote))) => {
                    Append::HigherVote(vote_to_wire(*vote))
                }
                _ => Append::Refusal(refused),
            }),
        }
        .encode_to_vec(),
        ControlRpcMethod::Vote | ControlRpcMethod::PreVote => wire::ControlVoteResponseV1 {
            result: Some(match reply {
                Ok(ControlRpcReply::Vote(reply)) if method == ControlRpcMethod::Vote => {
                    Vote::Reply(vote_reply_to_wire(reply))
                }
                Ok(ControlRpcReply::PreVote(reply)) if method == ControlRpcMethod::PreVote => {
                    Vote::Reply(vote_reply_to_wire(reply))
                }
                _ => Vote::Refusal(refused),
            }),
        }
        .encode_to_vec(),
        ControlRpcMethod::InstallSnapshot => wire::ControlInstallSnapshotResponseV1 {
            result: Some(match reply {
                Ok(ControlRpcReply::InstallSnapshot(vote)) => Snapshot::Vote(vote_to_wire(*vote)),
                _ => Snapshot::Refusal(refused),
            }),
        }
        .encode_to_vec(),
        ControlRpcMethod::TransferLeader => wire::ControlTransferLeaderResponseV1 {
            result: Some(match reply {
                Ok(ControlRpcReply::TransferLeader(ControlTransferResponse::Accepted)) => {
                    Transfer::Accepted(wire::ControlTransferAcceptedV1 {})
                }
                Ok(ControlRpcReply::TransferLeader(ControlTransferResponse::VoteChanged {
                    expected,
                    actual,
                })) => Transfer::VoteChanged(wire::ControlTransferVoteChangedV1 {
                    expected: Some(vote_to_wire(*expected)),
                    actual: Some(vote_to_wire(*actual)),
                }),
                Ok(ControlRpcReply::TransferLeader(ControlTransferResponse::LogNotFlushed {
                    expected,
                    actual,
                })) => Transfer::LogNotFlushed(wire::ControlTransferLogNotFlushedV1 {
                    expected: expected.map(log_id_to_wire),
                    actual: actual.map(log_id_to_wire),
                }),
                _ => Transfer::Refusal(refused),
            }),
        }
        .encode_to_vec(),
        ControlRpcMethod::FrontierReport => wire::ControlFrontierReportResponseV1 {
            result: Some(match reply {
                Ok(ControlRpcReply::FrontierReport(report)) => {
                    Frontier::Report(frontier_to_wire(report))
                }
                _ => Frontier::Refusal(refused),
            }),
        }
        .encode_to_vec(),
        ControlRpcMethod::RollbackCheck => wire::ControlRollbackCheckResponseV1 {
            result: Some(match reply {
                Ok(ControlRpcReply::RollbackCheck(check)) => {
                    RollbackCheck::Reply(wire::ControlRollbackCheckReplyV1 {
                        observed: check.observed.map(|mark| wire::ControlPeerHighWaterV1 {
                            node_id: 0,
                            rollback_counter: mark.rollback_counter,
                            voted_term: mark.voted_term,
                            acked_epoch: mark.acked_epoch,
                            acked_sequence: mark.acked_sequence,
                        }),
                        member_removed: check.member_removed,
                    })
                }
                _ => RollbackCheck::Refusal(refused),
            }),
        }
        .encode_to_vec(),
    }
}

fn decode_reply_body(
    method: ControlRpcMethod,
    bytes: &[u8],
) -> Decoded<Result<ControlRpcReply, ControlRpcRefusal>> {
    use wire::control_append_response_v1::Result as Append;
    use wire::control_frontier_report_response_v1::Result as Frontier;
    use wire::control_install_snapshot_response_v1::Result as Snapshot;
    use wire::control_rollback_check_response_v1::Result as RollbackCheck;
    use wire::control_transfer_leader_response_v1::Result as Transfer;
    use wire::control_vote_response_v1::Result as Vote;

    let decode_err = |_| Malformed;
    Ok(Ok(match method {
        ControlRpcMethod::Append => {
            match required(
                wire::ControlAppendResponseV1::decode(bytes)
                    .map_err(decode_err)?
                    .result,
            )? {
                Append::Accepted(accepted) => ControlRpcReply::Append(
                    ControlAppendResponse::Accepted(accepted.last_log_id.map(log_id_from_wire)),
                ),
                Append::Conflict(id) => {
                    ControlRpcReply::Append(ControlAppendResponse::Conflict(log_id_from_wire(id)))
                }
                Append::HigherVote(vote) => ControlRpcReply::Append(
                    ControlAppendResponse::HigherVote(vote_from_wire(vote)?),
                ),
                Append::Refusal(refusal) => return Ok(Err(refusal_from_wire(refusal)?)),
            }
        }
        ControlRpcMethod::Vote | ControlRpcMethod::PreVote => {
            match required(
                wire::ControlVoteResponseV1::decode(bytes)
                    .map_err(decode_err)?
                    .result,
            )? {
                Vote::Reply(reply) => {
                    let reply = vote_reply_from_wire(reply)?;
                    if method == ControlRpcMethod::Vote {
                        ControlRpcReply::Vote(reply)
                    } else {
                        ControlRpcReply::PreVote(reply)
                    }
                }
                Vote::Refusal(refusal) => return Ok(Err(refusal_from_wire(refusal)?)),
            }
        }
        ControlRpcMethod::InstallSnapshot => {
            match required(
                wire::ControlInstallSnapshotResponseV1::decode(bytes)
                    .map_err(decode_err)?
                    .result,
            )? {
                Snapshot::Vote(vote) => ControlRpcReply::InstallSnapshot(vote_from_wire(vote)?),
                Snapshot::Refusal(refusal) => return Ok(Err(refusal_from_wire(refusal)?)),
            }
        }
        ControlRpcMethod::TransferLeader => {
            match required(
                wire::ControlTransferLeaderResponseV1::decode(bytes)
                    .map_err(decode_err)?
                    .result,
            )? {
                Transfer::Accepted(_) => {
                    ControlRpcReply::TransferLeader(ControlTransferResponse::Accepted)
                }
                Transfer::VoteChanged(changed) => {
                    ControlRpcReply::TransferLeader(ControlTransferResponse::VoteChanged {
                        expected: vote_from_wire(required(changed.expected)?)?,
                        actual: vote_from_wire(required(changed.actual)?)?,
                    })
                }
                Transfer::LogNotFlushed(pending) => {
                    ControlRpcReply::TransferLeader(ControlTransferResponse::LogNotFlushed {
                        expected: pending.expected.map(log_id_from_wire),
                        actual: pending.actual.map(log_id_from_wire),
                    })
                }
                Transfer::Refusal(refusal) => return Ok(Err(refusal_from_wire(refusal)?)),
            }
        }
        ControlRpcMethod::FrontierReport => {
            match required(
                wire::ControlFrontierReportResponseV1::decode(bytes)
                    .map_err(decode_err)?
                    .result,
            )? {
                Frontier::Report(report) => {
                    ControlRpcReply::FrontierReport(frontier_from_wire(report)?)
                }
                Frontier::Refusal(refusal) => return Ok(Err(refusal_from_wire(refusal)?)),
            }
        }
        ControlRpcMethod::RollbackCheck => {
            match required(
                wire::ControlRollbackCheckResponseV1::decode(bytes)
                    .map_err(decode_err)?
                    .result,
            )? {
                RollbackCheck::Reply(reply) => {
                    let observed = reply
                        .observed
                        .map(|mark| {
                            if mark.node_id != 0 {
                                return Err(Malformed);
                            }
                            Ok(ControlPeerHighWaterV1 {
                                rollback_counter: mark.rollback_counter,
                                voted_term: mark.voted_term,
                                acked_epoch: mark.acked_epoch,
                                acked_sequence: mark.acked_sequence,
                            })
                        })
                        .transpose()?;
                    ControlRpcReply::RollbackCheck(ControlRollbackCheckReply {
                        observed,
                        member_removed: reply.member_removed,
                    })
                }
                RollbackCheck::Refusal(refusal) => return Ok(Err(refusal_from_wire(refusal)?)),
            }
        }
    }))
}

/// Decodes the answer to a request of `method`. A refusal is
/// [`ControlTransportError::Refused`]; anything over the bound, outside the
/// schema or not canonical is [`ControlTransportError::Corrupt`].
pub fn decode_reply(
    method: ControlRpcMethod,
    bytes: &[u8],
) -> Result<ControlRpcReply, ControlTransportError> {
    if bytes.len() > method.max_response_bytes() {
        return Err(ControlTransportError::Corrupt);
    }
    let decoded = decode_reply_body(method, bytes).map_err(|_| ControlTransportError::Corrupt)?;
    if encode_reply(method, &decoded) != bytes {
        return Err(ControlTransportError::Corrupt);
    }
    decoded.map_err(ControlTransportError::Refused)
}
