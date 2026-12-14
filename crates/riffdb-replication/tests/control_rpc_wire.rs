//! ADR-0387 decisions 2, 6b and 8: the control RPC messages are RiffDB's own,
//! frozen by fixtures, bounded per method and decoded strictly. The frontier
//! report carries annex 4.2's optional prepared-cutover rank from its first
//! revision.

use std::collections::{BTreeMap, BTreeSet};

use riffdb_replication::rpc::{
    ControlAppendRequest, ControlAppendResponse, ControlFrontierPosition, ControlFrontierReport,
    ControlPreparedCutoverRank, ControlRollbackCheckReply, ControlRollbackCheckRequest, ControlRpc,
    ControlRpcHeader, ControlRpcMethod, ControlRpcRefusal, ControlRpcReply, ControlRpcRequest,
    ControlSnapshotRequest, ControlTransferRequest, ControlTransferResponse, ControlTransportError,
    ControlVoteRequest, ControlVoteResponse, MAX_CONTROL_APPEND_ENTRIES,
};
use riffdb_replication::wire::{decode_reply, decode_request, encode_reply, encode_request};
use riffdb_storage_api::control_store::{
    ControlAcknowledgementModeV1, ControlApplyOutcomeV1, ControlClusterIdV1, ControlClusterInitV1,
    ControlEntryPayloadV1, ControlLogEntryV1, ControlLogIdV1, ControlMemberV1, ControlMembershipV1,
    ControlNodeIdV1, ControlPeerHighWaterV1, ControlReplicationPolicyV1, ControlSnapshotV1,
    ControlStateMachineV1, ControlVoteV1, MAX_CONTROL_MEMBERS_V1,
};
use riffdb_types::DatabaseId;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/replication/control-rpc-v1.hex"
);

fn node(id: u64) -> ControlNodeIdV1 {
    ControlNodeIdV1::new(id).unwrap()
}

fn header() -> ControlRpcHeader {
    ControlRpcHeader {
        cluster_id: ControlClusterIdV1::new([0x22; 16]).unwrap(),
        sender: node(7001),
        target: node(7002),
        sender_rollback_counter: 0,
    }
}

fn log_id(term: u64, index: u64) -> ControlLogIdV1 {
    ControlLogIdV1 { term, index }
}

fn vote(term: u64, id: u64, committed: bool) -> ControlVoteV1 {
    ControlVoteV1 {
        term,
        node_id: node(id),
        committed,
    }
}

fn membership() -> ControlMembershipV1 {
    let member = |id: u64| ControlMemberV1 {
        endpoint: format!("https://node.example.com:{id}"),
        tls_identity: format!("spiffe://example.com/riffdb/{id}"),
        registration_hold: None,
    };
    ControlMembershipV1::new(
        vec![BTreeSet::from([node(7001), node(7002)])],
        BTreeMap::from([(node(7001), member(7001)), (node(7002), member(7002))]),
    )
    .unwrap()
}

fn entries() -> Vec<ControlLogEntryV1> {
    vec![
        ControlLogEntryV1 {
            log_id: log_id(0, 0),
            payload: ControlEntryPayloadV1::Membership(membership()),
        },
        ControlLogEntryV1 {
            log_id: log_id(0, 1),
            payload: ControlEntryPayloadV1::ClusterInit(ControlClusterInitV1 {
                database_id: DatabaseId::from_bytes([
                    0x01, 0x8f, 0, 0, 0, 0, 0x70, 1, 0x80, 2, 0, 0, 0, 0, 0, 1,
                ])
                .unwrap(),
                cluster_id: header().cluster_id,
                epoch_base: 7,
                policy: ControlReplicationPolicyV1 {
                    mode: ControlAcknowledgementModeV1::Local,
                    acknowledgement_count: 0,
                    auto_failover: false,
                },
            }),
        },
        ControlLogEntryV1 {
            log_id: log_id(2, 2),
            payload: ControlEntryPayloadV1::Blank,
        },
    ]
}

fn snapshot() -> ControlSnapshotV1 {
    let mut state = ControlStateMachineV1::default();
    for entry in entries() {
        assert_eq!(state.apply(&entry), Ok(ControlApplyOutcomeV1::Applied));
    }
    ControlSnapshotV1 {
        last_log_id: state.last_applied,
        snapshot_id: "control-2-2".to_owned(),
        state,
    }
}

fn frontier(rank: bool) -> ControlFrontierReport {
    ControlFrontierReport {
        vote_term: 3,
        position: ControlFrontierPosition {
            leadership_epoch: 9,
            transaction_sequence: 1_234,
            history_incarnation: 2,
            history_hash: [0x5e; 32],
            prepared_cutover: rank.then_some(ControlPreparedCutoverRank {
                attempt: 4,
                cutover_hash: [0xc4; 32],
            }),
            // ADR-0387 Amendment 2 item 2: the hand-off travels too.
            handed_off: rank,
        },
    }
}

fn vote_request(transfer: bool) -> ControlVoteRequest {
    ControlVoteRequest {
        vote: vote(3, 7001, false),
        last_log_id: Some(log_id(2, 2)),
        leadership_transfer_from: transfer.then_some(vote(2, 7003, true)),
    }
}

fn requests() -> Vec<(&'static str, ControlRpcRequest)> {
    let request = |body| ControlRpcRequest {
        header: header(),
        body,
    };
    vec![
        (
            "append",
            request(ControlRpc::Append(ControlAppendRequest {
                vote: vote(2, 7001, true),
                prev_log_id: None,
                entries: entries(),
                leader_commit: Some(log_id(0, 1)),
                peer_high_water: BTreeMap::new(),
            })),
        ),
        (
            "heartbeat",
            request(ControlRpc::Append(ControlAppendRequest {
                vote: vote(2, 7001, true),
                prev_log_id: Some(log_id(2, 2)),
                entries: Vec::new(),
                leader_commit: Some(log_id(2, 2)),
                peer_high_water: BTreeMap::new(),
            })),
        ),
        ("vote", request(ControlRpc::Vote(vote_request(false)))),
        (
            "vote-transfer",
            request(ControlRpc::Vote(vote_request(true))),
        ),
        (
            "pre-vote",
            request(ControlRpc::PreVote(vote_request(false))),
        ),
        (
            "install-snapshot",
            request(ControlRpc::InstallSnapshot(Box::new(
                ControlSnapshotRequest {
                    vote: vote(2, 7001, true),
                    snapshot: snapshot(),
                    peer_high_water: BTreeMap::new(),
                },
            ))),
        ),
        (
            "transfer-leader",
            request(ControlRpc::TransferLeader(ControlTransferRequest {
                from_leader: vote(2, 7001, true),
                to: node(7002),
                last_log_id: Some(log_id(2, 2)),
            })),
        ),
        (
            "frontier-request",
            request(ControlRpc::FrontierReport { term: 3 }),
        ),
        (
            "rollback-check",
            request(ControlRpc::RollbackCheck(ControlRollbackCheckRequest {
                local_counter: 42,
                local_vote_term: 3,
                local_durable_epoch: 9,
                local_durable_sequence: 1_234,
            })),
        ),
    ]
}

type Reply = Result<ControlRpcReply, ControlRpcRefusal>;

fn replies() -> Vec<(&'static str, ControlRpcMethod, Reply)> {
    let vote_reply = ControlVoteResponse {
        vote: vote(3, 7001, false),
        granted: true,
        last_log_id: Some(log_id(2, 2)),
    };
    vec![
        (
            "append-accepted",
            ControlRpcMethod::Append,
            Ok(ControlRpcReply::Append(ControlAppendResponse::Accepted(
                Some(log_id(2, 2)),
            ))),
        ),
        (
            "append-accepted-empty",
            ControlRpcMethod::Append,
            Ok(ControlRpcReply::Append(ControlAppendResponse::Accepted(
                None,
            ))),
        ),
        (
            "append-conflict",
            ControlRpcMethod::Append,
            Ok(ControlRpcReply::Append(ControlAppendResponse::Conflict(
                log_id(1, 5),
            ))),
        ),
        (
            "append-higher-vote",
            ControlRpcMethod::Append,
            Ok(ControlRpcReply::Append(ControlAppendResponse::HigherVote(
                vote(4, 7003, true),
            ))),
        ),
        (
            "vote-reply",
            ControlRpcMethod::Vote,
            Ok(ControlRpcReply::Vote(vote_reply)),
        ),
        (
            "pre-vote-refused",
            ControlRpcMethod::PreVote,
            Ok(ControlRpcReply::PreVote(ControlVoteResponse {
                granted: false,
                ..vote_reply
            })),
        ),
        (
            "install-snapshot-vote",
            ControlRpcMethod::InstallSnapshot,
            Ok(ControlRpcReply::InstallSnapshot(vote(2, 7001, true))),
        ),
        (
            "transfer-accepted",
            ControlRpcMethod::TransferLeader,
            Ok(ControlRpcReply::TransferLeader(
                ControlTransferResponse::Accepted,
            )),
        ),
        (
            "transfer-vote-changed",
            ControlRpcMethod::TransferLeader,
            Ok(ControlRpcReply::TransferLeader(
                ControlTransferResponse::VoteChanged {
                    expected: vote(2, 7001, true),
                    actual: vote(3, 7003, false),
                },
            )),
        ),
        (
            "transfer-log-not-flushed",
            ControlRpcMethod::TransferLeader,
            Ok(ControlRpcReply::TransferLeader(
                ControlTransferResponse::LogNotFlushed {
                    expected: Some(log_id(2, 2)),
                    actual: Some(log_id(2, 1)),
                },
            )),
        ),
        (
            "frontier-report",
            ControlRpcMethod::FrontierReport,
            Ok(ControlRpcReply::FrontierReport(frontier(false))),
        ),
        (
            "frontier-report-with-rank",
            ControlRpcMethod::FrontierReport,
            Ok(ControlRpcReply::FrontierReport(frontier(true))),
        ),
        (
            "refusal-authorization-denied",
            ControlRpcMethod::Vote,
            Err(ControlRpcRefusal::AuthorizationDenied),
        ),
        (
            "refusal-foreign-cluster",
            ControlRpcMethod::Append,
            Err(ControlRpcRefusal::ForeignCluster),
        ),
        (
            "refusal-not-member",
            ControlRpcMethod::FrontierReport,
            Err(ControlRpcRefusal::NotMember),
        ),
        (
            "refusal-wrong-target",
            ControlRpcMethod::TransferLeader,
            Err(ControlRpcRefusal::WrongTarget),
        ),
        (
            "refusal-unavailable",
            ControlRpcMethod::InstallSnapshot,
            Err(ControlRpcRefusal::Unavailable),
        ),
        (
            "refusal-invalid-request",
            ControlRpcMethod::PreVote,
            Err(ControlRpcRefusal::InvalidRequest),
        ),
        (
            "rollback-check-reply",
            ControlRpcMethod::RollbackCheck,
            Ok(ControlRpcReply::RollbackCheck(ControlRollbackCheckReply {
                member_removed: false,
                observed: Some(ControlPeerHighWaterV1 {
                    rollback_counter: 42,
                    voted_term: 3,
                    acked_epoch: 9,
                    acked_sequence: 1_234,
                }),
            })),
        ),
        (
            "refusal-overloaded",
            ControlRpcMethod::Append,
            Err(ControlRpcRefusal::Overloaded),
        ),
        (
            "refusal-member-rolled-back",
            ControlRpcMethod::Vote,
            Err(ControlRpcRefusal::MemberRolledBack),
        ),
    ]
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

fn vectors() -> String {
    let mut lines = Vec::new();
    for (name, request) in requests() {
        let (method, bytes) = encode_request(&request).unwrap();
        lines.push(format!("request-{name} {} {}", method.path(), hex(&bytes)));
    }
    for (name, method, reply) in replies() {
        lines.push(format!(
            "reply-{name} {} {}",
            method.path(),
            hex(&encode_reply(method, &reply))
        ));
    }
    let mut text = lines.join("\n");
    text.push('\n');
    text
}

/// Every control RPC message is frozen, and each frozen vector decodes back
/// to exactly its value; the frontier report is frozen with and without its
/// prepared-cutover rank.
#[test]
fn control_rpcs_match_their_frozen_fixtures() {
    let vectors = vectors();
    if let Some(output) = std::env::var_os("RIFFDB_CONTROL_RPC_VECTOR_OUTPUT") {
        std::fs::write(output, &vectors).unwrap();
        return;
    }
    let frozen = std::fs::read_to_string(FIXTURE).expect("frozen control RPC fixture");
    assert_eq!(frozen, vectors, "a frozen control RPC encoding changed");
    let mut lines = frozen.lines();
    for (name, request) in requests() {
        let line = lines.next().unwrap();
        let mut fields = line.split(' ');
        assert_eq!(fields.next(), Some(format!("request-{name}").as_str()));
        let method = ControlRpcMethod::from_path(fields.next().unwrap()).unwrap();
        let bytes = unhex(fields.next().unwrap());
        assert_eq!(decode_request(method, &bytes), Ok(request), "{name}");
    }
    for (name, method, reply) in replies() {
        let line = lines.next().unwrap();
        let mut fields = line.split(' ');
        assert_eq!(fields.next(), Some(format!("reply-{name}").as_str()));
        assert_eq!(
            ControlRpcMethod::from_path(fields.next().unwrap()),
            Some(method)
        );
        let bytes = unhex(fields.next().unwrap());
        assert_eq!(
            decode_reply(method, &bytes),
            reply.map_err(ControlTransportError::Refused),
            "{name}"
        );
    }
    assert!(lines.next().is_none(), "no unchecked frozen vector");
    assert!(
        frozen.contains("reply-frontier-report-with-rank")
            && frozen.contains("reply-frontier-report "),
        "the report is frozen with and without the rank"
    );
}

fn append_bytes() -> Vec<u8> {
    encode_request(&requests()[0].1).unwrap().1
}

/// A request outside its schema, not in its canonical encoding, outside a
/// closed set, or over its method's bound is refused before the binding.
#[test]
fn malformed_requests_are_refused() {
    let invalid = Err(ControlRpcRefusal::InvalidRequest);
    let append = append_bytes();
    assert!(decode_request(ControlRpcMethod::Append, &append).is_ok());

    // An unknown trailing field (field 15, varint 1).
    let mut unknown = append.clone();
    unknown.extend_from_slice(&[0x78, 0x01]);
    assert_eq!(decode_request(ControlRpcMethod::Append, &unknown), invalid);
    // The same request under another method.
    assert_eq!(decode_request(ControlRpcMethod::Vote, &append), invalid);
    // Truncated.
    assert_eq!(
        decode_request(ControlRpcMethod::Append, &append[..append.len() - 1]),
        invalid
    );
    // A field repeated out of order is not canonical: re-encode the header
    // after the entries.
    let (_, vote_bytes) = encode_request(&requests()[2].1).unwrap();
    let mut reordered = vote_bytes[2 + usize::from(vote_bytes[1])..].to_vec();
    reordered.extend_from_slice(&vote_bytes[..2 + usize::from(vote_bytes[1])]);
    assert_eq!(decode_request(ControlRpcMethod::Vote, &reordered), invalid);

    // A zero node id, a cluster id of the wrong length, no vote.
    let mut zero_target = requests()[7].1.clone();
    let (method, bytes) = encode_request(&zero_target).unwrap();
    assert!(decode_request(method, &bytes).is_ok());
    zero_target.header.target = node(1);
    let (_, with_one) = encode_request(&zero_target).unwrap();
    let position = with_one
        .windows(2)
        .position(|pair| pair == [0x18, 0x01])
        .unwrap();
    let mut zeroed = with_one.clone();
    zeroed[position + 1] = 0;
    assert_eq!(decode_request(method, &zeroed), invalid);
    let mut short_cluster = with_one.clone();
    // peer is field 1: tag, length, then cluster_id tag 0x0a and length 16.
    assert_eq!(short_cluster[2..4], [0x0a, 0x10]);
    short_cluster[3] = 0x0f;
    short_cluster.remove(4);
    short_cluster[1] -= 1;
    assert_eq!(decode_request(method, &short_cluster), invalid);

    // Over the bound: more entries than one append may carry.
    let mut many = requests()[1].1.clone();
    if let ControlRpc::Append(append) = &mut many.body {
        append.entries = (0..=MAX_CONTROL_APPEND_ENTRIES as u64)
            .map(|index| ControlLogEntryV1 {
                log_id: log_id(2, index + 3),
                payload: ControlEntryPayloadV1::Blank,
            })
            .collect();
    }
    assert_eq!(
        encode_request(&many),
        Err(ControlTransportError::Corrupt),
        "the sender never builds one"
    );
    // A small method's request over its 1 KiB bound.
    let oversized = vec![0_u8; ControlRpcMethod::Vote.max_request_bytes() + 1];
    assert_eq!(decode_request(ControlRpcMethod::Vote, &oversized), invalid);
}

/// A reply outside its schema, of another method's kind, with an unspecified
/// refusal or a hash of the wrong length is corrupt.
#[test]
fn malformed_replies_are_corrupt() {
    let corrupt = Err(ControlTransportError::Corrupt);
    // An unspecified refusal: oneof field 2 of the vote response, value 0.
    assert_eq!(decode_reply(ControlRpcMethod::Vote, &[0x10, 0x00]), corrupt);
    // No result at all.
    assert_eq!(decode_reply(ControlRpcMethod::Vote, &[]), corrupt);
    // A frontier report whose history hash is 31 bytes.
    let report = encode_reply(
        ControlRpcMethod::FrontierReport,
        &Ok(ControlRpcReply::FrontierReport(frontier(false))),
    );
    let at = report
        .windows(2)
        .position(|pair| pair == [0x2a, 0x20])
        .unwrap();
    let mut short = report.clone();
    short[at + 1] = 0x1f;
    short.remove(at + 2);
    short[1] -= 1;
    assert_eq!(
        decode_reply(ControlRpcMethod::FrontierReport, &short),
        corrupt
    );
    // A reply of another kind is encoded as a refusal, never as that kind.
    let crossed = encode_reply(
        ControlRpcMethod::Vote,
        &Ok(ControlRpcReply::InstallSnapshot(vote(1, 7001, true))),
    );
    assert_eq!(
        decode_reply(ControlRpcMethod::Vote, &crossed),
        Err(ControlTransportError::Refused(
            ControlRpcRefusal::InvalidRequest
        ))
    );
    // Over the response bound.
    let oversized = vec![0_u8; ControlRpcMethod::Append.max_response_bytes() + 1];
    assert_eq!(decode_reply(ControlRpcMethod::Append, &oversized), corrupt);
}

// req: REP-005
/// ADR-0387 Amendment 10: rollback counters, peer high-water marks,
/// `RollbackCheck`, and `MemberRolledBack` round-trip canonically and enforce
/// the peer high-water map bound.
#[test]
fn rollback_check_and_peer_high_water_wire_round_trip_and_bounds() {
    let mut header = header();
    header.sender_rollback_counter = 19;
    let peer_high_water = BTreeMap::from([(
        node(7002),
        ControlPeerHighWaterV1 {
            rollback_counter: 27,
            voted_term: 4,
            acked_epoch: 8,
            acked_sequence: 512,
        },
    )]);
    let append = ControlRpcRequest {
        header,
        body: ControlRpc::Append(ControlAppendRequest {
            vote: vote(4, 7001, true),
            prev_log_id: Some(log_id(2, 2)),
            entries: Vec::new(),
            leader_commit: Some(log_id(2, 2)),
            peer_high_water: peer_high_water.clone(),
        }),
    };
    let (method, bytes) = encode_request(&append).unwrap();
    assert_eq!(method, ControlRpcMethod::Append);
    assert_eq!(decode_request(method, &bytes).unwrap(), append);

    let snapshot_req = ControlRpcRequest {
        header,
        body: ControlRpc::InstallSnapshot(Box::new(ControlSnapshotRequest {
            vote: vote(4, 7001, true),
            snapshot: snapshot(),
            peer_high_water,
        })),
    };
    let (method, bytes) = encode_request(&snapshot_req).unwrap();
    assert_eq!(decode_request(method, &bytes).unwrap(), snapshot_req);

    // Over the peer_high_water bound: refused on encode.
    let mut too_many = BTreeMap::new();
    for id in 1..=(MAX_CONTROL_MEMBERS_V1 as u64 + 1) {
        too_many.insert(
            node(id),
            ControlPeerHighWaterV1 {
                rollback_counter: id,
                ..ControlPeerHighWaterV1::default()
            },
        );
    }
    let over_bound = ControlRpcRequest {
        header,
        body: ControlRpc::Append(ControlAppendRequest {
            vote: vote(4, 7001, true),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
            peer_high_water: too_many,
        }),
    };
    assert_eq!(
        encode_request(&over_bound),
        Err(ControlTransportError::Corrupt)
    );
}
