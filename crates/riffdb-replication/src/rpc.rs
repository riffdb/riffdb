//! The control-plane RPCs in RiffDB types (ADR-0387 decisions 2, 6b and 8).
//!
//! These values are what the binding sends and receives; the transport
//! carries them as the `riffdb.control.v1` messages of
//! `control_rpc_v1.proto` (see [`crate::wire`]). Nothing here names a
//! consensus-library type.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use riffdb_storage_api::control_store::{
    ControlClusterIdV1, ControlLogEntryV1, ControlLogIdV1, ControlMemberV1, ControlNodeIdV1,
    ControlPeerHighWaterV1, ControlSnapshotV1, ControlVoteV1,
};

pub use riffdb_proto::control::{
    ControlRpcMethodV1 as ControlRpcMethod,
    MAX_CONTROL_APPEND_ENTRIES_V1 as MAX_CONTROL_APPEND_ENTRIES,
};

// The wire bound on one record is the store's.
const _: () = assert!(
    riffdb_proto::control::MAX_CONTROL_RPC_RECORD_BYTES_V1
        == riffdb_storage_api::control_store::MAX_CONTROL_RECORD_BYTES_V1
);

/// The cluster and the two members one control RPC names (decision 11: the
/// cluster id is checked on every control RPC).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlRpcHeader {
    /// The cluster of the sender's control store.
    pub cluster_id: ControlClusterIdV1,
    /// The sending member.
    pub sender: ControlNodeIdV1,
    /// The member the request is addressed to.
    pub target: ControlNodeIdV1,
    /// The sender's monotonic control-store rollback counter (ADR-0387
    /// Amendment 10; `0` when omitted).
    pub sender_rollback_counter: u64,
}

/// Log replication and heartbeat from the leader.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlAppendRequest {
    /// The leader's vote.
    pub vote: ControlVoteV1,
    /// The entry immediately before `entries`.
    pub prev_log_id: Option<ControlLogIdV1>,
    /// At most [`MAX_CONTROL_APPEND_ENTRIES`] consecutive entries.
    pub entries: Vec<ControlLogEntryV1>,
    /// The leader's committed position.
    pub leader_commit: Option<ControlLogIdV1>,
    /// Bounded per-member high-water marks piggybacked on heartbeats and
    /// appends (ADR-0387 Amendment 10 item 2).
    pub peer_high_water: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
}

/// The receiver's answer to an append.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlAppendResponse {
    /// Accepted and durable through this position.
    Accepted(Option<ControlLogIdV1>),
    /// The receiver's log does not hold the request's `prev_log_id`.
    Conflict(ControlLogIdV1),
    /// The receiver holds a higher vote.
    HigherVote(ControlVoteV1),
}

/// A vote or pre-vote request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlVoteRequest {
    /// The candidate's vote.
    pub vote: ControlVoteV1,
    /// The candidate's last log position.
    pub last_log_id: Option<ControlLogIdV1>,
    /// The vote of the leader that authorised this election as a transfer.
    pub leadership_transfer_from: Option<ControlVoteV1>,
}

/// A voter's answer to a vote or pre-vote request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlVoteResponse {
    /// The voter's vote after handling the request.
    pub vote: ControlVoteV1,
    /// Whether the vote was granted.
    pub granted: bool,
    /// The voter's last log position.
    pub last_log_id: Option<ControlLogIdV1>,
}

/// A whole snapshot from the leader.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlSnapshotRequest {
    /// The leader's vote.
    pub vote: ControlVoteV1,
    /// The bounded applied control state.
    pub snapshot: ControlSnapshotV1,
    /// Bounded per-member high-water marks carried beside the snapshot
    /// (ADR-0387 Amendment 10 item 2).
    pub peer_high_water: BTreeMap<ControlNodeIdV1, ControlPeerHighWaterV1>,
}

/// A leadership transfer from the leader to `to`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlTransferRequest {
    /// The transferring leader's vote.
    pub from_leader: ControlVoteV1,
    /// The node asked to campaign.
    pub to: ControlNodeIdV1,
    /// The position the target must hold first.
    pub last_log_id: Option<ControlLogIdV1>,
}

/// The target's answer to a transfer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlTransferResponse {
    /// The target accepted the transfer.
    Accepted,
    /// The target observed another vote than the leader's.
    VoteChanged {
        /// The leader's vote in the request.
        expected: ControlVoteV1,
        /// The vote the target holds.
        actual: ControlVoteV1,
    },
    /// The target has not flushed the leader's last log position yet.
    LogNotFlushed {
        /// The leader's last position.
        expected: Option<ControlLogIdV1>,
        /// The target's last position.
        actual: Option<ControlLogIdV1>,
    },
}

/// ADR-0387 annex 4.2's prepared-cutover rank: the attempt and the hash of
/// the prepared cutover C.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlPreparedCutoverRank {
    /// The cutover attempt.
    pub attempt: u64,
    /// The hash of the prepared cutover.
    pub cutover_hash: [u8; 32],
}

/// A member's durable received frontier: its last durable received frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlFrontierPosition {
    /// Leadership epoch of the frame.
    pub leadership_epoch: u64,
    /// Transaction sequence of the frame.
    pub transaction_sequence: u64,
    /// History incarnation of the frame.
    pub history_incarnation: u64,
    /// History hash of the frame.
    pub history_hash: [u8; 32],
    /// The optional prepared-cutover rank.
    pub prepared_cutover: Option<ControlPreparedCutoverRank>,
    /// ADR-0387 Amendment 2 item 2: the member's store holds its durable
    /// hand-off at its own epoch whose point is exactly this frame, read
    /// under the same report lock.
    pub handed_off: bool,
}

/// A frontier report (decision 6b): the member's persisted vote term and its
/// durable received frontier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlFrontierReport {
    /// Term of the member's persisted vote when the report was read.
    pub vote_term: u64,
    /// The member's last durable received frame.
    pub position: ControlFrontierPosition,
}

/// Pre-participation startup rollback check from a restarting member
/// (ADR-0387 Amendment 10 item 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlRollbackCheckRequest {
    /// The restarting member's control-store rollback counter.
    pub local_counter: u64,
    /// The term of the restarting member's persisted vote (`0` if none).
    pub local_vote_term: u64,
    /// Leadership epoch of the restarting member's durable data tail (`0` if none).
    pub local_durable_epoch: u64,
    /// Transaction sequence of the restarting member's durable data tail (`0` if none).
    pub local_durable_sequence: u64,
}

/// A peer's answer to [`ControlRollbackCheckRequest`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlRollbackCheckReply {
    /// Highest high-water mark the peer observed for the requesting member,
    /// or `None` if never observed.
    pub observed: Option<ControlPeerHighWaterV1>,
    /// True when the peer's applied membership no longer contains the
    /// requesting member.
    pub member_removed: bool,
}

/// One control RPC body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlRpc {
    /// Log replication and heartbeat.
    Append(ControlAppendRequest),
    /// Vote request.
    Vote(ControlVoteRequest),
    /// Pre-vote request: never persists a vote or changes a term.
    PreVote(ControlVoteRequest),
    /// Whole snapshot installation.
    InstallSnapshot(Box<ControlSnapshotRequest>),
    /// Leadership transfer.
    TransferLeader(ControlTransferRequest),
    /// Frontier report request from a leader at `term`.
    FrontierReport {
        /// The requesting leader's term.
        term: u64,
    },
    /// Pre-participation startup rollback check (ADR-0387 Amendment 10).
    RollbackCheck(ControlRollbackCheckRequest),
}

/// One control RPC: header and body.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlRpcRequest {
    /// Cluster, sender and target.
    pub header: ControlRpcHeader,
    /// The request.
    pub body: ControlRpc,
}

/// The answer to one control RPC, of the request's kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRpcReply {
    /// Answer to an append.
    Append(ControlAppendResponse),
    /// Answer to a vote.
    Vote(ControlVoteResponse),
    /// Answer to a pre-vote.
    PreVote(ControlVoteResponse),
    /// Answer to a snapshot: the receiver's vote.
    InstallSnapshot(ControlVoteV1),
    /// Answer to a transfer.
    TransferLeader(ControlTransferResponse),
    /// A frontier report.
    FrontierReport(ControlFrontierReport),
    /// Answer to a pre-participation rollback check.
    RollbackCheck(ControlRollbackCheckReply),
}

/// Why a receiver refused a control RPC.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlRpcRefusal {
    /// The caller lacks the administrative replication permission.
    AuthorizationDenied,
    /// The request names another cluster.
    ForeignCluster,
    /// The sender is not a recorded member.
    NotMember,
    /// The request is addressed to another node.
    WrongTarget,
    /// No control plane runs, or it stopped.
    Unavailable,
    /// The request is malformed or over its bound.
    InvalidRequest,
    /// The bounded control RPC capacity is exhausted.
    Overloaded,
    /// The sender presented a rollback counter or vote term strictly below
    /// this peer's observed high-water mark (ADR-0387 Amendment 10).
    MemberRolledBack,
}

impl ControlRpcRefusal {
    /// A redacted, stable description.
    #[must_use]
    pub const fn safe_message(self) -> &'static str {
        match self {
            Self::AuthorizationDenied => "control rpc authorization denied",
            Self::ForeignCluster => "control rpc names another cluster",
            Self::NotMember => "control rpc sender is not a member",
            Self::WrongTarget => "control rpc is addressed to another node",
            Self::Unavailable => "control plane unavailable",
            Self::InvalidRequest => "control rpc is invalid",
            Self::Overloaded => "control rpc capacity exhausted",
            Self::MemberRolledBack => "control rpc sender is rolled back",
        }
    }
}

impl std::fmt::Display for ControlRpcRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.safe_message())
    }
}

impl std::error::Error for ControlRpcRefusal {}

/// Why an outbound control RPC produced no reply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlTransportError {
    /// The peer could not be reached.
    Unreachable,
    /// No reply within the RPC's timeout.
    Timeout,
    /// The peer did not authenticate the caller's credential.
    Unauthenticated,
    /// The peer refused the request.
    Refused(ControlRpcRefusal),
    /// The reply was malformed or of another kind.
    Corrupt,
}

impl std::fmt::Display for ControlTransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreachable => f.write_str("control peer unreachable"),
            Self::Timeout => f.write_str("control peer timed out"),
            Self::Unauthenticated => f.write_str("control peer refused the credential"),
            Self::Refused(refusal) => refusal.fmt(f),
            Self::Corrupt => f.write_str("control peer reply is invalid"),
        }
    }
}

impl std::error::Error for ControlTransportError {}

/// A pending outbound control RPC. It owns everything it needs, so the
/// binding can drop it at any time; dropping it abandons the request.
pub type ControlRpcFuture =
    Pin<Box<dyn Future<Output = Result<ControlRpcReply, ControlTransportError>> + Send>>;

/// Sends control RPCs to other members.
///
/// The implementation reaches `member` at its recorded endpoint, verifies
/// that the peer's leaf names exactly the recorded TLS identity and none of
/// `others`, the identities of every other member this node records,
/// presents the node's administrative replication credential, and returns
/// within `timeout`.
pub trait ControlPeerTransport: Send + Sync + 'static {
    /// Sends `request` to `member`.
    fn call(
        &self,
        member: &ControlMemberV1,
        others: &[String],
        request: ControlRpcRequest,
        timeout: Duration,
    ) -> ControlRpcFuture;
}

/// The verified identity of the caller of one inbound control RPC.
///
/// The server supplies it from the client certificate the caller's TLS
/// handshake verified against the configured client CA. A request is heard
/// only when this identity is valid for the TLS identity recorded for the
/// member it claims to come from.
pub trait ControlPeerIdentity: Send + Sync {
    /// Whether the caller's verified certificate names exactly
    /// `tls_identity`, the identity recorded for the member it claims to be.
    fn is_valid_for(&self, tls_identity: &str) -> bool;

    /// Whether the library's subject-name check accepts the caller's
    /// verified certificate for `tls_identity`, another recorded member's
    /// identity, a wildcard entry included. A caller it accepts for another
    /// member binds to nobody (ADR-0393 decision 3). An identity the check
    /// cannot read counts as accepted.
    fn subject_name_accepts(&self, tls_identity: &str) -> bool;
}

/// The node's durable received frontier, read for a frontier report.
///
/// The server supplies it from the published durable history; until it is
/// attached the node refuses frontier reports as unavailable.
pub trait ControlFrontierSource: Send + Sync + 'static {
    /// Reads the last durable received frame, or `None` when it cannot.
    fn frontier(&self) -> Option<ControlFrontierPosition>;
}

/// A transport that reaches no peer: only a self-quorum cluster makes progress.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoControlPeers;

impl ControlPeerTransport for NoControlPeers {
    fn call(
        &self,
        _member: &ControlMemberV1,
        _others: &[String],
        _request: ControlRpcRequest,
        _timeout: Duration,
    ) -> ControlRpcFuture {
        Box::pin(async { Err(ControlTransportError::Unreachable) })
    }
}
