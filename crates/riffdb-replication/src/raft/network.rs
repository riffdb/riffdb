//! The control-plane network of an unwired node: no peer is reachable.
//!
//! WP-982 carries the Raft RPCs as RiffDB messages over the administrative
//! replication service. Until then every RPC, including pre-vote and transfer
//! (whose library defaults would grant or misreport, amendment 1 (d)), fails as
//! unreachable, so only a self-quorum cluster makes progress.

use std::future::Future;
use std::io::Cursor;

use openraft::RaftNetworkV2;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::SnapshotOf;
use riffdb_storage_api::control_store::{ControlMemberV1, ControlNodeIdV1};

use super::types::{ControlConfig, Vote};

pub(crate) struct NoPeers;

pub(crate) struct NoPeer;

fn unreachable<E: std::error::Error>() -> RPCError<ControlConfig, E> {
    RPCError::Unreachable(Unreachable::from_string("control transport is not wired"))
}

impl RaftNetworkFactory<ControlConfig> for NoPeers {
    type Network = NoPeer;

    async fn new_client(&mut self, _target: ControlNodeIdV1, _node: &ControlMemberV1) -> NoPeer {
        NoPeer
    }
}

impl RaftNetworkV2<ControlConfig> for NoPeer {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        _rpc: AppendEntriesRequest<ControlConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<ControlConfig>, RPCError<ControlConfig>> {
        Err(unreachable())
    }

    async fn vote(
        &mut self,
        _rpc: VoteRequest<ControlConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<ControlConfig>, RPCError<ControlConfig>> {
        Err(unreachable())
    }

    async fn pre_vote(
        &mut self,
        _rpc: VoteRequest<ControlConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<ControlConfig>, RPCError<ControlConfig>> {
        Err(unreachable())
    }

    async fn full_snapshot(
        &mut self,
        _vote: Vote,
        _snapshot: SnapshotOf<ControlConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<ControlConfig>, StreamingError<ControlConfig>> {
        Err(StreamingError::Unreachable(Unreachable::from_string(
            "control transport is not wired",
        )))
    }

    async fn transfer_leader(
        &mut self,
        _req: TransferLeaderRequest<ControlConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<ControlConfig>, RPCError<ControlConfig>> {
        Err(unreachable())
    }
}
