//! OpenRaft state machine and snapshots over the control store port.
//!
//! Apply runs the deterministic transition of the closed entry set and makes
//! the new state durable before it answers the proposer. A snapshot is the
//! whole bounded applied state.

use std::io::{self, Cursor};
use std::sync::Arc;

use futures_util::StreamExt;
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::{RaftSnapshotBuilder, SnapshotMeta, StoredMembership};
use riffdb_storage_api::control_store::{
    ControlSnapshotV1, ControlStateMachineV1, decode_control_snapshot, encode_control_snapshot,
};

use super::shared::Shared;
use super::types::{
    ControlConfig, LogId, entry_to_record, invalid, io_error, log_id_from_record, log_id_to_record,
    membership_from_record,
};

type SnapshotData = Cursor<Vec<u8>>;

#[derive(Clone)]
pub(crate) struct StateMachine {
    pub(crate) shared: Arc<Shared>,
}

fn stored_membership(
    state: &ControlStateMachineV1,
) -> io::Result<StoredMembershipOf<ControlConfig>> {
    Ok(StoredMembership::new(
        state.membership_log_id.map(log_id_from_record),
        membership_from_record(&state.membership)?,
    ))
}

fn snapshot_meta(snapshot: &ControlSnapshotV1) -> io::Result<SnapshotMetaOf<ControlConfig>> {
    Ok(SnapshotMeta {
        last_log_id: snapshot.last_log_id.map(log_id_from_record),
        last_membership: stored_membership(&snapshot.state)?,
    })
}

fn to_snapshot(
    snapshot: &ControlSnapshotV1,
) -> io::Result<SnapshotOf<ControlConfig, SnapshotData>> {
    let bytes = encode_control_snapshot(snapshot)
        .map_err(|_| invalid("control snapshot exceeds its bound"))?;
    Ok(openraft::Snapshot {
        meta: snapshot_meta(snapshot)?,
        snapshot: Cursor::new(bytes),
    })
}

fn snapshot_id(last: Option<LogId>) -> String {
    last.map_or_else(
        || "control-empty".to_owned(),
        |id| format!("control-{}-{}", id.leader_id.term, id.index),
    )
}

impl RaftSnapshotBuilder<ControlConfig> for StateMachine {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<ControlConfig, SnapshotData>, io::Error> {
        let state = self.shared.state();
        let snapshot = ControlSnapshotV1 {
            last_log_id: state.last_applied,
            snapshot_id: snapshot_id(state.last_applied.map(log_id_from_record)),
            state,
        };
        self.shared
            .store
            .save_snapshot(&snapshot)
            .map_err(io_error)?;
        to_snapshot(&snapshot)
    }
}

impl RaftStateMachine<ControlConfig> for StateMachine {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = StateMachine;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId>, StoredMembershipOf<ControlConfig>), io::Error> {
        let state = self.shared.state();
        Ok((
            state.last_applied.map(log_id_from_record),
            stored_membership(&state)?,
        ))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<ControlConfig>, io::Error>>
            + Unpin
            + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let record = entry_to_record(&entry)?;
            let mut state = self.shared.state();
            let outcome = state.apply(&record).map_err(io_error)?;
            self.shared
                .store
                .save_state_machine(&state)
                .map_err(io_error)?;
            self.shared.applied(state);
            if let Some(responder) = responder {
                responder.send(outcome);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<ControlConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let snapshot = decode_control_snapshot(snapshot.get_ref())
            .map_err(|_| invalid("control snapshot does not decode"))?;
        if snapshot.last_log_id != meta.last_log_id.as_ref().map(log_id_to_record) {
            return Err(invalid("control snapshot disagrees with its metadata"));
        }
        self.shared
            .store
            .install_snapshot(&snapshot)
            .map_err(io_error)?;
        self.shared.applied(snapshot.state);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<ControlConfig, SnapshotData>>, io::Error> {
        self.shared
            .store
            .read_snapshot()
            .map_err(io_error)?
            .as_ref()
            .map(to_snapshot)
            .transpose()
    }
}
