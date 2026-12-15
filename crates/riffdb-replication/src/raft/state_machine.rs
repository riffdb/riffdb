//! OpenRaft state machine and snapshots over the control store port.
//!
//! Apply runs the deterministic transition of the closed entry set and makes
//! the new state durable, on the store thread, before it answers the
//! proposer. A snapshot is the whole bounded applied state.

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

pub(crate) fn snapshot_meta(
    snapshot: &ControlSnapshotV1,
) -> io::Result<SnapshotMetaOf<ControlConfig>> {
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
        let saved = snapshot.clone();
        self.shared
            .worker
            .call(move |store| store.save_snapshot(&saved))
            .await?;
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
            #[cfg(feature = "test-fixtures")]
            apply_hold::wait().await;
            let record = entry_to_record(&entry)?;
            let mut state = self.shared.state();
            let outcome = state.apply(&record).map_err(io_error)?;
            let durable = state.clone();
            self.shared
                .worker
                .call(move |store| store.save_state_machine(&durable))
                .await?;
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
        let installed = snapshot.clone();
        let shared = Arc::clone(&self.shared);
        self.shared
            .worker
            .call(move |store| {
                store.install_snapshot(&installed)?;
                if let Ok(counter) = store.read_rollback_counter() {
                    shared.advance_rollback_counter(counter);
                }
                Ok(())
            })
            .await?;
        self.shared.applied(snapshot.state);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<ControlConfig, SnapshotData>>, io::Error> {
        self.shared
            .worker
            .call(|store| store.read_snapshot())
            .await?
            .as_ref()
            .map(to_snapshot)
            .transpose()
    }
}

/// A test's hold on apply: while held, the next entry waits before it is
/// applied, so the node keeps voting and appending while its applied state
/// stays behind its log. Built only with the test fixtures.
#[cfg(feature = "test-fixtures")]
pub(crate) mod apply_hold {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    static HELD: AtomicBool = AtomicBool::new(false);
    /// Whether an entry is waiting on the hold.
    static WAITING: AtomicBool = AtomicBool::new(false);

    /// Holds or releases apply.
    pub(crate) fn set(held: bool) {
        HELD.store(held, Ordering::SeqCst);
    }

    /// Whether an entry is waiting on the hold now.
    pub(crate) fn waiting() -> bool {
        WAITING.load(Ordering::SeqCst)
    }

    pub(super) async fn wait() {
        while HELD.load(Ordering::SeqCst) {
            WAITING.store(true, Ordering::SeqCst);
            riffdb_commit::seam_ports::sleep(Duration::from_millis(10)).await;
        }
        WAITING.store(false, Ordering::SeqCst);
    }
}
