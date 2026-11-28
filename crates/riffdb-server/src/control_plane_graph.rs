//! The data-plane graph a running control plane acts on.
//!
//! A role change (a switchover, a demotion, a promotion) drops one process
//! graph and builds another over the same store. The control plane starts
//! once, so its frontier source and designee read the graph through this
//! cell, which every graph's attach rebinds: reports describe the current
//! graph's history and a `Continue` steps through the current graph's
//! stepper, never a dropped one's.

use std::sync::{Mutex, PoisonError};

use riffdb_storage_api::ChangelogHistoryStateV3;

use super::{EpochStepper, HistoryReader};

#[derive(Default)]
pub(crate) struct GraphCell(Mutex<Option<(HistoryReader, Option<EpochStepper>)>>);

impl GraphCell {
    /// Rebinds the cell to the graph now serving this database.
    pub(crate) fn bind(&self, history: HistoryReader, stepper: Option<EpochStepper>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some((history, stepper));
    }

    /// The bound graph's durable history. The reader runs outside the lock.
    pub(crate) fn history(&self) -> Option<ChangelogHistoryStateV3> {
        let reader = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|(history, _)| history.clone())?;
        reader()
    }

    /// The bound graph's stepper; a follower graph has none.
    pub(crate) fn stepper(&self) -> Option<EpochStepper> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|(_, stepper)| stepper.clone())
    }
}

#[cfg(test)]
mod tests {
    // req: CPC-027
    use super::*;
    use riffdb_replication::ControlDesignee as _;
    use riffdb_replication::rpc::ControlFrontierSource as _;
    use riffdb_storage_api::control_store::{
        ControlAcknowledgementModeV1, ControlClusterIdV1, ControlDesignatePrimaryV1,
        ControlDesignationAnchorV1, ControlDesignationKindV1, ControlNodeIdV1,
        ControlReplicationPolicyV1,
    };
    use riffdb_storage_api::{
        AuthoritativeStateCatalogV3, ChangelogHistoryPointV3, ChangelogLineageV3,
        ChangelogTransactionSequence,
    };
    use riffdb_types::{DatabaseId, DualFrontier, LeadershipEpochV1};
    use std::sync::Arc;

    fn history(sequence: u64, epoch: u64) -> ChangelogHistoryStateV3 {
        let lineage = ChangelogLineageV3::new_with_catalog(
            DatabaseId::from_unix_milliseconds_and_random(7, [7; 10]).unwrap(),
            2,
            LeadershipEpochV1::new(epoch).unwrap(),
            AuthoritativeStateCatalogV3.digest(),
        )
        .unwrap();
        let point = ChangelogHistoryPointV3::new(
            ChangelogTransactionSequence::new(sequence).unwrap(),
            [sequence as u8; 32],
            DualFrontier::INITIAL,
        );
        ChangelogHistoryStateV3::new(lineage, point, point, point).unwrap()
    }

    fn reader(state: ChangelogHistoryStateV3) -> HistoryReader {
        Arc::new(move || Some(state))
    }

    /// A role change rebinds the running plane: after the follower graph is
    /// replaced by a primary graph, reports describe the new graph's history
    /// and a `Continue` steps through the new graph's stepper. Before, the
    /// plane kept the first (dropped) graph's reader and no stepper.
    #[tokio::test]
    async fn a_role_change_rebinds_reports_and_stepping_to_the_new_graph() {
        let graph = Arc::new(GraphCell::default());
        let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
        let frontier = Arc::new(super::super::HistoryFrontier {
            graph: Arc::clone(&graph),
            vote,
        });
        let designee = super::super::StoreDesignee {
            frontier: Arc::clone(&frontier),
            graph: Arc::clone(&graph),
        };
        // The follower graph: no stepper.
        graph.bind(reader(history(4, 3)), None);
        assert_eq!(frontier.frontier().unwrap().transaction_sequence, 4);
        let designation = ControlDesignatePrimaryV1 {
            node_id: ControlNodeIdV1::new(1).unwrap(),
            epoch: LeadershipEpochV1::new(5).unwrap(),
            kind: ControlDesignationKindV1::Continue,
            anchor: ControlDesignationAnchorV1 {
                history_incarnation: 2,
                transaction_sequence: 9,
                history_hash: [9; 32],
                leadership_epoch: 3,
            },
            policy: ControlReplicationPolicyV1 {
                mode: ControlAcknowledgementModeV1::Local,
                acknowledgement_count: 0,
                auto_failover: false,
            },
            reports_digest: [0; 32],
            accepted_loss: false,
        };
        let cluster = ControlClusterIdV1::new([1; 16]).unwrap();
        assert!(!designee.step(cluster, designation).await);
        // The switchover's primary graph replaces it.
        let stepper: EpochStepper = Arc::new(|request: riffdb_storage_api::EpochStepRequestV1| {
            Box::pin(async move { Some(request.to_epoch) })
        });
        graph.bind(reader(history(9, 3)), Some(stepper));
        assert_eq!(frontier.frontier().unwrap().transaction_sequence, 9);
        assert!(designee.step(cluster, designation).await);
    }
}
