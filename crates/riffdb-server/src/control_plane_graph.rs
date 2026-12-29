//! The data-plane graph a running control plane acts on.
//!
//! A role change (a switchover, a demotion, a promotion) drops one process
//! graph and builds another over the same store. The control plane starts
//! once, so its frontier source and designee read the graph through this
//! cell, which every graph's attach rebinds: reports describe the current
//! graph's history and a `Continue` steps through the current graph's
//! stepper, never a dropped one's.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::promotion_admission::PromotionController;

use riffdb_storage_api::{ChangelogHistoryStateV3, ChangelogLineageV3};

use super::{
    EpochStepper, HandoffReader, HistoryReader, PreparedCutoverDrainer, PreparedCutoverReader,
};

/// One graph's bindings: its history reader, a primary's stepper and a
/// follower's promotion owner.
struct Bound {
    /// The binding's number, so only its own graph's release unbinds it.
    binding: u64,
    history: HistoryReader,
    stepper: Option<EpochStepper>,
    promoter: Option<Arc<PromotionController>>,
    /// A primary's reader of its durable hand-off (ADR-0387 Amendment 2).
    handoff: Option<HandoffReader>,
    /// Reads the prepared-cutover rank (`ADR-0380` decision 9) for the bound
    /// store at its reported history tail: from the follower's `RDBOMPV1`
    /// marker or the primary's `RDBOMXV1` sidecar while `Proposed`/`Activating`.
    prepared_cutover: Option<PreparedCutoverReader>,
    /// Drains a prepared cutover before designation (`ADR-0380` decision 14,
    /// `ADR-0387` annex 4.2 / U11).
    prepared_drainer: Option<PreparedCutoverDrainer>,
}

#[derive(Default)]
pub(crate) struct GraphCell {
    bound: Mutex<Option<Bound>>,
    /// The running plane, told under the `bound` lock whenever a graph
    /// binds or unbinds, so its elections follow the serving generation
    /// (ADR-0393 Amendment 1 decisions 5 and 6(a)).
    plane: Mutex<Option<std::sync::Weak<riffdb_replication::ControlPlane>>>,
    /// The number the next binding takes.
    bindings: AtomicU64,
    /// Set, under the report lock, by a designation promotion's second
    /// check and cleared only when its cutover commits or fails closed
    /// before `CutoverPending` (ADR-0405 decision 4): while set the plane
    /// this cell serves reports no frontier.
    reports_frozen: AtomicBool,
    /// Lineage snapshot retained while a Raft primary is in storage-only
    /// hibernation (`ADR-0446` Decision 3) so deposition can still transition
    /// directly to follower restart while the data store is closed.
    hibernated_primary_lineage: Mutex<Option<ChangelogLineageV3>>,
}

impl GraphCell {
    /// Rebinds the cell to the graph now serving this database and returns
    /// the binding's number, which that graph's release passes to
    /// [`Self::unbind`].
    pub(crate) fn bind(
        &self,
        history: HistoryReader,
        stepper: Option<EpochStepper>,
        promoter: Option<Arc<PromotionController>>,
        handoff: Option<HandoffReader>,
        prepared_cutover: Option<PreparedCutoverReader>,
        prepared_drainer: Option<PreparedCutoverDrainer>,
    ) -> u64 {
        let binding = self.bindings.fetch_add(1, Ordering::Relaxed);
        let mut bound = self.bound.lock().unwrap_or_else(PoisonError::into_inner);
        *bound = Some(Bound {
            binding,
            history,
            stepper,
            promoter,
            handoff,
            prepared_cutover,
            prepared_drainer,
        });
        *self
            .hibernated_primary_lineage
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        self.tell_plane(true);
        drop(bound);
        binding
    }

    /// Makes `plane` follow this cell's binding: it is told now whether a
    /// graph is bound, and at every later bind and unbind.
    pub(crate) fn serve_plane(&self, plane: &Arc<riffdb_replication::ControlPlane>) {
        let bound = self.bound.lock().unwrap_or_else(PoisonError::into_inner);
        *self.plane.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::downgrade(plane));
        self.tell_plane(bound.is_some());
    }

    /// Tells the running plane whether a generation serves; the caller holds
    /// the `bound` lock.
    fn tell_plane(&self, serving: bool) {
        let plane = self
            .plane
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade);
        if let Some(plane) = plane {
            plane.set_generation_serving(serving);
        }
    }

    /// Releases binding `binding` when its graph stops, so the cell keeps no
    /// handle on a stopped graph's store: offline maintenance can then take
    /// the store's files. A later graph's binding is left in place. While
    /// unbound, the plane reports no frontier, steps nothing and promotes
    /// nothing.
    pub(crate) fn unbind(&self, binding: u64) {
        let mut bound = self.bound.lock().unwrap_or_else(PoisonError::into_inner);
        if bound.as_ref().is_some_and(|bound| bound.binding == binding) {
            // Elections stop before the stopped graph's store closes.
            self.tell_plane(false);
            *bound = None;
        }
    }

    /// The bound graph's durable history. The reader runs outside the lock.
    pub(crate) fn history(&self) -> Option<ChangelogHistoryStateV3> {
        let reader = self
            .bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|bound| bound.history.clone())?;
        reader()
    }

    /// The bound graph's durable history, hand-off point, and optional
    /// prepared-cutover rank (`ADR-0380` decision 9), read together under the
    /// report lock. The readers run outside the cell lock.
    pub(crate) fn history_handoff_and_prepared(
        &self,
    ) -> Option<(
        ChangelogHistoryStateV3,
        Option<riffdb_storage_api::ChangelogHistoryPointV3>,
        Option<riffdb_replication::ControlPreparedCutoverRank>,
    )> {
        let (history, handoff, prepared_cutover) = self
            .bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|bound| {
                (
                    bound.history.clone(),
                    bound.handoff.clone(),
                    bound.prepared_cutover.clone(),
                )
            })?;
        let read = history()?;
        let handoff = handoff.and_then(|reader| reader());
        let prepared = prepared_cutover.and_then(|reader| reader(&read));
        Some((read, handoff, prepared))
    }

    /// The bound graph's prepared-cutover drainer (`ADR-0380` decision 14).
    pub(crate) fn prepared_drainer(&self) -> Option<PreparedCutoverDrainer> {
        self.bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|bound| bound.prepared_drainer.clone())
    }

    /// The bound graph's stepper; a follower graph has none.
    pub(crate) fn stepper(&self) -> Option<EpochStepper> {
        self.bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|bound| bound.stepper.clone())
    }

    /// Records or clears the primary lineage snapshot held while this
    /// database is in Raft storage-only hibernation (`ADR-0446` Decision 3).
    pub(crate) fn set_hibernated_primary_lineage(&self, lineage: Option<ChangelogLineageV3>) {
        *self
            .hibernated_primary_lineage
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = lineage;
    }

    /// Returns the primary's changelog lineage when either an awake primary
    /// graph is bound or a primary is in storage-only hibernation; `None` for
    /// a follower or unbound non-hibernated node.
    pub(crate) fn primary_lineage(&self) -> Option<ChangelogLineageV3> {
        let reader = {
            let bound = self.bound.lock().unwrap_or_else(PoisonError::into_inner);
            bound
                .as_ref()
                .filter(|bound| bound.stepper.is_some())
                .map(|bound| bound.history.clone())
        };
        if let Some(reader) = reader {
            return reader().map(|history| history.lineage());
        }
        *self
            .hibernated_primary_lineage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this cell's reports are frozen (ADR-0405 decision 4).
    pub(crate) fn reports_frozen(&self) -> bool {
        self.reports_frozen.load(Ordering::Acquire)
    }

    /// Sets the freeze; only the report-lock holder calls it.
    pub(crate) fn set_reports_frozen(&self, frozen: bool) {
        self.reports_frozen.store(frozen, Ordering::Release);
    }

    /// The bound follower graph's exclusive promotion owner; a primary graph
    /// has none (ADR-0405 decision 5).
    pub(crate) fn promoter(&self) -> Option<Arc<PromotionController>> {
        self.bound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|bound| bound.promoter.clone())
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
        ChangelogHistoryStateV3::new_unstepped_for_test(lineage, point, point, point).unwrap()
    }

    fn reader(state: ChangelogHistoryStateV3) -> HistoryReader {
        Arc::new(move || Some(state))
    }

    /// A stopped graph's release drops every handle the cell kept on it, so
    /// its store can close; a later graph's binding survives an earlier
    /// graph's release, and while unbound the plane reports nothing.
    #[test]
    fn a_stopped_graphs_release_drops_its_handles_and_keeps_a_later_binding() {
        let graph = GraphCell::default();
        let held = reader(history(4, 3));
        let first = graph.bind(Arc::clone(&held), None, None, None, None, None);
        assert_eq!(Arc::strong_count(&held), 2);
        graph.unbind(first);
        assert_eq!(
            Arc::strong_count(&held),
            1,
            "the stopped graph's reader is dropped"
        );
        assert!(graph.history().is_none(), "an unbound cell reports nothing");

        let earlier = graph.bind(reader(history(5, 3)), None, None, None, None, None);
        let later = graph.bind(reader(history(6, 3)), None, None, None, None, None);
        graph.unbind(earlier);
        assert_eq!(graph.history().unwrap().tail().sequence().get(), 6);
        graph.unbind(later);
        assert!(graph.history().is_none());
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
            state: crate::seam_node_state::current_database(),
        });
        let designee = super::super::StoreDesignee {
            frontier: Arc::clone(&frontier),
            graph: Arc::clone(&graph),
        };
        // The follower graph: no stepper.
        graph.bind(reader(history(4, 3)), None, None, None, None, None);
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
        graph.bind(reader(history(9, 3)), Some(stepper), None, None, None, None);
        assert_eq!(frontier.frontier().unwrap().transaction_sequence, 9);
        assert!(designee.step(cluster, designation).await);
    }

    /// ADR-0405 decision 4: a designation promotion's check freezes reports
    /// under the report lock only while the persisted vote maps to exactly
    /// its epoch; from then the node serves no frontier report until the
    /// guard is dropped (the cutover committed or failed closed), and one
    /// kept past an uncertain cutover stays frozen.
    #[test]
    fn a_designation_check_freezes_reports_only_at_its_epoch() {
        // req: CPC-028
        let graph = Arc::new(GraphCell::default());
        graph.bind(reader(history(4, 3)), None, None, None, None, None);
        let vote = Arc::new(riffdb_commit::ControlVoteCell::new());
        let frontier = super::super::HistoryFrontier {
            graph: Arc::clone(&graph),
            vote: Arc::clone(&vote),
            state: crate::seam_node_state::current_database(),
        };
        let epoch = LeadershipEpochV1::new(5).unwrap();
        assert_eq!(
            super::super::freeze_reports(&vote, &graph, epoch).err(),
            Some(super::super::DesignationRefusal::VoteMoved),
            "no vote maps to the epoch"
        );
        vote.publish(epoch);
        let guard = super::super::freeze_reports(&vote, &graph, epoch).unwrap();
        assert!(frontier.frontier().is_none(), "no report while frozen");
        drop(guard);
        assert!(
            frontier.frontier().is_some(),
            "a closed failure serves again"
        );
        let kept = super::super::freeze_reports(&vote, &graph, epoch).unwrap();
        kept.keep();
        assert!(
            frontier.frontier().is_none(),
            "an uncertain cutover stays frozen"
        );
        graph.set_reports_frozen(false);
        vote.publish(LeadershipEpochV1::new(6).unwrap());
        assert_eq!(
            super::super::freeze_reports(&vote, &graph, epoch).err(),
            Some(super::super::DesignationRefusal::VoteMoved),
            "a vote for a later term refuses"
        );
        assert!(frontier.frontier().is_some());
        // The freeze is this cell's alone: another plane's cell serves.
        let other = Arc::new(GraphCell::default());
        other.bind(reader(history(4, 3)), None, None, None, None, None);
        let _frozen =
            super::super::freeze_reports(&vote, &graph, LeadershipEpochV1::new(6).unwrap())
                .unwrap();
        assert!(!other.reports_frozen());
        assert!(graph.reports_frozen());
    }
}
