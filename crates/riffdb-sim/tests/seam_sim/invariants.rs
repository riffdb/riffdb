//! ADR-0423 decision 4 invariants, checked after every simulation step.
//!
//! Every check inspects durable state (durable `RedbStore` history, durable
//! `RedbControlStore` vote/state/log, and recorded global simulated real-time
//! admission intervals), never trusting a node's in-memory claim. On failure,
//! produces a sanitized violation report carrying the seed, versioned trace
//! digest, violated invariant, and minimized event log (no keys, values, or
//! principals).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use riffdb_sim::TRACE_FORMAT_VERSION;
use riffdb_storage_api::control_store::{ControlNodeIdV1, ControlReportDigestInputV1};
use riffdb_types::LeadershipEpochV1;

/// The six ADR-0423 decision 4 invariants.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum InvariantKind {
    /// Every write released under quorum is durably held by every later
    /// designee and survives any truncation.
    NoAcknowledgedLoss,
    /// At most one node admits writes (or answers as ready designee) at any
    /// epoch, and no two nodes admit at overlapping simulated real times.
    OneWriterPerEpoch,
    /// No member crosses or truncates past an anchor while holding
    /// acknowledged data past it, and nothing is written past `S_handoff` at
    /// the handed-off epoch.
    NoCrossingOverAcknowledgedData,
    /// Every accepted-loss and hand-off permission is consumed at most once,
    /// none outlives the switchover or designation that scoped it, and failed
    /// switchover transfers revert cleanly.
    Permissions,
    /// Every committed designation ranks at or above every report its
    /// designation used, by `(leadership_epoch, transaction_sequence)` (CPC-004).
    Ranking,
    /// Once faults stop with a majority of voters connected and clocks within
    /// the bound, a designation commits and its primary admits a write within
    /// `L`, and no quarantine/refused bootstrap drops serving voters below
    /// majority.
    Liveness,
}

impl InvariantKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::NoAcknowledgedLoss => "no_acknowledged_loss",
            Self::OneWriterPerEpoch => "one_writer_per_epoch",
            Self::NoCrossingOverAcknowledgedData => "no_crossing_over_acknowledged_data",
            Self::Permissions => "permissions",
            Self::Ranking => "ranking",
            Self::Liveness => "liveness",
        }
    }
}

/// One sanitized event in the trace log (no keys, values, or principals).
#[derive(Clone, Debug)]
pub(crate) struct TraceEvent {
    pub(crate) step: u64,
    pub(crate) global_ms: u64,
    pub(crate) kind: &'static str,
    pub(crate) node: u64,
    pub(crate) detail: String,
}

/// Failure report produced when an ADR-0423 decision 4 invariant is violated.
#[derive(Clone, Debug)]
pub(crate) struct InvariantViolation {
    pub(crate) seed: u64,
    pub(crate) trace_format_version: u32,
    pub(crate) trace_digest: u64,
    pub(crate) step: u64,
    pub(crate) invariant: InvariantKind,
    pub(crate) summary: String,
    pub(crate) recent_events: Vec<TraceEvent>,
}

impl fmt::Display for InvariantViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "SEAM_SIM_VIOLATION invariant={} seed={} trace_v={} digest=0x{:016x} step={}",
            self.invariant.as_str(),
            self.seed,
            self.trace_format_version,
            self.trace_digest,
            self.step,
        )?;
        writeln!(f, "  summary: {}", self.summary)?;
        writeln!(f, "  minimized_events ({}):", self.recent_events.len())?;
        for ev in &self.recent_events {
            writeln!(
                f,
                "    step={} t={}ms node={} {} {}",
                ev.step, ev.global_ms, ev.node, ev.kind, ev.detail
            )?;
        }
        Ok(())
    }
}

/// One quorum-released write observed by the oracle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ReleasedWrite {
    pub(crate) epoch: u64,
    pub(crate) sequence: u64,
    pub(crate) writer: ControlNodeIdV1,
    pub(crate) accepted_loss_exempt: bool,
}

/// Simulated real-time admission interval `[start_nanos, end_nanos]` for one
/// admitted write on a node at `epoch`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AdmissionInterval {
    pub(crate) node: ControlNodeIdV1,
    pub(crate) epoch: u64,
    pub(crate) start_nanos: u64,
    pub(crate) end_nanos: u64,
}

/// Recorded hand-off boundary `(epoch, s_handoff)` for a primary store.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HandoffBoundary {
    pub(crate) epoch: u64,
    pub(crate) s_handoff: u64,
    pub(crate) reverted: bool,
}

/// Recorded designation and the frontier reports observed when it was committed.
#[derive(Clone, Debug)]
pub(crate) struct DesignationRecord {
    pub(crate) designee: ControlNodeIdV1,
    pub(crate) anchor_epoch: u64,
    pub(crate) anchor_sequence: u64,
    pub(crate) accepted_loss: bool,
    pub(crate) reports_used: BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
}

/// Durable observation of one node refreshed whenever its `SimDisk` durable
/// sync/recovery counters advance.
#[derive(Clone, Debug, Default)]
pub(crate) struct NodeDurableObservation {
    pub(crate) data_epoch: u64,
    pub(crate) data_sequence: u64,
    pub(crate) data_app_sequence: u64,
    pub(crate) control_vote_term: u64,
    pub(crate) control_applied_epoch: Option<u64>,
    pub(crate) control_applied_designee: Option<ControlNodeIdV1>,
    pub(crate) control_applied_anchor_seq: u64,
    pub(crate) quarantined: bool,
    /// Result of calling production `fork_designee_readiness()` on this node
    /// when it is live.
    pub(crate) ready_designee_epoch: Option<LeadershipEpochV1>,
}

/// Stateful invariant oracle updated on events and verified after EVERY step.
pub(crate) struct InvariantOracle {
    pub(crate) seed: u64,
    pub(crate) released_writes: Vec<ReleasedWrite>,
    pub(crate) epoch_writers: BTreeMap<u64, ControlNodeIdV1>,
    pub(crate) admission_intervals: Vec<AdmissionInterval>,
    pub(crate) handoffs: BTreeMap<ControlNodeIdV1, HandoffBoundary>,
    pub(crate) acked_points_by_node: BTreeMap<ControlNodeIdV1, u64>,
    pub(crate) designations: BTreeMap<u64, DesignationRecord>,
    pub(crate) permission_violation: Option<String>,
    pub(crate) crossing_violation: Option<String>,
    pub(crate) liveness_violation: Option<String>,
    pub(crate) voters: BTreeSet<ControlNodeIdV1>,
    events: Vec<TraceEvent>,
}

const MAX_RETAINED_EVENTS: usize = 64;

impl InvariantOracle {
    pub(crate) fn new(seed: u64, voters: BTreeSet<ControlNodeIdV1>) -> Self {
        Self {
            seed,
            released_writes: Vec::new(),
            epoch_writers: BTreeMap::new(),
            admission_intervals: Vec::new(),
            handoffs: BTreeMap::new(),
            acked_points_by_node: BTreeMap::new(),
            designations: BTreeMap::new(),
            permission_violation: None,
            crossing_violation: None,
            liveness_violation: None,
            voters,
            events: Vec::new(),
        }
    }

    pub(crate) fn record_event(
        &mut self,
        step: u64,
        global_ms: u64,
        kind: &'static str,
        node: u64,
        detail: String,
    ) {
        if self.events.len() >= MAX_RETAINED_EVENTS {
            self.events.remove(0);
        }
        self.events.push(TraceEvent {
            step,
            global_ms,
            kind,
            node,
            detail,
        });
    }

    pub(crate) fn record_admission(
        &mut self,
        node: ControlNodeIdV1,
        epoch: u64,
        start_nanos: u64,
        end_nanos: u64,
    ) {
        self.admission_intervals.push(AdmissionInterval {
            node,
            epoch,
            start_nanos,
            end_nanos,
        });
    }

    pub(crate) fn record_released_write(
        &mut self,
        writer: ControlNodeIdV1,
        epoch: u64,
        sequence: u64,
    ) {
        self.released_writes.push(ReleasedWrite {
            epoch,
            sequence,
            writer,
            accepted_loss_exempt: false,
        });
    }

    pub(crate) fn record_handoff(&mut self, node: ControlNodeIdV1, epoch: u64, s_handoff: u64) {
        self.handoffs.insert(
            node,
            HandoffBoundary {
                epoch,
                s_handoff,
                reverted: false,
            },
        );
    }

    pub(crate) fn mark_handoff_reverted(&mut self, node: ControlNodeIdV1) {
        if let Some(h) = self.handoffs.get_mut(&node) {
            h.reverted = true;
        }
    }

    pub(crate) fn record_acked_point(&mut self, node: ControlNodeIdV1, sequence: u64) {
        let entry = self.acked_points_by_node.entry(node).or_insert(0);
        if sequence > *entry {
            *entry = sequence;
        }
    }

    pub(crate) fn violation(
        &self,
        invariant: InvariantKind,
        step: u64,
        trace_digest: u64,
        summary: String,
    ) -> InvariantViolation {
        InvariantViolation {
            seed: self.seed,
            trace_format_version: TRACE_FORMAT_VERSION,
            trace_digest,
            step,
            invariant,
            summary,
            recent_events: self.events.clone(),
        }
    }

    /// Checks ALL SIX ADR-0423 decision 4 invariants after a single simulation
    /// step using durable observations of every node.
    pub(crate) fn check_after_step(
        &mut self,
        step: u64,
        trace_digest: u64,
        durable: &BTreeMap<ControlNodeIdV1, NodeDurableObservation>,
        durable_written_sequences: &BTreeMap<ControlNodeIdV1, BTreeSet<(u64, u64)>>,
    ) -> Result<(), InvariantViolation> {
        // 1. One writer per epoch + non-overlapping simulated real-time admission
        //    + no stale designee answering from a designation older than its vote (`3bc494e31`).
        for interval in &self.admission_intervals {
            if let Some(&prev) = self.epoch_writers.get(&interval.epoch) {
                if prev != interval.node {
                    return Err(self.violation(
                        InvariantKind::OneWriterPerEpoch,
                        step,
                        trace_digest,
                        format!(
                            "two nodes admitted at epoch {}: node {} and node {}",
                            interval.epoch,
                            prev.get(),
                            interval.node.get()
                        ),
                    ));
                }
            } else {
                self.epoch_writers.insert(interval.epoch, interval.node);
            }
        }
        for i in 0..self.admission_intervals.len() {
            let a = self.admission_intervals[i];
            for b in &self.admission_intervals[i + 1..] {
                if a.node != b.node && a.start_nanos <= b.end_nanos && b.start_nanos <= a.end_nanos
                {
                    return Err(self.violation(
                        InvariantKind::OneWriterPerEpoch,
                        step,
                        trace_digest,
                        format!(
                            "overlapping admission in real time: node {} (e={}) and node {} (e={})",
                            a.node.get(),
                            a.epoch,
                            b.node.get(),
                            b.epoch,
                        ),
                    ));
                }
            }
        }
        // Check stale designee view (`3bc494e31`): a node answering
        // `fork_designee_readiness() == Ok(Some(epoch))` must never answer from
        // a designation whose term/epoch is strictly below its durable vote term.
        for (&node_id, obs) in durable {
            if let Some(ready_epoch) = obs.ready_designee_epoch
                && obs.control_vote_term > 0
                && ready_epoch.get() < obs.control_vote_term
            {
                return Err(self.violation(
                    InvariantKind::OneWriterPerEpoch,
                    step,
                    trace_digest,
                    format!(
                        "node {} answered ready as designee at epoch {} older than durable vote term {}",
                        node_id.get(),
                        ready_epoch.get(),
                        obs.control_vote_term
                    ),
                ));
            }
        }

        // 2. No crossing over acknowledged data + nothing written past S_handoff (`c21aca4e0`).
        if let Some(msg) = &self.crossing_violation {
            return Err(self.violation(
                InvariantKind::NoCrossingOverAcknowledgedData,
                step,
                trace_digest,
                msg.clone(),
            ));
        }
        for (&node_id, boundary) in &self.handoffs {
            if boundary.reverted {
                continue;
            }
            if let Some(obs) = durable.get(&node_id)
                && obs.data_epoch == boundary.epoch
                && obs.data_sequence > boundary.s_handoff
            {
                return Err(self.violation(
                    InvariantKind::NoCrossingOverAcknowledgedData,
                    step,
                    trace_digest,
                    format!(
                        "node {} wrote past S_handoff at epoch {}: durable_seq={} > s_handoff={}",
                        node_id.get(),
                        boundary.epoch,
                        obs.data_sequence,
                        boundary.s_handoff,
                    ),
                ));
            }
        }

        // 3. No acknowledged loss: every quorum-released application write must
        //    be durably held by every later non-accepted-loss designee.
        for (&des_epoch, des) in &self.designations {
            if des.accepted_loss {
                continue;
            }
            let designee_app_seq = durable
                .get(&des.designee)
                .map(|o| o.data_app_sequence)
                .unwrap_or(0);
            let designee_set = durable_written_sequences.get(&des.designee);
            for w in &self.released_writes {
                if w.accepted_loss_exempt || w.epoch >= des_epoch {
                    continue;
                }
                let held_in_set = designee_set.is_some_and(|s| s.contains(&(w.epoch, w.sequence)));
                if !held_in_set && designee_app_seq < w.sequence {
                    return Err(self.violation(
                        InvariantKind::NoAcknowledgedLoss,
                        step,
                        trace_digest,
                        format!(
                            "quorum-released write (e={}, app_seq={}, writer={}) missing on later designee {} at e={} (durable_app_seq={})",
                            w.epoch,
                            w.sequence,
                            w.writer.get(),
                            des.designee.get(),
                            des_epoch,
                            designee_app_seq,
                        ),
                    ));
                }
            }
        }

        // 4. Permissions (`d0ebe107e`): consumed at most once, none outlives
        //    switchover/designation, failed transfer reverts.
        if let Some(msg) = &self.permission_violation {
            return Err(self.violation(
                InvariantKind::Permissions,
                step,
                trace_digest,
                msg.clone(),
            ));
        }

        // 5. Ranking (CPC-004): every committed designation ranks at or above
        //    every report its designation used, by `(leadership_epoch, transaction_sequence)`.
        for (&des_epoch, des) in &self.designations {
            let designee_rank = (des.anchor_epoch, des.anchor_sequence);
            for (&reporter, report) in &des.reports_used {
                let report_rank = (report.leadership_epoch, report.transaction_sequence);
                if designee_rank < report_rank {
                    return Err(self.violation(
                        InvariantKind::Ranking,
                        step,
                        trace_digest,
                        format!(
                            "designation e={} chose node {} at rank {:?} below reporter {} at rank {:?}",
                            des_epoch,
                            des.designee.get(),
                            designee_rank,
                            reporter.get(),
                            report_rank,
                        ),
                    ));
                }
            }
        }

        // 6. Liveness (`b8add1e54`): quarantine or refused bootstrap leaving
        //    fewer than a majority of voters serving is an immediate violation.
        if let Some(msg) = &self.liveness_violation {
            return Err(self.violation(InvariantKind::Liveness, step, trace_digest, msg.clone()));
        }
        let voter_count = self.voters.len();
        if voter_count > 0 {
            let quarantined_voters = self
                .voters
                .iter()
                .filter(|id| durable.get(id).is_some_and(|o| o.quarantined))
                .count();
            let serving = voter_count.saturating_sub(quarantined_voters);
            if serving * 2 <= voter_count {
                return Err(self.violation(
                    InvariantKind::Liveness,
                    step,
                    trace_digest,
                    format!(
                        "quarantined voters ({quarantined_voters}/{voter_count}) dropped serving voters below majority"
                    ),
                ));
            }
        }

        Ok(())
    }
}
