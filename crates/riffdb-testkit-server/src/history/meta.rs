//! Configuration and the metadata pre-scan.
//!
//! The pre-scan reads every file once and keeps only the small records the
//! later passes consult out of time order: fault windows, checkpoints,
//! consumers, fences, promotions, migrations, and each database's base
//! contract version. Their counts are bounded; a history over a bound is
//! malformed.

use super::record::{FaultClass, Record, ResultClass};
use super::report::{OpRef, Violation, ViolationClass, Violations};
use super::stream::Merged;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;

/// The most fault windows, checkpoints, fences, or promotions one history may hold.
pub(crate) const MAX_META: usize = 100_000;

/// Frozen checker thresholds (ADR-0385 decisions 15 and 16).
#[derive(Clone, Debug)]
pub struct Config {
    /// Facts one sort holds in memory before spilling a run.
    pub run_limit: usize,
    /// The continuous mode's sliding window.
    pub window_ns: u64,
    /// The latency reporting window.
    pub latency_window_ns: u64,
    /// The fault-free p99 ceiling.
    pub fault_free_p99_ns: u64,
    /// The grace after a fault's recovered witness inside which a retry is explained.
    pub retry_grace_ns: u64,
    /// Recovery ceilings: failover, switchover, restart, restore.
    pub failover_ns: u64,
    /// Switchover write-pause ceiling.
    pub switchover_ns: u64,
    /// Restart ceiling.
    pub restart_ns: u64,
    /// Restore-into-an-empty-replacement ceiling.
    pub restore_ns: u64,
}

impl Default for Config {
    fn default() -> Self {
        const S: u64 = 1_000_000_000;
        Self {
            run_limit: 200_000,
            window_ns: 600 * S,
            latency_window_ns: 300 * S,
            fault_free_p99_ns: S,
            retry_grace_ns: 60 * S,
            failover_ns: 60 * S,
            switchover_ns: 30 * S,
            restart_ns: 120 * S,
            restore_ns: 480 * S,
        }
    }
}

impl Config {
    /// The recovery ceiling of a fault class, if it is gated.
    #[must_use]
    pub const fn ceiling(&self, class: FaultClass) -> Option<u64> {
        match class {
            FaultClass::Failover => Some(self.failover_ns),
            FaultClass::Switchover => Some(self.switchover_ns),
            FaultClass::Restart => Some(self.restart_ns),
            FaultClass::Restore => Some(self.restore_ns),
            FaultClass::Prune | FaultClass::Other => None,
        }
    }
}

/// One fault window.
#[derive(Clone, Debug)]
pub(crate) struct FaultWindow {
    pub(crate) id: String,
    pub(crate) class: FaultClass,
    pub(crate) injected_ns: u64,
    pub(crate) recovered_ns: Option<u64>,
    pub(crate) at: OpRef,
}

/// One checkpoint's summary.
#[derive(Clone, Debug)]
pub(crate) struct CheckpointMeta {
    pub(crate) database: String,
    pub(crate) started_ns: u64,
    pub(crate) reached_ns: u64,
    pub(crate) applied: u64,
    pub(crate) final_checkpoint: bool,
    pub(crate) nodes: Vec<String>,
    pub(crate) has_outbox: bool,
}

/// A profile B accepted-loss range: `(follower_frontier, primary_head]` of
/// the fenced incarnation.
#[derive(Clone, Debug)]
pub(crate) struct LossRange {
    pub(crate) database: String,
    pub(crate) incarnation: u64,
    pub(crate) after: u64,
    pub(crate) through: u64,
    pub(crate) fenced_ns: u64,
    pub(crate) at: OpRef,
}

/// The pre-scanned metadata.
#[derive(Debug, Default)]
pub(crate) struct Meta {
    pub(crate) faults: Vec<FaultWindow>,
    pub(crate) checkpoints: HashMap<String, CheckpointMeta>,
    pub(crate) final_checkpoint: HashMap<String, String>,
    pub(crate) consumers: HashMap<String, Vec<String>>,
    pub(crate) losses: Vec<LossRange>,
    pub(crate) migrations: HashMap<String, BTreeMap<u64, u64>>,
    pub(crate) base_version: HashMap<String, u64>,
    pub(crate) first_prune_ns: Option<u64>,
}

impl Meta {
    /// Reads every file once.
    pub(crate) fn scan(files: &[PathBuf], violations: &mut Violations) -> io::Result<Self> {
        let mut meta = Self::default();
        let mut ignored = Violations::default();
        let mut merged = Merged::open(files, &mut ignored)?;
        while let Some(located) = merged.next(&mut ignored)? {
            if !meta.absorb(&located.record, located.at, violations) {
                break;
            }
        }
        Ok(meta)
    }

    /// Takes in one record, in order time; `false` once a bound is exceeded.
    pub(crate) fn absorb(
        &mut self,
        record: &Record,
        at: OpRef,
        violations: &mut Violations,
    ) -> bool {
        match record {
            Record::Fault(fault) => {
                if fault.class == FaultClass::Prune {
                    self.first_prune_ns = Some(
                        self.first_prune_ns
                            .map_or(fault.injected_ns, |p| p.min(fault.injected_ns)),
                    );
                }
                self.faults.push(FaultWindow {
                    id: fault.id.clone(),
                    class: fault.class,
                    injected_ns: fault.injected_ns,
                    recovered_ns: None,
                    at,
                });
            }
            Record::Recovered(r) => {
                match self
                    .faults
                    .iter_mut()
                    .rev()
                    .find(|f| f.id == r.id && f.recovered_ns.is_none())
                {
                    Some(fault) => fault.recovered_ns = Some(r.recovered_ns),
                    None => violations.push(Violation::new(
                        ViolationClass::MalformedHistory,
                        format!("fault {} recovered without an open injection", r.id),
                        &[at],
                    )),
                }
            }
            Record::Checkpoint(c) => {
                if c.final_checkpoint
                    && self
                        .final_checkpoint
                        .insert(c.database.clone(), c.id.clone())
                        .is_some()
                {
                    violations.push(Violation::new(
                        ViolationClass::MalformedHistory,
                        format!("database {} has two final checkpoints", c.database),
                        &[at],
                    ));
                }
                let previous = self.checkpoints.insert(
                    c.id.clone(),
                    CheckpointMeta {
                        database: c.database.clone(),
                        started_ns: c.started_ns,
                        reached_ns: c.reached_ns,
                        applied: c.nodes[0].applied_sequence,
                        final_checkpoint: c.final_checkpoint,
                        nodes: c.nodes.iter().map(|n| n.node.clone()).collect(),
                        has_outbox: false,
                    },
                );
                if previous.is_some() {
                    violations.push(Violation::new(
                        ViolationClass::MalformedHistory,
                        format!("checkpoint {} is recorded twice", c.id),
                        &[at],
                    ));
                }
            }
            Record::Outbox(o) => {
                if let Some(checkpoint) = self.checkpoints.get_mut(&o.checkpoint) {
                    checkpoint.has_outbox = true;
                }
            }
            Record::Consumers(c) => {
                self.consumers.insert(c.database.clone(), c.names.clone());
            }
            Record::Fence(f) => self.losses.push(LossRange {
                database: f.database.clone(),
                incarnation: f.fenced_incarnation,
                after: f.follower_frontier,
                through: f.primary_head,
                fenced_ns: f.observed_ns,
                at,
            }),
            Record::Migration(m) => {
                self.migrations
                    .entry(m.database.clone())
                    .or_default()
                    .insert(m.contract_version, m.prepared_ns);
            }
            Record::Write(w) if w.result == ResultClass::Ok => {
                note_version(&mut self.base_version, &w.database, w.contract_version);
            }
            Record::Read(r) if r.result == ResultClass::Ok => {
                note_version(&mut self.base_version, &r.database, r.contract_version);
            }
            _ => {}
        }
        if self.faults.len() > MAX_META
            || self.checkpoints.len() > MAX_META
            || self.losses.len() > MAX_META
        {
            violations.push(Violation::new(
                ViolationClass::MalformedHistory,
                "the history exceeds the metadata bound",
                &[at],
            ));
            return false;
        }
        true
    }

    /// Whether an acknowledged commit lies in an accepted-loss range.
    pub(crate) fn excused(&self, database: &str, incarnation: u64, sequence: u64) -> bool {
        self.losses.iter().any(|loss| {
            loss.database == database
                && loss.incarnation == incarnation
                && loss.after < sequence
                && sequence <= loss.through
        })
    }

    /// Whether an unknown write invoked at `invoke_ns` may have been lost to a
    /// later accepted-loss fence.
    pub(crate) fn unknown_excused(&self, database: &str, invoke_ns: u64) -> bool {
        self.losses
            .iter()
            .any(|loss| loss.database == database && invoke_ns <= loss.fenced_ns)
    }

    /// Whether `invoke_ns` lies in a fault window extended by `grace_ns`.
    pub(crate) fn in_fault_window(&self, invoke_ns: u64, grace_ns: u64) -> bool {
        self.faults.iter().any(|fault| {
            fault.injected_ns <= invoke_ns
                && fault
                    .recovered_ns
                    .is_none_or(|recovered| invoke_ns <= recovered.saturating_add(grace_ns))
        })
    }

    /// Whether a fault window overlaps `[start, end)`.
    pub(crate) fn faulted(&self, start: u64, end: u64) -> bool {
        self.faults.iter().any(|fault| {
            fault.injected_ns < end
                && fault
                    .recovered_ns
                    .is_none_or(|recovered| recovered >= start)
        })
    }
}

fn note_version(base: &mut HashMap<String, u64>, database: &str, version: Option<u64>) {
    if let Some(version) = version {
        base.entry(database.to_owned())
            .and_modify(|v| *v = (*v).min(version))
            .or_insert(version);
    }
}
