//! Configuration and the metadata pre-scan.
//!
//! The pre-scan reads every file once and keeps only the small records the
//! later passes consult out of time order: fault windows, checkpoints,
//! consumers, profiles, fences, promotions, migrations, and each database's
//! base contract version. Their counts are bounded; a history over a bound is
//! malformed.
//!
//! A fence excuses nothing by itself. A promotion receipt in a profile B
//! database accepts the loss of its fence's range `(follower_frontier,
//! primary_head]` of the fenced incarnation, keyed by profile, database, and
//! incarnation; a profile A fence or promotion excuses no write, because a
//! quorum-acknowledged write has RPO zero.
//!
//! Each database's profile comes from the caller's [`Config::profiles`], the
//! frozen run manifest's binding (ADR-0385 decision 19), never from the
//! history: a `profile` record is only a cross-check, and one that disagrees
//! with the binding, or names a database the binding omits, is a
//! [`ViolationClass::ProfileMismatch`].

use super::record::{FaultClass, Profile, Record, ResultClass};
use super::report::{OpRef, Violation, ViolationClass, Violations};
use super::stream::Merged;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::PathBuf;

/// The most fault windows, checkpoints, fences, or promotions one history may hold.
pub(crate) const MAX_META: usize = 100_000;

/// Frozen checker thresholds (ADR-0385 decisions 15 and 16) and the run
/// manifest's database-to-profile binding (decision 19).
#[derive(Clone, Debug)]
pub struct Config {
    /// Each database's profile, from the frozen run manifest. A database
    /// with operations and no binding is a malformed history.
    pub profiles: BTreeMap<String, Profile>,
    /// Estimated bytes of facts each of the complete check's seven sorts
    /// holds in memory before spilling a run.
    pub sort_bytes: usize,
    /// The continuous mode's sliding window.
    pub window_ns: u64,
    /// The latency reporting window.
    pub latency_window_ns: u64,
    /// The fault-free p99 ceiling.
    pub fault_free_p99_ns: u64,
    /// The grace after a fault's recovered witness inside which a retry or
    /// an error is explained.
    pub retry_grace_ns: u64,
    /// Automatic failover ceiling.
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
            profiles: BTreeMap::new(),
            sort_bytes: 32 << 20,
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
    /// These thresholds with `database` bound to `profile`.
    #[must_use]
    pub fn with_profile(mut self, database: &str, profile: Profile) -> Self {
        self.profiles.insert(database.to_owned(), profile);
        self
    }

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

/// One fence and the promotion receipt that matched it, if any.
#[derive(Clone, Debug)]
pub(crate) struct FenceMeta {
    pub(crate) database: String,
    pub(crate) incarnation: u64,
    pub(crate) after: u64,
    pub(crate) through: u64,
    pub(crate) fenced_ns: u64,
    pub(crate) at: OpRef,
    pub(crate) promoted: bool,
}

/// An accepted profile B loss: `(after, through]` of the fenced incarnation,
/// lost at `fenced_ns`, with a new lineage from `promoted_ns`.
#[derive(Clone, Debug)]
pub(crate) struct LossRange {
    pub(crate) database: String,
    pub(crate) incarnation: u64,
    pub(crate) after: u64,
    pub(crate) through: u64,
    pub(crate) fenced_ns: u64,
    pub(crate) promoted_ns: u64,
}

/// The reads that observed one element outside the order: how many, their
/// snapshot range, and the latest return.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Observations {
    count: u64,
    min_snapshot: u64,
    max_snapshot: u64,
    max_ret: u64,
}

impl Observations {
    pub(crate) fn add(&mut self, snapshot: u64, ret: u64) {
        if self.count == 0 {
            self.min_snapshot = snapshot;
        }
        self.count += 1;
        self.min_snapshot = self.min_snapshot.min(snapshot);
        self.max_snapshot = self.max_snapshot.max(snapshot);
        self.max_ret = self.max_ret.max(ret);
    }
}

/// The pre-scanned metadata.
#[derive(Debug, Default)]
pub(crate) struct Meta {
    pub(crate) faults: Vec<FaultWindow>,
    pub(crate) checkpoints: HashMap<String, CheckpointMeta>,
    pub(crate) final_checkpoint: HashMap<String, String>,
    pub(crate) consumers: HashMap<String, Vec<String>>,
    pub(crate) profiles: HashMap<String, Profile>,
    pub(crate) fences: Vec<FenceMeta>,
    /// Each promotion record's matched fence, by the promotion's position.
    pub(crate) promotions: HashMap<OpRef, Option<usize>>,
    pub(crate) losses: Vec<LossRange>,
    pub(crate) migrations: HashMap<String, BTreeMap<u64, u64>>,
    pub(crate) base_version: HashMap<String, u64>,
    pub(crate) first_prune_ns: Option<u64>,
}

impl Meta {
    /// Empty metadata under the manifest's profile binding.
    pub(crate) fn new(config: &Config) -> Self {
        Self {
            profiles: config
                .profiles
                .iter()
                .map(|(d, p)| (d.clone(), *p))
                .collect(),
            ..Self::default()
        }
    }

    /// Reads every file once.
    pub(crate) fn scan(
        files: &[PathBuf],
        config: &Config,
        violations: &mut Violations,
    ) -> io::Result<Self> {
        let mut meta = Self::new(config);
        let mut ignored = Violations::default();
        let mut merged = Merged::open(files, &mut ignored)?;
        while let Some(located) = merged.next(&mut ignored)? {
            if !meta.absorb(&located.record, located.at, violations) {
                break;
            }
        }
        // A complete history closes every fault window with an observed
        // recovery. One that never closes fails the history, and its window
        // shrinks to the injection, so it excuses nothing after it.
        for fault in &mut meta.faults {
            if fault.recovered_ns.is_none() {
                violations.push(Violation::new(
                    ViolationClass::MalformedHistory,
                    format!("fault {} has no recovered witness", fault.id),
                    &[fault.at],
                ));
                fault.recovered_ns = Some(fault.injected_ns);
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
            Record::Profile(p) => match self.profiles.get(&p.database) {
                Some(bound) if *bound == p.profile => {}
                Some(bound) => violations.push(Violation::new(
                    ViolationClass::ProfileMismatch,
                    format!(
                        "the history declares {} profile {:?}; the manifest binds {bound:?}",
                        p.database, p.profile
                    ),
                    &[at],
                )),
                None => violations.push(Violation::new(
                    ViolationClass::ProfileMismatch,
                    format!(
                        "the history declares {}, which the manifest does not bind",
                        p.database
                    ),
                    &[at],
                )),
            },
            Record::Fence(f) => self.fences.push(FenceMeta {
                database: f.database.clone(),
                incarnation: f.fenced_incarnation,
                after: f.follower_frontier,
                through: f.primary_head,
                fenced_ns: f.observed_ns,
                at,
                promoted: false,
            }),
            Record::Promotion(p) => {
                // The latest unmatched fence of an older incarnation.
                let matched = self
                    .fences
                    .iter()
                    .enumerate()
                    .rev()
                    .find(|(_, f)| {
                        !f.promoted
                            && f.database == p.database
                            && f.fenced_ns <= p.observed_ns
                            && f.incarnation < p.new_incarnation
                    })
                    .map(|(index, _)| index);
                self.promotions.insert(at, matched);
                if let Some(index) = matched {
                    let fence = &mut self.fences[index];
                    fence.promoted = true;
                    if self.profiles.get(&p.database) == Some(&Profile::B) {
                        self.losses.push(LossRange {
                            database: fence.database.clone(),
                            incarnation: fence.incarnation,
                            after: fence.after,
                            through: fence.through,
                            fenced_ns: fence.fenced_ns,
                            promoted_ns: p.observed_ns,
                        });
                    }
                }
            }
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
            || self.fences.len() > MAX_META
            || self.promotions.len() > MAX_META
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

    /// The lineage a record of `database` at `time_ns` belongs to: how many
    /// accepted promotions returned at or before it.
    pub(crate) fn lineage(&self, database: &str, time_ns: u64) -> u32 {
        let count = self
            .losses
            .iter()
            .filter(|loss| loss.database == database && loss.promoted_ns <= time_ns)
            .count();
        u32::try_from(count).unwrap_or(u32::MAX)
    }

    /// Whether a read of `database` in `lineage` at `snapshot` saw only what
    /// survives the promotion that ends the lineage: its snapshot is at or
    /// below that fence's follower frontier, which the new primary holds.
    pub(crate) fn survives(&self, database: &str, lineage: u32, snapshot: u64) -> bool {
        self.losses
            .iter()
            .filter(|loss| loss.database == database)
            .nth(lineage as usize)
            .is_some_and(|loss| snapshot <= loss.after)
    }

    /// Whether an unknown write invoked at `invoke_ns`, observed by reads
    /// and then absent, may have been lost to an accepted fence: it was
    /// invoked before the fence, and every read that observed it ran on the
    /// old primary before the fence above the follower frontier. A write
    /// seen at or below the frontier must survive.
    pub(crate) fn unknown_excused(
        &self,
        database: &str,
        invoke_ns: u64,
        seen: &Observations,
    ) -> bool {
        seen.count > 0
            && self.losses.iter().any(|loss| {
                loss.database == database
                    && invoke_ns <= loss.fenced_ns
                    && seen.max_ret <= loss.fenced_ns
                    && loss.after < seen.min_snapshot
                    && seen.max_snapshot <= loss.through
            })
    }

    /// Whether `database` was fenced at or before `time_ns`.
    pub(crate) fn fenced_by(&self, database: &str, time_ns: u64) -> bool {
        self.fences
            .iter()
            .any(|fence| fence.database == database && fence.fenced_ns <= time_ns)
    }

    /// Whether a contract migration of `database` was prepared at or before
    /// `time_ns`.
    pub(crate) fn migrating(&self, database: &str, time_ns: u64) -> bool {
        self.migrations
            .get(database)
            .is_some_and(|prepared| prepared.values().any(|&at| at <= time_ns))
    }

    /// Whether `database` began a new incarnation at or before `time_ns`: a
    /// restore, or an accepted promotion.
    pub(crate) fn reincarnated(&self, database: &str, time_ns: u64) -> bool {
        self.lineage(database, time_ns) > 0
            || self
                .faults
                .iter()
                .any(|fault| fault.class == FaultClass::Restore && fault.injected_ns <= time_ns)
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

    /// Whether `[invoke_ns, return_ns]` overlaps a fault window extended by
    /// `grace_ns`.
    pub(crate) fn overlaps_fault(&self, invoke_ns: u64, return_ns: u64, grace_ns: u64) -> bool {
        self.faults.iter().any(|fault| {
            fault.injected_ns <= return_ns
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
