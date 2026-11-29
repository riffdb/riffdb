//! The time-ordered checks both modes share.
//!
//! These consume records in order time with state bounded by databases,
//! nodes, consumers, one window of probe rounds per database, pending
//! faults, and the latency windows: the one-primary rule, contract-version
//! monotonicity, the result table and the scenario each error is expected
//! in, retries, recovery ceilings, latency of every attempt, causal
//! tokens, read shape, consumer checkpoints, retention, projections, sagas,
//! conservation, ANN scope and recall, checkpoints, and each fence and
//! promotion against its database's profile.

use super::classify::{Expectation, class_of, expectation, history_pruned_code};
use super::histogram::{LatencyHistogram, MAX_NS};
use super::meta::{Config, Meta};
use super::record::{
    Ann, Checkpoint, MAX_RETRIES, Profile, Promotion, Read, ReadPolicy, Record, ResultClass, Write,
};
use super::report::{OpRef, Totals, Violation, ViolationClass as V, Violations, WindowReport};
use super::stream::Located;
use std::collections::{BTreeMap, HashMap, VecDeque};

/// A sliding real-time floor: the largest version among operations that
/// returned before a given time, kept for a bounded horizon.
#[derive(Debug, Default)]
pub(crate) struct RealTimeFloor {
    entries: VecDeque<(u64, u64, OpRef)>,
    folded: Option<(u64, OpRef)>,
    folded_ret: u64,
}

impl RealTimeFloor {
    /// Adds an operation that returned at `ret` with `version`.
    pub(crate) fn contribute(&mut self, ret: u64, version: u64, at: OpRef, horizon_ns: u64) {
        let best = match self.entries.back() {
            Some(&(_, max, max_at)) if max >= version => (max, max_at),
            _ => (version, at),
        };
        self.entries.push_back((ret, best.0, best.1));
        while let Some(&(old_ret, max, max_at)) = self.entries.front() {
            if old_ret.saturating_add(horizon_ns) >= ret {
                break;
            }
            self.entries.pop_front();
            self.folded_ret = self.folded_ret.max(old_ret);
            if self.folded.is_none_or(|(v, _)| max > v) {
                self.folded = Some((max, max_at));
            }
        }
    }

    /// The largest version among operations that returned strictly before
    /// `invoke`, or `None` if none did or the answer left the horizon.
    pub(crate) fn before(&self, invoke: u64) -> Option<(u64, OpRef)> {
        let index = self.entries.partition_point(|&(ret, _, _)| ret < invoke);
        if index > 0 {
            let (_, max, at) = self.entries[index - 1];
            return Some(match self.folded {
                Some((v, folded_at)) if v > max => (v, folded_at),
                _ => (max, at),
            });
        }
        if invoke > self.folded_ret {
            return self.folded;
        }
        None
    }
}

#[derive(Default)]
struct LatencyWindow {
    histogram: LatencyHistogram,
    writes: u64,
    reads: u64,
    /// The slowest in-range operation, quoted if the window fails.
    slowest: Option<(u64, OpRef)>,
}

struct PendingRecovery {
    index: usize,
}

/// One database's open probe rounds, evicted by time: a round older than
/// the window has long been answered by every node.
#[derive(Default)]
struct ProbeRounds {
    rounds: HashMap<u64, (u32, OpRef)>,
    opened: VecDeque<(u64, u64)>,
}

/// The operation a typed error answered, and where it was sent.
struct Answered<'a> {
    op: Op,
    node: &'a str,
    database: &'a str,
    invoke_ns: u64,
    return_ns: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Op {
    Write,
    Read(ReadPolicy),
    Probe,
}

#[derive(Default)]
struct AnnAggregate {
    hits: u64,
    exact: u64,
    target_bps: u16,
    at: OpRef,
}

/// The shared time-ordered state.
pub(crate) struct Global {
    config: Config,
    known_faults: usize,
    pub(crate) totals: Totals,
    windows: BTreeMap<u64, LatencyWindow>,
    highest_incarnation: HashMap<String, (u64, OpRef)>,
    probe_rounds: HashMap<String, ProbeRounds>,
    /// Each database's current primary: the node of its latest acknowledged
    /// write or accepted probe.
    primaries: HashMap<String, String>,
    versions: HashMap<(String, String), RealTimeFloor>,
    pending_recoveries: Vec<PendingRecovery>,
    consumer_positions: HashMap<(String, String), (u64, OpRef)>,
    ann: BTreeMap<(String, String, u16), AnnAggregate>,
}

impl Global {
    pub(crate) fn new(config: Config) -> Self {
        Self {
            config,
            known_faults: 0,
            totals: Totals::default(),
            windows: BTreeMap::new(),
            highest_incarnation: HashMap::new(),
            probe_rounds: HashMap::new(),
            primaries: HashMap::new(),
            versions: HashMap::new(),
            pending_recoveries: Vec::new(),
            consumer_positions: HashMap::new(),
            ann: BTreeMap::new(),
        }
    }

    pub(crate) fn observe(&mut self, meta: &Meta, located: &Located, v: &mut Violations) {
        for index in self.known_faults..meta.faults.len() {
            if self.config.ceiling(meta.faults[index].class).is_some() {
                self.pending_recoveries.push(PendingRecovery { index });
            }
        }
        self.known_faults = meta.faults.len();
        self.totals.records += 1;
        let at = located.at;
        match &located.record {
            Record::Write(w) => self.write(meta, w, at, v),
            Record::Read(r) => self.read(meta, r, at, v),
            Record::Probe(p) => {
                self.totals.probes += 1;
                if let Some(error) = &p.error {
                    let answered = Answered {
                        op: Op::Probe,
                        node: &p.node,
                        database: &p.database,
                        invoke_ns: p.invoke_ns,
                        return_ns: p.return_ns,
                    };
                    self.error(meta, error, None, &answered, at, v);
                }
                if p.accepted {
                    self.primaries.insert(p.database.clone(), p.node.clone());
                }
                self.latency(p.invoke_ns, p.return_ns, None, at, v);
                let window_ns = self.config.window_ns;
                let rounds = self.probe_rounds.entry(p.database.clone()).or_default();
                while let Some(&(opened, round)) = rounds.opened.front() {
                    if opened.saturating_add(window_ns) >= p.invoke_ns {
                        break;
                    }
                    rounds.opened.pop_front();
                    rounds.rounds.remove(&round);
                }
                if p.accepted {
                    let entry = rounds.rounds.entry(p.round).or_insert_with(|| {
                        rounds.opened.push_back((p.return_ns, p.round));
                        (0, at)
                    });
                    entry.0 += 1;
                    if entry.0 > 1 {
                        v.push(Violation::new(
                            V::TwoPrimaries,
                            format!(
                                "probe round {} on {}: more than one node accepted",
                                p.round, p.database
                            ),
                            &[entry.1, at],
                        ));
                    }
                }
            }
            Record::Checkpoint(c) => checkpoint(c, at, v),
            Record::ConsumerPosition(c) => {
                let key = (c.database.clone(), c.consumer.clone());
                if let Some(&(previous, previous_at)) = self.consumer_positions.get(&key)
                    && c.position < previous
                {
                    v.push(Violation::new(
                        V::ConsumerPositionRegressed,
                        format!(
                            "consumer {} moved from {previous} back to {}",
                            c.consumer, c.position
                        ),
                        &[previous_at, at],
                    ));
                    return;
                }
                self.consumer_positions.insert(key, (c.position, at));
            }
            Record::Saga(s) => {
                let terminal =
                    matches!(s.state.as_str(), "completed" | "compensated" | "no_effect");
                let abandoned = s.state == "abandoned" && s.uncompensated_steps.is_some();
                if !terminal && !abandoned {
                    v.push(Violation::new(
                        V::SagaNotTerminal,
                        format!("saga {} ended {}", s.saga_id, s.state),
                        &[at],
                    ));
                }
            }
            Record::Conservation(c) => {
                if c.expected != c.observed {
                    v.push(Violation::new(
                        V::SagaConservationBroken,
                        format!(
                            "law {} at {}: expected {}, observed {}",
                            c.law, c.checkpoint, c.expected, c.observed
                        ),
                        &[at],
                    ));
                }
            }
            Record::Ann(a) => self.ann(a, at, v),
            Record::ReplicationRefusal(r) => {
                let pruned = r.reason == "history_pruned" || r.reason == history_pruned_code();
                if pruned && r.registered && r.lag_sequences <= r.hold_budget_sequences {
                    v.push(Violation::new(
                        V::HistoryPrunedWithinHoldBudget,
                        format!(
                            "follower {} lagging {} of a {}-sequence hold budget was answered \
                             history_pruned",
                            r.follower, r.lag_sequences, r.hold_budget_sequences
                        ),
                        &[at],
                    ));
                }
            }
            Record::ProjectionStatus(p) => {
                let after_prune = meta.first_prune_ns.is_some_and(|prune| prune <= p.at_ns);
                let invalid = matches!(p.lifecycle.as_str(), "invalid" | "degraded")
                    || p.failure.as_deref() == Some("missing_commit");
                if after_prune && invalid {
                    v.push(Violation::new(
                        V::ProjectionInvalidatedByPrune,
                        format!(
                            "projection {} on {} is {} after a prune",
                            p.projection, p.node, p.lifecycle
                        ),
                        &[at],
                    ));
                }
            }
            Record::Fence(f) => {
                if meta.profiles.get(&f.database) != Some(&Profile::B) {
                    v.push(Violation::new(
                        V::AcceptedLossRangeDiffers,
                        format!(
                            "a fence of {} outside profile B, which alone accepts loss",
                            f.database
                        ),
                        &[at],
                    ));
                }
            }
            Record::Promotion(p) => promotion(meta, p, at, v),
            _ => {}
        }
    }

    fn write(&mut self, meta: &Meta, w: &Write, at: OpRef, v: &mut Violations) {
        self.totals.write_attempts += 1;
        self.attempt(meta, w.attempt, w.invoke_ns, at, v);
        // Every attempt is a latency sample, whatever its result.
        self.latency(w.invoke_ns, w.return_ns, Some(true), at, v);
        if let Some(error) = &w.error {
            let answered = Answered {
                op: Op::Write,
                node: &w.node,
                database: &w.database,
                invoke_ns: w.invoke_ns,
                return_ns: w.return_ns,
            };
            self.error(meta, error, Some(w.result), &answered, at, v);
        }
        if w.result != ResultClass::Ok {
            return;
        }
        self.primaries.insert(w.database.clone(), w.node.clone());
        let incarnation = w.incarnation.unwrap_or(0);
        match self.highest_incarnation.get(&w.database) {
            Some(&(highest, highest_at)) if incarnation < highest => {
                v.push(Violation::new(
                    V::TwoPrimaries,
                    format!(
                        "a write was acknowledged under incarnation {incarnation} after one \
                         under {highest} returned"
                    ),
                    &[highest_at, at],
                ));
            }
            Some(&(highest, _)) if incarnation == highest => {}
            _ => {
                self.highest_incarnation
                    .insert(w.database.clone(), (incarnation, at));
            }
        }
        self.version(
            meta,
            &w.database,
            &w.node,
            w.contract_version,
            w.invoke_ns,
            w.return_ns,
            at,
            v,
        );
        let config = &self.config;
        self.pending_recoveries.retain(|pending| {
            let fault = &meta.faults[pending.index];
            if fault.injected_ns > w.invoke_ns {
                return true;
            }
            let ceiling = config.ceiling(fault.class).unwrap_or(u64::MAX);
            let took = w.return_ns - fault.injected_ns;
            if took > ceiling {
                v.push(Violation::new(
                    V::RecoveryCeilingExceeded,
                    format!(
                        "{:?} fault {} recovered to a first acknowledged write in {took} ns, \
                         above {ceiling} ns",
                        fault.class, fault.id
                    ),
                    &[fault.at, at],
                ));
            }
            false
        });
    }

    fn read(&mut self, meta: &Meta, r: &Read, at: OpRef, v: &mut Violations) {
        self.totals.read_attempts += 1;
        self.attempt(meta, r.attempt, r.invoke_ns, at, v);
        self.latency(r.invoke_ns, r.return_ns, Some(false), at, v);
        if let Some(error) = &r.error {
            let answered = Answered {
                op: Op::Read(r.policy),
                node: &r.node,
                database: &r.database,
                invoke_ns: r.invoke_ns,
                return_ns: r.return_ns,
            };
            self.error(meta, error, None, &answered, at, v);
        }
        if r.result != ResultClass::Ok {
            return;
        }
        self.version(
            meta,
            &r.database,
            &r.node,
            r.contract_version,
            r.invoke_ns,
            r.return_ns,
            at,
            v,
        );
        if r.policy == ReadPolicy::Causal
            && let (Some(token), Some(snapshot)) = (r.token_sequence, r.snapshot)
            && snapshot < token
        {
            v.push(Violation::new(
                V::CausalTokenNotCovered,
                format!(
                    "causal read of {} at snapshot {snapshot} below its token {token}",
                    r.key
                ),
                &[at],
            ));
        }
        if let Some(detail) = read_shape(r) {
            v.push(Violation::new(V::NonPrefixRead, detail, &[at]));
        }
    }

    /// Checks one typed error: in the closed table, classified as the table
    /// says, and answering the operation, node role, and scenario the table
    /// expects it in.
    fn error(
        &self,
        meta: &Meta,
        error: &str,
        recorded: Option<ResultClass>,
        op: &Answered<'_>,
        at: OpRef,
        v: &mut Violations,
    ) {
        if !typed(error, recorded, at, v) {
            return;
        }
        let Some(expected) = expectation(error) else {
            return;
        };
        let faulted =
            || meta.overlaps_fault(op.invoke_ns, op.return_ns, self.config.retry_grace_ns);
        let primary = self.primaries.get(op.database).map(String::as_str);
        let to_follower = primary.is_some_and(|primary| primary != op.node);
        let (fits, scope) = match expected {
            Expectation::Never => (false, ""),
            Expectation::Write => (op.op == Op::Write, " but on a write"),
            Expectation::NonPrimary => (
                matches!(op.op, Op::Write | Op::Probe) && to_follower,
                " but on a write or probe sent to a node other than the primary",
            ),
            Expectation::Fenced => (
                matches!(op.op, Op::Write | Op::Probe) && meta.fenced_by(op.database, op.return_ns),
                " but on a write or probe after its database was fenced",
            ),
            Expectation::LaggingRead => (
                matches!(op.op, Op::Read(ReadPolicy::Causal | ReadPolicy::Bounded))
                    && primary != Some(op.node)
                    && faulted(),
                " but on a causal or bounded follower read during a fault window",
            ),
            Expectation::Pruned => (
                matches!(op.op, Op::Read(_))
                    && meta
                        .first_prune_ns
                        .is_some_and(|prune| prune <= op.return_ns),
                " but on a read after a retention prune",
            ),
            Expectation::Migrating => (
                meta.migrating(op.database, op.return_ns),
                " but once a contract migration is prepared",
            ),
            Expectation::Reincarnated => (
                meta.reincarnated(op.database, op.return_ns),
                " but after a restore or accepted promotion",
            ),
            Expectation::Fault => (faulted(), " but during a fault window plus 60 s"),
        };
        if !fits {
            v.push(Violation::new(
                V::UnexpectedError,
                format!("{error} is expected nowhere{scope}"),
                &[at],
            ));
        }
    }

    fn attempt(&mut self, meta: &Meta, attempt: u8, invoke_ns: u64, at: OpRef, v: &mut Violations) {
        if attempt == 0 {
            return;
        }
        self.totals.retries += 1;
        if attempt > MAX_RETRIES {
            v.push(Violation::new(
                V::RetryBudgetExceeded,
                format!("retry {attempt} exceeds the three-retry budget"),
                &[at],
            ));
        }
        if !meta.in_fault_window(invoke_ns, self.config.retry_grace_ns) {
            v.push(Violation::new(
                V::UnexplainedRetry,
                "a retry outside every observed fault window plus 60 s",
                &[at],
            ));
        }
    }

    fn latency(
        &mut self,
        invoke: u64,
        ret: u64,
        write: Option<bool>,
        at: OpRef,
        v: &mut Violations,
    ) {
        let start = ret - ret % self.config.latency_window_ns;
        let window = self.windows.entry(start).or_default();
        match write {
            Some(true) => window.writes += 1,
            Some(false) => window.reads += 1,
            None => {}
        }
        let sample = ret - invoke;
        if window.slowest.is_none_or(|(slowest, _)| sample > slowest) && sample <= MAX_NS {
            window.slowest = Some((sample, at));
        }
        if window.histogram.record(sample).is_err() {
            v.push(Violation::new(
                V::LatencySampleOutOfRange,
                format!("a {} ns sample is outside 1 us to 120 s", ret - invoke),
                &[at],
            ));
        }
    }

    #[allow(clippy::too_many_arguments, reason = "one observation's fields")]
    fn version(
        &mut self,
        meta: &Meta,
        database: &str,
        node: &str,
        version: Option<u64>,
        invoke: u64,
        ret: u64,
        at: OpRef,
        v: &mut Violations,
    ) {
        let Some(version) = version else { return };
        let floor = self
            .versions
            .entry((database.to_owned(), node.to_owned()))
            .or_default();
        if let Some((previous, previous_at)) = floor.before(invoke)
            && version < previous
        {
            v.push(Violation::new(
                V::ContractVersionRegressed,
                format!("{node} served version {version} after {previous}"),
                &[previous_at, at],
            ));
        }
        floor.contribute(ret, version, at, self.config.window_ns);
        let base = meta.base_version.get(database).copied().unwrap_or(version);
        if version > base {
            let prepared = meta
                .migrations
                .get(database)
                .and_then(|m| m.get(&version))
                .copied();
            if prepared.is_none_or(|prepared| prepared > invoke) {
                v.push(Violation::new(
                    V::SuccessorBeforePrepared,
                    format!(
                        "version {version} observed on {node} before its members were prepared"
                    ),
                    &[at],
                ));
            }
        }
    }

    fn ann(&mut self, a: &Ann, at: OpRef, v: &mut Violations) {
        if let Some(hit) = a
            .results
            .iter()
            .find(|hit| hit.organization != a.organization)
        {
            v.push(Violation::new(
                V::AnnOutOfScope,
                format!(
                    "ANN sample {} returned {} of another organization",
                    a.query, hit.id
                ),
                &[at],
            ));
        }
        let hits = a
            .exact
            .iter()
            .filter(|exact| a.results.iter().any(|hit| &hit.id == *exact))
            .count() as u64;
        let aggregate = self
            .ann
            .entry((
                a.database.clone(),
                a.checkpoint.clone(),
                a.recall_target_bps,
            ))
            .or_insert_with(|| AnnAggregate {
                at,
                target_bps: a.recall_target_bps,
                ..AnnAggregate::default()
            });
        aggregate.hits += hits;
        aggregate.exact += a.exact.len() as u64;
    }
}

/// Checks a promotion receipt against its database's profile: a profile A
/// receipt reports RPO zero; a profile B receipt matches a fence and the
/// range derived from that fence's follower frontier, which is non-zero.
fn promotion(meta: &Meta, p: &Promotion, at: OpRef, v: &mut Violations) {
    let fence = meta
        .promotions
        .get(&at)
        .copied()
        .flatten()
        .map(|index| &meta.fences[index]);
    match (meta.profiles.get(&p.database), fence) {
        (Some(Profile::A), _) => {
            if p.rpo_sequences != 0 {
                v.push(Violation::new(
                    V::AcceptedLossRangeDiffers,
                    format!(
                        "a profile A promotion of {} reports RPO {}; quorum acknowledgement \
                         allows none",
                        p.database, p.rpo_sequences
                    ),
                    &[at],
                ));
            }
        }
        (Some(Profile::B), Some(fence)) => {
            let derived = fence.through - fence.after;
            if derived == 0 || p.applied_sequence != fence.after || p.rpo_sequences != derived {
                v.push(Violation::new(
                    V::AcceptedLossRangeDiffers,
                    format!(
                        "derived range ({}, {}] of {} sequences; receipt applied {} with RPO {}",
                        fence.after, fence.through, derived, p.applied_sequence, p.rpo_sequences
                    ),
                    &[fence.at, at],
                ));
            }
        }
        (Some(Profile::B), None) => v.push(Violation::new(
            V::AcceptedLossRangeDiffers,
            format!(
                "a profile B promotion of {} matches no earlier fence",
                p.database
            ),
            &[at],
        )),
        (None, _) => v.push(Violation::new(
            V::AcceptedLossRangeDiffers,
            format!("a promotion of {}, whose profile is undeclared", p.database),
            &[at],
        )),
    }
}

impl Global {
    pub(crate) fn finish(self, meta: &Meta, v: &mut Violations) -> (Totals, Vec<WindowReport>) {
        for fence in meta.fences.iter().filter(|fence| !fence.promoted) {
            v.push(Violation::new(
                V::AcceptedLossRangeDiffers,
                format!(
                    "a fence of {} incarnation {} has no promotion receipt and excuses nothing",
                    fence.database, fence.incarnation
                ),
                &[fence.at],
            ));
        }
        for pending in &self.pending_recoveries {
            let fault = &meta.faults[pending.index];
            v.push(Violation::new(
                V::RecoveryCeilingExceeded,
                format!(
                    "{:?} fault {} never recovered to an acknowledged write",
                    fault.class, fault.id
                ),
                &[fault.at],
            ));
        }
        for ((database, checkpoint, _), aggregate) in &self.ann {
            if aggregate.hits * 10_000 < aggregate.exact * u64::from(aggregate.target_bps) {
                v.push(Violation::new(
                    V::AnnRecallBelowTarget,
                    format!(
                        "{database} at {checkpoint}: recall {}/{} below {} bps",
                        aggregate.hits, aggregate.exact, aggregate.target_bps
                    ),
                    &[aggregate.at],
                ));
            }
        }
        let mut reports = Vec::with_capacity(self.windows.len());
        for (start, window) in self.windows {
            let faulted = meta.faulted(start, start + self.config.latency_window_ns);
            let latency = window.histogram.summary();
            if !faulted && latency.count > 0 && latency.p99_ns >= self.config.fault_free_p99_ns {
                v.push(Violation::new(
                    V::FaultFreeLatencyAboveCeiling,
                    format!("fault-free window at {start}: p99 {} ns", latency.p99_ns),
                    &window
                        .slowest
                        .map(|(_, at)| at)
                        .into_iter()
                        .collect::<Vec<_>>(),
                ));
            }
            reports.push(WindowReport {
                start_ns: start,
                faulted,
                writes: window.writes,
                reads: window.reads,
                latency,
            });
        }
        (self.totals, reports)
    }
}

/// Checks a typed error against the closed table and, for a write, the
/// recorder's class against the table's; `false` for an untyped error.
fn typed(error: &str, recorded: Option<ResultClass>, at: OpRef, v: &mut Violations) -> bool {
    match (class_of(error), recorded) {
        (None, _) => {
            v.push(Violation::new(
                V::UntypedError,
                format!("{error} is outside the closed result-class table"),
                &[at],
            ));
            return false;
        }
        (Some(expected), Some(recorded)) if expected != recorded => v.push(Violation::new(
            V::MisclassifiedError,
            format!("{error} recorded {recorded:?}; the table says {expected:?}"),
            &[at],
        )),
        _ => {}
    }
    true
}

/// The shape every read must have: the tail is the last `min(length, window)`
/// positions, contiguous and ascending.
pub(crate) fn read_shape(r: &Read) -> Option<String> {
    let length = r.length?;
    let expected = length.min(u64::from(r.window));
    if r.tail.len() as u64 != expected {
        return Some(format!(
            "read of {} returned {} tail elements; length {length} and window {} need {expected}",
            r.key,
            r.tail.len(),
            r.window
        ));
    }
    let first = length - expected + 1;
    for (index, entry) in r.tail.iter().enumerate() {
        if entry.position != first + index as u64 {
            return Some(format!(
                "read of {} has position {} where the prefix order needs {}",
                r.key,
                entry.position,
                first + index as u64
            ));
        }
    }
    None
}

fn checkpoint(c: &Checkpoint, at: OpRef, v: &mut Violations) {
    let applied = c.nodes[0].applied_sequence;
    if c.reached_ns - c.started_ns > c.bound_ns
        || c.nodes.iter().any(|node| node.applied_sequence != applied)
    {
        v.push(Violation::new(
            V::CheckpointNotReached,
            format!(
                "checkpoint {}: live nodes did not reach one applied sequence in bound",
                c.id
            ),
            &[at],
        ));
    }
    if c.nodes
        .iter()
        .any(|node| node.content_digest != c.nodes[0].content_digest)
    {
        v.push(Violation::new(
            V::ReplicaDigestsDiffer,
            format!("checkpoint {}: content digests differ", c.id),
            &[at],
        ));
    }
    for node in &c.nodes {
        for projection in &node.projections {
            if projection.digest != projection.recomputed_digest {
                v.push(Violation::new(
                    V::ProjectionDiffers,
                    format!(
                        "checkpoint {}: projection {} on {} differs from its recomputation",
                        c.id, projection.name, node.node
                    ),
                    &[at],
                ));
            }
        }
    }
}
