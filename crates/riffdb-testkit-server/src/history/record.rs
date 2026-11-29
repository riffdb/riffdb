//! The versioned history record format, `riffdb.multi-node-endurance-history/v1`.
//!
//! A history file is UTF-8 JSON Lines. Its first line is a [`Header`] naming
//! the worker, its language, the clock, and a [`ClockAnchor`] pairing that
//! clock with the wall clock; every later line is one record.
//! Every time is nanoseconds of the load machine's `CLOCK_MONOTONIC`, the one
//! clock the Rust, Go, TypeScript, and Python recorders share. A recorder
//! writes a record when its operation returns, taking the return time under
//! the lock that orders its writes, so each file is in return-time order.
//!
//! Records hold only what public responses and supported export carry: no
//! credential, no leadership epoch, no server-side observation.

use serde::{Deserialize, Serialize};

/// The schema string every header carries.
pub const HISTORY_SCHEMA: &str = "riffdb.multi-node-endurance-history/v1";
/// The clock every header names.
pub const HISTORY_CLOCK: &str = "linux-clock-monotonic-ns";
/// The longest accepted line, in bytes.
pub const MAX_LINE_BYTES: usize = 1 << 20;
/// The longest tail window a per-key read may return.
pub const MAX_TAIL: usize = 256;
/// The most elements one log or outbox chunk may carry.
pub const MAX_CHUNK: usize = 4096;
/// The longest accepted name, identifier, key, or element.
pub const MAX_NAME: usize = 128;
/// The most retries (attempts after the first) one logical operation may make.
pub const MAX_RETRIES: u8 = 3;
/// The most nodes one checkpoint may name.
pub const MAX_NODES: usize = 16;
/// The most projections one checkpoint node may report.
pub const MAX_PROJECTIONS: usize = 64;
/// The most hits or exact neighbours one ANN sample may carry.
pub const MAX_ANN: usize = 256;

/// A recorder's language.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    /// The Rust worker and the orchestrator.
    Rust,
    /// The Go worker through the driver host.
    Go,
    /// The TypeScript worker through the driver host.
    Typescript,
    /// The Python worker through the driver host.
    Python,
}

/// The first line of every history file.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Header {
    /// Always [`HISTORY_SCHEMA`].
    pub schema: String,
    /// The worker's unique name.
    pub worker: String,
    /// The worker's language.
    pub language: Language,
    /// Always [`HISTORY_CLOCK`].
    pub clock: String,
    /// The recorder's clock anchor, read when the file was created.
    pub anchor: ClockAnchor,
}

/// One paired reading of the shared monotonic clock and the wall clock, taken
/// at the same instant: it places the history's monotonic times on the Unix
/// timeline that action results, phases, and provider records use.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClockAnchor {
    /// Nanoseconds of [`HISTORY_CLOCK`].
    pub monotonic_ns: u64,
    /// Unix nanoseconds of the wall clock at the same instant.
    pub unix_ns: u64,
}

impl ClockAnchor {
    /// `monotonic_ns` on the wall clock, in Unix milliseconds; `None` if it
    /// falls before the epoch or past the representable range.
    #[must_use]
    pub fn unix_ms(&self, monotonic_ns: u64) -> Option<u64> {
        let unix =
            i128::from(self.unix_ns) + i128::from(monotonic_ns) - i128::from(self.monotonic_ns);
        u64::try_from(unix / 1_000_000).ok()
    }

    /// The wall clock's offset from the monotonic clock, nanoseconds.
    #[must_use]
    pub fn offset_ns(&self) -> i128 {
        i128::from(self.unix_ns) - i128::from(self.monotonic_ns)
    }
}

/// The result class of one attempt.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultClass {
    /// The response was a success.
    Ok,
    /// A typed error that guarantees no commit.
    Failed,
    /// A typed error after which the commit is unknown.
    Unknown,
}

/// The consistency policy a per-key read ran under.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadPolicy {
    /// A default (admission-head) read on the primary: linearizable.
    Primary,
    /// A read after the commit its token names.
    Causal,
    /// A read within a bounded lag.
    Bounded,
    /// Whatever the serving node has applied.
    Available,
}

/// One attempt of a per-key append.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Write {
    /// The logical operation, unique within its worker; retries share it.
    pub op: String,
    /// 0 for the first attempt, then one per outer retry.
    pub attempt: u8,
    /// When the attempt was invoked.
    pub invoke_ns: u64,
    /// When the attempt returned.
    pub return_ns: u64,
    /// The addressed node's slot name.
    pub node: String,
    /// The database name.
    pub database: String,
    /// The per-key log.
    pub key: String,
    /// The globally unique element this operation appends.
    pub element: String,
    /// The caller-chosen idempotency key.
    pub idempotency_key: String,
    /// Lowercase hex SHA-256 of the canonical command input.
    pub input_digest: String,
    /// The attempt's result class.
    pub result: ResultClass,
    /// The typed error code, for `failed` and `unknown`.
    pub error: Option<String>,
    /// The returned commit sequence, for `ok`.
    pub commit_sequence: Option<u64>,
    /// The returned history incarnation, for `ok`.
    pub incarnation: Option<u64>,
    /// The returned contract version, for `ok`.
    pub contract_version: Option<u64>,
    /// Whether the response replayed a stored outcome.
    pub replayed: bool,
    /// Lowercase hex SHA-256 of the returned outcome, for `ok`.
    pub outcome_digest: Option<String>,
    /// The element's position, when the outcome returns it.
    pub position: Option<u64>,
}

/// One element of a read's tail window.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TailEntry {
    /// The element's 1-based position in its key's log.
    pub position: u64,
    /// The element.
    pub element: String,
}

/// One attempt of a per-key read: the log's length and a bounded tail window
/// at one snapshot.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Read {
    /// The logical operation, unique within its worker.
    pub op: String,
    /// 0 for the first attempt, then one per outer retry.
    pub attempt: u8,
    /// When the attempt was invoked.
    pub invoke_ns: u64,
    /// When the attempt returned.
    pub return_ns: u64,
    /// The addressed node's slot name.
    pub node: String,
    /// The database name.
    pub database: String,
    /// The per-key log.
    pub key: String,
    /// The consistency policy.
    pub policy: ReadPolicy,
    /// The commit sequence a causal read's token covers.
    pub token_sequence: Option<u64>,
    /// `ok` or `failed`; a read has no effect to be unknown about.
    pub result: ResultClass,
    /// The typed error code, for `failed`.
    pub error: Option<String>,
    /// The snapshot sequence (application head) the read ran at, for `ok`.
    pub snapshot: Option<u64>,
    /// The returned contract version, for `ok`.
    pub contract_version: Option<u64>,
    /// The log's length at the snapshot, for `ok`.
    pub length: Option<u64>,
    /// The tail window the read requested.
    pub window: u16,
    /// The returned tail, in ascending position order.
    pub tail: Vec<TailEntry>,
}

/// One probe write in a one-primary round, addressed to one node.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Probe {
    /// The probe round; every node is probed once per round.
    pub round: u64,
    /// The addressed node.
    pub node: String,
    /// The database name.
    pub database: String,
    /// When the probe was invoked.
    pub invoke_ns: u64,
    /// When the probe returned.
    pub return_ns: u64,
    /// Whether the node accepted the write.
    pub accepted: bool,
    /// The returned incarnation, when accepted.
    pub incarnation: Option<u64>,
    /// The typed refusal, when refused.
    pub error: Option<String>,
}

/// A fault's class, which selects its recovery ceiling.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultClass {
    /// An automatic failover; 60 s ceiling.
    Failover,
    /// A switchover pause; 30 s ceiling.
    Switchover,
    /// A primary restart; 120 s ceiling.
    Restart,
    /// A restore into an empty replacement; 480 s ceiling.
    Restore,
    /// An online retention prune.
    Prune,
    /// Any other injected fault (partition, delay, stall, kill, clock, ...).
    Other,
}

/// The orchestrator's record of a fault injection.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Fault {
    /// The fault's identifier.
    pub id: String,
    /// Its class.
    pub class: FaultClass,
    /// When the fault was injected.
    pub injected_ns: u64,
}

/// The orchestrator's record of a fault's recovered witness.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Recovered {
    /// The fault's identifier.
    pub id: String,
    /// When the recovered witness was observed.
    pub recovered_ns: u64,
}

/// One projection's digest and its independent recomputation on one node.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionDigest {
    /// The projection's name.
    pub name: String,
    /// Digest of the node's served projection.
    pub digest: String,
    /// Digest of the recomputation from that node's export.
    pub recomputed_digest: String,
}

/// One node's state at a quiescent checkpoint.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointNode {
    /// The node's slot name.
    pub node: String,
    /// The applied sequence the node reached.
    pub applied_sequence: u64,
    /// Digest of the node's exported authoritative content.
    pub content_digest: String,
    /// Projection digests and recomputations.
    pub projections: Vec<ProjectionDigest>,
}

/// A quiescent checkpoint: every writer paused and consumers drained.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    /// The checkpoint's identifier.
    pub id: String,
    /// The database name.
    pub database: String,
    /// When the writers were paused.
    pub started_ns: u64,
    /// When every live node had reached the common applied sequence.
    pub reached_ns: u64,
    /// The frozen bound on `reached_ns - started_ns`.
    pub bound_ns: u64,
    /// Whether this is the run's final checkpoint, whose logs are the order.
    #[serde(rename = "final")]
    pub final_checkpoint: bool,
    /// Every live node.
    pub nodes: Vec<CheckpointNode>,
}

/// A chunk of one key's full log on one node at a checkpoint, from export.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LogChunk {
    /// The checkpoint's identifier.
    pub checkpoint: String,
    /// The node.
    pub node: String,
    /// The database name.
    pub database: String,
    /// The key.
    pub key: String,
    /// 0-based index of the chunk's first element; positions are 1-based.
    pub offset: u64,
    /// The key's full log length on that node.
    pub length: u64,
    /// The elements at positions `offset + 1 ..`.
    pub elements: Vec<String>,
}

/// The consumers every committed event intent must reach.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Consumers {
    /// The database name.
    pub database: String,
    /// The consumer names.
    pub names: Vec<String>,
}

/// A committed event intent, from the events export.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EventIntent {
    /// The database name.
    pub database: String,
    /// The event identifier.
    pub event_id: String,
    /// The commit that recorded it.
    pub commit_sequence: u64,
}

/// A consumer applying an event's effect (not a deduplicated redelivery).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Effect {
    /// The database name.
    pub database: String,
    /// The consumer.
    pub consumer: String,
    /// The event.
    pub event_id: String,
    /// When the effect was applied.
    pub at_ns: u64,
}

/// A consumer checkpoint observation from consumer status.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConsumerPosition {
    /// The database name.
    pub database: String,
    /// The consumer.
    pub consumer: String,
    /// The node that answered.
    pub node: String,
    /// The consumer's checkpoint position.
    pub position: u64,
    /// When it was observed.
    pub at_ns: u64,
}

/// A chunk of the outbox rows present at a checkpoint.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OutboxChunk {
    /// The checkpoint's identifier.
    pub checkpoint: String,
    /// The database name.
    pub database: String,
    /// The event identifiers of the rows.
    pub event_ids: Vec<String>,
}

/// A saga's state at the end of the run.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Saga {
    /// The database name.
    pub database: String,
    /// The saga identity.
    pub saga_id: String,
    /// The public saga state.
    pub state: String,
    /// For an abandoned saga, the uncompensated steps it recorded.
    pub uncompensated_steps: Option<Vec<String>>,
    /// When it was observed.
    pub at_ns: u64,
}

/// A conservation law's totals at a checkpoint, from export.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Conservation {
    /// The database name.
    pub database: String,
    /// The law's name.
    pub law: String,
    /// The checkpoint's identifier.
    pub checkpoint: String,
    /// The conserved total.
    pub expected: i64,
    /// The observed total.
    pub observed: i64,
}

/// One ANN result.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AnnHit {
    /// The returned row.
    pub id: String,
    /// The row's organization.
    pub organization: String,
}

/// One sampled ANN query and its exact recomputation from export.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Ann {
    /// The database name.
    pub database: String,
    /// The sample's identifier.
    pub query: String,
    /// The serving node.
    pub node: String,
    /// The caller's organization.
    pub organization: String,
    /// The checkpoint the sample belongs to.
    pub checkpoint: String,
    /// The declared recall target in basis points.
    pub recall_target_bps: u16,
    /// The returned rows.
    pub results: Vec<AnnHit>,
    /// The exact nearest rows recomputed from export.
    pub exact: Vec<String>,
}

/// A replication refusal a follower observed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationRefusal {
    /// The database name.
    pub database: String,
    /// The follower's slot name.
    pub follower: String,
    /// The typed refusal reason, such as `history_pruned`.
    pub reason: String,
    /// Whether the follower held a registration.
    pub registered: bool,
    /// The follower's lag behind the primary head, in sequences.
    pub lag_sequences: u64,
    /// The registration's hold budget, in sequences.
    pub hold_budget_sequences: u64,
    /// When it was observed.
    pub at_ns: u64,
}

/// A projection status observation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionStatus {
    /// The database name.
    pub database: String,
    /// The node.
    pub node: String,
    /// The projection.
    pub projection: String,
    /// The public lifecycle: `building`, `catching_up`, `ready`, `degraded`,
    /// `rebuilding`, or `invalid`.
    pub lifecycle: String,
    /// The public failure code, if any, such as `missing_commit`.
    pub failure: Option<String>,
    /// When it was observed.
    pub at_ns: u64,
}

/// A profile B fence: the follower frontier observed before it and the head
/// the fence response reported.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Fence {
    /// The database name.
    pub database: String,
    /// The fenced primary's incarnation.
    pub fenced_incarnation: u64,
    /// The follower's applied frontier observed before the fence.
    pub follower_frontier: u64,
    /// The fenced primary's head.
    pub primary_head: u64,
    /// When the fence returned.
    pub observed_ns: u64,
}

/// A promotion receipt.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Promotion {
    /// The database name.
    pub database: String,
    /// The incarnation the promotion minted.
    pub new_incarnation: u64,
    /// The receipt's applied sequence.
    pub applied_sequence: u64,
    /// The receipt's RPO, as the exact sequence delta at fencing.
    pub rpo_sequences: u64,
    /// When the promotion returned.
    pub observed_ns: u64,
}

/// The endurance profile a database runs under (ADR-0385 decisions 3 and 4).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    /// Quorum acknowledgement under a control plane: RPO is zero, so no fence
    /// or promotion ever excuses a missing acknowledged write.
    A,
    /// Local acknowledgement with direct fencing and accepted-loss promotion:
    /// the only profile with an accepted-loss range.
    B,
}

/// The orchestrator's declaration of a database's profile.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseProfile {
    /// The database name.
    pub database: String,
    /// Its profile.
    pub profile: Profile,
}

/// A same-key outcome lookup (SPEC 7.6), as the public lookup answered it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Lookup {
    /// The answering node.
    pub node: String,
    /// The database name.
    pub database: String,
    /// The looked-up idempotency key.
    pub idempotency_key: String,
    /// When the lookup was invoked.
    pub invoke_ns: u64,
    /// When the lookup returned.
    pub return_ns: u64,
    /// Whether a stored outcome was found.
    pub found: bool,
    /// The stored outcome's commit sequence, when found.
    pub commit_sequence: Option<u64>,
    /// Lowercase hex SHA-256 of the stored outcome, when found.
    pub outcome_digest: Option<String>,
}

/// A successor contract version whose required members the durable migration
/// status showed prepared.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Migration {
    /// The database name.
    pub database: String,
    /// The successor version.
    pub contract_version: u64,
    /// When the status showed the required members prepared.
    pub prepared_ns: u64,
}

/// One completed step of the manifest's history phase (ADR-0399 decision
/// 11), on the load machine's monotonic clock like every operation: the
/// validator counts the history-phase operations and places the measured
/// window from these and the operations' own times.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    /// The database name.
    pub database: String,
    /// The step, as the manifest names it (`seed_and_run`, `promotion`, ...).
    pub step: String,
    /// When the step began.
    pub started_ns: u64,
    /// When the step was observed complete.
    pub ended_ns: u64,
}

/// One history line.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    /// The file header.
    Header(Header),
    /// A per-key append attempt.
    Write(Write),
    /// A per-key read attempt.
    Read(Read),
    /// A one-primary probe.
    Probe(Probe),
    /// A fault injection.
    Fault(Fault),
    /// A fault's recovered witness.
    Recovered(Recovered),
    /// A quiescent checkpoint.
    Checkpoint(Checkpoint),
    /// A checkpoint log chunk.
    Log(LogChunk),
    /// The declared consumers.
    Consumers(Consumers),
    /// A committed event intent.
    EventIntent(EventIntent),
    /// A consumer effect.
    Effect(Effect),
    /// A consumer checkpoint observation.
    ConsumerPosition(ConsumerPosition),
    /// A checkpoint outbox chunk.
    Outbox(OutboxChunk),
    /// A saga's end state.
    Saga(Saga),
    /// A conservation law's totals.
    Conservation(Conservation),
    /// An ANN sample.
    Ann(Ann),
    /// A replication refusal.
    ReplicationRefusal(ReplicationRefusal),
    /// A projection status.
    ProjectionStatus(ProjectionStatus),
    /// A profile B fence.
    Fence(Fence),
    /// A promotion receipt.
    Promotion(Promotion),
    /// A prepared successor version.
    Migration(Migration),
    /// A database's declared profile.
    Profile(DatabaseProfile),
    /// A same-key outcome lookup.
    Lookup(Lookup),
    /// A completed history-phase step.
    Step(Step),
}

impl Record {
    /// The time that orders this record within its file, if it carries one.
    #[must_use]
    pub const fn order_ns(&self) -> Option<u64> {
        match self {
            Self::Write(r) => Some(r.return_ns),
            Self::Read(r) => Some(r.return_ns),
            Self::Probe(r) => Some(r.return_ns),
            Self::Fault(r) => Some(r.injected_ns),
            Self::Recovered(r) => Some(r.recovered_ns),
            Self::Checkpoint(r) => Some(r.reached_ns),
            Self::Effect(r) => Some(r.at_ns),
            Self::ConsumerPosition(r) => Some(r.at_ns),
            Self::Saga(r) => Some(r.at_ns),
            Self::ReplicationRefusal(r) => Some(r.at_ns),
            Self::ProjectionStatus(r) => Some(r.at_ns),
            Self::Fence(r) => Some(r.observed_ns),
            Self::Promotion(r) => Some(r.observed_ns),
            Self::Migration(r) => Some(r.prepared_ns),
            Self::Lookup(r) => Some(r.return_ns),
            Self::Step(r) => Some(r.ended_ns),
            Self::Header(_)
            | Self::Profile(_)
            | Self::Log(_)
            | Self::Consumers(_)
            | Self::EventIntent(_)
            | Self::Outbox(_)
            | Self::Conservation(_)
            | Self::Ann(_) => None,
        }
    }

    /// Checks the record's bounds and field relations.
    ///
    /// # Errors
    ///
    /// Returns a bounded description of the first malformed field.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            Self::Header(h) => {
                name(&h.worker, "worker")?;
                if h.schema != HISTORY_SCHEMA {
                    return Err("header names another schema".into());
                }
                if h.clock != HISTORY_CLOCK {
                    return Err("header names another clock".into());
                }
                if h.anchor.monotonic_ns == 0 || h.anchor.unix_ns == 0 {
                    return Err("header carries no clock anchor".into());
                }
                Ok(())
            }
            Self::Write(w) => validate_write(w),
            Self::Read(r) => validate_read(r),
            Self::Probe(p) => {
                name(&p.node, "node")?;
                name(&p.database, "database")?;
                interval(p.invoke_ns, p.return_ns)?;
                if p.accepted != p.incarnation.is_some() || p.accepted == p.error.is_some() {
                    return Err("probe acceptance disagrees with its fields".into());
                }
                optional_name(p.error.as_deref(), "error")
            }
            Self::Fault(f) => name(&f.id, "fault id"),
            Self::Recovered(r) => name(&r.id, "fault id"),
            Self::Checkpoint(c) => validate_checkpoint(c),
            Self::Log(l) => {
                for (field, value) in [
                    ("checkpoint", &l.checkpoint),
                    ("node", &l.node),
                    ("database", &l.database),
                    ("key", &l.key),
                ] {
                    name(value, field)?;
                }
                bounded(l.elements.len(), MAX_CHUNK, "log chunk")?;
                let end = l
                    .offset
                    .checked_add(l.elements.len() as u64)
                    .ok_or("log chunk overflows")?;
                if end > l.length {
                    return Err("log chunk runs past its length".into());
                }
                l.elements.iter().try_for_each(|e| name(e, "element"))
            }
            Self::Consumers(c) => {
                name(&c.database, "database")?;
                bounded(c.names.len(), MAX_NODES * 4, "consumers")?;
                c.names.iter().try_for_each(|n| name(n, "consumer"))
            }
            Self::EventIntent(e) => {
                name(&e.database, "database")?;
                name(&e.event_id, "event")
            }
            Self::Effect(e) => {
                name(&e.database, "database")?;
                name(&e.consumer, "consumer")?;
                name(&e.event_id, "event")
            }
            Self::ConsumerPosition(c) => {
                name(&c.database, "database")?;
                name(&c.consumer, "consumer")?;
                name(&c.node, "node")
            }
            Self::Outbox(o) => {
                name(&o.checkpoint, "checkpoint")?;
                name(&o.database, "database")?;
                bounded(o.event_ids.len(), MAX_CHUNK, "outbox chunk")?;
                o.event_ids.iter().try_for_each(|e| name(e, "event"))
            }
            Self::Saga(s) => {
                name(&s.database, "database")?;
                name(&s.saga_id, "saga")?;
                name(&s.state, "saga state")?;
                if let Some(steps) = &s.uncompensated_steps {
                    bounded(steps.len(), MAX_NODES * 4, "uncompensated steps")?;
                    steps.iter().try_for_each(|n| name(n, "step"))?;
                }
                Ok(())
            }
            Self::Conservation(c) => {
                name(&c.database, "database")?;
                name(&c.law, "law")?;
                name(&c.checkpoint, "checkpoint")
            }
            Self::Ann(a) => {
                for (field, value) in [
                    ("database", &a.database),
                    ("query", &a.query),
                    ("node", &a.node),
                    ("organization", &a.organization),
                    ("checkpoint", &a.checkpoint),
                ] {
                    name(value, field)?;
                }
                bounded(a.results.len(), MAX_ANN, "ANN results")?;
                bounded(a.exact.len(), MAX_ANN, "ANN exact rows")?;
                if a.recall_target_bps > 10_000 {
                    return Err("recall target above 10000 bps".into());
                }
                a.results.iter().try_for_each(|h| {
                    name(&h.id, "ANN row")?;
                    name(&h.organization, "organization")
                })?;
                a.exact.iter().try_for_each(|e| name(e, "ANN row"))
            }
            Self::ReplicationRefusal(r) => {
                name(&r.database, "database")?;
                name(&r.follower, "follower")?;
                name(&r.reason, "reason")
            }
            Self::ProjectionStatus(p) => {
                name(&p.database, "database")?;
                name(&p.node, "node")?;
                name(&p.projection, "projection")?;
                match p.lifecycle.as_str() {
                    "building" | "catching_up" | "ready" | "degraded" | "rebuilding"
                    | "invalid" => {}
                    _ => return Err("unknown projection lifecycle".into()),
                }
                optional_name(p.failure.as_deref(), "failure")
            }
            Self::Fence(f) => {
                name(&f.database, "database")?;
                if f.follower_frontier > f.primary_head {
                    return Err("follower frontier above the fenced head".into());
                }
                Ok(())
            }
            Self::Promotion(p) => name(&p.database, "database"),
            Self::Migration(m) => name(&m.database, "database"),
            Self::Profile(p) => name(&p.database, "database"),
            Self::Step(s) => {
                name(&s.database, "database")?;
                name(&s.step, "step")?;
                interval(s.started_ns, s.ended_ns)
            }
            Self::Lookup(l) => {
                name(&l.node, "node")?;
                name(&l.database, "database")?;
                name(&l.idempotency_key, "idempotency key")?;
                interval(l.invoke_ns, l.return_ns)?;
                if l.found != l.commit_sequence.is_some() || l.found != l.outcome_digest.is_some() {
                    return Err(
                        "a lookup's fields disagree with whether it found an outcome".into(),
                    );
                }
                l.outcome_digest
                    .as_deref()
                    .map_or(Ok(()), |d| hex_digest(d, "outcome digest"))
            }
        }
    }
}

fn validate_write(w: &Write) -> Result<(), String> {
    for (field, value) in [
        ("op", &w.op),
        ("node", &w.node),
        ("database", &w.database),
        ("key", &w.key),
        ("element", &w.element),
        ("idempotency key", &w.idempotency_key),
    ] {
        name(value, field)?;
    }
    interval(w.invoke_ns, w.return_ns)?;
    hex_digest(&w.input_digest, "input digest")?;
    match w.result {
        ResultClass::Ok => {
            if w.error.is_some()
                || w.commit_sequence.is_none()
                || w.incarnation.is_none()
                || w.contract_version.is_none()
            {
                return Err("an ok write needs its sequence, incarnation, and version".into());
            }
            let digest = w
                .outcome_digest
                .as_deref()
                .ok_or("an ok write needs its outcome")?;
            hex_digest(digest, "outcome digest")
        }
        ResultClass::Failed | ResultClass::Unknown => {
            if w.commit_sequence.is_some() || w.outcome_digest.is_some() || w.replayed {
                return Err("a failed or unknown write carries a success field".into());
            }
            let error = w
                .error
                .as_deref()
                .ok_or("a failed or unknown write needs its error")?;
            name(error, "error")
        }
    }
}

fn validate_read(r: &Read) -> Result<(), String> {
    for (field, value) in [
        ("op", &r.op),
        ("node", &r.node),
        ("database", &r.database),
        ("key", &r.key),
    ] {
        name(value, field)?;
    }
    interval(r.invoke_ns, r.return_ns)?;
    if r.policy == ReadPolicy::Causal && r.token_sequence.is_none() {
        return Err("a causal read needs its token".into());
    }
    bounded(r.tail.len(), MAX_TAIL, "tail")?;
    if usize::from(r.window) > MAX_TAIL || r.window == 0 {
        return Err("read window outside 1..=256".into());
    }
    match r.result {
        ResultClass::Ok => {
            if r.error.is_some()
                || r.snapshot.is_none()
                || r.length.is_none()
                || r.contract_version.is_none()
            {
                return Err("an ok read needs its snapshot, length, and version".into());
            }
            r.tail.iter().try_for_each(|t| name(&t.element, "element"))
        }
        ResultClass::Failed => {
            if r.length.is_some() || !r.tail.is_empty() {
                return Err("a failed read carries a result".into());
            }
            name(
                r.error.as_deref().ok_or("a failed read needs its error")?,
                "error",
            )
        }
        ResultClass::Unknown => Err("a read cannot be unknown".into()),
    }
}

fn validate_checkpoint(c: &Checkpoint) -> Result<(), String> {
    name(&c.id, "checkpoint")?;
    name(&c.database, "database")?;
    interval(c.started_ns, c.reached_ns)?;
    if c.nodes.is_empty() {
        return Err("a checkpoint needs a node".into());
    }
    bounded(c.nodes.len(), MAX_NODES, "checkpoint nodes")?;
    for node in &c.nodes {
        name(&node.node, "node")?;
        name(&node.content_digest, "content digest")?;
        bounded(node.projections.len(), MAX_PROJECTIONS, "projections")?;
        for projection in &node.projections {
            name(&projection.name, "projection")?;
            name(&projection.digest, "projection digest")?;
            name(&projection.recomputed_digest, "projection digest")?;
        }
    }
    Ok(())
}

fn name(value: &str, field: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > MAX_NAME || value.chars().any(char::is_control) {
        return Err(format!(
            "{field} is empty, too long, or has a control character"
        ));
    }
    Ok(())
}

fn optional_name(value: Option<&str>, field: &str) -> Result<(), String> {
    value.map_or(Ok(()), |value| name(value, field))
}

fn bounded(len: usize, max: usize, field: &str) -> Result<(), String> {
    if len > max {
        return Err(format!("{field} has more than {max} entries"));
    }
    Ok(())
}

fn interval(invoke: u64, ret: u64) -> Result<(), String> {
    if invoke > ret {
        return Err("returned before it was invoked".into());
    }
    Ok(())
}

fn hex_digest(value: &str, field: &str) -> Result<(), String> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(format!("{field} is not 64 lowercase hex digits"));
    }
    Ok(())
}
