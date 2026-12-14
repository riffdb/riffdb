//! A seeded explored-schedule model of the ADR-0387 binding (CPC-004): real
//! time, per-node clocks and a lossy network, over the protocol rules of the
//! annex.
//!
//! `control_plane_model.rs` explores task interleavings of fixed scenarios
//! under Shuttle; `control_plane_report_lock.rs` explores the acknowledgement
//! and report lock. This model explores schedules in real time instead: a
//! discrete-event simulation whose every choice (message delay, loss and
//! order, partitions, pauses, kills, restarts, leadership transfers,
//! membership phases with the barrier, policy changes, prepared cutovers,
//! writes, and each node's clock rate) is drawn from a frozen seed. Up to
//! five nodes run the rules the annex states, not the library:
//!
//! - Raft with pre-vote, the leader lease on followers (`election_timeout_max`
//!   = L, credited at each heartbeat), the authorised transfer that disables
//!   every follower's lease, the self-vote held back by the node's own lease
//!   (OpenRaft's `election_deadline`), joint configurations taking effect when
//!   appended, a commit rule over every configuration, and `Engine::startup`'s
//!   restart rules (a follower of a committed vote renews its leader's lease
//!   for a full period; a former leader demotes its vote);
//! - decision 5's admission: leader at t, its own applied designation at
//!   base + t, the vote cell at that epoch, the store's lineage epoch at that
//!   epoch, and the data lease, closed before a transfer is sent;
//! - decision 7's data lease, `t_s + L(1 − ρ)/(1 + ρ) − L/100` on
//!   `CLOCK_BOOTTIME`, credited only from the send stamp of a heartbeat round
//!   acknowledged within the RPC timeout by a majority of every configuration,
//!   and the ReadIndex confirmation of local-acknowledgement releases;
//! - annex 4.1: a member applies no newly received frame below its vote and
//!   acknowledges a durable frame only while its vote maps to the frame's
//!   epoch; the primary counts acknowledgements of its own epoch per
//!   configuration and rechecks its vote cell after durability;
//! - annex 4.2 and ADR-0402: sealed reports from a majority of every
//!   configuration, ranked by (epoch, sequence) of the last durable received
//!   frame, with no lineage test reordering them (ADR-0408 decision 1), then
//!   the prepared-cutover rank only among reports of equal (epoch, sequence,
//!   hash); the tied latest designee preferred, a transfer to a report ahead
//!   or tied latest, and the drain before the designation;
//! - ADR-0403's epoch step for `Continue` and ADR-0405's `Fork` promotion
//!   with its frozen check, its evidence refused when a ranked report is
//!   above the anchor (decision 1), and crash completion;
//! - annex 4.4's membership phases and barrier, whose target is the highest
//!   sequence quorum-acknowledged before it starts, after 4.10's wait for an
//!   activated cutover to be quorum-acknowledged, 4.8's policy governing its
//!   designation's epoch, and 4.6's suffix truncation past the fork point
//!   only when every suffix epoch was designated under quorum.
//!
//! The checker reads ground truth the nodes cannot: the real time, every
//! frame ever written and every released commit. Within the clock bound it
//! asserts, at every step:
//!
//! - one writer per epoch: admission, and every frame of epoch E written by
//!   E's committed designee;
//! - no two nodes admitting writes at overlapping real times;
//! - every designee holding every released commit (quorum, ReadIndex-confirmed
//!   local and activated cutovers), and K + 1 holders meeting every majority
//!   of each configuration a quorum release counts;
//! - the designee at or above every report its designation used by (epoch,
//!   sequence), with no lineage test reordering reports (ADR-0408 decision 1);
//! - the prepared-cutover rank ordering only reports of equal (epoch,
//!   sequence, hash);
//! - a transfer target designating at the report it was ranked at (frozen
//!   frontier);
//! - no truncation removing a released commit;
//! - a node's reported epoch being the latest boundary of its history.
//!
//! The two schedules that broke decision 6(d) under the annex's earlier
//! rules (lineage precedence, and the primary counted as a holder in a
//! configuration it is not a voter of) are pinned by seed and are negative
//! controls (`Variant::LineagePrecedence`,
//! `Variant::PrimaryCountedOutsideConfiguration`); ADR-0408 restated both.
//!
//! Beyond the bound every property but real-time exclusion is asserted, and
//! real-time overlap must be reached in some run, which shows the bound is
//! load-bearing and the checker live. Each property has a negative control
//! whose broken rule is caught within the budget by exactly its assertion,
//! and each has per-run non-vacuity counters showing the state it guards was
//! reached. Fault shapes strike at chosen moments (a primary cut off just
//! after a transfer or a configuration, a designee before its designation
//! commits, a voter cut from the primary before the primary is cut from the
//! rest); `GROWTH` and `LEASE_RACE` concentrate the schedules two controls
//! need. `RIFFDB_CONTROL_PLANE_MODEL_SEEDS` multiplies the seed budget for a
//! heavier run; `RIFFDB_CONTROL_PLANE_MODEL_REPLAY` replays one seed with its
//! trace.
// req: CPC-004, CPC-005, CPC-006, CPC-008, CPC-009

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use riffdb_sim::SplitMix64;

type Id = usize;

/// Nodes 0 to 2 start as voters, 3 as a learner, 4 as a spare.
const NODES: usize = 5;
const MAX_VOTERS: usize = 5;
const MS: u64 = 1_000;
/// L, `lease_duration_ms`, OpenRaft's `election_timeout_max` (microseconds).
const LEASE: u64 = 2_000 * MS;
const ELECTION_MIN: u64 = 1_000 * MS;
const HEARTBEAT: u64 = 250 * MS;
/// ρ, `max_clock_rate_error_ppm`.
const RHO: i64 = 50_000;
const PPM: i64 = 1_000_000;
const TICK: u64 = 5 * MS;
const MAX_WRITES: u64 = 400;
const STREAM_BATCH: u64 = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Variant {
    Correct,
    /// The data lease runs a full L from its stamp, with no clock-bound
    /// factor or margin.
    LeaseWithoutMargin,
    /// The lease is credited from the time the quorum acknowledgement
    /// arrives, not the round's send time.
    LeaseFromAckTime,
    /// The lease is measured on a clock that does not count suspension.
    LeaseOnMonotonicClock,
    /// A transferring leader keeps admitting writes.
    TransferWithAdmissionOpen,
    /// A member applies and acknowledges frames of an epoch below its vote.
    AppliesBelowVote,
    /// ADR-0387's earlier rule: a report off the latest designated lineage
    /// never outranks one on it, and none off it is chosen.
    LineagePrecedence,
    /// A release, and the barrier, count the primary as a holder in every
    /// configuration, a voter of it or not (ADR-0408 decision 4's opposite).
    PrimaryCountedOutsideConfiguration,
    /// Ranking by sequence alone, with no lineage.
    RanksBySequence,
    /// The prepared-cutover rank is compared before (epoch, sequence).
    RankBeforeSequence,
    /// The prepared-cutover rank is ignored.
    IgnoresPreparedRank,
    /// A voter is dropped without the barrier.
    NoBarrier,
    /// A voter configuration is appended, or a barrier started, without
    /// first waiting for an activated cutover to be quorum-acknowledged
    /// (annex 4.10's wait omitted).
    NoCutoverWait,
    /// A membership change checks only the latest policy's K.
    MembershipIgnoresEpochK,
    /// A policy change is accepted while a membership change is in flight.
    PolicyDuringMembership,
    /// The primary releases by the latest policy, not its designation's.
    ReleasesByLatestPolicy,
    /// A rejoining node truncates to its own latest boundary.
    TruncatesToBoundary,
    /// A follower raises its lineage epoch from a frame header.
    RaisedFromHeader,
    /// A `Fork` designee promotes at the epoch its vote maps to.
    PromotesAtVote,
    /// A linearizable read answers on the data lease alone, without a fresh
    /// ReadIndex heartbeat round (breaks ADR-0387 decision 7 under a frozen
    /// clock pause).
    LinearizableReadByLeaseOnly,
    /// A local-acknowledgement write releases on the data lease alone, without
    /// a fresh ReadIndex heartbeat round (breaks ADR-0387 decision 7 under a
    /// frozen clock pause).
    LocalReleaseByLeaseOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Clocks {
    /// Every rate within ±ρ; a pause stops `CLOCK_MONOTONIC` only.
    WithinBound,
    /// Rates up to ±3ρ, and a pause may freeze `CLOCK_BOOTTIME` too (U4).
    BeyondBound,
}

#[derive(Clone, Copy, Debug)]
struct Profile {
    clocks: Clocks,
    duration: u64,
    kills: u32,
    pauses: u32,
    partitions: u32,
    transfers: u32,
    memberships: u32,
    policies: u32,
    proposals: u32,
    /// Percent of kills, pauses and isolations aimed at the primary.
    primary_bias: u64,
    loss_ppm: u64,
    /// Whether policy changes may choose local acknowledgement.
    local_policies: bool,
    initial: Policy,
    /// Writes attempted per tick of open admission, in percent.
    write_pct: u64,
    /// Percent chance that each fault shape strikes at its moment: a
    /// primary cut off just after it sends a transfer, a designee cut off
    /// between its designation's replication and its commit, a primary cut
    /// off just after it appends a configuration, and (among partitions) a
    /// voter cut from the primary before the primary is cut from the rest.
    shape_pct: u64,
    /// Whether every pause freezes `CLOCK_BOOTTIME` across the suspension.
    always_freeze_pauses: bool,
    /// Whether serving leaders receive linearizable reads (and probes on
    /// frozen-clock resume).
    linearizable_reads: bool,
    /// Whether an operator resolves a local-policy `Stalled` designation via
    /// `promote --accept-loss`, recording an accepted-loss receipt for commits
    /// already released before the promotion.
    operator_promote_accept_loss: bool,
}

const QUORUM_ONE: Policy = Policy {
    quorum: true,
    k: 1,
    auto: true,
};

const LOCAL_ONLY: Policy = Policy {
    quorum: false,
    k: 1,
    auto: false,
};

const FAILOVER: Profile = Profile {
    clocks: Clocks::WithinBound,
    duration: 36_000 * MS,
    kills: 3,
    pauses: 2,
    partitions: 4,
    transfers: 2,
    memberships: 1,
    policies: 1,
    proposals: 1,
    primary_bias: 60,
    loss_ppm: 20_000,
    local_policies: false,
    initial: QUORUM_ONE,
    write_pct: 4,
    shape_pct: 30,
    always_freeze_pauses: false,
    linearizable_reads: false,
    operator_promote_accept_loss: false,
};

const RECONFIGURATION: Profile = Profile {
    clocks: Clocks::WithinBound,
    duration: 36_000 * MS,
    kills: 2,
    pauses: 1,
    partitions: 2,
    transfers: 2,
    memberships: 4,
    policies: 3,
    proposals: 3,
    primary_bias: 50,
    loss_ppm: 10_000,
    local_policies: true,
    initial: QUORUM_ONE,
    write_pct: 4,
    shape_pct: 30,
    always_freeze_pauses: false,
    linearizable_reads: false,
    operator_promote_accept_loss: false,
};

/// Voters added within one epoch after a policy change: the schedules in
/// which decision 8's range for the epoch's own K decides.
const GROWTH: Profile = Profile {
    kills: 1,
    pauses: 0,
    partitions: 1,
    transfers: 0,
    memberships: 6,
    policies: 3,
    proposals: 0,
    local_policies: false,
    ..RECONFIGURATION
};

/// Primaries cut off within their lease while a voter whose election timer
/// runs ahead is ready to campaign: the schedules in which the lease's
/// clock-bound margin decides real-time exclusion.
const LEASE_RACE: Profile = Profile {
    kills: 1,
    pauses: 0,
    partitions: 8,
    transfers: 0,
    memberships: 0,
    policies: 0,
    proposals: 0,
    primary_bias: 100,
    shape_pct: 70,
    ..FAILOVER
};

const BEYOND: Profile = Profile {
    clocks: Clocks::BeyondBound,
    ..FAILOVER
};

/// Frozen-clock primary pauses under quorum acknowledgement with automatic
/// failover and linearizable reads (ADR-0387 decision 7, CPC-009).
const FROZEN_PAUSE_QUORUM: Profile = Profile {
    clocks: Clocks::BeyondBound,
    kills: 0,
    pauses: 4,
    partitions: 2,
    transfers: 0,
    memberships: 0,
    policies: 0,
    proposals: 0,
    primary_bias: 100,
    write_pct: 6,
    always_freeze_pauses: true,
    linearizable_reads: true,
    operator_promote_accept_loss: false,
    ..FAILOVER
};

/// Frozen-clock primary pauses under local acknowledgement where a successor
/// is designated by `promote --accept-loss` (ADR-0387 decision 7, CPC-009).
const FROZEN_PAUSE_LOCAL: Profile = Profile {
    initial: LOCAL_ONLY,
    operator_promote_accept_loss: true,
    ..FROZEN_PAUSE_QUORUM
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Policy {
    quorum: bool,
    k: usize,
    auto: bool,
}

impl Policy {
    fn automatic(self) -> bool {
        self.quorum && self.auto
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FrameKind {
    Write,
    Step,
    Promotion,
    Cutover,
}

/// One changelog frame. `epoch` is its receipt epoch, the latest boundary
/// at or below it (ADR-0403 decision 1).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Frame {
    epoch: u64,
    seq: u64,
    hash: u64,
    prev: u64,
    writer: Id,
    kind: FrameKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Pos {
    epoch: u64,
    seq: u64,
    hash: u64,
}

fn mix(values: &[u64]) -> u64 {
    let mut hash = 0x0387_0983_u64;
    for value in values {
        hash = SplitMix64::new(hash ^ value.wrapping_mul(0x9E37_79B9_7F4A_7C15)).next_u64();
    }
    hash.max(1)
}

fn kind_code(kind: FrameKind) -> u64 {
    match kind {
        FrameKind::Write => 1,
        FrameKind::Step => 2,
        FrameKind::Promotion => 3,
        FrameKind::Cutover => 4,
    }
}

fn next_frame(prev: &Frame, epoch: u64, writer: Id, kind: FrameKind, salt: u64) -> Frame {
    let seq = prev.seq + 1;
    Frame {
        epoch,
        seq,
        prev: prev.hash,
        hash: mix(&[prev.hash, epoch, seq, writer as u64, kind_code(kind), salt]),
        writer,
        kind,
    }
}

/// A prepared-cutover marker, or the proposing primary's sidecar.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Marker {
    at: Frame,
    attempt: u64,
    proposer: Id,
}

impl Marker {
    /// The cutover C every holder commits identically.
    fn cutover(&self) -> Frame {
        next_frame(
            &self.at,
            self.at.epoch,
            self.proposer,
            FrameKind::Cutover,
            self.attempt,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DesignationKind {
    Fork,
    Continue,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Designation {
    node: Id,
    epoch: u64,
    kind: DesignationKind,
    anchor: Pos,
    policy: Policy,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Membership {
    configs: Vec<BTreeSet<Id>>,
    learners: BTreeSet<Id>,
}

impl Membership {
    fn voters(&self) -> BTreeSet<Id> {
        self.configs.iter().flatten().copied().collect()
    }

    fn members(&self) -> BTreeSet<Id> {
        let mut members = self.voters();
        members.extend(self.learners.iter().copied());
        members
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Entry {
    Init(Membership, Policy),
    Blank,
    Designate(Designation),
    Membership(Membership),
    Policy(Policy),
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct LogEntry {
    term: u64,
    entry: Entry,
}

type Log = Rc<Vec<LogEntry>>;

fn membership(log: &[LogEntry]) -> &Membership {
    log.iter()
        .rev()
        .find_map(|entry| match &entry.entry {
            Entry::Init(membership, _) | Entry::Membership(membership) => Some(membership),
            _ => None,
        })
        .expect("the log starts with ClusterInit")
}

fn majority(config: &BTreeSet<Id>, set: &BTreeSet<Id>) -> bool {
    config.intersection(set).count() * 2 > config.len()
}

/// The K range decision 8 allows for a configuration of `n` voters.
fn k_in_range(k: usize, n: usize) -> bool {
    k >= 1 && k + 1 >= n.div_ceil(2) && k < n
}

/// Applied control state: the designation chain and the latest policy.
#[derive(Clone, Debug)]
struct Applied {
    chain: Vec<Designation>,
    policy: Policy,
}

fn apply(log: &[LogEntry], commit: usize) -> Applied {
    let mut chain: Vec<Designation> = Vec::new();
    let mut policy = None;
    for entry in &log[..commit] {
        match &entry.entry {
            Entry::Init(_, initial) => policy = Some(*initial),
            Entry::Policy(next) => policy = Some(*next),
            Entry::Designate(designation) => {
                assert_eq!(
                    designation.epoch, entry.term,
                    "a designation's epoch is the term of its own log id"
                );
                // Apply refuses a second designation in one term.
                if chain
                    .last()
                    .is_none_or(|last| designation.epoch > last.epoch)
                {
                    chain.push(*designation);
                }
            }
            Entry::Blank | Entry::Membership(_) => {}
        }
    }
    Applied {
        chain,
        policy: policy.expect("ClusterInit is applied"),
    }
}

/// The newest policy in `log`, committed or not.
fn latest_policy(log: &[LogEntry]) -> Policy {
    log.iter()
        .rev()
        .find_map(|entry| match &entry.entry {
            Entry::Init(_, policy) | Entry::Policy(policy) => Some(*policy),
            _ => None,
        })
        .expect("the log starts with ClusterInit")
}

fn link_of(chain: &[Designation], epoch: u64) -> Option<&Designation> {
    chain.iter().rev().find(|link| link.epoch == epoch)
}

/// `riffdb_replication::designation::automatic_fork_permitted` (decision 9,
/// annex 4.8): a `Fork` to a designee at `head` discards only epochs
/// designated under quorum with automatic failover. A head beyond a
/// designation's anchor at the anchor's epoch, a deposed primary's, forks at
/// that anchor (ADR-0408).
fn automatic_fork_permitted(chain: &[Designation], head: Pos) -> bool {
    let Some(latest) = chain.last() else {
        return true;
    };
    if !latest.policy.automatic() {
        return false;
    }
    let epoch = head.epoch;
    if epoch >= latest.epoch {
        return true;
    }
    let anchor_epoch = latest.anchor.epoch;
    if !chain
        .iter()
        .filter(|link| (epoch..=anchor_epoch).contains(&link.epoch))
        .all(|link| link.policy.automatic())
    {
        return false;
    }
    let mut current = latest;
    for _ in 0..chain.len() {
        let anchor = current.anchor;
        if anchor.epoch >= current.epoch {
            return false;
        }
        match epoch.cmp(&anchor.epoch) {
            std::cmp::Ordering::Greater => return false,
            std::cmp::Ordering::Equal => {
                return match head.seq.cmp(&anchor.seq) {
                    std::cmp::Ordering::Less => {
                        link_of(chain, anchor.epoch).is_some_and(|link| link.policy.automatic())
                    }
                    std::cmp::Ordering::Equal => head.hash == anchor.hash,
                    std::cmp::Ordering::Greater => true,
                };
            }
            std::cmp::Ordering::Less => match link_of(chain, anchor.epoch) {
                Some(previous) if previous.policy.automatic() => current = previous,
                _ => return false,
            },
        }
    }
    false
}

/// A sealed frontier report: the vote term it was read under and the last
/// durable received frame, with the optional prepared-cutover attempt.
#[derive(Clone, Copy, Debug)]
struct Report {
    node: Id,
    vote_term: u64,
    pos: Pos,
    prepared: Option<u64>,
}

/// A node's clocks. `CLOCK_BOOTTIME` counts suspension, `CLOCK_MONOTONIC`
/// (tokio, OpenRaft's timers) does not; both run at the node's rate.
#[derive(Clone, Copy, Debug)]
struct Clock {
    rate_ppm: i64,
    base_real: u64,
    base_boot: u64,
    base_mono: u64,
    paused: bool,
    boot_frozen: bool,
}

impl Clock {
    fn elapsed(&self, now: u64) -> u64 {
        let real = i128::from(now - self.base_real);
        u64::try_from(real * i128::from(PPM + self.rate_ppm) / i128::from(PPM))
            .expect("clocks run forward")
    }

    fn boot(&self, now: u64) -> u64 {
        if self.paused && self.boot_frozen {
            self.base_boot
        } else {
            self.base_boot + self.elapsed(now)
        }
    }

    fn mono(&self, now: u64) -> u64 {
        if self.paused {
            self.base_mono
        } else {
            self.base_mono + self.elapsed(now)
        }
    }

    fn rebase(&mut self, now: u64) {
        self.base_boot = self.boot(now);
        self.base_mono = self.mono(now);
        self.base_real = now;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Follower,
    PreCandidate,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    /// Collecting sealed reports once the term's blank entry commits.
    Collect,
    /// Waiting for the chosen designee's control log to match.
    AwaitTransfer {
        target: Id,
        deadline: u64,
    },
    /// Transfer sent; the leader stops.
    Transferred {
        deadline: u64,
    },
    /// The designation at `index` is appended, not yet applied.
    Designated {
        index: usize,
    },
    Serving,
    /// An automatic `Fork` was not permitted (`Operator`).
    Stalled,
}

#[derive(Clone, Copy, Debug)]
struct Stamp {
    mono: u64,
    lease: u64,
}

#[derive(Clone, Copy, Debug)]
struct Pending {
    seq: u64,
    hash: u64,
    epoch: u64,
    created_at: u64,
    quorum: bool,
    round_after: u64,
    deadline: u64,
}

#[derive(Clone, Debug)]
struct PendingRead {
    round_after: u64,
    deadline: u64,
    /// Commits already released (and not discarded by an earlier accepted-loss
    /// receipt) when the linearizable read was invoked.
    required: Vec<(u64, u64)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OpKind {
    Add(Id),
    Remove(Id),
    Replace(Id, Id),
    /// Finishes a joint configuration a previous primary left.
    Finish,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum OpStep {
    Learner(Option<usize>),
    CatchUp {
        head: u64,
    },
    /// Annex 4.10: waiting for an activated cutover to be
    /// quorum-acknowledged before a voter configuration or a barrier.
    Settle,
    Barrier {
        target: u64,
        waited: bool,
    },
    Joint(Option<usize>),
    Final(Option<usize>),
}

#[derive(Clone, Debug)]
struct Op {
    kind: OpKind,
    old: BTreeSet<Id>,
    new: BTreeSet<Id>,
    step: OpStep,
    deadline: u64,
}

#[derive(Clone, Debug)]
struct Proposal {
    marker: Marker,
    acks: BTreeSet<Id>,
    resend_at: u64,
}

#[derive(Clone, Debug)]
struct Leader {
    round: u64,
    sends: BTreeMap<u64, Stamp>,
    acked: BTreeMap<Id, u64>,
    matched: BTreeMap<Id, usize>,
    credited: u64,
    lease_from: Option<u64>,
    last_broadcast: Option<u64>,
    sent_len: usize,
    blank: usize,
    phase: Phase,
    transferring: bool,
    reports: BTreeMap<Id, Report>,
    asked_at: Option<u64>,
    pending: Vec<Pending>,
    pending_reads: Vec<PendingRead>,
    op: Option<Op>,
    proposal: Option<Proposal>,
    want_round: bool,
    /// The sealed reports the leader's own designation ranked.
    used: Vec<Report>,
}

impl Leader {
    fn new(blank: usize, phase: Phase) -> Self {
        Self {
            round: 0,
            sends: BTreeMap::new(),
            acked: BTreeMap::new(),
            matched: BTreeMap::new(),
            credited: 0,
            lease_from: None,
            last_broadcast: None,
            sent_len: 0,
            blank,
            phase,
            transferring: false,
            reports: BTreeMap::new(),
            asked_at: None,
            pending: Vec::new(),
            pending_reads: Vec::new(),
            op: None,
            proposal: None,
            want_round: false,
            used: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Peer {
    next: u64,
    known: u64,
    resend_at: u64,
}

#[derive(Clone, Debug)]
struct Node {
    // Durable: the control store and the data store.
    term: u64,
    voted_for: Option<Id>,
    vote_committed: bool,
    log: Log,
    commit: usize,
    data: Vec<Frame>,
    lineage: u64,
    marker: Option<Marker>,
    /// `CutoverPending` at this epoch: reports frozen (ADR-0405 decision 4).
    cutover_pending: Option<u64>,
    closed_attempts: BTreeSet<u64>,
    diverged: bool,
    // Volatile.
    alive: bool,
    paused: bool,
    clock: Clock,
    role: Role,
    touch: Option<u64>,
    lease_enabled: bool,
    timeout: u64,
    campaign_started: u64,
    grants: BTreeSet<Id>,
    leader: Option<Leader>,
    stream: BTreeMap<Id, Peer>,
    acks: BTreeMap<Id, (u64, u64)>,
    applied: Applied,
    inbox: Vec<Event>,
}

impl Node {
    fn tail(&self) -> Frame {
        *self.data.last().expect("every store holds genesis")
    }

    fn tail_pos(&self) -> Pos {
        let tail = self.tail();
        Pos {
            epoch: self.lineage,
            seq: tail.seq,
            hash: tail.hash,
        }
    }

    fn last_log_id(&self) -> (u64, usize) {
        (
            self.log.last().map_or(0, |entry| entry.term),
            self.log.len(),
        )
    }

    fn membership(&self) -> &Membership {
        membership(&self.log)
    }

    fn is_voter(&self, id: Id) -> bool {
        self.membership().voters().contains(&id)
    }

    fn latest(&self) -> Designation {
        *self.applied.chain.last().expect("the seed designation")
    }

    /// Whether the node is the primary of its own applied state: its latest
    /// designation names it and its store has reached that epoch.
    fn primary(&self, id: Id) -> bool {
        let latest = self.latest();
        latest.node == id && self.lineage == latest.epoch
    }

    fn lease_now(&self, now: u64, variant: Variant) -> u64 {
        if variant == Variant::LeaseOnMonotonicClock {
            self.clock.mono(now)
        } else {
            self.clock.boot(now)
        }
    }

    /// OpenRaft's follower-side lease on the vote it follows.
    fn vote_leased(&self, mono: u64) -> bool {
        self.vote_committed
            && self
                .touch
                .is_some_and(|touch| mono <= touch + if self.lease_enabled { LEASE } else { 0 })
    }

    /// OpenRaft's leader quorum-acknowledgement lease.
    fn leader_leased(&self, mono: u64) -> bool {
        self.leader.as_ref().is_some_and(|leader| {
            !leader.transferring
                && leader
                    .sends
                    .get(&leader.credited)
                    .is_some_and(|stamp| mono <= stamp.mono + LEASE)
        })
    }
}

#[derive(Clone, Debug)]
enum Msg {
    PreVote {
        term: u64,
        last: (u64, usize),
    },
    PreVoteReply {
        term: u64,
        granted: bool,
    },
    Vote {
        term: u64,
        last: (u64, usize),
        transfer_from: Option<(u64, Id)>,
    },
    VoteReply {
        term: u64,
        granted: bool,
    },
    Append {
        term: u64,
        log: Log,
        commit: usize,
        round: u64,
    },
    AppendReply {
        term: u64,
        round: u64,
        matched: usize,
        ok: bool,
    },
    Transfer {
        term: u64,
        to: Id,
        last: (u64, usize),
    },
    ReportRequest {
        term: u64,
    },
    ReportReply {
        term: u64,
        report: Report,
    },
    Frame {
        header: u64,
        frame: Frame,
    },
    FrameAck {
        epoch: u64,
        seq: u64,
        hash: u64,
    },
    Nack {
        tail: u64,
    },
    Prepare {
        marker: Marker,
    },
    PrepareAck {
        attempt: u64,
    },
}

#[derive(Clone, Debug)]
enum Target {
    Primary,
    Node(Id),
}

#[derive(Clone, Debug)]
enum Fault {
    Kill(Target),
    Restart(Id),
    Pause(Target),
    Resume(Id),
    Partition(Target),
    Heal(Vec<(Id, Id)>),
    /// Cuts every link of a node for a duration.
    Isolate(Id, u64),
    Transfer,
    Membership,
    Policy,
    Propose,
}

#[derive(Clone, Debug)]
enum Event {
    Deliver { from: Id, to: Id, msg: Msg },
    Fault(Fault),
    Cutover { node: Id },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum How {
    Quorum,
    Local,
    Cutover,
}

/// What one run reached, so each check is shown to have guarded a real
/// state (non-vacuity).
#[derive(Clone, Copy, Debug, Default)]
struct Reached {
    /// A primary's admission closed less than 250 ms before another node's
    /// opened at a higher epoch.
    lease_race: bool,
    /// Two nodes held admission at once (beyond the bound only).
    overlap: bool,
    /// A designation's sealed reports included one lacking a released
    /// commit.
    lagging_reporter: bool,
    /// A designee other than the previous one was chosen while commits were
    /// released.
    failover_after_release: bool,
    /// An off-lineage report was ahead of an on-lineage one by (epoch,
    /// sequence).
    off_lineage_ahead: bool,
    /// The top reports tied at one (epoch, sequence, hash) with and without
    /// a prepared rank.
    prepared_tie: bool,
    /// A prepared report sat below an on-lineage report by (epoch, sequence).
    prepared_below: bool,
    /// A cutover was activated (released at follower quorum).
    cutover_activated: bool,
    /// A truncation removed frames while the kept prefix held a released
    /// commit.
    truncated_kept_released: bool,
    /// A truncation was refused because a suffix epoch was not designated
    /// under quorum.
    truncation_refused: bool,
    /// A barrier waited for the new configuration to reach its target.
    barrier_waited: bool,
    /// A membership change waited for an activated cutover to be
    /// quorum-acknowledged before its voter configuration (annex 4.10).
    cutover_settled: bool,
    /// A commit was released under a joint configuration or a barrier.
    joint_release: bool,
    /// A voter was removed, replaced or added.
    membership_changed: bool,
    /// A primary released while the latest policy differed from its
    /// designation's.
    policy_mid_epoch: bool,
    /// A tied latest designee continued (ADR-0402).
    tie_continue: bool,
    /// A tie transfer was sent to the latest designee (ADR-0402).
    tie_transfer: bool,
    /// A frame below a member's vote was refused (annex 4.1).
    refused_below_vote: bool,
    /// The refused frame came from a node still holding admission.
    deposed_offered: bool,
    /// A lagging follower acknowledged an older receipt under a stepped
    /// header (ADR-0403).
    stepped_lagging_ack: bool,
    /// A `Fork` designee was killed with its cutover pending and completed
    /// it on restart (ADR-0405 decision 6).
    promotion_crash_completed: bool,
    /// An automatic `Fork` was not permitted.
    operator_stop: bool,
    /// A local-acknowledgement release waited for a ReadIndex round.
    local_release: bool,
    /// A `Fork` promotion published.
    promoted: bool,
    /// A `Fork` designee's evidence was refused: a ranked report sat above
    /// its anchor by (epoch, sequence) (ADR-0405 decision 1).
    evidence_refused: bool,
    /// A transfer target designated itself at the report it was ranked at.
    transfer_frozen: bool,
    /// A configuration was refused only by its epoch's own K (decision 8).
    epoch_k_decides: bool,
    /// A later epoch admitted while a deposed primary, never told, met every
    /// admission condition but its lease.
    deposed_unaware: bool,
    /// At least one linearizable read completed through ReadIndex confirmation.
    linearizable_read: bool,
    /// A deposed primary resumed from a frozen-clock pause with its lease still
    /// open and received a linearizable-read / local-write probe.
    frozen_resume_probe: bool,
    /// An operator designated a successor under local acknowledgement via
    /// `promote --accept-loss`, recording an accepted-loss receipt.
    operator_promote_accept_loss: bool,
}

struct World {
    variant: Variant,
    profile: Profile,
    rng: SplitMix64,
    now: u64,
    nodes: Vec<Node>,
    queue: BTreeMap<(u64, u64), Event>,
    order: u64,
    blocked: BTreeMap<(Id, Id), u32>,
    data_link: BTreeMap<(Id, Id), u64>,
    frames: BTreeMap<u64, Frame>,
    released: BTreeMap<(u64, u64), (Id, How)>,
    /// Commits explicitly covered by an operator `promote --accept-loss`
    /// receipt; any commit created after a successor won election is outside it.
    accepted_loss: BTreeSet<(u64, u64)>,
    /// Real time each term won a majority election, for checking whether a
    /// local-acknowledgement write was initiated after a successor was elected.
    elected_at: BTreeMap<u64, u64>,
    writers: BTreeMap<u64, Id>,
    /// The node each committed designation names, by epoch.
    designated: BTreeMap<u64, Id>,
    /// The report each transfer target was ranked at.
    transferred: BTreeMap<Id, (u64, Report)>,
    promotions: BTreeMap<u64, u32>,
    committed: Vec<LogEntry>,
    retired: BTreeSet<Id>,
    /// Per epoch: the admitting node and the last tick it held admission.
    admissions: BTreeMap<u64, (Id, u64)>,
    writes: u64,
    attempts: u64,
    reached: Reached,
    /// An event trace, kept only when replaying one seed.
    trace: Option<Vec<String>>,
}

impl World {
    fn new(variant: Variant, profile: Profile, seed: u64) -> Self {
        let mut rng = SplitMix64::new(seed);
        let genesis = Frame {
            epoch: 1,
            seq: 1,
            prev: 0,
            hash: mix(&[1, 1, 0]),
            writer: 0,
            kind: FrameKind::Step,
        };
        let voters = BTreeSet::from([0, 1, 2]);
        let members = Membership {
            configs: vec![voters],
            learners: BTreeSet::from([3]),
        };
        let log: Log = Rc::new(vec![
            LogEntry {
                term: 1,
                entry: Entry::Init(members, profile.initial),
            },
            LogEntry {
                term: 1,
                entry: Entry::Designate(Designation {
                    node: 0,
                    epoch: 1,
                    kind: DesignationKind::Continue,
                    anchor: Pos {
                        epoch: 0,
                        seq: 0,
                        hash: 0,
                    },
                    policy: profile.initial,
                }),
            },
        ]);
        let bound = match profile.clocks {
            Clocks::WithinBound => RHO,
            Clocks::BeyondBound => 3 * RHO,
        };
        let nodes = (0..NODES)
            .map(|id| {
                let rate_ppm = match rng.next_below(3) {
                    0 => -bound,
                    1 => bound,
                    _ => {
                        i64::try_from(rng.next_below(2 * bound.unsigned_abs() + 1)).expect("small")
                            - bound
                    }
                };
                Node {
                    term: 1,
                    voted_for: Some(0),
                    vote_committed: true,
                    log: Rc::clone(&log),
                    commit: 2,
                    data: vec![genesis],
                    lineage: 1,
                    marker: None,
                    cutover_pending: None,
                    closed_attempts: BTreeSet::new(),
                    diverged: false,
                    alive: true,
                    paused: false,
                    clock: Clock {
                        rate_ppm,
                        base_real: 0,
                        base_boot: 0,
                        base_mono: 0,
                        paused: false,
                        boot_frozen: false,
                    },
                    role: if id == 0 {
                        Role::Leader
                    } else {
                        Role::Follower
                    },
                    touch: Some(0),
                    lease_enabled: true,
                    timeout: ELECTION_MIN + rng.next_below(LEASE - ELECTION_MIN),
                    campaign_started: 0,
                    grants: BTreeSet::new(),
                    leader: (id == 0).then(|| Leader::new(2, Phase::Serving)),
                    stream: BTreeMap::new(),
                    acks: BTreeMap::new(),
                    applied: apply(&log, 2),
                    inbox: Vec::new(),
                }
            })
            .collect();
        let mut world = Self {
            variant,
            profile,
            rng,
            now: 0,
            nodes,
            queue: BTreeMap::new(),
            order: 0,
            blocked: BTreeMap::new(),
            data_link: BTreeMap::new(),
            frames: BTreeMap::from([(genesis.hash, genesis)]),
            released: BTreeMap::new(),
            accepted_loss: BTreeSet::new(),
            elected_at: BTreeMap::from([(1, 0)]),
            writers: BTreeMap::from([(1, 0)]),
            transferred: BTreeMap::new(),
            designated: BTreeMap::new(),
            promotions: BTreeMap::new(),
            committed: log.to_vec(),
            retired: BTreeSet::new(),
            admissions: BTreeMap::new(),
            writes: 0,
            attempts: 0,
            reached: Reached::default(),
            trace: None,
        };
        world.schedule_faults();
        world
    }

    fn note(&mut self, line: impl FnOnce(&Self) -> String) {
        if self.trace.is_none() {
            return;
        }
        let line = format!("{:>9.3} {}", self.now as f64 / 1e6, line(self));
        if let Some(trace) = &mut self.trace {
            trace.push(line);
        }
    }

    fn schedule(&mut self, at: u64, event: Event) {
        self.order += 1;
        self.queue.insert((at, self.order), event);
    }

    fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.rng.next_below(high - low + 1)
    }

    fn target(&mut self) -> Target {
        if self.rng.chance(self.profile.primary_bias, 100) {
            Target::Primary
        } else {
            Target::Node(usize::try_from(self.rng.next_below(NODES as u64)).expect("small"))
        }
    }

    fn schedule_faults(&mut self) {
        let start = 1_000 * MS;
        let end = self.profile.duration - 10_000 * MS;
        let counts = [
            self.profile.kills,
            self.profile.pauses,
            self.profile.partitions,
            self.profile.transfers,
            self.profile.memberships,
            self.profile.policies,
            self.profile.proposals,
        ];
        for (kind, count) in counts.into_iter().enumerate() {
            for _ in 0..count {
                let at = self.between(start, end);
                let fault = match kind {
                    0 => Fault::Kill(self.target()),
                    1 => Fault::Pause(self.target()),
                    2 => Fault::Partition(self.target()),
                    3 => Fault::Transfer,
                    4 => Fault::Membership,
                    5 => Fault::Policy,
                    _ => Fault::Propose,
                };
                self.schedule(at, Event::Fault(fault));
            }
        }
    }

    fn resolve(&self, target: &Target) -> Option<Id> {
        match target {
            Target::Node(id) => Some(*id),
            Target::Primary => (0..NODES).find(|&id| {
                self.nodes[id].alive
                    && self.nodes[id].primary(id)
                    && self.nodes[id].leader.is_some()
            }),
        }
    }

    // ----- the network -----------------------------------------------------

    fn isolate(&mut self, id: Id, duration: u64) {
        let mut links = Vec::new();
        for other in (0..NODES).filter(|other| *other != id) {
            links.push((id, other));
            links.push((other, id));
        }
        for link in &links {
            *self.blocked.entry(*link).or_default() += 1;
        }
        self.schedule(self.now + duration, Event::Fault(Fault::Heal(links)));
    }

    /// A fault shape: with the profile's chance, cut `id` off at a moment
    /// between `from` and `to` after now, for one to five seconds.
    fn shape(&mut self, id: Id, from: u64, to: u64) {
        if self.rng.chance(self.profile.shape_pct, 100) {
            let at = self.now + self.between(from, to);
            let duration = self.between(1_000 * MS, 5_000 * MS);
            self.schedule(at, Event::Fault(Fault::Isolate(id, duration)));
        }
    }

    fn blocked(&self, from: Id, to: Id) -> bool {
        self.blocked
            .get(&(from, to))
            .is_some_and(|count| *count > 0)
    }

    fn send(&mut self, from: Id, to: Id, msg: Msg) {
        if from == to || self.blocked(from, to) || self.rng.chance(self.profile.loss_ppm, 1_000_000)
        {
            return;
        }
        let data = matches!(msg, Msg::Frame { .. });
        let delay = if data {
            // The data path: a stream per link, so frames keep their order,
            // with slow durable apply on the receiver.
            if self.rng.chance(1, 10) {
                self.between(80 * MS, 600 * MS)
            } else {
                self.between(MS, 40 * MS)
            }
        } else if self.rng.chance(1, 25) {
            self.between(20 * MS, 300 * MS)
        } else {
            self.between(200, 4 * MS)
        };
        let mut at = self.now + delay;
        if data {
            let free = self.data_link.entry((from, to)).or_default();
            at = at.max(*free);
            *free = at;
        }
        self.schedule(at, Event::Deliver { from, to, msg });
    }

    fn broadcast(&mut self, from: Id, targets: &BTreeSet<Id>, msg: &Msg) {
        for &to in targets {
            self.send(from, to, msg.clone());
        }
    }

    // ----- the run loop ----------------------------------------------------

    fn run(&mut self) {
        let mut next_tick = 0;
        while self.now <= self.profile.duration {
            let next_event = self.queue.first_key_value().map(|(key, _)| key.0);
            if next_event.is_some_and(|at| at < next_tick) {
                let ((at, _), event) = self.queue.pop_first().expect("an event");
                self.now = at;
                self.handle(event);
            } else {
                self.now = next_tick;
                for id in 0..NODES {
                    if self.nodes[id].alive && !self.nodes[id].paused {
                        self.tick(id);
                    }
                }
                self.check_admission();
                next_tick += TICK;
            }
        }
        self.finish();
    }

    fn handle(&mut self, event: Event) {
        match event {
            Event::Deliver { from, to, msg } => {
                if !self.nodes[to].alive || self.blocked(from, to) {
                    return;
                }
                let node = &mut self.nodes[to];
                if node.paused {
                    node.inbox.push(Event::Deliver { from, to, msg });
                    return;
                }
                self.deliver(from, to, msg);
            }
            Event::Cutover { node } => {
                if !self.nodes[node].alive {
                    return;
                }
                if self.nodes[node].paused {
                    self.nodes[node].inbox.push(Event::Cutover { node });
                    return;
                }
                self.complete_cutover(node);
            }
            Event::Fault(fault) => self.fault(fault),
        }
    }

    fn fault(&mut self, fault: Fault) {
        let shown = fault.clone();
        self.note(|world| {
            format!(
                "fault {shown:?} (primary {:?})",
                world.resolve(&Target::Primary)
            )
        });
        match fault {
            Fault::Kill(target) => {
                let Some(id) = self.resolve(&target) else {
                    return;
                };
                if !self.nodes[id].alive {
                    return;
                }
                let node = &mut self.nodes[id];
                node.alive = false;
                node.paused = false;
                node.clock.rebase(self.now);
                node.clock.paused = false;
                node.inbox.clear();
                node.leader = None;
                node.role = Role::Follower;
                node.stream.clear();
                node.acks.clear();
                let at = self.now + self.between(500 * MS, 6_000 * MS);
                self.schedule(at, Event::Fault(Fault::Restart(id)));
            }
            Fault::Restart(id) => self.restart(id),
            Fault::Pause(target) => {
                let Some(id) = self.resolve(&target) else {
                    return;
                };
                if !self.nodes[id].alive || self.nodes[id].paused {
                    return;
                }
                let freeze = self.profile.always_freeze_pauses
                    || (self.profile.clocks == Clocks::BeyondBound && self.rng.chance(1, 2));
                let node = &mut self.nodes[id];
                node.clock.rebase(self.now);
                node.clock.paused = true;
                node.clock.boot_frozen = freeze;
                node.paused = true;
                let min_pause = if self.profile.always_freeze_pauses {
                    LEASE + ELECTION_MIN
                } else {
                    500 * MS
                };
                let at = self.now + self.between(min_pause, 6_000 * MS);
                self.schedule(at, Event::Fault(Fault::Resume(id)));
            }
            Fault::Resume(id) => self.resume(id),
            Fault::Isolate(id, duration) => self.isolate(id, duration),
            Fault::Partition(target) => {
                let mut links = Vec::new();
                let shaped = self.rng.chance(self.profile.shape_pct, 100);
                if let Some(primary) = self.resolve(&Target::Primary).filter(|_| shaped) {
                    // A voter stops hearing the primary first, so its election
                    // timer runs ahead of the voters that still do; the
                    // primary is cut from the rest so that the other voters'
                    // leases end just before the stale voter's timer fires.
                    let others = self.nodes[primary]
                        .membership()
                        .voters()
                        .into_iter()
                        .filter(|voter| *voter != primary)
                        .collect::<Vec<_>>();
                    let pick = usize::try_from(self.rng.next_below(others.len() as u64 + 1))
                        .expect("small");
                    let slowest = |stale: Id| {
                        others
                            .iter()
                            .filter(|other| **other != stale)
                            .map(|other| self.nodes[*other].clock.rate_ppm)
                            .min()
                            .unwrap_or(0)
                    };
                    if let Some(&stale) = others.get(pick)
                        && let Some(touch) = self.nodes[stale].touch
                    {
                        let node = &self.nodes[stale];
                        let left = (touch + LEASE + node.timeout)
                            .saturating_sub(node.clock.mono(self.now));
                        let real = |span: u64, rate: i64| {
                            u64::try_from(
                                i128::from(span) * i128::from(PPM) / i128::from(PPM + rate),
                            )
                            .expect("positive")
                        };
                        let fires = self.now + real(left, node.clock.rate_ppm);
                        let lease = real(LEASE, slowest(stale));
                        let at = fires
                            .saturating_sub(lease + self.between(0, 30 * MS))
                            .max(self.now);
                        self.note(|_| {
                            format!("stagger: {stale} from {primary}, isolation at {at}")
                        });
                        let duration = self.between(1_000 * MS, 5_000 * MS);
                        self.schedule(at, Event::Fault(Fault::Isolate(primary, duration)));
                        let links = vec![(primary, stale), (stale, primary)];
                        for link in &links {
                            *self.blocked.entry(*link).or_default() += 1;
                        }
                        self.schedule(at + duration, Event::Fault(Fault::Heal(links)));
                    }
                    return;
                } else if self.rng.chance(1, 2) {
                    let Some(id) = self.resolve(&target) else {
                        return;
                    };
                    for other in 0..NODES {
                        if other != id {
                            links.push((id, other));
                            links.push((other, id));
                        }
                    }
                } else {
                    for _ in 0..1 + self.rng.next_below(3) {
                        let a = usize::try_from(self.rng.next_below(NODES as u64)).expect("small");
                        let b = usize::try_from(self.rng.next_below(NODES as u64)).expect("small");
                        if a != b {
                            links.push((a, b));
                            links.push((b, a));
                        }
                    }
                }
                for link in &links {
                    *self.blocked.entry(*link).or_default() += 1;
                }
                let at = self.now + self.between(300 * MS, 6_000 * MS);
                self.schedule(at, Event::Fault(Fault::Heal(links)));
            }
            Fault::Heal(links) => {
                for link in links {
                    if let Some(count) = self.blocked.get_mut(&link) {
                        *count = count.saturating_sub(1);
                    }
                }
            }
            Fault::Transfer => {
                if let Some(id) = self.serving_leader() {
                    let voters = self.nodes[id].membership().voters();
                    let others = voters.into_iter().filter(|v| *v != id).collect::<Vec<_>>();
                    if !others.is_empty() {
                        let pick = usize::try_from(self.rng.next_below(others.len() as u64))
                            .expect("small");
                        self.start_transfer(id, others[pick]);
                    }
                }
            }
            Fault::Membership => {
                if let Some(id) = self.serving_leader() {
                    self.start_membership(id);
                }
            }
            Fault::Policy => {
                if let Some(id) = self.serving_leader() {
                    self.change_policy(id);
                }
            }
            Fault::Propose => {
                if let Some(id) = self.serving_leader() {
                    self.propose(id);
                }
            }
        }
    }

    fn serving_leader(&self) -> Option<Id> {
        (0..NODES).find(|&id| {
            let node = &self.nodes[id];
            node.alive
                && !node.paused
                && node
                    .leader
                    .as_ref()
                    .is_some_and(|leader| leader.phase == Phase::Serving && !leader.transferring)
        })
    }

    fn restart(&mut self, id: Id) {
        let now = self.now;
        let node = &mut self.nodes[id];
        node.alive = true;
        node.clock.rebase(now);
        node.role = Role::Follower;
        // OpenRaft's `Engine::startup`: a former leader demotes its vote in
        // memory with no lease; a follower of a committed vote renews that
        // leader's lease for a full period, since it may have renewed it
        // just before it stopped and storage does not keep the lease.
        let mono = node.clock.mono(now);
        if node.vote_committed && node.voted_for == Some(id) {
            node.vote_committed = false;
            node.touch = Some(mono);
            node.lease_enabled = false;
        } else if node.vote_committed {
            node.touch = Some(mono);
            node.lease_enabled = true;
        } else {
            node.touch = None;
            node.lease_enabled = true;
        }
        node.grants.clear();
        node.applied = apply(&node.log, node.commit);
        // ADR-0405 decision 6: a frozen record completes; an attempt before
        // its check is closed, and a later term designates the node again.
        if self.nodes[id].cutover_pending.is_some() {
            self.reached.promotion_crash_completed = true;
            self.complete_cutover(id);
            return;
        }
        let node = &mut self.nodes[id];
        let latest = node.latest();
        if latest.node == id && latest.kind == DesignationKind::Fork && node.lineage < latest.epoch
        {
            node.closed_attempts.insert(latest.epoch);
        }
    }

    fn resume(&mut self, id: Id) {
        let now = self.now;
        let node = &mut self.nodes[id];
        if !node.paused {
            return;
        }
        let was_frozen = node.clock.boot_frozen;
        node.clock.rebase(now);
        node.clock.paused = false;
        node.clock.boot_frozen = false;
        node.paused = false;
        let inbox = std::mem::take(&mut node.inbox);
        // Under frozen-clock pause schedules (CPC-009), probe a resumed
        // primary whose lease still appears open BEFORE it drains its inbox so
        // any lease-only read or local-release bypass is exercised immediately.
        if self.profile.linearizable_reads && was_frozen && self.admission_open(id) {
            let deposed = self
                .designated
                .keys()
                .max()
                .is_some_and(|&latest_epoch| latest_epoch > self.nodes[id].term);
            if deposed {
                self.reached.frozen_resume_probe = true;
            }
            self.read_linearizable(id);
            if !self.own_policy(id).quorum && self.writes < MAX_WRITES {
                self.write(id);
            }
            self.release_pending(id);
        }
        // A resumed process may act on its timers before it reads its
        // sockets, or after.
        let tick_first = self.rng.chance(1, 2);
        if tick_first {
            self.tick(id);
            self.check_admission();
        }
        for event in inbox {
            if !self.nodes[id].alive || self.nodes[id].paused {
                break;
            }
            match event {
                Event::Deliver { from, to, msg } => self.deliver(from, to, msg),
                Event::Cutover { node } => self.complete_cutover(node),
                Event::Fault(_) => {}
            }
        }
        if !tick_first && self.nodes[id].alive {
            self.tick(id);
            self.check_admission();
        }
    }

    // ----- the checker -----------------------------------------------------

    fn ancestor(&self, mut hash: u64, seq: u64) -> Option<u64> {
        loop {
            if hash == 0 {
                return (seq == 0).then_some(0);
            }
            let frame = self.frames.get(&hash).expect("every frame is registered");
            match frame.seq.cmp(&seq) {
                std::cmp::Ordering::Equal => return Some(hash),
                std::cmp::Ordering::Less => return None,
                std::cmp::Ordering::Greater => hash = frame.prev,
            }
        }
    }

    fn history(&self, mut hash: u64) -> BTreeSet<u64> {
        let mut history = BTreeSet::new();
        while hash != 0 {
            history.insert(hash);
            hash = self.frames[&hash].prev;
        }
        history
    }

    /// Ground truth (annex 4.2): a report is on the latest designated
    /// lineage when its history extends, or is a prefix of, the anchor
    /// history of the latest designation.
    fn truly_on(&self, pos: Pos, latest: Designation) -> bool {
        let anchor = latest.anchor;
        if pos.seq <= anchor.seq {
            self.ancestor(anchor.hash, pos.seq) == Some(pos.hash)
        } else {
            self.ancestor(pos.hash, anchor.seq) == Some(anchor.hash)
        }
    }

    fn lacks_released(&self, head: u64) -> Option<(u64, u64)> {
        let history = self.history(head);
        self.released
            .keys()
            .find(|key| !self.accepted_loss.contains(key) && !history.contains(&key.1))
            .copied()
    }

    fn register(&mut self, frame: Frame) {
        // Decision 4: a frame of epoch E is written only by E's committed
        // designee (epoch 1 is the seed's).
        if frame.epoch > 1 {
            let designee = self.designated.get(&frame.epoch).copied();
            assert_eq!(
                designee,
                Some(frame.writer),
                "two writers of epoch {}: {} writes it, designated {designee:?}",
                frame.epoch,
                frame.writer
            );
        }
        self.frames.insert(frame.hash, frame);
        let first = *self.writers.entry(frame.epoch).or_insert(frame.writer);
        assert_eq!(
            first, frame.writer,
            "two writers of epoch {}: {first} and {}",
            frame.epoch, frame.writer
        );
    }

    fn check_lineage_of(&self, id: Id) {
        let node = &self.nodes[id];
        assert_eq!(
            node.lineage,
            node.tail().epoch,
            "node {id} reports an epoch its history does not step to"
        );
    }

    fn admission_open(&self, id: Id) -> bool {
        self.open_but_for_lease(id) && self.leased(id)
    }

    /// Every admission condition but the data lease.
    fn open_but_for_lease(&self, id: Id) -> bool {
        let node = &self.nodes[id];
        let Some(leader) = node.leader.as_ref() else {
            return false;
        };
        if !node.alive || node.paused || node.role != Role::Leader {
            return false;
        }
        let open_through_transfer = self.variant == Variant::TransferWithAdmissionOpen
            && matches!(
                leader.phase,
                Phase::AwaitTransfer { .. } | Phase::Transferred { .. }
            );
        let latest = node.latest();
        (leader.phase == Phase::Serving && !leader.transferring || open_through_transfer)
            && leader.proposal.is_none()
            && latest.node == id
            && latest.epoch == node.term
            && node.lineage == node.term
            && node.cutover_pending.is_none()
            && !node.diverged
    }

    fn data_lease(&self) -> u64 {
        if self.variant == Variant::LeaseWithoutMargin {
            LEASE
        } else {
            let span = LEASE * u64::try_from(PPM - RHO).expect("positive")
                / u64::try_from(PPM + RHO).expect("positive");
            span - LEASE / 100
        }
    }

    fn leased(&self, id: Id) -> bool {
        let node = &self.nodes[id];
        node.leader
            .as_ref()
            .and_then(|leader| leader.lease_from)
            .is_some_and(|from| node.lease_now(self.now, self.variant) < from + self.data_lease())
    }

    /// One writer per epoch and no overlapping writers in real time, at
    /// every tick and after a resume.
    fn check_admission(&mut self) {
        let open = (0..NODES)
            .filter(|&id| self.admission_open(id))
            .collect::<Vec<_>>();
        let strict = self.profile.clocks == Clocks::WithinBound;
        if open.len() > 1 {
            self.reached.overlap = true;
            assert!(
                !strict,
                "two nodes admit writes at overlapping real times: {open:?}"
            );
        }
        for id in open {
            let epoch = self.nodes[id].term;
            // A newer epoch already admitted by another node means this
            // older writer outlived it.
            for (&later, &(other, _)) in self.admissions.range(epoch + 1..) {
                if other != id {
                    self.reached.overlap = true;
                    assert!(
                        !strict,
                        "two nodes admit writes at overlapping real times: \
                         {id} at {epoch} after {other} at {later}"
                    );
                }
            }
            if let Some((other, _)) = self.admissions.get(&epoch) {
                assert_eq!(*other, id, "two writers of epoch {epoch}: {other} and {id}");
            } else {
                // A deposed primary that has not learned of it still meets
                // every admission condition but its lease: only the lease
                // keeps the two apart in real time.
                if (0..NODES).any(|other| other != id && self.open_but_for_lease(other)) {
                    self.reached.deposed_unaware = true;
                }
                for (_, &(other, last)) in self.admissions.range(..epoch) {
                    if other != id && self.now.saturating_sub(last) < 250 * MS {
                        self.reached.lease_race = true;
                    }
                }
            }
            self.admissions.insert(epoch, (id, self.now));
        }
    }

    fn finish(&mut self) {
        for id in 0..NODES {
            self.check_lineage_of(id);
        }
        let latest = (0..NODES)
            .map(|id| self.nodes[id].latest())
            .max_by_key(|designation| designation.epoch)
            .expect("nodes");
        let head = self.nodes[latest.node].tail().hash;
        if let Some(lost) = self.lacks_released(head) {
            panic!("the latest designee {} lost released {lost:?}", latest.node);
        }
        for (epoch, count) in &self.promotions {
            assert_eq!(*count, 1, "one promotion at {epoch}");
        }
    }

    // ----- one node's timers -----------------------------------------------

    fn tick(&mut self, id: Id) {
        let mono = self.nodes[id].clock.mono(self.now);
        if self.nodes[id].role == Role::Leader {
            self.leader_tick(id);
        } else if self.nodes[id].is_voter(id) {
            let node = &self.nodes[id];
            let due = match node.role {
                Role::Follower => node.touch.is_none_or(|touch| {
                    mono > touch + if node.lease_enabled { LEASE } else { 0 } + node.timeout
                }),
                Role::PreCandidate | Role::Candidate => mono > node.campaign_started + node.timeout,
                Role::Leader => false,
            };
            if due {
                self.pre_vote(id);
            }
        }
        self.promote_if_designated(id);
        if self.nodes[id].alive {
            self.stream(id);
        }
    }

    fn resample(&mut self, id: Id) {
        self.nodes[id].timeout = ELECTION_MIN + self.rng.next_below(LEASE - ELECTION_MIN);
    }

    fn pre_vote(&mut self, id: Id) {
        let mono = self.nodes[id].clock.mono(self.now);
        self.resample(id);
        let node = &mut self.nodes[id];
        node.role = Role::PreCandidate;
        node.grants = BTreeSet::from([id]);
        node.campaign_started = mono;
        let msg = Msg::PreVote {
            term: node.term + 1,
            last: node.last_log_id(),
        };
        let voters = node.membership().voters();
        self.broadcast(id, &voters, &msg);
        self.maybe_won_pre_vote(id);
    }

    fn quorum_of(&self, id: Id, set: &BTreeSet<Id>) -> bool {
        self.nodes[id]
            .membership()
            .configs
            .iter()
            .all(|config| majority(config, set))
    }

    fn maybe_won_pre_vote(&mut self, id: Id) {
        if self.nodes[id].role == Role::PreCandidate && self.quorum_of(id, &self.nodes[id].grants) {
            self.elect(id, None);
        }
    }

    /// Becomes a candidate. The node holds no admission here: a leader
    /// closed it before its transfer, and only a non-leader campaigns.
    fn elect(&mut self, id: Id, transfer_from: Option<(u64, Id)>) {
        let mono = self.nodes[id].clock.mono(self.now);
        self.resample(id);
        let node = &mut self.nodes[id];
        node.term += 1;
        node.voted_for = Some(id);
        node.vote_committed = false;
        node.touch = Some(mono);
        node.lease_enabled = true;
        node.role = Role::Candidate;
        node.leader = None;
        node.grants = BTreeSet::from([id]);
        node.campaign_started = mono;
        let msg = Msg::Vote {
            term: node.term,
            last: node.last_log_id(),
            transfer_from,
        };
        let voters = node.membership().voters();
        self.broadcast(id, &voters, &msg);
        self.maybe_won_vote(id);
    }

    fn maybe_won_vote(&mut self, id: Id) {
        if self.nodes[id].role != Role::Candidate || !self.quorum_of(id, &self.nodes[id].grants) {
            return;
        }
        let won_term = self.nodes[id].term;
        self.elected_at.entry(won_term).or_insert(self.now);
        self.note(|world| {
            let node = &world.nodes[id];
            format!("{id} leads term {} with {:?}", node.term, node.grants)
        });
        let node = &mut self.nodes[id];
        node.role = Role::Leader;
        node.vote_committed = true;
        let mut log = (*node.log).clone();
        log.push(LogEntry {
            term: node.term,
            entry: Entry::Blank,
        });
        let blank = log.len() - 1;
        node.log = Rc::new(log);
        node.leader = Some(Leader::new(blank, Phase::Collect));
        node.stream.clear();
        node.acks.clear();
        self.leader_tick(id);
    }

    fn step_down(&mut self, id: Id, term: u64) {
        let node = &mut self.nodes[id];
        if term > node.term {
            node.term = term;
            node.voted_for = None;
            node.vote_committed = false;
            node.lease_enabled = true;
        }
        node.role = Role::Follower;
        node.leader = None;
    }

    fn give_up(&mut self, id: Id) {
        self.note(|_| format!("{id} gives up its term"));
        let node = &mut self.nodes[id];
        node.role = Role::Follower;
        node.leader = None;
        node.touch = None;
    }

    // ----- message handling ------------------------------------------------

    fn deliver(&mut self, from: Id, to: Id, msg: Msg) {
        let mono = self.nodes[to].clock.mono(self.now);
        match msg {
            Msg::PreVote { term, last } => {
                let node = &self.nodes[to];
                let granted = !node.vote_leased(mono)
                    && !node.leader_leased(mono)
                    && last >= node.last_log_id()
                    && term > node.term;
                self.send(to, from, Msg::PreVoteReply { term, granted });
            }
            Msg::PreVoteReply { term, granted } => {
                let node = &mut self.nodes[to];
                if granted && node.role == Role::PreCandidate && term == node.term + 1 {
                    node.grants.insert(from);
                    self.maybe_won_pre_vote(to);
                }
            }
            Msg::Vote {
                term,
                last,
                transfer_from,
            } => self.on_vote(from, to, term, last, transfer_from, mono),
            Msg::VoteReply { term, granted } => {
                let node = &mut self.nodes[to];
                if term > node.term {
                    self.step_down(to, term);
                } else if granted && node.role == Role::Candidate && term == node.term {
                    node.grants.insert(from);
                    self.maybe_won_vote(to);
                }
            }
            Msg::Append {
                term,
                log,
                commit,
                round,
            } => self.on_append(from, to, term, &log, commit, round, mono),
            Msg::AppendReply {
                term,
                round,
                matched,
                ok,
            } => self.on_append_reply(from, to, term, round, matched, ok, mono),
            Msg::Transfer {
                term,
                to: target,
                last,
            } => {
                let node = &mut self.nodes[to];
                if node.term == term && node.voted_for == Some(from) && node.vote_committed {
                    node.lease_enabled = false;
                    if target == to && node.last_log_id() == last && node.is_voter(to) {
                        self.elect(to, Some((term, from)));
                    }
                }
            }
            Msg::ReportRequest { term } => {
                if self.nodes[to].term >= term
                    && let Some(report) = self.report(to)
                {
                    self.send(to, from, Msg::ReportReply { term, report });
                }
            }
            Msg::ReportReply { term, report } => {
                let node = &mut self.nodes[to];
                if node.term == term
                    && let Some(leader) = node.leader.as_mut()
                    && leader.phase == Phase::Collect
                {
                    leader.reports.insert(from, report);
                }
            }
            Msg::Frame { header, frame } => self.on_frame(from, to, header, frame),
            Msg::FrameAck { epoch, seq, hash } => self.on_frame_ack(from, to, epoch, seq, hash),
            Msg::Nack { tail } => {
                let peer = self.nodes[to].stream.entry(from).or_default();
                peer.known = tail;
                peer.next = tail + 1;
            }
            Msg::Prepare { marker } => {
                let node = &mut self.nodes[to];
                // Under the report lock, with the vote at the marker's epoch
                // and the durable head at its predecessor.
                if node.term == marker.at.epoch
                    && node.tail() == marker.at
                    && node.lineage == marker.at.epoch
                    && !node.diverged
                    && node.cutover_pending.is_none()
                {
                    node.marker = Some(marker);
                    let attempt = marker.attempt;
                    self.send(to, from, Msg::PrepareAck { attempt });
                }
            }
            Msg::PrepareAck { attempt } => {
                if let Some(proposal) = self.nodes[to]
                    .leader
                    .as_mut()
                    .and_then(|leader| leader.proposal.as_mut())
                    && proposal.marker.attempt == attempt
                {
                    proposal.acks.insert(from);
                }
            }
        }
    }

    fn on_vote(
        &mut self,
        from: Id,
        to: Id,
        term: u64,
        last: (u64, usize),
        transfer_from: Option<(u64, Id)>,
        mono: u64,
    ) {
        let node = &self.nodes[to];
        let authorized = node.vote_committed
            && transfer_from
                .is_some_and(|(t, leader)| t == node.term && Some(leader) == node.voted_for);
        let from_leased_leader = node.voted_for == Some(from);
        let refused_by_lease = !authorized && !from_leased_leader && node.vote_leased(mono);
        let refused_as_leader = !authorized && node.leader_leased(mono);
        let log_ok = last >= node.last_log_id();
        let vote_ok =
            term > node.term || (term == node.term && node.voted_for.is_none_or(|v| v == from));
        let granted = !refused_by_lease && !refused_as_leader && log_ok && vote_ok;
        if granted {
            self.note(|_| format!("{to} votes for {from} at {term} (transfer {transfer_from:?})"));
            // save_vote: durable, then the vote cell, then the reply.
            let node = &mut self.nodes[to];
            node.term = term;
            node.voted_for = Some(from);
            node.vote_committed = false;
            node.touch = Some(mono);
            node.lease_enabled = true;
            if node.role != Role::Follower {
                node.role = Role::Follower;
                node.leader = None;
            }
        }
        let term = self.nodes[to].term;
        self.send(to, from, Msg::VoteReply { term, granted });
    }

    #[expect(clippy::too_many_arguments, reason = "one Raft append")]
    fn on_append(
        &mut self,
        from: Id,
        to: Id,
        term: u64,
        log: &Log,
        commit: usize,
        round: u64,
        mono: u64,
    ) {
        let node = &mut self.nodes[to];
        if term < node.term {
            let current = node.term;
            self.send(
                to,
                from,
                Msg::AppendReply {
                    term: current,
                    round,
                    matched: 0,
                    ok: false,
                },
            );
            return;
        }
        if term > node.term || node.voted_for != Some(from) {
            node.lease_enabled = true;
        }
        node.term = term;
        node.voted_for = Some(from);
        node.vote_committed = true;
        if node.role != Role::Follower {
            node.role = Role::Follower;
            node.leader = None;
        }
        node.touch = Some(mono);
        let common = node
            .log
            .iter()
            .zip(log.iter())
            .take_while(|(held, sent)| held == sent)
            .count();
        if common < log.len() {
            assert!(
                common >= node.commit,
                "a committed control entry was overwritten on node {to}"
            );
            node.log = Rc::clone(log);
        }
        let new_commit = commit.min(log.len()).max(node.commit);
        if new_commit != node.commit {
            node.commit = new_commit;
            node.applied = apply(&node.log, node.commit);
            self.record_committed(to);
        }
        self.send(
            to,
            from,
            Msg::AppendReply {
                term,
                round,
                matched: log.len(),
                ok: true,
            },
        );
    }

    fn record_committed(&mut self, id: Id) {
        let node = &self.nodes[id];
        for (index, entry) in node.log[..node.commit].iter().enumerate() {
            if index < self.committed.len() {
                assert_eq!(
                    &self.committed[index], entry,
                    "two committed control entries at index {index}"
                );
            } else {
                // Decision 4: a committed designation names its epoch's only
                // writer.
                if let Entry::Designate(designation) = entry.entry {
                    self.designated.insert(designation.epoch, designation.node);
                }
                self.committed.push(entry.clone());
            }
        }
    }

    #[expect(clippy::too_many_arguments, reason = "one Raft append reply")]
    fn on_append_reply(
        &mut self,
        from: Id,
        to: Id,
        term: u64,
        round: u64,
        matched: usize,
        ok: bool,
        mono: u64,
    ) {
        if term > self.nodes[to].term {
            self.step_down(to, term);
            return;
        }
        let lease_now = self.nodes[to].lease_now(self.now, self.variant);
        let node = &mut self.nodes[to];
        if !ok || term != node.term {
            return;
        }
        let Some(leader) = node.leader.as_mut() else {
            return;
        };
        let entry = leader.matched.entry(from).or_default();
        *entry = (*entry).max(matched);
        // The heartbeat RPC times out at `heartbeat_interval`: a slower
        // reply credits nothing.
        if leader
            .sends
            .get(&round)
            .is_some_and(|stamp| mono <= stamp.mono + HEARTBEAT)
        {
            let acked = leader.acked.entry(from).or_default();
            *acked = (*acked).max(round);
        }
        self.credit(to, lease_now);
        self.advance_commit(to);
    }

    /// The newest round acknowledged by a majority of every configuration
    /// credits the lease from its send stamp.
    fn credit(&mut self, id: Id, lease_now: u64) {
        let variant = self.variant;
        let node = &mut self.nodes[id];
        let configs = membership(&node.log).configs.clone();
        let Some(leader) = node.leader.as_mut() else {
            return;
        };
        let quorum_round = configs
            .iter()
            .map(|config| {
                let mut rounds = config
                    .iter()
                    .map(|member| {
                        if *member == id {
                            leader.round
                        } else {
                            leader.acked.get(member).copied().unwrap_or(0)
                        }
                    })
                    .collect::<Vec<_>>();
                rounds.sort_unstable_by(|a, b| b.cmp(a));
                rounds[config.len() / 2]
            })
            .min()
            .unwrap_or(0);
        if quorum_round > leader.credited {
            leader.credited = quorum_round;
            let from = if variant == Variant::LeaseFromAckTime {
                lease_now
            } else {
                leader.sends[&quorum_round].lease
            };
            leader.lease_from = Some(leader.lease_from.map_or(from, |old| old.max(from)));
        }
    }

    fn advance_commit(&mut self, id: Id) {
        let node = &mut self.nodes[id];
        let Some(leader) = node.leader.as_ref() else {
            return;
        };
        let configs = &membership(&node.log).configs;
        let len = node.log.len();
        let mut commit = node.commit;
        for index in (node.commit + 1..=len).rev() {
            if node.log[index - 1].term != node.term {
                continue;
            }
            let replicated = configs.iter().all(|config| {
                let holders = config
                    .iter()
                    .filter(|member| {
                        **member == id || leader.matched.get(member).copied().unwrap_or(0) >= index
                    })
                    .count();
                holders * 2 > config.len()
            });
            if replicated {
                commit = index;
                break;
            }
        }
        if commit != node.commit {
            node.commit = commit;
            node.applied = apply(&node.log, node.commit);
            self.record_committed(id);
        }
    }

    // ----- frames, acknowledgements and truncation ------------------------

    fn report(&mut self, id: Id) -> Option<Report> {
        self.check_lineage_of(id);
        let node = &self.nodes[id];
        // Frozen by a promotion check: no report until the cutover.
        if node.cutover_pending.is_some() {
            return None;
        }
        let tail = node.tail();
        let prepared = node
            .marker
            .filter(|marker| marker.at == tail)
            .map(|marker| marker.attempt);
        Some(Report {
            node: id,
            vote_term: node.term,
            pos: node.tail_pos(),
            prepared,
        })
    }

    fn on_frame(&mut self, from: Id, to: Id, header: u64, frame: Frame) {
        let variant = self.variant;
        let node = &self.nodes[to];
        if node.diverged || node.cutover_pending.is_some() || header < node.lineage {
            return;
        }
        if header < node.term && variant != Variant::AppliesBelowVote {
            self.reached.refused_below_vote = true;
            if self.admission_open(from) {
                self.reached.deposed_offered = true;
            }
            return;
        }
        let tail = node.tail();
        if frame.seq <= tail.seq {
            if node.data[usize::try_from(frame.seq - 1).expect("small")].hash != frame.hash {
                self.diverge(to, from);
            } else {
                self.send(to, from, Msg::Nack { tail: tail.seq });
            }
            return;
        }
        if frame.seq > tail.seq + 1 {
            self.send(to, from, Msg::Nack { tail: tail.seq });
            return;
        }
        if frame.prev != tail.hash {
            self.diverge(to, from);
            return;
        }
        let accepted = match frame.kind {
            FrameKind::Step => frame.epoch > node.lineage && frame.epoch <= header,
            FrameKind::Promotion => frame.epoch > node.lineage,
            FrameKind::Write | FrameKind::Cutover => frame.epoch == node.lineage,
        };
        if !accepted {
            return;
        }
        let node = &mut self.nodes[to];
        node.data.push(frame);
        match frame.kind {
            FrameKind::Step | FrameKind::Promotion => node.lineage = frame.epoch,
            FrameKind::Write if variant == Variant::RaisedFromHeader => node.lineage = header,
            FrameKind::Write | FrameKind::Cutover => {}
        }
        if node.marker.is_some_and(|marker| marker.at != frame) {
            node.marker = None;
        }
        self.check_lineage_of(to);
        // Under the report lock: acknowledged only while the vote maps to
        // the frame's epoch.
        let node = &self.nodes[to];
        if node.term == header || variant == Variant::AppliesBelowVote {
            if frame.epoch < header && node.is_voter(to) {
                self.reached.stepped_lagging_ack = true;
            }
            self.send(
                to,
                from,
                Msg::FrameAck {
                    epoch: header,
                    seq: frame.seq,
                    hash: frame.hash,
                },
            );
        }
    }

    /// A member past its fork point with the primary its control state
    /// names truncates the suffix only when every suffix epoch was
    /// designated under quorum (annex 4.6), else it is refused as
    /// `history_diverged` and keeps its data.
    fn diverge(&mut self, id: Id, source: Id) {
        let latest = self.nodes[id].latest();
        if latest.node != source || !self.nodes[source].primary(source) {
            return;
        }
        let held = &self.nodes[id].data;
        let primary = &self.nodes[source].data;
        let common = held
            .iter()
            .zip(primary.iter())
            .take_while(|(a, b)| a.hash == b.hash)
            .count();
        if common == held.len() {
            let tail = self.nodes[id].tail().seq;
            self.send(id, source, Msg::Nack { tail });
            return;
        }
        let chain = self.nodes[source].applied.chain.clone();
        let permitted = held[common..].iter().all(|frame| {
            frame.epoch < latest.epoch
                && link_of(&chain, frame.epoch).is_some_and(|link| link.policy.automatic())
        });
        if !permitted {
            self.reached.truncation_refused = true;
            self.nodes[id].diverged = true;
            return;
        }
        let kept = if self.variant == Variant::TruncatesToBoundary {
            held.iter()
                .rposition(|frame| frame.kind != FrameKind::Write)
                .map_or(1, |at| at + 1)
                .min(common)
        } else {
            common
        };
        let kept_released = held[..kept]
            .iter()
            .any(|frame| self.released.contains_key(&(frame.seq, frame.hash)));
        for removed in &held[kept..] {
            assert!(
                !self.released.contains_key(&(removed.seq, removed.hash)),
                "a truncation removed released {removed:?}"
            );
        }
        if kept_released {
            self.reached.truncated_kept_released = true;
        }
        self.note(|_| format!("{id} truncates to {kept} from {source}"));
        let node = &mut self.nodes[id];
        node.data.truncate(kept);
        node.lineage = node.tail().epoch;
        node.marker = None;
        let tail = node.tail().seq;
        self.send(id, source, Msg::Nack { tail });
    }

    fn on_frame_ack(&mut self, from: Id, to: Id, epoch: u64, seq: u64, hash: u64) {
        let node = &mut self.nodes[to];
        if epoch != node.lineage
            || node
                .data
                .get(usize::try_from(seq - 1).expect("small"))
                .is_none_or(|frame| frame.hash != hash)
        {
            return;
        }
        let entry = node.acks.entry(from).or_insert((epoch, 0));
        if entry.0 != epoch {
            *entry = (epoch, 0);
        }
        entry.1 = entry.1.max(seq);
        let peer = node.stream.entry(from).or_default();
        peer.known = peer.known.max(seq);
        if node.leader.is_some() {
            self.release_pending(to);
        }
    }

    fn stream(&mut self, id: Id) {
        let node = &self.nodes[id];
        if !node.primary(id) || node.cutover_pending.is_some() || node.diverged {
            return;
        }
        let mono = node.clock.mono(self.now);
        let header = node.lineage;
        let head = node.tail().seq;
        let members = node.membership().members();
        for member in members {
            if member == id {
                continue;
            }
            let node = &mut self.nodes[id];
            let peer = node.stream.entry(member).or_default();
            if mono >= peer.resend_at {
                peer.next = peer.known + 1;
                peer.resend_at = mono + 300 * MS;
            }
            let mut sent = 0;
            let mut frames = Vec::new();
            while peer.next <= head && sent < STREAM_BATCH {
                frames.push(node.data[usize::try_from(peer.next - 1).expect("small")]);
                peer.next += 1;
                sent += 1;
            }
            for frame in frames {
                self.send(id, member, Msg::Frame { header, frame });
            }
        }
    }

    // ----- designation -----------------------------------------------------

    fn leader_tick(&mut self, id: Id) {
        let mono = self.nodes[id].clock.mono(self.now);
        let Some(phase) = self.nodes[id].leader.as_ref().map(|leader| leader.phase) else {
            return;
        };
        match phase {
            Phase::Collect => self.collect(id, mono),
            Phase::AwaitTransfer { target, deadline } => {
                let node = &self.nodes[id];
                let leader = node.leader.as_ref().expect("leader");
                if self.now > deadline {
                    self.give_up(id);
                    return;
                }
                if leader.matched.get(&target).copied() == Some(node.log.len()) {
                    let msg = Msg::Transfer {
                        term: node.term,
                        to: target,
                        last: node.last_log_id(),
                    };
                    let mut targets = node.membership().voters();
                    targets.insert(target);
                    self.broadcast(id, &targets, &msg);
                    self.shape(id, 0, 4 * MS);
                    let deadline = self.now + ELECTION_MIN;
                    let leader = self.nodes[id].leader.as_mut().expect("leader");
                    leader.phase = Phase::Transferred { deadline };
                }
            }
            Phase::Transferred { deadline } => {
                if self.now > deadline {
                    self.give_up(id);
                    return;
                }
            }
            Phase::Designated { index } => {
                if self.nodes[id].commit > index {
                    self.designation_applied(id);
                }
            }
            Phase::Serving => self.serve(id),
            Phase::Stalled => {}
        }
        if self.nodes[id].leader.is_none() {
            return;
        }
        self.release_pending(id);
        if self.admission_open(id)
            && self.writes < MAX_WRITES
            && self.rng.chance(self.profile.write_pct, 100)
        {
            self.write(id);
        }
        if self.profile.linearizable_reads
            && self.admission_open(id)
            && self.rng.chance(self.profile.write_pct, 100)
        {
            self.read_linearizable(id);
        }
        self.heartbeat(id, mono);
    }

    fn heartbeat(&mut self, id: Id, mono: u64) {
        let lease_now = self.nodes[id].lease_now(self.now, self.variant);
        let node = &mut self.nodes[id];
        let log_len = node.log.len();
        let leader = node.leader.as_mut().expect("leader");
        let due = leader
            .last_broadcast
            .is_none_or(|last| mono >= last + HEARTBEAT)
            || log_len > leader.sent_len
            || leader.want_round;
        if !due {
            return;
        }
        leader.round += 1;
        leader.sends.insert(
            leader.round,
            Stamp {
                mono,
                lease: lease_now,
            },
        );
        while leader.sends.len() > 64 {
            leader.sends.pop_first();
        }
        leader.last_broadcast = Some(mono);
        leader.sent_len = log_len;
        leader.want_round = false;
        let msg = Msg::Append {
            term: node.term,
            log: Rc::clone(&node.log),
            commit: node.commit,
            round: leader.round,
        };
        let targets = node.membership().members();
        self.broadcast(id, &targets, &msg);
        self.credit(id, lease_now);
        self.advance_commit(id);
    }

    fn collect(&mut self, id: Id, mono: u64) {
        let node = &self.nodes[id];
        let leader = node.leader.as_ref().expect("leader");
        // The latest designation is read from applied state once the term's
        // blank entry commits.
        if node.commit <= leader.blank {
            return;
        }
        let term = node.term;
        let voters = node.membership().voters();
        let missing = voters
            .iter()
            .filter(|voter| **voter != id && !leader.reports.contains_key(voter))
            .copied()
            .collect::<BTreeSet<_>>();
        if leader.asked_at.is_none_or(|at| mono >= at + 50 * MS) {
            self.broadcast(id, &missing, &Msg::ReportRequest { term });
            self.nodes[id].leader.as_mut().expect("leader").asked_at = Some(mono);
        }
        self.decide(id);
    }

    /// Annex 4.8, by `riffdb-replication`'s rule: an automatic `Fork` to
    /// `head` discards only epochs designated under quorum with automatic
    /// failover.
    fn fork_permitted(chain: &[Designation], head: Pos) -> bool {
        automatic_fork_permitted(chain, head)
    }

    /// ADR-0408 decision 1: (epoch, sequence), then the prepared-cutover
    /// rank; no lineage test reorders reports.
    fn rank_key(&self, report: &Report, latest: Designation) -> Option<(u64, u64, u64)> {
        let prepared = if self.variant == Variant::IgnoresPreparedRank {
            0
        } else {
            report.prepared.map_or(0, |attempt| attempt + 1)
        };
        let pos = report.pos;
        match self.variant {
            Variant::LineagePrecedence => self
                .truly_on(pos, latest)
                .then_some((pos.epoch, pos.seq, prepared)),
            Variant::RanksBySequence => Some((pos.seq, 0, prepared)),
            Variant::RankBeforeSequence => Some((prepared, pos.epoch, pos.seq)),
            _ => Some((pos.epoch, pos.seq, prepared)),
        }
    }

    /// Ranks the sealed reports (annex 4.2, ADR-0402) and designates, or
    /// transfers to the chosen designee.
    fn decide(&mut self, id: Id) {
        let Some(own) = self.report(id) else {
            return;
        };
        let node = &self.nodes[id];
        let term = node.term;
        let configs = node.membership().configs.clone();
        let mut reports = node.leader.as_ref().expect("leader").reports.clone();
        reports.insert(id, own);
        let sealed = reports
            .into_values()
            .filter(|report| {
                report.vote_term >= term
                    && configs.iter().any(|config| config.contains(&report.node))
            })
            .collect::<Vec<_>>();
        let reporters = sealed.iter().map(|report| report.node).collect();
        if !configs.iter().all(|config| majority(config, &reporters)) {
            return;
        }
        let chain = node.applied.chain.clone();
        let latest = *chain.last().expect("the seed designation");
        let policy = node.applied.policy;
        let mut hashes = BTreeMap::new();
        for report in &sealed {
            let first = *hashes
                .entry((report.pos.epoch, report.pos.seq))
                .or_insert(report.pos.hash);
            assert_eq!(
                first, report.pos.hash,
                "two reports at one (epoch, sequence) carry different history hashes"
            );
        }
        let keys = sealed
            .iter()
            .map(|report| self.rank_key(report, latest))
            .collect::<Vec<_>>();
        let Some(best) = keys.iter().flatten().max().copied() else {
            self.give_up(id);
            return;
        };
        let top = sealed
            .iter()
            .zip(&keys)
            .filter(|(_, key)| **key == Some(best))
            .map(|(report, _)| report.node)
            .collect::<BTreeSet<_>>();
        let designee = if top.contains(&latest.node) {
            latest.node
        } else if top.contains(&id) {
            id
        } else {
            *top.first().expect("a top report")
        };
        let chosen = *sealed
            .iter()
            .find(|report| report.node == designee)
            .expect("the designee reported");
        self.check_ranking(&sealed, chosen, latest);
        self.note(|_| {
            format!("{id} at {term} ranks {sealed:?}: designee {designee}, latest {latest:?}")
        });
        if designee != id {
            self.transferred.insert(designee, (term, chosen));
            if designee == latest.node && top.len() > 1 {
                self.reached.tie_transfer = true;
            }
            let leader = self.nodes[id].leader.as_mut().expect("leader");
            leader.transferring = true;
            leader.phase = Phase::AwaitTransfer {
                target: designee,
                deadline: self.now + ELECTION_MIN,
            };
            return;
        }
        // Annex 4.2: a voter's frontier is frozen once it votes, so a transfer
        // target elected in the next term designates at the report the
        // transferring leader ranked (no primary of a later epoch has existed
        // in between).
        if let Some((sent_at, sent)) = self.transferred.remove(&id)
            && sent_at + 1 == term
        {
            assert_eq!(
                sent.pos, own.pos,
                "a transfer target's frontier moved after it voted"
            );
            self.reached.transfer_frozen = true;
        }
        // Drain: a prepared report commits its cutover from the marker.
        let mut head = self.nodes[id].tail();
        if chosen.prepared.is_some() {
            let marker = self.nodes[id]
                .marker
                .expect("a prepared report holds a marker");
            let cutover = marker.cutover();
            self.register(cutover);
            let node = &mut self.nodes[id];
            node.data.push(cutover);
            node.marker = None;
            head = cutover;
        }
        if sealed
            .iter()
            .any(|report| self.lacks_released(report.pos.hash).is_some())
        {
            self.reached.lagging_reporter = true;
        }
        if id != latest.node && !self.released.is_empty() {
            self.reached.failover_after_release = true;
        }
        let anchor = Pos {
            epoch: self.nodes[id].lineage,
            seq: head.seq,
            hash: head.hash,
        };
        // ADR-0405 decision 7: only a latest designee at its epoch, or one
        // designated by `Continue`, continues.
        let kind = if id == latest.node
            && (latest.kind == DesignationKind::Continue || anchor.epoch >= latest.epoch)
        {
            DesignationKind::Continue
        } else {
            DesignationKind::Fork
        };
        if id == latest.node && latest.kind == DesignationKind::Fork && anchor.epoch < latest.epoch
        {
            assert_eq!(kind, DesignationKind::Fork, "re-Fork, never Continue");
        }
        if kind == DesignationKind::Continue && top.len() > 1 {
            self.reached.tie_continue = true;
        }
        if kind == DesignationKind::Fork && !Self::fork_permitted(&chain, anchor) {
            if !self.profile.operator_promote_accept_loss {
                self.reached.operator_stop = true;
                self.nodes[id].leader.as_mut().expect("leader").phase = Phase::Stalled;
                return;
            }
            // Operator `promote --accept-loss`: record an accepted-loss
            // receipt covering ONLY commits already released at this moment
            // that the successor's anchor lacks. Any commit released later by
            // a resumed deposed primary is NOT in this receipt.
            let history = self.history(head.hash);
            for key in self.released.keys() {
                if !history.contains(&key.1) {
                    self.accepted_loss.insert(*key);
                }
            }
            self.reached.operator_promote_accept_loss = true;
        }
        // Decision 6(d): every designee holds every released commit (a
        // stalled `Fork` designates no one).
        if let Some(lost) = self.lacks_released(head.hash) {
            let holders = sealed
                .iter()
                .filter(|report| self.history(report.pos.hash).contains(&lost.1))
                .map(|report| (report.node, self.truly_on(report.pos, latest)))
                .collect::<Vec<_>>();
            panic!(
                "designee {id} at {term} lacks released {lost:?}; reporters holding it, \
                 with whether each is on the latest lineage: {holders:?}"
            );
        }
        let node = &mut self.nodes[id];
        let mut log = (*node.log).clone();
        log.push(LogEntry {
            term,
            entry: Entry::Designate(Designation {
                node: id,
                epoch: term,
                kind,
                anchor,
                policy,
            }),
        });
        let index = log.len() - 1;
        node.log = Rc::new(log);
        let leader = node.leader.as_mut().expect("leader");
        leader.phase = Phase::Designated { index };
        leader.used = sealed;
        self.shape(id, MS / 2, 6 * MS);
        self.note(|_| format!("{id} designates itself at {term}: {kind:?} anchor {anchor:?}"));
    }

    /// The ranking property (CPC-004, ADR-0408 decision 1): the chosen
    /// report is at or above every report the designation used by (epoch,
    /// sequence). `LineagePrecedence` breaks it by definition; its control
    /// shows the loss that follows, so this check stands aside for it.
    fn check_ranking(&mut self, sealed: &[Report], chosen: Report, latest: Designation) {
        let truly_on = sealed
            .iter()
            .map(|report| self.truly_on(report.pos, latest))
            .collect::<Vec<_>>();
        for (a, on_a) in sealed.iter().zip(&truly_on) {
            if *on_a
                && sealed
                    .iter()
                    .zip(&truly_on)
                    .any(|(b, on_b)| !on_b && (b.pos.epoch, b.pos.seq) > (a.pos.epoch, a.pos.seq))
            {
                self.reached.off_lineage_ahead = true;
            }
        }
        for report in sealed {
            if self.variant != Variant::LineagePrecedence
                && (chosen.pos.epoch, chosen.pos.seq) < (report.pos.epoch, report.pos.seq)
            {
                let prepared = if chosen.prepared.is_some() && report.prepared.is_none() {
                    " (a prepared-cutover rank ordered reports of unequal epoch, sequence or hash)"
                } else {
                    ""
                };
                panic!(
                    "the designee ranks below a report it used by (epoch, sequence){prepared}: \
                     {chosen:?} under {report:?}"
                );
            }
            if report.prepared.is_some()
                && sealed.iter().any(|other| {
                    (other.pos.epoch, other.pos.seq) > (report.pos.epoch, report.pos.seq)
                })
            {
                self.reached.prepared_below = true;
            }
        }
        let best = sealed.iter().map(|report| report.pos).max();
        if let Some(best) = best {
            let tied = sealed.iter().filter(|report| report.pos == best);
            let prepared = tied
                .clone()
                .filter(|report| report.prepared.is_some())
                .count();
            if prepared > 0 && prepared < tied.count() {
                self.reached.prepared_tie = true;
            }
        }
    }

    fn designation_applied(&mut self, id: Id) {
        let node = &self.nodes[id];
        let latest = node.latest();
        let term = node.term;
        if latest.node != id || latest.epoch != term {
            self.give_up(id);
            return;
        }
        if latest.kind == DesignationKind::Continue {
            // ADR-0403: one epoch step at the anchor, with admission closed,
            // after rechecking leadership, the designation and the vote.
            let tail = node.tail_pos();
            if node.lineage >= term
                || tail.seq != latest.anchor.seq
                || tail.hash != latest.anchor.hash
            {
                self.give_up(id);
                return;
            }
            let step = next_frame(&node.tail(), term, id, FrameKind::Step, 0);
            self.register(step);
            self.note(|_| format!("{id} steps to {term} ({step:?})"));
            let node = &mut self.nodes[id];
            node.data.push(step);
            node.lineage = term;
        }
        self.nodes[id].leader.as_mut().expect("leader").phase = Phase::Serving;
    }

    /// ADR-0405: a `Fork` designee checks, under the report lock, that its
    /// vote maps to exactly its designation's epoch and its tail is the
    /// anchor, freezes its reports, and cuts over after a delay a kill may
    /// land in.
    fn promote_if_designated(&mut self, id: Id) {
        let variant = self.variant;
        let node = &self.nodes[id];
        let latest = node.latest();
        if latest.node != id
            || latest.kind != DesignationKind::Fork
            || node.lineage >= latest.epoch
            || node.cutover_pending.is_some()
            || node.closed_attempts.contains(&latest.epoch)
        {
            return;
        }
        let vote_ok = if variant == Variant::PromotesAtVote {
            node.term >= latest.epoch
        } else {
            node.term == latest.epoch
        };
        let tail = node.tail();
        let at_anchor = tail.seq == latest.anchor.seq && tail.hash == latest.anchor.hash;
        // ADR-0405 decision 1: the evidence refuses when any report the
        // ranking used is above the anchor by (epoch, sequence).
        let above = node.leader.as_ref().is_some_and(|leader| {
            leader.used.iter().any(|report| {
                (report.pos.epoch, report.pos.seq) > (latest.anchor.epoch, latest.anchor.seq)
            })
        });
        let epoch = if variant == Variant::PromotesAtVote {
            node.term
        } else {
            latest.epoch
        };
        let node = &mut self.nodes[id];
        node.closed_attempts.insert(latest.epoch);
        if above {
            self.reached.evidence_refused = true;
            self.note(|_| format!("{id} refuses its promotion evidence at {}", latest.epoch));
            return;
        }
        if vote_ok && at_anchor && !node.diverged {
            node.cutover_pending = Some(epoch);
            let at = self.now + self.between(MS, 40 * MS);
            self.schedule(at, Event::Cutover { node: id });
            // ADR-0405's checks kill the designee at each phase: here,
            // between its frozen check and its cutover.
            if self.rng.chance(1, 4) {
                let kill = self.between(self.now, at - 1);
                self.schedule(kill, Event::Fault(Fault::Kill(Target::Node(id))));
            }
        }
    }

    fn complete_cutover(&mut self, id: Id) {
        let Some(epoch) = self.nodes[id].cutover_pending else {
            return;
        };
        let promotion = next_frame(&self.nodes[id].tail(), epoch, id, FrameKind::Promotion, 0);
        self.register(promotion);
        let node = &mut self.nodes[id];
        node.data.push(promotion);
        node.lineage = epoch;
        node.cutover_pending = None;
        node.marker = None;
        self.note(|_| format!("{id} promotes at {epoch} ({promotion:?})"));
        let count = self.promotions.entry(epoch).or_default();
        *count += 1;
        assert_eq!(*count, 1, "one promotion per designation at {epoch}");
        self.reached.promoted = true;
    }

    // ----- the serving primary ---------------------------------------------

    fn serve(&mut self, id: Id) {
        // A joint configuration a predecessor left is finished, as the
        // operator's next phase would be, unless its new half excludes this
        // primary (decision 8: the designated primary leaves only after a
        // transfer); then it stays joint and releases keep counting both.
        if self.nodes[id].membership().configs.len() > 1
            && self.nodes[id].membership().configs[1].contains(&id)
            && self.nodes[id]
                .leader
                .as_ref()
                .is_some_and(|leader| leader.op.is_none())
        {
            let membership = self.nodes[id].membership().clone();
            self.nodes[id].leader.as_mut().expect("leader").op = Some(Op {
                kind: OpKind::Finish,
                old: membership.configs[0].clone(),
                new: membership.configs[1].clone(),
                step: OpStep::Final(None),
                deadline: u64::MAX,
            });
        }
        self.advance_op(id);
        self.advance_proposal(id);
    }

    fn own_policy(&self, id: Id) -> Policy {
        let node = &self.nodes[id];
        if self.variant == Variant::ReleasesByLatestPolicy {
            node.applied.policy
        } else {
            node.latest().policy
        }
    }

    fn write(&mut self, id: Id) {
        let node = &self.nodes[id];
        let epoch = node.lineage;
        let frame = next_frame(&node.tail(), epoch, id, FrameKind::Write, 0);
        let quorum = self.own_policy(id).quorum;
        self.register(frame);
        self.writes += 1;
        let mono = self.nodes[id].clock.mono(self.now);
        let node = &mut self.nodes[id];
        node.data.push(frame);
        let leader = node.leader.as_mut().expect("leader");
        leader.pending.push(Pending {
            seq: frame.seq,
            hash: frame.hash,
            epoch,
            created_at: self.now,
            quorum,
            round_after: leader.round,
            deadline: mono + LEASE,
        });
        if !quorum {
            leader.want_round = true;
        }
    }

    /// Decision 5's release recheck, after durability.
    fn release_allowed(&self, id: Id) -> bool {
        let node = &self.nodes[id];
        let latest = node.latest();
        node.alive
            && !node.paused
            && node.role == Role::Leader
            && latest.node == id
            && latest.epoch == node.term
            && node.lineage == node.term
            && self.leased(id)
    }

    fn release_configs(&self, id: Id) -> Vec<BTreeSet<Id>> {
        let node = &self.nodes[id];
        let mut configs = node.membership().configs.clone();
        // Annex 4.4: from the barrier's start until the joint configuration
        // is in place, a release also needs K voters of the new one.
        if let Some(op) = node.leader.as_ref().and_then(|leader| leader.op.as_ref())
            && matches!(op.step, OpStep::Barrier { .. } | OpStep::Joint(None))
        {
            configs.push(op.new.clone());
        }
        configs
    }

    /// ADR-0408 decision 4: K + 1 holders of `seq` among every
    /// configuration's voters, each other voter acknowledging under the
    /// primary's epoch, and the primary counting only where it is a voter.
    fn quorum_acknowledged(&self, id: Id, seq: u64, configs: &[BTreeSet<Id>], k: usize) -> bool {
        let node = &self.nodes[id];
        configs.iter().all(|config| {
            let acknowledged = config
                .iter()
                .filter(|voter| {
                    **voter != id
                        && node
                            .acks
                            .get(voter)
                            .is_some_and(|(epoch, acked)| *epoch == node.lineage && *acked >= seq)
                })
                .count();
            let primary =
                self.variant == Variant::PrimaryCountedOutsideConfiguration || config.contains(&id);
            acknowledged + usize::from(primary) > k
        })
    }

    fn read_linearizable(&mut self, id: Id) {
        let mono = self.nodes[id].clock.mono(self.now);
        let required: Vec<(u64, u64)> = self
            .released
            .keys()
            .filter(|key| !self.accepted_loss.contains(key))
            .copied()
            .collect();
        let leader = self.nodes[id].leader.as_mut().expect("leader");
        leader.pending_reads.push(PendingRead {
            round_after: leader.round,
            deadline: mono + LEASE,
            required,
        });
        leader.want_round = true;
    }

    fn release_pending(&mut self, id: Id) {
        let Some(leader) = self.nodes[id].leader.as_ref() else {
            return;
        };
        if leader.pending.is_empty() && leader.pending_reads.is_empty() {
            return;
        }
        let mono = self.nodes[id].clock.mono(self.now);
        let policy = self.own_policy(id);
        let configs = self.release_configs(id);
        let pending = leader.pending.clone();
        let pending_reads = leader.pending_reads.clone();
        let credited = leader.credited;
        let joint = configs.len() > 1;
        let mut kept = Vec::new();
        for item in pending {
            let ready = if item.quorum {
                self.quorum_acknowledged(id, item.seq, &configs, policy.k)
            } else if self.variant == Variant::LocalReleaseByLeaseOnly {
                true
            } else {
                credited > item.round_after
            };
            if ready {
                if self.release_allowed(id) {
                    // Section 5's premise (decision 8): K + 1 holders and any
                    // majority of each configuration share a node.
                    if item.quorum {
                        for config in &configs {
                            assert!(
                                policy.k + 1 + config.len() / 2 + 1 > config.len(),
                                "a commit released by {} acknowledgements that a majority of \
                                 {config:?} can miss",
                                policy.k
                            );
                        }
                    }
                    let how = if item.quorum {
                        How::Quorum
                    } else {
                        if let Some((&later_term, &t_elect)) =
                            self.elected_at.range((item.epoch + 1)..).next()
                        {
                            assert!(
                                item.created_at < t_elect,
                                "node {id} released local write ({}, {}) outside accepted-loss \
                                 receipt after term {later_term} won election",
                                item.seq,
                                item.hash
                            );
                            // A pre-failover local write whose term-local ReadIndex
                            // quorum already succeeded before `later_term` was
                            // elected belongs to the superseded epoch's accepted-loss
                            // suffix if a later `promote --accept-loss` forked past it.
                            if self.designated.keys().max().copied().unwrap_or(0) > item.epoch {
                                self.accepted_loss.insert((item.seq, item.hash));
                            }
                        }
                        self.reached.local_release = true;
                        How::Local
                    };
                    self.released.insert((item.seq, item.hash), (id, how));
                    self.note(|world| {
                        format!(
                            "{id} releases {} {how:?} acks {:?}",
                            item.seq, world.nodes[id].acks
                        )
                    });
                    if joint {
                        self.reached.joint_release = true;
                    }
                    if self.nodes[id].applied.policy != self.nodes[id].latest().policy {
                        self.reached.policy_mid_epoch = true;
                    }
                }
            } else if mono <= item.deadline {
                kept.push(item);
            }
        }
        let mut kept_reads = Vec::new();
        for read in pending_reads {
            let ready = if self.variant == Variant::LinearizableReadByLeaseOnly {
                true
            } else {
                credited > read.round_after
            };
            if ready {
                if self.release_allowed(id) {
                    let history = self.history(self.nodes[id].tail().hash);
                    for (seq, hash) in &read.required {
                        if !self.accepted_loss.contains(&(*seq, *hash)) && !history.contains(hash) {
                            panic!(
                                "linearizable read on {id} answered stale state missing released \
                                 ({seq}, {hash})"
                            );
                        }
                    }
                    self.reached.linearizable_read = true;
                }
            } else if mono <= read.deadline {
                kept_reads.push(read);
            }
        }
        let leader = self.nodes[id].leader.as_mut().expect("leader");
        leader.pending = kept;
        leader.pending_reads = kept_reads;
    }

    fn start_transfer(&mut self, id: Id, target: Id) {
        let leader = self.nodes[id].leader.as_mut().expect("leader");
        if leader.op.is_some() || leader.proposal.is_some() {
            return;
        }
        // Admission closes before the transfer is sent (decision 5); the
        // broken variant's flag leaves it open.
        leader.transferring = true;
        leader.phase = Phase::AwaitTransfer {
            target,
            deadline: self.now + ELECTION_MIN,
        };
    }

    fn change_policy(&mut self, id: Id) {
        let membership = self.nodes[id].membership().clone();
        if membership.configs.len() > 1 {
            return;
        }
        // Decision 8 bounds the latest policy's K for every configuration a
        // membership change creates, so a policy change is refused while one
        // is in flight, as ADR-0380 decision 13 refuses configuration appends
        // during a proposal (WP-984's `cluster policy` enforces the same).
        if self.variant != Variant::PolicyDuringMembership
            && self.nodes[id]
                .leader
                .as_ref()
                .is_some_and(|leader| leader.op.is_some())
        {
            return;
        }
        let voters = membership.configs[0].len();
        let quorum = !self.profile.local_policies || self.rng.chance(2, 3);
        let low = voters.div_ceil(2).saturating_sub(1).max(1);
        let high = voters - 1;
        let k = low + usize::try_from(self.rng.next_below((high - low + 1) as u64)).expect("small");
        let policy = Policy {
            quorum,
            k,
            auto: quorum,
        };
        if !k_in_range(k, voters) {
            return;
        }
        self.append(id, Entry::Policy(policy));
    }

    fn append(&mut self, id: Id, entry: Entry) -> usize {
        let shown = entry.clone();
        self.note(|_| format!("{id} appends {shown:?}"));
        let node = &mut self.nodes[id];
        let mut log = (*node.log).clone();
        log.push(LogEntry {
            term: node.term,
            entry,
        });
        node.log = Rc::new(log);
        node.log.len() - 1
    }

    fn start_membership(&mut self, id: Id) {
        let node = &self.nodes[id];
        let leader = node.leader.as_ref().expect("leader");
        if leader.op.is_some() || leader.proposal.is_some() {
            return;
        }
        let membership = node.membership().clone();
        if membership.configs.len() > 1 {
            return;
        }
        let voters = membership.configs[0].clone();
        let fresh = (0..NODES)
            .filter(|n| !voters.contains(n) && !self.retired.contains(n))
            .collect::<Vec<_>>();
        let removable = voters
            .iter()
            .filter(|v| **v != id)
            .copied()
            .collect::<Vec<_>>();
        let mut kinds = Vec::new();
        if voters.len() < MAX_VOTERS {
            kinds.extend(fresh.iter().map(|n| OpKind::Add(*n)));
        }
        if voters.len() > 3 {
            kinds.extend(removable.iter().map(|v| OpKind::Remove(*v)));
        }
        for v in &removable {
            kinds.extend(fresh.iter().map(|n| OpKind::Replace(*v, *n)));
        }
        if kinds.is_empty() {
            return;
        }
        let kind = kinds[usize::try_from(self.rng.next_below(kinds.len() as u64)).expect("small")];
        let mut new = voters.clone();
        let joining = match kind {
            OpKind::Add(n) => {
                new.insert(n);
                Some(n)
            }
            OpKind::Remove(v) => {
                new.remove(&v);
                None
            }
            OpKind::Replace(v, n) => {
                new.remove(&v);
                new.insert(n);
                Some(n)
            }
            OpKind::Finish => None,
        };
        // Decision 8: every configuration created keeps the current epoch's
        // K and the latest policy's K in range. The latest policy is the
        // newest in the log, appended or applied: one appended and not yet
        // committed governs the next designation all the same.
        let epoch_k = node.latest().policy.k;
        let latest_k = latest_policy(&node.log).k;
        if !k_in_range(epoch_k, new.len()) && k_in_range(latest_k, new.len()) {
            self.reached.epoch_k_decides = true;
        }
        for config in [&voters, &new] {
            if !k_in_range(latest_k, config.len())
                || (self.variant != Variant::MembershipIgnoresEpochK
                    && !k_in_range(epoch_k, config.len()))
            {
                return;
            }
        }
        let step = match joining {
            Some(n) if !membership.learners.contains(&n) => OpStep::Learner(None),
            Some(_) => OpStep::CatchUp {
                head: node.tail().seq,
            },
            None => self.barrier_or_joint(id, &voters, &new),
        };
        let op = Op {
            kind,
            old: voters,
            new,
            step,
            deadline: self.now + 2 * LEASE,
        };
        self.nodes[id].leader.as_mut().expect("leader").op = Some(op);
    }

    /// Annex 4.10: whether an activated cutover on this primary's history
    /// is not yet quorum-acknowledged as data. Its frame is acknowledged
    /// as data only after it activates, so until then the marker's holders
    /// alone hold it, and a configuration that drops one could leave it
    /// held by too few voters.
    fn cutover_unsettled(&self, id: Id) -> bool {
        if self.variant == Variant::NoCutoverWait {
            return false;
        }
        let node = &self.nodes[id];
        let k = node.latest().policy.k;
        let configs = node.membership().configs.clone();
        let history = self.history(node.tail().hash);
        self.released.iter().any(|((seq, hash), (_, how))| {
            *how == How::Cutover
                && history.contains(hash)
                && !self.quorum_acknowledged(id, *seq, &configs, k)
        })
    }

    /// Annex 4.4 and 4.10: before a voter configuration, wait for any
    /// activated cutover to be quorum-acknowledged (a proposed one never
    /// overlaps a change here: none is proposed while a change is open, and
    /// a change starts only with none open). Then, before a configuration
    /// excluding a current voter, fix the target T, the highest sequence
    /// quorum-acknowledged before the barrier, and wait until K voters of
    /// the new configuration alone reach it. T covers the anchor of the
    /// current designation too, since a predecessor may have
    /// quorum-acknowledged anything up to it.
    fn barrier_or_joint(&self, id: Id, old: &BTreeSet<Id>, new: &BTreeSet<Id>) -> OpStep {
        if self.cutover_unsettled(id) {
            return OpStep::Settle;
        }
        if self.variant == Variant::NoBarrier || old.is_subset(new) {
            return OpStep::Joint(None);
        }
        let node = &self.nodes[id];
        let k = node.latest().policy.k;
        let configs = node.membership().configs.clone();
        let head = node.tail().seq;
        let acknowledged = (1..=head)
            .rev()
            .find(|seq| self.quorum_acknowledged(id, *seq, &configs, k))
            .unwrap_or(0);
        let target = acknowledged.max(node.latest().anchor.seq);
        OpStep::Barrier {
            target,
            waited: false,
        }
    }

    fn advance_op(&mut self, id: Id) {
        let Some(mut op) = self.nodes[id]
            .leader
            .as_ref()
            .and_then(|leader| leader.op.clone())
        else {
            return;
        };
        let commit = self.nodes[id].commit;
        let committed = |index: Option<usize>| index.is_some_and(|index| commit > index);
        let membership = self.nodes[id].membership().clone();
        match op.step {
            OpStep::Learner(None) => {
                let joining = match op.kind {
                    OpKind::Add(n) | OpKind::Replace(_, n) => n,
                    OpKind::Remove(_) | OpKind::Finish => unreachable!("only a joining voter"),
                };
                let mut learners = membership.learners.clone();
                learners.insert(joining);
                let index = self.append(
                    id,
                    Entry::Membership(Membership {
                        configs: membership.configs.clone(),
                        learners,
                    }),
                );
                op.step = OpStep::Learner(Some(index));
            }
            OpStep::Learner(index) => {
                if committed(index) {
                    op.step = OpStep::CatchUp {
                        head: self.nodes[id].tail().seq,
                    };
                }
            }
            OpStep::CatchUp { head } => {
                let joining = match op.kind {
                    OpKind::Add(n) | OpKind::Replace(_, n) => n,
                    OpKind::Remove(_) | OpKind::Finish => unreachable!("only a joining voter"),
                };
                let node = &self.nodes[id];
                let leader = node.leader.as_ref().expect("leader");
                let caught_up = node
                    .acks
                    .get(&joining)
                    .is_some_and(|(epoch, seq)| *epoch == node.lineage && *seq >= head)
                    && leader.matched.get(&joining).copied() == Some(node.log.len());
                if caught_up {
                    op.step = self.barrier_or_joint(id, &op.old, &op.new);
                }
            }
            OpStep::Settle => {
                op.step = self.barrier_or_joint(id, &op.old, &op.new);
                if op.step != OpStep::Settle {
                    self.reached.cutover_settled = true;
                }
            }
            OpStep::Barrier { target, waited } => {
                let k = self.nodes[id].latest().policy.k;
                if self.quorum_acknowledged(id, target, &[op.new.clone()], k) {
                    if waited {
                        self.reached.barrier_waited = true;
                    }
                    op.step = OpStep::Joint(None);
                } else {
                    op.step = OpStep::Barrier {
                        target,
                        waited: true,
                    };
                }
            }
            OpStep::Joint(None) => {
                let index = self.append(
                    id,
                    Entry::Membership(Membership {
                        configs: vec![op.old.clone(), op.new.clone()],
                        learners: membership.learners.clone(),
                    }),
                );
                self.shape(id, MS / 2, 30 * MS);
                op.step = OpStep::Joint(Some(index));
            }
            OpStep::Joint(index) => {
                if committed(index) {
                    op.step = OpStep::Final(None);
                }
            }
            OpStep::Final(None) => {
                let learners = membership
                    .learners
                    .iter()
                    .filter(|n| !op.new.contains(n))
                    .copied()
                    .collect();
                let index = self.append(
                    id,
                    Entry::Membership(Membership {
                        configs: vec![op.new.clone()],
                        learners,
                    }),
                );
                self.shape(id, MS / 2, 30 * MS);
                op.step = OpStep::Final(Some(index));
            }
            OpStep::Final(index) => {
                if committed(index) {
                    for removed in op.old.difference(&op.new) {
                        self.retired.insert(*removed);
                    }
                    self.reached.membership_changed = true;
                    self.nodes[id].leader.as_mut().expect("leader").op = None;
                    return;
                }
            }
        }
        let abortable = matches!(
            op.step,
            OpStep::Learner(_) | OpStep::CatchUp { .. } | OpStep::Settle | OpStep::Barrier { .. }
        );
        let leader = self.nodes[id].leader.as_mut().expect("leader");
        // A refused change appended no voter configuration.
        leader.op = if abortable && self.now > op.deadline {
            None
        } else {
            Some(op)
        };
    }

    /// ADR-0380 at follower quorum: the primary gains the prepared rank
    /// under the report lock with its vote at its epoch, holds writes, and
    /// activates once K voters of every configuration hold the marker.
    fn propose(&mut self, id: Id) {
        let node = &self.nodes[id];
        let leader = node.leader.as_ref().expect("leader");
        if leader.op.is_some()
            || leader.proposal.is_some()
            || !node.latest().policy.quorum
            || node.term != node.lineage
        {
            return;
        }
        self.attempts += 1;
        let marker = Marker {
            at: node.tail(),
            attempt: self.attempts,
            proposer: id,
        };
        let node = &mut self.nodes[id];
        node.marker = Some(marker);
        node.leader.as_mut().expect("leader").proposal = Some(Proposal {
            marker,
            acks: BTreeSet::new(),
            resend_at: 0,
        });
    }

    fn advance_proposal(&mut self, id: Id) {
        let mono = self.nodes[id].clock.mono(self.now);
        let Some(proposal) = self.nodes[id]
            .leader
            .as_ref()
            .and_then(|leader| leader.proposal.clone())
        else {
            return;
        };
        let k = self.nodes[id].latest().policy.k;
        let configs = self.release_configs(id);
        let held = configs.iter().all(|config| {
            config
                .iter()
                .filter(|voter| **voter != id && proposal.acks.contains(voter))
                .count()
                >= k
        });
        if held {
            if !self.release_allowed(id) || self.nodes[id].term != proposal.marker.at.epoch {
                return;
            }
            let cutover = proposal.marker.cutover();
            self.register(cutover);
            self.released
                .insert((cutover.seq, cutover.hash), (id, How::Cutover));
            self.reached.cutover_activated = true;
            let node = &mut self.nodes[id];
            node.data.push(cutover);
            node.marker = None;
            node.leader.as_mut().expect("leader").proposal = None;
            return;
        }
        if mono >= proposal.resend_at {
            let voters = self.nodes[id].membership().voters();
            self.broadcast(
                id,
                &voters,
                &Msg::Prepare {
                    marker: proposal.marker,
                },
            );
            let leader = self.nodes[id].leader.as_mut().expect("leader");
            if let Some(open) = leader.proposal.as_mut() {
                open.resend_at = mono + 100 * MS;
            }
        }
    }
}

fn seeds(base: u64, count: u64) -> impl Iterator<Item = u64> {
    let scale = std::env::var("RIFFDB_CONTROL_PLANE_MODEL_SEEDS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(1)
        .max(1);
    (0..count * scale).map(move |index| base ^ index.wrapping_mul(0x9E37_79B9_7F4A_7C15))
}

fn run(variant: Variant, profile: Profile, seed: u64) -> Reached {
    let mut world = World::new(variant, profile, seed);
    world.run();
    world.reached
}

/// Runs runs the property explorations and returns, per counter, how many
/// runs reached it.
fn explore(profile: Profile, base: u64, pinned: &[u64], count: u64) -> (u64, Vec<Reached>) {
    let mut runs = Vec::new();
    for seed in pinned.iter().copied().chain(seeds(base, count)) {
        let outcome = catch_unwind(AssertUnwindSafe(|| run(Variant::Correct, profile, seed)));
        match outcome {
            Ok(reached) => runs.push(reached),
            Err(payload) => {
                eprintln!("seed {seed:#x} failed");
                std::panic::resume_unwind(payload);
            }
        }
    }
    (runs.len() as u64, runs)
}

fn count(runs: &[Reached], reached: impl Fn(&Reached) -> bool) -> usize {
    runs.iter().filter(|run| reached(run)).count()
}

/// The first seed of the budget whose run a broken rule fails, and the
/// failed check's message.
fn caught(
    variant: Variant,
    profile: Profile,
    pinned: &[u64],
    base: u64,
    budget: u64,
) -> Option<(u64, String)> {
    for seed in pinned.iter().copied().chain(seeds(base, budget)) {
        let outcome = catch_unwind(AssertUnwindSafe(|| run(variant, profile, seed)));
        if let Err(payload) = outcome {
            // A control counts only where the correct model keeps every
            // property on the same seed, so what is caught is the control's
            // own departure.
            let message = panic_message(&*payload);
            let correct = catch_unwind(AssertUnwindSafe(|| run(Variant::Correct, profile, seed)));
            if correct.is_err() {
                continue;
            }
            return Some((seed, message));
        }
    }
    None
}

fn assert_caught_by(variant: Variant, profile: Profile, expected: &str) {
    assert_caught_after(variant, profile, &[], expected);
}

/// As `assert_caught_by`, with `pinned` seeds searched first.
fn assert_caught_after(variant: Variant, profile: Profile, pinned: &[u64], expected: &str) {
    let (seed, message) = caught(variant, profile, pinned, 0x0983_0001, 2_000)
        .unwrap_or_else(|| panic!("{variant:?} is caught within the budget"));
    assert!(
        message.contains(expected),
        "{variant:?} (seed {seed:#x}) was caught by another check: {message}"
    );
}

const SEEDS: u64 = 300;

/// The schedules ADR-0408 restated the rules for, pinned in the exploration
/// bases: the lineage-precedence loss (failover), a second failover loss, a
/// growth schedule, the two WP-983 review schedules in which a policy change
/// during a membership change released below decision 8's K, and the
/// reconfiguration schedule whose barrier left an activated cutover held
/// only by the dropped voter.
const FAILOVER_PINNED: [u64; 2] = [0x3db8_44f0_3cfd_1b76, 0xda88_bb5a_1ce6_d937];
const RECONFIGURATION_PINNED: [u64; 2] = [0x254c_938d_cf94_7096, 0xe47f_8cb6_f0d2_1655];
const GROWTH_PINNED: [u64; 2] = [0xb087_ac66_c9cc_af5f, 0xe836_ccd0_8d33_6239];

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_default()
}

#[test]
fn failover_schedules_keep_one_writer_and_every_released_commit() {
    let (total, runs) = explore(FAILOVER, 0x0387_0001, &FAILOVER_PINNED, SEEDS);
    let report = [
        ("lease race", count(&runs, |r| r.lease_race)),
        ("lagging reporter", count(&runs, |r| r.lagging_reporter)),
        (
            "failover after release",
            count(&runs, |r| r.failover_after_release),
        ),
        (
            "off-lineage report ahead",
            count(&runs, |r| r.off_lineage_ahead),
        ),
        (
            "truncation kept released",
            count(&runs, |r| r.truncated_kept_released),
        ),
        (
            "frame refused below vote",
            count(&runs, |r| r.refused_below_vote),
        ),
        (
            "stepped lagging ack",
            count(&runs, |r| r.stepped_lagging_ack),
        ),
        ("tie continue", count(&runs, |r| r.tie_continue)),
        ("tie transfer", count(&runs, |r| r.tie_transfer)),
        ("promoted", count(&runs, |r| r.promoted)),
        (
            "promotion crash completed",
            count(&runs, |r| r.promotion_crash_completed),
        ),
        (
            "transfer target frozen",
            count(&runs, |r| r.transfer_frozen),
        ),
        (
            "joint: failover over a lagging reporter, then truncation",
            count(&runs, |r| {
                r.failover_after_release && r.lagging_reporter && r.truncated_kept_released
            }),
        ),
    ];
    eprintln!("failover over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

#[test]
fn reconfiguration_schedules_keep_every_released_commit() {
    let (total, runs) = explore(RECONFIGURATION, 0x0387_0002, &RECONFIGURATION_PINNED, SEEDS);
    let report = [
        ("membership changed", count(&runs, |r| r.membership_changed)),
        ("barrier waited", count(&runs, |r| r.barrier_waited)),
        ("joint release", count(&runs, |r| r.joint_release)),
        ("policy mid-epoch", count(&runs, |r| r.policy_mid_epoch)),
        ("local release", count(&runs, |r| r.local_release)),
        ("operator stop", count(&runs, |r| r.operator_stop)),
        ("cutover activated", count(&runs, |r| r.cutover_activated)),
        ("cutover settled", count(&runs, |r| r.cutover_settled)),
        ("prepared tie", count(&runs, |r| r.prepared_tie)),
        ("prepared below", count(&runs, |r| r.prepared_below)),
        (
            "joint: barrier, then failover over a lagging reporter",
            count(&runs, |r| r.barrier_waited && r.failover_after_release),
        ),
    ];
    eprintln!("reconfiguration over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

#[test]
fn beyond_the_clock_bound_only_real_time_exclusion_is_lost() {
    let (total, runs) = explore(BEYOND, 0x0387_0003, &[], SEEDS);
    let report = [
        ("overlap", count(&runs, |r| r.overlap)),
        (
            "deposed primary offered a frame",
            count(&runs, |r| r.deposed_offered),
        ),
        ("lagging reporter", count(&runs, |r| r.lagging_reporter)),
        (
            "failover after release",
            count(&runs, |r| r.failover_after_release),
        ),
        (
            "joint: overlap and failover over a lagging reporter",
            count(&runs, |r| {
                r.overlap && r.failover_after_release && r.lagging_reporter
            }),
        ),
    ];
    eprintln!("beyond the bound over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

#[test]
fn lease_races_keep_real_time_exclusion_within_the_bound() {
    let (total, runs) = explore(LEASE_RACE, 0x0387_0004, &[], SEEDS);
    let report = [
        (
            "deposed primary unaware",
            count(&runs, |r| r.deposed_unaware),
        ),
        (
            "failover after release",
            count(&runs, |r| r.failover_after_release),
        ),
    ];
    eprintln!("lease races over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

#[test]
fn growth_schedules_keep_k_in_range_for_every_configuration() {
    let (total, runs) = explore(GROWTH, 0x0387_0005, &GROWTH_PINNED, SEEDS);
    let report = [
        ("membership changed", count(&runs, |r| r.membership_changed)),
        (
            "refused by the epoch's own K",
            count(&runs, |r| r.epoch_k_decides),
        ),
        ("policy mid-epoch", count(&runs, |r| r.policy_mid_epoch)),
    ];
    eprintln!("growth over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

/// ADR-0408's lineage-precedence schedule, pinned. Node 0, the epoch 1
/// primary, writes to 56 while only 36 reaches node 2, whose acknowledgement
/// releases 34. Node 2 is designated `Fork` at (1, 36), promotes at epoch 3
/// and continues; node 0 keeps (1, 56); node 1 lags at (1, 33). In term 10
/// the reporting majority is {0, 1}: ranked by (epoch, sequence), node 0,
/// which holds 34, is designated, and no released commit is lost.
#[test]
fn the_lineage_precedence_schedule_keeps_every_released_commit() {
    let reached = run(Variant::Correct, FAILOVER, FAILOVER_PINNED[0]);
    assert!(reached.failover_after_release && reached.off_lineage_ahead);
    let lost = catch_unwind(AssertUnwindSafe(|| {
        run(Variant::LineagePrecedence, FAILOVER, FAILOVER_PINNED[0])
    }))
    .err()
    .map(|payload| panic_message(&*payload));
    assert!(
        lost.as_deref()
            .is_some_and(|message| message.contains("designee 1 at 10 lacks released (34,")),
        "the old rule no longer loses 34 on the pinned schedule: {lost:?}"
    );
}

/// The loss of `variant` on `profile`'s pinned `seed`, if it loses one.
fn loss(variant: Variant, profile: Profile, seed: u64) -> Option<String> {
    catch_unwind(AssertUnwindSafe(|| run(variant, profile, seed)))
        .err()
        .map(|payload| panic_message(&*payload))
}

/// ADR-0408's joint-configuration schedule, pinned: a primary that is a
/// voter of the old half only releases 84 with K = 1 per configuration.
/// Counting each configuration's own holders, no designee lacks it; counting
/// the primary in the half it is not a voter of loses it.
#[test]
fn the_joint_configuration_failover_schedule_keeps_every_released_commit() {
    let reached = run(Variant::Correct, FAILOVER, FAILOVER_PINNED[1]);
    assert!(reached.failover_after_release);
    let lost = loss(
        Variant::PrimaryCountedOutsideConfiguration,
        FAILOVER,
        FAILOVER_PINNED[1],
    );
    assert!(
        lost.as_deref()
            .is_some_and(|message| message.contains("designee 1 at 8 lacks released (84,")),
        "counting the primary outside its configuration no longer loses 84: {lost:?}"
    );
}

/// The growth schedule of the same shape, pinned: a joint configuration
/// [{0, 1, 2}, {0, 2, 4}] during a membership change.
#[test]
fn the_joint_configuration_growth_schedule_keeps_every_released_commit() {
    let reached = run(Variant::Correct, GROWTH, GROWTH_PINNED[0]);
    assert!(reached.joint_release);
    let lost = loss(
        Variant::PrimaryCountedOutsideConfiguration,
        GROWTH,
        GROWTH_PINNED[0],
    );
    assert!(
        lost.as_deref()
            .is_some_and(|message| message.contains("designee 2 at 7 lacks released (94,")),
        "counting the primary outside its configuration no longer loses 94: {lost:?}"
    );
}

#[test]
fn a_lease_without_its_clock_bound_margin_is_caught() {
    assert_caught_by(
        Variant::LeaseWithoutMargin,
        LEASE_RACE,
        "overlapping real times",
    );
}

#[test]
fn a_lease_credited_at_acknowledgement_time_is_caught() {
    assert_caught_by(
        Variant::LeaseFromAckTime,
        FAILOVER,
        "overlapping real times",
    );
}

#[test]
fn a_lease_on_a_clock_that_stops_in_suspension_is_caught() {
    assert_caught_by(
        Variant::LeaseOnMonotonicClock,
        FAILOVER,
        "overlapping real times",
    );
}

#[test]
fn a_transfer_sent_with_admission_open_is_caught() {
    assert_caught_by(
        Variant::TransferWithAdmissionOpen,
        FAILOVER,
        "overlapping real times",
    );
}

#[test]
fn a_frame_applied_below_the_vote_is_caught() {
    assert_caught_by(
        Variant::AppliesBelowVote,
        BEYOND,
        "a transfer target's frontier moved after it voted",
    );
}

#[test]
fn lineage_precedence_is_caught() {
    assert_caught_by(Variant::LineagePrecedence, FAILOVER, "lacks released");
}

#[test]
/// The joint-configuration loss is rarer than 1 in 2,000 runs from the
/// control base, so the search starts from the pinned growth seed, part of
/// the exploration bases (ADR-0408 Checks).
fn a_primary_counted_outside_its_configuration_is_caught() {
    assert_caught_after(
        Variant::PrimaryCountedOutsideConfiguration,
        GROWTH,
        &GROWTH_PINNED,
        "lacks released",
    );
}

#[test]
fn a_ranking_by_sequence_alone_is_caught() {
    assert_caught_by(
        Variant::RanksBySequence,
        FAILOVER,
        "the designee ranks below a report it used",
    );
}

#[test]
fn a_prepared_rank_compared_before_sequence_is_caught() {
    assert_caught_by(
        Variant::RankBeforeSequence,
        RECONFIGURATION,
        "prepared-cutover rank ordered reports of unequal",
    );
}

#[test]
fn a_ranking_without_the_prepared_rank_is_caught() {
    assert_caught_by(
        Variant::IgnoresPreparedRank,
        RECONFIGURATION,
        "lacks released",
    );
}

#[test]
fn a_voter_dropped_without_the_barrier_is_caught() {
    assert_caught_by(Variant::NoBarrier, RECONFIGURATION, "lacks released");
}

// req: CPC-017
#[test]
fn a_membership_change_without_the_cutover_wait_is_caught() {
    assert_caught_after(
        Variant::NoCutoverWait,
        RECONFIGURATION,
        &RECONFIGURATION_PINNED,
        "lacks released",
    );
}

#[test]
fn a_membership_change_ignoring_the_epochs_k_is_caught() {
    assert_caught_by(
        Variant::MembershipIgnoresEpochK,
        GROWTH,
        "acknowledgements that a majority of",
    );
}

#[test]
fn a_policy_change_during_a_membership_change_is_caught() {
    assert_caught_after(
        Variant::PolicyDuringMembership,
        RECONFIGURATION,
        &RECONFIGURATION_PINNED,
        "acknowledgements that a majority of",
    );
}

#[test]
fn a_release_by_the_latest_policy_is_caught() {
    assert_caught_by(
        Variant::ReleasesByLatestPolicy,
        RECONFIGURATION,
        "lacks released",
    );
}

#[test]
fn a_truncation_to_the_latest_boundary_is_caught() {
    assert_caught_by(
        Variant::TruncatesToBoundary,
        FAILOVER,
        "a truncation removed released",
    );
}

#[test]
fn an_epoch_raised_from_a_frame_header_is_caught() {
    assert_caught_by(
        Variant::RaisedFromHeader,
        FAILOVER,
        "reports an epoch its history does not step to",
    );
}

#[test]
fn a_promotion_at_its_votes_epoch_is_caught() {
    assert_caught_by(Variant::PromotesAtVote, FAILOVER, "two writers of epoch");
}

// req: CPC-009
#[test]
fn frozen_clock_pause_under_quorum_never_answers_stale_linearizable_reads() {
    let (total, runs) = explore(FROZEN_PAUSE_QUORUM, 0x0985_0001, &[], SEEDS);
    let report = [
        ("overlap", count(&runs, |r| r.overlap)),
        ("linearizable read", count(&runs, |r| r.linearizable_read)),
        (
            "frozen resume probe",
            count(&runs, |r| r.frozen_resume_probe),
        ),
        (
            "failover after release",
            count(&runs, |r| r.failover_after_release),
        ),
    ];
    eprintln!("frozen-clock pause (quorum) over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

// req: CPC-009
#[test]
fn frozen_clock_pause_under_local_never_answers_stale_reads_or_unreceipted_writes() {
    let (total, runs) = explore(FROZEN_PAUSE_LOCAL, 0x0985_0002, &[], SEEDS);
    let report = [
        ("overlap", count(&runs, |r| r.overlap)),
        ("local release", count(&runs, |r| r.local_release)),
        ("linearizable read", count(&runs, |r| r.linearizable_read)),
        (
            "operator promote --accept-loss",
            count(&runs, |r| r.operator_promote_accept_loss),
        ),
        (
            "frozen resume probe",
            count(&runs, |r| r.frozen_resume_probe),
        ),
    ];
    eprintln!("frozen-clock pause (local) over {total} runs: {report:?}");
    for (name, reached) in report {
        assert!(reached > 0, "no run reached: {name}");
    }
}

// req: CPC-009
#[test]
fn a_linearizable_read_by_lease_only_answers_stale_state_after_frozen_pause() {
    assert_caught_by(
        Variant::LinearizableReadByLeaseOnly,
        FROZEN_PAUSE_QUORUM,
        "answered stale state",
    );
}

// req: CPC-009
#[test]
fn a_local_release_by_lease_only_loses_writes_outside_accepted_loss_after_frozen_pause() {
    assert_caught_by(
        Variant::LocalReleaseByLeaseOnly,
        FROZEN_PAUSE_LOCAL,
        "outside accepted-loss receipt",
    );
}

/// Replays one run with its event trace: set
/// `RIFFDB_CONTROL_PLANE_MODEL_REPLAY` to `failover|reconfiguration|growth|beyond`,
/// a variant name and a seed, separated by spaces.
#[test]
fn replay_one_seed_with_its_trace() {
    let Ok(spec) = std::env::var("RIFFDB_CONTROL_PLANE_MODEL_REPLAY") else {
        return;
    };
    let parts = spec.split_whitespace().collect::<Vec<_>>();
    let profile = match parts[0] {
        "failover" => FAILOVER,
        "reconfiguration" => RECONFIGURATION,
        "growth" => GROWTH,
        _ => BEYOND,
    };
    let variant = [
        Variant::Correct,
        Variant::LeaseWithoutMargin,
        Variant::LeaseFromAckTime,
        Variant::LeaseOnMonotonicClock,
        Variant::TransferWithAdmissionOpen,
        Variant::AppliesBelowVote,
        Variant::LineagePrecedence,
        Variant::PrimaryCountedOutsideConfiguration,
        Variant::RanksBySequence,
        Variant::RankBeforeSequence,
        Variant::IgnoresPreparedRank,
        Variant::NoBarrier,
        Variant::MembershipIgnoresEpochK,
        Variant::PolicyDuringMembership,
        Variant::ReleasesByLatestPolicy,
        Variant::TruncatesToBoundary,
        Variant::RaisedFromHeader,
        Variant::PromotesAtVote,
    ]
    .into_iter()
    .find(|variant| format!("{variant:?}") == parts[1])
    .expect("a variant name");
    let seed = u64::from_str_radix(parts[2].trim_start_matches("0x"), 16).expect("a hex seed");
    let mut world = World::new(variant, profile, seed);
    world.trace = Some(Vec::new());
    let outcome = catch_unwind(AssertUnwindSafe(|| world.run()));
    for line in world.trace.take().unwrap_or_default() {
        eprintln!("{line}");
    }
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}
