//! The validator self-test (END-019, END-025, END-018, END-013).
//!
//! [`Bundle::campaign`] builds one complete, qualifying campaign attempt:
//! the ADR-0386 topology shape, the frozen manifest, a two-scenario catalog
//! and its schedule, action results with witnesses, the ledger, provider
//! records inside the 148 machine-hour ceiling, per-machine host validity,
//! a clean recorded history, and the receipt. Each [`Case`] plants one
//! failure class into a copy and states the class or rejection the
//! validator must derive. `scripts/multi-node-endurance --self-test` and the
//! public-boundary tests run every case.

use super::action::{ActionResult, Outcome, SkipReason, Witness, witness};
use super::budget::{CAMPAIGN_CEILING_MINUTES, CAMPAIGN_PHASES, MINUTE_MS, Phase};
use super::catalog::{Catalog, Family, Scenario};
use super::host::{CpuCounters, HostValidity};
use super::ledger::{Entry, Frozen, Ledger, LedgerOutcome};
use super::manifest::{
    Acknowledgement, AttemptKind, Candidate, CommitProfile, DatabaseBinding, HISTORY_STEPS,
    HistoryPhase, Manifest, ProfilePolicy, TopologyBinding,
};
use super::provider::{ProviderKind, ProviderMachine, ProviderSummary, Provisioning};
use super::receipt::{
    Bindings, HistorySummary, HostRecordBinding, HostRecordMachine, PhaseRecord, Receipt, Role,
    RoleChange, Source, Stop, StopReason,
};
use super::schedule::{Action, Schedule, ScheduledAction};
use super::topology::{
    Disk, DiskClass, LOAD, Link, LinkPurpose, Machine, MachineRole, ProfileId, Shape, Slot,
    Topology, TopologyKind,
};
use super::validate::{
    Classification, HistoryInput, Inputs, PartialCause, ShakeDownEvidence, Verdict, validate,
};
use super::{
    ACTION_RESULT_SCHEMA, CATALOG_SCHEMA, FindingCode, LEDGER_SCHEMA, Loaded, MANIFEST_SCHEMA,
    PROVIDER_SCHEMA, RECEIPT_SCHEMA, SCHEDULE_SCHEMA, TOPOLOGY_SCHEMA, canonical_bytes, parse,
    sha256_hex,
};
use crate::history::record::{
    Checkpoint, CheckpointNode, ClockAnchor, DatabaseProfile, Fault, FaultClass, Language,
    LogChunk, Profile, Read, ReadPolicy, Record, Recovered, ResultClass, Step, TailEntry, Write,
};
use crate::history::recorder::Recorder;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// The attempt's start, Unix milliseconds.
pub const T0: u64 = 1_800_000_000_000;
/// The history clock's origin, nanoseconds.
const H0: u64 = 500_000_000_000;
const MS_NS: u64 = 1_000_000;
const HOUR_MS: u64 = 3_600_000;
/// The self-test's final-checkpoint bound, seconds.
const BOUND_SECONDS: u32 = 60;
/// The history-phase operations the self-test's manifest demands: its own
/// scale, small enough to check in every case, and exactly what the clean
/// history runs inside its five steps (three appends, a linearizable read,
/// nine steady reads, and five steady appends).
pub const SELF_TEST_HISTORY_OPERATIONS: u64 = 18;
/// The self-test manifest's gap bound and hourly floors: the clean history
/// runs a read every [`DENSE_MS`] and an append every [`WRITE_MS`], twice
/// each floor.
const MAX_GAP_SECONDS: u32 = 120;
const MIN_COMMANDS_PER_HOUR: u32 = 30;
const MIN_READS_PER_HOUR: u32 = 60;
/// The clean history's steady workload: one read this often.
const DENSE_MS: u64 = 30_000;
/// The clean history's steady workload: one append this often, to `k2`.
const WRITE_MS: u64 = 60_000;
/// How far the history clock's origin lies before profile A's phase, on the
/// wall clock: the anchor places history millisecond `h` at Unix
/// millisecond `A_START - ANCHOR_LEAD_MS + h`.
const ANCHOR_LEAD_MS: u64 = 200_000;

/// The self-test's clock anchor.
#[must_use]
pub fn self_test_anchor() -> ClockAnchor {
    ClockAnchor {
        monotonic_ns: H0,
        unix_ns: (A_START - ANCHOR_LEAD_MS) * MS_NS,
    }
}

fn digest(tag: &str) -> String {
    sha256_hex(tag.as_bytes())
}

/// What a case expects the validator to derive.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Expect {
    /// This class and partial cause.
    Class(Classification, Option<PartialCause>),
    /// A rejection naming this finding.
    Rejected(FindingCode),
}

/// Which bound document a case alters after its digests were bound.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tamper {
    /// The schedule changes after the receipt bound it.
    Schedule,
    /// The history changes after the receipt bound it.
    History,
}

/// One complete attempt's evidence.
#[derive(Clone, Debug)]
pub struct Bundle {
    /// The topology shape.
    pub topology: Topology,
    /// The manifest.
    pub manifest: Manifest,
    /// The catalog.
    pub catalog: Catalog,
    /// The schedule.
    pub schedule: Schedule,
    /// The ledger.
    pub ledger: Ledger,
    /// The provider summary.
    pub provider: ProviderSummary,
    /// The action results.
    pub actions: Vec<ActionResult>,
    /// The history, one record list per worker file.
    pub history: Vec<Vec<Record>>,
    /// The receipt.
    pub receipt: Receipt,
    /// Packages closed at the receipt's revision.
    pub closed: BTreeSet<String>,
    /// Extra JSON merged into the receipt before validation, for the
    /// redaction cases.
    pub receipt_extra: Option<(String, serde_json::Value)>,
    /// A document altered after binding.
    pub tamper: Option<Tamper>,
    /// Whether the receipt claims the case's expected class (otherwise it
    /// keeps its own claim).
    pub claim_expected: bool,
    /// The digests the ledger froze at registration; `None` freezes the
    /// bundle's own documents.
    pub frozen: Option<Frozen>,
    /// The resolved shake-down receipt.
    pub shake_down: Option<ShakeDownEvidence>,
    /// A forgery applied to the receipt after its summaries were derived
    /// from the evidence, as a publisher lying about them would.
    pub forge: Option<fn(&mut Receipt)>,
    /// Each history file's clock anchor, by file; the last one repeats.
    pub anchors: Vec<ClockAnchor>,
}

fn machine(id: &str, role: MachineRole, disk: &str) -> Machine {
    let shape = match role {
        MachineRole::Replica => Shape {
            vcpu: 4,
            memory_gib: 16,
        },
        MachineRole::Load => Shape {
            vcpu: 8,
            memory_gib: 32,
        },
    };
    Machine {
        machine: id.into(),
        role,
        shape,
        data_disk: Disk {
            disk: disk.into(),
            size_gib: 250,
            class: DiskClass::DurableSsd,
            device_mapper: role == MachineRole::Replica,
        },
        cloud: None,
    }
}

/// Every ordered peer pair of each profile and a client link to every
/// slot, for `slots` of `(slot, profile, machine)`.
#[must_use]
pub fn links_for(slots: &[(&str, ProfileId)]) -> Vec<Link> {
    let mut links = Vec::new();
    for (from, from_profile) in slots {
        links.push(Link {
            link: format!("load-{from}"),
            from: LOAD.into(),
            to: (*from).into(),
            purpose: LinkPurpose::Client,
        });
        for (to, to_profile) in slots {
            if from != to && from_profile == to_profile {
                links.push(Link {
                    link: format!("{from}-{to}"),
                    from: (*from).into(),
                    to: (*to).into(),
                    purpose: LinkPurpose::Peer,
                });
            }
        }
    }
    links
}

/// ADR-0386 decision 1's topology shape.
#[must_use]
pub fn campaign_topology() -> Topology {
    let slots = [
        ("a1", ProfileId::A, "m1"),
        ("a2", ProfileId::A, "m2"),
        ("a3", ProfileId::A, "m3"),
        ("a4", ProfileId::A, "m4"),
        ("a5", ProfileId::A, "m5"),
        ("b1", ProfileId::B, "m1"),
        ("b2", ProfileId::B, "m2"),
    ];
    Topology {
        schema: TOPOLOGY_SCHEMA.into(),
        kind: TopologyKind::Cloud,
        machines: vec![
            machine("m1", MachineRole::Replica, "d1"),
            machine("m2", MachineRole::Replica, "d2"),
            machine("m3", MachineRole::Replica, "d3"),
            machine("m4", MachineRole::Replica, "d4"),
            machine("m5", MachineRole::Load, "d5"),
        ],
        slots: slots
            .iter()
            .map(|(slot, profile, machine)| Slot {
                slot: (*slot).into(),
                profile: *profile,
                machine: (*machine).into(),
            })
            .collect(),
        links: links_for(&slots.map(|(slot, profile, _)| (slot, profile))),
    }
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

/// The campaign's frozen profiles.
#[must_use]
pub fn campaign_profiles() -> Vec<ProfilePolicy> {
    vec![
        ProfilePolicy {
            profile: ProfileId::A,
            primary: "a1".into(),
            voters: strings(&["a1", "a2", "a3"]),
            followers: strings(&["a4", "a5"]),
            commit_profile: CommitProfile::Standard,
            commit_acknowledgement: Acknowledgement::Quorum,
            quorum_ack_followers: 1,
            auto_failover: true,
            control_plane: true,
            measured_minutes: 24 * 60,
            measured_seconds: None,
            max_operation_gap_seconds: MAX_GAP_SECONDS,
            min_commands_per_hour: MIN_COMMANDS_PER_HOUR,
            min_reads_per_hour: MIN_READS_PER_HOUR,
        },
        ProfilePolicy {
            profile: ProfileId::B,
            primary: "b1".into(),
            voters: Vec::new(),
            followers: strings(&["b2"]),
            commit_profile: CommitProfile::Hardened,
            commit_acknowledgement: Acknowledgement::Local,
            quorum_ack_followers: 0,
            auto_failover: false,
            control_plane: false,
            measured_minutes: 3 * 60,
            measured_seconds: None,
            max_operation_gap_seconds: MAX_GAP_SECONDS,
            min_commands_per_hour: MIN_COMMANDS_PER_HOUR,
            min_reads_per_hour: MIN_READS_PER_HOUR,
        },
    ]
}

fn scenario(id: &str, family: Family, prerequisites: &[&str], witness: &str) -> Scenario {
    Scenario {
        id: id.into(),
        family,
        profile: ProfileId::A,
        timing: "every lap".into(),
        prerequisites: strings(prerequisites),
        witness: witness.into(),
        once_only: false,
    }
}

fn scheduled(
    id: &str,
    phase: Phase,
    at: u32,
    scenario: &str,
    run: u32,
    action: Action,
) -> ScheduledAction {
    ScheduledAction {
        id: id.into(),
        phase,
        at_second: at,
        scenario: Some(scenario.into()),
        run: Some(run),
        action,
    }
}

fn result(action: &ScheduledAction, at_ms: u64, witness: Option<&str>) -> ActionResult {
    ActionResult {
        schema: ACTION_RESULT_SCHEMA.into(),
        action: action.id.clone(),
        scenario: action.scenario.clone(),
        kind: action.action.kind().into(),
        slot: action.action.slot().map(str::to_owned),
        links: action
            .action
            .links()
            .into_iter()
            .map(str::to_owned)
            .collect(),
        started_ms: at_ms,
        finished_ms: at_ms + 500,
        outcome: Outcome::Ok,
        skipped: None,
        evidence_sha256: digest(&action.id),
        before: Some(10),
        after: Some(12),
        witness: witness.map(|w| Witness {
            observation: w.into(),
            observed_ms: at_ms + 400,
        }),
    }
}

fn placeholder_frozen() -> Frozen {
    Frozen {
        manifest_sha256: digest("frozen manifest"),
        catalog_sha256: digest("frozen catalog"),
        schedule_sha256: digest("frozen schedule"),
    }
}

/// Each slot's manifest role at bring-up, and the role changes of the
/// schedule's kills and restarts inside their action windows.
fn campaign_roles(a_start: u64, b_start: u64) -> Vec<RoleChange> {
    let change = |slot: &str, role: Role, at_ms: u64| RoleChange {
        slot: slot.into(),
        role,
        at_ms,
    };
    let at = |second: u64| a_start + second * 1000 + 100;
    vec![
        change("a1", Role::Primary, T0 + 60_000),
        change("a2", Role::Voter, T0 + 60_000),
        change("a3", Role::Voter, T0 + 60_000),
        change("a4", Role::Learner, T0 + 60_000),
        change("a5", Role::Learner, T0 + 60_000),
        change("b1", Role::Primary, b_start),
        change("b2", Role::Follower, b_start),
        change("a3", Role::Down, at(1200)),
        change("a3", Role::Voter, at(1260)),
        change("a2", Role::Down, at(9000)),
        change("a2", Role::Voter, at(9060)),
    ]
}

fn counters(machine: &str, ticks: u64, steal: u64) -> CpuCounters {
    CpuCounters {
        boot_sha256: digest(&format!("boot of {machine}")),
        logical_cpus: 4,
        total_ticks: ticks,
        steal_ticks: steal,
    }
}

fn write_record(
    database: &str,
    node: &str,
    op: &str,
    element: &str,
    position: u64,
    ms: u64,
) -> Record {
    Record::Write(Write {
        op: op.into(),
        attempt: 0,
        invoke_ns: H0 + ms * MS_NS,
        return_ns: H0 + (ms + 10) * MS_NS,
        node: node.into(),
        database: database.into(),
        key: "k1".into(),
        element: element.into(),
        idempotency_key: format!("idem-{database}-{element}"),
        input_digest: digest(&format!("input-{element}")),
        result: ResultClass::Ok,
        error: None,
        commit_sequence: Some(9 + position),
        incarnation: Some(1),
        contract_version: Some(1),
        replayed: false,
        outcome_digest: Some(digest(&format!("outcome-{element}"))),
        position: Some(position),
    })
}

fn read_record(
    database: &str,
    op: &str,
    node: &str,
    policy: ReadPolicy,
    token: Option<u64>,
    ms: u64,
) -> Record {
    Record::Read(Read {
        op: op.into(),
        attempt: 0,
        invoke_ns: H0 + ms * MS_NS,
        return_ns: H0 + (ms + 10) * MS_NS,
        node: node.into(),
        database: database.into(),
        key: "k1".into(),
        policy,
        token_sequence: token,
        result: ResultClass::Ok,
        error: None,
        snapshot: Some(12),
        contract_version: Some(1),
        length: Some(3),
        window: 256,
        tail: ["e1", "e2", "e3"]
            .iter()
            .enumerate()
            .map(|(i, e)| TailEntry {
                position: i as u64 + 1,
                element: (*e).into(),
            })
            .collect(),
    })
}

fn final_checkpoint(database: &str, nodes: [&str; 2], ms: u64, out: &mut Vec<Record>) {
    let id = format!("final-{database}");
    out.push(Record::Checkpoint(Checkpoint {
        id: id.clone(),
        database: database.into(),
        started_ns: H0 + ms * MS_NS,
        reached_ns: H0 + (ms + 10) * MS_NS,
        bound_ns: u64::from(BOUND_SECONDS) * 1_000 * MS_NS,
        final_checkpoint: true,
        nodes: nodes
            .iter()
            .map(|node| CheckpointNode {
                node: (*node).into(),
                applied_sequence: 12,
                content_digest: digest("content-12"),
                projections: Vec::new(),
            })
            .collect(),
    }));
    for node in nodes {
        out.push(Record::Log(LogChunk {
            checkpoint: id.clone(),
            node: node.into(),
            database: database.into(),
            key: "k1".into(),
            offset: 0,
            length: 3,
            elements: strings(&["e1", "e2", "e3"]),
        }));
    }
}

/// When the self-test's history phase ends, history milliseconds.
const STEPS_END_MS: u64 = 300_000;
/// When profile A's last operation runs: a full 24 hours after its history
/// phase.
const A_LAST_MS: u64 = STEPS_END_MS + 24 * HOUR_MS + 1_000;
/// When profile B's history starts and its last operation runs.
const B_FIRST_MS: u64 = A_LAST_MS + 60_000;
const B_LAST_MS: u64 = B_FIRST_MS + 3 * HOUR_MS + 1_000;

/// The fault windows of the self-test schedule's injecting actions, in
/// history milliseconds: `(action, injected, recovered)`. Each injection
/// lies 100 ms into its action's window and each recovery 200 ms into its
/// healing action's, on the wall clock the anchor gives.
const FAULTS: [(&str, u64, u64); 4] = [
    (
        "x1",
        600_000 + ANCHOR_LEAD_MS + 100,
        660_000 + ANCHOR_LEAD_MS + 200,
    ),
    (
        "x3",
        1_200_000 + ANCHOR_LEAD_MS + 100,
        1_260_000 + ANCHOR_LEAD_MS + 200,
    ),
    (
        "x5",
        7_200_000 + ANCHOR_LEAD_MS + 100,
        7_260_000 + ANCHOR_LEAD_MS + 200,
    ),
    (
        "x7",
        9_000_000 + ANCHOR_LEAD_MS + 100,
        9_060_000 + ANCHOR_LEAD_MS + 200,
    ),
];

/// Puts a worker's records in order time, keeping each untimed record after
/// the record it follows.
fn in_order_time(records: Vec<Record>) -> Vec<Record> {
    let mut effective = 0;
    let mut keyed = records
        .into_iter()
        .enumerate()
        .map(|(index, record)| {
            effective = record.order_ns().unwrap_or(effective);
            (effective, index, record)
        })
        .collect::<Vec<_>>();
    keyed.sort_by_key(|(time, index, _)| (*time, *index));
    keyed.into_iter().map(|(_, _, record)| record).collect()
}

/// One steady-workload read of `database` at `node`, at history `ms`; its
/// snapshot is set by [`settle`].
fn dense_read(database: &str, node: &str, index: u64, ms: u64) -> Record {
    read_record(
        database,
        &format!("d{index}"),
        node,
        ReadPolicy::Primary,
        None,
        ms,
    )
}

/// One steady-workload append of `database` at `node` to `k2`, at history
/// `ms`; its position and commit sequence are set by [`settle`].
fn dense_write(database: &str, node: &str, index: u64, ms: u64) -> Record {
    let mut record = write_record(
        database,
        node,
        &format!("c{index}"),
        &format!("f{index}"),
        0,
        ms,
    );
    if let Record::Write(write) = &mut record {
        write.key = "k2".into();
    }
    record
}

/// Whether `record` belongs to the steady workload.
fn is_dense(record: &Record) -> bool {
    match record {
        Record::Read(read) => read.op.starts_with('d'),
        Record::Write(write) => write.op.starts_with('c'),
        _ => false,
    }
}

/// Puts a database's file in order time and derives what follows from its
/// steady appends: each `ok` `k2` append's position and commit sequence in
/// return order (after `k1`'s 10 to 12), each steady read's snapshot (the
/// last sequence returned before it), and the final checkpoint's applied
/// sequence and `k1` and `k2` logs, rebuilt at its recorded time.
fn settle(file: &mut Vec<Record>, database: &str) {
    let id = format!("final-{database}");
    let at_ms = file.iter().find_map(|r| match r {
        Record::Checkpoint(c) if c.id == id => Some((c.started_ns - H0) / MS_NS),
        _ => None,
    });
    file.retain(|r| match r {
        Record::Checkpoint(c) => c.id != id,
        Record::Log(l) => l.checkpoint != id,
        _ => true,
    });
    *file = in_order_time(std::mem::take(file));
    let mut sequence = 12;
    let mut k2 = Vec::new();
    for record in file.iter_mut() {
        match record {
            Record::Write(write) if write.key == "k2" && write.result == ResultClass::Ok => {
                sequence += 1;
                k2.push(write.element.clone());
                write.commit_sequence = Some(sequence);
                write.position = Some(k2.len() as u64);
            }
            Record::Read(read) if read.op.starts_with('d') => read.snapshot = Some(sequence),
            _ => {}
        }
    }
    let Some(at_ms) = at_ms else {
        return;
    };
    let nodes = if database == "desk" {
        ["a1", "a2"]
    } else {
        ["b1", "b2"]
    };
    final_checkpoint(database, nodes, at_ms, file);
    for record in file.iter_mut() {
        if let Record::Checkpoint(c) = record
            && c.id == id
        {
            for node in &mut c.nodes {
                node.applied_sequence = sequence;
            }
        }
    }
    if !k2.is_empty() {
        for node in nodes {
            file.push(Record::Log(LogChunk {
                checkpoint: id.clone(),
                node: node.into(),
                database: database.into(),
                key: "k2".into(),
                offset: 0,
                length: k2.len() as u64,
                elements: k2.clone(),
            }));
        }
    }
}

/// An operation record's invocation and return; zero for anything else.
fn span(record: &Record) -> (u64, u64) {
    match record {
        Record::Write(w) => (w.invoke_ns, w.return_ns),
        Record::Read(r) => (r.invoke_ns, r.return_ns),
        _ => (0, 0),
    }
}

/// Drops the steady workload of `bundle`'s file `file` that `drop` names
/// (by record), and settles the file again.
fn drop_dense(bundle: &mut Bundle, file: usize, drop: impl Fn(&Record) -> bool) {
    let database = if file == 0 { "desk" } else { "ledger" };
    bundle.history[file].retain(|r| !(is_dense(r) && drop(r)));
    settle(&mut bundle.history[file], database);
}

/// The clean campaign history. Profile A's database `desk` runs the fixed
/// history phase (three appends and a linearizable read inside its five
/// steps), the four scheduled faults with their recoveries, a linearizable
/// read every 30 seconds, a causal read 24 hours after the phase, and its
/// final checkpoint; profile B's database `ledger` runs three appends, a
/// read every 30 seconds over 3 hours, and its final checkpoint.
#[must_use]
pub fn clean_history() -> Vec<Vec<Record>> {
    let mut a = vec![
        Record::Profile(DatabaseProfile {
            database: "desk".into(),
            profile: Profile::A,
        }),
        write_record("desk", "a1", "w1", "e1", 1, 10_000),
        write_record("desk", "a1", "w2", "e2", 2, 20_000),
        write_record("desk", "a1", "w3", "e3", 3, 30_000),
        read_record("desk", "r1", "a1", ReadPolicy::Primary, None, 40_000),
    ];
    for (index, step) in HISTORY_STEPS.iter().enumerate() {
        let index = index as u64;
        a.push(Record::Step(Step {
            database: "desk".into(),
            step: serde_json::to_value(step)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default(),
            started_ns: H0 + index * 60_000 * MS_NS,
            ended_ns: H0 + (index + 1) * 60_000 * MS_NS,
        }));
    }
    for (id, injected, recovered) in FAULTS {
        a.push(Record::Fault(Fault {
            id: id.into(),
            class: FaultClass::Other,
            injected_ns: H0 + injected * MS_NS,
        }));
        a.push(Record::Recovered(Recovered {
            id: id.into(),
            recovered_ns: H0 + recovered * MS_NS,
        }));
    }
    let mut index = 0;
    let mut at = 50_000;
    while at + DENSE_MS < A_LAST_MS {
        a.push(dense_read("desk", "a1", index, at));
        index += 1;
        at += DENSE_MS;
    }
    let mut index = 0;
    let mut at = 55_000;
    while at + WRITE_MS < A_LAST_MS {
        a.push(dense_write("desk", "a1", index, at));
        index += 1;
        at += WRITE_MS;
    }
    a.push(read_record(
        "desk",
        "r2",
        "a2",
        ReadPolicy::Causal,
        Some(12),
        A_LAST_MS - 10,
    ));
    let mut a = in_order_time(a);
    final_checkpoint("desk", ["a1", "a2"], A_LAST_MS + 100, &mut a);
    settle(&mut a, "desk");
    let mut b = vec![
        Record::Profile(DatabaseProfile {
            database: "ledger".into(),
            profile: Profile::B,
        }),
        write_record("ledger", "b1", "v1", "e1", 1, B_FIRST_MS),
        write_record("ledger", "b1", "v2", "e2", 2, B_FIRST_MS + 10_000),
        write_record("ledger", "b1", "v3", "e3", 3, B_FIRST_MS + 20_000),
        read_record(
            "ledger",
            "s1",
            "b1",
            ReadPolicy::Primary,
            None,
            B_FIRST_MS + 30_000,
        ),
    ];
    let mut index = 0;
    let mut at = B_FIRST_MS + 40_000;
    while at + DENSE_MS < B_LAST_MS {
        b.push(dense_read("ledger", "b1", index, at));
        index += 1;
        at += DENSE_MS;
    }
    let mut index = 0;
    let mut at = B_FIRST_MS + 45_000;
    while at + WRITE_MS < B_LAST_MS {
        b.push(dense_write("ledger", "b1", index, at));
        index += 1;
        at += WRITE_MS;
    }
    b.push(read_record(
        "ledger",
        "s2",
        "b2",
        ReadPolicy::Causal,
        Some(12),
        B_LAST_MS - 10,
    ));
    let mut b = in_order_time(b);
    final_checkpoint("ledger", ["b1", "b2"], B_LAST_MS + 100, &mut b);
    settle(&mut b, "ledger");
    vec![a, b]
}

impl Bundle {
    /// One complete qualifying campaign attempt.
    ///
    /// # Panics
    ///
    /// Never: the fixed documents always serialize.
    #[must_use]
    pub fn campaign() -> Self {
        let topology = campaign_topology();
        let catalog = Catalog {
            schema: CATALOG_SCHEMA.into(),
            scenarios: vec![
                scenario(
                    "N2",
                    Family::Network,
                    &["WP-983"],
                    "the voter's frontier stall and resume",
                ),
                scenario(
                    "K1",
                    Family::Process,
                    &[],
                    "the kill and the node's readiness",
                ),
            ],
        };
        let manifest = Manifest {
            schema: MANIFEST_SCHEMA.into(),
            kind: AttemptKind::Campaign,
            release_candidate: Candidate {
                version: "0.3.0".into(),
                artifact_sha256: digest("artifact"),
                binaries: [("riffdb", "cli"), ("riffdbd", "daemon")]
                    .into_iter()
                    .map(|(name, tag)| (name.to_owned(), digest(tag)))
                    .collect(),
            },
            topology: TopologyBinding {
                kind: TopologyKind::Cloud,
                shape_sha256: topology.shape_sha256(),
            },
            profiles: campaign_profiles(),
            databases: vec![
                DatabaseBinding {
                    database: "desk".into(),
                    profile: ProfileId::A,
                },
                DatabaseBinding {
                    database: "ledger".into(),
                    profile: ProfileId::B,
                },
            ],
            history_phase: Some(HistoryPhase {
                operation_count: SELF_TEST_HISTORY_OPERATIONS,
                steps: HISTORY_STEPS.to_vec(),
            }),
            phases: CAMPAIGN_PHASES.to_vec(),
            ceiling_machine_minutes: CAMPAIGN_CEILING_MINUTES,
            catalog_sha256: String::new(),
            checker: crate::history::CHECKER.into(),
            checkpoint_bound_seconds: BOUND_SECONDS,
        };
        let schedule = Schedule {
            schema: SCHEDULE_SCHEMA.into(),
            manifest_sha256: String::new(),
            catalog_sha256: String::new(),
            seed: 7,
            actions: vec![
                scheduled(
                    "x1",
                    Phase::ProfileA,
                    600,
                    "N2",
                    1,
                    Action::Sever {
                        link: "a2-a1".into(),
                    },
                ),
                scheduled(
                    "x2",
                    Phase::ProfileA,
                    660,
                    "N2",
                    1,
                    Action::Heal {
                        link: "a2-a1".into(),
                    },
                ),
                scheduled(
                    "x3",
                    Phase::ProfileA,
                    1200,
                    "K1",
                    1,
                    Action::Kill { slot: "a3".into() },
                ),
                scheduled(
                    "x4",
                    Phase::ProfileA,
                    1260,
                    "K1",
                    1,
                    Action::Restart { slot: "a3".into() },
                ),
                scheduled(
                    "x5",
                    Phase::ProfileA,
                    7200,
                    "N2",
                    2,
                    Action::Sever {
                        link: "a3-a1".into(),
                    },
                ),
                scheduled(
                    "x6",
                    Phase::ProfileA,
                    7260,
                    "N2",
                    2,
                    Action::Heal {
                        link: "a3-a1".into(),
                    },
                ),
                scheduled(
                    "x7",
                    Phase::ProfileA,
                    9000,
                    "K1",
                    2,
                    Action::Kill { slot: "a2".into() },
                ),
                scheduled(
                    "x8",
                    Phase::ProfileA,
                    9060,
                    "K1",
                    2,
                    Action::Restart { slot: "a2".into() },
                ),
            ],
        };
        let a_start = T0 + 180 * MINUTE_MS;
        let a_end = a_start + 1440 * MINUTE_MS;
        let b_start = a_end + 30 * MINUTE_MS;
        let b_end = b_start + 180 * MINUTE_MS;
        let end = b_end + 15 * MINUTE_MS;
        let actions = schedule
            .actions
            .iter()
            .map(|a| {
                let at = a_start + u64::from(a.at_second) * 1000;
                let observed = match a.action {
                    Action::Heal { .. } | Action::Restart { .. } => witness::FOLLOWER_CAUGHT_UP,
                    Action::Sever { .. } => witness::SEVER_STALLED,
                    _ => witness::KILLED,
                };
                result(a, at, Some(observed))
            })
            .collect();
        let replica_release_end = a_end + 15 * MINUTE_MS;
        let provider = ProviderSummary {
            schema: PROVIDER_SCHEMA.into(),
            provider: ProviderKind::Gce,
            export_sha256: digest("export"),
            machines: topology
                .machines
                .iter()
                .map(|m| ProviderMachine {
                    machine: m.machine.clone(),
                    role: m.role,
                    shape: m.shape.clone(),
                    provisioning: Provisioning::Standard,
                    created_ms: T0,
                    deleted_ms: Some(if matches!(m.machine.as_str(), "m3" | "m4") {
                        replica_release_end
                    } else {
                        end
                    }),
                })
                .collect(),
        };
        let ledger = Ledger {
            schema: LEDGER_SCHEMA.into(),
            entries: vec![Entry {
                attempt: 1,
                kind: AttemptKind::Campaign,
                candidate_sha256: digest("artifact"),
                // Bound to the bundle's own documents in `verdict`.
                frozen: placeholder_frozen(),
                registered_ms: T0 - 60_000,
                maintainer_approval: None,
                outcome: None,
            }],
        };
        let host_validity = topology
            .machines
            .iter()
            .map(|m| HostValidity {
                machine: m.machine.clone(),
                preflight: counters(&m.machine, 1_000, 1),
                postflight: Some(counters(&m.machine, 10_000_000, 2_000)),
                interfering_processes: 0,
            })
            .collect();
        let phases = vec![
            PhaseRecord {
                phase: Phase::PreMeasurement,
                started_ms: T0,
                ended_ms: Some(a_start),
            },
            PhaseRecord {
                phase: Phase::ProfileA,
                started_ms: a_start,
                ended_ms: Some(a_end),
            },
            PhaseRecord {
                phase: Phase::ReplicaRelease,
                started_ms: a_end,
                ended_ms: Some(replica_release_end),
            },
            PhaseRecord {
                phase: Phase::ProfileACloseOut,
                started_ms: a_end,
                ended_ms: Some(b_start),
            },
            PhaseRecord {
                phase: Phase::ProfileB,
                started_ms: b_start,
                ended_ms: Some(b_end),
            },
            PhaseRecord {
                phase: Phase::ProfileBCloseOut,
                started_ms: b_end,
                ended_ms: Some(end),
            },
        ];
        let receipt = Receipt {
            schema: RECEIPT_SCHEMA.into(),
            kind: AttemptKind::Campaign,
            attempt: 1,
            source: Source {
                revision: "0123456789abcdef0123456789abcdef01234567".into(),
                clean: true,
                cargo_lock_sha256: digest("lock"),
            },
            candidate: manifest.release_candidate.clone(),
            bindings: Bindings {
                manifest_sha256: String::new(),
                catalog_sha256: String::new(),
                schedule_sha256: String::new(),
                topology_shape_sha256: topology.shape_sha256(),
                provider_summary_sha256: String::new(),
                action_results_sha256: String::new(),
                observations_sha256: digest("observations"),
                history_sha256: String::new(),
            },
            checker: crate::history::CHECKER.into(),
            shake_down_receipt_sha256: Some(digest("shake-down")),
            // What WP-975 will bind: the provider's own boot record.
            host_record: Some(HostRecordBinding {
                record_sha256: digest("independent host record"),
                machines: topology
                    .machines
                    .iter()
                    .map(|m| HostRecordMachine {
                        machine: m.machine.clone(),
                        boot_sha256: digest(&format!("boot of {}", m.machine)),
                    })
                    .collect(),
            }),
            host_validity,
            phases,
            roles: campaign_roles(a_start, b_start),
            // Derived from the history in `verdict`, as `publish` does.
            history_phase: None,
            measured: Vec::new(),
            history: HistorySummary {
                checker: crate::history::CHECKER.into(),
                operations: 0,
                passed: true,
                counts: BTreeMap::new(),
                first_violation: None,
                excerpt: Vec::new(),
            },
            scenarios: Vec::new(),
            stop: None,
            classification: Classification::Qualifying,
            partial_cause: None,
            findings: Vec::new(),
        };
        Self {
            topology,
            manifest,
            catalog,
            schedule,
            ledger,
            provider,
            actions,
            history: clean_history(),
            receipt,
            closed: ["WP-983".to_owned()].into_iter().collect(),
            receipt_extra: None,
            tamper: None,
            claim_expected: true,
            frozen: None,
            shake_down: Some(ShakeDownEvidence {
                receipt_sha256: digest("shake-down"),
                class: Some(Classification::ShakeDown),
                artifact_sha256: digest("artifact"),
            }),
            forge: None,
            anchors: vec![self_test_anchor()],
        }
    }

    /// The digests of the bundle's documents as `verdict` binds them.
    ///
    /// # Errors
    ///
    /// Fails if a document does not serialize.
    pub fn frozen_digests(&self) -> io::Result<Frozen> {
        let mut manifest = self.manifest.clone();
        let catalog_sha = sha256_hex(&canonical_bytes(&self.catalog)?);
        manifest.catalog_sha256 = catalog_sha.clone();
        manifest.topology.kind = self.topology.kind;
        manifest.topology.shape_sha256 = self.topology.shape_sha256();
        let manifest_sha = sha256_hex(&canonical_bytes(&manifest)?);
        let mut schedule = self.schedule.clone();
        schedule.manifest_sha256 = manifest_sha.clone();
        schedule.catalog_sha256 = catalog_sha.clone();
        Ok(Frozen {
            manifest_sha256: manifest_sha,
            catalog_sha256: catalog_sha,
            schedule_sha256: sha256_hex(&canonical_bytes(&schedule)?),
        })
    }

    /// Writes every document under `dir`, binds the digests into the
    /// receipt, sets the receipt's claim to `claim` (when
    /// [`Bundle::claim_expected`]), and validates.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be written or the history cannot be read.
    ///
    /// # Panics
    ///
    /// Never: every document serializes.
    pub fn verdict(
        &mut self,
        dir: &Path,
        claim: Option<(Classification, Option<PartialCause>)>,
    ) -> io::Result<Verdict> {
        fs::create_dir_all(dir)?;
        let catalog_bytes = canonical_bytes(&self.catalog)?;
        let catalog_sha = sha256_hex(&catalog_bytes);
        self.manifest.catalog_sha256 = catalog_sha.clone();
        self.manifest.topology.kind = self.topology.kind;
        self.manifest.topology.shape_sha256 = self.topology.shape_sha256();
        self.receipt.bindings.topology_shape_sha256 = self.topology.shape_sha256();
        let manifest_bytes = canonical_bytes(&self.manifest)?;
        let manifest_sha = sha256_hex(&manifest_bytes);
        self.schedule.manifest_sha256 = manifest_sha.clone();
        self.schedule.catalog_sha256 = catalog_sha.clone();
        let provider_bytes = canonical_bytes(&self.provider)?;
        let history_files = write_history(dir, &self.history, &self.anchors)?;
        let history_sha = super::receipt::history_sha256(&history_files)?;
        let mut action_bytes = Vec::new();
        for action in &self.actions {
            action_bytes.extend(serde_json::to_vec(action).map_err(io::Error::other)?);
            action_bytes.push(b'\n');
        }
        let actions_path = dir.join("actions.jsonl");
        fs::write(&actions_path, &action_bytes)?;
        let (actions, actions_sha) = super::action::read(&actions_path)?;
        let schedule_sha = sha256_hex(&canonical_bytes(&self.schedule)?);
        let frozen = match self.frozen.clone() {
            Some(frozen) => frozen,
            None => Frozen {
                manifest_sha256: manifest_sha.clone(),
                catalog_sha256: catalog_sha.clone(),
                schedule_sha256: schedule_sha.clone(),
            },
        };
        let attempt = self.receipt.attempt;
        for entry in &mut self.ledger.entries {
            if entry.attempt == attempt {
                entry.frozen = frozen.clone();
            }
        }
        let b = &mut self.receipt.bindings;
        b.manifest_sha256 = manifest_sha;
        b.catalog_sha256 = catalog_sha;
        b.schedule_sha256 = schedule_sha;
        b.provider_summary_sha256 = sha256_hex(&provider_bytes);
        b.action_results_sha256 = actions_sha.clone();
        b.history_sha256 = history_sha;
        // The receipt's summaries are the validator's derivation at
        // publication; the self-test publishes them the same way.
        let manifest = parse::<Manifest>(&manifest_bytes)?;
        let catalog = parse::<Catalog>(&catalog_bytes)?;
        let provider = parse::<ProviderSummary>(&provider_bytes)?;
        let scratch = dir.join("scratch");
        fs::create_dir_all(&scratch)?;
        let report = crate::history::check_complete(
            &history_files,
            &scratch,
            &manifest.document.checker_config(),
        )?;
        self.receipt.history = HistorySummary::of(&report);
        self.receipt.scenarios =
            super::action::coverage(&catalog.document, &self.schedule, &actions);
        let facts = super::evidence::HistoryFacts::scan(&history_files, &manifest.document)?;
        self.receipt.measured = facts.measured(&manifest.document);
        self.receipt.history_phase = facts.history_phase(&manifest.document).unwrap_or(None);
        if let Some(forge) = self.forge {
            forge(&mut self.receipt);
        }
        if self.claim_expected
            && let Some((class, cause)) = claim
        {
            self.receipt.classification = class;
            self.receipt.partial_cause = cause;
        }
        match self.tamper {
            Some(Tamper::Schedule) => self.schedule.seed += 1,
            Some(Tamper::History) => {
                if let Some(Record::Write(write)) = self.history[0].get_mut(1) {
                    write.element = "e9".into();
                }
                fs::remove_dir_all(dir.join("history"))?;
                write_history(dir, &self.history, &self.anchors)?;
            }
            None => {}
        }
        let schedule = parse::<Schedule>(&canonical_bytes(&self.schedule)?)?;
        let mut receipt_value = serde_json::to_value(&self.receipt).map_err(io::Error::other)?;
        if let Some((key, value)) = &self.receipt_extra
            && let Some(object) = receipt_value.as_object_mut()
        {
            object.insert(key.clone(), value.clone());
        }
        let inputs = Inputs {
            receipt: &self.receipt,
            receipt_value: &receipt_value,
            manifest: &manifest,
            catalog: &catalog,
            schedule: &schedule,
            topology: &self.topology,
            ledger: &self.ledger,
            provider: &provider,
            action_results: &actions,
            action_results_sha256: &actions_sha,
            observations: &[],
            observations_sha256: &self.receipt.bindings.observations_sha256.clone(),
            closed_packages: &self.closed,
            history: HistoryInput {
                files: history_files_in(dir)?,
                scratch,
            },
            shake_down: self.shake_down.clone(),
        };
        validate(&inputs)
    }

    /// Writes this bundle as a complete on-disk attempt directory and ledger
    /// (including a nested `shake-down/` directory when `shake_down_bundle` is
    /// provided) so `validate_directory` and `verify_release_tag` can inspect it.
    ///
    /// # Errors
    ///
    /// Fails if a file cannot be written or the history cannot be checked.
    pub fn materialize_attempt(
        &mut self,
        dir: &Path,
        ledger_path: &Path,
        shake_down_bundle: Option<&mut Self>,
        claim: Option<(Classification, Option<PartialCause>)>,
    ) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        if let Some(sd) = shake_down_bundle {
            let sd_dir = dir.join(super::attempt::files::SHAKE_DOWN);
            sd.materialize_attempt(
                &sd_dir,
                ledger_path,
                None,
                Some((Classification::ShakeDown, None)),
            )?;
            let sd_receipt_bytes =
                super::read_bounded(&sd_dir.join(super::attempt::files::RECEIPT))?;
            self.receipt.shake_down_receipt_sha256 = Some(sha256_hex(&sd_receipt_bytes));
            let sd_ledger = Ledger::load_or_empty(ledger_path)?;
            let mut combined = sd_ledger.entries;
            for entry in &self.ledger.entries {
                if !combined.iter().any(|e| e.attempt == entry.attempt) {
                    combined.push(entry.clone());
                }
            }
            self.ledger.entries = combined;
        }
        let catalog_bytes = canonical_bytes(&self.catalog)?;
        let catalog_sha = sha256_hex(&catalog_bytes);
        self.manifest.catalog_sha256 = catalog_sha.clone();
        self.manifest.topology.kind = self.topology.kind;
        self.manifest.topology.shape_sha256 = self.topology.shape_sha256();
        self.receipt.bindings.topology_shape_sha256 = self.topology.shape_sha256();
        let manifest_bytes = canonical_bytes(&self.manifest)?;
        let manifest_sha = sha256_hex(&manifest_bytes);
        self.schedule.manifest_sha256 = manifest_sha.clone();
        self.schedule.catalog_sha256 = catalog_sha.clone();
        let schedule_bytes = canonical_bytes(&self.schedule)?;
        let schedule_sha = sha256_hex(&schedule_bytes);
        let topology_bytes = canonical_bytes(&self.topology.shape())?;
        let provider_bytes = canonical_bytes(&self.provider)?;
        let history_files = write_history(dir, &self.history, &self.anchors)?;
        let history_sha = super::receipt::history_sha256(&history_files)?;
        let mut action_bytes = Vec::new();
        for action in &self.actions {
            action_bytes.extend(serde_json::to_vec(action).map_err(io::Error::other)?);
            action_bytes.push(b'\n');
        }
        let actions_path = dir.join(super::attempt::files::ACTIONS);
        fs::write(&actions_path, &action_bytes)?;
        let (actions, actions_sha) = super::action::read(&actions_path)?;
        let observations_path = dir.join(super::attempt::files::OBSERVATIONS);
        fs::write(&observations_path, b"")?;
        let (_, observations_sha) = super::observation::read(&observations_path)?;
        let frozen = match self.frozen.clone() {
            Some(frozen) => frozen,
            None => Frozen {
                manifest_sha256: manifest_sha.clone(),
                catalog_sha256: catalog_sha.clone(),
                schedule_sha256: schedule_sha.clone(),
            },
        };
        let attempt = self.receipt.attempt;
        for entry in &mut self.ledger.entries {
            if entry.attempt == attempt {
                entry.frozen = frozen.clone();
            }
        }
        let b = &mut self.receipt.bindings;
        b.manifest_sha256 = manifest_sha;
        b.catalog_sha256 = catalog_sha;
        b.schedule_sha256 = schedule_sha;
        b.provider_summary_sha256 = sha256_hex(&provider_bytes);
        b.action_results_sha256 = actions_sha;
        b.observations_sha256 = observations_sha;
        b.history_sha256 = history_sha;

        let scratch = dir.join("scratch");
        fs::create_dir_all(&scratch)?;
        let report = crate::history::check_complete(
            &history_files,
            &scratch,
            &self.manifest.checker_config(),
        )?;
        let _ = fs::remove_dir_all(&scratch);
        self.receipt.history = HistorySummary::of(&report);
        self.receipt.scenarios = super::action::coverage(&self.catalog, &self.schedule, &actions);
        let facts = super::evidence::HistoryFacts::scan(&history_files, &self.manifest)?;
        self.receipt.measured = facts.measured(&self.manifest);
        self.receipt.history_phase = facts.history_phase(&self.manifest).unwrap_or(None);
        if let Some((class, cause)) = claim {
            self.receipt.classification = class;
            self.receipt.partial_cause = cause;
        }
        fs::write(dir.join(super::attempt::files::MANIFEST), &manifest_bytes)?;
        fs::write(dir.join(super::attempt::files::CATALOG), &catalog_bytes)?;
        fs::write(dir.join(super::attempt::files::SCHEDULE), &schedule_bytes)?;
        fs::write(
            dir.join(super::attempt::files::TOPOLOGY_SHAPE),
            &topology_bytes,
        )?;
        fs::write(dir.join(super::attempt::files::PROVIDER), &provider_bytes)?;
        fs::write(
            dir.join(super::attempt::files::RECEIPT),
            canonical_bytes(&self.receipt)?,
        )?;
        if let Some(parent) = ledger_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(ledger_path, canonical_bytes(&self.ledger)?)?;
        Ok(())
    }
}

/// Writes each worker's records as a history file under `dir/history`, the
/// file at `index` anchored by `anchors[index]` (the last one repeating).
///
/// # Errors
///
/// Fails if a file cannot be written or a record is malformed.
pub fn write_history(
    dir: &Path,
    history: &[Vec<Record>],
    anchors: &[ClockAnchor],
) -> io::Result<Vec<PathBuf>> {
    let root = dir.join("history");
    fs::create_dir_all(&root)?;
    let mut files = Vec::new();
    for (index, records) in history.iter().enumerate() {
        let path = root.join(format!("worker-{index:02}.jsonl"));
        let anchor = anchors
            .get(index)
            .or(anchors.last())
            .copied()
            .unwrap_or_else(self_test_anchor);
        let recorder =
            Recorder::create_anchored(&path, &format!("w{index}"), Language::Rust, anchor)?;
        for record in records {
            recorder.record(record)?;
        }
        recorder.flush()?;
        files.push(path);
    }
    Ok(files)
}

fn history_files_in(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let mut files = fs::read_dir(dir.join("history"))?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<Vec<_>>>()?;
    files.sort();
    Ok(files)
}

/// One planted failure class.
pub struct Case {
    /// The failure class.
    pub name: &'static str,
    /// The requirement it proves.
    pub requirement: &'static str,
    /// What the validator must derive.
    pub expect: Expect,
    /// The plant.
    pub plant: fn(&mut Bundle),
}

fn edit_write(bundle: &mut Bundle, op: &str, edit: impl Fn(&mut Write)) {
    for record in &mut bundle.history[0] {
        if let Record::Write(write) = record
            && write.op == op
        {
            edit(write);
        }
    }
}

fn edit_read(bundle: &mut Bundle, op: &str, edit: impl Fn(&mut Read)) {
    for record in &mut bundle.history[0] {
        if let Record::Read(read) = record
            && read.op == op
        {
            edit(read);
        }
    }
}

fn host(bundle: &mut Bundle, machine: &str, edit: impl Fn(&mut HostValidity)) {
    for record in &mut bundle.receipt.host_validity {
        if record.machine == machine {
            edit(record);
        }
    }
}

fn phase(bundle: &mut Bundle, phase: Phase, edit: impl Fn(&mut PhaseRecord)) {
    for record in &mut bundle.receipt.phases {
        if record.phase == phase {
            edit(record);
        }
    }
}

fn earlier(bundle: &mut Bundle, outcomes: &[Option<LedgerOutcome>]) {
    let mut entries = Vec::new();
    for (index, outcome) in outcomes.iter().enumerate() {
        entries.push(Entry {
            attempt: u32::try_from(index + 1).unwrap_or(u32::MAX),
            kind: AttemptKind::Campaign,
            candidate_sha256: digest("artifact"),
            frozen: placeholder_frozen(),
            registered_ms: T0 - 10_000_000 + index as u64,
            maintainer_approval: None,
            outcome: *outcome,
        });
    }
    let mut current = bundle.ledger.entries[0].clone();
    current.attempt = u32::try_from(outcomes.len() + 1).unwrap_or(u32::MAX);
    bundle.receipt.attempt = current.attempt;
    entries.push(current);
    bundle.ledger.entries = entries;
}

/// When profile A's phase starts, Unix milliseconds.
const A_START: u64 = T0 + 180 * MINUTE_MS;
/// When profile B's phase starts, Unix milliseconds.
const B_START: u64 = A_START + (1440 + 30) * MINUTE_MS;

/// Moves profile A's last read to `after_ms` past the end of the history
/// phase, shortening its measured window to that.
fn shorten_profile_a(bundle: &mut Bundle, after_ms: u64) {
    let end_ns = H0 + (STEPS_END_MS + after_ms) * MS_NS;
    edit_read(bundle, "r2", |r| {
        r.invoke_ns = end_ns - 10 * MS_NS;
        r.return_ns = end_ns;
    });
    drop_dense(bundle, 0, |r| r.order_ns().is_some_and(|t| t >= end_ns));
    // Keep the file in order time: the read moves before anything later.
    let file = &mut bundle.history[0];
    if let Some(from) = file
        .iter()
        .position(|r| matches!(r, Record::Read(read) if read.op == "r2"))
    {
        let read = file.remove(from);
        let at = read.order_ns().unwrap_or(0);
        let to = file
            .iter()
            .position(|r| r.order_ns().is_some_and(|t| t > at))
            .unwrap_or(file.len());
        file.insert(to, read);
    }
}

/// Points the second kill and restart (x7 and x8) at a3, the slot x3 and
/// x4 killed and restarted, with the roles following.
fn retarget_second_kill(bundle: &mut Bundle) {
    for action in &mut bundle.schedule.actions {
        match action.id.as_str() {
            "x7" => action.action = Action::Kill { slot: "a3".into() },
            "x8" => action.action = Action::Restart { slot: "a3".into() },
            _ => {}
        }
    }
    for result in &mut bundle.actions {
        if result.action == "x7" || result.action == "x8" {
            result.slot = Some("a3".into());
        }
    }
    let late = A_START + 9_000 * 1000;
    for change in &mut bundle.receipt.roles {
        if change.slot == "a2" && change.at_ms > late {
            change.slot = "a3".into();
        }
    }
}

/// Makes the steady read invoked in the `DENSE_MS` before `after_ms` past
/// x1's injection a retry: inside x1's window and grace when x1 recovers,
/// outside it when x1's window shrinks to its injection.
fn retry_after_x1(bundle: &mut Bundle, after_ms: u64) {
    let (_, injected, _) = FAULTS[0];
    let to = H0 + (injected + after_ms) * MS_NS;
    let from = to - DENSE_MS * MS_NS;
    for record in &mut bundle.history[0] {
        if let Record::Read(read) = record
            && read.op.starts_with('d')
            && from <= read.invoke_ns
            && read.invoke_ns < to
        {
            read.attempt = 1;
        }
    }
}

/// Edits the profile A records `edit` reports changing, and puts the file
/// back in order time.
fn move_record(bundle: &mut Bundle, edit: impl Fn(&mut Record) -> bool) {
    let mut changed = false;
    for record in &mut bundle.history[0] {
        changed |= edit(record);
    }
    if changed {
        bundle.history[0] = in_order_time(std::mem::take(&mut bundle.history[0]));
    }
}

/// Removes the history faults and recoveries of `ids`.
fn drop_faults(bundle: &mut Bundle, ids: &[&str]) {
    for file in &mut bundle.history {
        file.retain(|r| match r {
            Record::Fault(f) => !ids.contains(&f.id.as_str()),
            Record::Recovered(x) => !ids.contains(&x.id.as_str()),
            _ => true,
        });
    }
}

/// Removes action `id` from the schedule, its result, and its fault.
fn drop_action(bundle: &mut Bundle, id: &str) {
    bundle.schedule.actions.retain(|a| a.id != id);
    bundle.actions.retain(|a| a.action != id);
    drop_faults(bundle, &[id]);
}

fn class(class: Classification) -> Expect {
    Expect::Class(class, None)
}

fn shared(class: Classification) -> Option<LedgerOutcome> {
    Some(LedgerOutcome {
        class,
        partial_cause: None,
    })
}

fn extra(bundle: &mut Bundle, key: &str, value: &str) {
    bundle.receipt_extra = Some((key.into(), serde_json::Value::String(value.into())));
}

/// Every planted failure class of ADR-0385 decisions 9, 17, and 18 and
/// ADR-0386 decisions 2 to 6, and the clean controls.
#[must_use]
pub fn cases() -> Vec<Case> {
    use Classification as C;
    use FindingCode as F;
    vec![
        Case {
            name: "clean campaign attempt",
            requirement: "END-019",
            expect: class(C::Qualifying),
            plant: |_| {},
        },
        // Decision 17's classes.
        Case {
            name: "short measured duration",
            requirement: "END-013",
            expect: class(C::Interrupted),
            plant: |b| shorten_profile_a(b, 23 * HOUR_MS),
        },
        Case {
            name: "harness stop",
            requirement: "END-019",
            expect: class(C::Interrupted),
            plant: |b| {
                b.receipt.stop = Some(Stop {
                    reason: StopReason::Harness,
                    phase: Phase::ProfileB,
                    at_ms: B_START + MINUTE_MS,
                });
            },
        },
        Case {
            name: "failing capacity probe",
            requirement: "END-019",
            expect: class(C::Interrupted),
            plant: |b| {
                b.receipt.stop = Some(Stop {
                    reason: StopReason::CapacityProbe,
                    phase: Phase::PreMeasurement,
                    at_ms: T0,
                });
            },
        },
        Case {
            name: "host interference: steal above 1.00 percent",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| {
                host(b, "m2", |h| {
                    h.postflight = Some(counters("m2", 10_000_000, 200_000));
                });
            },
        },
        Case {
            name: "host reboot",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| {
                host(b, "m3", |h| {
                    if let Some(post) = &mut h.postflight {
                        post.boot_sha256 = digest("another boot");
                    }
                });
            },
        },
        Case {
            name: "interfering process",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| host(b, "m5", |h| h.interfering_processes = 1),
        },
        Case {
            name: "missing node: no host validity for a machine",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| b.receipt.host_validity.retain(|h| h.machine != "m4"),
        },
        Case {
            name: "preemptible capacity in a campaign",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| b.provider.machines[1].provisioning = Provisioning::Preemptible,
        },
        Case {
            name: "oracle violation: lost acknowledged write",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| {
                for record in &mut b.history[0] {
                    if let Record::Log(log) = record {
                        log.elements.pop();
                        log.length -= 1;
                    }
                }
            },
        },
        Case {
            name: "oracle violation inside a host-invalid window",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| {
                host(b, "m1", |h| {
                    h.postflight = Some(counters("m1", 10_000_000, 500_000))
                });
                edit_read(b, "r1", |r| {
                    r.length = Some(2);
                    r.tail.pop();
                });
            },
        },
        Case {
            name: "oracle violation: stale read",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| {
                edit_read(b, "r1", |r| {
                    r.length = Some(2);
                    r.tail.pop();
                });
            },
        },
        Case {
            name: "oracle violation: duplicate effect",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| edit_write(b, "w3", |w| w.idempotency_key = "idem-desk-e1".into()),
        },
        Case {
            name: "oracle violation: version regression",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| edit_read(b, "r2", |r| r.contract_version = Some(0)),
        },
        Case {
            name: "oracle violation: overflowed latency",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| edit_write(b, "w1", |w| w.invoke_ns = w.return_ns - 121_000 * MS_NS),
        },
        Case {
            name: "oracle violation: unexplained retry",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| {
                edit_write(b, "w2", |w| {
                    w.attempt = 1;
                    w.replayed = false;
                });
            },
        },
        Case {
            name: "oracle violation: the manifest binds profile B's database to profile A",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| b.manifest.databases[1].profile = ProfileId::A,
        },
        // Decision 9's partial causes.
        Case {
            name: "skipped scenario: prerequisite package not closed",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::PrerequisiteOpen)),
            plant: |b| {
                b.closed.clear();
                for action in &mut b.actions {
                    if action.scenario.as_deref() == Some("N2") {
                        action.outcome = Outcome::Skipped;
                        action.skipped = Some(SkipReason::PrerequisiteOpen);
                        action.witness = None;
                    }
                }
                drop_faults(b, &["x1", "x5"]);
            },
        },
        Case {
            name: "missing catalog ID: a scenario absent from the run",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| {
                for id in ["x3", "x4", "x7", "x8"] {
                    drop_action(b, id);
                }
            },
        },
        Case {
            name: "unwitnessed scenario",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| {
                for action in &mut b.actions {
                    action.witness = None;
                }
            },
        },
        Case {
            name: "scenario skipped although its prerequisites are closed",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| {
                for action in &mut b.actions {
                    if action.scenario.as_deref() == Some("K1") {
                        action.outcome = Outcome::Skipped;
                        action.skipped = Some(SkipReason::Other);
                        action.witness = None;
                    }
                }
                drop_faults(b, &["x3", "x7"]);
            },
        },
        // ADR-0386 decisions 2 to 4 (END-025).
        Case {
            name: "provider-recorded machine-hours above 148",
            requirement: "END-025",
            expect: class(C::OverBudget),
            plant: |b| {
                for machine in &mut b.provider.machines {
                    if let Some(deleted) = &mut machine.deleted_ms {
                        *deleted += 40 * MINUTE_MS;
                    }
                }
            },
        },
        Case {
            name: "created machine without a deletion record",
            requirement: "END-025",
            expect: class(C::OverBudget),
            plant: |b| b.provider.machines[4].deleted_ms = None,
        },
        Case {
            name: "phase past its deadline: cumulative pre-measurement",
            requirement: "END-025",
            expect: class(C::OverBudget),
            plant: |b| {
                phase(b, Phase::PreMeasurement, |p| {
                    p.ended_ms = Some(T0 + 181 * MINUTE_MS)
                });
            },
        },
        Case {
            name: "phase past its deadline: profile B close-out",
            requirement: "END-025",
            expect: class(C::OverBudget),
            plant: |b| {
                phase(b, Phase::ProfileBCloseOut, |p| {
                    p.ended_ms = Some(p.started_ms + 16 * MINUTE_MS);
                });
            },
        },
        Case {
            name: "unregistered attempt",
            requirement: "END-025",
            expect: Expect::Rejected(F::UnregisteredAttempt),
            plant: |b| b.ledger.entries.clear(),
        },
        Case {
            name: "attempt registered after its first machine was created",
            requirement: "END-025",
            expect: Expect::Rejected(F::UnregisteredAttempt),
            plant: |b| b.ledger.entries[0].registered_ms = T0 + 1,
        },
        Case {
            name: "third repeat under the shared limit without approval",
            requirement: "END-019",
            expect: Expect::Rejected(F::RepeatLimitExceeded),
            plant: |b| {
                earlier(
                    b,
                    &[
                        shared(Classification::Interrupted),
                        shared(Classification::InvalidHost),
                        shared(Classification::OverBudget),
                    ],
                );
            },
        },
        Case {
            name: "third repeat with maintainer approval",
            requirement: "END-019",
            expect: class(C::Qualifying),
            plant: |b| {
                earlier(
                    b,
                    &[
                        shared(Classification::Interrupted),
                        shared(Classification::InvalidHost),
                        shared(Classification::OverBudget),
                    ],
                );
                if let Some(last) = b.ledger.entries.last_mut() {
                    last.maintainer_approval = Some("maintainer, in session, 2027-01-15".into());
                }
            },
        },
        Case {
            name: "repeats outside the shared limit: open prerequisites",
            requirement: "END-019",
            expect: class(C::Qualifying),
            plant: |b| {
                let open = Some(LedgerOutcome {
                    class: Classification::Partial,
                    partial_cause: Some(PartialCause::PrerequisiteOpen),
                });
                earlier(b, &[open, open, open]);
            },
        },
        Case {
            name: "repeat after a failed attempt without a product change",
            requirement: "END-019",
            expect: Expect::Rejected(F::RepeatLimitExceeded),
            plant: |b| earlier(b, &[shared(Classification::Failed)]),
        },
        Case {
            name: "claimed classification disagrees with the derived one",
            requirement: "END-019",
            expect: Expect::Rejected(F::ClaimDisagrees),
            plant: |b| {
                b.claim_expected = false;
                b.receipt.classification = Classification::Qualifying;
                host(b, "m1", |h| h.interfering_processes = 2);
            },
        },
        Case {
            name: "schedule changed after the receipt bound it",
            requirement: "END-019",
            expect: Expect::Rejected(F::DigestMismatch),
            plant: |b| b.tamper = Some(Tamper::Schedule),
        },
        Case {
            name: "history changed after the receipt bound it",
            requirement: "END-019",
            expect: Expect::Rejected(F::DigestMismatch),
            plant: |b| b.tamper = Some(Tamper::History),
        },
        Case {
            name: "schedule drift: an undeclared link",
            requirement: "END-019",
            expect: Expect::Rejected(F::Drift),
            plant: |b| {
                b.schedule.actions[0].action = Action::Sever {
                    link: "a1-b1".into(),
                };
            },
        },
        Case {
            name: "schedule drift: a clock step on the load machine",
            requirement: "END-019",
            expect: Expect::Rejected(F::Drift),
            plant: |b| {
                b.schedule.actions.push(ScheduledAction {
                    id: "x9".into(),
                    phase: Phase::ProfileB,
                    at_second: 60,
                    scenario: None,
                    run: None,
                    action: Action::ClockStep {
                        slot: "a5".into(),
                        seconds: 600,
                    },
                });
            },
        },
        Case {
            name: "schedule drift: a scenario the catalog lacks",
            requirement: "END-019",
            expect: Expect::Rejected(F::Drift),
            plant: |b| b.schedule.actions[2].scenario = Some("Z9".into()),
        },
        // END-013: the topology, durations, placement, and history phase.
        Case {
            name: "different topology: three replica machines",
            requirement: "END-013",
            expect: Expect::Rejected(F::TopologyDiffers),
            plant: |b| b.topology.machines[3].role = MachineRole::Load,
        },
        Case {
            name: "different topology: a smaller replica shape",
            requirement: "END-013",
            expect: Expect::Rejected(F::TopologyDiffers),
            plant: |b| b.topology.machines[0].shape.vcpu = 2,
        },
        Case {
            name: "different placement: two replicas on one machine",
            requirement: "END-013",
            expect: Expect::Rejected(F::PlacementDiffers),
            plant: |b| b.topology.slots[1].machine = "m1".into(),
        },
        Case {
            name: "different placement: the rotating slot on a replica machine",
            requirement: "END-013",
            expect: Expect::Rejected(F::PlacementDiffers),
            plant: |b| b.topology.slots[4].machine = "m4".into(),
        },
        Case {
            name: "different duration: twelve declared hours",
            requirement: "END-013",
            expect: Expect::Rejected(F::DurationDiffers),
            plant: |b| b.manifest.profiles[0].measured_minutes = 12 * 60,
        },
        Case {
            name: "different policy: two quorum followers",
            requirement: "END-013",
            expect: Expect::Rejected(F::ProfileDiffers),
            plant: |b| b.manifest.profiles[0].quorum_ack_followers = 2,
        },
        Case {
            name: "missing history phase in the manifest",
            requirement: "END-013",
            expect: Expect::Rejected(F::HistoryPhaseMissing),
            plant: |b| b.manifest.history_phase = None,
        },
        Case {
            name: "missing history phase in the run: no step recorded",
            requirement: "END-013",
            expect: Expect::Rejected(F::HistoryPhaseMissing),
            plant: |b| b.history[0].retain(|r| !matches!(r, Record::Step(_))),
        },
        // Every summary is derived from the raw evidence (END-013, END-019).
        Case {
            name: "forged measured duration: the receipt claims hours the history lacks",
            requirement: "END-013",
            expect: Expect::Rejected(F::ClaimDisagrees),
            plant: |b| {
                shorten_profile_a(b, 10 * MINUTE_MS);
                b.forge = Some(|r| {
                    for measured in &mut r.measured {
                        measured.seconds = if measured.profile == ProfileId::A {
                            24 * 3600
                        } else {
                            3 * 3600
                        };
                    }
                });
            },
        },
        Case {
            name: "forged history-phase operations",
            requirement: "END-013",
            expect: Expect::Rejected(F::ClaimDisagrees),
            plant: |b| {
                b.forge = Some(|r| {
                    if let Some(phase) = &mut r.history_phase {
                        phase.operations = u64::MAX;
                    }
                });
            },
        },
        Case {
            name: "history deleted: no operation recorded",
            requirement: "END-013",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| {
                for file in &mut b.history {
                    file.retain(|r| matches!(r, Record::Profile(_)));
                }
            },
        },
        Case {
            name: "profile B's database has no history",
            requirement: "END-013",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| b.history.truncate(1),
        },
        Case {
            name: "history phase short of the manifest's operations",
            requirement: "END-013",
            expect: Expect::Rejected(F::HistoryPhaseMissing),
            plant: |b| {
                if let Some(phase) = &mut b.manifest.history_phase {
                    phase.operation_count = SELF_TEST_HISTORY_OPERATIONS + 1;
                }
            },
        },
        Case {
            name: "history phase steps out of order",
            requirement: "END-013",
            expect: Expect::Rejected(F::HistoryPhaseMissing),
            plant: |b| {
                for record in &mut b.history[0] {
                    if let Record::Step(step) = record {
                        step.step = match step.step.as_str() {
                            "promotion" => "rebootstrap".into(),
                            "rebootstrap" => "promotion".into(),
                            other => other.into(),
                        };
                    }
                }
            },
        },
        Case {
            name: "no role changes recorded",
            requirement: "END-019",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| b.receipt.roles.clear(),
        },
        Case {
            name: "a kill without its slot going down",
            requirement: "END-019",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| {
                b.receipt
                    .roles
                    .retain(|r| !(r.slot == "a3" && r.role == Role::Down));
            },
        },
        Case {
            name: "a phase starting before the first machine",
            requirement: "END-025",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| phase(b, Phase::PreMeasurement, |p| p.started_ms = T0 - 1),
        },
        Case {
            name: "a stop outside its phase",
            requirement: "END-019",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| {
                b.receipt.stop = Some(Stop {
                    reason: StopReason::Harness,
                    phase: Phase::ProfileB,
                    at_ms: T0,
                });
            },
        },
        // Every scheduled action has a result; runs are counted (ADR-0385
        // decision 11).
        Case {
            name: "a scheduled action without a result",
            requirement: "END-019",
            expect: Expect::Rejected(F::ActionMissing),
            plant: |b| b.actions.retain(|a| a.action != "x4"),
        },
        Case {
            name: "a stop excuses the actions due after it",
            requirement: "END-019",
            expect: class(C::Interrupted),
            plant: |b| {
                b.receipt.stop = Some(Stop {
                    reason: StopReason::Harness,
                    phase: Phase::ProfileA,
                    at_ms: A_START + 8_000_000,
                });
                b.actions.retain(|a| a.action != "x7" && a.action != "x8");
                drop_faults(b, &["x7"]);
            },
        },
        Case {
            name: "a scenario scheduled for one run in a campaign",
            requirement: "END-013",
            expect: Expect::Rejected(F::Drift),
            plant: |b| {
                drop_action(b, "x5");
                drop_action(b, "x6");
            },
        },
        // Witnesses (ADR-0385 decision 18).
        Case {
            name: "a witness observed outside its action's window",
            requirement: "END-019",
            expect: Expect::Rejected(F::WitnessInvalid),
            plant: |b| {
                let started = b.actions[0].started_ms;
                if let Some(w) = &mut b.actions[0].witness {
                    w.observed_ms = started - 1;
                }
            },
        },
        Case {
            name: "an action result outside its phase",
            requirement: "END-019",
            expect: Expect::Rejected(F::WitnessInvalid),
            plant: |b| {
                let action = &mut b.actions[0];
                action.started_ms = B_START + MINUTE_MS;
                action.finished_ms = action.started_ms + 500;
                if let Some(w) = &mut action.witness {
                    w.observed_ms = action.started_ms + 400;
                }
            },
        },
        Case {
            name: "a witness reused across actions",
            requirement: "END-019",
            expect: Expect::Rejected(F::WitnessInvalid),
            plant: |b| {
                let first = b.actions[0].clone();
                let other = &mut b.actions[4];
                other.started_ms = first.started_ms;
                other.finished_ms = first.finished_ms;
                other.witness = first.witness;
            },
        },
        Case {
            name: "an evidence digest reused across actions",
            requirement: "END-019",
            expect: Expect::Rejected(F::WitnessInvalid),
            plant: |b| b.actions[4].evidence_sha256 = b.actions[0].evidence_sha256.clone(),
        },
        // Fault windows close only on observed recovery; an unobserved one
        // leaves its scenario unwitnessed (ADR-0385 decision 9).
        Case {
            name: "a history fault that never recovers",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| b.history[0].retain(|r| !matches!(r, Record::Recovered(x) if x.id == "x1")),
        },
        Case {
            name: "an unwitnessed heal: no recovery and no witness",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| {
                b.history[0].retain(|r| !matches!(r, Record::Recovered(x) if x.id == "x1"));
                for action in &mut b.actions {
                    if action.action == "x2" {
                        action.witness = None;
                    }
                }
            },
        },
        Case {
            name: "an unwitnessed restart: no recovery and no witness",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| {
                b.history[0].retain(|r| !matches!(r, Record::Recovered(x) if x.id == "x3"));
                for action in &mut b.actions {
                    if action.action == "x4" {
                        action.witness = None;
                    }
                }
            },
        },
        Case {
            name: "a retry inside a recovered fault window and its grace is excused",
            requirement: "END-019",
            expect: class(C::Qualifying),
            plant: |b| retry_after_x1(b, 100_000),
        },
        Case {
            name: "an unrecovered fault does not excuse a later violation",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| {
                b.history[0].retain(|r| !matches!(r, Record::Recovered(x) if x.id == "x1"));
                retry_after_x1(b, 100_000);
            },
        },
        // The workload ran throughout (ADR-0385 decision 9's measured
        // window; WP-974 owns the workload rates).
        Case {
            name: "a hung harness: two operations 23 hours apart",
            requirement: "END-013",
            expect: class(C::Interrupted),
            plant: |b| {
                let cut = H0 + (STEPS_END_MS + HOUR_MS) * MS_NS;
                drop_dense(b, 0, |r| span(r).1 >= cut);
            },
        },
        Case {
            name: "a sparse measured hour",
            requirement: "END-013",
            expect: class(C::Interrupted),
            plant: |b| {
                // Hour five keeps a read every 90 seconds: inside the gap
                // bound, under the hourly floor.
                let from = H0 + (STEPS_END_MS + 5 * HOUR_MS) * MS_NS;
                let to = from + HOUR_MS * MS_NS;
                drop_dense(b, 0, |r| match r {
                    Record::Read(read) => {
                        let index = read.op[1..].parse::<u64>().unwrap_or(0);
                        from <= read.invoke_ns && read.invoke_ns < to && index % 3 != 0
                    }
                    _ => false,
                });
            },
        },
        Case {
            name: "writes hang while reads keep polling",
            requirement: "END-013",
            expect: class(C::Interrupted),
            plant: |b| {
                let cut = H0 + (STEPS_END_MS + 2 * HOUR_MS) * MS_NS;
                drop_dense(b, 0, |r| matches!(r, Record::Write(_)) && span(r).0 >= cut);
            },
        },
        Case {
            name: "writes that fail are not progress",
            requirement: "END-013",
            expect: class(C::Interrupted),
            plant: |b| {
                // From hour two every steady append fails with a code
                // expected on any write; the attempts continue, the floor
                // counts only ok ones.
                let cut = H0 + (STEPS_END_MS + 2 * HOUR_MS) * MS_NS;
                let invalid = riffdb_errors::ApplicationErrorCode::InputInvalid.as_str();
                for record in &mut b.history[0] {
                    if let Record::Write(write) = record
                        && write.op.starts_with('c')
                        && write.invoke_ns >= cut
                    {
                        write.result = ResultClass::Failed;
                        write.error = Some(invalid.into());
                        write.commit_sequence = None;
                        write.incarnation = None;
                        write.contract_version = None;
                        write.outcome_digest = None;
                        write.position = None;
                    }
                }
                settle(&mut b.history[0], "desk");
            },
        },
        Case {
            name: "a gap inside a fault window and its grace is excused",
            requirement: "END-013",
            expect: class(C::Qualifying),
            plant: |b| {
                let (_, injected, recovered) = FAULTS[2];
                let from = H0 + injected * MS_NS;
                let to = H0 + (recovered + 59_000) * MS_NS;
                drop_dense(b, 0, |r| {
                    let (invoke, ret) = span(r);
                    from <= invoke && ret <= to
                });
            },
        },
        // History fault times follow their actions (ADR-0385 decision 18).
        Case {
            name: "a kill and restart of a slot an earlier fault used",
            requirement: "END-019",
            expect: class(C::Qualifying),
            plant: retarget_second_kill,
        },
        Case {
            name: "a recovery attributed to a later heal of the same slot",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                // x7 and x8 kill and restart a3, as x3 and x4 did; x3's
                // recovery moves into x8's window, 2.2 hours on, and a retry
                // in between would be excused by the stretched window.
                retarget_second_kill(b);
                let (_, _, later) = FAULTS[3];
                move_record(b, |r| match r {
                    Record::Recovered(x) if x.id == "x3" => {
                        x.recovered_ns = H0 + (later + 100) * MS_NS;
                        true
                    }
                    _ => false,
                });
                let (_, injected, _) = FAULTS[1];
                let at = H0 + (injected + 2 * HOUR_MS) * MS_NS;
                for record in &mut b.history[0] {
                    if let Record::Read(read) = record
                        && read.op.starts_with('d')
                        && at <= read.invoke_ns
                        && read.invoke_ns < at + DENSE_MS * MS_NS
                    {
                        read.attempt = 1;
                    }
                }
            },
        },
        Case {
            name: "an injection on a slot another fault holds open",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                // x4's restart fails, so x3 still holds a3 when x7 kills it.
                retarget_second_kill(b);
                b.history[0].retain(|r| !matches!(r, Record::Recovered(x) if x.id == "x3"));
                for action in &mut b.actions {
                    if action.action == "x4" {
                        action.outcome = Outcome::Failed;
                        action.witness = None;
                    }
                }
            },
        },
        Case {
            name: "a partition healed on one of its two links",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                // x1 partitions two links; x2 heals one, so x1 never closes
                // and its recorded recovery has no healing action.
                for action in &mut b.schedule.actions {
                    if action.id == "x1" {
                        action.action = Action::Partition {
                            links: vec!["a2-a1".into(), "a4-a1".into()],
                        };
                    }
                }
                for action in &mut b.actions {
                    if action.action == "x1" {
                        action.kind = "partition".into();
                        action.links = vec!["a2-a1".into(), "a4-a1".into()];
                    }
                }
            },
        },
        Case {
            name: "a recovery long after its healing action",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                move_record(b, |r| match r {
                    Record::Recovered(x) if x.id == "x1" => {
                        x.recovered_ns += 640_000 * MS_NS;
                        true
                    }
                    _ => false,
                });
            },
        },
        Case {
            name: "an injection outside its action's window",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                move_record(b, |r| match r {
                    Record::Fault(f) if f.id == "x3" => {
                        f.injected_ns -= 120_000 * MS_NS;
                        true
                    }
                    _ => false,
                });
            },
        },
        Case {
            name: "history files whose clock anchors disagree",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                let mut other = self_test_anchor();
                other.unix_ns += 5_000 * MS_NS;
                b.anchors = vec![self_test_anchor(), other];
            },
        },
        Case {
            name: "a clock anchor outside the attempt",
            requirement: "END-019",
            expect: Expect::Rejected(F::FaultTimeDisagrees),
            plant: |b| {
                b.anchors = vec![ClockAnchor {
                    monotonic_ns: H0,
                    unix_ns: (T0 - 30 * 24 * HOUR_MS) * MS_NS,
                }]
            },
        },
        // Distinct machines are distinct hosts.
        Case {
            name: "identical host identity: every machine one boot",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| {
                for record in &mut b.receipt.host_validity {
                    record.preflight = counters("m1", 1_000, 1);
                    record.postflight = Some(counters("m1", 10_000_000, 2_000));
                }
                // The record agrees, so only the shared boot is at fault.
                if let Some(record) = &mut b.receipt.host_record {
                    for machine in &mut record.machines {
                        machine.boot_sha256 = digest("boot of m1");
                    }
                }
            },
        },
        // A campaign's host validity rests on an independent record.
        Case {
            name: "a cloud campaign without an independent host record",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| b.receipt.host_record = None,
        },
        Case {
            name: "an independent host record naming another boot",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| {
                if let Some(record) = &mut b.receipt.host_record {
                    record.machines[1].boot_sha256 = digest("another boot");
                }
            },
        },
        Case {
            name: "an independent host record missing a machine",
            requirement: "END-019",
            expect: class(C::InvalidHost),
            plant: |b| {
                if let Some(record) = &mut b.receipt.host_record {
                    record.machines.pop();
                }
            },
        },
        Case {
            name: "a history fault no action injected",
            requirement: "END-019",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| {
                let file = &mut b.history[0];
                file.push(Record::Fault(Fault {
                    id: "zz".into(),
                    class: FaultClass::Other,
                    injected_ns: H0 + 350_000 * MS_NS,
                }));
                file.push(Record::Recovered(Recovered {
                    id: "zz".into(),
                    recovered_ns: H0 + 360_000 * MS_NS,
                }));
                *file = in_order_time(std::mem::take(file));
            },
        },
        Case {
            name: "an injecting action without its history fault",
            requirement: "END-019",
            expect: Expect::Rejected(F::EvidenceDisagrees),
            plant: |b| drop_faults(b, &["x5"]),
        },
        // The documents are the ones frozen at registration; the source is
        // clean; the shake-down resolves.
        Case {
            name: "the schedule rewritten after registration",
            requirement: "END-019",
            expect: Expect::Rejected(F::DigestMismatch),
            plant: |b| {
                b.frozen = b.frozen_digests().ok();
                b.schedule.seed += 1;
            },
        },
        Case {
            name: "the manifest rewritten after registration",
            requirement: "END-019",
            expect: Expect::Rejected(F::DigestMismatch),
            plant: |b| {
                b.frozen = b.frozen_digests().ok();
                b.manifest.ceiling_machine_minutes -= 1;
            },
        },
        Case {
            name: "a dirty source tree",
            requirement: "END-019",
            expect: Expect::Rejected(F::Drift),
            plant: |b| b.receipt.source.clean = false,
        },
        Case {
            name: "a final checkpoint bound other than the manifest's",
            requirement: "END-019",
            expect: Expect::Rejected(F::Drift),
            plant: |b| b.manifest.checkpoint_bound_seconds = BOUND_SECONDS + 1,
        },
        Case {
            name: "a campaign without its shake-down receipt",
            requirement: "END-013",
            expect: Expect::Rejected(F::ShakeDownMissing),
            plant: |b| b.shake_down = None,
        },
        Case {
            name: "a shake-down digest that resolves to nothing",
            requirement: "END-013",
            expect: Expect::Rejected(F::ShakeDownMissing),
            plant: |b| b.receipt.shake_down_receipt_sha256 = Some(digest("another receipt")),
        },
        Case {
            name: "a shake-down the validator rejected",
            requirement: "END-013",
            expect: Expect::Rejected(F::ShakeDownMissing),
            plant: |b| {
                if let Some(shake) = &mut b.shake_down {
                    shake.class = None;
                }
            },
        },
        Case {
            name: "a shake-down of another candidate",
            requirement: "END-013",
            expect: Expect::Rejected(F::ShakeDownMissing),
            plant: |b| {
                if let Some(shake) = &mut b.shake_down {
                    shake.artifact_sha256 = digest("another artifact");
                }
            },
        },
        Case {
            name: "budget table differs from ADR-0386",
            requirement: "END-013",
            expect: Expect::Rejected(F::BudgetTableDiffers),
            plant: |b| b.manifest.phases[1].minutes += 60,
        },
        // END-018: each disclosure class.
        Case {
            name: "disclosure: an address",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "relay at 192.0.2.10"),
        },
        Case {
            name: "disclosure: a hostname",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "primary on bench.example.com"),
        },
        Case {
            name: "disclosure: a cloud resource name",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| b.receipt.roles[0].slot = "test3".into(),
        },
        Case {
            name: "disclosure: a zone",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "us-central1-a"),
        },
        Case {
            name: "disclosure: a project or account",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "project", "anything"),
        },
        Case {
            name: "disclosure: a credential digest",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| {
                b.receipt_extra = Some((
                    "operator_token_sha256".into(),
                    serde_json::Value::String(digest("token")),
                ));
            },
        },
        Case {
            name: "disclosure: process arguments",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "riffdbd --config riffdbd.toml"),
        },
        Case {
            name: "disclosure: a raw log line",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "riffdbd-ready-v1\tdatabase=default\nnext"),
        },
        Case {
            name: "disclosure: a home path",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "/home/operator/runs"),
        },
        Case {
            name: "disclosure: a GitHub token",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "ghp_abcdefghijklmnopqrstuvwxyz0123456789"),
        },
        Case {
            name: "disclosure: a GitHub fine-grained token",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "github_pat_11abcdefghijklmnopqrstuv"),
        },
        Case {
            name: "disclosure: a Slack token",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "xoxb-1234567890-abcdefghij"),
        },
        Case {
            name: "disclosure: an AWS access key",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "AKIAABCDEFGHIJKLMNOP"),
        },
        Case {
            name: "disclosure: a Google API key",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "AIzaabcdefghijklmnopqrstuvwxyz012345678"),
        },
        Case {
            name: "disclosure: a numeric instance identifier",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "1234567890123456789"),
        },
        Case {
            name: "disclosure: a generated project identifier",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "sample-bench-293413"),
        },
        Case {
            name: "disclosure: an ISO-timestamped log line",
            requirement: "END-018",
            expect: Expect::Rejected(F::Disclosure),
            plant: |b| extra(b, "note", "2026-11-28T10:00:00Z daemon ready"),
        },
    ]
}

/// The outcome of one case.
#[derive(Debug)]
pub struct CaseResult {
    /// The case.
    pub name: &'static str,
    /// Its requirement.
    pub requirement: &'static str,
    /// `None` when the validator derived what the case expects; otherwise
    /// what it derived.
    pub mismatch: Option<String>,
}

/// Runs one case in its own directory under `root`.
///
/// # Errors
///
/// Fails if the case's files cannot be written or read.
pub fn run_case(case: &Case, root: &Path, index: usize) -> io::Result<CaseResult> {
    let mut bundle = Bundle::campaign();
    (case.plant)(&mut bundle);
    let claim = match case.expect {
        Expect::Class(class, cause) => Some((class, cause)),
        Expect::Rejected(_) => Some((Classification::Qualifying, None)),
    };
    let verdict = bundle.verdict(&root.join(format!("case-{index:02}")), claim)?;
    let matched = match case.expect {
        Expect::Class(class, cause) => {
            verdict.class == Some(class) && verdict.partial_cause == cause
        }
        Expect::Rejected(code) => {
            verdict.class.is_none() && verdict.findings.iter().any(|f| f.code == code)
        }
    };
    Ok(CaseResult {
        name: case.name,
        requirement: case.requirement,
        mismatch: (!matched).then(|| {
            format!(
                "derived {:?} {:?} with {:?}",
                verdict.class,
                verdict.partial_cause,
                verdict.findings.iter().map(|f| f.code).collect::<Vec<_>>()
            )
        }),
    })
}

/// Runs every case under `root`.
///
/// # Errors
///
/// Fails if a case's files cannot be written or read.
pub fn run(root: &Path) -> io::Result<Vec<CaseResult>> {
    cases()
        .iter()
        .enumerate()
        .map(|(index, case)| run_case(case, root, index))
        .collect()
}

/// The loaded form of a document, for callers that build inputs by hand.
///
/// # Errors
///
/// Fails if the document does not serialize or parse.
pub fn loaded<T: serde::Serialize + serde::de::DeserializeOwned>(
    value: &T,
) -> io::Result<Loaded<T>> {
    parse(&canonical_bytes(value)?)
}
