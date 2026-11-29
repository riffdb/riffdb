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

use super::action::{ActionResult, Outcome, SkipReason, Witness};
use super::budget::{CAMPAIGN_CEILING_MINUTES, CAMPAIGN_PHASES, MINUTE_MS, Phase};
use super::catalog::{Catalog, Family, Scenario};
use super::host::{CpuCounters, HostValidity};
use super::ledger::{Entry, Ledger, LedgerOutcome};
use super::manifest::{
    Acknowledgement, AttemptKind, Candidate, CommitProfile, DatabaseBinding, HISTORY_STEPS,
    HistoryPhase, Manifest, ProfilePolicy, TopologyBinding,
};
use super::provider::{ProviderKind, ProviderMachine, ProviderSummary, Provisioning};
use super::receipt::{
    Bindings, HistoryPhaseRecord, HistorySummary, Measured, PhaseRecord, Receipt, Role, RoleChange,
    Source, Stop, StopReason,
};
use super::schedule::{Action, Schedule, ScheduledAction};
use super::topology::{
    Disk, DiskClass, LOAD, Link, LinkPurpose, Machine, MachineRole, ProfileId, Shape, Slot,
    Topology, TopologyKind,
};
use super::validate::{Classification, HistoryInput, Inputs, PartialCause, Verdict, validate};
use super::{
    ACTION_RESULT_SCHEMA, CATALOG_SCHEMA, FindingCode, LEDGER_SCHEMA, Loaded, MANIFEST_SCHEMA,
    PROVIDER_SCHEMA, RECEIPT_SCHEMA, SCHEDULE_SCHEMA, TOPOLOGY_SCHEMA, canonical_bytes, parse,
    sha256_hex,
};
use crate::history::record::{
    Checkpoint, CheckpointNode, DatabaseProfile, Language, LogChunk, Profile, Read, ReadPolicy,
    Record, ResultClass, TailEntry, Write,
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

fn scheduled(id: &str, phase: Phase, at: u32, scenario: &str, action: Action) -> ScheduledAction {
    ScheduledAction {
        id: id.into(),
        phase,
        at_second: at,
        scenario: Some(scenario.into()),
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

fn counters(ticks: u64, steal: u64) -> CpuCounters {
    CpuCounters {
        boot_sha256: digest("boot"),
        logical_cpus: 4,
        total_ticks: ticks,
        steal_ticks: steal,
    }
}

/// The clean campaign history: three appends, a linearizable and a causal
/// read, and the final checkpoint on two nodes.
#[must_use]
pub fn clean_history() -> Vec<Vec<Record>> {
    let t = |ms: u64| H0 + ms * MS_NS;
    let write = |op: &str, element: &str, position: u64, ms: u64| {
        Record::Write(Write {
            op: op.into(),
            attempt: 0,
            invoke_ns: t(ms),
            return_ns: t(ms + 10),
            node: "a1".into(),
            database: "desk".into(),
            key: "k1".into(),
            element: element.into(),
            idempotency_key: format!("idem-{element}"),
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
    };
    let read = |op: &str, node: &str, policy: ReadPolicy, token: Option<u64>, ms: u64| {
        Record::Read(Read {
            op: op.into(),
            attempt: 0,
            invoke_ns: t(ms),
            return_ns: t(ms + 10),
            node: node.into(),
            database: "desk".into(),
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
    };
    let mut records = vec![
        Record::Profile(DatabaseProfile {
            database: "desk".into(),
            profile: Profile::A,
        }),
        write("w1", "e1", 1, 100),
        write("w2", "e2", 2, 200),
        write("w3", "e3", 3, 300),
        read("r1", "a1", ReadPolicy::Primary, None, 400),
        read("r2", "a2", ReadPolicy::Causal, Some(12), 450),
        Record::Checkpoint(Checkpoint {
            id: "final".into(),
            database: "desk".into(),
            started_ns: t(500),
            reached_ns: t(510),
            bound_ns: 60_000 * MS_NS,
            final_checkpoint: true,
            nodes: ["a1", "a2"]
                .iter()
                .map(|node| CheckpointNode {
                    node: (*node).into(),
                    applied_sequence: 12,
                    content_digest: digest("content-12"),
                    projections: Vec::new(),
                })
                .collect(),
        }),
    ];
    for node in ["a1", "a2"] {
        records.push(Record::Log(LogChunk {
            checkpoint: "final".into(),
            node: node.into(),
            database: "desk".into(),
            key: "k1".into(),
            offset: 0,
            length: 3,
            elements: strings(&["e1", "e2", "e3"]),
        }));
    }
    vec![records]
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
                operation_count: 40_000,
                steps: HISTORY_STEPS.to_vec(),
            }),
            phases: CAMPAIGN_PHASES.to_vec(),
            ceiling_machine_minutes: CAMPAIGN_CEILING_MINUTES,
            catalog_sha256: String::new(),
            checker: crate::history::CHECKER.into(),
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
                    Action::Sever {
                        link: "a2-a1".into(),
                    },
                ),
                scheduled(
                    "x2",
                    Phase::ProfileA,
                    660,
                    "N2",
                    Action::Heal {
                        link: "a2-a1".into(),
                    },
                ),
                scheduled(
                    "x3",
                    Phase::ProfileA,
                    1200,
                    "K1",
                    Action::Kill { slot: "a3".into() },
                ),
                scheduled(
                    "x4",
                    Phase::ProfileA,
                    1260,
                    "K1",
                    Action::Restart { slot: "a3".into() },
                ),
                scheduled(
                    "x5",
                    Phase::ProfileA,
                    7200,
                    "N2",
                    Action::Sever {
                        link: "a3-a1".into(),
                    },
                ),
                scheduled(
                    "x6",
                    Phase::ProfileA,
                    7260,
                    "N2",
                    Action::Heal {
                        link: "a3-a1".into(),
                    },
                ),
                scheduled(
                    "x7",
                    Phase::ProfileA,
                    9000,
                    "K1",
                    Action::Kill { slot: "a2".into() },
                ),
                scheduled(
                    "x8",
                    Phase::ProfileA,
                    9060,
                    "K1",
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
                let witness = match a.action {
                    Action::Heal { .. } => {
                        Some("the voter's applied frontier resumed past the head")
                    }
                    Action::Restart { .. } => {
                        Some("the killed node reported readiness and caught up")
                    }
                    Action::Sever { .. } => Some("the voter's applied frontier stalled"),
                    _ => Some("the node's process exited"),
                };
                result(a, at, witness)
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
                preflight: counters(1_000, 1),
                postflight: Some(counters(10_000_000, 2_000)),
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
            host_validity,
            phases,
            roles: ["a1", "a2", "a3", "a4", "a5"]
                .iter()
                .zip([
                    Role::Primary,
                    Role::Voter,
                    Role::Voter,
                    Role::Learner,
                    Role::Learner,
                ])
                .map(|(slot, role)| RoleChange {
                    slot: (*slot).into(),
                    role,
                    at_ms: T0 + 60_000,
                })
                .collect(),
            history_phase: Some(HistoryPhaseRecord {
                operations: 40_000,
                steps: HISTORY_STEPS.to_vec(),
            }),
            measured: vec![
                Measured {
                    profile: ProfileId::A,
                    seconds: 24 * 3600,
                },
                Measured {
                    profile: ProfileId::B,
                    seconds: 3 * 3600,
                },
            ],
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
        }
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
        let history_files = write_history(dir, &self.history)?;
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
        self.receipt.scenarios = super::action::coverage(&catalog.document, &actions);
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
                write_history(dir, &self.history)?;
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
            history: Some(HistoryInput {
                files: history_files_in(dir)?,
                scratch,
            }),
        };
        validate(&inputs)
    }
}

/// Writes each worker's records as a history file under `dir/history`.
///
/// # Errors
///
/// Fails if a file cannot be written or a record is malformed.
pub fn write_history(dir: &Path, history: &[Vec<Record>]) -> io::Result<Vec<PathBuf>> {
    let root = dir.join("history");
    fs::create_dir_all(&root)?;
    let mut files = Vec::new();
    for (index, records) in history.iter().enumerate() {
        let path = root.join(format!("worker-{index:02}.jsonl"));
        let recorder = Recorder::create(&path, &format!("w{index}"), Language::Rust)?;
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
            plant: |b| b.receipt.measured[0].seconds = 23 * 3600,
        },
        Case {
            name: "harness stop",
            requirement: "END-019",
            expect: class(C::Interrupted),
            plant: |b| {
                b.receipt.stop = Some(Stop {
                    reason: StopReason::Harness,
                    phase: Phase::ProfileB,
                    at_ms: T0,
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
                    h.postflight = Some(counters(10_000_000, 200_000));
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
                    h.postflight = Some(counters(10_000_000, 500_000))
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
            plant: |b| edit_write(b, "w3", |w| w.idempotency_key = "idem-e1".into()),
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
            name: "oracle violation: the manifest binds the database to profile B",
            requirement: "END-019",
            expect: class(C::Failed),
            plant: |b| b.manifest.databases[0].profile = ProfileId::B,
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
            },
        },
        Case {
            name: "missing catalog ID: a scenario absent from the run",
            requirement: "END-019",
            expect: Expect::Class(C::Partial, Some(PartialCause::Other)),
            plant: |b| b.actions.retain(|a| a.scenario.as_deref() != Some("K1")),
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
            name: "missing history phase in the run",
            requirement: "END-013",
            expect: Expect::Rejected(F::HistoryPhaseMissing),
            plant: |b| b.receipt.history_phase = None,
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
