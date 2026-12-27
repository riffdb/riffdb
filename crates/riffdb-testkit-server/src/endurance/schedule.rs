//! The action schedule: closed fault actions at fixed offsets, executed by
//! the orchestrator without a shell (ADR-0385 decision 11's conventions).
//!
//! The schedule binds the manifest and catalog by digest; a schedule that
//! names another manifest or catalog, an undeclared phase, slot, link, or
//! scenario, an offset past its phase, or a clock fault on the load machine
//! drifted and is rejected before setup.

use super::budget::Phase;
use super::catalog::Catalog;
use super::manifest::Manifest;
use super::topology::{MachineRole, Topology};
use super::{Finding, FindingCode, SCHEDULE_SCHEMA, is_identifier, is_sha256_hex};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The most actions a schedule may hold.
pub const MAX_ACTIONS: usize = 20_000;
/// The longest injected link delay.
pub const MAX_DELAY_MS: u32 = 10_000;
/// The longest storage stall.
pub const MAX_STALL_SECONDS: u32 = 60;
/// The largest clock step.
pub const MAX_CLOCK_STEP_SECONDS: i32 = 3_600;
/// The most links one partition severs.
pub const MAX_PARTITION_LINKS: usize = 64;

/// Closed set of public operator and probe operations scheduled across the
/// 57-scenario catalog (ADR-0385 decision 9).
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OperatorOp {
    /// Execute the candidate history pre-phase (U1).
    HistoryPrePhase,
    /// Point an older peer at the candidate and verify typed refusal (U2).
    RejectOlderPeer,
    /// Run the history-phase public-surface comparison oracle (U3).
    VerifyHistoryOracle,
    /// Advance online retention prune across replicas (R1, R2, R3).
    OnlinePrune,
    /// Bootstrap an empty replacement follower from a pruned primary (R3).
    BootstrapPrunedFollower,
    /// Hold a follower behind its hold budget and verify typed hold health (R4).
    HoldBudgetDegrade,
    /// Verify `wide` over-bound projection holds prune with a typed reason (R5).
    OverBoundPruneHold,
    /// Run two-phase contract migration verifying quorum prepare before activation (M1).
    MigrateTwoPhase,
    /// Start and observe a contract migration prepare phase before fault injection (M2, M3, M5, M7).
    PrepareCutover,
    /// Verify partitioned proposal withdraws at deadline and retries cleanly (M4).
    WithdrawAndRetryMigration,
    /// Verify role/row-policy narrowing refuses without acknowledgement and applies with it (M6).
    MigrateWithPolicyAck,
    /// Verify migration pause, resume, and abort states across restarts (M8).
    PauseResumeAbortMigration,
    /// Verify offline contract apply refuses requests until quorum holds cutover (M9).
    OfflineContractApply,
    /// Perform lossless switchover and verify former primary delta reattachment (P1).
    LosslessSwitchover,
    /// Induce lag, fence primary, promote follower with accepted loss, verify non-zero RPO (P2).
    ProfileBFencePromote,
    /// Replace live voter with learner by joint membership change and retire registration (P3).
    ReplaceLiveVoter,
    /// Replace dead voter with learner by joint membership change and retire registration (P4).
    ReplaceDeadVoter,
    /// Restart promoted node and verify no promotion validation walk occurs (P5).
    VerifyNoValidationWalk,
    /// Verify diverged deposed primary is refused typed and rejoins by rebootstrap (P6).
    RebootstrapDivergedFormerPrimary,
    /// Cancel a saga parked on a revoked capability and verify compensation (S1).
    SagaCancelRevoked,
    /// Verify saga resume succeeds with narrowed scope and denies wider scope (S2).
    SagaResumeCapabilityScope,
    /// Verify saga compensation runs after starting capability expiry (S3).
    SagaCompensateExpired,
    /// Verify uncompensable saga parks and operator abandon records uncompensated steps (S4).
    SagaAbandonParked,
    /// Verify superseded saga step commits once across failover (S5).
    SagaFailoverSingleCommit,
    /// Verify capability naming reserved saga namespace is refused typed (S6).
    SagaReservedNamespaceRefusal,
    /// Sever dedicated client link and recover stored outcome by same-key lookup (C1).
    ClientSameKeyRecovery,
    /// Submit reused idempotency key with different input and verify typed refusal (C2).
    ClientIdempotencyConflict,
    /// Verify same-key outcome recovery across primary failover (C3).
    ClientFailoverOutcomeLookup,
    /// Verify causal token/cursor refused after failover and honoured after switchover (C4).
    ClientIncarnationTokenCheck,
    /// Verify consumer redelivery replays stored outcome across failover (C5).
    ConsumerRedeliveryFailover,
    /// Exceed hosted MCP rate bucket while peer session stays healthy (H1).
    McpRateLimit,
    /// Terminate hosted MCP session after five wrong authentication attempts (H2).
    McpWrongCredentials,
    /// Observe hosted MCP idle expiry, lifetime expiry, and explicit deletion (H3).
    McpSessionLifecycles,
    /// Verify hosted MCP sessions fail typed on killed primary and re-establish on new primary (H4).
    McpFailoverReestablish,
    /// Take online backup, restore into empty replacement, and verify frontier (B1).
    OnlineBackupRestore,
    /// Take online backup after prune and restore verifying watermark (B2).
    OnlineBackupRestorePruned,
    /// Bootstrap a fresh follower from a restored node (B3).
    BootstrapFromRestored,
    /// Verify corrupt, incomplete, and foreign backups are refused before replacement (B4).
    RefuseInvalidBackups,
    /// Verify backup retirement holds retained-artifact bound via receipt (B5).
    RetireBackupBound,
    /// Rotate/renew TLS leaf certificate without restart and observe new serial (T1).
    CertAutoRenew,
    /// Restart node after renewal and observe renewed leaf serial (T2).
    CertRenewedAfterRestart,
    /// Verify node with missing CA file fails closed at start (T3).
    CertMissingCaRefusal,
    /// Gracefully rolling-restart every node and verify readiness (K3).
    GracefulRollingRestart,
}

/// One closed fault or control action.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    /// Sever one link: live connections close, new ones are refused.
    Sever {
        /// The link.
        link: String,
    },
    /// Heal one link.
    Heal {
        /// The link.
        link: String,
    },
    /// Add delay to one link's traffic, both directions.
    Delay {
        /// The link.
        link: String,
        /// The added delay; zero removes it.
        millis: u32,
    },
    /// Sever a set of links at once; a set that cuts a voter from the
    /// primary but not from the other voter is non-transitive.
    Partition {
        /// The links.
        links: Vec<String>,
    },
    /// Heal every link and remove every delay.
    HealAll {},
    /// Suspend a slot's data device through device-mapper.
    StorageStall {
        /// The slot.
        slot: String,
        /// How long.
        seconds: u32,
    },
    /// Step a slot's wall clock with time synchronisation disabled.
    ClockStep {
        /// The slot.
        slot: String,
        /// The signed step.
        seconds: i32,
    },
    /// `SIGKILL` a slot's daemon.
    Kill {
        /// The slot.
        slot: String,
    },
    /// `SIGSTOP` a slot's daemon.
    Stop {
        /// The slot.
        slot: String,
    },
    /// `SIGCONT` a slot's daemon.
    Resume {
        /// The slot.
        slot: String,
    },
    /// Start a slot's daemon again and wait for readiness.
    Restart {
        /// The slot.
        slot: String,
    },
    /// Execute a closed operator or public-surface scenario probe on `slot`
    /// and `database`.
    Operator {
        /// The target slot.
        slot: String,
        /// The target database.
        database: String,
        /// The closed operator/probe operation.
        op: OperatorOp,
    },
    /// Pause writers, drain consumers, and verify replica convergence and
    /// digests at a lap boundary.
    QuiescentCheckpoint {
        /// The target database.
        database: String,
    },
}

impl Action {
    /// The action's kind name.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Sever { .. } => "sever",
            Self::Heal { .. } => "heal",
            Self::Delay { .. } => "delay",
            Self::Partition { .. } => "partition",
            Self::HealAll {} => "heal_all",
            Self::StorageStall { .. } => "storage_stall",
            Self::ClockStep { .. } => "clock_step",
            Self::Kill { .. } => "kill",
            Self::Stop { .. } => "stop",
            Self::Resume { .. } => "resume",
            Self::Restart { .. } => "restart",
            Self::Operator { .. } => "operator",
            Self::QuiescentCheckpoint { .. } => "quiescent_checkpoint",
        }
    }

    /// Whether the action injects a fault: its history carries a `fault`
    /// record named by the action's identifier.
    #[must_use]
    pub const fn injects(&self) -> bool {
        match self {
            // A zero delay removes one; it heals.
            Self::Delay { millis, .. } => *millis > 0,
            Self::Sever { .. }
            | Self::Partition { .. }
            | Self::StorageStall { .. }
            | Self::ClockStep { .. }
            | Self::Kill { .. }
            | Self::Stop { .. } => true,
            _ => false,
        }
    }

    /// Whether an operator action injects and heals its own fault window
    /// inside its single action interval (`P1` lossless switchover, `K3`
    /// graceful rolling restart, and `M9` offline contract apply).
    #[must_use]
    pub const fn self_heals_fault(&self) -> bool {
        matches!(
            self,
            Self::Operator {
                op: OperatorOp::LosslessSwitchover
                    | OperatorOp::GracefulRollingRestart
                    | OperatorOp::OfflineContractApply,
                ..
            }
        )
    }

    /// What an injecting action's fault holds until it is healed: its links
    /// (a sever, a delay, a partition) or its slot (a kill, a stop, a storage
    /// stall, a clock step), each once. Empty for an action that injects
    /// nothing.
    #[must_use]
    pub fn fault_targets(&self) -> Vec<&str> {
        if !self.injects() {
            return Vec::new();
        }
        let mut targets = match self {
            Self::Sever { link } | Self::Delay { link, .. } => vec![link.as_str()],
            Self::Partition { links } => links.iter().map(String::as_str).collect(),
            Self::StorageStall { slot, .. }
            | Self::ClockStep { slot, .. }
            | Self::Kill { slot }
            | Self::Stop { slot } => vec![slot.as_str()],
            _ => Vec::new(),
        };
        targets.sort_unstable();
        targets.dedup();
        targets
    }

    /// Which of the targets of the fault `injector` opened this action
    /// heals: a heal of a severed or partitioned link, a zero delay on a
    /// delayed link, every link of a sever, delay, or partition for a heal
    /// of all, a restart of a killed slot, a resume of a stopped slot, or,
    /// for a fault that ends by itself (a storage stall or a clock step),
    /// the injecting action itself. This is what the local gate does: each
    /// healing action closes its targets' part of the open fault.
    #[must_use]
    pub fn healed_targets<'a>(&self, injector: &'a Self) -> Vec<&'a str> {
        let targets = injector.fault_targets();
        let keep = |wanted: &str| -> Vec<&'a str> {
            targets.iter().copied().filter(|t| *t == wanted).collect()
        };
        match (injector, self) {
            (
                Self::Sever { .. } | Self::Delay { .. } | Self::Partition { .. },
                Self::HealAll {},
            ) => targets,
            (Self::Sever { .. } | Self::Partition { .. }, Self::Heal { link }) => keep(link),
            (
                Self::Delay { .. },
                Self::Delay {
                    link: other,
                    millis: 0,
                },
            ) => keep(other),
            (Self::Kill { .. }, Self::Restart { slot })
            | (Self::Stop { .. }, Self::Resume { slot }) => keep(slot),
            (Self::StorageStall { .. } | Self::ClockStep { .. }, _) if self == injector => targets,
            _ => Vec::new(),
        }
    }

    /// Whether running this action alone closes the whole fault `injector`
    /// opened: it heals every one of the fault's targets. A partition is
    /// healed by one link heal only if it severs that one link; otherwise
    /// it closes when its last link is healed.
    #[must_use]
    pub fn heals(&self, injector: &Self) -> bool {
        let targets = injector.fault_targets();
        !targets.is_empty() && self.healed_targets(injector).len() == targets.len()
    }

    /// The slot the action targets, if one.
    #[must_use]
    pub fn slot(&self) -> Option<&str> {
        match self {
            Self::StorageStall { slot, .. }
            | Self::ClockStep { slot, .. }
            | Self::Kill { slot }
            | Self::Stop { slot }
            | Self::Resume { slot }
            | Self::Restart { slot }
            | Self::Operator { slot, .. } => Some(slot),
            _ => None,
        }
    }

    /// The database the action names, if any.
    #[must_use]
    pub fn database(&self) -> Option<&str> {
        match self {
            Self::Operator { database, .. } | Self::QuiescentCheckpoint { database } => {
                Some(database)
            }
            _ => None,
        }
    }

    /// The links the action names.
    #[must_use]
    pub fn links(&self) -> Vec<&str> {
        match self {
            Self::Sever { link } | Self::Heal { link } | Self::Delay { link, .. } => vec![link],
            Self::Partition { links } => links.iter().map(String::as_str).collect(),
            _ => Vec::new(),
        }
    }
}

/// One scheduled action.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduledAction {
    /// Its identifier.
    pub id: String,
    /// The phase it runs in.
    pub phase: Phase,
    /// Its offset from the phase's start.
    pub at_second: u32,
    /// The catalog scenario it serves, if any.
    pub scenario: Option<String>,
    /// Which run of its scenario it belongs to, from 1; present exactly
    /// when `scenario` is (ADR-0385 decision 11 counts runs, not actions).
    pub run: Option<u32>,
    /// What it does.
    pub action: Action,
}

/// The schedule.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// [`SCHEDULE_SCHEMA`].
    pub schema: String,
    /// SHA-256 of the manifest it was built for.
    pub manifest_sha256: String,
    /// SHA-256 of the catalog it was built for.
    pub catalog_sha256: String,
    /// The seed of its random tracks.
    pub seed: u64,
    /// Every action, in phase order and then offset order.
    pub actions: Vec<ScheduledAction>,
}

impl Schedule {
    /// Findings for this schedule against the manifest (with its digest),
    /// the catalog (with its digest), and the topology: any drift rejects.
    #[must_use]
    pub fn findings(
        &self,
        manifest: &Manifest,
        manifest_sha256: &str,
        catalog: &Catalog,
        catalog_sha256: &str,
        topology: &Topology,
    ) -> Vec<Finding> {
        let mut out = Vec::new();
        let mut drift = |detail: String| out.push(Finding::new(FindingCode::Drift, detail));
        if self.schema != SCHEDULE_SCHEMA
            || !is_sha256_hex(&self.manifest_sha256)
            || !is_sha256_hex(&self.catalog_sha256)
        {
            drift("schedule schema or digests are malformed".into());
        }
        if self.manifest_sha256 != manifest_sha256 {
            drift("the schedule was built for another manifest".into());
        }
        if self.catalog_sha256 != catalog_sha256 || manifest.catalog_sha256 != catalog_sha256 {
            drift("the schedule, manifest, and catalog bind different catalogs".into());
        }
        if self.actions.len() > MAX_ACTIONS {
            drift(format!("the schedule holds {} actions", self.actions.len()));
        }
        // Each scheduled scenario runs 1..=n, contiguously, and a campaign
        // runs every scenario at least twice unless the catalog marks it
        // once-only (ADR-0385 decision 11).
        let mut runs: BTreeMap<&str, BTreeSet<u32>> = BTreeMap::new();
        for scheduled in &self.actions {
            if let (Some(scenario), Some(run)) = (&scheduled.scenario, scheduled.run) {
                runs.entry(scenario.as_str()).or_default().insert(run);
            }
        }
        for (scenario, numbers) in &runs {
            let n = u32::try_from(numbers.len()).unwrap_or(u32::MAX);
            let contiguous = numbers.iter().copied().eq(1..=n);
            let required = required_runs(manifest, catalog, scenario);
            if !contiguous || n < required {
                drift(format!(
                    "scenario {scenario:.16} is scheduled for {n} runs, not 1 to {required} or more"
                ));
            }
        }
        let order = |phase: Phase| manifest.phases.iter().position(|p| p.phase == phase);
        let mut ids = BTreeSet::new();
        let mut previous: Option<(usize, u32)> = None;
        for scheduled in &self.actions {
            let id = &scheduled.id;
            if !is_identifier(id) || !ids.insert(id.as_str()) {
                drift(format!("action {id:.64} is malformed or repeated"));
            }
            match (order(scheduled.phase), manifest.phase(scheduled.phase)) {
                (Some(index), Some(budget)) => {
                    if u64::from(scheduled.at_second) >= u64::from(budget.minutes) * 60 {
                        drift(format!("action {id:.64} lies past its phase's deadline"));
                    }
                    let key = (index, scheduled.at_second);
                    if previous.is_some_and(|p| key < p) {
                        drift(format!("action {id:.64} is out of order"));
                    }
                    previous = Some(key);
                }
                _ => drift(format!("action {id:.64} names an undeclared phase")),
            }
            if let Some(scenario) = &scheduled.scenario
                && catalog.scenario(scenario).is_none()
            {
                drift(format!(
                    "action {id:.64} serves a scenario the catalog lacks"
                ));
            }
            if scheduled.scenario.is_some() != scheduled.run.is_some_and(|r| r > 0) {
                drift(format!(
                    "action {id:.64} names a scenario without a run, or a run without a scenario"
                ));
            }
            let links = scheduled.action.links();
            if links.len() > MAX_PARTITION_LINKS
                || links
                    .iter()
                    .any(|l| !topology.links.iter().any(|link| link.link == *l))
                || (matches!(scheduled.action, Action::Partition { .. }) && links.is_empty())
            {
                drift(format!("action {id:.64} names an undeclared link"));
            }
            if let Some(slot) = scheduled.action.slot() {
                match topology.slot(slot) {
                    None => drift(format!("action {id:.64} names an undeclared slot")),
                    Some(declared) => {
                        let on_load = topology
                            .machine(&declared.machine)
                            .is_some_and(|m| m.role == MachineRole::Load);
                        if matches!(scheduled.action, Action::ClockStep { .. }) && on_load {
                            drift(format!(
                                "action {id:.64} steps the load machine's clock, which timestamps every operation"
                            ));
                        }
                    }
                }
            }
            match scheduled.action {
                Action::Delay { millis, .. } if millis > MAX_DELAY_MS => {
                    drift(format!("action {id:.64} delays past the bound"));
                }
                Action::StorageStall { seconds, .. }
                    if seconds == 0 || seconds > MAX_STALL_SECONDS =>
                {
                    drift(format!("action {id:.64} stalls outside the bound"));
                }
                Action::ClockStep { seconds, .. }
                    if seconds == 0
                        || seconds.unsigned_abs() > MAX_CLOCK_STEP_SECONDS.unsigned_abs() =>
                {
                    drift(format!("action {id:.64} steps the clock outside the bound"));
                }
                _ => {}
            }
            if let Some(database) = scheduled.action.database()
                && !manifest.databases.iter().any(|d| d.database == database)
            {
                drift(format!("action {id:.64} names an undeclared database"));
            }
            // ADR-0385 decision 11: the final 90 minutes of Profile A in a
            // 24-hour campaign are fault-free (kill track included).
            if manifest.kind == super::manifest::AttemptKind::Campaign
                && scheduled.phase == Phase::ProfileA
                && scheduled.action.injects()
                && let Some(budget) = manifest.phase(Phase::ProfileA)
            {
                let quiet_start = budget.minutes.saturating_sub(90) * 60;
                if scheduled.at_second >= quiet_start {
                    drift(format!(
                        "action {id:.64} injects a fault inside the fault-free final 90 minutes"
                    ));
                }
            }
        }
        // Reject overlapping faults on the same target (slot or link) within a
        // phase so concurrent faults cannot mask a failure (WP-974 scale test).
        struct ActiveFault<'a> {
            id: &'a str,
            action: &'a Action,
            remaining: BTreeSet<&'a str>,
        }
        let mut active_by_phase: BTreeMap<Phase, Vec<ActiveFault<'_>>> = BTreeMap::new();
        for scheduled in &self.actions {
            let open = active_by_phase.entry(scheduled.phase).or_default();
            if scheduled.action.injects() {
                let targets: BTreeSet<&str> =
                    scheduled.action.fault_targets().into_iter().collect();
                for target in &targets {
                    if let Some(holder) = open.iter().find(|f| f.remaining.contains(target)) {
                        drift(format!(
                            "action {:.64} overlaps fault {:.64} on target {:.64}",
                            scheduled.id, holder.id, target
                        ));
                    }
                }
                if !scheduled.action.heals(&scheduled.action) {
                    open.push(ActiveFault {
                        id: scheduled.id.as_str(),
                        action: &scheduled.action,
                        remaining: targets,
                    });
                }
            } else {
                open.retain_mut(|fault| {
                    for healed in scheduled.action.healed_targets(fault.action) {
                        fault.remaining.remove(healed);
                    }
                    !fault.remaining.is_empty()
                });
            }
        }
        for open in active_by_phase.into_values() {
            for fault in open {
                drift(format!(
                    "fault action {:.64} is never healed before its phase ends",
                    fault.id
                ));
            }
        }
        out
    }
}

/// The runs `scenario` needs: two in a campaign unless the catalog marks it
/// once-only, otherwise one.
#[must_use]
pub fn required_runs(manifest: &Manifest, catalog: &Catalog, scenario: &str) -> u32 {
    let once = catalog.scenario(scenario).is_none_or(|s| s.once_only);
    if manifest.kind == super::manifest::AttemptKind::Campaign && !once {
        2
    } else {
        1
    }
}
