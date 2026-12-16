//! The frozen run manifest (ADR-0385 decisions 2 to 5 and 19; ADR-0386
//! decision 2).
//!
//! The manifest closes an attempt: the release candidate and its binaries by
//! digest, the topology shape by digest, each profile's replication policy
//! and measured duration, each database's profile (which the history
//! checker takes as [`crate::history::Config::profiles`]), the fixed history
//! phase, the phase budget, the ceiling, the catalog by digest, and the
//! checker's identity.

use super::budget::{CAMPAIGN_CEILING_MINUTES, CAMPAIGN_PHASES, Phase, PhaseBudget};
use super::topology::{ProfileId, Topology, TopologyKind};
use super::{Finding, FindingCode, MANIFEST_SCHEMA, is_identifier, is_sha256_hex};
use crate::history::Config;
use crate::history::record::Profile;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// What an attempt is for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptKind {
    /// A release-gating attempt on the campaign machines.
    Campaign,
    /// A local shake-down; never qualifies.
    ShakeDown,
    /// The one-time calibration on separate machines; never qualifies.
    Calibration,
}

/// The release candidate under test.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Candidate {
    /// The release version (`0.3.0`).
    pub version: String,
    /// SHA-256 of the release artifact.
    pub artifact_sha256: String,
    /// SHA-256 of each binary, by binary name.
    pub binaries: BTreeMap<String, String>,
}

/// The topology the manifest binds, by kind and shape digest.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TopologyBinding {
    /// Its kind.
    pub kind: TopologyKind,
    /// SHA-256 of its shape (no operator-local placement).
    pub shape_sha256: String,
}

/// A commit profile.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitProfile {
    /// Group commit, the production default.
    Standard,
    /// Synchronous commit.
    Hardened,
}

/// A commit acknowledgement mode.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Acknowledgement {
    /// Release after `quorum_ack_followers` followers acknowledge.
    Quorum,
    /// Release after local durability.
    Local,
}

/// One profile's replication policy and measured duration.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProfilePolicy {
    /// The profile.
    pub profile: ProfileId,
    /// The slot that starts as primary.
    pub primary: String,
    /// Voting members, the primary included under a control plane.
    pub voters: Vec<String>,
    /// Non-voting followers (learners and the rotating slot).
    pub followers: Vec<String>,
    /// The commit profile.
    pub commit_profile: CommitProfile,
    /// The acknowledgement mode.
    pub commit_acknowledgement: Acknowledgement,
    /// Followers a quorum write waits for; zero under local acknowledgement.
    pub quorum_ack_followers: u32,
    /// Whether automatic failover is configured.
    pub auto_failover: bool,
    /// Whether an ADR-0387 control plane governs membership.
    pub control_plane: bool,
    /// The measured duration, in minutes.
    pub measured_minutes: u32,
    /// Optional shake-down override for the measured duration, in seconds.
    /// Permitted only on `shake_down` manifests so the CI subset finishes
    /// inside a bounded battery window; campaigns require exact minutes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_seconds: Option<u32>,
    /// The longest a database of the profile may go without an `ok`
    /// command returning, and without an `ok` read returning, each
    /// separately, outside a recorded fault window and its grace, seconds.
    pub max_operation_gap_seconds: u32,
    /// The fewest `ok` commands (writes) each full measured hour of a
    /// database of the profile must hold; the measured window as a whole must
    /// hold the same rate. ADR-0385 decision 16's workload rates are WP-974's;
    /// this is the validator's floor under them.
    pub min_commands_per_hour: u32,
    /// The fewest `ok` reads each full measured hour must hold, likewise.
    pub min_reads_per_hour: u32,
}

/// The longest operation gap a manifest may allow.
pub const MAX_OPERATION_GAP_SECONDS: u32 = 600;
/// The largest per-hour operation floor a manifest may declare.
pub const MAX_OPERATIONS_PER_HOUR: u32 = 100_000_000;

impl ProfilePolicy {
    /// Required measured duration in seconds: `measured_seconds` when declared
    /// on a shake-down manifest, otherwise `measured_minutes * 60`.
    #[must_use]
    pub fn required_measured_seconds(&self) -> u64 {
        self.measured_seconds
            .map_or_else(|| u64::from(self.measured_minutes) * 60, u64::from)
    }

    /// Every slot of the profile, primary first.
    #[must_use]
    pub fn slots(&self) -> Vec<&str> {
        let mut out = vec![self.primary.as_str()];
        for slot in self.voters.iter().chain(&self.followers) {
            if !out.contains(&slot.as_str()) {
                out.push(slot);
            }
        }
        out
    }
}

/// One database and the profile it runs in.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseBinding {
    /// The database name as histories record it.
    pub database: String,
    /// Its profile.
    pub profile: ProfileId,
}

/// One step of the fixed history phase, in its fixed order.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryStep {
    /// Seed the store and run the workload.
    SeedAndRun,
    /// Fence the primary and promote a follower.
    Promotion,
    /// Re-bootstrap the fenced node.
    Rebootstrap,
    /// Retire one follower.
    Retirement,
    /// The online retention prune and a journal recycle, last.
    PruneAndRecycle,
}

/// The fixed history order (ADR-0385 decision 8 as ADR-0399 leaves it: the
/// history is built on the candidate).
pub const HISTORY_STEPS: [HistoryStep; 5] = [
    HistoryStep::SeedAndRun,
    HistoryStep::Promotion,
    HistoryStep::Rebootstrap,
    HistoryStep::Retirement,
    HistoryStep::PruneAndRecycle,
];

/// The manifest's fixed history phase.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryPhase {
    /// The fixed number of history-phase operations.
    pub operation_count: u64,
    /// The steps, in order.
    pub steps: Vec<HistoryStep>,
}

/// The run manifest.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// [`MANIFEST_SCHEMA`].
    pub schema: String,
    /// What the attempt is for.
    pub kind: AttemptKind,
    /// The release candidate.
    pub release_candidate: Candidate,
    /// The topology.
    pub topology: TopologyBinding,
    /// Each profile's policy.
    pub profiles: Vec<ProfilePolicy>,
    /// Each database's profile.
    pub databases: Vec<DatabaseBinding>,
    /// The fixed history phase, if the attempt builds one.
    pub history_phase: Option<HistoryPhase>,
    /// The phase budget, in order.
    pub phases: Vec<PhaseBudget>,
    /// The machine-minute ceiling.
    pub ceiling_machine_minutes: u64,
    /// SHA-256 of the scenario catalog.
    pub catalog_sha256: String,
    /// The history checker's identity.
    pub checker: String,
    /// The final checkpoint's bound, seconds: every node reaches the
    /// checkpoint token within it.
    pub checkpoint_bound_seconds: u32,
}

/// The longest final-checkpoint bound a manifest may declare.
pub const MAX_CHECKPOINT_BOUND_SECONDS: u32 = 3600;

/// The calibration ceiling: 5 machine-hours plus 1 for the base image
/// (ADR-0386 decision 5).
pub const CALIBRATION_CEILING_MINUTES: u64 = 6 * 60;

impl Manifest {
    /// The policy of `profile`.
    #[must_use]
    pub fn profile(&self, profile: ProfileId) -> Option<&ProfilePolicy> {
        self.profiles.iter().find(|p| p.profile == profile)
    }

    /// The budget of `phase`.
    #[must_use]
    pub fn phase(&self, phase: Phase) -> Option<&PhaseBudget> {
        self.phases.iter().find(|p| p.phase == phase)
    }

    /// The history checker's configuration with each database bound to its
    /// profile from this manifest (ADR-0385 decision 19), never from a
    /// history.
    #[must_use]
    pub fn checker_config(&self) -> Config {
        let mut config = Config::default();
        for binding in &self.databases {
            let profile = match binding.profile {
                ProfileId::A => Profile::A,
                ProfileId::B => Profile::B,
            };
            config = config.with_profile(&binding.database, profile);
        }
        config
    }

    /// Structural findings and drift against `topology`.
    #[must_use]
    pub fn findings(&self, topology: &Topology) -> Vec<Finding> {
        let mut out = Vec::new();
        let mut bad = |code: FindingCode, detail: String| out.push(Finding::new(code, detail));
        if self.schema != MANIFEST_SCHEMA {
            bad(
                FindingCode::Malformed,
                "manifest schema is not the v1 manifest schema".into(),
            );
        }
        let candidate = &self.release_candidate;
        if candidate.version.is_empty()
            || candidate.version.len() > 32
            || !candidate
                .version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
            || !is_sha256_hex(&candidate.artifact_sha256)
            || candidate.binaries.is_empty()
            || candidate.binaries.len() > 8
            || candidate
                .binaries
                .iter()
                .any(|(name, digest)| !is_identifier(name) || !is_sha256_hex(digest))
        {
            bad(
                FindingCode::Malformed,
                "the release candidate binding is malformed".into(),
            );
        }
        if !is_sha256_hex(&self.topology.shape_sha256) || !is_sha256_hex(&self.catalog_sha256) {
            bad(
                FindingCode::Malformed,
                "a manifest digest is malformed".into(),
            );
        }
        if self.topology.kind != topology.kind {
            bad(
                FindingCode::Drift,
                "the manifest binds another topology kind".into(),
            );
        }
        if self.topology.shape_sha256 != topology.shape_sha256() {
            bad(
                FindingCode::DigestMismatch,
                "the topology shape digest differs from the manifest's".into(),
            );
        }
        if self.checkpoint_bound_seconds == 0
            || self.checkpoint_bound_seconds > MAX_CHECKPOINT_BOUND_SECONDS
        {
            bad(
                FindingCode::Malformed,
                "the final-checkpoint bound is outside its range".into(),
            );
        }
        if self.checker != crate::history::CHECKER {
            bad(
                FindingCode::Drift,
                "the manifest names another history checker".into(),
            );
        }
        let mut seen = BTreeSet::new();
        for policy in &self.profiles {
            if !seen.insert(policy.profile) {
                bad(
                    FindingCode::Malformed,
                    format!("profile {:?} is declared twice", policy.profile),
                );
            }
            let declared = topology
                .profile_slots(policy.profile)
                .into_iter()
                .map(|s| s.slot.as_str())
                .collect::<BTreeSet<_>>();
            let named = policy.slots().into_iter().collect::<BTreeSet<_>>();
            if named != declared {
                bad(
                    FindingCode::Drift,
                    format!(
                        "profile {:?}'s slots differ from the topology's",
                        policy.profile
                    ),
                );
            }
            let members = policy.voters.len() + policy.followers.len();
            if members > 16
                || policy.measured_minutes == 0
                || policy
                    .measured_seconds
                    .is_some_and(|s| s == 0 || self.kind != AttemptKind::ShakeDown)
                || policy.max_operation_gap_seconds == 0
                || policy.max_operation_gap_seconds > MAX_OPERATION_GAP_SECONDS
                || policy.min_commands_per_hour == 0
                || policy.min_commands_per_hour > MAX_OPERATIONS_PER_HOUR
                || policy.min_reads_per_hour == 0
                || policy.min_reads_per_hour > MAX_OPERATIONS_PER_HOUR
            {
                bad(
                    FindingCode::Malformed,
                    format!("profile {:?} is out of bounds", policy.profile),
                );
            }
            let quorum_ok = match policy.commit_acknowledgement {
                Acknowledgement::Local => policy.quorum_ack_followers == 0,
                Acknowledgement::Quorum => {
                    policy.quorum_ack_followers >= 1
                        && (policy.quorum_ack_followers as usize) < policy.slots().len()
                }
            };
            if !quorum_ok {
                bad(
                    FindingCode::Malformed,
                    format!(
                        "profile {:?}'s acknowledgement count does not fit its mode",
                        policy.profile
                    ),
                );
            }
        }
        let mut databases = BTreeSet::new();
        if self.databases.is_empty() || self.databases.len() > 16 {
            bad(
                FindingCode::Malformed,
                "the manifest binds no or too many databases".into(),
            );
        }
        for binding in &self.databases {
            if !is_identifier(&binding.database) || !databases.insert(binding.database.as_str()) {
                bad(
                    FindingCode::Malformed,
                    "a database binding is malformed or repeated".into(),
                );
            }
            if self.profile(binding.profile).is_none() {
                bad(
                    FindingCode::Drift,
                    format!(
                        "database {:.64} names an undeclared profile",
                        binding.database
                    ),
                );
            }
        }
        if self.phases.is_empty() || self.phases.len() > 16 {
            bad(
                FindingCode::Malformed,
                "the manifest declares no or too many phases".into(),
            );
        }
        let mut phases = BTreeSet::new();
        for budget in &self.phases {
            if !phases.insert(budget.phase) || budget.minutes == 0 || budget.machines == 0 {
                bad(
                    FindingCode::Malformed,
                    format!("phase {:?} is repeated or empty", budget.phase),
                );
            }
        }
        if let Some(history) = &self.history_phase
            && (history.operation_count == 0 || history.steps.is_empty())
        {
            bad(
                FindingCode::HistoryPhaseMissing,
                "the history phase has no operations or steps".into(),
            );
        }
        if self.ceiling_machine_minutes == 0 {
            bad(FindingCode::Malformed, "the ceiling is zero".into());
        }
        match self.kind {
            AttemptKind::Campaign => out.extend(self.campaign_findings()),
            AttemptKind::Calibration => {
                if self.ceiling_machine_minutes > CALIBRATION_CEILING_MINUTES {
                    out.push(Finding::new(
                        FindingCode::BudgetTableDiffers,
                        "the calibration ceiling exceeds six machine-hours",
                    ));
                }
            }
            AttemptKind::ShakeDown => {
                if self.topology.kind != TopologyKind::Local {
                    out.push(Finding::new(
                        FindingCode::TopologyDiffers,
                        "a shake-down runs on the local topology",
                    ));
                }
            }
        }
        out
    }

    /// ADR-0385 decisions 2 to 4 and ADR-0386 decision 2: the only policy,
    /// duration, history phase, and budget a campaign attempt may declare
    /// (END-013).
    fn campaign_findings(&self) -> Vec<Finding> {
        let mut out = Vec::new();
        let s = |slots: &[&str]| slots.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        let a = ProfilePolicy {
            profile: ProfileId::A,
            primary: "a1".into(),
            voters: s(&["a1", "a2", "a3"]),
            followers: s(&["a4", "a5"]),
            commit_profile: CommitProfile::Standard,
            commit_acknowledgement: Acknowledgement::Quorum,
            quorum_ack_followers: 1,
            auto_failover: true,
            control_plane: true,
            measured_minutes: 24 * 60,
            measured_seconds: None,
            max_operation_gap_seconds: 0,
            min_commands_per_hour: 0,
            min_reads_per_hour: 0,
        };
        let b = ProfilePolicy {
            profile: ProfileId::B,
            primary: "b1".into(),
            voters: Vec::new(),
            followers: s(&["b2"]),
            commit_profile: CommitProfile::Hardened,
            commit_acknowledgement: Acknowledgement::Local,
            quorum_ack_followers: 0,
            auto_failover: false,
            control_plane: false,
            measured_minutes: 3 * 60,
            measured_seconds: None,
            max_operation_gap_seconds: 0,
            min_commands_per_hour: 0,
            min_reads_per_hour: 0,
        };
        for expected in [a, b] {
            match self.profile(expected.profile) {
                None => out.push(Finding::new(
                    FindingCode::ProfileDiffers,
                    format!("profile {:?} is missing", expected.profile),
                )),
                Some(actual) => {
                    if actual.measured_minutes != expected.measured_minutes {
                        out.push(Finding::new(
                            FindingCode::DurationDiffers,
                            format!(
                                "profile {:?} declares {} measured minutes, not {}",
                                expected.profile,
                                actual.measured_minutes,
                                expected.measured_minutes
                            ),
                        ));
                    }
                    // The density floor is the manifest's own, inside its
                    // bounds; the rest of the policy is fixed.
                    let mut normalized = actual.clone();
                    normalized.measured_minutes = expected.measured_minutes;
                    normalized.max_operation_gap_seconds = 0;
                    normalized.min_commands_per_hour = 0;
                    normalized.min_reads_per_hour = 0;
                    if normalized != expected {
                        out.push(Finding::new(
                            FindingCode::ProfileDiffers,
                            format!(
                                "profile {:?}'s members or replication policy differ",
                                expected.profile
                            ),
                        ));
                    }
                }
            }
        }
        if self.profiles.len() != 2 {
            out.push(Finding::new(
                FindingCode::ProfileDiffers,
                "a campaign has exactly profiles A and B",
            ));
        }
        match &self.history_phase {
            Some(history) if history.steps == HISTORY_STEPS && history.operation_count > 0 => {}
            _ => out.push(Finding::new(
                FindingCode::HistoryPhaseMissing,
                "the campaign's fixed history phase is missing or reordered",
            )),
        }
        if self.phases != CAMPAIGN_PHASES {
            out.push(Finding::new(
                FindingCode::BudgetTableDiffers,
                "the phase budget is not ADR-0386's table",
            ));
        }
        if self.ceiling_machine_minutes != CAMPAIGN_CEILING_MINUTES {
            out.push(Finding::new(
                FindingCode::BudgetTableDiffers,
                "the ceiling is not 148 machine-hours",
            ));
        }
        out
    }
}
