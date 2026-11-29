//! The versioned receipt (ADR-0385 decision 18).
//!
//! A receipt binds the clean source revision, the lock, the candidate and
//! its binaries, the manifest, catalog, schedule, topology shape, provider
//! summary, action results, observations, and history by digest, the
//! checker's identity, the shake-down receipt covering quorum under
//! `hardened`, per-machine host validity, the phases, role changes, and
//! bounded summaries. A failed run keeps its first violated invariant and a
//! bounded history excerpt. The classification is the validator's alone;
//! the receipt records the one the validator derived when it was published.

use super::action::Coverage;
use super::budget::Phase;
use super::host::HostValidity;
use super::manifest::{AttemptKind, Candidate, HistoryStep};
use super::topology::ProfileId;
use super::validate::{Classification, PartialCause};
use super::{Finding, FindingCode, RECEIPT_SCHEMA, is_identifier, is_sha256_hex};
use crate::history::report::{Report, Violation, ViolationClass};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;

/// The most history files one receipt binds.
pub const MAX_HISTORY_FILES: usize = 256;

/// The most role changes a receipt records.
pub const MAX_ROLE_CHANGES: usize = 4096;
/// The most history lines a receipt quotes.
pub const MAX_EXCERPT_LINES: usize = 8;
/// The longest quoted history line.
pub const MAX_EXCERPT_LINE: usize = 1024;

/// The source tree the run was built from.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    /// The 40-hex revision.
    pub revision: String,
    /// Whether the tree was clean.
    pub clean: bool,
    /// SHA-256 of `Cargo.lock`.
    pub cargo_lock_sha256: String,
}

/// Every digest the receipt binds.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bindings {
    /// The manifest.
    pub manifest_sha256: String,
    /// The catalog.
    pub catalog_sha256: String,
    /// The schedule.
    pub schedule_sha256: String,
    /// The topology's shape.
    pub topology_shape_sha256: String,
    /// The slot-keyed provider summary.
    pub provider_summary_sha256: String,
    /// The action-result file.
    pub action_results_sha256: String,
    /// The node observation file.
    pub observations_sha256: String,
    /// Every history file, in order.
    pub history_sha256: String,
}

/// A role a slot holds.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// The writable primary.
    Primary,
    /// A voting follower.
    Voter,
    /// A non-voting follower.
    Learner,
    /// A follower outside a control plane.
    Follower,
    /// Stopped or killed, data kept.
    Down,
    /// Fenced.
    Fenced,
    /// Retired and emptied.
    Retired,
    /// Its machine was deleted.
    Deleted,
}

/// One role change.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RoleChange {
    /// The slot.
    pub slot: String,
    /// The new role.
    pub role: Role,
    /// When, Unix milliseconds.
    pub at_ms: u64,
}

/// One phase as it ran.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PhaseRecord {
    /// The phase.
    pub phase: Phase,
    /// When it started, Unix milliseconds.
    pub started_ms: u64,
    /// When it ended; absent if the attempt stopped inside it.
    pub ended_ms: Option<u64>,
}

/// One profile's measured duration.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Measured {
    /// The profile.
    pub profile: ProfileId,
    /// Seconds measured.
    pub seconds: u64,
}

/// The history phase as it ran.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryPhaseRecord {
    /// Operations recorded.
    pub operations: u64,
    /// Steps completed, in order.
    pub steps: Vec<HistoryStep>,
}

/// Why an attempt stopped early.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    /// The harness stopped.
    Harness,
    /// The infrastructure failed.
    Infrastructure,
    /// The capacity probe failed the rate rule.
    CapacityProbe,
    /// A phase deadline or the teardown point was reached.
    Deadline,
    /// The continuous oracle found a violation.
    OracleViolation,
}

/// An early stop.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Stop {
    /// Why.
    pub reason: StopReason,
    /// In which phase.
    pub phase: Phase,
    /// When, Unix milliseconds.
    pub at_ms: u64,
}

/// The history check's bounded summary.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistorySummary {
    /// The checker's identity.
    pub checker: String,
    /// Operation attempts recorded.
    pub operations: u64,
    /// Whether every invariant held.
    pub passed: bool,
    /// Violations per class.
    pub counts: BTreeMap<ViolationClass, u64>,
    /// The first violated invariant.
    pub first_violation: Option<Violation>,
    /// The first violation's records, quoted and bounded.
    pub excerpt: Vec<String>,
}

impl HistorySummary {
    /// The summary of a checker report.
    #[must_use]
    pub fn of(report: &Report) -> Self {
        Self {
            checker: report.checker.into(),
            operations: report.totals.write_attempts + report.totals.read_attempts,
            passed: report.passed(),
            counts: report.counts.clone(),
            first_violation: report.violations.first().cloned(),
            excerpt: report
                .counterexample
                .iter()
                .take(MAX_EXCERPT_LINES)
                .map(|line| {
                    let mut line = line.clone();
                    super::truncate(&mut line, MAX_EXCERPT_LINE);
                    line
                })
                .collect(),
        }
    }
}

/// A host record taken by a party other than the harness (the provider's
/// own record of each machine), bound by digest: what makes host validity
/// independent of the harness's self-report. WP-975 defines its source and
/// fills it; the validator requires it for a campaign and checks that it
/// names every machine with the boot identity the harness reported.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecordBinding {
    /// Lowercase hex SHA-256 of the independent record.
    pub record_sha256: String,
    /// Each machine's boot identity as the record states it.
    pub machines: Vec<HostRecordMachine>,
}

/// One machine of an independent host record.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecordMachine {
    /// The topology's machine identifier.
    pub machine: String,
    /// Lowercase hex SHA-256 of the machine's boot identity.
    pub boot_sha256: String,
}

/// The receipt.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    /// [`RECEIPT_SCHEMA`].
    pub schema: String,
    /// What the attempt was for.
    pub kind: AttemptKind,
    /// The ledger's attempt number.
    pub attempt: u32,
    /// The source tree.
    pub source: Source,
    /// The candidate.
    pub candidate: Candidate,
    /// Every bound digest.
    pub bindings: Bindings,
    /// The history checker's identity.
    pub checker: String,
    /// The shake-down receipt that covers quorum under `hardened`.
    pub shake_down_receipt_sha256: Option<String>,
    /// Each machine's host validity, from the harness's own counters.
    pub host_validity: Vec<HostValidity>,
    /// The independent host record a campaign must bind (WP-975 supplies
    /// it); `None` for a shake-down, and for every attempt until WP-975.
    pub host_record: Option<HostRecordBinding>,
    /// Each phase as it ran.
    pub phases: Vec<PhaseRecord>,
    /// Each role change.
    pub roles: Vec<RoleChange>,
    /// The history phase as it ran.
    pub history_phase: Option<HistoryPhaseRecord>,
    /// Each profile's measured duration.
    pub measured: Vec<Measured>,
    /// The history check.
    pub history: HistorySummary,
    /// Each catalog scenario's coverage.
    pub scenarios: Vec<Coverage>,
    /// The early stop, if any.
    pub stop: Option<Stop>,
    /// The validator's classification at publication.
    pub classification: Classification,
    /// For `partial`, its cause.
    pub partial_cause: Option<PartialCause>,
    /// The validator's findings at publication, bounded.
    pub findings: Vec<Finding>,
}

impl Receipt {
    /// Structural findings: schema, bounds, and digest shapes.
    #[must_use]
    pub fn findings(&self) -> Vec<Finding> {
        let b = &self.bindings;
        let digests = [
            &b.manifest_sha256,
            &b.catalog_sha256,
            &b.schedule_sha256,
            &b.topology_shape_sha256,
            &b.provider_summary_sha256,
            &b.action_results_sha256,
            &b.observations_sha256,
            &b.history_sha256,
            &self.source.cargo_lock_sha256,
        ];
        let revision_ok = self.source.revision.len() == 40
            && self
                .source
                .revision
                .bytes()
                .all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
        let ok = self.schema == RECEIPT_SCHEMA
            && self.attempt > 0
            && revision_ok
            && digests.iter().all(|d| is_sha256_hex(d))
            && self
                .shake_down_receipt_sha256
                .as_deref()
                .is_none_or(is_sha256_hex)
            && self.host_validity.len() <= super::topology::MAX_MACHINES
            && self.phases.len() <= 16
            && self.roles.len() <= MAX_ROLE_CHANGES
            && self.roles.iter().all(|r| is_identifier(&r.slot))
            && self.measured.len() <= 2
            && self.history.excerpt.len() <= MAX_EXCERPT_LINES
            && self
                .history
                .excerpt
                .iter()
                .all(|l| l.len() <= MAX_EXCERPT_LINE)
            && self.scenarios.len() <= super::catalog::MAX_SCENARIOS
            && self.findings.len() <= 64;
        if ok {
            Vec::new()
        } else {
            vec![Finding::new(
                FindingCode::Malformed,
                "the receipt is malformed or outside a bound",
            )]
        }
    }

    /// The record of `phase`.
    #[must_use]
    pub fn phase(&self, phase: Phase) -> Option<&PhaseRecord> {
        self.phases.iter().find(|p| p.phase == phase)
    }
}

/// The digest binding every history file, in order: SHA-256 over each
/// file's own lowercase hex SHA-256 and a newline.
///
/// # Errors
///
/// Fails if a file cannot be read.
pub fn history_sha256(files: &[PathBuf]) -> io::Result<String> {
    use sha2::{Digest as _, Sha256};
    if files.len() > MAX_HISTORY_FILES {
        return Err(super::invalid("too many history files"));
    }
    let mut outer = Sha256::new();
    for file in files {
        let mut inner = Sha256::new();
        let mut reader = fs::File::open(file)?;
        let mut buffer = vec![0_u8; 64 * 1024];
        loop {
            let read = io::Read::read(&mut reader, &mut buffer)?;
            if read == 0 {
                break;
            }
            inner.update(&buffer[..read]);
        }
        outer.update(crate::history::recorder::hex(&inner.finalize()).as_bytes());
        outer.update(b"\n");
    }
    Ok(crate::history::recorder::hex(&outer.finalize()))
}
