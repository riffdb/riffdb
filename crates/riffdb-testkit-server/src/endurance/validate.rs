//! The campaign validator: the only derivation of a receipt's
//! classification (ADR-0385 decisions 9, 17, and 18; ADR-0386 decisions 2
//! to 4 and 6).

use super::action::{ActionResult, Coverage, coverage};
use super::budget::{MINUTE_MS, deadline_ms};
use super::catalog::Catalog;
use super::ledger::Ledger;
use super::manifest::{AttemptKind, HISTORY_STEPS, Manifest};
use super::provider::{ProviderSummary, Provisioning};
use super::receipt::{HistorySummary, Receipt, StopReason, history_sha256};
use super::schedule::Schedule;
use super::topology::Topology;
use super::{Finding, FindingCode, Loaded};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::PathBuf;

/// The closed classes of ADR-0385 decision 17.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Classification {
    /// Every rule met.
    Qualifying,
    /// A local or calibration profile; never qualifies.
    ShakeDown,
    /// A scenario missing, unwitnessed, or skipped.
    Partial,
    /// An oracle violation, whatever the host validity.
    Failed,
    /// Host validity broken and no oracle violation.
    InvalidHost,
    /// A harness or infrastructure stop, or a failing capacity probe.
    Interrupted,
    /// A phase missed its deadline, or the ceiling or teardown rule broke.
    OverBudget,
}

/// Why a receipt is `partial`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PartialCause {
    /// Only scenarios whose prerequisite package is not closed; rerun when
    /// it lands, outside the shared limit.
    PrerequisiteOpen,
    /// Any other missing, unwitnessed, or skipped scenario; shared limit.
    Other,
}

/// The history files to check again, with their scratch directory.
#[derive(Clone, Debug)]
pub struct HistoryInput {
    /// Every history file, in the order the receipt bound them.
    pub files: Vec<PathBuf>,
    /// Where the complete check spills its sorts.
    pub scratch: PathBuf,
}

/// Everything the validator reads.
pub struct Inputs<'a> {
    /// The receipt as parsed.
    pub receipt: &'a Receipt,
    /// The receipt as raw JSON, for the redaction check.
    pub receipt_value: &'a Value,
    /// The manifest and its digest.
    pub manifest: &'a Loaded<Manifest>,
    /// The catalog and its digest.
    pub catalog: &'a Loaded<Catalog>,
    /// The schedule and its digest.
    pub schedule: &'a Loaded<Schedule>,
    /// The topology's shape.
    pub topology: &'a Topology,
    /// The evidence ledger.
    pub ledger: &'a Ledger,
    /// The provider summary and its digest.
    pub provider: &'a Loaded<ProviderSummary>,
    /// Every action result.
    pub action_results: &'a [ActionResult],
    /// The action-result file's digest.
    pub action_results_sha256: &'a str,
    /// Every node observation.
    pub observations: &'a [super::observation::Observation],
    /// The observation file's digest.
    pub observations_sha256: &'a str,
    /// Packages closed in `work_packages.yaml` at the receipt's revision.
    pub closed_packages: &'a BTreeSet<String>,
    /// The history to check again; without it the receipt's summary stands.
    pub history: Option<HistoryInput>,
}

/// The validator's result.
#[derive(Clone, Debug, Serialize)]
pub struct Verdict {
    /// The derived class; `None` when the receipt is rejected outright and
    /// cannot be classified (it never qualifies).
    pub class: Option<Classification>,
    /// For `partial`, its cause.
    pub partial_cause: Option<PartialCause>,
    /// The class the evidence supports before the receipt's own claim is
    /// compared; `None` when the evidence itself is rejected.
    pub derived: Option<(Classification, Option<PartialCause>)>,
    /// Every finding.
    pub findings: Vec<Finding>,
    /// The history summary the class rests on.
    pub history: Option<HistorySummary>,
    /// The derived scenario coverage.
    pub coverage: Vec<Coverage>,
}

impl Verdict {
    /// Whether the receipt qualifies.
    #[must_use]
    pub fn qualifying(&self) -> bool {
        self.class == Some(Classification::Qualifying)
    }
}

/// The most findings a verdict carries.
pub const MAX_FINDINGS: usize = 64;

fn push(out: &mut Vec<Finding>, code: FindingCode, detail: impl Into<String>) {
    out.push(Finding::new(code, detail));
}

/// Findings that reject the receipt outright: structure, bindings,
/// disclosure, drift, the ledger, the repeat rules, and the campaign's fixed
/// topology, durations, and history phase.
fn rejections(inputs: &Inputs<'_>) -> std::io::Result<Vec<Finding>> {
    let receipt = inputs.receipt;
    let manifest = &inputs.manifest.document;
    let topology = inputs.topology;
    let mut out = receipt.findings();
    out.extend(super::disclosure::scan(inputs.receipt_value));
    if let Ok(value) = serde_json::to_value(topology) {
        out.extend(super::disclosure::scan(&value));
    }
    out.extend(topology.structural_findings(false));
    out.extend(topology.placement_findings());
    out.extend(manifest.findings(topology));
    out.extend(inputs.catalog.document.findings());
    out.extend(inputs.schedule.document.findings(
        manifest,
        &inputs.manifest.sha256,
        &inputs.catalog.document,
        &inputs.catalog.sha256,
        topology,
    ));
    out.extend(inputs.ledger.findings());
    out.extend(inputs.provider.document.findings());
    if manifest.catalog_sha256 != inputs.catalog.sha256 {
        push(
            &mut out,
            FindingCode::DigestMismatch,
            "the manifest binds another catalog",
        );
    }
    if inputs.observations.len() > super::observation::MAX_OBSERVATIONS {
        push(&mut out, FindingCode::Malformed, "too many observations");
    }
    for observation in inputs.observations {
        out.extend(observation.findings());
        if inputs.topology.slot(&observation.slot).is_none() {
            push(
                &mut out,
                FindingCode::Malformed,
                "an observation names an undeclared slot",
            );
        }
        if out.len() > MAX_FINDINGS {
            break;
        }
    }
    action_findings(inputs, &mut out);
    binding_findings(inputs, &mut out)?;
    provider_findings(inputs, &mut out);
    // Registered in the ledger before the first machine was created.
    match inputs.ledger.entry(receipt.attempt) {
        None => push(
            &mut out,
            FindingCode::UnregisteredAttempt,
            format!("attempt {} is not in the ledger", receipt.attempt),
        ),
        Some(entry) => {
            let first = inputs.provider.document.first_created_ms();
            if entry.kind != receipt.kind
                || entry.candidate_sha256 != receipt.candidate.artifact_sha256
                || first.is_none_or(|first| entry.registered_ms >= first)
            {
                push(
                    &mut out,
                    FindingCode::UnregisteredAttempt,
                    format!(
                        "attempt {} was not registered for this candidate before its first machine",
                        receipt.attempt
                    ),
                );
            }
            out.extend(inputs.ledger.repeat_findings(receipt.attempt));
        }
    }
    if manifest.kind == AttemptKind::Campaign {
        out.extend(topology.campaign_findings());
        if receipt.shake_down_receipt_sha256.is_none() {
            push(
                &mut out,
                FindingCode::Malformed,
                "a campaign receipt binds no shake-down receipt",
            );
        }
        let ran = receipt.history_phase.as_ref().is_some_and(|ran| {
            ran.steps == HISTORY_STEPS
                && manifest
                    .history_phase
                    .as_ref()
                    .is_some_and(|declared| ran.operations >= declared.operation_count)
        });
        if !ran {
            push(
                &mut out,
                FindingCode::HistoryPhaseMissing,
                "the run did not complete the manifest's history phase",
            );
        }
    }
    Ok(out)
}

/// Every action result is one scheduled action, as scheduled, once.
fn action_findings(inputs: &Inputs<'_>, out: &mut Vec<Finding>) {
    let scheduled = inputs
        .schedule
        .document
        .actions
        .iter()
        .map(|a| (a.id.as_str(), a))
        .collect::<std::collections::BTreeMap<_, _>>();
    if inputs.action_results.len() > super::action::MAX_RESULTS {
        push(out, FindingCode::Malformed, "too many action results");
    }
    let mut seen = BTreeSet::new();
    for result in inputs.action_results {
        out.extend(result.findings());
        match scheduled.get(result.action.as_str()) {
            None => push(
                out,
                FindingCode::Drift,
                format!(
                    "action result {:.64} names no scheduled action",
                    result.action
                ),
            ),
            Some(action) => {
                let links = action.action.links();
                if result.scenario != action.scenario
                    || result.kind != action.action.kind()
                    || result.slot.as_deref() != action.action.slot()
                    || result
                        .links
                        .iter()
                        .map(String::as_str)
                        .ne(links.iter().copied())
                {
                    push(
                        out,
                        FindingCode::Drift,
                        format!(
                            "action result {:.64} differs from its scheduled action",
                            result.action
                        ),
                    );
                }
            }
        }
        if !seen.insert(result.action.as_str()) {
            push(
                out,
                FindingCode::Malformed,
                format!("action result {:.64} is repeated", result.action),
            );
        }
    }
}

/// Every digest the receipt binds is the document's, and the receipt's
/// candidate, kind, checker, and roles are the manifest's and topology's.
fn binding_findings(inputs: &Inputs<'_>, out: &mut Vec<Finding>) -> std::io::Result<()> {
    let receipt = inputs.receipt;
    let manifest = &inputs.manifest.document;
    let b = &receipt.bindings;
    let shape = inputs.topology.shape_sha256();
    for (bound, actual, what) in [
        (
            &b.manifest_sha256,
            inputs.manifest.sha256.as_str(),
            "manifest",
        ),
        (&b.catalog_sha256, inputs.catalog.sha256.as_str(), "catalog"),
        (
            &b.schedule_sha256,
            inputs.schedule.sha256.as_str(),
            "schedule",
        ),
        (&b.topology_shape_sha256, shape.as_str(), "topology shape"),
        (
            &b.provider_summary_sha256,
            inputs.provider.sha256.as_str(),
            "provider summary",
        ),
        (
            &b.action_results_sha256,
            inputs.action_results_sha256,
            "action results",
        ),
        (
            &b.observations_sha256,
            inputs.observations_sha256,
            "observations",
        ),
    ] {
        if bound != actual {
            push(
                out,
                FindingCode::DigestMismatch,
                format!("the {what} differs from the one the receipt binds"),
            );
        }
    }
    if let Some(history) = &inputs.history
        && history_sha256(&history.files)? != b.history_sha256
    {
        push(
            out,
            FindingCode::DigestMismatch,
            "the history differs from the one the receipt binds",
        );
    }
    if receipt.candidate != manifest.release_candidate
        || receipt.kind != manifest.kind
        || receipt.checker != crate::history::CHECKER
        || receipt.history.checker != crate::history::CHECKER
    {
        push(
            out,
            FindingCode::Drift,
            "the receipt's candidate, kind, or checker is not the manifest's",
        );
    }
    if !receipt.source.clean && manifest.kind != AttemptKind::ShakeDown {
        push(out, FindingCode::Drift, "the source tree was not clean");
    }
    for role in &receipt.roles {
        if inputs.topology.slot(&role.slot).is_none() {
            push(
                out,
                FindingCode::Malformed,
                format!("a role change names an undeclared slot {:.64}", role.slot),
            );
        }
    }
    Ok(())
}

/// The provider records cover exactly the topology's machines, as shaped.
fn provider_findings(inputs: &Inputs<'_>, out: &mut Vec<Finding>) {
    let provider = &inputs.provider.document;
    for machine in &provider.machines {
        match inputs.topology.machine(&machine.machine) {
            None => push(
                out,
                FindingCode::Malformed,
                format!(
                    "the provider records an undeclared machine {:.64}",
                    machine.machine
                ),
            ),
            Some(declared) if declared.shape != machine.shape || declared.role != machine.role => {
                push(
                    out,
                    FindingCode::TopologyDiffers,
                    format!(
                        "the provider shaped machine {:.64} differently",
                        machine.machine
                    ),
                );
            }
            Some(_) => {}
        }
    }
    for machine in &inputs.topology.machines {
        if !provider
            .machines
            .iter()
            .any(|m| m.machine == machine.machine)
        {
            push(
                out,
                FindingCode::Malformed,
                format!("machine {:.64} has no provider record", machine.machine),
            );
        }
    }
}

/// The findings of each class, in decision 17's precedence order.
#[derive(Default)]
struct Classes {
    failed: Vec<Finding>,
    over_budget: Vec<Finding>,
    interrupted: Vec<Finding>,
    invalid_host: Vec<Finding>,
    partial_other: Vec<Finding>,
    partial_open: Vec<Finding>,
}

impl Classes {
    fn derive(&self, kind: AttemptKind) -> (Classification, Option<PartialCause>) {
        if !self.failed.is_empty() {
            (Classification::Failed, None)
        } else if !self.over_budget.is_empty() {
            (Classification::OverBudget, None)
        } else if !self.interrupted.is_empty() {
            (Classification::Interrupted, None)
        } else if !self.invalid_host.is_empty() {
            (Classification::InvalidHost, None)
        } else if !self.partial_other.is_empty() {
            (Classification::Partial, Some(PartialCause::Other))
        } else if !self.partial_open.is_empty() {
            (
                Classification::Partial,
                Some(PartialCause::PrerequisiteOpen),
            )
        } else if kind == AttemptKind::Campaign {
            (Classification::Qualifying, None)
        } else {
            (Classification::ShakeDown, None)
        }
    }

    fn into_findings(self) -> Vec<Finding> {
        let mut all = [
            self.failed,
            self.over_budget,
            self.interrupted,
            self.invalid_host,
            self.partial_other,
            self.partial_open,
        ]
        .concat();
        all.truncate(MAX_FINDINGS);
        all
    }
}

fn budget_classes(inputs: &Inputs<'_>, classes: &mut Classes) {
    let receipt = inputs.receipt;
    let manifest = &inputs.manifest.document;
    let provider = &inputs.provider.document;
    let undeleted = provider
        .machines
        .iter()
        .filter(|m| m.deleted_ms.is_none())
        .count();
    if undeleted > 0 {
        push(
            &mut classes.over_budget,
            FindingCode::MachineNotDeleted,
            format!("{undeleted} created machines have no deletion record"),
        );
    }
    let latest = provider
        .machines
        .iter()
        .flat_map(|m| [Some(m.created_ms), m.deleted_ms])
        .flatten()
        .max()
        .unwrap_or(0);
    let used = provider.machine_minutes(latest);
    if used > manifest.ceiling_machine_minutes {
        push(
            &mut classes.over_budget,
            FindingCode::MachineHoursExceeded,
            format!(
                "provider-recorded {used} machine-minutes exceed the ceiling of {}",
                manifest.ceiling_machine_minutes
            ),
        );
    }
    let attempt_start = provider.first_created_ms().unwrap_or(0);
    for budget in &manifest.phases {
        match receipt.phase(budget.phase) {
            Some(record) => {
                let deadline = deadline_ms(budget, attempt_start, record.started_ms);
                let ended = record
                    .ended_ms
                    .or(receipt.stop.map(|s| s.at_ms))
                    .unwrap_or(u64::MAX);
                if ended > deadline || record.started_ms < attempt_start {
                    push(
                        &mut classes.over_budget,
                        FindingCode::PhaseDeadlineMissed,
                        format!("phase {:?} ended past its deadline", budget.phase),
                    );
                }
            }
            None if receipt.stop.is_none() => push(
                &mut classes.interrupted,
                FindingCode::Interrupted,
                format!("phase {:?} never ran and no stop is recorded", budget.phase),
            ),
            None => {}
        }
    }
    for record in &receipt.phases {
        if manifest.phase(record.phase).is_none() {
            push(
                &mut classes.interrupted,
                FindingCode::Interrupted,
                format!("phase {:?} is not the manifest's", record.phase),
            );
        }
    }
    for policy in &manifest.profiles {
        let measured = receipt
            .measured
            .iter()
            .find(|m| m.profile == policy.profile)
            .map_or(0, |m| m.seconds);
        if measured < u64::from(policy.measured_minutes) * (MINUTE_MS / 1000) {
            push(
                &mut classes.interrupted,
                FindingCode::Interrupted,
                format!(
                    "profile {:?} measured {measured} seconds of {} minutes",
                    policy.profile, policy.measured_minutes
                ),
            );
        }
    }
}

fn host_classes(inputs: &Inputs<'_>, classes: &mut Classes) {
    let receipt = inputs.receipt;
    for machine in &inputs.topology.machines {
        match receipt
            .host_validity
            .iter()
            .find(|h| h.machine == machine.machine)
        {
            None => push(
                &mut classes.invalid_host,
                FindingCode::HostInvalid,
                format!("machine {:.64} has no host validity", machine.machine),
            ),
            Some(record) => classes.invalid_host.extend(record.finding()),
        }
    }
    if inputs.manifest.document.kind != AttemptKind::ShakeDown {
        for machine in &inputs.provider.document.machines {
            if machine.provisioning != Provisioning::Standard {
                push(
                    &mut classes.invalid_host,
                    FindingCode::Preemptible,
                    format!("machine {:.64} is not standard capacity", machine.machine),
                );
            }
        }
    }
}

fn scenario_classes(inputs: &Inputs<'_>, coverage: &[Coverage], classes: &mut Classes) {
    for scenario in &inputs.catalog.document.scenarios {
        let open = scenario
            .prerequisites
            .iter()
            .filter(|p| !inputs.closed_packages.contains(*p))
            .count();
        let Some(cover) = coverage.iter().find(|c| c.id == scenario.id) else {
            continue;
        };
        let skipped = cover.skipped_other + cover.skipped_prerequisite;
        if open > 0 {
            push(
                &mut classes.partial_open,
                FindingCode::PrerequisiteOpen,
                format!("scenario {:.16} has {open} open prerequisites", scenario.id),
            );
        } else if cover.runs == 0 && skipped == 0 {
            push(
                &mut classes.partial_other,
                FindingCode::ScenarioMissing,
                format!("scenario {:.16} is absent from the run", scenario.id),
            );
        } else if skipped > 0 || cover.runs == 0 {
            push(
                &mut classes.partial_other,
                FindingCode::ScenarioSkipped,
                format!("scenario {:.16} was skipped or failed", scenario.id),
            );
        } else if cover.witnessed < cover.runs {
            push(
                &mut classes.partial_other,
                FindingCode::ScenarioUnwitnessed,
                format!("scenario {:.16} ran without its witness", scenario.id),
            );
        }
    }
}

/// Derives a receipt's classification.
///
/// A receipt with any rejection finding has no class and never qualifies.
/// Otherwise the class follows ADR-0385 decision 17's precedence: `failed`
/// (any oracle violation, whatever the host validity), `over_budget`,
/// `interrupted`, `invalid_host`, `partial` (any other cause before an open
/// prerequisite), `shake_down` for a local or calibration attempt, and
/// `qualifying`. The receipt's claimed class and summaries must equal the
/// derivation.
///
/// # Errors
///
/// Fails only if the history files cannot be read.
pub fn validate(inputs: &Inputs<'_>) -> std::io::Result<Verdict> {
    let receipt = inputs.receipt;
    let manifest = &inputs.manifest.document;
    let mut rejected = rejections(inputs)?;
    let coverage = coverage(&inputs.catalog.document, inputs.action_results);
    // The database-to-profile binding is the frozen manifest's, never the
    // history's (ADR-0385 decision 19).
    let history = match &inputs.history {
        Some(history) if rejected.is_empty() => {
            Some(HistorySummary::of(&crate::history::check_complete(
                &history.files,
                &history.scratch,
                &manifest.checker_config(),
            )?))
        }
        Some(_) => None,
        None => Some(receipt.history.clone()),
    };
    if history.as_ref().is_some_and(|s| s != &receipt.history) {
        push(
            &mut rejected,
            FindingCode::ClaimDisagrees,
            "the receipt's history summary is not the checker's",
        );
    }
    if coverage != receipt.scenarios {
        push(
            &mut rejected,
            FindingCode::ClaimDisagrees,
            "the receipt's scenario coverage is not the action results'",
        );
    }
    if !rejected.is_empty() {
        rejected.truncate(MAX_FINDINGS);
        return Ok(Verdict {
            class: None,
            partial_cause: None,
            derived: None,
            findings: rejected,
            history,
            coverage,
        });
    }
    let summary = history.unwrap_or_else(|| receipt.history.clone());
    let mut classes = Classes::default();
    if !summary.passed || summary.first_violation.is_some() {
        push(
            &mut classes.failed,
            FindingCode::OracleViolation,
            "the history oracle found a violation",
        );
    }
    if let Some(stop) = &receipt.stop {
        match stop.reason {
            StopReason::OracleViolation => push(
                &mut classes.failed,
                FindingCode::OracleViolation,
                "the continuous oracle stopped the attempt",
            ),
            StopReason::Deadline => push(
                &mut classes.over_budget,
                FindingCode::PhaseDeadlineMissed,
                format!("phase {:?} reached its deadline", stop.phase),
            ),
            StopReason::Harness | StopReason::Infrastructure | StopReason::CapacityProbe => push(
                &mut classes.interrupted,
                FindingCode::Interrupted,
                format!(
                    "the attempt stopped in phase {:?}: {:?}",
                    stop.phase, stop.reason
                ),
            ),
        }
    }
    budget_classes(inputs, &mut classes);
    host_classes(inputs, &mut classes);
    scenario_classes(inputs, &coverage, &mut classes);
    let (class, partial_cause) = classes.derive(manifest.kind);
    let findings = classes.into_findings();
    if receipt.classification != class || receipt.partial_cause != partial_cause {
        let mut rejected = vec![Finding::new(
            FindingCode::ClaimDisagrees,
            format!(
                "the receipt claims {:?}, the validator derives {class:?}",
                receipt.classification
            ),
        )];
        rejected.extend(findings);
        rejected.truncate(MAX_FINDINGS);
        return Ok(Verdict {
            class: None,
            partial_cause: None,
            derived: Some((class, partial_cause)),
            findings: rejected,
            history: Some(summary),
            coverage,
        });
    }
    Ok(Verdict {
        class: Some(class),
        partial_cause,
        derived: Some((class, partial_cause)),
        findings,
        history: Some(summary),
        coverage,
    })
}
