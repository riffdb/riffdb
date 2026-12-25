//! The campaign validator: the only derivation of a receipt's
//! classification (ADR-0385 decisions 9, 17, and 18; ADR-0386 decisions 2
//! to 4 and 6).

use super::action::{ActionResult, Coverage, coverage};
use super::budget::deadline_ms;
use super::catalog::Catalog;
use super::evidence::{HistoryFacts, OperationClass};
use super::ledger::Ledger;
use super::manifest::{AttemptKind, Manifest};
use super::provider::{ProviderSummary, Provisioning};
use super::receipt::{HistorySummary, Receipt, StopReason, history_sha256};
use super::schedule::Schedule;
use super::topology::Topology;
use super::{Finding, FindingCode, Loaded};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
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
    /// The history, always checked again: no summary the receipt carries
    /// stands without it.
    pub history: HistoryInput,
    /// The shake-down receipt a campaign binds, resolved and validated.
    pub shake_down: Option<ShakeDownEvidence>,
}

/// A resolved shake-down receipt.
#[derive(Clone, Debug)]
pub struct ShakeDownEvidence {
    /// SHA-256 of its receipt file.
    pub receipt_sha256: String,
    /// The class its own validation derived (`None` if rejected).
    pub class: Option<Classification>,
    /// The candidate's artifact digest it ran.
    pub artifact_sha256: String,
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
fn rejections(inputs: &Inputs<'_>, facts: &HistoryFacts) -> std::io::Result<Vec<Finding>> {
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
    if let Some(entry) = inputs.ledger.entry(receipt.attempt) {
        let frozen = &entry.frozen;
        if frozen.manifest_sha256 != inputs.manifest.sha256
            || frozen.catalog_sha256 != inputs.catalog.sha256
            || frozen.schedule_sha256 != inputs.schedule.sha256
        {
            push(
                &mut out,
                FindingCode::DigestMismatch,
                "a document differs from the one the attempt froze at registration",
            );
        }
    }
    if !receipt.source.clean {
        push(
            &mut out,
            FindingCode::Drift,
            "the source tree was not clean",
        );
    }
    let derived_phase = match facts.history_phase(manifest) {
        Ok(phase) => phase,
        Err(_) => {
            push(
                &mut out,
                FindingCode::Malformed,
                "the history records a step the manifest cannot name",
            );
            None
        }
    };
    if derived_phase != receipt.history_phase {
        push(
            &mut out,
            FindingCode::ClaimDisagrees,
            "the receipt's history phase is not the history's",
        );
    }
    if facts.measured(manifest) != receipt.measured {
        push(
            &mut out,
            FindingCode::ClaimDisagrees,
            "the receipt's measured durations are not the history's",
        );
    }
    let bound_ns = u64::from(manifest.checkpoint_bound_seconds) * 1_000_000_000;
    for binding in &manifest.databases {
        // An attempt that ran to its end shows operations and a final
        // checkpoint for every database it declares; a stopped one is
        // classified by its stop.
        let complete = facts
            .databases
            .get(&binding.database)
            .is_some_and(|f| f.operations > 0 && f.final_bound_ns.is_some());
        if !complete && receipt.stop.is_none() {
            push(
                &mut out,
                FindingCode::EvidenceDisagrees,
                format!(
                    "database {:.64} has no operations or no final checkpoint in the history",
                    binding.database
                ),
            );
        }
        if let Some(bound) = facts
            .databases
            .get(&binding.database)
            .and_then(|f| f.final_bound_ns)
            && bound != bound_ns
        {
            push(
                &mut out,
                FindingCode::Drift,
                format!(
                    "database {:.64}'s final checkpoint declares another bound than the manifest",
                    binding.database
                ),
            );
        }
    }
    if let Some(declared) = &manifest.history_phase {
        let ran = derived_phase.as_ref().is_some_and(|ran| {
            ran.steps == declared.steps && ran.operations >= declared.operation_count
        });
        if !ran {
            push(
                &mut out,
                FindingCode::HistoryPhaseMissing,
                "the history does not show the manifest's history phase, in order and in full",
            );
        }
    }
    if manifest.kind == AttemptKind::Campaign {
        out.extend(topology.campaign_findings());
        if manifest.history_phase.is_none() {
            push(
                &mut out,
                FindingCode::HistoryPhaseMissing,
                "a campaign's manifest declares no history phase",
            );
        }
        let resolved = inputs.shake_down.as_ref().is_some_and(|s| {
            receipt.shake_down_receipt_sha256.as_deref() == Some(s.receipt_sha256.as_str())
                && s.class == Some(Classification::ShakeDown)
                && s.artifact_sha256 == receipt.candidate.artifact_sha256
        });
        if !resolved {
            push(
                &mut out,
                FindingCode::ShakeDownMissing,
                "the campaign's shake-down receipt does not resolve to a validated shake-down of this candidate",
            );
        }
    }
    evidence_findings(inputs, facts, &mut out);
    fault_time_findings(inputs, facts, &mut out);
    if facts.gaps_overflowed {
        push(
            &mut out,
            FindingCode::Malformed,
            "the history holds more long operation gaps than the validator bounds",
        );
    }
    Ok(out)
}

/// How far a history time placed on the wall clock may lie outside the
/// action window it must fall in: the anchor's pairing error and the action
/// result's millisecond rounding, with room to spare.
pub const FAULT_TIME_TOLERANCE_MS: u64 = 1_000;
/// How far two history files' clock anchors may disagree.
pub const ANCHOR_AGREEMENT_NS: i128 = 1_000_000_000;

/// The history's clock anchors agree and lie inside the attempt, and each
/// history fault's injection lies inside its injecting action's window and
/// its recovery inside a healing action's window, on the wall clock.
fn fault_time_findings(inputs: &Inputs<'_>, facts: &HistoryFacts, out: &mut Vec<Finding>) {
    let mut bad = |detail: String| out.push(Finding::new(FindingCode::FaultTimeDisagrees, detail));
    let Some(anchor) = facts.anchors.first().copied() else {
        bad("the history carries no clock anchor".into());
        return;
    };
    if facts.anchors.len() != inputs.history.files.len()
        || facts
            .anchors
            .iter()
            .any(|a| (a.offset_ns() - anchor.offset_ns()).abs() > ANCHOR_AGREEMENT_NS)
    {
        bad("the history files' clock anchors disagree".into());
    }
    let registered = inputs
        .ledger
        .entry(inputs.receipt.attempt)
        .map_or(0, |e| e.registered_ms);
    let provider = &inputs.provider.document;
    let last = provider
        .machines
        .iter()
        .flat_map(|m| [Some(m.created_ms), m.deleted_ms])
        .flatten()
        .max()
        .unwrap_or(u64::MAX);
    let at = anchor.unix_ns / 1_000_000;
    if at.saturating_add(FAULT_TIME_TOLERANCE_MS) < registered
        || at > last.saturating_add(FAULT_TIME_TOLERANCE_MS)
    {
        bad("the history's clock anchor lies outside the attempt".into());
    }
    let inside = |ns: u64, result: &ActionResult| {
        anchor.unix_ms(ns).is_some_and(|ms| {
            result.started_ms.saturating_sub(FAULT_TIME_TOLERANCE_MS) <= ms
                && ms <= result.finished_ms.saturating_add(FAULT_TIME_TOLERANCE_MS)
        })
    };
    let schedule = &inputs.schedule.document;
    let scheduled = |id: &str| schedule.actions.iter().find(|a| a.id == id);
    // Replay the action results in time order. An injection opens its fault
    // on its targets; each later healing action of a target closes that
    // target's part of the one fault holding it (each target is held by at
    // most one open fault, so a heal is attributed to exactly one), and the
    // fault closes at the first action that heals its last target. A
    // recorded recovery must lie inside that action's window: never a later
    // heal of the same target, nor before the injection.
    let mut ordered = inputs.action_results.iter().collect::<Vec<_>>();
    ordered.sort_by_key(|r| (r.started_ms, r.finished_ms));
    struct Open<'a> {
        id: &'a str,
        action: &'a super::schedule::Action,
        remaining: BTreeSet<&'a str>,
        recovered_ns: Option<u64>,
    }
    let mut open: Vec<Open<'_>> = Vec::new();
    let mut held = BTreeMap::<&str, &str>::new();
    for result in ordered {
        let Some(action) = scheduled(&result.action) else {
            continue;
        };
        if action.action.self_heals_fault()
            && let Some((id, fault)) = facts.faults.get_key_value(result.action.as_str())
        {
            if fault.injected != 1 || fault.recovered != 1 {
                bad(format!(
                    "self-healing fault {id:.64} must be injected and recovered once"
                ));
                continue;
            }
            if !fault.injected_ns.is_some_and(|ns| inside(ns, result)) {
                bad(format!(
                    "fault {id:.64}'s injection lies outside its action's window"
                ));
            }
            if !fault.recovered_ns.is_some_and(|ns| inside(ns, result)) {
                bad(format!(
                    "fault {id:.64}'s recovery lies outside its action's window"
                ));
            }
        }
        if action.action.injects()
            && let Some((id, fault)) = facts.faults.get_key_value(result.action.as_str())
        {
            if fault.injected != 1 || fault.recovered > 1 {
                bad(format!(
                    "fault {id:.64} is recorded other than once, or recovers twice"
                ));
                continue;
            }
            if !fault.injected_ns.is_some_and(|ns| inside(ns, result)) {
                bad(format!(
                    "fault {id:.64}'s injection lies outside its action's window"
                ));
            }
            let targets = action.action.fault_targets();
            for target in &targets {
                if let Some(other) = held.insert(target, id) {
                    bad(format!(
                        "fault {id:.64} is injected on {target:.64} while fault {other:.64} holds it open"
                    ));
                }
            }
            open.push(Open {
                id,
                action: &action.action,
                remaining: targets.into_iter().collect(),
                recovered_ns: fault.recovered_ns,
            });
        }
        if result.outcome != super::action::Outcome::Ok {
            continue;
        }
        let mut closed = Vec::new();
        for (index, fault) in open.iter_mut().enumerate() {
            let healed = action.action.healed_targets(fault.action);
            let mut touched = false;
            for target in healed {
                if fault.remaining.remove(target) {
                    touched = true;
                    if held.get(target) == Some(&fault.id) {
                        held.remove(target);
                    }
                }
            }
            if touched && fault.remaining.is_empty() {
                closed.push(index);
                if let Some(ns) = fault.recovered_ns
                    && !inside(ns, result)
                {
                    bad(format!(
                        "fault {:.64}'s recovery lies outside the window of {:.64}, the first action to heal it",
                        fault.id, result.action
                    ));
                }
            }
        }
        for index in closed.into_iter().rev() {
            open.remove(index);
        }
    }
    for fault in open {
        if fault.recovered_ns.is_some() {
            bad(format!(
                "fault {:.64} records a recovery that no healing action explains",
                fault.id
            ));
        }
    }
}

/// The window of `phase` as the receipt records it, closed by its end, the
/// stop, or nothing.
fn phase_window(receipt: &Receipt, phase: super::budget::Phase) -> Option<(u64, u64)> {
    let record = receipt.phase(phase)?;
    let end = record
        .ended_ms
        .or(receipt.stop.map(|s| s.at_ms))
        .unwrap_or(u64::MAX);
    Some((record.started_ms, end))
}

/// The receipt's phases, stop, roles, action results, witnesses, and the
/// history's faults must agree with each other and with the provider
/// records.
#[allow(clippy::too_many_lines, reason = "one rule per receipt record kind")]
fn evidence_findings(inputs: &Inputs<'_>, facts: &HistoryFacts, out: &mut Vec<Finding>) {
    use super::receipt::Role;
    use super::schedule::Action;
    let receipt = inputs.receipt;
    let manifest = &inputs.manifest.document;
    let provider = &inputs.provider.document;
    let first_created = provider.first_created_ms().unwrap_or(u64::MAX);
    let mut previous_start = 0;
    for budget in &manifest.phases {
        if let Some(record) = receipt.phase(budget.phase) {
            if record.started_ms < first_created
                || record.started_ms < previous_start
                || record.ended_ms.is_some_and(|e| e < record.started_ms)
            {
                push(
                    out,
                    FindingCode::EvidenceDisagrees,
                    format!(
                        "phase {:?} does not start inside the provider-recorded attempt, in order",
                        budget.phase
                    ),
                );
            }
            previous_start = record.started_ms;
        }
    }
    if let Some(stop) = &receipt.stop {
        let inside = receipt.phase(stop.phase).is_some_and(|p| {
            p.started_ms <= stop.at_ms && p.ended_ms.is_none_or(|e| stop.at_ms <= e)
        });
        if !inside {
            push(
                out,
                FindingCode::EvidenceDisagrees,
                format!("the stop does not lie inside phase {:?}", stop.phase),
            );
        }
    }
    // Every scheduled action that should have run has a result.
    let by_action = inputs
        .action_results
        .iter()
        .map(|r| (r.action.as_str(), r))
        .collect::<std::collections::BTreeMap<_, _>>();
    for scheduled in &inputs.schedule.document.actions {
        if by_action.contains_key(scheduled.id.as_str()) {
            continue;
        }
        let due = receipt.phase(scheduled.phase).map(|p| {
            p.started_ms
                .saturating_add(u64::from(scheduled.at_second) * 1000)
        });
        let excused = receipt
            .stop
            .is_some_and(|stop| due.is_none_or(|due| due >= stop.at_ms));
        if !excused {
            push(
                out,
                FindingCode::ActionMissing,
                format!("scheduled action {:.64} has no result", scheduled.id),
            );
        }
    }
    // Witnesses: inside their action's window and phase, and never reused.
    let mut digests = BTreeSet::new();
    let mut witnesses = BTreeSet::new();
    for result in inputs.action_results {
        let phase = inputs
            .schedule
            .document
            .actions
            .iter()
            .find(|a| a.id == result.action)
            .map(|a| a.phase);
        let inside_phase = phase
            .and_then(|p| phase_window(receipt, p))
            .is_some_and(|(start, end)| start <= result.started_ms && result.finished_ms <= end);
        let witness_ok = result.witness.as_ref().is_none_or(|w| {
            result.started_ms <= w.observed_ms
                && w.observed_ms <= result.finished_ms
                && witnesses.insert((w.observation.as_str(), w.observed_ms))
        });
        if !inside_phase || !witness_ok || !digests.insert(result.evidence_sha256.as_str()) {
            push(
                out,
                FindingCode::WitnessInvalid,
                format!(
                    "action result {:.64} lies outside its window or phase, or reuses a witness or evidence digest",
                    result.action
                ),
            );
        }
    }
    // Faults: every history fault is an injecting action that ran, and every
    // injecting action that ran has its history fault.
    let injected =
        inputs
            .action_results
            .iter()
            .filter(|r| r.outcome == super::action::Outcome::Ok)
            .filter(|r| {
                inputs.schedule.document.actions.iter().any(|a| {
                    a.id == r.action && (a.action.injects() || a.action.self_heals_fault())
                })
            })
            .map(|r| r.action.as_str())
            .collect::<BTreeSet<_>>();
    let recorded = facts
        .faults
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if injected != recorded {
        push(
            out,
            FindingCode::EvidenceDisagrees,
            "the history's faults are not the injecting actions that ran",
        );
    }
    // Roles: every slot takes its manifest role, and every kill and restart
    // that ran changes its slot's role inside the action's window.
    for policy in &manifest.profiles {
        for slot in policy.slots() {
            let expected = if slot == policy.primary {
                Role::Primary
            } else if policy.voters.iter().any(|v| v == slot) {
                Role::Voter
            } else if policy.control_plane {
                Role::Learner
            } else {
                Role::Follower
            };
            let first = receipt.roles.iter().find(|r| r.slot == slot);
            if first.is_none_or(|r| r.role != expected) {
                push(
                    out,
                    FindingCode::EvidenceDisagrees,
                    format!("slot {slot:.64} never took its manifest role"),
                );
            }
        }
    }
    for result in inputs.action_results {
        if result.outcome != super::action::Outcome::Ok {
            continue;
        }
        let Some(scheduled) = inputs
            .schedule
            .document
            .actions
            .iter()
            .find(|a| a.id == result.action)
        else {
            continue;
        };
        let wanted: Option<(&str, bool)> = match &scheduled.action {
            Action::Kill { slot } => Some((slot.as_str(), true)),
            Action::Restart { slot } => Some((slot.as_str(), false)),
            _ => None,
        };
        if let Some((slot, down)) = wanted {
            let changed = receipt.roles.iter().any(|r| {
                r.slot == slot
                    && (r.role == Role::Down) == down
                    && result.started_ms <= r.at_ms
                    && r.at_ms <= result.finished_ms
            });
            if !changed {
                push(
                    out,
                    FindingCode::EvidenceDisagrees,
                    format!(
                        "action {:.64} ran without its slot's role change",
                        result.action
                    ),
                );
            }
        }
    }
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
    if history_sha256(&inputs.history.files)? != b.history_sha256 {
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

fn budget_classes(inputs: &Inputs<'_>, facts: &HistoryFacts, classes: &mut Classes) {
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
    // The workload ran throughout: for each class of `ok` operation
    // (commands and reads, separately), no database of a profile went longer
    // than its gap bound without one returning, outside a fault window and
    // its grace, and the measured window holds the profile's floor for the
    // class in every full hour and as a whole. Failed, unknown, and other
    // operations are not progress.
    let grace_ns = manifest.checker_config().retry_grace_ns;
    for binding in &manifest.databases {
        let Some(policy) = manifest.profile(binding.profile) else {
            continue;
        };
        for (class, name, floor) in [
            (
                OperationClass::Command,
                "command",
                policy.min_commands_per_hour,
            ),
            (OperationClass::Read, "read", policy.min_reads_per_hour),
        ] {
            let gap_ns = facts.longest_unexcused_gap_ns(&binding.database, class, grace_ns);
            if gap_ns > u64::from(policy.max_operation_gap_seconds) * 1_000_000_000 {
                push(
                    &mut classes.interrupted,
                    FindingCode::WorkloadSparse,
                    format!(
                        "database {:.64} went {} seconds without an ok {name} outside a fault window",
                        binding.database,
                        gap_ns / 1_000_000_000
                    ),
                );
            }
            if let Some(database) = facts.databases.get(&binding.database) {
                let density = database.density(class);
                let floor = u64::from(floor);
                let sparse_hour = density.hourly.iter().any(|count| *count < floor);
                let whole = u128::from(density.measured) * 3_600
                    < u128::from(floor) * u128::from(database.measured_seconds());
                if sparse_hour || whole {
                    push(
                        &mut classes.interrupted,
                        FindingCode::WorkloadSparse,
                        format!(
                            "database {:.64}'s measured window holds fewer than {floor} ok {name}s an hour",
                            binding.database
                        ),
                    );
                }
            }
        }
    }
    for policy in &manifest.profiles {
        let measured = receipt
            .measured
            .iter()
            .find(|m| m.profile == policy.profile)
            .map_or(0, |m| m.seconds);
        let required = policy.required_measured_seconds();
        if measured < required {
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
    // A campaign's host validity must rest on an independent record, not
    // only the harness's own counters: without one bound, it is invalid
    // host. The record must name every machine, once, with the boot
    // identity the harness reported before and after.
    if inputs.manifest.document.kind == AttemptKind::Campaign {
        match &receipt.host_record {
            None => push(
                &mut classes.invalid_host,
                FindingCode::HostInvalid,
                "no independent host record is bound (WP-975 supplies it)".to_owned(),
            ),
            Some(record) => {
                let named = record
                    .machines
                    .iter()
                    .map(|m| m.machine.as_str())
                    .collect::<BTreeSet<_>>();
                let agrees = super::is_sha256_hex(&record.record_sha256)
                    && named.len() == record.machines.len()
                    && named.len() == inputs.topology.machines.len()
                    && record.machines.iter().all(|m| {
                        receipt.host_validity.iter().any(|h| {
                            h.machine == m.machine
                                && h.preflight.boot_sha256 == m.boot_sha256
                                && h.postflight
                                    .as_ref()
                                    .is_none_or(|p| p.boot_sha256 == m.boot_sha256)
                        })
                    });
                if !agrees {
                    push(
                        &mut classes.invalid_host,
                        FindingCode::HostInvalid,
                        "the independent host record disagrees with the machines' host validity"
                            .to_owned(),
                    );
                }
            }
        }
    }
    // A cloud topology's machines are distinct hosts: no two share a boot
    // identity. (The local topology's machines share the workstation's.)
    if inputs.topology.kind == super::topology::TopologyKind::Cloud {
        let mut boots = BTreeSet::new();
        for record in &receipt.host_validity {
            if !boots.insert(record.preflight.boot_sha256.as_str()) {
                push(
                    &mut classes.invalid_host,
                    FindingCode::HostInvalid,
                    format!(
                        "machine {:.64} shares another machine's boot identity",
                        record.machine
                    ),
                );
            }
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

fn scenario_classes(
    inputs: &Inputs<'_>,
    facts: &HistoryFacts,
    coverage: &[Coverage],
    classes: &mut Classes,
) {
    // A fault whose recovery was never observed leaves its scenario
    // unwitnessed (ADR-0385 decision 9), whatever its action results claim.
    let unrecovered = inputs
        .schedule
        .document
        .actions
        .iter()
        .filter(|a| a.action.injects() || a.action.self_heals_fault())
        .filter(|a| {
            facts
                .faults
                .get(&a.id)
                .is_some_and(|f| f.injected > 0 && f.recovered == 0)
        })
        .filter_map(|a| a.scenario.as_deref())
        .collect::<BTreeSet<_>>();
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
        // On a local container shake-down, clock-step scenarios cannot step the
        // shared host clock and are skipped with `UnsupportedPlacement` (ADR-0386
        // decision 5); they stay listed in coverage without making a local
        // shake-down `partial(other)`. Campaigns remain fail-closed.
        let local_clock_skip = inputs.manifest.document.kind == AttemptKind::ShakeDown
            && inputs.topology.kind == super::topology::TopologyKind::Local
            && skipped > 0
            && cover.skipped_prerequisite == 0
            && inputs
                .schedule
                .document
                .actions
                .iter()
                .filter(|a| a.scenario.as_deref() == Some(scenario.id.as_str()))
                .all(|a| {
                    matches!(a.action, super::schedule::Action::ClockStep { .. })
                        && inputs.action_results.iter().any(|r| {
                            r.action == a.id
                                && r.outcome == super::action::Outcome::Skipped
                                && r.skipped
                                    == Some(super::action::SkipReason::UnsupportedPlacement)
                        })
                });
        if open > 0 {
            push(
                &mut classes.partial_open,
                FindingCode::PrerequisiteOpen,
                format!("scenario {:.16} has {open} open prerequisites", scenario.id),
            );
        } else if local_clock_skip {
            // Listed in coverage.skipped_other; acceptable on local containers.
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
        } else if cover.witnessed < cover.runs || unrecovered.contains(scenario.id.as_str()) {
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
    let facts = HistoryFacts::scan(&inputs.history.files, manifest)?;
    let mut rejected = rejections(inputs, &facts)?;
    let coverage = coverage(
        &inputs.catalog.document,
        &inputs.schedule.document,
        inputs.action_results,
    );
    // The database-to-profile binding is the frozen manifest's, never the
    // history's (ADR-0385 decision 19).
    let history = if rejected.is_empty() {
        Some(HistorySummary::of(&crate::history::check_complete(
            &inputs.history.files,
            &inputs.history.scratch,
            &manifest.checker_config(),
        )?))
    } else {
        None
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
    let Some(summary) = history else {
        return Err(super::invalid(
            "an unrejected receipt has no checked history",
        ));
    };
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
    budget_classes(inputs, &facts, &mut classes);
    host_classes(inputs, &mut classes);
    scenario_classes(inputs, &facts, &coverage, &mut classes);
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
