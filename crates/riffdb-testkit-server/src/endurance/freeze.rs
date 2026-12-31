//! Freeze-fit gate (ADR-0385 decision 19, ADR-0399 decision 11) and release-tag
//! receipt verification (END-012, END-017, END-024).

use super::action::{Coverage, Outcome, SkipReason, coverage};
use super::attempt::{
    closed_packages_at, files, git, history_files, is_revision, validate_directory,
};
use super::budget::deadline_ms;
use super::catalog::Catalog;
use super::disclosure;
use super::gate::candidate as hash_binaries;
use super::ledger::Ledger;
use super::manifest::{AttemptKind, Manifest};
use super::provider::{ProviderSummary, Provisioning};
use super::receipt::{Receipt, StopReason};
use super::schedule::{Action, Schedule};
use super::topology::{Topology, TopologyKind};
use super::validate::{Classification, PartialCause, Verdict};
use super::{Finding, FindingCode, Loaded, is_sha256_hex, load, read_bounded, sha256_hex};
use serde::Serialize;
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Allocation reserved for VM creation and host preflight in the freeze-fit sum
/// (0.5 hours, ADR-0385 decision 19).
pub const CREATE_AND_PREFLIGHT_MS: u64 = 30 * 60 * 1_000;
/// Allocation reserved for the closed-loop capacity probe in the freeze-fit sum
/// (10 minutes, ADR-0385 decision 19).
pub const CAPACITY_PROBE_MS: u64 = 10 * 60 * 1_000;
/// Maximum cumulative pre-measurement deadline (3.0 hours, ADR-0386 decision 2).
pub const PRE_MEASUREMENT_DEADLINE_MS: u64 = 180 * 60 * 1_000;

/// Computes `1.5 * measured_pre_phase_ms + 0.5h + 10m` in integer milliseconds,
/// rounding `0.5 * measured` up so the gate never under-counts.
#[must_use]
pub const fn freeze_fit_projected_ms(measured_pre_phase_ms: u64) -> u64 {
    measured_pre_phase_ms
        .saturating_add(measured_pre_phase_ms.div_ceil(2))
        .saturating_add(CREATE_AND_PREFLIGHT_MS)
        .saturating_add(CAPACITY_PROBE_MS)
}

/// Inputs to the pre-campaign freeze gate (ADR-0385 decision 19).
pub struct FreezeInputs<'a> {
    /// The frozen scenario catalog.
    pub catalog: &'a Catalog,
    /// The full `work_packages.yaml` text at the candidate revision.
    pub work_packages_yaml: &'a str,
    /// Measured wall-clock milliseconds of the workstation shake-down's
    /// pre-measurement work (history phase, oracle, contract deployment, seeding).
    pub measured_pre_phase_ms: u64,
    /// Validated full-catalog shake-down verdict (`Standard` profile).
    pub shake_down_verdict: &'a Verdict,
    /// Validated full-catalog shake-down schedule (for checking local clock-step placement).
    pub shake_down_schedule: &'a Schedule,
    /// Validated full-catalog shake-down action results.
    pub shake_down_actions: &'a [super::action::ActionResult],
    /// Shake-down topology kind (`Local` or `Cloud`).
    pub shake_down_topology_kind: TopologyKind,
    /// Optional hardened-quorum shake-down receipt & verdict.
    pub hardened_shake_down: Option<(&'a Receipt, &'a Verdict)>,
    /// Optional calibration receipt & verdict (required before cloud campaign freeze).
    pub calibration: Option<(&'a Receipt, &'a Verdict)>,
}

/// Result of evaluating the ADR-0385 decision 19 freeze gate.
#[derive(Clone, Debug, Serialize)]
pub struct FreezeVerdict {
    /// Whether the freeze is allowed.
    pub allowed: bool,
    /// Projected pre-measurement duration in milliseconds (`1.5 * measured + 0.5h + 10m`).
    pub projected_pre_phase_ms: u64,
    /// Pre-measurement deadline in milliseconds (`3.0h`).
    pub deadline_ms: u64,
    /// Blocking findings, empty when `allowed == true`.
    pub findings: Vec<Finding>,
}

/// Evaluates the ADR-0385 decision 19 / ADR-0399 decision 11 freeze gate.
#[must_use]
pub fn check_freeze(inputs: &FreezeInputs<'_>) -> FreezeVerdict {
    let projected_pre_phase_ms = freeze_fit_projected_ms(inputs.measured_pre_phase_ms);
    let mut findings = inputs.catalog.findings();
    findings.extend(
        inputs
            .catalog
            .registered_prerequisite_findings(inputs.work_packages_yaml),
    );
    let closed = super::catalog::closed_packages(inputs.work_packages_yaml);
    for scenario in &inputs.catalog.scenarios {
        for prerequisite in &scenario.prerequisites {
            if !closed.contains(prerequisite) {
                findings.push(Finding::new(
                    FindingCode::PrerequisiteOpen,
                    format!(
                        "scenario {:.16} prerequisite {:.16} is open and blocks the freeze",
                        scenario.id, prerequisite
                    ),
                ));
            }
        }
    }
    if inputs.measured_pre_phase_ms == 0 {
        findings.push(Finding::new(
            FindingCode::HistoryPhaseMissing,
            "the shake-down measured zero pre-phase duration",
        ));
    } else if projected_pre_phase_ms > PRE_MEASUREMENT_DEADLINE_MS {
        findings.push(Finding::new(
            FindingCode::PhaseDeadlineMissed,
            format!(
                "projected pre-measurement duration {projected_pre_phase_ms} ms exceeds the {PRE_MEASUREMENT_DEADLINE_MS} ms ceiling"
            ),
        ));
    }
    if inputs.shake_down_verdict.class != Some(Classification::ShakeDown) {
        findings.push(Finding::new(
            FindingCode::ShakeDownMissing,
            "the full-catalog shake-down did not classify as shake_down",
        ));
    }
    for scenario in &inputs.catalog.scenarios {
        let Some(cover) = inputs
            .shake_down_verdict
            .coverage
            .iter()
            .find(|c| c.id == scenario.id)
        else {
            findings.push(Finding::new(
                FindingCode::ScenarioMissing,
                format!("scenario {:.16} is absent from the shake-down", scenario.id),
            ));
            continue;
        };
        let skipped = cover.skipped_other + cover.skipped_prerequisite;
        let local_clock_skip = inputs.shake_down_topology_kind == TopologyKind::Local
            && skipped > 0
            && cover.skipped_prerequisite == 0
            && inputs
                .shake_down_schedule
                .actions
                .iter()
                .filter(|a| a.scenario.as_deref() == Some(scenario.id.as_str()))
                .all(|a| {
                    matches!(a.action, Action::ClockStep { .. })
                        && inputs.shake_down_actions.iter().any(|r| {
                            r.action == a.id
                                && r.outcome == Outcome::Skipped
                                && r.skipped == Some(SkipReason::UnsupportedPlacement)
                        })
                });
        if local_clock_skip {
            continue;
        }
        if cover.runs == 0 || skipped > 0 {
            findings.push(Finding::new(
                FindingCode::ScenarioSkipped,
                format!(
                    "scenario {:.16} was skipped or missing in the shake-down",
                    scenario.id
                ),
            ));
        } else if cover.witnessed < cover.runs {
            findings.push(Finding::new(
                FindingCode::ScenarioUnwitnessed,
                format!(
                    "scenario {:.16} ran without its witness in the shake-down",
                    scenario.id
                ),
            ));
        }
    }
    if let Some((hardened_receipt, hardened_verdict)) = inputs.hardened_shake_down
        && (hardened_receipt.kind != AttemptKind::ShakeDown
            || hardened_verdict.class != Some(Classification::ShakeDown))
    {
        findings.push(Finding::new(
            FindingCode::ShakeDownMissing,
            "the hardened quorum shake-down did not classify as shake_down",
        ));
    }
    if let Some((cal_receipt, cal_verdict)) = inputs.calibration {
        if cal_receipt.kind != AttemptKind::Calibration
            || cal_verdict.class != Some(Classification::ShakeDown)
        {
            findings.push(Finding::new(
                FindingCode::ShakeDownMissing,
                "the calibration receipt did not classify cleanly",
            ));
        }
        let distinct_boots: BTreeSet<&str> = cal_receipt
            .host_validity
            .iter()
            .map(|h| h.preflight.boot_sha256.as_str())
            .collect();
        if distinct_boots.len() < 5 {
            findings.push(Finding::new(
                FindingCode::HostInvalid,
                "calibration did not observe five distinct machine boot identities",
            ));
        }
    }
    findings.truncate(super::validate::MAX_FINDINGS);
    FreezeVerdict {
        allowed: findings.is_empty(),
        projected_pre_phase_ms,
        deadline_ms: PRE_MEASUREMENT_DEADLINE_MS,
        findings,
    }
}

/// Options for verifying the release-tag endurance gate (END-012, END-017, END-024).
pub struct ReleaseCheckOptions<'a> {
    /// Release tag in `v<major>.<minor>.<patch>` form (for example `v0.3.0`).
    pub release_tag: &'a str,
    /// Path to the clean git repository root.
    pub repository: &'a Path,
    /// Evidence directory containing the candidate attempt (`receipt.json`, `manifest.json`, etc.).
    pub evidence_dir: &'a Path,
    /// Path to the evidence ledger file.
    pub ledger: &'a Path,
    /// Optional external directory containing the raw history files (`*.jsonl`).
    /// When `None`, `evidence_dir/history` is used if present; otherwise committed-summary
    /// verification runs over all committed bounded artifacts and digests.
    pub history_dir: Option<&'a Path>,
    /// Optional expected candidate artifact SHA-256 to enforce exact artifact binding.
    pub expected_artifact_sha256: Option<&'a str>,
    /// Optional directory containing built release binaries (`riffdb`, `riffdb-driverd`, `riffdbd`)
    /// to hash and compare against the receipt's candidate binding.
    pub expected_binaries_dir: Option<&'a Path>,
    /// When true, refuses any diff in product crates (`crates/` excluding `riffdb-testkit-server`),
    /// `proto/`, `Cargo.toml`, or `Cargo.lock` between `receipt.source.revision` and `HEAD`.
    pub require_clean_product_diff: bool,
}

/// Result of release-tag endurance verification.
#[derive(Clone, Debug, Serialize)]
pub struct ReleaseCheckVerdict {
    /// Release tag checked.
    pub release_tag: String,
    /// Whether the release tag requires a qualifying multi-node endurance receipt (`>= 0.3.0`).
    pub required: bool,
    /// Whether the release gate passed.
    pub passed: bool,
    /// Whether full raw history re-checking ran (`true`) or committed-summary verification (`false`).
    pub verified_raw_history: bool,
    /// Derived classification of the receipt, if any.
    pub classification: Option<Classification>,
    /// Findings explaining any refusal.
    pub findings: Vec<Finding>,
}

/// Parses `v<major>.<minor>.<patch>` into `(major, minor, patch)`.
#[must_use]
pub fn parse_release_tag(tag: &str) -> Option<(u64, u64, u64)> {
    let rest = tag.strip_prefix('v')?;
    let mut parts = rest.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

/// Whether `tag` requires a qualifying multi-node endurance receipt (`>= v0.3.0`, END-012 / END-024).
#[must_use]
pub fn release_requires_endurance_receipt(tag: &str) -> Option<bool> {
    parse_release_tag(tag).map(|v| v >= (0, 3, 0))
}

/// Resolves the committed evidence directory for `release_tag`.
///
/// Minor and major releases (`v<major>.<minor>.0`) always require their own
/// directory under `release/evidence/multi-node-endurance/<tag>`. Patch
/// releases (`patch > 0`) use their own directory when a receipt exists there,
/// and otherwise inherit the minor-series baseline (`v<major>.<minor>.0`).
#[must_use]
pub fn resolve_release_evidence_dir(repository: &Path, release_tag: &str) -> PathBuf {
    let base = repository.join("release/evidence/multi-node-endurance");
    let exact = base.join(release_tag);
    if exact.join(files::RECEIPT).exists() {
        return exact;
    }
    if let Some((major, minor, patch)) = parse_release_tag(release_tag)
        && patch > 0
    {
        return base.join(format!("v{major}.{minor}.0"));
    }
    exact
}

/// Verifies that a release tag (`>= v0.3.0`) has a qualifying multi-node endurance
/// receipt bound to the exact release artifact (END-012, END-017, END-024).
///
/// # Errors
///
/// Returns `io::Error` only on unexpected I/O failures reading the repository;
/// missing, malformed, mismatched, or non-qualifying receipts return `Ok` with
/// `passed == false` and typed findings.
pub fn verify_release_tag(opts: &ReleaseCheckOptions<'_>) -> io::Result<ReleaseCheckVerdict> {
    let Some(version_tuple) = parse_release_tag(opts.release_tag) else {
        return Ok(ReleaseCheckVerdict {
            release_tag: opts.release_tag.to_owned(),
            required: true,
            passed: false,
            verified_raw_history: false,
            classification: None,
            findings: vec![Finding::new(
                FindingCode::Malformed,
                "release tag does not match v<major>.<minor>.<patch>",
            )],
        });
    };
    if version_tuple < (0, 3, 0) {
        return Ok(ReleaseCheckVerdict {
            release_tag: opts.release_tag.to_owned(),
            required: false,
            passed: true,
            verified_raw_history: false,
            classification: None,
            findings: Vec::new(),
        });
    }

    let expected_version = &opts.release_tag[1..];
    let mut findings = Vec::new();
    let receipt_path = opts.evidence_dir.join(files::RECEIPT);
    let receipt_bytes = match read_bounded(&receipt_path) {
        Ok(bytes) => bytes,
        Err(_) => {
            return Ok(ReleaseCheckVerdict {
                release_tag: opts.release_tag.to_owned(),
                required: true,
                passed: false,
                verified_raw_history: false,
                classification: None,
                findings: vec![Finding::new(
                    FindingCode::Malformed,
                    "qualifying multi-node endurance receipt is missing for this release",
                )],
            });
        }
    };
    let receipt_value: serde_json::Value = match serde_json::from_slice(&receipt_bytes) {
        Ok(v) => v,
        Err(_) => {
            return Ok(ReleaseCheckVerdict {
                release_tag: opts.release_tag.to_owned(),
                required: true,
                passed: false,
                verified_raw_history: false,
                classification: None,
                findings: vec![Finding::new(
                    FindingCode::Malformed,
                    "the endurance receipt does not parse",
                )],
            });
        }
    };
    findings.extend(disclosure::shape_findings(&receipt_value));
    findings.extend(disclosure::scan(&receipt_value));
    let receipt: Receipt = match serde_json::from_value(receipt_value.clone()) {
        Ok(r) => r,
        Err(_) => {
            findings.push(Finding::new(
                FindingCode::Malformed,
                "the endurance receipt is not a v1 receipt",
            ));
            return Ok(ReleaseCheckVerdict {
                release_tag: opts.release_tag.to_owned(),
                required: true,
                passed: false,
                verified_raw_history: false,
                classification: None,
                findings,
            });
        }
    };

    if receipt.kind != AttemptKind::Campaign {
        findings.push(Finding::new(
            FindingCode::Drift,
            "the release endurance receipt is not a campaign attempt",
        ));
    }
    let (major, minor, patch) = version_tuple;
    let minor_series_version = format!("{major}.{minor}.0");
    let version_matches = receipt.candidate.version == expected_version
        || (patch > 0 && receipt.candidate.version == minor_series_version);
    if !version_matches {
        findings.push(Finding::new(
            FindingCode::Drift,
            "the endurance receipt candidate version does not match the release tag",
        ));
    }
    if !receipt.source.clean || !is_revision(&receipt.source.revision) {
        findings.push(Finding::new(
            FindingCode::Drift,
            "the endurance receipt does not bind a clean full source revision",
        ));
    }
    if opts.require_clean_product_diff
        && let Ok(lock_bytes) = read_bounded(&opts.repository.join("Cargo.lock"))
        && sha256_hex(&lock_bytes) != receipt.source.cargo_lock_sha256
    {
        findings.push(Finding::new(
            FindingCode::DigestMismatch,
            "the endurance receipt Cargo.lock digest differs from the repository",
        ));
    }
    if let Some(expected_sha) = opts.expected_artifact_sha256
        && (!is_sha256_hex(expected_sha) || receipt.candidate.artifact_sha256 != expected_sha)
    {
        findings.push(Finding::new(
            FindingCode::DigestMismatch,
            "the endurance receipt is bound to another release artifact",
        ));
    }
    if let Some(binaries_dir) = opts.expected_binaries_dir {
        match hash_binaries(binaries_dir) {
            Ok(actual) => {
                if actual.artifact_sha256 != receipt.candidate.artifact_sha256
                    || actual.binaries != receipt.candidate.binaries
                {
                    findings.push(Finding::new(
                        FindingCode::DigestMismatch,
                        "the endurance receipt binary digests do not match the release binaries",
                    ));
                }
            }
            Err(_) => {
                findings.push(Finding::new(
                    FindingCode::Malformed,
                    "release binaries could not be hashed for receipt verification",
                ));
            }
        }
    }
    if is_revision(&receipt.source.revision) {
        if let Err(finding) = check_revision_is_ancestor(opts.repository, &receipt.source.revision)
        {
            findings.push(finding);
        } else if opts.require_clean_product_diff
            && let Err(finding) = check_no_product_diff(opts.repository, &receipt.source.revision)
        {
            findings.push(finding);
        }
    }

    let raw_history_present = opts.history_dir.is_some()
        || fs::symlink_metadata(opts.evidence_dir.join(files::HISTORY)).is_ok();
    let (verified_raw_history, verdict_result) = if raw_history_present {
        let dir_to_validate: PathBuf;
        let _temp_guard;
        if let Some(ext_history) = opts.history_dir {
            // Linkless copy of bounded files + external history dir is avoided; instead
            // validate_directory reads evidence_dir directly when history is inside it.
            // If an external history_dir is given, run validate_committed_with_history.
            let res = validate_with_external_history(
                opts.evidence_dir,
                opts.ledger,
                opts.repository,
                ext_history,
            );
            (true, res)
        } else {
            dir_to_validate = opts.evidence_dir.to_path_buf();
            _temp_guard = ();
            (
                true,
                validate_directory(&dir_to_validate, opts.ledger, opts.repository),
            )
        }
    } else {
        (
            false,
            validate_committed_summary(opts.evidence_dir, opts.ledger, opts.repository),
        )
    };

    let mut classification = None;
    match verdict_result {
        Ok(verdict) => {
            classification = verdict.class;
            if verdict.class != Some(Classification::Qualifying) {
                findings.push(Finding::new(
                    FindingCode::ClaimDisagrees,
                    format!(
                        "release requires a qualifying endurance receipt, got {:?}",
                        verdict.class
                    ),
                ));
            }
            findings.extend(verdict.findings);
        }
        Err(err) => {
            findings.push(Finding::new(
                FindingCode::Malformed,
                format!("endurance receipt validation failed: {err}"),
            ));
        }
    }

    findings.truncate(super::validate::MAX_FINDINGS);
    let passed = findings.is_empty() && classification == Some(Classification::Qualifying);
    Ok(ReleaseCheckVerdict {
        release_tag: opts.release_tag.to_owned(),
        required: true,
        passed,
        verified_raw_history,
        classification,
        findings,
    })
}

fn check_revision_is_ancestor(repository: &Path, revision: &str) -> Result<(), Finding> {
    git(
        repository,
        &["merge-base", "--is-ancestor", revision, "HEAD"],
        1024,
    )
    .map(|_| ())
    .map_err(|_| {
        Finding::new(
            FindingCode::Drift,
            "the endurance receipt source revision is not an ancestor of HEAD",
        )
    })
}

fn check_no_product_diff(repository: &Path, revision: &str) -> Result<(), Finding> {
    let range = format!("{revision}..HEAD");
    let bytes = git(
        repository,
        &[
            "diff",
            "--name-only",
            &range,
            "--",
            "crates/",
            "proto/",
            "Cargo.toml",
            "Cargo.lock",
        ],
        1 << 20,
    )
    .map_err(|_| {
        Finding::new(
            FindingCode::Drift,
            "could not verify product source parity between the receipt revision and HEAD",
        )
    })?;
    let text = String::from_utf8_lossy(&bytes);
    let product_changed = text.lines().any(|line| {
        let line = line.trim();
        !line.is_empty() && !line.starts_with("crates/riffdb-testkit-server/")
    });
    if product_changed {
        return Err(Finding::new(
            FindingCode::Drift,
            "product source or lockfile changed after the endurance receipt revision",
        ));
    }
    Ok(())
}

fn validate_with_external_history(
    dir: &Path,
    ledger_path: &Path,
    repository: &Path,
    history_dir: &Path,
) -> io::Result<Verdict> {
    let receipt_bytes = read_bounded(&dir.join(files::RECEIPT))?;
    let receipt_value: serde_json::Value = serde_json::from_slice(&receipt_bytes)
        .map_err(|_| super::invalid("the receipt does not parse"))?;
    let receipt: Receipt = serde_json::from_value(receipt_value.clone())
        .map_err(|_| super::invalid("the receipt is not a v1 receipt"))?;
    let closed_packages = closed_packages_at(repository, &receipt.source.revision)?;
    let shake_down = resolve_shake_down(dir, ledger_path, repository)?;
    let manifest: Loaded<Manifest> = load(&dir.join(files::MANIFEST))?;
    let catalog: Loaded<Catalog> = load(&dir.join(files::CATALOG))?;
    let schedule: Loaded<Schedule> = load(&dir.join(files::SCHEDULE))?;
    let topology: Loaded<Topology> = load(&dir.join(files::TOPOLOGY_SHAPE))?;
    let provider: Loaded<ProviderSummary> = load(&dir.join(files::PROVIDER))?;
    let (actions, actions_sha) = super::action::read(&dir.join(files::ACTIONS))?;
    let (observations, observations_sha) =
        super::observation::read(&dir.join(files::OBSERVATIONS))?;
    let ledger = Ledger::load_or_empty(ledger_path)?;
    let mut files_list = fs::read_dir(history_dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<Vec<_>>>()?;
    files_list.sort();
    let scratch = std::env::temp_dir().join(format!(
        "riffdb-endurance-release-{}-{}",
        std::process::id(),
        super::attempt::now_ms()
    ));
    fs::create_dir_all(&scratch)?;
    let verdict = super::validate::validate(&super::validate::Inputs {
        receipt: &receipt,
        receipt_value: &receipt_value,
        manifest: &manifest,
        catalog: &catalog,
        schedule: &schedule,
        topology: &topology.document,
        ledger: &ledger,
        provider: &provider,
        action_results: &actions,
        action_results_sha256: &actions_sha,
        observations: &observations,
        observations_sha256: &observations_sha,
        closed_packages: &closed_packages,
        history: super::validate::HistoryInput {
            files: files_list,
            scratch: scratch.clone(),
        },
        shake_down,
    });
    let _ = fs::remove_dir_all(&scratch);
    verdict
}

fn resolve_shake_down(
    dir: &Path,
    ledger_path: &Path,
    repository: &Path,
) -> io::Result<Option<super::validate::ShakeDownEvidence>> {
    let shake_down_dir = dir.join(files::SHAKE_DOWN);
    if fs::symlink_metadata(&shake_down_dir).is_err() {
        return Ok(None);
    }
    let bytes = read_bounded(&shake_down_dir.join(files::RECEIPT))?;
    let inner: Receipt = serde_json::from_slice(&bytes)
        .map_err(|_| super::invalid("the shake-down receipt does not parse"))?;
    let inner_ledger = if fs::symlink_metadata(shake_down_dir.join("ledger.json")).is_ok() {
        shake_down_dir.join("ledger.json")
    } else {
        ledger_path.to_path_buf()
    };
    let verdict = if fs::symlink_metadata(shake_down_dir.join(files::HISTORY)).is_ok() {
        validate_directory(&shake_down_dir, &inner_ledger, repository)?
    } else {
        validate_committed_summary(&shake_down_dir, &inner_ledger, repository)?
    };
    Ok(Some(super::validate::ShakeDownEvidence {
        receipt_sha256: sha256_hex(&bytes),
        class: verdict.class,
        artifact_sha256: inner.candidate.artifact_sha256,
    }))
}

/// Validates a committed evidence bundle whose raw multi-GB history files live
/// outside the public repository (ADR-0385 decision 18). Every committed bounded
/// artifact, digest, ledger registration, provider record, host record, coverage,
/// budget, and disclosure invariant is re-derived and verified fail-closed.
pub fn validate_committed_summary(
    dir: &Path,
    ledger_path: &Path,
    repository: &Path,
) -> io::Result<Verdict> {
    if fs::symlink_metadata(dir.join(files::HISTORY)).is_ok()
        && history_files(dir).is_ok_and(|f| !f.is_empty())
    {
        return validate_directory(dir, ledger_path, repository);
    }
    let receipt_bytes = read_bounded(&dir.join(files::RECEIPT))?;
    let receipt_value: serde_json::Value = serde_json::from_slice(&receipt_bytes)
        .map_err(|_| super::invalid("the receipt does not parse"))?;
    let receipt: Receipt = serde_json::from_value(receipt_value.clone())
        .map_err(|_| super::invalid("the receipt is not a v1 receipt"))?;
    let closed_packages = closed_packages_at(repository, &receipt.source.revision)?;
    let manifest: Loaded<Manifest> = load(&dir.join(files::MANIFEST))?;
    let catalog: Loaded<Catalog> = load(&dir.join(files::CATALOG))?;
    let schedule: Loaded<Schedule> = load(&dir.join(files::SCHEDULE))?;
    let topology: Loaded<Topology> = load(&dir.join(files::TOPOLOGY_SHAPE))?;
    let provider: Loaded<ProviderSummary> = load(&dir.join(files::PROVIDER))?;
    let (actions, actions_sha) = super::action::read(&dir.join(files::ACTIONS))?;
    let (observations, observations_sha) =
        super::observation::read(&dir.join(files::OBSERVATIONS))?;
    let ledger = Ledger::load_or_empty(ledger_path)?;
    let shake_down = resolve_shake_down(dir, ledger_path, repository)?;

    let mut rejected = receipt.findings();
    rejected.extend(disclosure::shape_findings(&receipt_value));
    rejected.extend(disclosure::scan(&receipt_value));
    if let Ok(v) = serde_json::to_value(&topology.document) {
        rejected.extend(disclosure::scan(&v));
    }
    rejected.extend(topology.document.structural_findings(false));
    rejected.extend(topology.document.placement_findings());
    rejected.extend(manifest.document.findings(&topology.document));
    rejected.extend(catalog.document.findings());
    rejected.extend(schedule.document.findings(
        &manifest.document,
        &manifest.sha256,
        &catalog.document,
        &catalog.sha256,
        &topology.document,
    ));
    rejected.extend(ledger.findings());
    rejected.extend(provider.document.findings());
    if manifest.document.catalog_sha256 != catalog.sha256 {
        rejected.push(Finding::new(
            FindingCode::DigestMismatch,
            "the manifest binds another catalog",
        ));
    }
    for observation in &observations {
        rejected.extend(observation.findings());
    }
    let b = &receipt.bindings;
    for (bound, actual, what) in [
        (&b.manifest_sha256, manifest.sha256.as_str(), "manifest"),
        (&b.catalog_sha256, catalog.sha256.as_str(), "catalog"),
        (&b.schedule_sha256, schedule.sha256.as_str(), "schedule"),
        (
            &b.topology_shape_sha256,
            topology.document.shape_sha256().as_str(),
            "topology shape",
        ),
        (
            &b.provider_summary_sha256,
            provider.sha256.as_str(),
            "provider summary",
        ),
        (
            &b.action_results_sha256,
            actions_sha.as_str(),
            "action results",
        ),
        (
            &b.observations_sha256,
            observations_sha.as_str(),
            "observations",
        ),
    ] {
        if bound != actual {
            rejected.push(Finding::new(
                FindingCode::DigestMismatch,
                format!("the {what} differs from the one the receipt binds"),
            ));
        }
    }
    if !is_sha256_hex(&b.history_sha256) {
        rejected.push(Finding::new(
            FindingCode::Malformed,
            "the receipt history digest is malformed",
        ));
    }
    if receipt.candidate != manifest.document.release_candidate
        || receipt.kind != manifest.document.kind
        || receipt.checker != crate::history::CHECKER
        || receipt.history.checker != crate::history::CHECKER
        || !receipt.source.clean
    {
        rejected.push(Finding::new(
            FindingCode::Drift,
            "the receipt candidate, kind, checker, or clean-tree flag drifted",
        ));
    }
    match ledger.entry(receipt.attempt) {
        None => rejected.push(Finding::new(
            FindingCode::UnregisteredAttempt,
            format!("attempt {} is not in the ledger", receipt.attempt),
        )),
        Some(entry) => {
            let first = provider.document.first_created_ms();
            if entry.kind != receipt.kind
                || entry.candidate_sha256 != receipt.candidate.artifact_sha256
                || first.is_none_or(|first| entry.registered_ms >= first)
            {
                rejected.push(Finding::new(
                    FindingCode::UnregisteredAttempt,
                    format!(
                        "attempt {} was not registered for this candidate before its first machine",
                        receipt.attempt
                    ),
                ));
            }
            if entry.frozen.manifest_sha256 != manifest.sha256
                || entry.frozen.catalog_sha256 != catalog.sha256
                || entry.frozen.schedule_sha256 != schedule.sha256
            {
                rejected.push(Finding::new(
                    FindingCode::DigestMismatch,
                    "a document differs from the one the attempt froze at registration",
                ));
            }
            rejected.extend(ledger.repeat_findings(receipt.attempt));
        }
    }
    if manifest.document.kind == AttemptKind::Campaign {
        rejected.extend(topology.document.campaign_findings());
        match (&manifest.document.history_phase, &receipt.history_phase) {
            (Some(declared), Some(ran))
                if ran.steps == declared.steps && ran.operations >= declared.operation_count => {}
            _ => rejected.push(Finding::new(
                FindingCode::HistoryPhaseMissing,
                "the receipt does not show the manifest's history phase in order and in full",
            )),
        }
        let resolved = shake_down.as_ref().is_some_and(|s| {
            receipt.shake_down_receipt_sha256.as_deref() == Some(s.receipt_sha256.as_str())
                && s.class == Some(Classification::ShakeDown)
                && s.artifact_sha256 == receipt.candidate.artifact_sha256
        });
        if !resolved {
            rejected.push(Finding::new(
                FindingCode::ShakeDownMissing,
                "the campaign's shake-down receipt does not resolve to a validated shake-down of this candidate",
            ));
        }
    }
    let derived_coverage: Vec<Coverage> = coverage(&catalog.document, &schedule.document, &actions);
    if derived_coverage != receipt.scenarios {
        rejected.push(Finding::new(
            FindingCode::ClaimDisagrees,
            "the receipt's scenario coverage is not the action results'",
        ));
    }
    if !rejected.is_empty() {
        rejected.truncate(super::validate::MAX_FINDINGS);
        return Ok(Verdict {
            class: None,
            partial_cause: None,
            derived: None,
            findings: rejected,
            history: Some(receipt.history.clone()),
            coverage: derived_coverage,
        });
    }

    let mut failed = Vec::new();
    let mut over_budget = Vec::new();
    let mut interrupted = Vec::new();
    let mut invalid_host = Vec::new();
    let mut partial_other = Vec::new();
    let mut partial_open = Vec::new();

    if !receipt.history.passed
        || receipt.history.first_violation.is_some()
        || receipt.history.counts.values().any(|c| *c > 0)
        || receipt.history.operations == 0
    {
        failed.push(Finding::new(
            FindingCode::OracleViolation,
            "the history oracle summary reports a violation or zero operations",
        ));
    }
    if let Some(stop) = &receipt.stop {
        match stop.reason {
            StopReason::OracleViolation => failed.push(Finding::new(
                FindingCode::OracleViolation,
                "the continuous oracle stopped the attempt",
            )),
            StopReason::Deadline => over_budget.push(Finding::new(
                FindingCode::PhaseDeadlineMissed,
                format!("phase {:?} reached its deadline", stop.phase),
            )),
            StopReason::Harness | StopReason::Infrastructure | StopReason::CapacityProbe => {
                interrupted.push(Finding::new(
                    FindingCode::Interrupted,
                    format!(
                        "the attempt stopped in phase {:?}: {:?}",
                        stop.phase, stop.reason
                    ),
                ))
            }
        }
    }
    let undeleted = provider
        .document
        .machines
        .iter()
        .filter(|m| m.deleted_ms.is_none())
        .count();
    if undeleted > 0 {
        over_budget.push(Finding::new(
            FindingCode::MachineNotDeleted,
            format!("{undeleted} created machines have no deletion record"),
        ));
    }
    let latest = provider
        .document
        .machines
        .iter()
        .flat_map(|m| [Some(m.created_ms), m.deleted_ms])
        .flatten()
        .max()
        .unwrap_or(0);
    let used = provider.document.machine_minutes(latest);
    if used > manifest.document.ceiling_machine_minutes {
        over_budget.push(Finding::new(
            FindingCode::MachineHoursExceeded,
            format!(
                "provider-recorded {used} machine-minutes exceed the ceiling of {}",
                manifest.document.ceiling_machine_minutes
            ),
        ));
    }
    let attempt_start = provider.document.first_created_ms().unwrap_or(0);
    for budget in &manifest.document.phases {
        match receipt.phase(budget.phase) {
            Some(record) => {
                let deadline = deadline_ms(budget, attempt_start, record.started_ms);
                let ended = record
                    .ended_ms
                    .or(receipt.stop.map(|s| s.at_ms))
                    .unwrap_or(u64::MAX);
                if ended > deadline || record.started_ms < attempt_start {
                    over_budget.push(Finding::new(
                        FindingCode::PhaseDeadlineMissed,
                        format!("phase {:?} ended past its deadline", budget.phase),
                    ));
                }
            }
            None if receipt.stop.is_none() => interrupted.push(Finding::new(
                FindingCode::Interrupted,
                format!("phase {:?} never ran and no stop is recorded", budget.phase),
            )),
            None => {}
        }
    }
    for policy in &manifest.document.profiles {
        let measured = receipt
            .measured
            .iter()
            .find(|m| m.profile == policy.profile)
            .map_or(0, |m| m.seconds);
        let required = policy.required_measured_seconds();
        if measured < required {
            interrupted.push(Finding::new(
                FindingCode::Interrupted,
                format!(
                    "profile {:?} measured {measured} seconds of {} minutes",
                    policy.profile, policy.measured_minutes
                ),
            ));
        }
    }
    for machine in &topology.document.machines {
        match receipt
            .host_validity
            .iter()
            .find(|h| h.machine == machine.machine)
        {
            None => invalid_host.push(Finding::new(
                FindingCode::HostInvalid,
                format!("machine {:.64} has no host validity", machine.machine),
            )),
            Some(record) => invalid_host.extend(record.finding()),
        }
    }
    if manifest.document.kind == AttemptKind::Campaign {
        match &receipt.host_record {
            None => invalid_host.push(Finding::new(
                FindingCode::HostInvalid,
                "no independent host record is bound",
            )),
            Some(record) => {
                let named: BTreeSet<&str> =
                    record.machines.iter().map(|m| m.machine.as_str()).collect();
                let agrees = is_sha256_hex(&record.record_sha256)
                    && named.len() == record.machines.len()
                    && named.len() == topology.document.machines.len()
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
                    invalid_host.push(Finding::new(
                        FindingCode::HostInvalid,
                        "the independent host record disagrees with the machines' host validity",
                    ));
                }
            }
        }
    }
    if topology.document.kind == TopologyKind::Cloud {
        let mut boots = BTreeSet::new();
        for record in &receipt.host_validity {
            if !boots.insert(record.preflight.boot_sha256.as_str()) {
                invalid_host.push(Finding::new(
                    FindingCode::HostInvalid,
                    format!(
                        "machine {:.64} shares another machine's boot identity",
                        record.machine
                    ),
                ));
            }
        }
    }
    if manifest.document.kind != AttemptKind::ShakeDown {
        for machine in &provider.document.machines {
            if machine.provisioning != Provisioning::Standard {
                invalid_host.push(Finding::new(
                    FindingCode::Preemptible,
                    format!("machine {:.64} is not standard capacity", machine.machine),
                ));
            }
        }
    }
    for scenario in &catalog.document.scenarios {
        let open = scenario
            .prerequisites
            .iter()
            .filter(|p| !closed_packages.contains(*p))
            .count();
        let Some(cover) = derived_coverage.iter().find(|c| c.id == scenario.id) else {
            continue;
        };
        let skipped = cover.skipped_other + cover.skipped_prerequisite;
        // Mirror `validate.rs` (`ADR-0386` decision 5): on a local container
        // shake-down, clock-step scenarios cannot step the shared host clock
        // and are skipped with `UnsupportedPlacement`; campaigns remain fail-closed.
        let local_clock_skip = manifest.document.kind == AttemptKind::ShakeDown
            && topology.document.kind == TopologyKind::Local
            && skipped > 0
            && cover.skipped_prerequisite == 0
            && schedule
                .document
                .actions
                .iter()
                .filter(|a| a.scenario.as_deref() == Some(scenario.id.as_str()))
                .all(|a| {
                    matches!(a.action, super::schedule::Action::ClockStep { .. })
                        && actions.iter().any(|r| {
                            r.action == a.id
                                && r.outcome == super::action::Outcome::Skipped
                                && r.skipped
                                    == Some(super::action::SkipReason::UnsupportedPlacement)
                        })
                });
        if open > 0 {
            partial_open.push(Finding::new(
                FindingCode::PrerequisiteOpen,
                format!("scenario {:.16} has {open} open prerequisites", scenario.id),
            ));
        } else if local_clock_skip {
            // Listed in coverage.skipped_other; acceptable on local containers.
        } else if cover.runs == 0 && skipped == 0 {
            partial_other.push(Finding::new(
                FindingCode::ScenarioMissing,
                format!("scenario {:.16} is absent from the run", scenario.id),
            ));
        } else if skipped > 0 || cover.runs == 0 {
            partial_other.push(Finding::new(
                FindingCode::ScenarioSkipped,
                format!("scenario {:.16} was skipped or failed", scenario.id),
            ));
        } else if cover.witnessed < cover.runs {
            partial_other.push(Finding::new(
                FindingCode::ScenarioUnwitnessed,
                format!("scenario {:.16} ran without its witness", scenario.id),
            ));
        }
    }

    let (class, partial_cause) = if !failed.is_empty() {
        (Classification::Failed, None)
    } else if !over_budget.is_empty() {
        (Classification::OverBudget, None)
    } else if !interrupted.is_empty() {
        (Classification::Interrupted, None)
    } else if !invalid_host.is_empty() {
        (Classification::InvalidHost, None)
    } else if !partial_other.is_empty() {
        (Classification::Partial, Some(PartialCause::Other))
    } else if !partial_open.is_empty() {
        (
            Classification::Partial,
            Some(PartialCause::PrerequisiteOpen),
        )
    } else if manifest.document.kind == AttemptKind::Campaign {
        (Classification::Qualifying, None)
    } else {
        (Classification::ShakeDown, None)
    };
    let mut all_findings = [
        failed,
        over_budget,
        interrupted,
        invalid_host,
        partial_other,
        partial_open,
    ]
    .concat();
    all_findings.truncate(super::validate::MAX_FINDINGS);
    if receipt.classification != class || receipt.partial_cause != partial_cause {
        let mut mismatch = vec![Finding::new(
            FindingCode::ClaimDisagrees,
            format!(
                "the receipt claims {:?}, the validator derives {class:?}",
                receipt.classification
            ),
        )];
        mismatch.extend(all_findings);
        mismatch.truncate(super::validate::MAX_FINDINGS);
        return Ok(Verdict {
            class: None,
            partial_cause: None,
            derived: Some((class, partial_cause)),
            findings: mismatch,
            history: Some(receipt.history.clone()),
            coverage: derived_coverage,
        });
    }
    Ok(Verdict {
        class: Some(class),
        partial_cause,
        derived: Some((class, partial_cause)),
        findings: all_findings,
        history: Some(receipt.history.clone()),
        coverage: derived_coverage,
    })
}
