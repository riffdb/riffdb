#![forbid(unsafe_code)]

//! The multi-node endurance orchestrator and validator (ADR-0386,
//! ADR-0385 decisions 2 to 5, 10, 17, and 18).
//!
//! ```text
//! multi-node-endurance self-test --work <dir>
//! multi-node-endurance check-committed [--repository <dir>] <file>...
//! multi-node-endurance check-evidence <file>...
//! multi-node-endurance validate --attempt <dir> --ledger <file> --repository <dir>
//! multi-node-endurance bind-provider --topology <cloud.json> --export <raw.json> --out <summary.json>
//! multi-node-endurance plan --topology <cloud.json> --schedule <schedule.json>
//! multi-node-endurance exit-gate --repository <dir> --binaries <dir> --fixtures <dir>
//!     --work <dir> --cargo-lock <file>
//! ```
//!
//! Output names findings by code and slot only. `plan` is plan-only: it
//! prints the remote steps of a cloud attempt, and no executor for them
//! exists. `exit-gate` takes its revision from the clean repository and
//! refuses a daemon built from another; `validate` reads the closed packages
//! from the repository at the receipt's revision.

use riffdb_testkit_server::endurance::attempt::{
    clean_revision, files as attempt_files, tracked_files, validate_directory,
};
use riffdb_testkit_server::endurance::catalog::Catalog;
use riffdb_testkit_server::endurance::cloud::{
    CapacityProbeResult, CloudConfig, build_cloud_topology, build_independent_host_record,
};
use riffdb_testkit_server::endurance::fault::cloud_plan;
use riffdb_testkit_server::endurance::freeze::{
    FreezeInputs, ReleaseCheckOptions, check_freeze as eval_freeze, verify_release_tag,
};
use riffdb_testkit_server::endurance::gate::{GateConfig, ShakeDownConfig, run, run_shake_down};
use riffdb_testkit_server::endurance::gate_cloud::{
    CloudOrchestratorConfig, CloudWorkerConfig, run_cloud_orchestrator, run_cloud_worker,
};
use riffdb_testkit_server::endurance::manifest::AttemptKind;
use riffdb_testkit_server::endurance::provider::bind_gce_export;
use riffdb_testkit_server::endurance::receipt::{Receipt, Source};
use riffdb_testkit_server::endurance::schedule::Schedule;
use riffdb_testkit_server::endurance::topology::{Topology, check_committed, read_committed};
use riffdb_testkit_server::endurance::validate::Verdict;
use riffdb_testkit_server::endurance::{
    canonical_bytes, disclosure, load, read_bounded, selftest, sha256_hex, write_durably,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;

fn usage() -> ExitCode {
    eprintln!(
        "usage: multi-node-endurance <self-test|check-committed|check-evidence|validate|bind-provider|plan|exit-gate|shake-down|check-freeze|check-release|cloud-capacity-check|cloud-topology|bind-host-record|cloud-worker|cloud-run|cloud-closeout> [options]"
    );
    ExitCode::from(2)
}

/// Parses `--name value` pairs and bare flags.
fn options(args: &[String]) -> Option<(BTreeMap<String, String>, Vec<String>)> {
    let mut named = BTreeMap::new();
    let mut rest = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if let Some(name) = arg.strip_prefix("--") {
            named.insert(name.to_owned(), iter.next()?.clone());
        } else {
            rest.push(arg.clone());
        }
    }
    Some((named, rest))
}

fn path(named: &BTreeMap<String, String>, name: &str) -> Result<PathBuf, String> {
    named
        .get(name)
        .map(PathBuf::from)
        .ok_or_else(|| format!("--{name} is required"))
}

fn print_verdict(verdict: &Verdict) {
    match verdict.class {
        Some(class) => println!(
            "classification: {}{}",
            serde_json::to_string(&class).unwrap_or_default(),
            verdict
                .partial_cause
                .map(|c| format!(" ({})", serde_json::to_string(&c).unwrap_or_default()))
                .unwrap_or_default()
        ),
        None => println!("rejected"),
    }
    for finding in &verdict.findings {
        println!("  {:?}: {}", finding.code, finding.detail);
    }
}

fn self_test(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let work = path(named, "work")?;
    let results = selftest::run(&work).map_err(|e| e.to_string())?;
    let mut failed = 0;
    for result in &results {
        match &result.mismatch {
            None => println!("ok   {} {}", result.requirement, result.name),
            Some(mismatch) => {
                failed += 1;
                println!("FAIL {} {}: {mismatch}", result.requirement, result.name);
            }
        }
    }
    println!("{} cases, {failed} failed", results.len());
    Ok(if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn check_committed_files(
    named: &BTreeMap<String, String>,
    files: &[String],
) -> Result<ExitCode, String> {
    let mut failed = 0;
    let mut files = files.to_vec();
    // With `--repository`, every tracked file, whatever its extension.
    if let Some(repository) = named.get("repository") {
        for file in tracked_files(&PathBuf::from(repository)).map_err(|e| e.to_string())? {
            files.push(file.to_string_lossy().into_owned());
        }
    }
    println!("{} files", files.len());
    for file in &files {
        // An unreadable, oversized, or linked file fails: it cannot be
        // shown not to be a topology.
        let findings = match read_committed(&PathBuf::from(file)) {
            Ok(bytes) => check_committed(file, &bytes),
            Err(e) => vec![riffdb_testkit_server::endurance::Finding::new(
                riffdb_testkit_server::endurance::FindingCode::Malformed,
                format!("the file cannot be checked: {e}"),
            )],
        };
        for finding in &findings {
            println!("{file}: {:?}: {}", finding.code, finding.detail);
        }
        failed += usize::from(!findings.is_empty());
    }
    Ok(if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// Committed evidence names slots and specifications only (END-018): every
/// JSON document, or JSON line, passes the disclosure scan; anything else is
/// refused as unreviewable.
fn check_evidence_files(files: &[String]) -> Result<ExitCode, String> {
    let mut failed = 0;
    for file in files {
        let bytes = read_bounded(&PathBuf::from(file)).map_err(|e| format!("{file}: {e}"))?;
        let mut findings = Vec::new();
        let values = match serde_json::from_slice::<serde_json::Value>(&bytes) {
            Ok(value) => vec![value],
            Err(_) => {
                let mut values = Vec::new();
                for line in bytes.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
                    match serde_json::from_slice::<serde_json::Value>(line) {
                        Ok(value) => values.push(value),
                        Err(_) => {
                            println!("{file}: not a JSON document or JSON lines");
                            values.clear();
                            failed += 1;
                            break;
                        }
                    }
                }
                values
            }
        };
        // Two layers: every string is of its field's allowed shape, and no
        // string matches a disclosure pattern.
        for value in &values {
            findings.extend(disclosure::shape_findings(value));
            findings.extend(disclosure::scan(value));
        }
        for finding in &findings {
            println!("{file}: {:?}: {}", finding.code, finding.detail);
        }
        failed += usize::from(!findings.is_empty());
    }
    Ok(if failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn validate(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let attempt = path(named, "attempt")?;
    let ledger = path(named, "ledger")?;
    // Closed packages come from the repository at the receipt's revision.
    let verdict = validate_directory(&attempt, &ledger, &path(named, "repository")?)
        .map_err(|e| e.to_string())?;
    print_verdict(&verdict);
    Ok(if verdict.class.is_some() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn bind_provider(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let topology: Topology = load(&path(named, "topology")?)
        .map_err(|e| e.to_string())?
        .document;
    let raw = read_bounded(&path(named, "export")?).map_err(|e| e.to_string())?;
    match bind_gce_export(&raw, &topology) {
        Ok(summary) => {
            let bytes = canonical_bytes(&summary).map_err(|e| e.to_string())?;
            write_durably(&path(named, "out")?, &bytes).map_err(|e| e.to_string())?;
            println!("provider summary {}", sha256_hex(&bytes));
            Ok(ExitCode::SUCCESS)
        }
        Err(findings) => {
            for finding in findings {
                println!("  {:?}: {}", finding.code, finding.detail);
            }
            Ok(ExitCode::FAILURE)
        }
    }
}

fn plan(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let topology: Topology = load(&path(named, "topology")?)
        .map_err(|e| e.to_string())?
        .document;
    let schedule: Schedule = load(&path(named, "schedule")?)
        .map_err(|e| e.to_string())?
        .document;
    let steps = cloud_plan(&topology, &schedule).map_err(|e| e.to_string())?;
    println!("dry run: {} remote steps; nothing is executed", steps.len());
    for step in steps {
        println!("{}: {}", step.action, step.argv.join(" "));
    }
    Ok(ExitCode::SUCCESS)
}

fn exit_gate(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let lock = read_bounded(&path(named, "cargo-lock")?).map_err(|e| e.to_string())?;
    let repository = path(named, "repository")?;
    // The revision is the clean tree's; the gate refuses a daemon built
    // from any other.
    let revision = clean_revision(&repository).map_err(|e| e.to_string())?;
    let config = GateConfig {
        repository,
        binaries: path(named, "binaries")?,
        fixtures: path(named, "fixtures")?,
        work: path(named, "work")?,
        source: Source {
            revision,
            clean: true,
            cargo_lock_sha256: sha256_hex(&lock),
        },
    };
    let verdict = run(&config).map_err(|e| e.to_string())?;
    print_verdict(&verdict);
    Ok(if verdict.class.is_some() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn shake_down(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let lock = read_bounded(&path(named, "cargo-lock")?).map_err(|e| e.to_string())?;
    let repository = path(named, "repository")?;
    let revision = clean_revision(&repository).map_err(|e| e.to_string())?;
    let manifest = named.get("manifest").map_or_else(
        || PathBuf::from("shake-down-manifest-v1.json"),
        PathBuf::from,
    );
    let catalog = named
        .get("catalog")
        .map_or_else(|| PathBuf::from("campaign-catalog-v1.json"), PathBuf::from);
    let schedule = named.get("schedule").map_or_else(
        || PathBuf::from("shake-down-schedule-v1.json"),
        PathBuf::from,
    );
    let config = ShakeDownConfig {
        gate: GateConfig {
            repository,
            binaries: path(named, "binaries")?,
            fixtures: path(named, "fixtures")?,
            work: path(named, "work")?,
            source: Source {
                revision,
                clean: true,
                cargo_lock_sha256: sha256_hex(&lock),
            },
        },
        manifest,
        catalog,
        schedule,
        require_build_revision: true,
    };
    let verdict = run_shake_down(&config).map_err(|e| e.to_string())?;
    print_verdict(&verdict);
    Ok(if verdict.class.is_some() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn check_freeze(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let repository = path(named, "repository")?;
    let catalog: Catalog = load(&path(named, "catalog")?)
        .map_err(|e| e.to_string())?
        .document;
    let shake_down_dir = path(named, "shake-down")?;
    let ledger = named
        .get("ledger")
        .map(PathBuf::from)
        .unwrap_or_else(|| shake_down_dir.join("ledger.json"));
    let measured_pre_phase_ms: u64 = named
        .get("measured-pre-phase-ms")
        .ok_or_else(|| "--measured-pre-phase-ms is required".to_owned())?
        .parse()
        .map_err(|_| "--measured-pre-phase-ms must be an integer".to_owned())?;
    let work_packages_bytes =
        read_bounded(&repository.join("work_packages.yaml")).map_err(|e| e.to_string())?;
    let work_packages_yaml = String::from_utf8(work_packages_bytes)
        .map_err(|_| "work_packages.yaml is not UTF-8".to_owned())?;
    let shake_down_verdict =
        validate_directory(&shake_down_dir, &ledger, &repository).map_err(|e| e.to_string())?;
    let shake_down_schedule: Schedule = load(&shake_down_dir.join(attempt_files::SCHEDULE))
        .map_err(|e| e.to_string())?
        .document;
    let (shake_down_actions, _) = riffdb_testkit_server::endurance::action::read(
        &shake_down_dir.join(attempt_files::ACTIONS),
    )
    .map_err(|e| e.to_string())?;
    let shake_down_topology: Topology = load(&shake_down_dir.join(attempt_files::TOPOLOGY_SHAPE))
        .map_err(|e| e.to_string())?
        .document;
    let hardened = if let Some(dir) = named.get("hardened-shake-down") {
        let dir = PathBuf::from(dir);
        let h_ledger = dir.join("ledger.json");
        let h_parent_ledger = dir.parent().map(|p| p.join("ledger.json"));
        let use_ledger = if h_ledger.exists() {
            h_ledger
        } else if let Some(p) = h_parent_ledger.filter(|p| p.exists()) {
            p
        } else {
            ledger.clone()
        };
        let receipt: Receipt = load(&dir.join(attempt_files::RECEIPT))
            .map_err(|e| e.to_string())?
            .document;
        let verdict =
            validate_directory(&dir, &use_ledger, &repository).map_err(|e| e.to_string())?;
        Some((receipt, verdict))
    } else {
        None
    };
    let calibration = if let Some(dir) = named.get("calibration") {
        let dir = PathBuf::from(dir);
        let c_ledger = dir.join("ledger.json");
        let c_parent_ledger = dir.parent().map(|p| p.join("ledger.json"));
        let use_ledger = if c_ledger.exists() {
            c_ledger
        } else if let Some(p) = c_parent_ledger.filter(|p| p.exists()) {
            p
        } else {
            ledger.clone()
        };
        let receipt: Receipt = load(&dir.join(attempt_files::RECEIPT))
            .map_err(|e| e.to_string())?
            .document;
        let verdict =
            validate_directory(&dir, &use_ledger, &repository).map_err(|e| e.to_string())?;
        Some((receipt, verdict))
    } else {
        None
    };
    let verdict = eval_freeze(&FreezeInputs {
        catalog: &catalog,
        work_packages_yaml: &work_packages_yaml,
        measured_pre_phase_ms,
        shake_down_verdict: &shake_down_verdict,
        shake_down_schedule: &shake_down_schedule,
        shake_down_actions: &shake_down_actions,
        shake_down_topology_kind: shake_down_topology.kind,
        hardened_shake_down: hardened.as_ref().map(|(r, v)| (r, v)),
        calibration: calibration.as_ref().map(|(r, v)| (r, v)),
    });
    println!(
        "freeze: {} (projected {} ms / ceiling {} ms)",
        if verdict.allowed {
            "allowed"
        } else {
            "refused"
        },
        verdict.projected_pre_phase_ms,
        verdict.deadline_ms
    );
    for finding in &verdict.findings {
        println!("  {:?}: {}", finding.code, finding.detail);
    }
    Ok(if verdict.allowed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn check_release(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let release_tag = named
        .get("release-tag")
        .ok_or_else(|| "--release-tag is required".to_owned())?;
    let repository = path(named, "repository")?;
    let evidence_dir = named
        .get("evidence-dir")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            repository
                .join("release/evidence/multi-node-endurance")
                .join(release_tag)
        });
    let ledger = named.get("ledger").map(PathBuf::from).unwrap_or_else(|| {
        let local = evidence_dir.join("ledger.json");
        if local.exists() {
            local
        } else {
            repository.join("release/evidence/multi-node-endurance/ledger.json")
        }
    });
    let history_dir = named.get("history-dir").map(PathBuf::from);
    let expected_binaries_dir = named.get("binaries-dir").map(PathBuf::from);
    let require_clean_product_diff = named
        .get("require-clean-product-diff")
        .is_some_and(|v| v == "true");
    let verdict = verify_release_tag(&ReleaseCheckOptions {
        release_tag,
        repository: &repository,
        evidence_dir: &evidence_dir,
        ledger: &ledger,
        history_dir: history_dir.as_deref(),
        expected_artifact_sha256: named.get("artifact-sha256").map(String::as_str),
        expected_binaries_dir: expected_binaries_dir.as_deref(),
        require_clean_product_diff,
    })
    .map_err(|e| e.to_string())?;
    println!(
        "release {}: required={} passed={} class={:?} raw_history={}",
        verdict.release_tag,
        verdict.required,
        verdict.passed,
        verdict.classification,
        verdict.verified_raw_history
    );
    for finding in &verdict.findings {
        println!("  {:?}: {}", finding.code, finding.detail);
    }
    Ok(if verdict.passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn cloud_capacity_check(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let parse_u64 = |key: &str| -> Result<u64, String> {
        named
            .get(key)
            .ok_or_else(|| format!("--{key} is required"))?
            .parse::<u64>()
            .map_err(|_| format!("--{key} must be an unsigned integer"))
    };
    let measured = parse_u64("measured-ops")?;
    let steady = parse_u64("steady-ops")?;
    let burst = parse_u64("burst-ops")?;
    let res = CapacityProbeResult::evaluate(measured, steady, burst);
    println!(
        "capacity-probe: passed={} measured={measured} steady={steady} (<=25%:{}) burst={burst} (<=75%:{})",
        res.passed(),
        res.steady_within_25pct,
        res.burst_within_75pct
    );
    Ok(if res.passed() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn cloud_topology_cmd(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let req = |k: &str| -> Result<String, String> {
        named
            .get(k)
            .cloned()
            .ok_or_else(|| format!("--{k} is required"))
    };
    let kind = match req("kind")?.as_str() {
        "calibration" => AttemptKind::Calibration,
        "campaign" => AttemptKind::Campaign,
        other => {
            return Err(format!(
                "--kind must be calibration or campaign, got {other}"
            ));
        }
    };
    let preemptible = named.get("preemptible").is_some_and(|v| v == "true");
    let cfg = CloudConfig {
        project: req("project")?,
        zone: req("zone")?,
        base_image: named
            .get("base-image")
            .cloned()
            .unwrap_or_else(|| "family:ubuntu-2404-lts-amd64".into()),
        machine_series: named.get("series").cloned().unwrap_or_else(|| "c3d".into()),
        preemptible,
        ops_dir: path(named, "ops-dir")?,
        worker_service_account: named.get("worker-service-account").cloned(),
    };
    let mut ips = BTreeMap::new();
    for i in 1..=5_u8 {
        let key = format!("ip-m{i}");
        if let Some(ip) = named.get(&key) {
            ips.insert(format!("m{i}"), ip.clone());
        }
    }
    let topo = build_cloud_topology(&cfg, kind, &ips).map_err(|e| e.to_string())?;
    let bytes = canonical_bytes(&topo).map_err(|e| e.to_string())?;
    let out = path(named, "out")?;
    write_durably(&out, &bytes).map_err(|e| e.to_string())?;
    println!("topology shape_sha256 {}", topo.shape_sha256());
    Ok(ExitCode::SUCCESS)
}

fn bind_host_record_cmd(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let topology: Topology = load(&path(named, "topology")?)
        .map_err(|e| e.to_string())?
        .document;
    let describes_raw = read_bounded(&path(named, "describes")?).map_err(|e| e.to_string())?;
    let describes: BTreeMap<String, serde_json::Value> =
        serde_json::from_slice(&describes_raw).map_err(|e| format!("describes JSON: {e}"))?;
    let boots_raw = read_bounded(&path(named, "boots")?).map_err(|e| e.to_string())?;
    let boots: BTreeMap<String, String> =
        serde_json::from_slice(&boots_raw).map_err(|e| format!("boots JSON: {e}"))?;
    let binding =
        build_independent_host_record(&topology, &describes, &boots, &path(named, "raw-out")?)
            .map_err(|e| e.to_string())?;
    let bytes = canonical_bytes(&binding).map_err(|e| e.to_string())?;
    write_durably(&path(named, "out")?, &bytes).map_err(|e| e.to_string())?;
    println!("host-record {}", binding.record_sha256);
    Ok(ExitCode::SUCCESS)
}

fn cloud_worker_cmd(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let req = |k: &str| -> Result<String, String> {
        named
            .get(k)
            .cloned()
            .ok_or_else(|| format!("--{k} is required"))
    };
    let lock = read_bounded(&path(named, "cargo-lock")?).map_err(|e| e.to_string())?;
    let cfg = CloudWorkerConfig {
        gate: GateConfig {
            repository: path(named, "work")?,
            binaries: path(named, "binaries")?,
            fixtures: path(named, "fixtures")?,
            work: path(named, "work")?,
            source: Source {
                revision: req("revision")?,
                clean: true,
                cargo_lock_sha256: sha256_hex(&lock),
            },
        },
        topology_path: path(named, "topology")?,
        manifest: path(named, "manifest")?,
        catalog: path(named, "catalog")?,
        schedule: path(named, "schedule")?,
        ssh_key: path(named, "ssh-key")?,
        ssh_user: req("ssh-user")?,
        remote_data_root: path(named, "remote-data-root")?,
        hook_dir: path(named, "hook-dir")?,
        closed_packages_file: path(named, "closed-packages")?,
        shake_down_dir: named.get("shake-down").map(PathBuf::from),
        require_build_revision: named.get("allow-unmatched-revision").is_none(),
        run_calibration_probe: named.get("calibration-probe").is_some(),
        pre_registered_ledger: named.get("pre-registered-ledger").map(PathBuf::from),
        pre_registered_attempt: named
            .get("pre-registered-attempt")
            .map(|v| {
                v.parse::<u32>()
                    .map_err(|e| format!("pre-registered-attempt: {e}"))
            })
            .transpose()?,
        self_release_project: named.get("self-release-project").cloned(),
        self_release_zone: named.get("self-release-zone").cloned(),
    };
    let state = run_cloud_worker(&cfg).map_err(|e| e.to_string())?;
    println!(
        "cloud-worker completed attempt={} phases={} roles={}",
        state.attempt,
        state.phases.len(),
        state.roles.len()
    );
    Ok(ExitCode::SUCCESS)
}

fn cloud_run_cmd(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let req = |k: &str| -> Result<String, String> {
        named
            .get(k)
            .cloned()
            .ok_or_else(|| format!("--{k} is required"))
    };
    let cfg = CloudOrchestratorConfig {
        cloud: CloudConfig {
            project: req("project")?,
            zone: req("zone")?,
            base_image: req("base-image")?,
            machine_series: named.get("series").cloned().unwrap_or_else(|| "c4d".into()),
            preemptible: false,
            ops_dir: path(named, "ops-dir")?,
            worker_service_account: named.get("worker-service-account").cloned(),
        },
        vpc_network: named
            .get("vpc-network")
            .cloned()
            .unwrap_or_else(|| "network/subnetwork".into()),
        disk_type: named
            .get("disk-type")
            .cloned()
            .unwrap_or_else(|| "hyperdisk-balanced".into()),
        repository: path(named, "repository")?,
        binaries: path(named, "binaries")?,
        fixtures: path(named, "fixtures")?,
        cargo_lock: path(named, "cargo-lock")?,
        manifest: path(named, "manifest")?,
        catalog: path(named, "catalog")?,
        schedule: path(named, "schedule")?,
        shake_down_dir: named.get("shake-down").map(PathBuf::from),
        require_build_revision: named.get("allow-unmatched-revision").is_none(),
        run_calibration_probe: named.get("calibration-probe").is_some(),
    };
    let verdict = run_cloud_orchestrator(&cfg).map_err(|e| e.to_string())?;
    print_verdict(&verdict);
    Ok(if verdict.class.is_some() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn cloud_closeout_cmd(named: &BTreeMap<String, String>) -> Result<ExitCode, String> {
    let req = |k: &str| -> Result<String, String> {
        named
            .get(k)
            .cloned()
            .ok_or_else(|| format!("--{k} is required"))
    };
    let cloud = CloudConfig {
        project: req("project")?,
        zone: req("zone")?,
        base_image: named
            .get("base-image")
            .cloned()
            .unwrap_or_else(|| "family:ubuntu-2404-lts-amd64".into()),
        machine_series: named.get("series").cloned().unwrap_or_else(|| "c4d".into()),
        preemptible: false,
        ops_dir: path(named, "ops-dir")?,
        worker_service_account: named.get("worker-service-account").cloned(),
    };
    let verdict = riffdb_testkit_server::endurance::gate_cloud::resume_cloud_closeout(
        &cloud,
        &path(named, "repository")?,
    )
    .map_err(|e| e.to_string())?;
    print_verdict(&verdict);
    Ok(if verdict.class.is_some() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn main() -> ExitCode {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let Some((command, rest)) = args.split_first() else {
        return usage();
    };
    let Some((named, positional)) = options(rest) else {
        return usage();
    };
    let result = match command.as_str() {
        "self-test" => self_test(&named),
        "check-committed" => check_committed_files(&named, &positional),
        "check-evidence" => check_evidence_files(&positional),
        "validate" => validate(&named),
        "bind-provider" => bind_provider(&named),
        "plan" => plan(&named),
        "exit-gate" => exit_gate(&named),
        "shake-down" => shake_down(&named),
        "check-freeze" => check_freeze(&named),
        "check-release" => check_release(&named),
        "cloud-capacity-check" => cloud_capacity_check(&named),
        "cloud-topology" => cloud_topology_cmd(&named),
        "bind-host-record" => bind_host_record_cmd(&named),
        "cloud-worker" => cloud_worker_cmd(&named),
        "cloud-run" => cloud_run_cmd(&named),
        "cloud-closeout" => cloud_closeout_cmd(&named),
        _ => return usage(),
    };
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("multi-node-endurance: {error}");
            ExitCode::FAILURE
        }
    }
}
