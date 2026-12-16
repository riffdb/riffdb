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
    clean_revision, tracked_files, validate_directory,
};
use riffdb_testkit_server::endurance::fault::cloud_plan;
use riffdb_testkit_server::endurance::gate::{GateConfig, ShakeDownConfig, run, run_shake_down};
use riffdb_testkit_server::endurance::provider::bind_gce_export;
use riffdb_testkit_server::endurance::receipt::Source;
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
        "usage: multi-node-endurance <self-test|check-committed|check-evidence|validate|bind-provider|plan|exit-gate|shake-down> [options]"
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
