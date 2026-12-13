// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Public-boundary differential noninterference gate (`ADR-0428` decision 7,
//! `WP-1028`, `OBL-0428-8` through `OBL-0428-11`).
//!
//! Spoken as a libtest-compatible binary (`harness = false`) that also acts as
//! its own fixture `riffdbd` and `riffdb` CLI child subprocess when invoked
//! with `RIFFDB_ROW_NONINTERFERENCE_CHILD=1` or
//! `RIFFDB_ROW_NONINTERFERENCE_CLI_CHILD=1`.

use std::path::PathBuf;
use std::process::ExitCode;

mod canonical;
mod contract_gen;
mod daemon_pair;
mod operations;
mod registration;
mod registries;
mod runner;
mod self_test;
mod threat_model;

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const MODE_ENV: &str = "RIFFDB_ROW_NONINTERFERENCE_MODE";

const PROOFS: [&str; 7] = [
    "every_public_operation_is_registered_with_the_noninterference_harness",
    "the_threat_model_page_lists_exactly_the_registered_inferences",
    "row_noninterference_canonicaliser_and_generator_invariants",
    "row_noninterference_differential_gate_document_access",
    "row_noninterference_differential_gate_better_auth_and_mlflow",
    "row_noninterference_differential_gate_generated_contracts",
    "the_noninterference_harness_detects_every_recorded_leak_class",
];

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf()
}

fn lowered_ceilings_enabled() -> bool {
    !matches!(
        std::env::var(MODE_ENV).as_deref(),
        Ok("real-ceilings") | Ok("real_ceilings")
    )
}

fn run_async<F>(future: F) -> TestResult<()>
where
    F: std::future::Future<Output = TestResult<()>>,
{
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(future)
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn every_public_operation_is_registered_with_the_noninterference_harness() -> TestResult<()> {
    registration::every_public_operation_is_registered_with_the_noninterference_harness(&repo_root())
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn the_threat_model_page_lists_exactly_the_registered_inferences() -> TestResult<()> {
    threat_model::the_threat_model_page_lists_exactly_the_registered_inferences(&repo_root())
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn row_noninterference_canonicaliser_and_generator_invariants() -> TestResult<()> {
    canonical::verify_canonicaliser_invariants()?;
    contract_gen::verify_committed_fixtures_and_generator(&repo_root())
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn row_noninterference_differential_gate_document_access() -> TestResult<()> {
    let root = repo_root();
    let lowered = lowered_ceilings_enabled();
    run_async(async move { runner::run_document_access_gate(&root, lowered).await })
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn row_noninterference_differential_gate_better_auth_and_mlflow() -> TestResult<()> {
    let root = repo_root();
    let lowered = lowered_ceilings_enabled();
    run_async(async move { runner::run_better_auth_and_mlflow_gate(&root, lowered).await })
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn row_noninterference_differential_gate_generated_contracts() -> TestResult<()> {
    let lowered = lowered_ceilings_enabled();
    run_async(async move { runner::run_generated_contracts_gate(lowered).await })
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn the_noninterference_harness_detects_every_recorded_leak_class() -> TestResult<()> {
    let root = repo_root();
    run_async(async move {
        self_test::the_noninterference_harness_detects_every_recorded_leak_class(&root).await
    })
}

fn should_run(filter: Option<&str>, exact: bool, name: &str) -> bool {
    match filter {
        None => true,
        Some(pattern) if exact => name == pattern,
        Some(pattern) => name.contains(pattern),
    }
}

fn main() -> ExitCode {
    if std::env::var_os(daemon_pair::CHILD_MODE_ENV).is_some() {
        return daemon_pair::run_child_daemon();
    }
    if std::env::var_os(daemon_pair::CLI_CHILD_MODE_ENV).is_some() {
        return daemon_pair::run_cli_child();
    }

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--ignored") {
        return ExitCode::SUCCESS;
    }
    let exact = args.iter().any(|arg| arg == "--exact");
    let mut skip_next = false;
    let mut filter: Option<&str> = None;
    let mut skip_filters: Vec<&str> = Vec::new();
    for arg in &args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--format" || arg == "--test-threads" {
            skip_next = true;
            continue;
        }
        if let Some(skipped) = arg.strip_prefix("--skip=") {
            skip_filters.push(skipped);
            continue;
        }
        if arg == "--skip" {
            // Next argument is handled below via positional index if needed;
            // we collect --skip pairs cleanly in the second loop.
            skip_next = true;
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        if filter.is_none() {
            filter = Some(arg.as_str());
        }
    }
    for pair in args.windows(2) {
        if pair[0] == "--skip" {
            skip_filters.push(pair[1].as_str());
        }
    }

    let is_skipped = |name: &str| {
        skip_filters.iter().any(|pat| {
            if exact {
                name == *pat
            } else {
                name.contains(pat)
            }
        })
    };

    if args.iter().any(|arg| arg == "--list") {
        for name in PROOFS {
            if should_run(filter, exact, name) && !is_skipped(name) {
                println!("{name}: test");
            }
        }
        return ExitCode::SUCCESS;
    }

    let mut failed = false;
    for name in PROOFS {
        if !should_run(filter, exact, name) || is_skipped(name) {
            continue;
        }
        let outcome = match name {
            "every_public_operation_is_registered_with_the_noninterference_harness" => {
                every_public_operation_is_registered_with_the_noninterference_harness()
            }
            "the_threat_model_page_lists_exactly_the_registered_inferences" => {
                the_threat_model_page_lists_exactly_the_registered_inferences()
            }
            "row_noninterference_canonicaliser_and_generator_invariants" => {
                row_noninterference_canonicaliser_and_generator_invariants()
            }
            "row_noninterference_differential_gate_document_access" => {
                row_noninterference_differential_gate_document_access()
            }
            "row_noninterference_differential_gate_better_auth_and_mlflow" => {
                row_noninterference_differential_gate_better_auth_and_mlflow()
            }
            "row_noninterference_differential_gate_generated_contracts" => {
                row_noninterference_differential_gate_generated_contracts()
            }
            "the_noninterference_harness_detects_every_recorded_leak_class" => {
                the_noninterference_harness_detects_every_recorded_leak_class()
            }
            _ => unreachable!(),
        };
        match outcome {
            Ok(()) => println!("test {name} ... ok"),
            Err(error) => {
                eprintln!("test {name} ... FAILED: {error}");
                failed = true;
            }
        }
    }
    if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
