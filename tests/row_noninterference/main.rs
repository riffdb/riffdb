// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Public-boundary differential noninterference gate (`ADR-0428` decision 7,
//! `WP-1028`, `OBL-0428-8` through `OBL-0428-11`).

use std::process::ExitCode;

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const PROOFS: [&str; 3] = [
    "every_public_operation_is_registered_with_the_noninterference_harness",
    "the_threat_model_page_lists_exactly_the_registered_inferences",
    "the_noninterference_harness_detects_every_recorded_leak_class",
];

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn every_public_operation_is_registered_with_the_noninterference_harness() -> TestResult<()> {
    Err("RED: operation registration gate not yet implemented".into())
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn the_threat_model_page_lists_exactly_the_registered_inferences() -> TestResult<()> {
    Err("RED: threat-model registry equality test not yet implemented".into())
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
fn the_noninterference_harness_detects_every_recorded_leak_class() -> TestResult<()> {
    Err("RED: leak-class self-test and test-fixtures injectors not yet implemented".into())
}

fn should_run(filter: Option<&str>, name: &str) -> bool {
    match filter {
        None => true,
        Some(pattern) => name.contains(pattern),
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--ignored") {
        return ExitCode::SUCCESS;
    }
    let filter = args
        .iter()
        .find(|arg| !arg.starts_with('-') && *arg != "terse")
        .map(String::as_str);
    if args.iter().any(|arg| arg == "--list") {
        for name in PROOFS {
            if should_run(filter, name) {
                println!("{name}: test");
            }
        }
        return ExitCode::SUCCESS;
    }
    let mut failed = false;
    for name in PROOFS {
        if !should_run(filter, name) {
            continue;
        }
        let outcome = match name {
            "every_public_operation_is_registered_with_the_noninterference_harness" => {
                every_public_operation_is_registered_with_the_noninterference_harness()
            }
            "the_threat_model_page_lists_exactly_the_registered_inferences" => {
                the_threat_model_page_lists_exactly_the_registered_inferences()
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
