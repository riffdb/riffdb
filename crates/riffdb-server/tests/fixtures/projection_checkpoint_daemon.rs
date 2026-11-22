#![forbid(unsafe_code)]
//! Real daemon that records every projection recovery checkpoint read and
//! validation result, and can run one real online retention step right after
//! a chosen read, before validation scans from the checkpoint it read.
//!
//! `RIFFDB_PROJECTION_PROBE_EVIDENCE` names the append-only evidence file.
//! `RIFFDB_PROJECTION_PROBE_STEPS` is a comma-separated `ordinal:max` list:
//! after that read, one retention step retaining one sequence removes at most
//! `max`. `RIFFDB_PROJECTION_PROBE_ABORT` aborts the process after that read
//! and its step.

use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use riffdb_server::test_fixtures::{
    ProjectionProbeRetentionStep, ProjectionValidationEvent,
    install_projection_checkpoint_read_probe, install_projection_validation_probe,
};

fn record(evidence: &Path, line: &str) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(evidence)
        .expect("fixture evidence file");
    writeln!(file, "{line}").expect("fixture evidence line");
    file.sync_all().expect("fixture evidence durability");
}

fn main() -> std::process::ExitCode {
    // A version request reports the build, the catalog V3 leg witness
    // included (ADR-0384 decision 6), before any fixture configuration.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|argument| argument == "--version" || argument == "-V")
    {
        return riffdb_server::riffdbd_main();
    }
    let Some(evidence) = std::env::var_os("RIFFDB_PROJECTION_PROBE_EVIDENCE").map(PathBuf::from)
    else {
        return std::process::ExitCode::FAILURE;
    };
    let steps = std::env::var("RIFFDB_PROJECTION_PROBE_STEPS")
        .unwrap_or_default()
        .split(',')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let (ordinal, max) = entry.split_once(':').expect("ordinal:max");
            (
                ordinal.parse::<u64>().expect("fixture ordinal"),
                max.parse::<NonZeroU64>().expect("fixture step size"),
            )
        })
        .collect::<Vec<_>>();
    let abort_after = std::env::var("RIFFDB_PROJECTION_PROBE_ABORT")
        .ok()
        .map(|value| value.parse::<u64>().expect("fixture abort ordinal"));
    let reads = evidence.clone();
    if !install_projection_checkpoint_read_probe(move |read| {
        let step = steps
            .iter()
            .find(|(ordinal, _)| *ordinal == read.ordinal())
            .map(|(_, max)| read.online_retention_step(NonZeroU64::MIN, *max));
        let checkpoint = read
            .checkpoint_frontier()
            .map_or_else(|| "none".to_owned(), |frontier| frontier.to_string());
        let step = match step {
            None => "none".to_owned(),
            Some(ProjectionProbeRetentionStep::Advanced { through, .. }) => {
                format!("advanced:{through}")
            }
            Some(ProjectionProbeRetentionStep::Held(reason)) => format!("held:{reason}"),
            Some(ProjectionProbeRetentionStep::Refused) => "refused".to_owned(),
        };
        record(
            &reads,
            &format!("read\tcheckpoint={checkpoint}\tstep={step}"),
        );
        if abort_after == Some(read.ordinal()) {
            std::process::abort();
        }
    }) || !install_projection_validation_probe(move |event| {
        record(
            &evidence,
            match event {
                ProjectionValidationEvent::Validated => "validated",
                ProjectionValidationEvent::Deferred => "deferred",
            },
        );
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}
