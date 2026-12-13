// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
//! `OBL-0428-10`: `scripts/check-row-noninterference --self-test` loads
//! `tests/row_noninterference/leak_classes.toml`, arms each committed leak-class
//! injector in turn under `test-fixtures`, and proves the differential
//! noninterference gate FAILS for every single committed leak class!

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use serde::Deserialize;

use crate::TestResult;
use crate::contract_gen::{GeneratedContractSpec, GeneratedRuleForm, render_generated_contract};
use crate::daemon_pair::DaemonPair;
use crate::runner::run_generated_spec_on_pair;

#[derive(Debug, Deserialize)]
struct LeakClassesFile {
    version: u32,
    leak_class: Vec<LeakClassEntry>,
}

#[derive(Debug, Deserialize)]
struct LeakClassEntry {
    id: String,
    origin: String,
    injector: String,
    seed: u64,
    surface: String,
    summary: String,
}

const REQUIRED_WP1022_LEAK_CLASSES: [&str; 8] = [
    "read_state_bytes",
    "count_bounds",
    "write_set_bound",
    "vector_evidence",
    "delete_denied",
    "partition_width",
    "replay_observed_upper",
    "missing_binding_or_field_readiness",
];

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
pub(crate) async fn the_noninterference_harness_detects_every_recorded_leak_class(
    repo_root: &Path,
) -> TestResult<()> {
    let toml_path = repo_root.join("tests/row_noninterference/leak_classes.toml");
    let raw = fs::read_to_string(&toml_path)?;
    let parsed: LeakClassesFile = toml::from_str(&raw)?;
    if parsed.version != 1 {
        return Err(format!("unexpected leak_classes.toml version {}", parsed.version).into());
    }

    let present: BTreeSet<&str> = parsed
        .leak_class
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    for required in REQUIRED_WP1022_LEAK_CLASSES {
        if !present.contains(required) {
            return Err(format!(
                "leak_classes.toml is missing required WP-1022 leak class `{required}`"
            )
            .into());
        }
    }

    // Build a full-featured generated contract covering queries, commands,
    // cascades, selectors, text + vector productions, anchored events,
    // projections, and export so every leak class exercises its real path.
    let base_spec = |seed: u64| GeneratedContractSpec {
        seed,
        rule_form: GeneratedRuleForm::PrincipalIdOrExists,
        aligned_index: false,
        include_cascade: true,
        include_selector: true,
        include_text_and_vector: true,
        hidden_count_a: 0,
        hidden_count_b: 4,
        hidden_payload_len_b: 256,
        colliding_sort_keys: true,
    };

    // 1. Baseline check: with NO leak injector armed, the differential gate MUST pass!
    let baseline_spec = base_spec(102200);
    let baseline_artifacts = render_generated_contract(&baseline_spec);
    let baseline_pair = DaemonPair::start_and_deploy(
        "selftest-clean",
        baseline_spec.seed,
        true,
        &baseline_artifacts.contract_source,
        Some(&baseline_artifacts.query_module_name),
        &baseline_artifacts.query_sources,
        Some(&baseline_artifacts.reactive_source),
    )
    .await?;
    run_generated_spec_on_pair(&baseline_pair, &baseline_spec, true, None)
        .await
        .map_err(|err| format!("clean baseline failed before self-test injection: {err}"))?;
    drop(baseline_pair);

    // 2. For EACH committed leak class in leak_classes.toml, arm its injector
    //    symmetrically on BOTH World A and World B and assert the gate FAILS!
    for entry in &parsed.leak_class {
        if riffdb_policy::leak_fixture::LeakClassFixtureV1::from_wire_name(&entry.injector)
            .is_none()
        {
            return Err(format!(
                "leak class `{}` names unknown injector `{}`",
                entry.id, entry.injector
            )
            .into());
        }
        let spec = base_spec(entry.seed);
        let artifacts = render_generated_contract(&spec);
        let pair = DaemonPair::start_and_deploy(
            &format!("selftest-{}", entry.id),
            entry.seed,
            true,
            &artifacts.contract_source,
            Some(&artifacts.query_module_name),
            &artifacts.query_sources,
            Some(&artifacts.reactive_source),
        )
        .await?;
        let outcome = run_generated_spec_on_pair(&pair, &spec, true, Some(&entry.injector)).await;
        let _ = pair.disarm_leak_on_both();
        match outcome {
            Ok(()) => {
                return Err(format!(
                    "SELF-TEST FAILURE: differential gate MISSED committed leak class `{}` ({}, surface={}, summary={})",
                    entry.id, entry.origin, entry.surface, entry.summary
                )
                .into());
            }
            Err(detected) => {
                println!(
                    "  [CAUGHT] leak class `{}` (seed {}): {}",
                    entry.id, entry.seed, detected
                );
            }
        }
    }

    Ok(())
}
