// req: TEST-001, TEST-003, TXN-001, TXN-002, CMP-001, QRY-001, QRY-004, AAA-003, AAA-004, DRV-005, DRV-019, DX-003, EVL-007, EVL-008
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Mandatory public-guarantee end-to-end integration suite (ADR-0350 Decision 3).
//!
//! Exercises real `riffdbd` listeners, `redb` (`Standard`/`Group` and
//! `Hardened`/`Sync` commit profiles), `riffdb-driverd` Unix sockets, hosted
//! MCP Streamable HTTP, `riffdb` CLI JSON, and `StableApplicationClient`
//! verified-TLS gRPC across composed guarantee boundaries.

mod bounded_progress_transport_parity;
mod command_row_policy_agreement;
mod hosted_mcp_session_failures;
mod idempotency_group_epochs;
mod invariant_rejection_boundary;
mod long_pattern_cold_partitions;
mod mcp_bound_diagnostics;
mod native_node_transport_parity;
mod query_role_auth_agreement;
mod reaction_uncertainty_reexecution;
mod rolling_client_rollout;
mod selection_row_policy_agreement;
mod serving_window_evolution;
mod streaming_aggregate_order;
mod support;
mod uncertainty_and_restart_recovery;
mod warming_provider_retry;
mod wide_cursor_pagination;

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use support::TestResult;

fn main() -> ExitCode {
    if std::env::var_os(support::SERVER_CHILD_ENV).is_some() {
        if let Some(hold) = std::env::var_os(support::EXACT_BUILD_HOLD_ENV) {
            let Some(hold) = hold.to_str().and_then(|hold| hold.parse::<u64>().ok()) else {
                return ExitCode::FAILURE;
            };
            if !install_exact_build_hold(Duration::from_millis(hold)) {
                return ExitCode::FAILURE;
            }
        }
        return riffdb_server::riffdbd_main();
    }
    if std::env::var_os(support::CLI_CHILD_ENV).is_some() {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(_) => return ExitCode::FAILURE,
        };
        return runtime.block_on(riffdb_cli::run());
    }

    let filter = std::env::var("RIFFDB_PG_FILTER").ok();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("public_guarantees runtime initialization failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run_all(filter.as_deref())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("public_guarantees failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run_all(filter: Option<&str>) -> TestResult<()> {
    let mut executed = 0_usize;

    if should_run(filter, "idempotency_group_epochs") {
        let started = Instant::now();
        idempotency_group_epochs::run().await?;
        eprintln!(
            "[public_guarantees] idempotency_group_epochs passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "invariant_rejection_boundary") {
        let started = Instant::now();
        invariant_rejection_boundary::run().await?;
        eprintln!(
            "[public_guarantees] invariant_rejection_boundary passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "query_role_auth_agreement") {
        let started = Instant::now();
        query_role_auth_agreement::run().await?;
        eprintln!(
            "[public_guarantees] query_role_auth_agreement passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "long_pattern_cold_partitions") {
        let started = Instant::now();
        long_pattern_cold_partitions::run().await?;
        eprintln!(
            "[public_guarantees] long_pattern_cold_partitions passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "warming_provider_retry") {
        let started = Instant::now();
        warming_provider_retry::run().await?;
        eprintln!(
            "[public_guarantees] warming_provider_retry passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "wide_cursor_pagination") {
        let started = Instant::now();
        wide_cursor_pagination::run().await?;
        eprintln!(
            "[public_guarantees] wide_cursor_pagination passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "uncertainty_and_restart_recovery") {
        let started = Instant::now();
        uncertainty_and_restart_recovery::run().await?;
        eprintln!(
            "[public_guarantees] uncertainty_and_restart_recovery passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "reaction_uncertainty_reexecution") {
        let started = Instant::now();
        reaction_uncertainty_reexecution::run().await?;
        eprintln!(
            "[public_guarantees] reaction_uncertainty_reexecution passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "serving_window_evolution") {
        let started = Instant::now();
        serving_window_evolution::run().await?;
        eprintln!(
            "[public_guarantees] serving_window_evolution passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "enum_expansion_serving_window") {
        let started = Instant::now();
        serving_window_evolution::run_enum_expansion().await?;
        eprintln!(
            "[public_guarantees] enum_expansion_serving_window passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "rolling_client_rollout") {
        let started = Instant::now();
        rolling_client_rollout::run().await?;
        eprintln!(
            "[public_guarantees] rolling_client_rollout passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "command_row_policy_agreement") {
        let started = Instant::now();
        command_row_policy_agreement::run().await?;
        eprintln!(
            "[public_guarantees] command_row_policy_agreement passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "selection_row_policy_agreement") {
        let started = Instant::now();
        selection_row_policy_agreement::run().await?;
        eprintln!(
            "[public_guarantees] selection_row_policy_agreement passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "hosted_mcp_session_failures") {
        let started = Instant::now();
        hosted_mcp_session_failures::run().await?;
        eprintln!(
            "[public_guarantees] hosted_mcp_session_failures passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "mcp_bound_diagnostics") {
        let started = Instant::now();
        mcp_bound_diagnostics::run().await?;
        eprintln!(
            "[public_guarantees] mcp_bound_diagnostics passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "bounded_progress_transport_parity") {
        let started = Instant::now();
        bounded_progress_transport_parity::bounded_progress_renders_on_every_transport().await?;
        eprintln!(
            "[public_guarantees] bounded_progress_transport_parity passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "native_node_transport_parity") {
        let started = Instant::now();
        native_node_transport_parity::native_node_transport_executes_commands_queries_reactive_and_matches_driverd_errors().await?;
        eprintln!(
            "[public_guarantees] native_node_transport_parity passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if should_run(filter, "streaming_aggregate_order") {
        let started = Instant::now();
        streaming_aggregate_order::run().await?;
        eprintln!(
            "[public_guarantees] streaming_aggregate_order passed ({:.2?})",
            started.elapsed()
        );
        executed += 1;
    }

    if executed == 0 {
        return Err(format!("RIFFDB_PG_FILTER={filter:?} matched zero modules").into());
    }
    Ok(())
}

/// Holds each exact-provider slot's first build in the fixture daemon so a
/// waiting request observes it still `Building` past its readiness window.
/// Later rebuilds of the same slot are not held.
fn install_exact_build_hold(hold: Duration) -> bool {
    use riffdb_server::test_fixtures::{ExactProviderTestPoint, install_exact_provider_probe};
    let held = Mutex::new(BTreeSet::<PathBuf>::new());
    install_exact_provider_probe(move |point, path, _head| {
        if point != ExactProviderTestPoint::Preparing {
            return;
        }
        let first = held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(path.to_owned());
        if first {
            std::thread::sleep(hold);
        }
    })
}

fn should_run(filter: Option<&str>, name: &str) -> bool {
    filter.is_none_or(|pattern| name.contains(pattern))
}
