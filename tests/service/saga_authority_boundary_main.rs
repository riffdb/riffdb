#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Saga resume, cancel, compensation and abandon authority at the public
//! boundary (`ADR-0334`, `ADR-0378`, `ADR-0381`), in its own binary and
//! database. It shares the coexistence suite's fixtures and runs apart from
//! `multi_version_coexistence`, so neither runs near its time budget.

#[allow(dead_code)]
#[path = "../public_guarantees/support.rs"]
mod support;

#[path = "support/saga_step_barrier.rs"]
mod saga_step_barrier;

#[allow(dead_code)]
mod coexistence_fixture;
mod saga_authority_boundary;

use std::process::ExitCode;
use std::time::{Duration, Instant};

use coexistence_fixture::*;
use support::TestWorkspace;
use tokio::time::timeout;

/// The bound on the scenarios, under the watchdog.
const SCENARIO_TIMEOUT: Duration = Duration::from_secs(170);
const WATCHDOG: Duration = Duration::from_secs(180);

fn main() -> ExitCode {
    if std::env::var_os(support::SERVER_CHILD_ENV).is_some() {
        saga_step_barrier::install_saga_step_barrier_from_environment();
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

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("saga_authority_boundary runtime init failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    let started = Instant::now();
    std::thread::spawn(|| {
        std::thread::sleep(WATCHDOG);
        eprintln!("saga_authority_boundary watchdog fired after {WATCHDOG:?}");
        std::process::exit(1);
    });
    match runtime.block_on(async {
        timeout(SCENARIO_TIMEOUT, async {
            if std::env::var_os("RIFFDB_SAGA_STARTER_ONLY").is_none() {
                let ws = TestWorkspace::new("saga-authority")?;
                saga_authority_boundary::run_saga_authority_boundary(&ws).await?;
            }
            let ws = TestWorkspace::new("saga-starter-lineage")?;
            saga_authority_boundary::run_saga_starter_lineage(&ws).await
        })
        .await
        .map_err(|_| -> Box<dyn std::error::Error + Send + Sync> {
            format!("saga_authority_boundary timed out after {SCENARIO_TIMEOUT:?}").into()
        })?
    }) {
        Ok(()) => {
            eprintln!(
                "[saga_authority_boundary] all saga authority scenarios passed ({:.2?})",
                started.elapsed()
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("saga_authority_boundary failed: {error}");
            ExitCode::FAILURE
        }
    }
}
