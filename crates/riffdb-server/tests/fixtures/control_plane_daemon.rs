#![forbid(unsafe_code)]
//! Production daemon composition plus the control plane of ADR-0387,
//! configured from the environment, with one redacted line per observation.
//! `RIFFDB_PROMOTION_ABORT` names one promotion edge at which the process
//! aborts, as a crash at that phase. `RIFFDB_TEST_STEP_ABORT` names a file:
//! while it exists, the process removes it and aborts before its next epoch
//! step, so a restart over the same environment steps normally.
//! `RIFFDB_TEST_EDGE_HOLD` is `<edge>:<file>`: while the file exists, the
//! promotion holds at that edge, reporting `edge-held` once with the epoch
//! its persisted vote maps to, until the test
//! removes it (at most two minutes), so the test can move the vote meanwhile.

use std::time::{Duration, Instant};

/// The control-plane fixture's observation prefix.
const OBSERVED: &str = "riffdb-control-plane-fixture-v1";

/// Holds the promotion at `point` while the configured hold file exists.
fn hold_at(point: &str) {
    let Some(hold) = std::env::var("RIFFDB_TEST_EDGE_HOLD").ok() else {
        return;
    };
    let Some((edge, file)) = hold.split_once(':') else {
        return;
    };
    let file = std::path::Path::new(file);
    if edge != point || !file.exists() {
        return;
    }
    // The vote cell at the hold: the epoch the second check will require,
    // unless the vote moves before the hold is released.
    let voted = riffdb_server::test_fixtures::control_vote_epoch().unwrap_or_default();
    println!("{OBSERVED}\tedge-held\t{point}\t{voted}");
    // The promotion owner runs on the daemon's main thread, apart from the
    // runtime's workers, so the control plane keeps running meanwhile.
    let deadline = Instant::now() + Duration::from_secs(120);
    while file.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    println!("{OBSERVED}\tedge-released\t{point}");
}

fn main() -> std::process::ExitCode {
    if !riffdb_server::test_fixtures::install_control_plane_from_environment(|line| {
        println!("{line}");
    }) {
        return std::process::ExitCode::FAILURE;
    }
    if !riffdb_server::test_fixtures::install_promotion_recovery_probe(|point| {
        let step_abort = point == "epoch-step-before"
            && std::env::var_os("RIFFDB_TEST_STEP_ABORT")
                .is_some_and(|path| std::fs::remove_file(path).is_ok());
        if step_abort || std::env::var("RIFFDB_PROMOTION_ABORT").ok().as_deref() == Some(point) {
            // The test checks that the exit it sees is this abort, at this
            // edge, and not another failure.
            use std::io::Write as _;
            let mut stdout = std::io::stdout().lock();
            let _ = writeln!(stdout, "riffdbd-test-abort-v1\t{point}");
            let _ = stdout.flush();
            std::process::abort();
        }
        hold_at(point);
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}
