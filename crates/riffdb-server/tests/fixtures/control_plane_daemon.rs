#![forbid(unsafe_code)]
//! Production daemon composition plus the control plane of ADR-0387,
//! configured from the environment, with one redacted line per observation.
//! `RIFFDB_PROMOTION_ABORT` names one promotion edge at which the process
//! aborts, as a crash at that phase.

fn main() -> std::process::ExitCode {
    if !riffdb_server::test_fixtures::install_control_plane_from_environment(|line| {
        println!("{line}");
    }) {
        return std::process::ExitCode::FAILURE;
    }
    if !riffdb_server::test_fixtures::install_promotion_recovery_probe(|point| {
        if std::env::var("RIFFDB_PROMOTION_ABORT").ok().as_deref() == Some(point) {
            // The test checks that the exit it sees is this abort, at this
            // edge, and not another failure.
            use std::io::Write as _;
            let mut stdout = std::io::stdout().lock();
            let _ = writeln!(stdout, "riffdbd-test-abort-v1\t{point}");
            let _ = stdout.flush();
            std::process::abort();
        }
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}
