#![forbid(unsafe_code)]
//! Closed process-abort points for real daemon maintenance recovery tests.
fn main() -> std::process::ExitCode {
    // A version request reports the build, the catalog V3 leg witness
    // included (ADR-0384 decision 6), before any fixture configuration.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|argument| argument == "--version" || argument == "-V")
    {
        return riffdb_server::riffdbd_main();
    }
    use riffdb_server::test_fixtures::MaintenanceRecoveryTestPoint as Point;
    let point = match std::env::var("RIFFDB_TEST_MAINTENANCE_POINT").as_deref() {
        Ok("drain") => Point::DrainComplete,
        Ok("closed") => Point::DatabaseClosed,
        Ok("validated") => Point::FreshValidationComplete,
        _ => return std::process::ExitCode::FAILURE,
    };
    riffdb_server::test_fixtures::riffdbd_main_with_maintenance_abort(point)
}
