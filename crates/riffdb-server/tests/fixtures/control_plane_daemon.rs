#![forbid(unsafe_code)]
//! Production daemon composition plus the control plane of ADR-0387,
//! configured from the environment, with one redacted line per observation.

fn main() -> std::process::ExitCode {
    if !riffdb_server::test_fixtures::install_control_plane_from_environment(|line| {
        println!("{line}");
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}
