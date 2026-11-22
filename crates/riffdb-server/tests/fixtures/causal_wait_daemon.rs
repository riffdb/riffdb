#![forbid(unsafe_code)]
//! Production daemon composition plus redacted waiter observations: one
//! one-shot columnar waiter line, and one line per registered, unsatisfied
//! authoritative application-head wait.

fn main() -> std::process::ExitCode {
    if !riffdb_service::install_columnar_wait_probe("document_board", || {
        println!("riffdb-columnar-wait-registered-v1");
    }) {
        return std::process::ExitCode::FAILURE;
    }
    if !riffdb_service::install_application_head_wait_probe(|| {
        println!("riffdb-application-head-wait-registered-v1");
    }) {
        return std::process::ExitCode::FAILURE;
    }
    riffdb_server::riffdbd_main()
}
