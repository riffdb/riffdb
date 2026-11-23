//! Standalone offline build identity before configuration or runtime installation.
use std::ffi::OsStr;
use std::io::Write as _;
use std::process::ExitCode;
fn is_version(value: &OsStr) -> bool {
    value == "--version" || value == "-V"
}
/// Handles only standalone version invocations and rejects every mixed version invocation.
#[doc(hidden)]
pub(crate) fn early_version_from_env() -> Option<ExitCode> {
    let mut arguments = std::env::args_os().skip(1);
    let first = arguments.next()?;
    if is_version(&first) {
        if arguments.next().is_none() {
            // ADR-0384 decision 6: a binary built under the catalog V3 test
            // leg says so; release binaries never carry the leg.
            const LINE: &str = if riffdb_storage_redb::CATALOG_V3_LEG {
                concat!("riffdbd ", env!("CARGO_PKG_VERSION"), " (catalog-v3-leg)\n")
            } else {
                concat!("riffdbd ", env!("CARGO_PKG_VERSION"), "\n")
            };
            return Some(
                if LINE.len() <= 128 && std::io::stdout().lock().write_all(LINE.as_bytes()).is_ok()
                {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(2)
                },
            );
        }
    } else if !arguments.any(|value| is_version(&value)) {
        return None;
    }
    let _ = std::io::stderr()
        .lock()
        .write_all(b"riffdbd: invalid_version_arguments: --version/-V must be used alone\n");
    Some(ExitCode::from(2))
}

/// Prints standalone usage before attempting to resolve server configuration.
pub(crate) fn early_help_from_env() -> Option<ExitCode> {
    let mut arguments = std::env::args_os().skip(1);
    let first = arguments.next()?;
    if (first != "--help" && first != "-h") || arguments.next().is_some() {
        return None;
    }
    let usage = b"Usage: riffdbd [--config PATH] [OPTIONS]\n\
       riffdbd --convert-storage ALIAS [--config PATH] [OPTIONS]\n\
\n\
  --config PATH              Read server settings from TOML\n\
  --mode primary|follower    Select the configured replication role\n\
  --database PATH            Set the database path for a single database\n\
  --listen ADDRESS           Set the local gRPC listener\n\
  --environment NAME         Set the server environment\n\
  --audience NAME            Set the authentication audience\n\
  --capability-keys PATH     Set the protected capability digest key file\n\
  --idempotency-keys PATH    Set the protected idempotency digest key file\n\
  --convert-storage ALIAS    As the first argument, on a stopped node: run\n\
                             the registered storage conversions of that\n\
                             database in place, then exit\n\
  -h, --help                 Print usage\n\
  -V, --version              Print the version\n\
\n\
See the configuration handbook for listener, maintenance, and telemetry settings.\n";
    Some(if std::io::stdout().lock().write_all(usage).is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(2)
    })
}
