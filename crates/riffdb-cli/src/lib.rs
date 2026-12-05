#![forbid(unsafe_code)]

//! Public-only command-line workflows for a standalone RiffDB server.

mod agent;
mod app;
mod batch;
mod cli;
mod config;
mod config_diagnostics;
mod contract_explain;
mod credential;
mod follower_switchover;
mod input;
mod local_diagnostics;
mod local_outbox;
mod lsp;
mod output;
mod project;
mod readiness_diagnostics;
mod runner;
mod saga;
mod scaffold;
mod telemetry;
mod value;
mod version;

pub use app::run;
pub use version::early_version_from_env;

#[cfg(feature = "test-fixtures")]
pub mod test_fixtures {
    //! Closed credential-retention fixtures unavailable to normal builds.

    pub use crate::credential::{
        BootstrapRetentionFixtureError, BootstrapRetentionTestPoint,
        run_bootstrap_retention_fixture,
    };

    /// Runs `riffdb --output json retention prune` in process over a store
    /// bound under `controller`, a storage failpoint controller, and returns
    /// its exit status and JSON output (`None` when the output could not be
    /// rendered). The command's own code path decides everything else.
    pub fn retention_prune_with_test_controller(
        database_path: &std::path::Path,
        target_sequence: &str,
        controller: riffdb_storage_redb::RedbTestController,
    ) -> (u8, Option<Vec<u8>>) {
        let terminal =
            crate::app::retention_prune(database_path.as_os_str(), target_sequence, |path| {
                riffdb_storage_redb::RedbOfflineRetention::bind_with_test_controller(
                    path, controller,
                )
            });
        (
            terminal.exit_status(),
            terminal.json_bytes().map(<[u8]>::to_vec),
        )
    }
}
